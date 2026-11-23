package main

// `recall serve` binding. This file
// is pure wiring: parse the lifecycle-relevant flags, resolve the
// state directory through the shared root-flag helper, hand off to
// internal/serve to assemble the store + background workers, register
// the MCP lifecycle-level server skeleton with the surface-agnostic
// host coordinator, and translate SIGINT/SIGTERM into ordered
// graceful shutdown.
//
// # No store or worker imports
//
// cmd/recall/main.go's file-header rule: "No package under cmd/
// may import a store package directly." That rule extends in spirit
// to the resident-process world: this file imports internal/serve
// (the coordinator/runtime assembler) and internal/mcp. It never
// mentions internal/store or internal/worker — the store is opened
// inside serve.OpenRuntime and reaches bindings only as a
// *store.Store field on the Runtime.
//
// # Flag surface
//
// --mcp-port and --log-level. The state directory reuses the global
// --state-dir (main.go). There is no bind-address flag anywhere:
// loopback is structural in the internal/mcp loopback constant
// (mcp.LoopbackHost), not a configurable default.
//
// # Signal semantics
//
// First SIGINT or SIGTERM: cancel the run context, let the
// coordinator drive ordered shutdown (accept-stop → drain →
// upgrade engine stop → workers stop → store close), exit 0.
//
// Second SIGINT or SIGTERM, OR the bounded shutdown-grace timer:
// abandon the drain, exit non-zero.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/upgrade"
)

// coreEmbedderProber adapts a core.Embedder to config.Prober. Startup
// probes the TEI backend BEFORE the store is
// opened; the adapter lets the config loader stay decoupled from
// internal/core while cmd/recall's existing embedder resolver stays the
// single source of truth for backend selection.
//
// # Unreachable → indeterminate
//
// A core.BackendUnreachableError (dial refused, 5xx, TLS handshake,
// context cancellation during dial, timeout) is a TRANSPORT failure,
// not a "the backend cannot serve this model" verdict — see
// startup contract for fault iii. The adapter wraps unreachable
// errors in config.ErrProbeUnreachable so the loader can detect the
// case via errors.Is and skip fault iii/iv rather than refuse startup.
// The availability aggregator then reports the embedder-down state
// at runtime, matching the "come up degraded" contract.
// A failed resolver likewise supplies no backend verdict. Its nil client
// lets the loader validate the declared model before runtime starts
// degraded; it never substitutes a model ID for a missing configuration.
type coreEmbedderProber struct{ e core.Embedder }

// ProbeModel satisfies config.Prober.
func (a coreEmbedderProber) ProbeModel(ctx context.Context) (string, int, error) {
	if a.e == nil {
		return "", 0, fmt.Errorf("%w: no embedder resolved", config.ErrProbeUnreachable)
	}
	p, err := a.e.Probe(ctx)
	if err != nil {
		if core.IsBackendUnreachable(err) {
			return "", 0, fmt.Errorf("%w: %v", config.ErrProbeUnreachable, err)
		}
		return "", 0, err
	}
	return p.ModelID, p.Dim, nil
}

// DefaultMCPPort is the loopback TCP port the MCP Streamable HTTP
// surface binds when --mcp-port is omitted. The value lives in
// internal/config (config.DefaultMCPPort) so the supervisor config's
// serve.mcp_port default reuses it without a second literal.
const DefaultMCPPort = config.DefaultMCPPort

// DefaultShutdownGrace bounds the graceful-shutdown phase after
// the first signal. On expiry, the process exits non-zero even if
// the coordinator has not returned — a wedged surface must not
// hold the operator indefinitely.
const DefaultShutdownGrace = 30 * time.Second

// ShutdownGraceEnvVar is a TEST SEAM (not an operator knob and not
// a documented deployment configuration). When set to a value
// time.ParseDuration accepts, it overrides DefaultShutdownGrace
// for the Phase 2 drain timer. The acceptance test for
// forced-exit-on-second-signal needs the drain window compressed
// so the second signal can race the coordinator's graceful return
// deterministically — otherwise the coordinator's fast in-process
// shutdown outruns the signal delivery and the test cannot observe
// the force-exit branch without a t.Skip. Absent or unparseable
// values fall back to DefaultShutdownGrace silently; this is
// deliberate because a mis-set environment must never surprise a
// real operator into a compressed drain budget.
const ShutdownGraceEnvVar = "RECALL_SHUTDOWN_GRACE"

// DefaultHostShutdownTimeout is the per-server Shutdown budget the
// serve.Host applies. Smaller than DefaultShutdownGrace so the
// coordinator can complete its Shutdown fan-out and still leave
// slack for the process-level drain finalization.
const DefaultHostShutdownTimeout = 10 * time.Second

// newServeCmd registers the `serve` subcommand.
//
// Flag surface:
//
//	--mcp-port    loopback TCP port for the MCP Streamable HTTP
//	              surface. The bind host is hard-coded to 127.0.0.1
//	              inside internal/mcp, so this flag names the port
//	              ONLY — no non-loopback bind is expressible.
//	--log-level   operator-visible log verbosity. Accepted today
//	              for interface stability; structured logging is not
//	              wired yet.
//
// The global --state-dir flag is inherited from the root command. The
// global --principal and --principal-env flags are refused.
func newServeCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		mcpPort  int
		logLevel string
	)

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the recall service as a resident process",
		Long: "Run the recall service as a resident process hosting the loopback MCP Streamable HTTP transport against the state directory. " +
			"State directory resolution reuses the global --state-dir flag (env: RECALL_STATE_DIR). " +
			"The MCP surface binds 127.0.0.1:<--mcp-port> — the loopback host is structural (not a configurable default). " +
			"SIGINT/SIGTERM initiate an ordered graceful shutdown (stop accepting, drain in-flight, stop workers, close store); a second signal or a bounded drain timeout forces exit.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		// Serve acts for no caller: it reads each caller's declaration
		// per request from the MCP header, so --principal and
		// --principal-env are refused before anything starts
		// (principal.go).
		Annotations: map[string]string{rejectsCallerFlagsAnnotation: ""},
		RunE: func(cmd *cobra.Command, args []string) error {
			_ = logLevel // accepted for interface stability; structured logging is not wired yet.

			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			// model_config.yaml is startup's
			// earliest failure gate — it fires BEFORE the store is
			// opened and BEFORE any upgrade routing. Each of the four
			// refusal cases prints an operator-facing stderr line and
			// exits non-zero via main. No fault case touches the DB
			// or writes upgrade state.
			//
			// query-log switch, resolved ONCE per process at
			// startup. Unlike the embedder's degrade-and-continue
			// posture, an invalid RECALL_QUERY_LOG HARD-FAILS the
			// command here: a misconfigured audit knob must not
			// silently fall through to the default. The resolved
			// boolean threads into every surface's query closure below
			// so every binding inherits the same capture setting.
			queryLoggingEnabled, err := config.ResolveQueryLogging()
			if err != nil {
				return err
			}

			// invocation-log retention cap, resolved ONCE per
			// process at startup beside the query-log switch and BEFORE
			// the store opens. Like RECALL_QUERY_LOG this is an
			// UNCONDITIONAL hard-fail: a malformed RECALL_INVOCATION_LOG_CAP
			// refuses to start even when logging is off — a misconfigured
			// retention knob must not silently fall through to the default.
			// The resolver owns the variable name and the default; no local
			// spelling of either lives here.
			invocationLogCap, err := config.ResolveInvocationLogCap()
			if err != nil {
				return err
			}

			// Connector base-URL override (a test seam), read ONCE here
			// beside the other startup knobs and before the store opens.
			// Unset or empty means every connector calls its production
			// URL; any value other than a loopback http URL refuses to
			// start with a fixed message naming the variable, never the
			// value. The supervisor never passes it.
			connectorBaseURL, err := config.ResolveConnectorBaseURL()
			if err != nil {
				return err
			}

			// config gate (connectors.yaml, visibility.yaml and
			// the cross-file rule between them), BEFORE the store is
			// opened or migrated, before startup routing and before any
			// worker or listener starts. The load is read-only:
			// the instance-data probe opens an existing database
			// read-only and never migrates or creates it. An invalid
			// file, an invalid pair, or a missing connectors.yaml while
			// the database holds instance data returns the typed config
			// error itself (*config.ConnectorsConfigError,
			// *config.VisibilityConfigError or *config.ConfigPairError):
			// main prints its one formatter line ("recall: connectors
			// config ... invalid: ...", "recall: visibility config ...
			// invalid: ..." or the pair's line naming both files),
			// naming the file or files and the problem, never a value
			// from a file, and exits non-zero, and nothing has been
			// written. Serve reads both files once, here: the snapshot rides on
			// rt.Deployment for the
			// process lifetime, and nothing re-reads, stats or watches
			// either file afterwards, so an edit or a deletion changes
			// nothing until the next start. The topics.yaml gate
			// follows immediately, still before the store
			// opens and before the embedder is first contacted.
			deploymentConfig, err := core.LoadDeploymentConfig(cmd.Context(), stateDir)
			if err != nil {
				return err
			}

			// topics.yaml gate (the per-owner Topic caps), read
			// ONCE here, immediately after the deployment-config gate,
			// before the embedder is resolved for the model_config.yaml
			// probe and before the runtime opens the store. The load is
			// pure: it reads only the file, so an invalid file is
			// refused with the embedder down and nothing written. An
			// invalid file returns the typed *config.TopicsConfigError
			// itself, unwrapped: main prints its one formatter line
			// ("recall: topics config ... invalid: ...") and exits 1.
			// An absent file means every default. Serve is the file's
			// only reader among the commands that are not Topic calls;
			// it is not folded into any loader another command shares.
			// The caps are a snapshot held for the process lifetime:
			// nothing re-reads, stats or watches the file afterwards, so
			// an edit or a deletion takes effect at the next start.
			// Later Topic wiring reads its caps from this snapshot.
			topicsConfig, err := config.ReadTopicsConfig(stateDir)
			if err != nil {
				return err
			}
			// The first consumer of the snapshot is the MCP Topic closure
			// (buildTopicUsageClosure), through rt.TopicsConfig below.

			// Hold this one strict snapshot for the process lifetime. While
			// off, even invalid backend environment values are ignored.
			mcConfig, err := config.ReadModelConfig(stateDir)
			var mcProber core.Embedder
			var mcResolveErr error
			if mcConfig.SemanticSearch && !errors.Is(err, config.ErrInvalidSemanticSearch) {
				mcProber, mcResolveErr = resolveEmbedder()
			}
			if err == nil {
				_, err = config.ProbeModelConfig(cmd.Context(), mcConfig,
					serve.RequiredEmbeddingDim, coreEmbedderProber{e: mcProber})
			}
			if err != nil {
				// Preserve the resolver's existing error priority and text
				// when no valid declared model is available. Only a valid
				// config can proceed without a resolved embedder; the
				// runtime logs that failure and disables its producers.
				if mcResolveErr != nil {
					return fmt.Errorf("resolve embedder for model_config probe: %w", mcResolveErr)
				}
				var lce *config.LoadModelConfigError
				if errors.As(err, &lce) {
					// Refusal: print the operator-facing message
					// verbatim to stderr and exit non-zero. cobra's
					// SilenceErrors keeps main from double-printing.
					fmt.Fprintln(stderr, "recall serve:", lce.Error())
					return fmt.Errorf("model_config.yaml refused (%s)", lce.Kind)
				}
				return err
			}

			// Signal wiring. A single channel is reused for both
			// the first (graceful) and second (force) signal so
			// os/signal's dispatch stays deterministic: the runtime
			// delivers exactly one send per registered signal
			// occurrence to this channel, and we count.
			sigCh := make(chan os.Signal, 4)
			signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
			defer signal.Stop(sigCh)

			runCtx, cancelRun := context.WithCancel(cmd.Context())
			defer cancelRun()

			// Open the store + start background workers. Warning
			// lines about degraded backends go to stderr so an
			// operator sees them without them being mixed into any
			// future stdout channel we might add.
			rt, err := serve.OpenRuntime(runCtx, stateDir, stderr, serve.WithSemanticSearch(mcConfig.SemanticSearch))
			if err != nil {
				if errors.Is(err, serve.ErrSemanticOffUpgrade) {
					fmt.Fprintln(stderr, err)
					return &reportedError{err: err}
				}
				return err
			}
			// teardown is the one place the runtime closes
			// (runtimeTeardown): it cancels runCtx, waits for the
			// goroutines outside the runtime that write into the
			// store (the upgrade engine, tracked below when it
			// starts), and only then closes the runtime. Every Phase
			// 1 / Phase 2 exit runs it within the shutdown grace.
			// This deferred call covers every
			// early return (a startup error below) and a panic, and
			// is a no-op once an exit has run it. Cancelling runCtx
			// first cuts in-flight worker attempts short instead of
			// each Stop waiting out its DefaultWorkerStopTimeout; the
			// deferred cancelRun above runs after this one (LIFO),
			// too late to do that. The result is dropped: an early
			// return is already returning an earlier error, and a
			// writer left behind is named on stderr by the teardown.
			teardown := &runtimeTeardown{cancelRun: cancelRun, closeRuntime: rt.Close, stderr: stderr}
			defer func() {
				bound, cancelBound := context.WithTimeout(context.Background(), resolveShutdownGrace())
				defer cancelBound()
				_, _ = teardown.run(bound)
			}()

			// deployment, resolved ONCE for the process lifetime
			// from the config validated above: a valid file declaring an
			// instance sets the enforcement latch durably. The result
			// stays on rt.Deployment, fixed until the next start: the
			// MCP message and membership reads and annotate gate on it, and
			// recall_status reports its mode and admin-secret state.
			if _, err := rt.ResolveDeployment(runCtx, deploymentConfig); err != nil {
				return err
			}
			// admin secret, loaded ONCE at start and only in a
			// connector deployment (open mode never touches the
			// secrets file). A rejected or insecure secret writes its
			// fixed message here and serve keeps running with admin
			// disabled. The secret rides on rt.Deployment into the MCP
			// caller-aware closures (buildMCPDeps); recall_status reports its
			// state, and its value never renders (config.Secret).
			rt.Deployment = loadAdminSecret(rt.Deployment, stateDir, stderr, "recall serve:")
			// in disabled mode (enforce: false in a connector
			// deployment) every start writes the fixed warning line to
			// stderr; recall_status carries it in-band.
			warnDisabledMode(rt.Deployment, stderr, "recall serve:")

			// rejection recorder, gated on the SAME RECALL_QUERY_LOG
			// switch as the query log: the recorder is built ONLY when
			// logging is enabled and stays nil otherwise, so with logging
			// off no invocation-log machinery is constructed and the MCP
			// server is bit-for-bit the pre-feature server (mcp.Deps treats
			// a nil RecordRejection as NOT INSTALLED). Construction lives
			// here — not in internal/mcp — for the same reason as
			// buildQueryClosure: the store handle (rt.Store), the resolved
			// retention cap, and stderr as the diagnostics writer are all
			// captured by closure so no store/label logic leaks into the
			// surface package. The closure stamps the surface (mcp) and the
			// timestamp (unix seconds, at call time — the frozen-refTime
			// query-log precedent where the store never calls time.Now())
			// and passes the middleware-supplied raw arguments through
			// verbatim, relying on the core builder's {} normalization for
			// an empty payload. core.RecordRejection swallows every write
			// failure so a bad record never disturbs the served
			// invocation.
			var recordRejection mcp.RejectionRecorderFunc
			if queryLoggingEnabled {
				recordRejection = func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
					core.RecordRejection(runCtx, rt.Store, stderr, core.InvocationLogInputs{
						Surface:        core.SurfaceMCP,
						RejectionClass: class,
						ToolName:       attempted,
						RawInput:       string(rawArgs),
						ErrorText:      errText,
						Timestamp:      time.Now().Unix(),
						Cap:            invocationLogCap,
					})
				}
			}

			// Startup routing. Now that the DB
			// is open, compare the operator-declared config model
			// against the DB's recorded active model and the durable
			// upgrade-state row. Route to one
			// of five outcomes:
			//
			//   - normal        → orphan cleanup, then Host.Run below.
			//   - first-run     → SetActiveModelID(config.model) was
			//                     performed by DecideStartup; proceed.
			//   - upgrade       → run the upgrade engine concurrently
			//                     with the host (see below).
			//   - resume        → same as upgrade; the engine resumes
			//                     from the durable progress.
			//   - cancel        → the config was reverted to the active
			//                     model mid-upgrade: clear the
			//                     upgrade-state row, delete the abandoned
			//                     target's partial vectors, and proceed
			//                     as a normal startup.
			// Off has no routing decision. In particular it must never use
			// the normal route as a stand-in, since that deletes vectors.
			var decision startup.Decision
			var isUpgradePath bool
			var upgradeDeps upgrade.EngineDeps
			var upgradeParams upgrade.Params
			if rt.SemanticSearchEnabled() {
				decision, err = startup.DecideStartup(
					runCtx,
					mcConfig.EmbeddingModel,
					rt.Store,
					availability.NewUpgradeStateReader(rt.Store.DB()),
				)
				if err != nil {
					return err
				}
				// The upgrade engine runs
				// concurrently with the host. The surfaces must stay
				// up during the upgrade window so a caller
				// (operator, dashboard, MCP client) receives the
				// status (live done/total) and the byte-identical
				// "upgrade in progress" refusal on every query / annotate
				// hit. The sequence:
				//
				//   1. Route + validate (log lines, ensure embedder is
				//      available for upgrade paths).
				//   2. Build availability probes, bind rt.Availability +
				//      rt.SetSinkAvailability. This yields byte-identical
				//      refusal reasons on both surfaces
				//      including on the durable canonical record (live
				//      done/total via UpgradeStateReader on every Status()).
				//   3. Start the connector scheduler and launch host.Run in
				//      a goroutine (MCP surface up).
				//   4. If upgrade path: launch upgrade.Run in a goroutine.
				//      On a nil return, keep serving. On failure, drive
				//      teardown with the causal error. Aborted upgrade →
				//      the flip has not committed → with model_config.yaml
				//      unchanged, the next boot routes back into the
				//      upgrade (KindResumeUpgrade once the in-progress row
				//      is written).
				isUpgradePath = decision.Kind == startup.KindUpgrade || decision.Kind == startup.KindResumeUpgrade
				switch decision.Kind {
				case startup.KindNormalStartup:
					fmt.Fprintf(stderr, "recall serve: startup routing: normal (active=%q)\n",
						decision.PriorActiveModelID)
					// Orphan cleanup: a
					// prior process may have crashed between the flip
					// commit and the deferred deletion pass, leaving
					// vec0 rows tagged with a superseded model_id. The
					// KNN filter keeps them unreachable, but the
					// "zero old-model rows" invariant requires
					// their removal on the next boot. Idempotent — a
					// no-op when nothing to clean.
					if err := upgrade.OrphanCleanup(runCtx, rt.Store); err != nil {
						fmt.Fprintf(stderr, "recall serve: orphan cleanup: %v\n", err)
					}
				case startup.KindFirstRunInit:
					fmt.Fprintf(stderr, "recall serve: startup routing: first-run initialization (active=%q)\n",
						decision.ConfigModelID)
				case startup.KindCancelUpgrade:
					// Rollback: the config names the active model,
					// so abandon the pending target, cancel the upgrade
					// and continue serving on the active model. A failure to
					// clear the upgrade-state row is fatal: exit non-zero;
					// the row is still set, so the next boot routes back
					// here. A failure to delete the abandoned target's
					// partial vectors after the clear committed is logged,
					// not fatal (like the normal route's orphan cleanup
					// above and the engine's nothing-to-flip cleanup): the
					// cancellation took effect, those rows are never
					// queried, and the next boot routes to normal startup,
					// whose orphan cleanup retries the deletion.
					deleted, err := upgrade.CancelPendingUpgrade(runCtx, rt.Store, availability.NewUpgradeStateWriter(rt.Store.DB()))
					cleanupFailed := errors.Is(err, upgrade.ErrAbandonedVectorsNotDeleted)
					if err != nil && !cleanupFailed {
						return fmt.Errorf("recall serve: cancel pending upgrade: %w", err)
					}
					fmt.Fprintf(stderr,
						"recall serve: startup routing: cancelled pending upgrade %s because model_config.yaml now names the active model %q; continuing on the active model\n",
						cancelledUpgradeSummary(decision.UpgradeState.TargetModelID, deleted,
							decision.UpgradeState.Done, decision.UpgradeState.Total, cleanupFailed),
						decision.ConfigModelID)
					if cleanupFailed {
						fmt.Fprintf(stderr,
							"recall serve: cancel pending upgrade: %v; the leftover vectors are never queried, and the next start's orphan cleanup deletes them\n",
							err)
					}
				case startup.KindUpgrade, startup.KindResumeUpgrade:
					// Validate: rt.Embedder must be bound to the incoming
					// (config-declared) model since the engine calls
					// through it under the new model ID. Config already
					// validated the declared model (mcConfig). An unresolved
					// embedder permits a degraded normal or first-run start,
					// but cannot perform an upgrade or resume one.
					if rt.Embedder == nil {
						return fmt.Errorf("recall serve: upgrade required but no embedder resolved (config=%q, active=%q) — cannot proceed",
							decision.ConfigModelID, decision.PriorActiveModelID)
					}
					if decision.Kind == startup.KindResumeUpgrade {
						fmt.Fprintf(stderr,
							"recall serve: startup routing: resume interrupted upgrade (in-progress, done=%d, total=%d, old=%q, new=%q)\n",
							decision.UpgradeState.Done, decision.UpgradeState.Total,
							decision.PriorActiveModelID, decision.ConfigModelID)
					} else {
						fmt.Fprintf(stderr,
							"recall serve: startup routing: upgrade required (old=%q, new=%q); will run upgrade engine concurrently with host\n",
							decision.PriorActiveModelID, decision.ConfigModelID)
					}
					upgradeDeps = upgrade.EngineDeps{
						DB:          rt.Store.DB(),
						Store:       rt.Store,
						Embedder:    rt.Embedder,
						StateReader: availability.NewUpgradeStateReader(rt.Store.DB()),
						StateWriter: availability.NewUpgradeStateWriter(rt.Store.DB()),
						Log:         stderr,
						EmbedGate:   rt.EmbedGate(),
					}
					upgradeParams = upgrade.Params{
						OldModelID: decision.PriorActiveModelID,
						NewModelID: decision.ConfigModelID,
					}
				default:
					return fmt.Errorf("unrecognized startup decision: %s", decision.Kind)
				}
			}

			// availability provider for the resident-process
			// surfaces. In a connector deployment the enabled
			// instances' durable health drives the ingest path; with no instance
			// configured (open mode)
			// nothing ingests, and the ingest path reports
			// ReasonNoIngestSource.
			availProbes := rt.BuildAvailabilityProbes(stderr)

			// Query gate wiring: the serve path's query
			// closure passes the same provider through
			// core.WithAvailability so every query — on any binding —
			// inherits the pre-dispatch refusal gate.
			rt.Availability = availProbes

			// Topic calls consult neither that gate nor the ingest gate
			// nor the embedder gate: the Topics snapshot loaded above and
			// the database probe reach every MCP Topic closure. Search also
			// receives the embedder probe, consulted only for semantic/hybrid.
			rt.TopicsConfig = topicsConfig
			rt.TopicDatabaseProbe = func(ctx context.Context) bool { return availProbes.ProbeDB(ctx).Up }
			rt.TopicEmbedderProbe = func(ctx context.Context) bool { return availProbes.ProbeEmbedder(ctx).Up }

			// ingest-refusal gate wiring: bind the SAME
			// provider onto the runtime's canonical ingest sink, which
			// the connector scheduler emits through, so ingest events
			// are refused during the upgrade window with the SAME
			// reason string every query mode returns.
			rt.SetSinkAvailability(availProbes)

			// connector scheduler: one cycle loop per enabled
			// instance of the config loaded at start, emitting through
			// the sink whose gate was just bound (on the upgrade paths
			// too: the gate holds messages back during the window while
			// membership and poster refresh continue). Open
			// mode starts nothing. The scheduler is a runtime worker,
			// so rt.Close stops it first, within the shutdown grace.
			if err := rt.StartConnectors(runCtx, stderr, serve.WithConnectorBaseURL(connectorBaseURL)); err != nil {
				return err
			}

			// Topic background work: the expired-lease
			// sweep and the clean-up loop, in every serve with or without
			// an embedder. They start here, after routing has finished its
			// work (a cancelled upgrade's row is cleared, the normal
			// route's orphan cleanup has run) and never from OpenRuntime.
			// With a resolved embedder, reconciliation commits the Topic
			// model state before this returns and before upgrade.Run is
			// launched below; the engine never waits for that start write.
			// An upgrade or resume decision holds clean-up batches until
			// the engine returns successfully (released below). The
			// runtime stops them before the store closes.
			if err := rt.StartTopicBackground(runCtx, decision, stderr); err != nil {
				return err
			}
			// Every on route reaches entry after Topic settlement, including
			// permitted starts without an embedder. Entry must commit before
			// host admission; the runtime owns and joins the later rechecks.
			if err := rt.StartSemanticCatchUp(runCtx, stderr); err != nil {
				return err
			}

			host := serve.NewHost(
				DefaultHostShutdownTimeout,
				mcp.New(mcpPort, buildMCPDeps(rt, availProbes, stderr, queryLoggingEnabled, recordRejection)),
			)

			runDone := make(chan error, 1)
			go func() {
				runDone <- host.Run(runCtx)
			}()

			// Upgrade engine goroutine (concurrent path).
			// Only launched for KindUpgrade / KindResumeUpgrade; a nil
			// channel in the Phase-1 select below is dead-branch for
			// non-upgrade paths so we never spuriously observe
			// upgradeDone. The engine's first stage EnterUpgradeMode
			// installs (fresh) or preserves (resume) the durable
			// upgrade-state row BEFORE any re-embed batch runs.
			//
			// upgradeDone carries the engine's result to the Phase-1
			// select, which reads it at most once. upgradeStopped
			// closes when the goroutine returns, so the teardown can
			// wait for the engine on every exit, whether or not Phase
			// 1 read its result: the engine writes into the store.
			var upgradeDone chan error
			if isUpgradePath {
				upgradeDone = make(chan error, 1)
				upgradeStopped := make(chan struct{})
				go func() {
					defer close(upgradeStopped)
					upgradeDone <- upgrade.Run(runCtx, upgradeDeps, upgradeParams)
				}()
				teardown.trackNamed("upgrade engine", upgradeStopped)
			}

			// upgradeErr captures a terminal error from the upgrade
			// engine so a Phase 2 exit through the runDone / timer /
			// second-signal paths still surfaces the causal error
			// rather than a bland "context canceled": the engine
			// returned a HaltError (never-wedge exit — TEI
			// failure post-probe) or any other failure. Run returns an
			// error only while the flip has not committed, so the
			// active model is unchanged and, with model_config.yaml
			// unchanged, the next boot routes back into the upgrade:
			// KindResumeUpgrade once the in-progress row has been
			// written, KindUpgrade before that. A failed
			// superseded-model deletion after the flip is not an
			// error: Run logs it and returns nil.
			var upgradeErr error

			// hostErr is host.Run's return value, set once the host
			// has returned (hostReturned): in Phase 1 on its own, or
			// in the Phase 2 drain.
			var hostErr error
			hostReturned := false

			// Phase 1: wait for the first signal, an early host exit
			// (startup failure or steady-state surface error), or
			// (upgrade path only) the upgrade engine returning.
			// Upgrade success is a state TRANSITION not a shutdown —
			// serve logs it and re-enters the select to keep serving.
			// Upgrade failure is a shutdown trigger.
			for {
				select {
				case hostErr = <-runDone:
					// Host returned on its own (a startup failure such
					// as a refused MCP bind, or a steady-state surface
					// error). Nothing is left to drain, so Phase 2's
					// drain is skipped; the teardown after it cancels
					// runCtx, so the workers, connector scheduler and
					// upgrade engine stop their in-flight work, and the
					// error (if any) surfaces after it.
					hostReturned = true
				case err := <-upgradeDone:
					// Upgrade engine goroutine returned.
					upgradeDone = nil // dead-branch subsequent iterations
					if err == nil {
						// Success: the flip has committed and the
						// superseded-model deletion pass has run (a
						// failure there is logged by the engine and
						// left to the next start on the new model), or
						// the target was already active — nothing to
						// flip — and the durable row was cleared.
						// Serving continues.
						fmt.Fprintln(stderr, "recall serve: upgrade complete")
						// The message upgrade is over: release the
						// Topic clean-up hold. A failure (below) keeps
						// it; serve shuts down.
						rt.ReleaseTopicUpgradeHold()
						continue
					}
					// Upgrade failure: log, capture as the exit cause,
					// drive graceful shutdown. HaltError gets the
					// never-wedge log line; every other error
					// surfaces verbatim through Phase 2. The flip has
					// not committed (see upgradeErr above), so with
					// model_config.yaml unchanged DecideStartup on the
					// next boot routes back into this same code path.
					if upgrade.IsHalt(err) {
						fmt.Fprintf(stderr, "recall serve: upgrade halted: %v\n", err)
					} else {
						fmt.Fprintf(stderr, "recall serve: upgrade failed: %v; shutting down\n", err)
					}
					upgradeErr = err
					cancelRun()
				case <-sigCh:
					fmt.Fprintln(stderr, "recall serve: shutdown signal received; draining...")
					cancelRun()
				}
				break
			}

			// Phase 2: graceful drain, bounded by the shutdown grace,
			// which also bounds the teardown below. A second signal or
			// the grace running out forces a non-zero exit. Skipped
			// when the host already returned in Phase 1.
			grace := resolveShutdownGrace()
			bound, cancelBound := context.WithTimeout(context.Background(), grace)
			defer cancelBound()
			var forced error
			if !hostReturned {
				select {
				case hostErr = <-runDone:
				case <-sigCh:
					forced = errors.New("second signal received; forcing exit")
				case <-bound.Done():
					forced = fmt.Errorf("graceful shutdown exceeded %s; forcing exit", grace)
				}
			}

			// Teardown, the same on every exit (runtimeTeardown):
			// cancel runCtx (already done unless the host returned in
			// Phase 1), give the upgrade engine what is left of the
			// grace to return, and only then stop the workers and
			// close the store, so the engine never writes into a
			// closed store. On a drained exit it runs after the
			// coordinator returned, so the workers' Stop does not race
			// the host's shutdown. An engine still running when the
			// grace runs out is left behind: the teardown writes one
			// stderr line naming it (leftBehindLine), the store closes
			// anyway, and the exit is forced. The line is the only
			// report of it when an upgrade or host error takes
			// precedence below.
			stopped, closeErr := teardown.run(bound)
			if !stopped && forced == nil {
				forced = fmt.Errorf("graceful shutdown exceeded %s; forcing exit", grace)
			}

			// Causality precedence for the exit: an upgrade failure is
			// the real reason the host is unwinding; a benign
			// ctx-cancel return from the host itself masks that, so it
			// trumps the host's return value. A host error other than
			// ctx-cancel comes next, then a forced exit; Close's error
			// surfaces only when the host returned nil and the exit
			// was not forced.
			if upgradeErr != nil {
				return upgradeErr
			}
			if hostErr != nil && !errors.Is(hostErr, context.Canceled) {
				return hostErr
			}
			if forced != nil {
				return forced
			}
			if hostErr == nil && closeErr != nil && !errors.Is(closeErr, context.Canceled) {
				return closeErr
			}
			return nil
		},
	}

	f := cmd.Flags()
	f.IntVar(&mcpPort, "mcp-port", DefaultMCPPort,
		fmt.Sprintf("loopback TCP port for the MCP Streamable HTTP surface (bind host hard-coded to %s; default %d)",
			mcp.LoopbackHost, DefaultMCPPort))
	f.StringVar(&logLevel, "log-level", "info",
		"log verbosity (info, warn, error); reserved for structured logging, which is not wired yet")
	return cmd
}

// cancelledUpgradeSummary describes a cancelled upgrade for the
// startup-routing log line: its target, its progress, and what became
// of its partial vectors. deleted is the model IDs whose vectors
// upgrade.CancelPendingUpgrade deleted; cleanupFailed means deleting
// them failed after the cancellation took effect (the caller logs the
// cause on its own line), so deleted may be incomplete.
//
// target is the target model the upgrade-state row recorded at entry.
// The summary always names it, and says whether its partial
// vectors were deleted, there were none (no re-embed batch had
// committed), or not all were deleted.
//
// An empty target is a legacy row, written before the target was
// recorded (an upgrade in flight across the version that added it).
// The summary then names the target from deleted, reports it as not
// recorded when deleted is empty, and names none when cleanupFailed.
func cancelledUpgradeSummary(target string, deleted []string, done, total int, cleanupFailed bool) string {
	progress := fmt.Sprintf("re-embedded %d of %d", done, total)
	if target != "" {
		vectors := "no partial vectors"
		switch {
		case cleanupFailed:
			vectors = "partial vectors not all deleted"
		case slices.Contains(deleted, target):
			vectors = "partial vectors deleted"
		}
		return fmt.Sprintf("to %q (%s; %s)", target, progress, vectors)
	}
	if cleanupFailed {
		return fmt.Sprintf("(%s; partial vectors not all deleted)", progress)
	}
	if len(deleted) == 0 {
		return fmt.Sprintf("(target not recorded; %s; no partial vectors)", progress)
	}
	quoted := make([]string, len(deleted))
	for i, id := range deleted {
		quoted[i] = fmt.Sprintf("%q", id)
	}
	return fmt.Sprintf("to %s (%s; partial vectors deleted)", strings.Join(quoted, ", "), progress)
}

// buildQueryClosure binds the Runtime's store handle + resolved
// embedder into a core.QueryPage closure. It is parameterized by
// surface: buildMCPDeps calls it with its own core.Surface
// constant, so each surface's closure is identical EXCEPT for the
// surface label it attaches via core.WithSurface — one closure per
// surface differing only in that label. The embedder is
// attached via core.WithEmbedder only when it resolved cleanly at startup.
// The shared availability gate handles the explicit off choice and backend
// outages before any semantic or hybrid dispatch.
//
// Keeping this closure construction in cmd/recall — not inside
// internal/mcp — preserves the binding constraint that a surface
// package imports only core + coretype + config + serve + stdlib
// (+ the MCP SDK for internal/mcp), and is where this binding attaches the
// surface label so no label logic leaks into the surface package. The
// store handle lives on the Runtime and
// reaches the handlers through closure capture.
func buildQueryClosure(rt *serve.Runtime, surface core.Surface, diag io.Writer, queryLoggingEnabled bool) func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
	return func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
		opts := []core.QueryOption{core.WithSurface(surface)}
		// query-log switch, resolved ONCE at serve startup and
		// threaded in here so every surface closure carries the same
		// capture setting; RECALL_QUERY_LOG=off disables all writes.
		opts = append(opts, core.WithQueryLogging(queryLoggingEnabled))
		if rt.Embedder != nil {
			opts = append(opts, core.WithEmbedder(rt.Embedder))
		}
		// query-log diagnostics: the serve process's log stream
		// (stderr) receives at most one line when a query-log write fails.
		// The enabled/disabled gate is threaded via WithQueryLogging above
		// (RECALL_QUERY_LOG); no other logging logic lives in serve wiring.
		if diag != nil {
			opts = append(opts, core.WithQueryLogDiagnostics(diag))
		}
		// pre-dispatch refusal gate. Passed at every query
		// call site so no mode (semantic, lexical, hybrid, browse)
		// can bypass the gate when the query path is down or semantic search
		// is off. The provider holds the runtime's startup choice. The
		// deployment kind is the one serve resolved at start (a config
		// edit reaches it only at the next start); core's served-modes
		// rule decides from it which modes a degraded query path still
		// serves. The binding only forwards it.
		if rt.Availability != nil {
			opts = append(opts, core.WithAvailability(rt.Availability))
		}
		opts = append(opts, core.WithDeploymentKind(rt.Deployment.Kind))
		// caller gate and visibility decision: this is the
		// MCP query's one seam for them. The decision is the gate's outcome
		// on the deployment serve resolved at start, with the admin secret
		// and the visibility.yaml serve read once at start (a changed file
		// reaches MCP only after a restart). Core takes it per request,
		// against the request's own declaration (req.Caller, from this
		// request's X-Recall-Principal header) and the database as it is
		// now: open for every call in open and disabled mode and for admin,
		// an accepted caller's visible set, or a refusal. Core runs it
		// before everything else, the availability gate and any embedder
		// call included. The binding computes no visibility.
		vis := core.GatedVisibility(rt.Deployment)
		return core.QueryPage(ctx, rt.Store, req, vis, opts...)
	}
}

// buildAnnotateClosure binds the Runtime's store handle into the
// core.Annotate closure every binding surface reuses. Same rationale
// as buildQueryClosure: keeping construction here means the surface
// package doesn't need to import internal/store.
//
// The ingest-refusal gate is threaded through
// core.WithIngestAvailability whenever the Runtime has an availability
// provider bound — so the MCP recall_annotate tool refuses with the
// SAME reason string the query gate returns during an upgrade window
// (byte-identical "upgrade in progress" text). A nil
// provider (early-boot ordering, tests) preserves pre-gate behaviour.
func buildAnnotateClosure(rt *serve.Runtime) func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
	return func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
		var opts []core.AnnotateOption
		if rt.Availability != nil {
			opts = append(opts, core.WithIngestAvailability(rt.Availability))
		}
		// Admin-only check, caller gate and visibility
		// decision: the MCP annotate's one seam for them. The decision is
		// the gate's outcome on the deployment (with the admin secret and
		// visibility.yaml) serve resolved at start, taken by core per
		// request ahead of the ingest gate. Core first runs the
		// operator-command check on the same deployment: in a connector
		// deployment only a declaration matching the admin secret serve
		// loaded at start proceeds, and every other caller gets "admin
		// caller required"; nothing is written.
		vis := core.GatedVisibility(rt.Deployment)
		return core.Annotate(ctx, rt.Store, req, vis, opts...)
	}
}

// buildPosterListClosure binds the Runtime's store handle into the
// core.PosterList closure recall_poster_list consumes. Unlike
// the query and annotate closures it attaches nothing else: poster
// records are open, so there is no deployment / access gate, no
// visibility decision, no availability provider, no query-log capture
// and no request ID. The tool is served whenever the database
// is readable.
func buildPosterListClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
	return func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
		return core.PosterList(ctx, rt.Store, req)
	}
}

// buildPosterGetClosure binds the Runtime's store handle into the
// core.PosterGet closure recall_poster_get consumes, under the
// same open-records rules as buildPosterListClosure.
func buildPosterGetClosure(rt *serve.Runtime) func(ctx context.Context, posterID string) (core.PosterRecord, error) {
	return func(ctx context.Context, posterID string) (core.PosterRecord, error) {
		return core.PosterGet(ctx, rt.Store, posterID)
	}
}

// buildPosterLookupClosure binds the Runtime's store handle into the
// core.PosterLookup closure recall_poster_lookup consumes,
// under the same open-records rules as buildPosterListClosure.
func buildPosterLookupClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
	return func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
		return core.PosterLookup(ctx, rt.Store, req)
	}
}

// buildPosterConversationsClosure binds the Runtime's store handle into
// the core.PosterConversations closure recall_poster_conversations
// consumes. Unlike the open poster closures it carries the
// caller gate: membership is protected. The decision is
// core.GatedVisibility on the deployment serve resolved at start (with
// the admin secret and visibility.yaml serve read once at start), taken
// by core per request against the request's own declaration (req.Caller,
// from this request's X-Recall-Principal header) and the database as it
// is now: open in open and disabled mode and for admin, an accepted
// caller's visible set, or a refusal. There is no availability provider,
// query-log capture or request ID: the tool is served whenever
// the database is readable. The binding computes no visibility.
func buildPosterConversationsClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
	return func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
		return core.PosterConversations(ctx, rt.Store, req, core.GatedVisibility(rt.Deployment))
	}
}

// buildConversationMembersClosure binds the Runtime's store handle into
// the core.ConversationMembers closure recall_conversation_members
// consumes, under the same caller gate as
// buildPosterConversationsClosure.
func buildConversationMembersClosure(rt *serve.Runtime) func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
	return func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
		return core.ConversationMembers(ctx, rt.Store, req, core.GatedVisibility(rt.Deployment))
	}
}

// buildFetchClosure binds only the Runtime store and deployment. Core checks
// the current request's caller on every call, without an availability gate.
func buildFetchClosure(rt *serve.Runtime) mcp.FetchFunc {
	return func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error) {
		return core.Fetch(ctx, rt.Store, req, core.GatedVisibility(rt.Deployment))
	}
}

// buildTopicUsageClosure binds the Runtime into the core.TopicUsage
// closure recall_topic_usage consumes. Topic closures are built here
// beside buildQueryClosure and attach only what the operation uses: the
// runtime's store, the deployment serve resolved at start with the admin
// secret it loaded (the caller is classified against that start-time
// deployment, so a config edit reaches it only at the next start), the
// topics.yaml snapshot loaded at start, and the database probe of the
// availability probes, plus the resolved query-log switch, diagnostics writer
// and MCP label for shared core logging. They never attach core.WithAvailability, the
// ingest gate or the embedder gate (a TopicOption cannot carry them), so
// a model upgrade, an upgrade-in-progress status, a down chunker, a
// missing ingest source and connector health never refuse a Topic call:
// with the database probe down every call gets exactly "database unavailable".
// Semantic and hybrid search also consult the embedder probe. Later Topic
// operations add their closures beside this one (buildTopicAddClosure and
// the read closures follow).
func buildTopicUsageClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicUsageFunc {
	return func(ctx context.Context, req core.TopicRequest) (core.TopicUsageResult, error) {
		return core.TopicUsage(ctx, rt.Store, req,
			topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// buildTopicAddClosure binds the Runtime into the core.TopicAdd closure
// recall_topic_add consumes, on the same footing as buildTopicUsageClosure:
// the runtime's store, the start-time deployment and topics.yaml snapshot,
// and only the database probe. It attaches no message availability gate,
// no ingest gate and no embedder gate, so an add answers with the chunker
// down and with a model upgrade recorded. The request's context reaches
// core unchanged, so a cancelled call or a closed session reaches a staged
// add's flow.
func buildTopicAddClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicAddFunc {
	return func(ctx context.Context, req core.TopicAddRequest) (core.TopicAddResult, error) {
		return core.TopicAdd(ctx, rt.Store, req,
			topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// buildTopicRemoveClosure and buildTopicDeleteClosure bind the Runtime into
// the core.TopicRemove and core.TopicDelete closures recall_topic_remove and
// recall_topic_delete consume, on the same footing as buildTopicAddClosure:
// the runtime's store, the start-time deployment and topics.yaml snapshot,
// and only the database probe; no availability, ingest or embedder gate. The
// request's context reaches core unchanged, so a client that goes away during
// a staged remove abandons its stage.
func buildTopicRemoveClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicRemoveFunc {
	return func(ctx context.Context, req core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
		return core.TopicRemove(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// buildTopicAliasAddClosure and buildTopicAliasRemoveClosure bind the Runtime
// into the core.TopicAliasAdd and core.TopicAliasRemove closures
// recall_topic_alias_add and recall_topic_alias_remove consume, on the same
// footing as buildTopicRemoveClosure: the runtime's store, the start-time
// deployment and topics.yaml snapshot, and only the database probe; no
// availability, ingest or embedder gate. The request's context reaches core
// unchanged, so a client that goes away during a staged alias add abandons its
// stage.
func buildTopicAliasAddClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicAliasAddFunc {
	return func(ctx context.Context, req core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
		return core.TopicAliasAdd(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

func buildTopicAliasRemoveClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicAliasRemoveFunc {
	return func(ctx context.Context, req core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
		return core.TopicAliasRemove(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// buildTopicMergeClosure passes the request context through to core so a
// cancelled call, ended session or dropped HTTP request abandons its stage.
// Like the other Topic closures, it attaches only Topic configuration,
// deployment and the database probe, with no message or embedding gate.
func buildTopicMergeClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicMergeFunc {
	return func(ctx context.Context, req core.TopicMergeRequest) (core.TopicMergeResult, error) {
		return core.TopicMerge(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

func buildTopicDeleteClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicDeleteFunc {
	return func(ctx context.Context, req core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
		return core.TopicDelete(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// buildTopicGetClosure, buildTopicListClosure, buildTopicOwnersClosure and
// buildTopicSearchClosure bind the Runtime into the core.TopicGet,
// core.TopicList, core.TopicOwners and core.TopicSearch closures the Topic read tools consume, on the same
// footing as buildTopicUsageClosure: the runtime's store, the start-time
// deployment and topics.yaml snapshot (list's usage limits come from it),
// and the database probe. They attach no message availability gate,
// no ingest gate and no embedder gate; cursors are core's, and serve holds no
// state for them. Search also receives the raw runtime embedder and its
// probe; core alone decides when to consult them at tier 6.
func buildTopicGetClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicGetFunc {
	return func(ctx context.Context, req core.TopicGetRequest) (core.TopicGetResult, error) {
		return core.TopicGet(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

func buildTopicListClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicListFunc {
	return func(ctx context.Context, req core.TopicListRequest) (core.TopicListResult, error) {
		return core.TopicList(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

func buildTopicSearchClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicSearchFunc {
	return func(ctx context.Context, req core.TopicSearchRequest) (core.TopicSearchResult, error) {
		opts := append(topicOptions(rt, diag, queryLoggingEnabled),
			core.WithTopicSemanticSearch(rt.SemanticSearchEnabled()),
			core.WithTopicSearchEmbedder(rt.Embedder, rt.TopicEmbedderProbe))
		return core.TopicSearch(ctx, rt.Store, req, opts...)
	}
}

func buildTopicOwnersClosure(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) mcp.TopicOwnersFunc {
	return func(ctx context.Context, req core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
		return core.TopicOwners(ctx, rt.Store, req, topicOptions(rt, diag, queryLoggingEnabled)...)
	}
}

// topicOptions are the runtime and logging options every Topic closure
// attaches; core owns every capture decision.
func topicOptions(rt *serve.Runtime, diag io.Writer, queryLoggingEnabled bool) []core.TopicOption {
	return []core.TopicOption{
		core.WithTopicDeployment(rt.Deployment),
		core.WithTopicsConfig(rt.TopicsConfig),
		core.WithTopicDatabaseProbe(rt.TopicDatabaseProbe),
		core.WithTopicQueryLogging(queryLoggingEnabled),
		core.WithTopicQueryLogDiagnostics(diag),
		core.WithTopicSurface(core.SurfaceMCP),
	}
}

// buildMCPDeps assembles the MCP surface's Deps from the shared
// closures. The surface owns its own function-type aliases; the shared
// builders above keep the wiring DRY without dragging a shared package
// into existence.
// The rejection recorder is passed through pre-built (constructed in
// RunE over rt.Store, the resolved cap, and stderr) rather than
// assembled here: unlike the query/annotate/status closures it depends
// on the resolved retention cap and the RECALL_QUERY_LOG gate, both of
// which live in RunE. A nil recorder (logging off) threads straight into
// mcp.Deps, where nil means NOT INSTALLED. diag also receives the MCP
// surface's recovered-panic entries.
func buildMCPDeps(rt *serve.Runtime, prov core.StatusProvider, diag io.Writer, queryLoggingEnabled bool, recordRejection mcp.RejectionRecorderFunc) mcp.Deps {
	return mcp.Deps{
		Query:               buildQueryClosure(rt, core.SurfaceMCP, diag, queryLoggingEnabled),
		Annotate:            buildAnnotateClosure(rt),
		Status:              buildStatusClosure(rt, prov),
		PosterList:          buildPosterListClosure(rt),
		PosterGet:           buildPosterGetClosure(rt),
		PosterLookup:        buildPosterLookupClosure(rt),
		PosterConversations: buildPosterConversationsClosure(rt),
		ConversationMembers: buildConversationMembersClosure(rt),
		Fetch:               buildFetchClosure(rt),
		TopicUsage:          buildTopicUsageClosure(rt, diag, queryLoggingEnabled),
		TopicAdd:            buildTopicAddClosure(rt, diag, queryLoggingEnabled),
		TopicRemove:         buildTopicRemoveClosure(rt, diag, queryLoggingEnabled),
		TopicDelete:         buildTopicDeleteClosure(rt, diag, queryLoggingEnabled),
		TopicGet:            buildTopicGetClosure(rt, diag, queryLoggingEnabled),
		TopicList:           buildTopicListClosure(rt, diag, queryLoggingEnabled),
		TopicOwners:         buildTopicOwnersClosure(rt, diag, queryLoggingEnabled),
		TopicSearch:         buildTopicSearchClosure(rt, diag, queryLoggingEnabled),
		TopicAliasAdd:       buildTopicAliasAddClosure(rt, diag, queryLoggingEnabled),
		TopicAliasRemove:    buildTopicAliasRemoveClosure(rt, diag, queryLoggingEnabled),
		TopicMerge:          buildTopicMergeClosure(rt, diag, queryLoggingEnabled),
		RecordRejection:     recordRejection,
		Diagnostics:         diag,
	}
}

// buildStatusClosure binds the provider into the shared
// core.Status closure the MCP surface consumes. Kept alongside the
// query / annotate closure builders so the surface Deps types stay
// symmetric and the provider is threaded through a single seam.
//
// caller scoping: the MCP status's one seam for it. Per request,
// core classifies the request's own declaration (caller, from this
// request's X-Recall-Principal header) in the deployment serve resolved
// at start (rt.Deployment, with the admin secret and visibility.yaml
// serve read once at start, so recall_status reports its mode and never a
// state resolved later), resolves it against the database as it is now,
// and reads the conversation rows it may see from serve's store. The
// binding computes no scoping; status never refuses.
func buildStatusClosure(rt *serve.Runtime, prov core.StatusProvider) func(ctx context.Context, caller core.CallerDeclaration) availability.Status {
	return func(ctx context.Context, caller core.CallerDeclaration) availability.Status {
		aud := rt.Deployment.StatusAudience(ctx, rt.Store, caller)
		return core.Status(ctx, prov, aud)
	}
}

// resolveShutdownGrace reads the ShutdownGraceEnvVar test seam and
// returns the effective Phase 2 drain budget. Any absent or
// invalid value falls back to DefaultShutdownGrace — a mis-set
// environment must not silently shrink an operator's drain window.
func resolveShutdownGrace() time.Duration {
	raw := os.Getenv(ShutdownGraceEnvVar)
	if raw == "" {
		return DefaultShutdownGrace
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return DefaultShutdownGrace
	}
	return d
}

// runtimeTeardown is serve's one ordered teardown of the runtime.
// rt.Close stops the runtime's own workers before it closes the
// store, but the upgrade engine runs outside the runtime and writes
// into the same store, so serve stops it first: run cancels the run
// context, waits for every tracked writer to return, and only then
// closes the runtime. Serve runs it on every
// exit path, each Phase 1 / Phase 2 exit explicitly and every early
// return through its deferred call.
type runtimeTeardown struct {
	cancelRun    context.CancelFunc
	closeRuntime func() error
	// stderr receives the one line naming the writers left behind
	// when the bound runs out (leftBehindLine). Nil writes nothing.
	stderr  io.Writer
	writers []storeWriter

	ran      bool
	stopped  bool
	closeErr error
}

// storeWriter is one tracked writer: a goroutine outside the runtime
// that writes into the store.
type storeWriter struct {
	// name is what the left-behind line calls the writer.
	name string
	// stopped closes once the goroutine has returned.
	stopped <-chan struct{}
}

// unnamedStoreWriter is the name track gives a writer.
const unnamedStoreWriter = "a store writer"

// trackNamed adds a writer under name, which the left-behind line
// uses: stopped closes once a goroutine outside the runtime that
// writes into the store has returned. A nil channel (the writer was
// never started) is ignored.
func (t *runtimeTeardown) trackNamed(name string, stopped <-chan struct{}) {
	if stopped != nil {
		t.writers = append(t.writers, storeWriter{name: name, stopped: stopped})
	}
}

// track adds a writer as trackNamed does, under unnamedStoreWriter.
// Serve names each of its writers with trackNamed.
func (t *runtimeTeardown) track(stopped <-chan struct{}) {
	t.trackNamed(unnamedStoreWriter, stopped)
}

// leftBehindLine is the stderr line run writes when writers are still
// running at the bound; %s is their names joined with " and ". The
// exit's error is unchanged by it: an upgrade or host error still
// takes precedence over the forced exit, so this line is the one
// place a left-behind writer is always named.
const leftBehindLine = "recall serve: %s still running at shutdown grace; closing store anyway\n"

// run cancels the run context, waits for every tracked writer until
// bound is done, then closes the runtime. It reports whether every
// writer stopped in time, and Close's error. A writer still running
// when bound is done is left behind: run writes leftBehindLine naming
// every such writer to stderr, Close runs anyway so a wedged writer
// cannot hold the process past the shutdown grace, and stopped is
// false. A writer that has already returned counts as stopped even
// when bound is already done. Only the first call tears down; a later
// call (the deferred one, after an exit has torn down) returns the
// first call's result without waiting, writing or closing again.
func (t *runtimeTeardown) run(bound context.Context) (stopped bool, closeErr error) {
	if t.ran {
		return t.stopped, t.closeErr
	}
	t.ran = true
	t.cancelRun()
	running := awaitWriters(bound, t.writers)
	t.stopped = len(running) == 0
	if !t.stopped && t.stderr != nil {
		fmt.Fprintf(t.stderr, leftBehindLine, strings.Join(running, " and "))
	}
	t.closeErr = t.closeRuntime()
	return t.stopped, t.closeErr
}

// awaitWriters waits for every writer to return until bound is done,
// and returns the names of those still running then, in tracking
// order (none when they all returned). Each writer is checked without
// blocking first, so one that has already returned is never reported
// as left behind just because bound is done too (the select below
// picks at random between ready cases). Once bound is done, each
// remaining writer is only checked, never waited for.
func awaitWriters(bound context.Context, writers []storeWriter) (running []string) {
	for _, w := range writers {
		select {
		case <-w.stopped:
			continue
		default:
		}
		select {
		case <-w.stopped:
		case <-bound.Done():
			running = append(running, w.name)
		}
	}
	return running
}
