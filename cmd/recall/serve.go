package main

// `recall serve` binding (SR-7.2, E10 Task 1 subtask hk). This file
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
// Slack tail and upgrade engine stop → workers stop → store
// close), exit 0.
//
// Second SIGINT or SIGTERM, OR the bounded shutdown-grace timer:
// abandon the drain, exit non-zero. The "second signal or bounded
// drain timeout forces exit non-zero" pin comes from the ticket's
// acceptance criteria.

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
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/upgrade"
)

// coreEmbedderProber adapts a core.Embedder to config.Prober. Startup
// (E15 t3.o7w.zn.3b.fy) probes the TEI backend BEFORE the store is
// opened; the adapter lets the config loader stay decoupled from
// internal/core while cmd/recall's existing embedder resolver stays the
// single source of truth for backend selection.
//
// # Unreachable → indeterminate
//
// A core.BackendUnreachableError (dial refused, 5xx, TLS handshake,
// context cancellation during dial, timeout) is a TRANSPORT failure,
// not a "the backend cannot serve this model" verdict — see
// team-lead's ruling on E15 fault iii. The adapter wraps unreachable
// errors in config.ErrProbeUnreachable so the loader can detect the
// case via errors.Is and skip fault iii/iv rather than refuse startup.
// E14's availability aggregator then reports the embedder-down state
// at runtime, matching the pre-E15 "come up degraded" contract.
type coreEmbedderProber struct{ e core.Embedder }

// ProbeModel satisfies config.Prober.
func (a coreEmbedderProber) ProbeModel(ctx context.Context) (string, int, error) {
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
// Flag surface (t3.o7w.w7.8u.hk):
//
//	--mcp-port    loopback TCP port for the MCP Streamable HTTP
//	              surface. The bind host is hard-coded to 127.0.0.1
//	              inside internal/mcp, so this flag names the port
//	              ONLY — no non-loopback bind is expressible.
//	--log-level   operator-visible log verbosity. Accepted today
//	              for interface stability; wired into a structured
//	              logger in a later task.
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
			_ = logLevel // accepted for interface stability; wired in a later task.

			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			// E15 t3.o7w.zn.3b.fy: model_config.yaml is startup's
			// earliest failure gate — it fires BEFORE the store is
			// opened and BEFORE any upgrade routing. Each of the four
			// refusal cases prints an operator-facing stderr line and
			// exits non-zero via main. No fault case touches the DB
			// or writes upgrade state.
			//
			// The Prober is a TEI (or fake) client resolved via the
			// same env-var seam OpenRuntime will use for the workers;
			// resolving here and again inside OpenRuntime is a small
			// double-cost paid once at startup so this file stays free
			// of the *store.Store handle the routing decision needs.
			// SR-3 query-log switch, resolved ONCE per process at
			// startup. Unlike the embedder's degrade-and-continue
			// posture, an invalid RECALL_QUERY_LOG HARD-FAILS the
			// command here (SR-4): a misconfigured audit knob must not
			// silently fall through to the default. The resolved
			// boolean threads into every surface's query closure below
			// so every binding inherits the same capture setting.
			queryLoggingEnabled, err := config.ResolveQueryLogging()
			if err != nil {
				return err
			}

			// SR-6.1 invocation-log retention cap, resolved ONCE per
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

			// SR-3.4 config gate (connectors.yaml, visibility.yaml and
			// the cross-file rule between them), BEFORE the store is
			// opened or migrated, before startup routing and before any
			// worker, tail or listener starts. The load is read-only:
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
			// written. Serve reads both files once, here (SR-3.2,
			// SR-3.3): the snapshot rides on rt.Deployment for the
			// process lifetime, and nothing re-reads, stats or watches
			// either file afterwards, so an edit or a deletion changes
			// nothing until the next start. The topics.yaml gate
			// (SR-4.2) follows immediately, still before the store
			// opens and before the embedder is first contacted.
			deploymentConfig, err := core.LoadDeploymentConfig(cmd.Context(), stateDir)
			if err != nil {
				return err
			}

			// SR-4.2 topics.yaml gate (the per-owner Topic caps), read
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
			_ = topicsConfig // no consumer yet; later Topic wiring reads this snapshot.

			mcProber, err := resolveEmbedder()
			if err != nil {
				return fmt.Errorf("resolve embedder for model_config probe: %w", err)
			}
			mcResult, err := config.LoadModelConfig(
				cmd.Context(), stateDir, serve.RequiredEmbeddingDim,
				coreEmbedderProber{e: mcProber},
			)
			if err != nil {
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
			rt, err := serve.OpenRuntime(runCtx, stateDir, stderr)
			if err != nil {
				return err
			}
			// teardown is the one place the runtime closes
			// (runtimeTeardown): it cancels runCtx, waits for the
			// goroutines outside the runtime that write into the
			// store (the Slack tail and the upgrade engine, tracked
			// below as they start), and only then closes the
			// runtime. Every Phase 1 / Phase 2 exit runs it within
			// the shutdown grace. This deferred call covers every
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

			// SR-13 deployment, resolved ONCE for the process lifetime
			// from the config validated above: a valid file declaring an
			// instance sets the enforcement latch durably. The result
			// stays on rt.Deployment, fixed until the next start: the
			// MCP query and annotate closures gate on it and
			// recall_status reports its mode and admin-secret state.
			if _, err := rt.ResolveDeployment(runCtx, deploymentConfig); err != nil {
				return err
			}
			// SR-15.1 admin secret, loaded ONCE at start and only in a
			// connector deployment (open mode never touches the
			// secrets file). A rejected or insecure secret writes its
			// fixed message here and serve keeps running with admin
			// disabled. The secret rides on rt.Deployment into the MCP
			// query and annotate closures (buildMCPDeps), whose access
			// gate is its one reader, and recall_status reports its
			// state; its value never renders (config.Secret).
			rt.Deployment = loadAdminSecret(rt.Deployment, stateDir, stderr, "recall serve:")
			// SR-13.1: in disabled mode (enforce: false in a connector
			// deployment) every start writes the fixed warning line to
			// stderr; recall_status carries it in-band.
			warnDisabledMode(rt.Deployment, stderr, "recall serve:")

			// SR-7 rejection recorder, gated on the SAME RECALL_QUERY_LOG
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
			// failure (SR-1.3) so a bad record never disturbs the served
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

			// E15 t3.o7w.zn.3b.kc: startup routing. Now that the DB
			// is open, compare the operator-declared config model
			// against the DB's recorded active model and the durable
			// upgrade-state row (owned by E14's schema). Route to one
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
			//                     model mid-upgrade (b.8cm): clear the
			//                     upgrade-state row, delete the abandoned
			//                     target's partial vectors, and proceed
			//                     as a normal startup.
			decision, err := startup.DecideStartup(
				runCtx,
				mcResult.Config.EmbeddingModel,
				rt.Store,
				availability.NewUpgradeStateReader(rt.Store.DB()),
			)
			if err != nil {
				return err
			}
			// E15 Task 3 (t3.o7w.zn.yg.e1) concurrent-host restructure.
			//
			// The pre-Task-3 shape ran upgrade.Run() synchronously
			// BEFORE host.Run, so the MCP surface was not responsive
			// during the upgrade window. SR-4.2 + this task's acceptance
			// criteria require the OPPOSITE: the surfaces MUST be up
			// during the window so a caller (operator, dashboard, MCP
			// client) receives the SR-8 status (live done/total) and
			// the byte-identical "upgrade in progress" refusal on
			// every query / annotate hit.
			//
			// New shape:
			//
			//   1. Route + validate (log lines, ensure embedder is
			//      available for upgrade paths).
			//   2. Prepare Slack tail construction WITH startPaused =
			//      isUpgradePath, so E13's Tail.Disconnect() fires
			//      before Tail.Run enters the connect loop (D5 "stop
			//      the tail after durable state"). EnterUpgradeMode is
			//      the durable-state write; it happens INSIDE the
			//      upgrade goroutine launched below, but the tail is
			//      constructed paused before that goroutine starts so
			//      it never dials Slack during the window.
			//   3. Build availability probes, bind rt.Availability +
			//      rt.SetSinkAvailability. This yields byte-identical
			//      refusal reasons on both surfaces (SR-4.2 D4)
			//      including on the durable canonical record (live
			//      done/total via UpgradeStateReader on every Status()).
			//   4. Launch host.Run in a goroutine (MCP surface up).
			//   5. If upgrade path: launch upgrade.Run in a goroutine.
			//      On a nil return, call tail.Reconnect() so E13's
			//      OnConnect gap-repair pass fires (D5 restarts the
			//      tail only after the flip commits and the deletion
			//      pass has run, whether or not the deletion
			//      succeeded). On failure, do NOT Reconnect and drive
			//      teardown with the causal error. Aborted upgrade →
			//      the flip has not committed → with model_config.yaml
			//      unchanged, the next boot routes back into the
			//      upgrade (KindResumeUpgrade once the in-progress row
			//      is written) and inherits the same
			//      tail-paused-until-completion invariant.
			isUpgradePath := decision.Kind == startup.KindUpgrade || decision.Kind == startup.KindResumeUpgrade
			var upgradeDeps upgrade.EngineDeps
			var upgradeParams upgrade.Params
			switch decision.Kind {
			case startup.KindNormalStartup:
				fmt.Fprintf(stderr, "recall serve: startup routing: normal (active=%q)\n",
					decision.PriorActiveModelID)
				// Orphan cleanup (E15 Epic Task 2, subtask 3p): a
				// prior process may have crashed between the flip
				// commit and the deferred deletion pass, leaving
				// vec0 rows tagged with a superseded model_id. The
				// SR-1.4 KNN filter keeps them unreachable, but the
				// epic's "zero old-model rows" acceptance requires
				// they be removed on the next boot. Idempotent — a
				// no-op when nothing to clean.
				if err := upgrade.OrphanCleanup(runCtx, rt.Store); err != nil {
					fmt.Fprintf(stderr, "recall serve: orphan cleanup: %v\n", err)
				}
			case startup.KindFirstRunInit:
				fmt.Fprintf(stderr, "recall serve: startup routing: first-run initialization (active=%q, D6)\n",
					decision.ConfigModelID)
			case startup.KindCancelUpgrade:
				// b.8cm rollback: resuming could never finish (the
				// engine cannot re-embed under, or flip to, the model
				// that is already active), so cancel the pending
				// upgrade and serve on the active model. A failure to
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
				// probed successfully (mcResult); a nil Embedder here
				// is a wiring gap, not an operator-recoverable state.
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
				}
				upgradeParams = upgrade.Params{
					OldModelID: decision.PriorActiveModelID,
					NewModelID: decision.ConfigModelID,
				}
			default:
				return fmt.Errorf("unrecognized startup decision: %s", decision.Kind)
			}

			// Cold-start Slack backfill (t3.o7w.ve.cf.2m) — skipped
			// during upgrade windows: cold-start only fires when the
			// store holds zero source=slack items, which by definition
			// is not the case for KindUpgrade/KindResumeUpgrade (both
			// require a pre-existing corpus to re-embed). The
			// MaybeColdStartBackfill probe short-circuits internally,
			// but skipping the call entirely during upgrade paths
			// makes the D5 tail-window boundary crisp — no ingest
			// side-effects run during the window.
			if !isUpgradePath {
				if err := rt.MaybeColdStartBackfill(runCtx, slack.Source, buildSlackBackfill(stateDir, stderr)); err != nil {
					fmt.Fprintf(stderr, "recall serve: slack cold-start backfill skipped: %v\n", err)
				}
			}

			// Slack Socket Mode tail (E13 t3.o7w.jy.qa.4a). Wiring
			// policy: if neither Slack credential is configured the
			// tail is silently skipped so non-Slack deployments keep
			// working (E12 shipped backfill as CLI-only; serve must
			// still come up without the tail). If EITHER credential
			// is configured we treat the tail as intentional and
			// fail fast on validation errors — a partially configured
			// tail is almost always an operator mistake and silently
			// dropping it would hide the misconfiguration until the
			// next Slack message went missing.
			//
			// E15 Task 3 D5: when the process boots into an upgrade
			// window (KindUpgrade/KindResumeUpgrade), the tail is
			// constructed with startPaused=true so slack.Tail.Disconnect()
			// fires BEFORE the supervisor's connect loop begins. The
			// tail never dials Slack until the upgrade goroutine below
			// completes and calls tail.Reconnect() — E13's OnConnect
			// then triggers gap-repair, which catches Slack up on
			// anything posted during the window.
			tail, tailStopped, tailFatal, tailHealth, err := startSlackTail(runCtx, rt, stateDir, stderr, isUpgradePath)
			if err != nil {
				return err
			}
			// The tail writes into the store, so every teardown from
			// here on (the early return below when StartConnectors
			// fails, and every Phase 1 / Phase 2 exit) waits for it
			// to stop before the runtime closes. Tail.Run returns only
			// when runCtx is cancelled (or on a terminal error), which
			// the teardown does first. No-op without a tail.
			teardown.trackNamed("Slack tail", tailStopped)

			// SR-8 availability provider for the resident-process
			// surfaces. Built AFTER the tail so its live composite is
			// available; a nil tailHealth (no Slack credentials
			// configured) probes down with ReasonTailDown, which is
			// the correct "ingest not running" answer — except in a
			// connector deployment, where the tail signal does not
			// apply without a configured tail (SR-14.3) and the
			// enabled instances' durable health drives the ingest
			// path instead.
			availProbes := rt.BuildAvailabilityProbes(tailHealth, stderr)

			// Query gate wiring (SR-4.2): the serve path's query
			// closure passes the same provider through
			// core.WithAvailability so every query — on any binding —
			// inherits the pre-dispatch refusal gate.
			rt.Availability = availProbes

			// SR-8 ingest-refusal gate wiring (E15 D4): late-bind the
			// SAME provider onto the runtime's canonical ingest sink
			// so the tail dispatcher's Emit path (and cold-start
			// backfill / gap repair, which pull the same cached sink)
			// refuses ingest events during the upgrade window with
			// the SAME reason string every query mode returns. The
			// tail is stopped for the duration of the window by the
			// D5 ordering below; this gate is the belt-and-braces
			// backstop for any Emit that races the durable state.
			rt.SetSinkAvailability(availProbes)

			// SR-4.2 connector scheduler: one cycle loop per enabled
			// instance of the config loaded at start, emitting through
			// the sink whose gate was just bound (on the upgrade paths
			// too: the gate holds messages back during the window while
			// membership and poster refresh continue, SR-4.4). Open
			// mode starts nothing. The scheduler is a runtime worker,
			// so rt.Close stops it first, within the shutdown grace.
			if err := rt.StartConnectors(runCtx, stderr, serve.WithConnectorBaseURL(connectorBaseURL)); err != nil {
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

			// Upgrade engine goroutine (E15 Task 3 concurrent path).
			// Only launched for KindUpgrade / KindResumeUpgrade; a nil
			// channel in the Phase-1 select below is dead-branch for
			// non-upgrade paths so we never spuriously observe
			// upgradeDone. The engine's first stage EnterUpgradeMode
			// installs (fresh) or preserves (resume) the durable
			// upgrade-state row BEFORE any re-embed batch runs, which
			// is exactly the D5 "durable state written first" ordering
			// — the tail was already Disconnected at construction time
			// above, so the "then stop the tail" side of D5 is
			// satisfied by the time this goroutine begins its work.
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

			// tailErr / upgradeErr capture terminal errors from the
			// two long-running subsystems so a Phase 2 exit through
			// the runDone / timer / second-signal paths still surfaces
			// the causal error rather than a bland "context canceled":
			//
			//   - tailErr: Slack tail rejected the app-level token
			//     (slack.TerminalAuthError). Same handling as pre-Task-3.
			//   - upgradeErr: upgrade engine returned a HaltError (SR-4.2
			//     never-wedge exit — TEI failure post-probe) or any
			//     other failure. Run returns an error only while the
			//     flip has not committed, so the active model is
			//     unchanged and, with model_config.yaml unchanged, the
			//     next boot routes back into the upgrade:
			//     KindResumeUpgrade once the in-progress row has been
			//     written, KindUpgrade before that. A failed
			//     superseded-model deletion after the flip is not an
			//     error: Run logs it and returns nil.
			var tailErr error
			var upgradeErr error

			// hostErr is host.Run's return value, set once the host
			// has returned (hostReturned): in Phase 1 on its own, or
			// in the Phase 2 drain.
			var hostErr error
			hostReturned := false

			// Phase 1: wait for the first signal, an early host exit
			// (startup failure or steady-state surface error), a
			// terminal Slack-tail error, or (upgrade path only) the
			// upgrade engine returning. Upgrade success is a state
			// TRANSITION not a shutdown — we release the tail via
			// Reconnect and re-enter the select to keep serving.
			// Upgrade failure is a shutdown trigger analogous to
			// tailFatal.
			for {
				select {
				case hostErr = <-runDone:
					// Host returned on its own (a startup failure such
					// as a refused MCP bind, or a steady-state surface
					// error). Nothing is left to drain, so Phase 2's
					// drain is skipped; the teardown after it cancels
					// runCtx, so the workers, connector scheduler, tail
					// and upgrade engine stop their in-flight work, and
					// the error (if any) surfaces after it.
					hostReturned = true
				case err := <-tailFatal:
					// Slack tail rejected: drive the same graceful
					// shutdown path as SIGTERM (cancel runCtx, drain
					// host in Phase 2), then return the tail error so
					// the process exits non-zero with the credential
					// named in the error message.
					fmt.Fprintf(stderr, "recall serve: slack tail terminal error: %v; shutting down\n", err)
					tailErr = err
					cancelRun()
				case err := <-upgradeDone:
					// Upgrade engine goroutine returned.
					upgradeDone = nil // dead-branch subsequent iterations
					if err == nil {
						// Success: the flip has committed and the
						// superseded-model deletion pass has run (a
						// failure there is logged by the engine and
						// left to the next start on the new model), or
						// the target was already active — nothing to
						// flip — and the durable row was cleared. D5
						// restarts the tail only after the flip
						// commits and the deletion pass has run —
						// release the paused supervisor here; E13's
						// OnConnect will fire the gap-repair pass on
						// the first successful Socket Mode connect,
						// catching Slack up on anything posted during
						// the window.
						fmt.Fprintln(stderr, "recall serve: upgrade complete; releasing Slack tail")
						if tail != nil {
							tail.Reconnect()
						}
						continue
					}
					// Upgrade failure: log, capture as the exit cause,
					// drive graceful shutdown. HaltError gets the
					// SR-4.2 never-wedge log line; every other error
					// surfaces verbatim through Phase 2. The tail stays
					// paused (we never call Reconnect on the failure
					// branch) so an operator-visible re-boot into the
					// upgrade inherits the same tail-disconnected
					// posture — D5's "aborted upgrade leaves the tail
					// stopped across the next startup" invariant is
					// upheld structurally: the flip has not committed
					// (see upgradeErr above), so with model_config.yaml
					// unchanged DecideStartup on the next boot routes
					// back into this same code path.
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
			// Phase 1), give the Slack tail and the upgrade engine
			// what is left of the grace to return, and only then stop
			// the workers and close the store, so neither writes into
			// a closed store. On a drained exit it runs after the
			// coordinator returned, so the workers' Stop does not race
			// the host's shutdown. A tail or engine still running when
			// the grace runs out is left behind: the teardown writes
			// one stderr line naming it (leftBehindLine), the store
			// closes anyway, and the exit is forced. The line is the
			// only report of it when an upgrade, tail or host error
			// takes precedence below.
			stopped, closeErr := teardown.run(bound)
			if !stopped && forced == nil {
				forced = fmt.Errorf("graceful shutdown exceeded %s; forcing exit", grace)
			}

			// Causality precedence for the exit: an upgrade failure or
			// tail-terminal error is the real reason the host is
			// unwinding; a benign ctx-cancel return from the host
			// itself masks that. Upgrade wins over tail (upgrade
			// failure cancels runCtx which then cancels the tail on
			// the way out), but both trump the host's return value. A
			// host error other than ctx-cancel comes next, then a
			// forced exit; Close's error surfaces only when the host
			// returned nil and the exit was not forced.
			if upgradeErr != nil {
				return upgradeErr
			}
			if tailErr != nil {
				return tailErr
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
		"log verbosity (info, warn, error); reserved for the structured-logger wiring in a later task")
	return cmd
}

// cancelledUpgradeSummary describes a cancelled upgrade for the
// startup-routing log line: its target, its progress, and what became
// of its partial vectors. deleted is the model IDs whose vectors
// upgrade.CancelPendingUpgrade deleted; cleanupFailed means deleting
// them failed after the cancellation took effect (the caller logs the
// cause on its own line), so deleted may be incomplete.
//
// target is the target model the upgrade-state row recorded at entry
// (b.uei). The summary always names it, and says whether its partial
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
// surface (SR-3.1): buildMCPDeps calls it with its own core.Surface
// constant, so each surface's closure is identical EXCEPT for the
// surface label it attaches via core.WithSurface — one closure per
// surface differing only in that label. The embedder is
// attached via core.WithEmbedder only when it resolved cleanly at
// startup (a nil Embedder means semantic / hybrid modes will get the
// core's own "embedder required" error at request time, which is the
// same degradation posture the Runtime uses for the embed / chunk
// workers).
//
// Keeping this closure construction in cmd/recall — not inside
// internal/mcp — preserves the E10 binding constraint that a surface
// package imports only core + coretype + config + serve + stdlib
// (+ the MCP SDK for internal/mcp), and is where SR-3.1 attaches the
// surface label so no label logic leaks into the surface package. The
// store handle lives on the Runtime and
// reaches the handlers through closure capture.
func buildQueryClosure(rt *serve.Runtime, surface core.Surface, diag io.Writer, queryLoggingEnabled bool) func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
	return func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
		opts := []core.QueryOption{core.WithSurface(surface)}
		// SR-3 query-log switch, resolved ONCE at serve startup and
		// threaded in here so every surface closure carries the same
		// capture setting; RECALL_QUERY_LOG=off disables all writes.
		opts = append(opts, core.WithQueryLogging(queryLoggingEnabled))
		if rt.Embedder != nil {
			opts = append(opts, core.WithEmbedder(rt.Embedder))
		}
		// SR-3.4 query-log diagnostics: the serve process's log stream
		// (stderr) receives at most one line when a query-log write fails.
		// The enabled/disabled gate is threaded via WithQueryLogging above
		// (RECALL_QUERY_LOG); no other logging logic lives in serve wiring.
		if diag != nil {
			opts = append(opts, core.WithQueryLogDiagnostics(diag))
		}
		// SR-4.2 pre-dispatch refusal gate. Passed at every query
		// call site so no mode (semantic, lexical, hybrid, browse)
		// can bypass the gate when the query path is down. The
		// deployment kind is the one serve resolved at start (a config
		// edit reaches it only at the next start); core's served-modes
		// rule decides from it which modes a degraded query path still
		// serves (SR-14.4). The binding only forwards it.
		if rt.Availability != nil {
			opts = append(opts, core.WithAvailability(rt.Availability))
		}
		opts = append(opts, core.WithDeploymentKind(rt.Deployment.Kind))
		// SR-11.3 caller gate and SR-12.1 visibility decision: this is the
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
// The SR-8 ingest-refusal gate (E15 D4) is threaded through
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
		// Admin-only check, SR-11.3 caller gate and SR-12.1 visibility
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
// core.PosterList closure recall_poster_list consumes (SR-8.4). Unlike
// the query and annotate closures it attaches nothing else: poster
// records are open (SR-8.3), so there is no deployment / access gate, no
// visibility decision, no availability provider, no query-log capture
// and no request ID (SR-8.1). The tool is served whenever the database
// is readable.
func buildPosterListClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
	return func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
		return core.PosterList(ctx, rt.Store, req)
	}
}

// buildPosterGetClosure binds the Runtime's store handle into the
// core.PosterGet closure recall_poster_get consumes (SR-8.5), under the
// same open-records rules as buildPosterListClosure.
func buildPosterGetClosure(rt *serve.Runtime) func(ctx context.Context, posterID string) (core.PosterRecord, error) {
	return func(ctx context.Context, posterID string) (core.PosterRecord, error) {
		return core.PosterGet(ctx, rt.Store, posterID)
	}
}

// buildPosterLookupClosure binds the Runtime's store handle into the
// core.PosterLookup closure recall_poster_lookup consumes (SR-8.6),
// under the same open-records rules as buildPosterListClosure.
func buildPosterLookupClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
	return func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
		return core.PosterLookup(ctx, rt.Store, req)
	}
}

// buildPosterConversationsClosure binds the Runtime's store handle into
// the core.PosterConversations closure recall_poster_conversations
// consumes (SR-8.7). Unlike the open poster closures it carries the
// caller gate: membership is protected. The decision is
// core.GatedVisibility on the deployment serve resolved at start (with
// the admin secret and visibility.yaml serve read once at start), taken
// by core per request against the request's own declaration (req.Caller,
// from this request's X-Recall-Principal header) and the database as it
// is now: open in open and disabled mode and for admin, an accepted
// caller's visible set, or a refusal. There is no availability provider,
// query-log capture or request ID (SR-8.1): the tool is served whenever
// the database is readable. The binding computes no visibility.
func buildPosterConversationsClosure(rt *serve.Runtime) func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
	return func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
		return core.PosterConversations(ctx, rt.Store, req, core.GatedVisibility(rt.Deployment))
	}
}

// buildConversationMembersClosure binds the Runtime's store handle into
// the core.ConversationMembers closure recall_conversation_members
// consumes (SR-8.7), under the same caller gate as
// buildPosterConversationsClosure.
func buildConversationMembersClosure(rt *serve.Runtime) func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
	return func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
		return core.ConversationMembers(ctx, rt.Store, req, core.GatedVisibility(rt.Deployment))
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
// surface's recovered-panic entries (b.f74).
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
		RecordRejection:     recordRejection,
		Diagnostics:         diag,
	}
}

// buildStatusClosure binds the SR-8 provider into the shared
// core.Status closure the MCP surface consumes. Kept alongside the
// query / annotate closure builders so the surface Deps types stay
// symmetric and the provider is threaded through a single seam.
//
// SR-14.2 caller scoping: the MCP status's one seam for it. Per request,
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

// SlackBackfillBinaryEnvVar is the override for the slackdump binary
// path. When set, ExecRunner uses the value as-is; when empty it falls
// back to PATH lookup for "slackdump". Kept a package-level constant so
// the env-var name lives in exactly one place (serve.go, alongside the
// other operator knobs).
const SlackBackfillBinaryEnvVar = "RECALL_SLACKDUMP_BIN"

// SlackTokenEnvVar names the env var that carries the bot token
// slackdump authenticates with (slack.BackfillTokenEnvVar, defined
// beside the tail's token env vars). Injected into the child environment
// as SLACK_TOKEN inside ExecRunner so the token never appears on the
// argv.
const SlackTokenEnvVar = slack.BackfillTokenEnvVar

// SlackDisallowPathEnvVar names the env var that points at the
// operator disallow-list file (see internal/ingest/slack/disallow.go).
// Empty means "no file configured" — every listed channel is admitted.
const SlackDisallowPathEnvVar = "RECALL_SLACK_DISALLOW"

// SlackWorkspaceProbeTimeout bounds the auth.test probe used at
// startup to derive the workspace base URL for permalink construction
// (D1). A hung Slack Web API must never stall the tail's readiness
// path — on timeout the tail comes up with an empty-URL permalinker
// so ingestion proceeds without SourceRef values, and the operator
// sees the warning line.
const SlackWorkspaceProbeTimeout = 10 * time.Second

// buildSlackBackfill returns the closure Runtime.MaybeColdStartBackfill
// will call when the store holds zero source="slack" items. Every
// dependency the coordinator needs is resolved inside the closure so
// wiring errors surface AT COLD-START MOMENT — the operator sees them
// only when backfill would have actually run, not on every serve start.
//
// A missing slackdump binary is surfaced through the returned closure's
// error; MaybeColdStartBackfill's caller in serve's RunE logs it via
// the standard warn path and continues to bring the query surfaces up.
// This matches the Runtime's degradation posture: a missing backend at
// start-up is intentional operator flexibility, not a hard failure.
//
// The ChannelLister is an ExecChannelLister sharing the same
// slackdump binary path and token env the exporter uses. This keeps
// AGPL containment (subprocess only, no library import) while giving
// the coordinator a real per-workspace channel list on the first
// serve — the Epic DONE criterion requires "first recall serve ingests
// all visible non-DM channels", which an empty stub would trivially
// violate. Tests continue to use StubChannelLister via the
// ChannelLister interface seam.
func buildSlackBackfill(stateDir string, stderr io.Writer) func(ctx context.Context, sink ingest.Sink) error {
	return func(ctx context.Context, sink ingest.Sink) error {
		execCfg := backfill.ExecRunnerConfig{
			BinaryPath: os.Getenv(SlackBackfillBinaryEnvVar),
			StateDir:   stateDir,
			Token:      os.Getenv(SlackTokenEnvVar),
		}
		runner, err := backfill.NewExecRunner(execCfg)
		if err != nil {
			return fmt.Errorf("slack backfill runner: %w", err)
		}
		lister, err := backfill.NewExecChannelLister(execCfg)
		if err != nil {
			return fmt.Errorf("slack backfill lister: %w", err)
		}
		marks, err := backfill.LoadMarks(runner.StagingRoot())
		if err != nil {
			return fmt.Errorf("slack backfill marks: %w", err)
		}
		disallow := &slack.DisallowSource{Path: os.Getenv(SlackDisallowPathEnvVar)}
		coord, err := backfill.NewCoordinator(backfill.Config{
			Runner:   runner,
			Lister:   lister,
			Disallow: disallow,
			Marks:    marks,
			Sink:     sink,
		})
		if err != nil {
			return fmt.Errorf("slack backfill coordinator: %w", err)
		}
		res, err := coord.Run(ctx)
		if err != nil {
			return fmt.Errorf("slack backfill run: %w", err)
		}
		// Operator-facing summary. Individual per-channel errors do
		// not abort the pass by design (see coordinator.go); a
		// summary at the end lets a curious operator grep the log
		// without spelunking through the internal Result shape.
		fmt.Fprintf(stderr, "recall serve: slack cold-start backfill: listed=%d skipped=%d walked=%d\n",
			res.ChannelsListed, res.ChannelsSkipped, res.ChannelsWalked)
		for _, o := range res.Outcomes {
			if o.Err != nil {
				fmt.Fprintf(stderr, "recall serve: slack backfill channel %s: %v\n", o.ChannelID, o.Err)
			}
		}
		return nil
	}
}

// startSlackTail resolves Slack Socket Mode credentials from the
// environment and, when configured, launches the supervised tail
// (internal/ingest/slack.Tail) as a goroutine tied to runCtx. Returns
// a done channel that closes once the tail goroutine, its dispatch
// consumer and any gap-repair pass have all returned (wait on it
// before closing the store, since all three write into it, and so the
// process does not leak them on shutdown).
//
// Return value semantics:
//
//   - (nil, nil, nil): no Slack credentials configured; tail is
//     disabled and the process is expected to run without it. This
//     preserves the existing "serve up without Slack" contract E12
//     established for backfill-only deployments.
//   - (done, fatal, nil): tail wired and running. Wait on done at
//     shutdown, before the store closes, so the goroutines are joined
//     (no leak, no write into a closed store). Read fatal in
//     the main select loop — a receive means the tail hit a terminal
//     handshake failure (Slack rejected the credential) and the
//     process must shut down and exit non-zero with the tail's error.
//   - (nil, nil, err): credentials configured but structurally
//     invalid — startup MUST fail non-zero so the operator sees
//     which credential is wrong.
//
// The tail's Events() channel is consumed by a slack.Dispatcher wired
// with the runtime's ingest.Sink, the operator disallow list, a cached
// conversations.info resolver, and a lazily-initialised permalinker
// backed by auth.test. Tail.Run closes the events channel on return so
// the dispatch consumer goroutine exits cleanly on shutdown.
func startSlackTail(ctx context.Context, rt *serve.Runtime, stateDir string, stderr io.Writer, startPaused bool) (*slack.Tail, chan struct{}, <-chan error, availability.TailSignals, error) {
	cfg := slack.LoadTokenConfigFromEnv()
	if !cfg.Configured() {
		return nil, nil, nil, nil, nil
	}
	client, err := slack.NewClient(cfg, slack.Options{})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack tail: %w", err)
	}
	// Tail is constructed with a deferred OnConnect that fires the
	// gap repairer's OnConnect once the repairer is wired below. A
	// closure over a pointer keeps the wiring linear: NewTail needs
	// the OnConnect ahead of the repairer's construction (options
	// are consumed at construction time), and we cannot construct
	// the repairer without the tail's Events channel. The pointer
	// is set once, then read on every Socket Mode connect.
	var repairerOnConnect func(ctx context.Context)
	tail, err := slack.NewTail(client.Factory(), slack.TailOptions{
		OnConnect: func(ctx context.Context) {
			if repairerOnConnect != nil {
				repairerOnConnect(ctx)
			}
		},
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack tail: %w", err)
	}

	// Permalinker: probe auth.test once at startup for the workspace
	// URL, then build a Permalinker over it. A probe failure logs a
	// warning and installs a permalinker that returns "" — the tail
	// still ingests, just without SourceRef values, matching the
	// mapping layer's graceful-absence contract for optional fields.
	// This is the least-ceremony D1 satisfier: no operator env-var,
	// no per-message API call, one probe per process.
	//
	// The probe is bounded by SlackWorkspaceProbeTimeout so a hung
	// Slack Web API (network partition, Slack outage) cannot stall
	// tail startup indefinitely. On timeout the tail comes up with
	// empty permalinks and the operator sees the warning.
	probeCtx, cancelProbe := context.WithTimeout(ctx, SlackWorkspaceProbeTimeout)
	workspaceURL, wsErr := client.WorkspaceURL(probeCtx)
	cancelProbe()
	if wsErr != nil {
		fmt.Fprintf(stderr, "recall serve: slack workspace URL probe failed: %v (permalinks will be empty)\n", wsErr)
	}
	permalink := slack.NewPermalinker(workspaceURL)

	// Disallow source: hot-reloading per-event lookup.
	disallow := (&slack.DisallowSource{Path: os.Getenv(SlackDisallowPathEnvVar)}).DisallowFunc()

	// Channel-name cache backed by the shared bot-token Web API client.
	resolver := slack.NewCachedChannelResolver(client.API())

	dispatcher, err := slack.NewDispatcher(slack.DispatcherConfig{
		Sink:      rt.NewIngestSink(),
		Disallow:  disallow,
		Resolver:  resolver,
		Permalink: permalink,
		LogSink:   stderr,
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack tail: %w", err)
	}

	// Gap repair (E13 t3.o7w.jy.it.8x): on every (re)connect, catch
	// each channel up to Slack's post-downtime truth before dispatching
	// live events. Shares the Marks store and the ExecChannelLister
	// with the cold-start backfill wiring so an operator sees ONE
	// slackdump binary, ONE HWM file, ONE token env — no divergent
	// configuration surfaces.
	//
	// Fail-fast posture (PM must-fix): any wiring failure below returns
	// an error and `recall serve` exits non-zero. Rationale: a serve
	// that comes up with the tail ingesting live events but WITHOUT
	// gap repair silently loses every message posted while the process
	// was down — the exact failure mode this whole subtree was built
	// to fix. Matching the token-validation posture (invalid credential
	// → fail fast, name the problem) means the operator sees a
	// specific missing dependency at startup instead of discovering
	// weeks-later gaps in the store.
	execCfg := backfill.ExecRunnerConfig{
		BinaryPath: os.Getenv(SlackBackfillBinaryEnvVar),
		StateDir:   stateDir,
		Token:      os.Getenv(SlackTokenEnvVar),
	}
	runner, err := backfill.NewExecRunner(execCfg)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: runner: %w", err)
	}
	marks, err := backfill.LoadMarks(runner.StagingRoot())
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: marks: %w", err)
	}
	lister, err := backfill.NewExecChannelLister(execCfg)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: lister: %w", err)
	}
	storedItems := rt.NewSlackStoredItemsLister()
	if storedItems == nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: stored-items lister nil (runtime not initialised)")
	}
	fetcher, err := slack.NewGapFetcher(slack.GapFetcherConfig{
		API:     client.API(),
		LogSink: stderr,
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: fetcher: %w", err)
	}
	reconciler, err := slack.NewReconciler(slack.ReconcilerConfig{
		Dispatcher: dispatcher,
		Lister:     storedItems,
		// Share the SAME Permalinker instance the Dispatcher uses so
		// a gap-repair-recovered ClassNew item stores a SourceRef
		// byte-identical to a live-tail ingest of the same message.
		Permalink: permalink,
		LogSink:   stderr,
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: reconciler: %w", err)
	}
	repairer, err := slack.NewGapRepairer(slack.GapRepairerConfig{
		Fetcher:    fetcher,
		Reconciler: reconciler,
		Marks:      marks,
		Lister:     lister,
		Dispatcher: dispatcher,
		LogSink:    stderr,
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("slack gap-repair: orchestrator: %w", err)
	}
	repairerOnConnect = repairer.OnConnect

	// E14 SR-8 tail composite: TailConnected && GapRepairComplete.
	// Passed to the availability provider so a live re-connect
	// (TailConnected=false) or an in-progress gap repair
	// (GapRepairComplete=false) is reported as the ingest path down
	// with the ingest tail reason. The composite ITSELF never sees a
	// nil source here — both `tail` and `repairer` are constructed
	// above under the fail-fast wiring posture.
	health := slack.NewHealth(tail, repairer)

	done := make(chan struct{})
	// Buffered so the tail goroutine can post its terminal error and
	// return even if the main loop is not yet in a select — the
	// serve teardown will read the buffered value once it reaches
	// Phase 1. Buffer of 1 is sufficient: the tail sends at most one
	// fatal per Run.
	fatal := make(chan error, 1)
	// E15 Task 3 D5 tail-window control (t3.o7w.zn.yg.e1): when the
	// caller starts under an upgrade window, call Disconnect BEFORE
	// launching Tail.Run so the supervisor's first iteration observes
	// the paused state (see slack.Tail.awaitResumeIfPaused) and blocks
	// on resumeCh without ever dialing Slack Socket Mode. E13's tail
	// exposes IsPaused so tests / the availability aggregator can
	// distinguish paused-during-upgrade from transient reconnect. A
	// matching Reconnect from the caller after the flip + deletion
	// completes releases the supervisor into its normal connect loop
	// and E13's OnConnect fires the gap repairer (see repairerOnConnect
	// above), which catches Slack up on anything posted during the
	// window.
	if startPaused {
		tail.Disconnect()
	}
	// Dispatch consumer: GapRepairer.Run owns event routing so it can
	// buffer live events during a repair pass (D4). Wiring is fail-fast
	// (returned above) so `repairer` is always non-nil here — no
	// fallback path exists by design.
	dispatchStopped := make(chan struct{})
	go func() {
		defer close(dispatchStopped)
		repairer.Run(ctx, tail.Events())
	}()
	go func() {
		// done closes only once everything the tail drives into the
		// store has returned, because serve closes the store after
		// done (runtimeTeardown): Tail.Run, then the dispatch consumer
		// (Tail.Run closes the events channel on return, so the
		// consumer finishes the event in hand and stops), then any
		// gap-repair pass (OnConnect fires only inside Tail.Run, so no
		// repair goroutine starts after it returns; a pass handed over
		// to a reconnect runs on a goroutine Wait already covers; a
		// pass draining its buffer first finishes the event in hand,
		// within 10 s, inside the shutdown grace). A terminal error is
		// posted to fatal below before this wait, so the main select
		// still sees it promptly.
		defer close(done)
		defer func() {
			<-dispatchStopped
			repairer.Wait()
		}()
		err := tail.Run(ctx)
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		// Non-canceled error is treated as terminal per the tail's
		// contract (exitFatal). Post to the fatal channel so the
		// main select drives graceful shutdown; log immediately so
		// the operator sees the cause even if the process is torn
		// down before the main loop returns.
		fmt.Fprintf(stderr, "recall serve: slack tail exited: %v\n", err)
		select {
		case fatal <- err:
		default:
		}
	}()
	if startPaused {
		fmt.Fprintln(stderr, "recall serve: slack Socket Mode tail started (paused for upgrade window)")
	} else {
		fmt.Fprintln(stderr, "recall serve: slack Socket Mode tail started")
	}
	return tail, done, fatal, health, nil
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
// store, but the Slack tail and the upgrade engine run outside the
// runtime and write into the same store, so serve stops them first:
// run cancels the run context, waits for every tracked writer to
// return, and only then closes the runtime. Serve runs it on every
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
// exit's error is unchanged by it: an upgrade, tail or host error
// still takes precedence over the forced exit, so this line is the
// one place a left-behind writer is always named.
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
