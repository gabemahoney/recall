package main

// `recall serve` binding (SR-7.2, E10 Task 1 subtask hk). This file
// is pure wiring: parse the two lifecycle-relevant flags, resolve
// the state directory through the shared root-flag helper, hand off
// to internal/serve to assemble the store + background workers,
// register the two lifecycle-level server skeletons (REST + MCP)
// with the surface-agnostic host coordinator, and translate
// SIGINT/SIGTERM into ordered graceful shutdown.
//
// # No store or worker imports
//
// cmd/recall/main.go's file-header rule: "No package under cmd/
// may import a store package directly." That rule extends in spirit
// to the resident-process world: this file imports internal/serve
// (the coordinator/runtime assembler), internal/rest, and
// internal/mcp. It never mentions internal/store or internal/worker
// — the store is opened inside serve.OpenRuntime and reaches
// bindings only as a *store.Store field on the Runtime.
//
// # Flag surface
//
// Per the ticket's stale-check: only --rest-port and --log-level.
// The state directory reuses the global --state-dir (main.go).
// There is no bind-address flag anywhere: loopback is structural
// in internal/rest.LoopbackHost, not a configurable default.
//
// # Signal semantics
//
// First SIGINT or SIGTERM: cancel the run context, let the
// coordinator drive ordered shutdown (accept-stop → drain →
// workers stop → store close), exit 0.
//
// Second SIGINT or SIGTERM, OR the bounded shutdown-grace timer:
// abandon the drain, exit non-zero. The "second signal or bounded
// drain timeout forces exit non-zero" pin comes from the ticket's
// acceptance criteria.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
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
	"github.com/gabemahoney/recall/internal/rest"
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

// DefaultRESTPort is the loopback TCP port the REST surface binds
// when --rest-port is omitted. Chosen to sit outside the well-known
// ranges TEI (8080) and llama-server (8081) already occupy in the
// recall on-box topology; a distinct four-digit port keeps
// operator-visible `ss -ltnp` output readable without inviting a
// collision.
const DefaultRESTPort = 7317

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
//	--rest-port   loopback TCP port for the REST surface. The bind
//	              host is hard-coded to 127.0.0.1 inside
//	              internal/rest, so this flag names the port ONLY —
//	              no non-loopback bind is expressible.
//	--log-level   operator-visible log verbosity. Accepted today
//	              for interface stability; wired into a structured
//	              logger in a later task.
//
// The global --state-dir flag is inherited from the root command.
func newServeCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		restPort int
		logLevel string
	)

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the recall service (MCP + REST) as a resident process",
		Long: "Run the recall service as a resident process hosting the MCP unix-socket transport and the loopback REST endpoint against the state directory. " +
			"State directory resolution reuses the global --state-dir flag (env: RECALL_STATE_DIR). " +
			"The REST surface binds 127.0.0.1:<--rest-port> — the loopback host is structural (not a configurable default). " +
			"The MCP surface binds a unix socket derived from the state directory. " +
			"SIGINT/SIGTERM initiate an ordered graceful shutdown (stop accepting, drain in-flight, stop workers, close store); a second signal or a bounded drain timeout forces exit.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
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
			// Close is idempotent; ensure we never leak the store
			// even if a panic escapes the coordinator.
			defer func() { _ = rt.Close() }()

			// E15 t3.o7w.zn.3b.kc: startup routing. Now that the DB
			// is open, compare the operator-declared config model
			// against the DB's recorded active model and the durable
			// upgrade-state row (owned by E14's schema). Route to one
			// of four outcomes:
			//
			//   - normal        → proceed to Host.Run below.
			//   - first-run     → SetActiveModelID(config.model) was
			//                     performed by DecideStartup; proceed.
			//   - upgrade       → placeholder hook point. The real
			//                     upgrade engine is Epic Task 2 of E15;
			//                     until it lands the process exits
			//                     non-zero with a clear operator-facing
			//                     message so a mismatched config never
			//                     silently writes bad vectors.
			//   - resume        → same placeholder posture as upgrade.
			decision, err := startup.DecideStartup(
				runCtx,
				mcResult.Config.EmbeddingModel,
				rt.Store,
				availability.NewUpgradeStateReader(rt.Store.DB()),
			)
			if err != nil {
				return err
			}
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
			case startup.KindUpgrade, startup.KindResumeUpgrade:
				// Upgrade / resume-upgrade routing (E15 Epic Task 2):
				// the durable upgrade-state row is written by the
				// engine's EnterUpgradeMode (fresh entry) or preserved
				// (resume). The engine drives Embed under the new
				// model, publishes progress per D1-bounded batch, then
				// atomically flips the active model ID and deletes the
				// superseded vectors. A TEI failure at any point
				// surfaces as a *upgrade.HaltError which we translate
				// into a non-zero exit — SR-4.2 never-wedge posture.
				//
				// The embedder used is rt.Embedder — resolved by
				// OpenRuntime against the same env-var tier the config
				// probe used. Config already probed successfully
				// (mcResult); rt.Embedder is bound to the incoming
				// (config-declared) model.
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
						"recall serve: startup routing: upgrade required (old=%q, new=%q); running upgrade engine\n",
						decision.PriorActiveModelID, decision.ConfigModelID)
				}
				engineDeps := upgrade.EngineDeps{
					DB:          rt.Store.DB(),
					Store:       rt.Store,
					Embedder:    rt.Embedder,
					StateReader: availability.NewUpgradeStateReader(rt.Store.DB()),
					StateWriter: availability.NewUpgradeStateWriter(rt.Store.DB()),
					Log:         stderr,
				}
				engineParams := upgrade.Params{
					OldModelID: decision.PriorActiveModelID,
					NewModelID: decision.ConfigModelID,
				}
				if err := upgrade.Run(runCtx, engineDeps, engineParams); err != nil {
					// Classify: a HaltError is the SR-4.2 never-wedge
					// exit path (TEI failure post-probe) — return
					// non-zero rather than idling NotOperational.
					// Every other error surfaces verbatim.
					if upgrade.IsHalt(err) {
						fmt.Fprintf(stderr, "recall serve: upgrade halted: %v\n", err)
					}
					return err
				}
				fmt.Fprintln(stderr, "recall serve: upgrade complete; proceeding to steady state")
			default:
				return fmt.Errorf("unrecognized startup decision: %s", decision.Kind)
			}

			// Cold-start Slack backfill (t3.o7w.ve.cf.2m). The
			// zero-source-items check lives on Runtime so this
			// file stays free of internal/store imports; we hand
			// it the closure that builds and runs the coordinator.
			// A wiring failure downgrades the pass but does NOT
			// stop the serve — a broken slackdump binary must
			// never keep the query surfaces offline.
			if err := rt.MaybeColdStartBackfill(runCtx, slack.Source, buildSlackBackfill(stateDir, stderr)); err != nil {
				fmt.Fprintf(stderr, "recall serve: slack cold-start backfill skipped: %v\n", err)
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
			tailStopped, tailFatal, tailHealth, err := startSlackTail(runCtx, rt, stateDir, stderr)
			if err != nil {
				return err
			}
			defer func() {
				if tailStopped != nil {
					<-tailStopped
				}
			}()

			// SR-8 availability provider for the resident-process
			// surfaces. Built AFTER the tail so its live composite is
			// available; a nil tailHealth (no Slack credentials
			// configured) probes down with ReasonTailDown, which is
			// the correct "ingest not running" answer.
			availProbes := rt.BuildAvailabilityProbes(tailHealth, stderr)

			// Query gate wiring (SR-4.2): the serve path's query
			// closure passes the same provider through
			// core.WithAvailability so every query — via REST or MCP —
			// inherits the pre-dispatch refusal gate.
			rt.Availability = availProbes

			host := serve.NewHost(
				DefaultHostShutdownTimeout,
				rest.New(restPort, buildRESTDeps(rt, availProbes)),
				mcp.New(stateDir, buildMCPDeps(rt, availProbes)),
			)

			runDone := make(chan error, 1)
			go func() {
				runDone <- host.Run(runCtx)
			}()

			// tailErr, when non-nil, is the terminal error the Slack
			// tail returned (Slack rejected the app-level token, per
			// slack.TerminalAuthError). It is captured here so a Phase
			// 2 exit through the runDone / timer / second-signal paths
			// still surfaces the tail's original cause to the operator
			// instead of a bland "context canceled" — the tail cancels
			// runCtx to trigger the shutdown but its error is the real
			// reason for exit (kv AC2).
			var tailErr error

			// Phase 1: wait for the first signal or an early host
			// exit (startup failure or steady-state surface error) or
			// a terminal Slack-tail error (invalid_auth → operator
			// must see which credential was rejected).
			select {
			case err := <-runDone:
				// Host returned on its own — surface the error (if
				// any) after tearing down the runtime. Close is
				// idempotent so the deferred close above is a no-op.
				if closeErr := rt.Close(); closeErr != nil && err == nil {
					err = closeErr
				}
				if err != nil && !errors.Is(err, context.Canceled) {
					return err
				}
				return nil
			case err := <-tailFatal:
				// Slack tail rejected: drive the same graceful
				// shutdown path as SIGTERM (cancel runCtx, drain
				// host in Phase 2), then return the tail error so
				// the process exits non-zero with the credential
				// named in the error message.
				fmt.Fprintf(stderr, "recall serve: slack tail terminal error: %v; shutting down\n", err)
				tailErr = err
				cancelRun()
			case <-sigCh:
				fmt.Fprintln(stderr, "recall serve: shutdown signal received; draining...")
				cancelRun()
			}

			// Phase 2: graceful drain, bounded. A second signal or
			// the drain deadline forces a non-zero exit. Any
			// runtime.Close error surfaces after the coordinator
			// returns so we don't race the workers' Stop with the
			// store close.
			grace := resolveShutdownGrace()
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case err := <-runDone:
				if closeErr := rt.Close(); closeErr != nil && err == nil {
					err = closeErr
				}
				// A tail-terminal error trumps a benign ctx-cancel
				// return from the host — the tail is the cause.
				if tailErr != nil {
					return tailErr
				}
				if err != nil && !errors.Is(err, context.Canceled) {
					return err
				}
				return nil
			case <-sigCh:
				_ = rt.Close()
				if tailErr != nil {
					return tailErr
				}
				return errors.New("second signal received; forcing exit")
			case <-timer.C:
				_ = rt.Close()
				if tailErr != nil {
					return tailErr
				}
				return fmt.Errorf("graceful shutdown exceeded %s; forcing exit", grace)
			}
		},
	}

	f := cmd.Flags()
	f.IntVar(&restPort, "rest-port", DefaultRESTPort,
		fmt.Sprintf("loopback TCP port for the REST surface (bind host hard-coded to %s; default %d)",
			rest.LoopbackHost, DefaultRESTPort))
	f.StringVar(&logLevel, "log-level", "info",
		"log verbosity (info, warn, error); reserved for the structured-logger wiring in a later task")
	return cmd
}

// buildQueryClosure binds the Runtime's store handle + resolved
// embedder into ONE canonical core.QueryPage closure both binding
// surfaces (MCP and REST) reuse. The embedder is attached via
// core.WithEmbedder only when it resolved cleanly at startup (a nil
// Embedder means semantic / hybrid modes will get the core's own
// "embedder required" error at request time, which is the same
// degradation posture the Runtime uses for the embed / chunk
// workers).
//
// Keeping this closure construction in cmd/recall — not inside
// internal/mcp or internal/rest — preserves the E10 binding
// constraint that both surface packages import only core + coretype
// + config + serve + stdlib (+ the MCP SDK for internal/mcp). The
// store handle lives on the Runtime and reaches the handlers through
// closure capture.
func buildQueryClosure(rt *serve.Runtime) func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
	return func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
		var opts []core.QueryOption
		if rt.Embedder != nil {
			opts = append(opts, core.WithEmbedder(rt.Embedder))
		}
		// SR-4.2 pre-dispatch refusal gate. Passed at every query
		// call site so no mode (semantic, lexical, hybrid, browse)
		// can bypass the gate when the query path is down.
		if rt.Availability != nil {
			opts = append(opts, core.WithAvailability(rt.Availability))
		}
		return core.QueryPage(ctx, rt.Store, req, opts...)
	}
}

// buildAnnotateClosure binds the Runtime's store handle into the
// core.Annotate closure both binding surfaces reuse. Same rationale
// as buildQueryClosure: keeping construction here means the surface
// packages don't need to import internal/store.
func buildAnnotateClosure(rt *serve.Runtime) func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
	return func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
		return core.Annotate(ctx, rt.Store, req)
	}
}

// buildMCPDeps assembles the MCP surface's Deps from the shared
// closures. The MCP and REST Deps types are structurally identical
// but distinct (each surface owns its own function-type aliases so
// neither depends on the other); the shared builders above keep the
// wiring DRY without dragging a shared package into existence for two
// functions.
func buildMCPDeps(rt *serve.Runtime, prov core.StatusProvider) mcp.Deps {
	return mcp.Deps{
		Query:    buildQueryClosure(rt),
		Annotate: buildAnnotateClosure(rt),
		Status:   buildStatusClosure(prov),
	}
}

// buildRESTDeps assembles the REST surface's Deps from the shared
// closures. See buildMCPDeps for the DRY / duplication rationale.
func buildRESTDeps(rt *serve.Runtime, prov core.StatusProvider) rest.Deps {
	return rest.Deps{
		Query:    buildQueryClosure(rt),
		Annotate: buildAnnotateClosure(rt),
		Status:   buildStatusClosure(prov),
	}
}

// buildStatusClosure binds the SR-8 provider into the shared
// core.Status closure both binding surfaces reuse. Kept alongside the
// query / annotate closure builders so the surface Deps types stay
// symmetric and the provider is threaded through a single seam.
func buildStatusClosure(prov core.StatusProvider) func(ctx context.Context) availability.Status {
	return func(ctx context.Context) availability.Status {
		return core.Status(ctx, prov)
	}
}

// SlackBackfillBinaryEnvVar is the override for the slackdump binary
// path. When set, ExecRunner uses the value as-is; when empty it falls
// back to PATH lookup for "slackdump". Kept a package-level constant so
// the env-var name lives in exactly one place (serve.go, alongside the
// other operator knobs).
const SlackBackfillBinaryEnvVar = "RECALL_SLACKDUMP_BIN"

// SlackTokenEnvVar names the env var that carries the bot token
// slackdump authenticates with. Injected into the child environment as
// SLACK_TOKEN inside ExecRunner so the token never appears on the argv.
const SlackTokenEnvVar = "RECALL_SLACK_TOKEN"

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
// a done channel that closes once the tail goroutine exits (drain it
// before returning from RunE so the process does not leak the
// goroutine on shutdown).
//
// Return value semantics:
//
//   - (nil, nil, nil): no Slack credentials configured; tail is
//     disabled and the process is expected to run without it. This
//     preserves the existing "serve up without Slack" contract E12
//     established for backfill-only deployments.
//   - (done, fatal, nil): tail wired and running. Wait on done at
//     shutdown so the goroutine is joined (no leak). Read fatal in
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
func startSlackTail(ctx context.Context, rt *serve.Runtime, stateDir string, stderr io.Writer) (chan struct{}, <-chan error, availability.TailSignals, error) {
	cfg := slack.LoadTokenConfigFromEnv()
	if !cfg.Configured() {
		return nil, nil, nil, nil
	}
	client, err := slack.NewClient(cfg, slack.Options{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slack tail: %w", err)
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
		return nil, nil, nil, fmt.Errorf("slack tail: %w", err)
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
		return nil, nil, nil, fmt.Errorf("slack tail: %w", err)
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
		return nil, nil, nil, fmt.Errorf("slack gap-repair: runner: %w", err)
	}
	marks, err := backfill.LoadMarks(runner.StagingRoot())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slack gap-repair: marks: %w", err)
	}
	lister, err := backfill.NewExecChannelLister(execCfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slack gap-repair: lister: %w", err)
	}
	storedItems := rt.NewSlackStoredItemsLister()
	if storedItems == nil {
		return nil, nil, nil, fmt.Errorf("slack gap-repair: stored-items lister nil (runtime not initialised)")
	}
	fetcher, err := slack.NewGapFetcher(slack.GapFetcherConfig{
		API:     client.API(),
		LogSink: stderr,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slack gap-repair: fetcher: %w", err)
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
		return nil, nil, nil, fmt.Errorf("slack gap-repair: reconciler: %w", err)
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
		return nil, nil, nil, fmt.Errorf("slack gap-repair: orchestrator: %w", err)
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
	// Dispatch consumer: GapRepairer.Run owns event routing so it can
	// buffer live events during a repair pass (D4). Wiring is fail-fast
	// (returned above) so `repairer` is always non-nil here — no
	// fallback path exists by design.
	go func() {
		repairer.Run(ctx, tail.Events())
	}()
	go func() {
		defer close(done)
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
	fmt.Fprintln(stderr, "recall serve: slack Socket Mode tail started")
	return done, fatal, health, nil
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
