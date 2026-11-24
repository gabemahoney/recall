package serve

// Runtime: the process-wide resource bundle a resident `recall
// serve` session owns — the opened *store.Store plus the started
// background workers. Serve opens the store ONCE and passes *store.Store
// to the core operations. This file DOES import
// internal/store and internal/worker; that is allowed because the
// serve package is the process host, not a binding surface. The
// binding constraint is that a binding surface
// (e.g. internal/mcp) may only reach the store through the *store.Store
// handle this Runtime exposes.
//
// # Why here and not cmd/recall
//
// cmd/recall/main.go's file-header rule reads: "No package under
// cmd/ may import a store package directly." The clean way to
// honor that in a resident-process world is a small assembler in
// this package. cmd/recall/serve.go stays pure wiring (parse
// flags, call OpenRuntime, build the host coordinator, install the
// signal handlers) and imports zero of internal/store,
// internal/worker, internal/embed, internal/llm.
//
// # Degradation posture
//
// An unset backend environment variable degrades or skips the worker,
// matching the CLI's handling of an unset RECALL_EMBEDDER, rather than
// refusing to start. Concretely:
//
//   - Store open failure is fatal — no state directory, no serve.
//   - Embedder resolution failure (e.g. RECALL_EMBEDDER=fake without
//     RECALL_FAKE_CONCEPT_TABLE): skip the embed and chunk workers
//     but keep the store open and let the binding surfaces come up.
//     Queries against a state directory whose embedder is offline
//     still work for lexical/browse modes.
//   - LLM sidecar unavailable (llm.New rejects a non-loopback host,
//     etc.): chunk worker runs tier-1-only (nil Resolver, the
//     drop-the-boundary semantics), summary worker is skipped.
//
// A missing backend at start-up is intentional operator flexibility,
// not an error. When the operator brings up the backend later, the
// running workers pick it up on the next drain — none of them require
// process restart to reach the network.
//
// WithSemanticSearch(false) bypasses all backend resolution and starts
// only propagation in phase one. Before opening for writes it refuses an
// unfinished model upgrade through the canonical read-only state reader.
// After that check and the writable open, it records the off start while
// preserving any semantic Catch-Up episode.
// The held switch also skips Topic reconciliation and embedding in phase
// two, while clean-up, its expired-lease sweep and vector passes still run.
//
// # Embedder gate
//
// OpenRuntime creates the process's one embedder gate (internal/embedgate)
// before any worker starts, whether or not an
// embedder resolved, with its log sink built from the
// RECALL_EMBED_GATE_LOG test seam (an unopenable path is silent). The
// embed, chunk and Topic embed workers receive it; EmbedGate exposes it for
// cmd/recall/serve.go (the upgrade engine). Only
// background embed calls pass the gate: Runtime.Embedder, which serves
// semantic and hybrid queries, and every availability probe stay on the
// raw, ungated embedder. With no embedder the gate exists but stays
// idle. Close closes the log sink after every worker has stopped.
//
// # Two-phase start
//
// The runtime starts in two phases. OpenRuntime is phase one and runs
// before startup routing: it opens the store and builds the runtime. It
// cannot start the Topic background work, because the routing decision,
// and so the upgrade hold, is not known yet. StartTopicBackground is
// phase two and runs after routing: it sets the upgrade hold, then
// synchronously reconciles the Topic model using the configured incoming
// model for upgrade/resume and the durable active model otherwise, when an
// embedder resolved. Without an embedder reconciliation reads and writes
// nothing. A reconciliation error fails startup before the Topic
// clean-up worker, its expired-lease sweep, vector passes or embedding starts.
// Clean-up and vector passes then start in every serve; Topic embedding starts
// only with an embedder. See docs/architecture/topics.md, "The current Topic
// model" and "Vector-pass store APIs". Close stops Topic embedding, vector
// passes and clean-up in that order, then earlier runtime workers, before the
// store closes. After phase two, StartSemanticCatchUp commits entry on every
// on route before host admission and starts the record recheck loop. Close
// cancels and joins that loop before closing the store. The one-shot CLI
// starts neither Topic background work nor semantic Catch-Up.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// RequiredEmbeddingDim is the vec0 table dimension the config loader
// compares against. Re-exported here so
// cmd/recall/serve.go can name it without importing internal/store
// directly (cmd/ store-handle firewall).
const RequiredEmbeddingDim = store.EmbeddingDim

// DefaultWorkerStopTimeout bounds each worker's Stop call during
// Runtime.Close. It caps how long a worker may take to stop (requeue
// any claimed row and exit) once the ctx passed to OpenRuntime is
// cancelled; it is not sized to let an in-flight embed/chunk/summary
// attempt finish (see Runtime.Close). Close moves on from a worker
// that overruns it, so each wedged worker adds at most this much to
// Close.
const DefaultWorkerStopTimeout = 15 * time.Second

// stoppable is the shared minimal shape of every background worker
// this package owns. Keeping the interface package-local means
// tests can substitute a canned Stop; production callers hold
// *worker.Worker / *worker.ChunkWorker / *worker.SummaryWorker.
type stoppable interface {
	Stop(ctx context.Context) error
}

// Runtime is the resident-process backing state a serve session
// owns. Callers get a *store.Store handle for the binding surfaces
// to pass to core operations, and Close for
// ordered teardown.
//
// Runtime is single-use — construct via OpenRuntime, Close exactly
// once. Close is safe to call more than once; subsequent calls
// return nil.
type Runtime struct {
	// Store is the single opened database handle. Binding surfaces
	// pass it to core operations; workers hold it
	// through their own Options fields.
	Store *store.Store

	// Availability is the status provider assembled by
	// BuildAvailabilityProbes. cmd/recall/serve.go sets this once at
	// start, after ResolveDeployment, so a connector deployment's
	// connector health is wired in. Binding surfaces read it:
	// buildQueryClosure passes it to core.WithAvailability so every
	// query on the resident-process path inherits the pre-dispatch
	// refusal gate; the MCP recall_status closure calls its
	// Status method (via core.Status).
	Availability core.StatusProvider

	// Embedder is the resolved semantic embedder — set only when the
	// env-var seam produced a usable backend at OpenRuntime time.
	// Binding surfaces (the MCP recall_query tool) forward this handle
	// to core.QueryPage via
	// core.WithEmbedder when non-nil so semantic / hybrid modes can
	// reach the vector backend without a per-request resolve. Lexical
	// and browse queries never touch it, so a nil Embedder still
	// serves those modes. It is the raw embedder: query embeds never
	// pass the embedder gate (EmbedGate).
	Embedder core.Embedder

	// Deployment is the deployment state serve resolved once, at start
	// (ResolveDeployment): the mode, the loaded and validated
	// connectors.yaml (Deployment.Config.Connectors, for the connector
	// scheduler) and the latch. It is fixed for the process lifetime:
	// neither a later file edit nor a latch set by another process
	// changes it. Message and membership reads and annotate pass
	// core.GatedVisibility to run the access gate on it, and
	// recall_status reports its mode. The zero value (not yet resolved)
	// is never open to the gate: it refuses every message read and
	// annotate.
	Deployment core.Deployment

	// TopicsConfig is the topics.yaml snapshot serve loaded once, at
	// start (the per-owner Topic caps). It is fixed for the process
	// lifetime: an edit or a deletion takes effect at the next start. The
	// MCP Topic closures (cmd/recall buildTopicUsageClosure) read it.
	TopicsConfig config.TopicsConfig

	// TopicDatabaseProbe is the database probe of the availability probes
	// serve built: every Topic call consults it.
	// cmd/recall/serve.go sets it with
	// Availability. Nil means no probe.
	TopicDatabaseProbe core.TopicDatabaseProbe

	// TopicEmbedderProbe is only the embedder probe of those same probes.
	// Semantic and hybrid Topic searches consult it after validation; every
	// other Topic operation ignores it. Nil means no separate probe.
	TopicEmbedderProbe core.TopicEmbedderProbe

	// ingestSink is the canonical core-side ingest sink, built by
	// SetSinkAvailability, which also binds its ingest-refusal gate.
	// The connector scheduler emits through it
	// (StartConnectors).
	ingestSink *core.IngestSink

	// sinkGateBound reports that SetSinkAvailability bound a non-nil
	// ingest gate on ingestSink. The connector scheduler starts only
	// once it is set (StartConnectors), so no connector emission can
	// bypass the gate.
	sinkGateBound bool

	// embedGate is the process's one embedder gate, created
	// by OpenRuntime before any worker starts and handed to the embed
	// and chunk workers. Read it through EmbedGate. Nil on a Runtime
	// not built by OpenRuntime, which is valid and ungated.
	embedGate *embedgate.Gate

	// embedGateLog is the gate's RECALL_EMBED_GATE_LOG sink, nil when
	// the seam is off. The gate never closes it; Close does, after
	// every worker has stopped.
	embedGateLog *embedgate.LogSink

	// workers holds the background workers in start order. Close stops
	// them in reverse, including the post-routing Topic workers before
	// those started by OpenRuntime; every worker stops before Store closes.
	workers []stoppable

	// workerStopTimeout is the per-worker Stop budget used by
	// Close. Defaulted from DefaultWorkerStopTimeout at
	// construction; exposed as a field so a future operator knob
	// (or a test) can override without threading it through Close.
	workerStopTimeout time.Duration

	// stateDir is the state directory OpenRuntime opened. The
	// supervisor block reader (BuildAvailabilityProbes) reads the
	// supervisor's durable state below it.
	stateDir string

	// semanticSearchOff is fixed before any worker starts. Keeping the
	// disabled bit makes existing callers and literal runtimes default on.
	semanticSearchOff bool

	// Semantic Catch-Up only rechecks its progress record; it claims no work
	// and is separate from workers. The clock is fixed at construction.
	// Close cancels and joins the loop before any store handle is closed.
	semanticCatchUpClock  worker.Clock
	semanticCatchUpCancel context.CancelFunc
	semanticCatchUpDone   chan struct{}

	// topicUpgradeHold is the message-upgrade signal the Topic clean-up
	// and vector-pass workers read: true while a message upgrade
	// runs. StartTopicBackground sets it from the routing decision (an
	// upgrade or a resume) and ReleaseTopicUpgradeHold clears it. It is
	// never set on a normal, first-run or cancelled-upgrade start.
	topicUpgradeHold atomic.Bool

	// The Topic embed worker subscribes only after reconciliation. Close
	// removes the subscription after stopping workers, before closing Store.
	topicEmbedUnsubscribe func()

	closed bool
}

// OpenRuntime opens the SQLite store at stateDir, resolves the
// embedder + optional LLM sidecar from the internal/config env seams when
// semantic search is on, and starts each allowed background worker whose
// dependencies resolved cleanly. While off, it checks for an unfinished
// upgrade read-only before any startup write. See the degradation posture
// note in the file header for which failures are fatal vs. degraded.
//
// logSink receives operator-facing warning lines when a worker is
// degraded (backend unavailable, worker constructor rejected, etc.).
// The chunk and summary workers also keep it and write their row
// failure lines to it from their own goroutines while they run, one
// whole line per Write (worker.ChunkOptions.Log), so it must accept
// concurrent writes; serve passes its stderr. Pass io.Discard to
// suppress.
func OpenRuntime(ctx context.Context, stateDir string, logSink io.Writer, opts ...RuntimeOption) (*Runtime, error) {
	if stateDir == "" {
		return nil, errors.New("serve.OpenRuntime: state directory is required")
	}
	if logSink == nil {
		logSink = io.Discard
	}

	rt := &Runtime{workerStopTimeout: DefaultWorkerStopTimeout, stateDir: stateDir}
	for _, opt := range opts {
		opt(rt)
	}
	if !rt.SemanticSearchEnabled() {
		if err := checkSemanticOffStartup(ctx, stateDir); err != nil {
			return nil, err
		}
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("serve.OpenRuntime: %w", err)
	}
	rt.Store = s
	if !rt.SemanticSearchEnabled() {
		if err := s.RecordSemanticOffStart(ctx); err != nil {
			return nil, errors.Join(fmt.Errorf("serve.OpenRuntime: record semantic off start: %w", err), rt.Close())
		}
	}

	// The embedder gate exists before any worker starts and
	// whether or not an embedder resolves: phase-two producers take it from
	// the runtime, and with no embedder it simply stays idle. Its log
	// sink is the RECALL_EMBED_GATE_LOG test seam (nil when unset; an
	// unopenable path is silent).
	rt.embedGateLog = embedgate.LogSinkFromEnv()
	rt.embedGate = embedgate.New(embedgate.Options{Log: rt.embedGateLog})

	// Embedder gates the embed AND chunk workers — both worker
	// constructors reject a nil Embedder. When the resolver fails,
	// we skip both (chunk worker is meaningless without an
	// embedder even though the LLM Resolver is optional) and leave
	// the summary worker on its independent gate.
	if rt.SemanticSearchEnabled() {
		emb, embErr := rt.resolveEmbedder()
		switch {
		case embErr != nil:
			warn(logSink, "embed/chunk workers disabled: embedder resolver failed: %v", embErr)
		case emb == nil:
			warn(logSink, "embed/chunk workers disabled: no embedder configured")
		default:
			rt.Embedder = emb
			if err := rt.startEmbedWorker(ctx, emb, logSink); err != nil {
				warn(logSink, "embed worker disabled: %v", err)
			}
			if err := rt.startChunkWorker(ctx, emb, logSink); err != nil {
				warn(logSink, "chunk worker disabled: %v", err)
			}
		}

		// While on, summary gates on the LLM independently of the
		// embedder. While off, neither sidecar is even resolved.
		if err := rt.startSummaryWorker(ctx, logSink); err != nil {
			warn(logSink, "summary worker disabled: %v", err)
		}
	}

	// Edit/Delete propagation workers: these
	// drain the PendingEditPropagate / PendingDeletePropagate queues
	// that core.IngestSink commits as enqueue-as-ack. They
	// depend only on the store — no embedder, no LLM sidecar — so
	// they always start when the store is open. A construction/start
	// error would be a structural bug (Options.Store is the only
	// requirement), but we degrade rather than fail OpenRuntime so a
	// query surface still comes up.
	if err := rt.startEditPropagateWorker(ctx); err != nil {
		warn(logSink, "edit-propagate worker disabled: %v", err)
	}
	if err := rt.startDeletePropagateWorker(ctx); err != nil {
		warn(logSink, "delete-propagate worker disabled: %v", err)
	}
	return rt, nil
}

// RuntimeOption configures construction before the store or workers open.
type RuntimeOption func(*Runtime)

// WithSemanticSearch holds serve's accepted startup switch. Omitting the
// option keeps semantic search on; the runtime never re-reads the config.
func WithSemanticSearch(enabled bool) RuntimeOption {
	return func(rt *Runtime) { rt.semanticSearchOff = !enabled }
}

// WithSemanticCatchUpClock sets the record recheck's cancellable wait clock
// before startup. Nil selects worker.RealClock; it never changes worker timing.
func WithSemanticCatchUpClock(clock worker.Clock) RuntimeOption {
	return func(rt *Runtime) { rt.semanticCatchUpClock = clock }
}

// SemanticSearchEnabled reports the switch held for this runtime's lifetime.
// Runtimes constructed without an option retain the default-on behavior.
func (rt *Runtime) SemanticSearchEnabled() bool {
	return rt == nil || !rt.semanticSearchOff
}

// ErrSemanticOffUpgrade is the off-start refusal, emitted before a writable
// open, migration, worker start or any other startup write.
var ErrSemanticOffUpgrade = errors.New("recall serve: semantic search is off, but a model upgrade is unfinished: turn semantic search on to finish or cancel it (see the upgrade runbook), then turn it off")

func checkSemanticOffStartup(ctx context.Context, stateDir string) (err error) {
	s, err := store.OpenReadOnly(stateDir)
	if errors.Is(err, store.ErrNoDatabase) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("serve.OpenRuntime: check unfinished upgrade: %w", err)
	}
	defer func() {
		if closeErr := s.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("serve.OpenRuntime: close upgrade check: %w", closeErr)
		}
	}()
	row, err := availability.NewUpgradeStateReader(s.DB()).Read(ctx)
	if err != nil {
		return fmt.Errorf("serve.OpenRuntime: check unfinished upgrade: %w", err)
	}
	if row.InProgress {
		return ErrSemanticOffUpgrade
	}
	return nil
}

// ResolveDeployment resolves the deployment once over the runtime's
// store from cfg, which the caller loaded and validated with
// core.LoadDeploymentConfig before OpenRuntime (so an invalid config
// was refused before anything was written). When cfg declares an
// instance the enforcement latch is set durably. The result is kept on
// rt.Deployment and returned.
func (rt *Runtime) ResolveDeployment(ctx context.Context, cfg core.DeploymentConfig) (core.Deployment, error) {
	if rt == nil || rt.Store == nil {
		return core.Deployment{}, errors.New("serve.Runtime.ResolveDeployment: runtime has no open store")
	}
	dep, err := core.ResolveDeployment(ctx, rt.Store, cfg)
	if err != nil {
		return core.Deployment{}, fmt.Errorf("serve.Runtime.ResolveDeployment: %w", err)
	}
	rt.Deployment = dep
	return dep, nil
}

// StartTopicBackground is phase two of the runtime's start (see "Two-phase
// start" in the file comment): it starts the Topic background work that
// follows startup routing. decision is the routing decision DecideStartup
// returned; ctx is the runtime context, whose cancellation ends the work
// (Close then stops it, before the store closes); logSink receives the
// worker's fixed-text lines (nil is io.Discard). It is called once, by
// serve; it is never called from OpenRuntime or by a one-shot command. Design:
// docs/architecture/topics.md, "Clean-up and the expired-lease sweep" and
// "Vector-pass store APIs".
// While semantic search is off, decision is ignored: no routing took place,
// no Topic model is reconciled, and no embedding subscription or worker starts.
//
// The sequence, in order:
//
//  1. The message-upgrade hold is set for an upgrade or a resume decision and
//     for no other (a fresh upgrade's durable upgrade-state row is written
//     inside the engine's goroutine, after this call, so the hold comes from
//     the decision and not from that row). It stays set until
//     ReleaseTopicUpgradeHold.
//  2. Topic model reconciliation runs synchronously, when an embedder is
//     resolved, using the configured incoming model for upgrade/resume and
//     the durable active model otherwise, after a cancel's upgrade-row clear
//     has committed. Its write commits before this method returns, before
//     serve launches upgrade.Run and before any Topic worker or sweep starts.
//     An error fails the start. Without an embedder it reads and writes nothing.
//  3. The clean-up worker (worker.TopicCleanup) starts: its expired-lease
//     sweep runs at once and every third of the lease period, never held;
//     its clean-up batches wait while the hold is set (and for the
//     RECALL_TOPIC_CLEANUP_PAUSE seam). It is registered with rt.workers.
//  4. The vector-pass worker (worker.TopicPasses) starts in every serve,
//     without needing an embedder. Both passes wait while the same upgrade
//     hold is set. It discovers deletion after a steady commit within its
//     idle interval; stale removal may run during Topic re-embedding. Each
//     batch rechecks durable state. It is registered with rt.workers too.
//  5. With a resolved embedder, the Topic embed worker subscribes to visible
//     writes and starts with the runtime's gate. It produces Topic work and
//     idle-only backlog, and checks phase end every 10 seconds even during
//     embedder unavailability. Without one, no worker or
//     subscription is created. Close stops embedding, vector passes and
//     clean-up in reverse start order before the store closes, including
//     when a later startup step fails. No dataset pass runs synchronously
//     here or delays listener startup.
func (rt *Runtime) StartTopicBackground(ctx context.Context, decision startup.Decision, logSink io.Writer) error {
	if rt == nil || rt.Store == nil {
		return errors.New("serve.Runtime.StartTopicBackground: runtime has no open store")
	}
	if logSink == nil {
		logSink = io.Discard
	}
	rt.topicUpgradeHold.Store(rt.SemanticSearchEnabled() && (decision.Kind == startup.KindUpgrade || decision.Kind == startup.KindResumeUpgrade))

	if rt.SemanticSearchEnabled() {
		var activeModel string
		if rt.Embedder != nil {
			var ok bool
			var err error
			activeModel, ok, err = rt.Store.GetActiveModelID(ctx)
			if err != nil {
				return fmt.Errorf("serve.Runtime.StartTopicBackground: reconcile Topic model: read active model: %w", err)
			}
			if !ok {
				return errors.New("serve.Runtime.StartTopicBackground: reconcile Topic model: active model is unset")
			}
		}
		if err := worker.ReconcileTopicModel(ctx, rt.Store, decision, activeModel, rt.Embedder); err != nil {
			return fmt.Errorf("serve.Runtime.StartTopicBackground: reconcile Topic model: %w", err)
		}
	}

	w, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{
		Store:       rt.Store,
		UpgradeHold: rt.topicUpgradeHold.Load,
		Log:         prefixWriter{w: logSink, prefix: "recall serve: "},
	})
	if err != nil {
		return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
	}
	if err := w.Start(ctx); err != nil {
		return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
	}
	rt.workers = append(rt.workers, w)
	passes, err := worker.NewTopicPasses(worker.TopicPassesOptions{
		Store:       rt.Store,
		UpgradeHold: rt.topicUpgradeHold.Load,
		Clock:       worker.RealClock{},
		Log:         prefixWriter{w: logSink, prefix: "recall serve: "},
	})
	if err != nil {
		return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
	}
	if err := passes.Start(ctx); err != nil {
		return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
	}
	rt.workers = append(rt.workers, passes)
	if rt.SemanticSearchEnabled() && rt.Embedder != nil {
		wake, unsubscribe := rt.Store.SubscribeTopicWrites()
		embedWorker, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{
			Store: rt.Store, Embedder: rt.Embedder, Gate: rt.embedGate,
			Wake: wake, Log: prefixWriter{w: logSink, prefix: "recall serve: "},
		})
		if err != nil {
			unsubscribe()
			return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
		}
		if err := embedWorker.Start(ctx); err != nil {
			unsubscribe()
			return fmt.Errorf("serve.Runtime.StartTopicBackground: %w", err)
		}
		rt.topicEmbedUnsubscribe = unsubscribe
		rt.workers = append(rt.workers, embedWorker)
	}
	return nil
}

// StartSemanticCatchUp runs entry after routing and Topic model settlement,
// before the host starts, even when no embedder resolved. Only a successful
// entry admits the recheck loop. Off starts do neither. Serve calls this once;
// Close owns cancellation and joins the loop on every shutdown path.
func (rt *Runtime) StartSemanticCatchUp(ctx context.Context, logSink io.Writer) error {
	if rt == nil || rt.Store == nil || rt.closed {
		return errors.New("serve.Runtime.StartSemanticCatchUp: runtime has no open store")
	}
	if !rt.SemanticSearchEnabled() {
		return nil
	}
	if rt.semanticCatchUpDone != nil {
		return errors.New("serve.Runtime.StartSemanticCatchUp: already started")
	}
	if err := rt.Store.EnterSemanticCatchUp(ctx); err != nil {
		return fmt.Errorf("serve.Runtime.StartSemanticCatchUp: entry: %w", err)
	}
	if logSink == nil {
		logSink = io.Discard
	}
	clock := rt.semanticCatchUpClock
	if clock == nil {
		clock = worker.RealClock{}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	rt.semanticCatchUpCancel = cancel
	rt.semanticCatchUpDone = done
	s := rt.Store
	go func() {
		defer close(done)
		defer cancel()
		failed := false
		for ctx.Err() == nil {
			active, err := s.RecheckSemanticCatchUp(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				if !failed {
					warn(logSink, "semantic Catch-Up: recheck failed, retrying")
				}
				failed = true
			} else {
				failed = false
				if !active {
					return
				}
			}
			clock.Sleep(ctx, worker.DefaultTopicCleanupPollInterval)
		}
	}()
	return nil
}

// ReleaseTopicUpgradeHold clears the message-upgrade hold
// StartTopicBackground set, so clean-up and vector-pass batches may run.
// Serve calls it where the upgrade engine's successful return is handled,
// after the flip has committed. On an engine failure serve shuts down and
// the hold stays until exit. It is safe on a runtime that never held, and
// more than once.
func (rt *Runtime) ReleaseTopicUpgradeHold() {
	if rt == nil {
		return
	}
	rt.topicUpgradeHold.Store(false)
}

// prefixWriter writes each Write (one whole line) to w behind a prefix, in
// one Write call, so concurrent lines stay whole.
type prefixWriter struct {
	w      io.Writer
	prefix string
}

func (p prefixWriter) Write(b []byte) (int, error) {
	if _, err := p.w.Write(append([]byte(p.prefix), b...)); err != nil {
		return 0, err
	}
	return len(b), nil
}

// EmbedGate returns the process's one embedder gate, created
// by OpenRuntime before any worker started and already handed to the
// embed and chunk workers. Every other background embed producer in
// serve passes it too: cmd/recall/serve.go hands it to the upgrade
// engine, and StartTopicBackground hands it to the Topic embed worker. Query embeds
// (Runtime.Embedder) and availability probes never pass it. It is
// non-nil on every Runtime OpenRuntime returned, with or without an
// embedder (with none it stays idle), and stays valid after Close. A
// nil Runtime, or one not built by OpenRuntime, returns nil, which
// producers treat as ungated.
func (rt *Runtime) EmbedGate() *embedgate.Gate {
	if rt == nil {
		return nil
	}
	return rt.embedGate
}

// Close cancels and joins the semantic Catch-Up recheck, then stops the
// background workers (Topic embedding, vector passes and
// clean-up first, then earlier runtime workers in reverse start order), then
// closes the embedder gate's log sink and the store. Errors from any
// stop or the close are folded into a single returned error (first
// non-nil wins); subsequent Close calls are no-ops.
//
// The workerStopTimeout is applied per worker. On a wedged worker,
// the timeout budget elapses and Close moves on to the next — the
// serve process exits with a bounded delay rather than blocking
// forever. Callers should cancel the ctx passed to OpenRuntime before
// Close; otherwise each embed, chunk, summary and propagate worker's
// Stop waits for its in-flight attempt to finish, up to
// workerStopTimeout.
func (rt *Runtime) Close() error {
	if rt == nil || rt.closed {
		return nil
	}
	rt.closed = true
	if rt.semanticCatchUpCancel != nil {
		rt.semanticCatchUpCancel()
		// The loop only does context-bound database calls and cancellable
		// waits. Join it fully: no recheck may outlive the database handle.
		<-rt.semanticCatchUpDone
		rt.semanticCatchUpCancel = nil
	}

	var firstErr error
	// Stop Topic embedding, vector passes and clean-up first, then earlier
	// runtime workers in reverse order. Chunker enqueues summary
	// work, so downstream stops before its producer.
	for i := len(rt.workers) - 1; i >= 0; i-- {
		stopCtx, cancel := context.WithTimeout(context.Background(), rt.workerStopTimeout)
		if err := rt.workers[i].Stop(stopCtx); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("serve.Runtime.Close: worker %d Stop: %w", i, err)
		}
		cancel()
	}
	rt.workers = nil
	if rt.topicEmbedUnsubscribe != nil {
		rt.topicEmbedUnsubscribe()
		rt.topicEmbedUnsubscribe = nil
	}

	// Every gate producer has stopped, so no batch or stretch line can
	// follow: close the gate's log sink. Its close error is swallowed,
	// like every RECALL_EMBED_GATE_LOG failure (the test seam never
	// fails serve). The gate stays readable through EmbedGate.
	_ = rt.embedGateLog.Close()
	rt.embedGateLog = nil

	if rt.Store != nil {
		if err := rt.Store.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("serve.Runtime.Close: store: %w", err)
		}
		rt.Store = nil
	}
	return firstErr
}

// resolveEmbedder mirrors cmd/recall/query.go's resolveEmbedder
// tier switch (RECALL_EMBEDDER: "" or "tei" → TEI client; "fake" →
// concept-table fake). Kept as an internal method rather than
// shared with cmd/ because the two callers have different failure
// tolerances: the CLI exits non-zero on any resolver failure, the
// resident process degrades. Duplicating the eight-line switch is
// cheaper than adding another surface package to house a shared
// helper.
func (rt *Runtime) resolveEmbedder() (core.Embedder, error) {
	tier := strings.ToLower(strings.TrimSpace(os.Getenv(config.EmbedderEnvVar)))
	switch tier {
	case "", config.EmbedderTierTEI:
		endpoint, err := config.ResolveTEIEndpoint("")
		if err != nil {
			return nil, err
		}
		return tei.New(tei.Options{BaseURL: endpoint})
	case config.EmbedderTierFake:
		path := os.Getenv(config.FakeConceptTablePathEnvVar)
		if path == "" {
			return nil, fmt.Errorf("%s=fake requires %s to point at a JSON concept-table file",
				config.EmbedderEnvVar, config.FakeConceptTablePathEnvVar)
		}
		tbl, err := fake.LoadConceptTable(path)
		if err != nil {
			return nil, err
		}
		return fake.New(tbl)
	default:
		return nil, fmt.Errorf("%s=%q: unknown tier (want %q or %q)",
			config.EmbedderEnvVar, tier,
			config.EmbedderTierTEI, config.EmbedderTierFake)
	}
}

// startEmbedWorker builds and starts the embed worker. A construct
// error surfaces to the caller so OpenRuntime can log-and-skip; a
// Start error does the same. Successful workers are appended to
// rt.workers so Close stops them in the right order. Its embed calls
// pass the runtime's embedder gate.
func (rt *Runtime) startEmbedWorker(ctx context.Context, emb core.Embedder, _ io.Writer) error {
	w, err := worker.New(worker.Options{Store: rt.Store, Embedder: emb, Gate: rt.embedGate})
	if err != nil {
		return err
	}
	if err := w.Start(ctx); err != nil {
		return err
	}
	rt.workers = append(rt.workers, w)
	return nil
}

// startChunkWorker builds and starts the chunk worker. The tier-2
// LLM Resolver is optional — a nil Resolver preserves the
// drop-the-boundary tier-1 semantics documented in
// internal/worker/chunk.go. Reflecting that policy here means the
// worker still runs when the llama-server sidecar is offline. The
// worker logs its row failures to logSink. Its chunk-text embeds and
// embed-health answer pass the runtime's embedder gate.
func (rt *Runtime) startChunkWorker(ctx context.Context, emb core.Embedder, logSink io.Writer) error {
	var resolver worker.Resolver
	if client, err := resolveLLMClient(); err == nil {
		r, rerr := worker.NewLLMBoundaryResolver(client)
		if rerr != nil {
			warn(logSink, "chunk worker tier-2 resolver disabled: %v", rerr)
		} else {
			resolver = r
		}
	} else {
		warn(logSink, "chunk worker tier-2 resolver disabled: %v", err)
	}
	w, err := worker.NewChunkWorker(worker.ChunkOptions{
		Store:    rt.Store,
		Embedder: emb,
		Resolver: resolver,
		Log:      logSink,
		Gate:     rt.embedGate,
	})
	if err != nil {
		return err
	}
	if err := w.Start(ctx); err != nil {
		return err
	}
	rt.workers = append(rt.workers, w)
	return nil
}

// startSummaryWorker builds and starts the summary worker if the
// LLM sidecar resolves. Independent of the embedder gate — the
// summary path never touches the embedder. The worker logs its row
// failures to logSink.
func (rt *Runtime) startSummaryWorker(ctx context.Context, logSink io.Writer) error {
	client, err := resolveLLMClient()
	if err != nil {
		return err
	}
	gen, err := worker.NewLLMSummaryGenerator(rt.Store, client)
	if err != nil {
		return err
	}
	w, err := worker.NewSummaryWorker(worker.SummaryOptions{
		Store:     rt.Store,
		Generator: gen,
		Log:       logSink,
	})
	if err != nil {
		return err
	}
	if err := w.Start(ctx); err != nil {
		return err
	}
	rt.workers = append(rt.workers, w)
	return nil
}

// startEditPropagateWorker builds and starts the edit-propagation
// worker. It drains coretype.PendingEditPropagate rows enqueued by
// core.IngestSink (enqueue-as-ack). No embedder or LLM
// dependency — the propagate handler goes through store.PropagateEdit
// which reworks affected chunks by enqueueing re-chunk/re-embed jobs
// on the same pending queue the existing chunk/embed workers drain.
func (rt *Runtime) startEditPropagateWorker(ctx context.Context) error {
	w, err := propagate.NewEditWorker(propagate.Options{Store: rt.Store})
	if err != nil {
		return err
	}
	if err := w.Start(ctx); err != nil {
		return err
	}
	rt.workers = append(rt.workers, w)
	return nil
}

// startDeletePropagateWorker builds and starts the delete-propagation
// worker. Symmetric to startEditPropagateWorker: drains
// coretype.PendingDeletePropagate rows via store.PropagateDelete.
func (rt *Runtime) startDeletePropagateWorker(ctx context.Context) error {
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: rt.Store})
	if err != nil {
		return err
	}
	if err := w.Start(ctx); err != nil {
		return err
	}
	rt.workers = append(rt.workers, w)
	return nil
}

// BuildAvailabilityProbes assembles the status provider for the
// resident-process surfaces. The five signals come from:
//
//   - DB: rt.Store.DB() — always present once OpenRuntime returned.
//   - Embedder: a TEI health seam resolved from the same env-var
//     precedence as the embed worker; a mis-configured or unreachable
//     TEI reports the corresponding probe down at Status() time.
//   - Chunker: a llama-server health seam via llm.HTTPClient.Health.
//   - Ingest source: rt.Deployment (resolved at start, so call this
//     after ResolveDeployment) — set when a connector instance is
//     configured, enabled or not; open mode has none, so its ingest
//     path reports ReasonNoIngestSource.
//   - Upgrade: the canonical upgrade-state reader over the store DB.
//
// In a connector deployment it also wires the connector health of the
// enabled instances, read from the store's durable rows. Open
// mode wires none.
//
// It also wires the supervisor block reader over the runtime's
// state directory, the same directory the one-shot CLI path reads, so
// both status surfaces produce the same block. A Runtime built without
// OpenRuntime (no state directory) carries no block.
//
// Sidecar client constructor failures (mis-configured endpoint) log a
// one-line warning to logSink and leave the seam nil so the probe
// reports down with the standard reason string. logSink also receives
// initial panic stacks and counted probe summaries (Probes.Log). logSink==nil is
// treated as io.Discard.
// While semantic search is off, both sidecar seams stay nil without resolving
// their environment settings; the held choice tells aggregation to ignore
// those signals. The remaining probes are wired as usual.
//
// The returned *availability.Probes satisfies core.StatusProvider —
// callers pass it to both the MCP recall_status closure (via
// core.Status) and core.WithAvailability (via the query call site).
func (rt *Runtime) BuildAvailabilityProbes(logSink io.Writer) *availability.Probes {
	if logSink == nil {
		logSink = io.Discard
	}
	// Tier-aware embedder health seam. See resolveEmbedderHealth
	// (oneshot.go) for the RECALL_EMBEDDER tier semantics — the same
	// helper serves resident-process and one-shot CLI paths so a
	// fake-tier deployment (unit-tier seam / acceptance harness) does
	// not silently probe a TEI endpoint that isn't running.
	var embHealth availability.HealthChecker
	var chunkHealth availability.HealthChecker
	if rt.SemanticSearchEnabled() {
		embHealth = resolveEmbedderHealth(logSink)
		if endpoint, lerr := config.ResolveLLMEndpoint(""); lerr == nil {
			if c, cerr := llm.New(llm.Options{BaseURL: endpoint}); cerr == nil {
				chunkHealth = c
			} else {
				warn(logSink, "status: llama-server health seam disabled: %v", cerr)
			}
		} else {
			warn(logSink, "status: llama-server health seam disabled: %v", lerr)
		}
	}
	var db *sql.DB
	var supervisor *availability.SupervisorStateReader
	var connectors availability.ConnectorHealthSource
	var catchUp availability.CatchUpReader
	var ingestSource bool
	if rt != nil && rt.Store != nil {
		db = rt.Store.DB()
		connectors = newConnectorHealthSource(rt.Store, rt.Deployment)
		catchUp = newCatchUpReader(rt.Store)
	}
	if rt != nil {
		ingestSource = hasIngestSource(rt.Deployment)
	}
	if rt != nil && rt.stateDir != "" {
		supervisor = availability.NewSupervisorStateReader(rt.stateDir, nil)
	}
	return &availability.Probes{
		SemanticSearchOff:      !rt.SemanticSearchEnabled(),
		DB:                     db,
		Embedder:               embHealth,
		Chunker:                chunkHealth,
		IngestSourceConfigured: ingestSource,
		Upgrade:                availability.NewUpgradeStateReader(db),
		CatchUp:                catchUp,
		Supervisor:             supervisor,
		Connectors:             connectors,
		Log:                    logSink,
	}
}

// SetSinkAvailability binds the ingest-refusal gate on
// the runtime's canonical ingest sink, building the sink on first use.
// cmd/recall/serve.go calls it once the availability provider is built
// and before StartConnectors, which refuses to start until a non-nil
// gate is bound, so no connector emission bypasses the gate. A nil gate
// clears the binding.
func (rt *Runtime) SetSinkAvailability(g core.IngestChecker) {
	if rt == nil {
		return
	}
	if rt.ingestSink == nil {
		if rt.Store == nil {
			return
		}
		rt.ingestSink = core.NewIngestSink(rt.Store)
	}
	rt.ingestSink.SetIngestAvailability(g)
	// StartConnectors refuses to start before the gate is bound.
	rt.sinkGateBound = g != nil
}

// resolveLLMClient builds a loopback llama-server client from the
// internal/config env seam. Returns nil, err when the sidecar
// endpoint fails validation (loopback discipline is structural
// inside llm.New) so the caller can degrade the affected worker
// without a nil-check dance on the client.
func resolveLLMClient() (llm.Client, error) {
	endpoint, err := config.ResolveLLMEndpoint("")
	if err != nil {
		return nil, err
	}
	return llm.New(llm.Options{BaseURL: endpoint})
}

// warn writes a single operator-facing warning line to the
// caller-provided sink. Kept as a helper so the OpenRuntime body
// stays legible and a future switch to a structured logger is a
// one-file edit.
func warn(w io.Writer, format string, args ...any) {
	if w == nil {
		return
	}
	fmt.Fprintf(w, "recall serve: "+format+"\n", args...)
}
