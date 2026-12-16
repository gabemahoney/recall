// Package worker owns background message and Topic embedding, chunking,
// summarization and Topic clean-up under a shared library-lifecycle contract.
//
// # Contract with the ingest side
//
// Ingest is durably complete at enqueue: core.IngestSink writes the
// canonical row + the embed pending row inside one transaction, and
// returns. The embed worker drains those rows asynchronously; its
// slowness or failure can never block or fail a query. The
// only observable coupling with ingest is the pending_work row shape,
// which is defined in coretype/store and NOT re-invented here.
//
// # Crash safety
//
// Completion is recorded ONLY after the vector write commits, or the
// store skips it because the item changed since it was read. A crash
// between the embed call and the write leaves the row in_progress; a
// crash between the write and CompletePending leaves it in_progress
// too. On restart, Worker.Start calls RequeueInProgress to move both
// back to 'pending', and the next drain re-processes them. Because
// WriteEmbedding is replace-not-duplicate at the vec0 primary key,
// re-processing produces no duplicate rows and no corrupt state.
//
// # Active model and the upgrade window
//
// The store write path deliberately does NOT auto-bootstrap the
// active model ID (see internal/store/embeddings.go's DESIGN NOTE).
// The worker itself never sets the
// active model ID. Startup's config-driven routing owns the lifecycle
// (config loader validates + first-run initialization writes; the
// upgrade flip changes the model atomically). Before each claim, writeModel in
// this file reads the upgrade gate and the active model afresh, never
// caching either: while an upgrade is in progress the worker
// claims nothing, so its rows wait for the flip (or a cancel); then
// it writes under the active model of that moment, the new one after a
// flip in this process. If no active ID is recorded, the worker
// refuses to run (startup must run first).
//
// WriteEmbedding's ErrActiveModelUnset / ErrModelInactive /
// ErrUpgradeInProgress remain the store's structural gate,
// read in the write's own transaction. A refusal that only says the
// model the attempt read is no longer the one to write under
// (heldWrite) returns the row unchanged, as no failure.
//
// # Concurrency
//
// A small configurable pool of goroutines calls ProcessOne in a loop.
// Claiming is a single write transaction (see store.ClaimPending) so
// SQLite's write lock serializes pool members. Correctness does not
// depend on pool size: with pool=1 the queue drains sequentially,
// with pool=N it drains in parallel, and either way each row runs
// exactly once per successful attempt.
//
// # The embedder gate
//
// In recall serve the worker is a message producer of the embedder
// gate (Options.Gate, internal/embedgate). Each attempt opens
// one stretch (embedgate.ProducerItemEmbed) once a nonempty item text is resolved and
// closes it, deferred, after the row's outcome is recorded: complete
// (including a vector the store's re-check skipped because the item
// changed), terminal failure, retry, or the row returned for a model
// upgrade (heldWrite). Deleted-item, empty-text and malformed-payload attempts
// open no stretch: they have no embedding work. This prevents overlapping
// no-op attempts in a pool from indefinitely holding Topic work behind
// an empty message turn. So a
// stretch never spans a retry backoff, an idle poll or an upgrade hold,
// all of which happen between attempts. The embed call is admitted as
// one message batch of one input immediately before it and completed as
// soon as it returns, before that re-check and the vector write. Pool goroutines run their stretches and
// batches independently; the gate admits message batches concurrently.
// A gate wait ended by the context fails the attempt with an error
// wrapping the context's, exactly as a cancelled embed call does. With
// no gate (nil, every construction outside serve) nothing changes.
//
// # Retry & backoff (in-memory)
//
// A malformed payload or a confirmed refusal of the message's own
// text ends the job through FailPending. A refusal is confirmed only
// when Embed returns a typed input rejection with HTTP status 400,
// 413 or 422 and an immediate Probe succeeds without cancellation.
// All other errors, including a failed probe or malformed embedder
// answer, are retried via RetryPendingLast, behind other pending work.
// The worker parks an in-memory not-before timestamp keyed by row ID.
// Claims skip at most maxBackoffExclusions rows until their not-before;
// an omitted row may retry early, but cannot starve the queue.
// The backoff state is intentionally not persisted —
// a restart forgets it, which is fine because Start's RequeueInProgress
// already resets the queue to a clean state and the next probe
// re-establishes reachability. See Clock below for the test seam.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

// DefaultBatchSize is the number of texts the worker sends to the
// embedder per Embed call. Tuned small because the TEI server
// batches internally; a fat outer batch would only serialise our
// error handling. Overridable via Options.BatchSize.
const DefaultBatchSize = 8

// DefaultPoolSize is the number of goroutines Start spawns. One is
// the safe default because the single-writer sqlite serialization
// means additional goroutines contend on the write lock anyway; the
// pool exists so an operator can raise it if the embedder becomes
// the bottleneck.
const DefaultPoolSize = 1

// DefaultBaseBackoff / DefaultMaxBackoff cap the exponential in-memory
// retry backoff. The base is small so a transient blip clears fast,
// the cap keeps a wedged embedder from starving other rows forever
// (the cap is reached in a handful of attempts).
const (
	DefaultBaseBackoff = 100 * time.Millisecond
	DefaultMaxBackoff  = 5 * time.Second
)

// DefaultPollInterval is the delay a background pool goroutine waits
// between empty polls. Deterministic tests never observe this — they
// drive the worker through Drain / ProcessOne, which do NOT sleep.
const DefaultPollInterval = 250 * time.Millisecond

// Clock is the test seam. RealClock uses wall time; testkit-side
// helpers supply a fake that advances only on demand so drain tests
// remain deterministic (no wall-clock sleeps allowed).
type Clock interface {
	Now() time.Time
	// Sleep blocks for d or until ctx is done, whichever comes first.
	// Test clocks may treat this as a no-op — Drain / ProcessOne never
	// call Sleep, so a test that only exercises those methods observes
	// the clock as a pure Now() source.
	Sleep(ctx context.Context, d time.Duration)
}

// RealClock is the wall-clock implementation used in production.
type RealClock struct{}

// Now returns time.Now().
func (RealClock) Now() time.Time { return time.Now() }

// Sleep blocks for d, cancellable via ctx.
func (RealClock) Sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// Options configures New. Zero values fall back to the Default*
// constants above; only Store and Embedder are required.
type Options struct {
	Store    *store.Store
	Embedder core.Embedder

	BatchSize    int
	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration

	// Clock is the wall-time abstraction (see Clock). Zero uses
	// RealClock; tests inject a controllable one.
	Clock Clock

	// Gate is the embedder gate the worker's embed calls pass (see
	// docs/architecture/topics.md#the-embedder-gate). Nil is ungated: the
	// worker behaves exactly as it does without one.
	Gate *embedgate.Gate
}

// Stats is the drain result reported by Drain / DrainN.
type Stats struct {
	// Processed counts rows that reached CompletePending on this
	// call — the vector write committed and the row moved to 'done'.
	// The no-op path for a since-deleted item counts as Processed
	// too: the row moved to 'done' and there is no work left for it.
	// So does an embed row whose write the store skipped because the
	// item was deleted or edited after the worker read it.
	Processed int
	// Failed counts attempts that ended in an error, whether retried
	// as 'pending' or marked terminally 'failed'. A single row can
	// contribute multiple Failed increments across successive drains
	// if the embedder stays unreachable — Failed is per-attempt, not
	// per-row. An attempt whose write was held back by a model upgrade
	// (heldWrite) counts in neither field, and neither does a chunk
	// attempt sent back because a span's items changed before its write
	// (errSpanChanged).
	Failed int
}

// Worker is the embed worker's lifecycle handle. Construct via New;
// the zero value is not usable.
type Worker struct {
	store *store.Store
	emb   core.Embedder

	batchSize    int
	poolSize     int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	pollInterval time.Duration
	clock        Clock

	// gate is the embedder gate (Options.Gate); nil is ungated.
	gate *embedgate.Gate

	// upgradeState reads the upgrade_state row, the upgrade gate,
	// before each claim (writeModel).
	upgradeState *availability.UpgradeStateReader

	// backoffMu guards the row-id → next-attempt-time map used to
	// implement retry backoff without touching the schema.
	backoffMu sync.Mutex
	backoff   map[int64]backoffEntry

	// Lifecycle state for Start/Stop.
	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{} // claimed row IDs Stop must not orphan
}

type backoffEntry struct {
	notBefore time.Time
	attempts  int
	// rejections counts the attempts that ended in a rejection of the
	// row's own, and confirmed records that one was confirmed as such
	// (retry.go). Only the summary worker sets them; it caps
	// rejections.
	rejections int
	confirmed  bool
}

// New constructs a Worker. The Store and Embedder are required; a
// nil for either returns an error. Zero-valued knobs pick the
// Default* constants above.
func New(opts Options) (*Worker, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.New: Store is required")
	}
	if opts.Embedder == nil {
		return nil, errors.New("worker.New: Embedder is required")
	}
	w := &Worker{
		store:        opts.Store,
		emb:          opts.Embedder,
		upgradeState: availability.NewUpgradeStateReader(opts.Store.DB()),
		batchSize:    opts.BatchSize,
		poolSize:     opts.PoolSize,
		baseBackoff:  opts.BaseBackoff,
		maxBackoff:   opts.MaxBackoff,
		pollInterval: opts.PollInterval,
		clock:        opts.Clock,
		gate:         opts.Gate,
		backoff:      map[int64]backoffEntry{},
		inFlight:     map[int64]struct{}{},
	}
	if w.batchSize <= 0 {
		w.batchSize = DefaultBatchSize
	}
	if w.poolSize <= 0 {
		w.poolSize = DefaultPoolSize
	}
	if w.baseBackoff <= 0 {
		w.baseBackoff = DefaultBaseBackoff
	}
	if w.maxBackoff <= 0 {
		w.maxBackoff = DefaultMaxBackoff
	}
	if w.pollInterval <= 0 {
		w.pollInterval = DefaultPollInterval
	}
	if w.clock == nil {
		w.clock = RealClock{}
	}
	return w, nil
}

// Start spawns the background pool. Any 'in_progress' embed rows
// from a prior process are requeued first so a crashed predecessor
// does not leave rows claimed forever.
//
// Start returns immediately once the goroutines are launched. Use
// Stop to halt them; the pool respects both Stop and the ctx passed
// to Start.
func (w *Worker) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("worker.Start: already started")
	}
	if _, err := w.store.RequeueInProgress(ctx, coretype.PendingEmbed); err != nil {
		return fmt.Errorf("worker.Start: requeue prior in-progress: %w", err)
	}
	w.stopping = make(chan struct{})
	w.stopped = make(chan struct{})
	w.started = true

	var wg sync.WaitGroup
	for i := 0; i < w.poolSize; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runLoop(ctx)
		}()
	}
	go func() {
		wg.Wait()
		// Belt: if any row is still in_progress when the pool
		// unwinds (e.g. hard ctx cancel between claim and complete),
		// requeue so no row is orphaned. The inline ProcessOne
		// retry path already covers ordinary failures; this is the
		// defensive backstop for cancelled contexts.
		requeueCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = w.store.RequeueInProgress(requeueCtx, coretype.PendingEmbed)
		close(w.stopped)
	}()
	return nil
}

// Stop signals the pool to halt and waits for it to unwind. The
// contract is "finish or safely re-queue the in-flight row" — the
// pool goroutines check the stopping channel between claims, so an
// in-flight ProcessOne runs to completion before the goroutine
// notices the stop. If ProcessOne is mid-work when a ctx is
// cancelled, the row is requeued by the Start-side backstop above.
//
// Stop is idempotent on a stopped worker.
func (w *Worker) Stop(ctx context.Context) error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	select {
	case <-w.stopping:
		// already stopping
	default:
		close(w.stopping)
	}
	stopped := w.stopped
	w.lifeMu.Unlock()

	select {
	case <-stopped:
		w.lifeMu.Lock()
		w.started = false
		w.lifeMu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runLoop is one pool goroutine's body. It repeatedly calls
// ProcessOne; when the queue is empty, or held while a model upgrade
// is in progress, it sleeps for pollInterval or until Stop / ctx
// cancellation. An attempt whose write a model upgrade held back
// counts as work (see ProcessOne), so the loop checks again at once:
// it then idles while the upgrade is in progress, or writes under the
// model a flip committed. Typed-unreachable errors from ProcessOne are
// absorbed as retries; only genuinely fatal errors (context cancelled,
// store.ErrActiveModelUnset read before startup routing recorded a
// model) unwind the loop, and even those never crash the process — the
// goroutine returns and its sibling goroutines continue.
func (w *Worker) runLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopping:
			return
		default:
		}
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			// Fatal-to-caller errors reach here (Drain-style callers
			// get them; the background loop swallows and idles until
			// Stop). Sleep before the next attempt so an unset active
			// model or a failing store does not busy-loop.
			w.clock.Sleep(ctx, w.pollInterval)
			continue
		}
		if worked {
			continue
		}
		// Queue empty (or all remaining rows were excluded for backoff),
		// held for a model upgrade, or one purging row stepped aside.
		// No transaction or embedding stretch is held during this wait.
		w.clock.Sleep(ctx, w.pollInterval)
	}
}

// Drain synchronously processes embed rows until no claimable embed
// row remains, a model upgrade holds the queue, or a purging row steps
// aside, and returns the (processed, failed) counts. Terminates (no spin) when
// only non-embed kinds remain in pending_work — ClaimPending filters
// by kind, so a queue of chunk / propagate rows looks empty here.
// Claims exclude at most maxBackoffExclusions backed-off rows; omitted
// rows may retry early. Drain can continue during an outage until
// recovery or context cancellation.
//
// A row whose write a model upgrade held back mid-attempt (heldWrite)
// does not end the drain: Drain goes round again, and the next
// writeModel check either holds the queue, ending the drain with the
// row pending, or reads the model a flip committed, and this Drain
// writes the row under it.
//
// Drain does not sleep. Retryable and terminal failures are absorbed
// as Failed counts; only retried rows are left pending for the next Drain.
// A purging conversation's row goes behind pending work without a Failed
// count and ends this drain. Background workers wait one poll interval before
// claiming again, so an all-purging queue cannot spin or hold the write lock
// while searching for an eligible conversation.
func (w *Worker) Drain(ctx context.Context) (Stats, error) {
	var stats Stats
	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		s, worked, err := w.processOne(ctx)
		if err != nil {
			return stats, err
		}
		if !worked {
			return stats, nil
		}
		stats.Processed += s.Processed
		stats.Failed += s.Failed
	}
}

// DrainN processes at most n embed rows and returns the counts. Used
// by testkit to produce a partially-drained state deterministically.
// n <= 0 returns zeroed stats without touching the queue. An attempt
// counts toward n whether it completed, failed terminally, was retried
// or had its write held back by a model upgrade; DrainN stops early
// when Drain would.
func (w *Worker) DrainN(ctx context.Context, n int) (Stats, error) {
	var stats Stats
	for i := 0; i < n; i++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		s, worked, err := w.processOne(ctx)
		if err != nil {
			return stats, err
		}
		if !worked {
			return stats, nil
		}
		stats.Processed += s.Processed
		stats.Failed += s.Failed
	}
	return stats, nil
}

// ProcessOne claims and processes at most one embed row. Returns
// (worked=true) when a row was claimed and its attempt finished:
// completed, failed terminally, retried, or held back because a model
// upgrade entered or a flip committed during the attempt, so the row
// went back unchanged (heldWrite) and the caller should call again;
// that call holds or writes under the new model. Returns (worked=false)
// when no claimable row remained, or when a model upgrade holds the queue,
// so nothing was claimed. A purging row also returns worked=false after
// stepping behind other pending work with no failure: the caller must yield
// until its next poll, not immediately reclaim it. This avoids a retry spin
// without a purge-prefix scan or an exclusion list that grows with the queue.
// Errors returned here are fatal-to-the-caller
// conditions (unset active ID, store IO failure); typed-unreachable
// embedder errors are absorbed as retries and do not surface.
func (w *Worker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

// processOne is the shared implementation. It returns a per-call
// Stats delta (0/1 in each field) so Drain / DrainN can accumulate
// without re-implementing the branching.
func (w *Worker) processOne(ctx context.Context) (Stats, bool, error) {
	model, held, err := writeModel(ctx, w.store, w.upgradeState)
	if err != nil || held {
		return Stats{}, false, err
	}
	exclude := w.backoffExclusions()
	row, ok, err := w.store.ClaimPending(ctx, coretype.PendingEmbed, exclude)
	if err != nil {
		return Stats{}, false, err
	}
	if !ok {
		return Stats{}, false, nil
	}
	w.markInFlight(row.ID, true)
	defer w.markInFlight(row.ID, false)
	// Open only for a nonempty resolved text, then keep the stretch
	// through outcome recording below. Non-embedding attempts must not
	// create overlapping empty stretches that can starve Topic work.
	var stretch *embedgate.Stretch
	defer func() { stretch.End() }()
	attemptErr := w.processRow(ctx, row, model, func() {
		stretch = w.gate.StartStretch(embedgate.ProducerItemEmbed)
	})
	if errors.Is(attemptErr, store.ErrConversationPurging) {
		// Check only this claimed row, outside the claim transaction.
		// Step behind pending work with no failure or backoff growth.
		// worked=false ends a synchronous drain and makes runLoop wait one
		// poll interval, even when every pending row belongs to a purge.
		// After deletion, the same row takes the missing-item drain path.
		if err := w.store.RetryPendingLast(ctx, row.ID); err != nil {
			return Stats{}, false, err
		}
		return Stats{}, false, nil
	}
	if heldWrite(attemptErr) {
		// Not a failure of the row: the model the attempt read is no
		// longer the one to write under. It goes back in place, with no
		// backoff, and counts as work with empty Stats, so the caller
		// goes straight to its next writeModel check (heldWrite).
		if err := w.store.RetryPending(ctx, row.ID); err != nil {
			return Stats{}, true, err
		}
		return Stats{}, true, nil
	}
	if errors.Is(attemptErr, errMalformedPayload) || errors.Is(attemptErr, errConfirmedRefusal) {
		// Dead-letter: a malformed payload or confirmed input refusal
		// cannot succeed on retry.
		// Terminal 'failed' status keeps it grep-visibly distinct
		// from the deleted-item / empty-text no-op path (which
		// completes as 'done' because those outcomes are
		// semantically correct — nothing to embed, no error).
		w.clearBackoff(row.ID)
		if err := w.store.FailPending(ctx, row.ID); err != nil {
			return Stats{Failed: 1}, true, err
		}
		return Stats{Failed: 1}, true, nil
	}
	if attemptErr == nil {
		w.clearBackoff(row.ID)
		if err := w.store.CompletePending(ctx, row.ID); err != nil {
			// Failed to mark done AFTER the vector write committed.
			// The row stays in_progress; a restart's
			// RequeueInProgress will move it back and the
			// replace-not-duplicate write re-runs safely. Return
			// the error so a synchronous Drain surfaces it, but
			// count the row as processed — the observable state
			// (embedding written) matches.
			return Stats{Processed: 1}, true, err
		}
		return Stats{Processed: 1}, true, nil
	}

	// Retry path. RetryPendingLast returns the row behind other pending
	// work; we bump the in-memory backoff. Typed-unreachable errors are the
	// primary retry driver; other retryable errors follow the same
	// path.
	w.bumpBackoff(row.ID)
	if err := w.store.RetryPendingLast(ctx, row.ID); err != nil {
		return Stats{Failed: 1}, true, err
	}
	return Stats{Failed: 1}, true, nil
}

// errMalformedPayload is the sentinel processRow returns for a
// row whose payload cannot be decoded or is missing required
// fields. processOne translates it into the terminal 'failed'
// transition via FailPending (dead-letter — semantically distinct
// from the deleted-item / empty-text no-op that lands in 'done').
var errMalformedPayload = errors.New("worker: malformed embed payload")

// errConfirmedRefusal signals that Embed refused the message's own
// text and an immediate probe succeeded without cancellation.
// processOne records it through FailPending, preserving the item's data.
var errConfirmedRefusal = errors.New("worker: confirmed embed input refusal")

// processRow resolves the item, embeds its text and writes the vector
// under model (writeModel); processOne records the queue outcome. The
// deleted-item no-op path is handled here — a missing item is not an
// error, it is a completed row with no side effect, and so is an item
// deleted or edited between the read and the write, whose vector the
// store skips (store.WriteEmbedding). Retryable errors are returned so
// processOne can drive the retry transition; errMalformedPayload and
// errConfirmedRefusal signal the terminal-failure transition.
// startStretch opens the caller-owned stretch only once this attempt has
// resolved a nonempty input; the caller ends it after queue bookkeeping.
func (w *Worker) processRow(ctx context.Context, row store.PendingRow, model string, startStretch func()) error {
	var payload struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return errMalformedPayload
	}
	if payload.Source == "" || payload.ExternalID == "" {
		return errMalformedPayload
	}

	it, err := w.store.LookupItemByExternalID(ctx, payload.Source, payload.ExternalID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Deleted-item no-op: nothing to embed, and the
			// delete-propagate path already handles vector
			// cleanup. Complete the row.
			return nil
		}
		return err
	}
	// The claim has committed: avoid backend work for a purging item.
	// The store checks again in the vector write's transaction to close
	// the race with a purge fixed after this read.
	purging, err := w.store.ConversationPurgeRunning(ctx, it.Source, it.Scope)
	if err != nil {
		return err
	}
	if purging {
		return store.ErrConversationPurging
	}
	if it.Text == "" {
		// Empty text: nothing to embed. Complete the row so the
		// queue drains.
		return nil
	}
	startStretch()

	// Batching: the embed pending row is one item, so a single
	// call is one text. Keeping the batch-shaped Embed call here
	// exercises that path even for individual items.
	//
	// The call is one message batch of the embedder gate, admitted
	// immediately before it and completed as soon as it returns, before
	// the write. A gate wait the context ends returns an error wrapping
	// the context's, which takes the retry path below exactly as a
	// cancelled embed call does. ctx reaches the embedder unchanged.
	// Done is idempotent; the deferred call only covers a panic.
	texts := []string{it.Text}
	batch, err := w.gate.AdmitMessage(ctx, len(texts))
	if err != nil {
		return err
	}
	defer batch.Done()
	vectors, err := w.emb.Embed(ctx, texts)
	batch.Done()
	if err != nil {
		// Only an outright refusal of this input can be terminal.
		// Cancellation takes precedence, even if a backend wraps it
		// in a typed rejection or a probe ignores the cancelled context.
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		var refusal *core.BackendRejectedInputError
		if errors.As(err, &refusal) {
			switch refusal.StatusCode {
			case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
				// A failed probe cannot confirm that the refusal belongs
				// to this message, so it keeps the original error retryable.
				if _, probeErr := w.emb.Probe(ctx); probeErr == nil && ctx.Err() == nil {
					return errConfirmedRefusal
				}
			}
		}
		return err
	}
	if len(vectors) != 1 {
		return fmt.Errorf("worker: embedder returned %d vectors, expected 1", len(vectors))
	}

	// The skipped report is not needed: a write the store skipped
	// because the item was deleted or edited since the read above
	// completes the row like a written one. Nothing is left to
	// do for it: a deleted item needs no vector, and an edit enqueued
	// its own re-embed of the current text in the transaction that
	// changed it.
	if _, err := w.store.WriteEmbedding(ctx, store.Embedding{
		ID:      it.ID,
		Kind:    store.EmbeddingKindItem,
		Source:  it.Source,
		Scope:   it.Scope,
		ModelID: model,
		Text:    it.Text,
		Vector:  vectors[0],
	}); err != nil {
		// A heldWrite refusal (an upgrade entered, or a flip
		// committed, since processOne read model) sends the row back
		// unchanged; every other write error, a late
		// ErrActiveModelUnset from an operator clearing the row
		// included, is retried. Either way the row stays pending.
		return err
	}
	return nil
}

// writeModel is the embed and chunk workers' check before they claim a
// row: may they write vectors now, and under which model? It
// reports held while the upgrade_state row marks an upgrade in
// progress, read through the reader the query and ingest gates use, so
// the worker claims nothing: its pending rows wait for the flip (or a
// cancel), and the chunk worker sends the chunker nothing for chunks it
// could not write. Otherwise it reads the active model afresh, never
// caching it, so the first attempt after a flip in this process writes
// under the new model. The worker NEVER sets
// the active model ID — startup's config-driven routing (first-run
// initialization + upgrade flip) is the sole owner of that row. A DB
// with no active ID recorded means startup routing has not run yet, so
// this returns store.ErrActiveModelUnset unchanged.
//
// Why wait rather than write under the old model through the window:
// queries are refused until the flip, and the flip's superseded
// deletion removes every vector under the old model. An item's comes
// back from the re-embed, but a chunk created during the window lies
// past the snapshot the re-embed covers (upgrade.EnterUpgradeMode), so
// it would be left with no vector under the new model.
func writeModel(ctx context.Context, s *store.Store, gate *availability.UpgradeStateReader) (model string, held bool, err error) {
	row, err := gate.Read(ctx)
	if err != nil {
		return "", false, err
	}
	if row.InProgress {
		return "", true, nil
	}
	active, ok, err := s.GetActiveModelID(ctx)
	if err != nil {
		return "", false, err
	}
	if !ok {
		return "", false, store.ErrActiveModelUnset
	}
	return active, false, nil
}

// heldWrite reports whether err is the store refusing an attempt's
// vector write because the model the attempt read in writeModel is no
// longer the one to write under: an upgrade entered since
// (store.ErrUpgradeInProgress) or a flip committed since
// (store.ErrModelInactive). The store reads both in the write's own
// transaction, so the check before the claim needs no lock across the
// attempt. Neither says anything about the row: the worker returns it
// to the queue in place, with no backoff, no failure counted and no
// log line, and reports the attempt as work, so Drain and runLoop go
// straight to the next writeModel check.
//
// That check cannot spin: it reads the same two rows the store's
// refusal read (upgrade_state's in_progress and service_metadata's
// active model), and the refusal saw them committed. After
// ErrUpgradeInProgress it holds (worked=false) unless the upgrade has
// since finished; after ErrModelInactive it reads the model the flip
// committed, which the next write passes. Only another upgrade
// transition committed between that check and the write can refuse the
// row again.
func heldWrite(err error) bool {
	return errors.Is(err, store.ErrUpgradeInProgress) || errors.Is(err, store.ErrModelInactive)
}

// backoffExclusions returns at most maxBackoffExclusions of the IDs
// whose backoff has not yet elapsed (see maxBackoffExclusions for why
// the cap is safe).
func (w *Worker) backoffExclusions() []int64 {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	if len(w.backoff) == 0 {
		return nil
	}
	return backoffExclusions(w.backoff, w.clock.Now())
}

func (w *Worker) clearBackoff(id int64) {
	w.backoffMu.Lock()
	delete(w.backoff, id)
	w.backoffMu.Unlock()
}

// bumpBackoff advances the exponential backoff for a row. The delay
// doubles with each attempt, capped at maxBackoff.
func (w *Worker) bumpBackoff(id int64) {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	e := w.backoff[id]
	e.attempts++
	d := w.baseBackoff * (1 << uint(min(e.attempts-1, 30)))
	if d <= 0 || d > w.maxBackoff {
		d = w.maxBackoff
	}
	e.notBefore = w.clock.Now().Add(d)
	w.backoff[id] = e
}

func (w *Worker) markInFlight(id int64, on bool) {
	w.lifeMu.Lock()
	if on {
		w.inFlight[id] = struct{}{}
	} else {
		delete(w.inFlight, id)
	}
	w.lifeMu.Unlock()
}
