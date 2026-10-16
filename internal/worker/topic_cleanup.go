package worker

// The Topic clean-up worker (SR-8.3, SR-8.4). Design: this comment and
// docs/architecture/topics.md, section 20 "Clean-up and the expired-lease
// sweep". It runs in every recall serve, with or without an embedder (never
// in a one-shot command), is started by serve.Runtime.StartTopicBackground
// after startup routing and is stopped, as a runtime worker, before the store
// closes. It does two jobs on one goroutine:
//
//   - the expired-lease sweep (store.SweepExpiredTopicLeases), once at start
//     and then every TopicCleanupOptions.SweepInterval (the store's TopicLeaseSweepInterval,
//     a third of the lease period, by default);
//   - clean-up of what merges, removes, deletes and abandoned stages leave behind,
//     one batch at a time across owners, each committed before the next
//     (store.FindTopicCleanup and store.RunTopicCleanupBatch, which own the
//     row kinds, the row budget, the vector cap and the 150 ms spacing). Moves
//     precede purge, so a move normally deletes its own collapsed rows. Vector
//     space uses store.DiscoverTopicVectorSpace, RunTopicChunkDeletion and
//     RunTopicCompactionBatch, under that same spacing (SR-8.1, SR-8.4).
//
// # The loop
//
// Each pass runs the sweep when it is due, then, unless clean-up is held,
// alternates row and vector-space batch attempts when both have work, so neither
// can starve the other. Within row work, the store's kind order is unchanged.
// Vector discovery selects all empty older chunks of a partition before its
// compaction; compaction reselects the sparsest older source for each batch of
// at most 64 exact-byte moves, until empty, then deletion precedes more compaction.
// Every vector attempt rediscovers work, including when no row work is found. A
// pass that ran a batch goes straight to the next, so the sweep's due time is
// checked between batches (a batch is spaced, so a long drain cannot starve
// it). A pass with nothing to do, a held clean-up or a failure waits
// TopicCleanupOptions.PollInterval (2 s by default; a held pass on the pause
// seam waits 50 ms; less when the sweep is due sooner) and tries again. Idle
// waits are capped by TopicCleanupVectorPollInterval (10 s), including when a
// longer PollInterval was supplied, so idle vector discovery meets SR-8.4.
// Only the next class to try is remembered: work is rediscovered from what is
// committed, so a stop, a crash or a restart at any point
// leaves a state the next run finishes. Moves write the placement reads already
// expose, and removed rows are already non-live, so visible values and usage
// stay unchanged; purging retained index rows can change lexical statistics
// (docs/architecture/topics.md, section 11).
//
// # What is held
//
// Clean-up batches (not the sweep) are held while either of these says so:
//
//   - the RECALL_TOPIC_CLEANUP_PAUSE test seam (TopicCleanupPauseEnvVar): when
//     it names a file that does not exist, no batch runs; once the file
//     exists the loop is released. Unset or empty, the default, means no
//     pause. It is read at each pass, like the pre-publish pause seam of the
//     staged add (internal/core).
//   - the message-upgrade hold (TopicCleanupOptions.UpgradeHold): a small
//     signal the caller owns that reports whether a message upgrade runs. No
//     batch starts while it reports one, so clean-up never competes with the
//     upgrade for the write lock. serve.Runtime sets it for an upgrade or a
//     resume and releases it when the upgrade engine returns successfully.
//
// Both holds are rechecked after discovery, before starting any batch kind,
// including physical merge completion.
//
// The sweep is never held by either: a dead call's lease must expire whether
// or not clean-up may run. It abandons the stage and leaves its rows for
// clean-up.
//
// # Failure
//
// A batch or a sweep that fails (a busy timeout, a transient error) is logged
// with a fixed text, once per streak of failures, and retried on a later
// pass; a success ends the streak. A failure stops nothing and changes
// nothing a caller sees. The worker has no recover: a bug crashes the
// process, as every background worker does (engineering best practices). Log
// lines hold fixed text and a clean-up kind, never a key, alias, value, owner,
// model, cursor or raw error. Vector invariant guards are logged distinctly;
// a typed no-longer-qualifies result moves on without error or a committed batch.
//
// # Stop
//
// Stop ends the idle waits at once and waits for the in-flight batch or sweep
// to end, or for the context it is given to expire. serve cancels the context
// Start was given first, which ends an in-flight transaction (rolled back:
// a batch that did not commit changed nothing).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// TopicCleanupPauseEnvVar names the test seam that holds clean-up batches
// until the named file exists (see "What is held"). Unset is the default.
const TopicCleanupPauseEnvVar = "RECALL_TOPIC_CLEANUP_PAUSE"

// DefaultTopicCleanupPollInterval is how long an idle, held or failed pass
// waits before the next one.
const DefaultTopicCleanupPollInterval = 2 * time.Second

// TopicCleanupVectorPollInterval caps idle waits so vector partitions are
// rediscovered at least every 10 seconds on the worker's clock (SR-8.4).
const TopicCleanupVectorPollInterval = 10 * time.Second

// TopicCleanupPausePollInterval is how often a paused loop re-checks the
// seam's file. Not a knob: tests tolerate the latency.
const TopicCleanupPausePollInterval = 50 * time.Millisecond

// TopicCleanupOptions configures NewTopicCleanup. Only Store is required.
type TopicCleanupOptions struct {
	Store *store.Store

	// PollInterval is the wait of a pass with nothing to do; zero is
	// DefaultTopicCleanupPollInterval. Waits are capped by
	// TopicCleanupVectorPollInterval for idle vector-space discovery.
	PollInterval time.Duration

	// SweepInterval is the expired-lease sweep's period; zero is the
	// store's TopicLeaseSweepInterval.
	SweepInterval time.Duration

	// UpgradeHold reports whether a message upgrade runs; while it returns
	// true no clean-up batch starts. Nil never holds. It is read at each
	// pass and must be safe for concurrent use.
	UpgradeHold func() bool

	// Clock is the wall-time seam (see Clock) for the schedule and the
	// waits; zero is RealClock. The store's own Clock and sleep seams (its
	// SetClock and SetTopicSleep) are separate.
	Clock Clock

	// Log receives the worker's fixed-text lines; nil discards them.
	Log io.Writer
}

// TopicCleanup is the Topic clean-up worker. Construct it with
// NewTopicCleanup; Start and Stop make it a serve.Runtime worker.
type TopicCleanup struct {
	store         *store.Store
	pollInterval  time.Duration
	sweepInterval time.Duration
	upgradeHold   func() bool
	clock         Clock
	log           io.Writer

	// Failure-streak flags, so a failure is logged once per streak. Touched
	// by the loop goroutine, or by a test driving Sweep and Step, not both.
	sweepFailing  bool
	batchFailing  bool
	vectorFailure string
	vectorTurn    bool // a row batch gives vector-space work the next attempt

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	cancel   context.CancelFunc
}

// NewTopicCleanup constructs the worker; a nil Store is an error.
func NewTopicCleanup(opts TopicCleanupOptions) (*TopicCleanup, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.NewTopicCleanup: Store is required")
	}
	w := &TopicCleanup{
		store:         opts.Store,
		pollInterval:  opts.PollInterval,
		sweepInterval: opts.SweepInterval,
		upgradeHold:   opts.UpgradeHold,
		clock:         opts.Clock,
		log:           opts.Log,
	}
	if w.pollInterval <= 0 {
		w.pollInterval = DefaultTopicCleanupPollInterval
	}
	if w.sweepInterval <= 0 {
		w.sweepInterval = opts.Store.TopicLeaseSweepInterval()
	}
	if w.clock == nil {
		w.clock = RealClock{}
	}
	if w.log == nil {
		w.log = io.Discard
	}
	return w, nil
}

// Held reports whether clean-up batches are held now, by the upgrade hold or
// the pause seam (see "What is held"). The sweep ignores it.
func (w *TopicCleanup) Held() bool {
	if w.upgradeHold != nil && w.upgradeHold() {
		return true
	}
	path := os.Getenv(TopicCleanupPauseEnvVar)
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err != nil
}

// Sweep runs the expired-lease sweep once, whatever is held, and logs a
// failure once per streak. It returns the leases abandoned; the error, if
// any, is the sweep's (the log line has fixed text).
func (w *TopicCleanup) Sweep(ctx context.Context) (int, error) {
	n, err := w.store.SweepExpiredTopicLeases(ctx)
	if err != nil {
		if ctx.Err() == nil && !w.sweepFailing {
			w.sweepFailing = true
			w.logf("topic clean-up: lease sweep failed, retrying")
		}
		return n, err
	}
	w.sweepFailing = false
	if n > 0 {
		w.logf("topic clean-up: abandoned %d expired lease(s)", n)
	}
	return n, nil
}

// Step runs one clean-up pass: nothing while Held, else it alternates row and
// vector-space attempts, falling through when one has no work or makes no
// progress. At most one batch makes progress. ran is true when a batch committed
// and made progress, the cue to step again at once; false means nothing was
// outstanding, clean-up is held, the batch changed nothing or it failed (logged
// once per streak, err returned).
func (w *TopicCleanup) Step(ctx context.Context) (ran bool, err error) {
	if w.Held() {
		return false, nil
	}
	if w.vectorTurn {
		w.vectorTurn = false
		if ran, err = w.stepVectorSpace(ctx); ran || err != nil || w.Held() {
			return ran, err
		}
		return w.stepRows(ctx)
	}
	if ran, err = w.stepRows(ctx); ran || err != nil || w.Held() {
		return ran, err
	}
	return w.stepVectorSpace(ctx)
}

// stepRows preserves the store's row-kind order. Even a failed or unchanged
// row batch yields the next attempt to vector space.
func (w *TopicCleanup) stepRows(ctx context.Context) (bool, error) {
	work, found, err := w.store.FindTopicCleanup(ctx)
	if err == nil && found {
		// Discovery is a read snapshot. Recheck holds before starting any
		// kind, including a merge, if one was raised while it was open.
		if w.Held() {
			return false, nil
		}
		w.vectorTurn = true
		var batch store.TopicCleanupBatch
		batch, err = w.store.RunTopicCleanupBatch(ctx, work)
		if err == nil {
			w.batchFailing = false
			// A batch that changed nothing is idle, not progress: were
			// discovery and the batch ever to disagree, stepping again at once
			// would spin empty spaced transactions forever.
			return batch.Rows > 0, nil
		}
		if ctx.Err() == nil && !w.batchFailing {
			w.batchFailing = true
			w.logf("topic clean-up: %s batch failed, retrying", work.Kind)
		}
		return false, err
	}
	if err != nil {
		if ctx.Err() == nil && !w.batchFailing {
			w.batchFailing = true
			w.logf("topic clean-up: finding work failed, retrying")
		}
		return false, err
	}
	w.batchFailing = false
	return false, nil
}

// stepVectorSpace takes no durable cursor. Discovery orders empty older chunks
// before compaction, and each store batch rechecks in its own spaced transaction.
// Stale candidates are skipped within this snapshot; a successful batch returns
// to the loop for the sweep/holds/row turn and fresh vector discovery.
func (w *TopicCleanup) stepVectorSpace(ctx context.Context) (bool, error) {
	if w.Held() {
		return false, nil
	}
	candidates, err := w.store.DiscoverTopicVectorSpace(ctx)
	if err != nil {
		w.logVectorFailure(ctx, "vector-space discovery", err)
		return false, err
	}
	for _, candidate := range candidates {
		select {
		case <-w.stopping:
			return false, nil
		default:
		}
		if w.Held() {
			return false, nil
		}
		w.vectorTurn = false
		var result store.TopicVectorSpaceResult
		switch candidate.Kind {
		case store.TopicTxChunkDeletion:
			result, err = w.store.RunTopicChunkDeletion(ctx, candidate)
		case store.TopicTxCompaction:
			result, err = w.store.RunTopicCompactionBatch(ctx, candidate)
		default:
			// Discovery's closed kind set is a programming contract.
			panic("worker.TopicCleanup: unsupported vector-space kind")
		}
		if err != nil {
			w.logVectorFailure(ctx, string(candidate.Kind)+" batch", err)
			return false, err
		}
		w.vectorFailure = ""
		if result.Outcome == store.TopicVectorSpaceApplied {
			return true, nil
		}
	}
	w.vectorFailure = ""
	return false, nil
}

// logVectorFailure accepts only fixed operation/kind text. Invariant failures
// get a distinct streak even if an ordinary failure preceded them.
func (w *TopicCleanup) logVectorFailure(ctx context.Context, operation string, err error) {
	if ctx.Err() != nil {
		return
	}
	suffix := "failed, retrying"
	if errors.Is(err, store.ErrTopicVectorSpaceInvariant) {
		suffix = "invariant guard failed, retrying"
	}
	line := "topic clean-up: " + operation + " " + suffix
	if w.vectorFailure != line {
		w.vectorFailure = line
		w.logf("%s", line)
	}
}

// Start launches the loop goroutine and returns at once. The loop ends on
// Stop or when ctx is done. It runs the sweep first.
func (w *TopicCleanup) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("worker.TopicCleanup.Start: already started")
	}
	sleepCtx, cancel := context.WithCancel(ctx)
	w.stopping = make(chan struct{})
	w.stopped = make(chan struct{})
	w.cancel = cancel
	w.started = true
	go func() {
		defer close(w.stopped)
		defer cancel()
		w.run(ctx, sleepCtx)
	}()
	return nil
}

// Stop ends the idle waits and waits for the in-flight batch or sweep to
// end, or for ctx to expire. It is idempotent.
func (w *TopicCleanup) Stop(ctx context.Context) error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	select {
	case <-w.stopping:
	default:
		close(w.stopping)
	}
	w.cancel()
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

// run is the loop (see "The loop"). ctx runs the store work; sleepCtx, which
// Stop cancels, ends the waits.
func (w *TopicCleanup) run(ctx, sleepCtx context.Context) {
	nextSweep := w.clock.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopping:
			return
		default:
		}
		if !w.clock.Now().Before(nextSweep) {
			_, _ = w.Sweep(ctx)
			nextSweep = w.clock.Now().Add(w.sweepInterval)
			continue
		}
		ran, err := w.Step(ctx)
		if ran {
			continue
		}
		wait := min(w.pollInterval, TopicCleanupVectorPollInterval)
		if err == nil && w.Held() && os.Getenv(TopicCleanupPauseEnvVar) != "" {
			wait = min(wait, TopicCleanupPausePollInterval)
		}
		if until := nextSweep.Sub(w.clock.Now()); until < wait {
			wait = max(until, 0)
		}
		w.clock.Sleep(sleepCtx, wait)
	}
}

// logf writes one line; the worker passes only fixed text, counts and
// clean-up kinds.
func (w *TopicCleanup) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(w.log, format+"\n", args...)
}
