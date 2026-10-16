package worker

// The Topic vector-pass worker (SR-11.2, SR-11.5, SR-11.6) runs deletion
// and stale-vector batches, one transaction at a time. Design:
// docs/architecture/topics.md, "Vector-pass store APIs". Every serve starts
// it through Runtime.StartTopicBackground after model reconciliation (when
// that runs), with or without an embedder. OpenRuntime and the one-shot CLI
// never start it.
//
// Each round reads the durable state in one read snapshot. Deletion runs
// only in steady state with listed models; stale removal runs with a note
// outside the message-upgrade phase, including during Topic re-embedding.
// When both qualify, rounds alternate, including after a failed attempt.
// The runtime's existing message-upgrade hold pauses every batch until the
// upgrade engine completes successfully. The hold is rechecked after the
// snapshot; each store batch also rechecks its phase under the write lock.
//
// Committed work continues immediately: the store owns the shared 150 ms
// spacing. Idle, held and failed rounds wait DefaultTopicPassIdleInterval,
// so deletion is discovered within one idle interval of the phase's steady
// commit. The worker keeps no durable cursor: every batch uses the store's
// recorded progress, including an unfinished row after a partial deletion.
// Restarts resume it, and model changes discard it through the store's
// shared reset rule. A returned error is logged by fixed class and retried
// later without advancing progress. There is no recover; a background panic
// crashes the process.
//
// Logs contain only fixed classes, pass kinds and counts: one start and one
// end per locally observed pass, plus periodic counts of successful batches.
// Counters describe work this worker committed, not durable coverage: they
// start afresh on restart and may cover rows again after a progress reset.
// They never include models, owners, keys, values or progress positions.
// Stop cancels idle waits and in-flight store work and joins the loop before
// Runtime.Close closes the store, bounded by Stop's context.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// DefaultTopicPassIdleInterval bounds polling while idle, held or retrying.
// Batch spacing belongs to the store and never uses this interval.
const DefaultTopicPassIdleInterval = 2 * time.Second

// TopicPassLogInterval bounds the frequency of progress lines per active pass.
// Start and end lines are always logged, even for an empty pass.
const TopicPassLogInterval = 10 * time.Second

// TopicPassesOptions configures NewTopicPasses. Only Store is required.
type TopicPassesOptions struct {
	Store *store.Store

	// UpgradeHold is the runtime's existing concurrent-safe message-upgrade
	// signal. While true, no pass batch starts. Nil never holds.
	UpgradeHold func() bool

	// Clock schedules idle waits and count logs; nil selects RealClock.
	// Store spacing uses the store's separate clock and sleep seams.
	Clock Clock

	// IdleInterval defaults to DefaultTopicPassIdleInterval when nonpositive.
	IdleInterval time.Duration

	// Log receives fixed-text lines; nil discards them.
	Log io.Writer
}

// TopicPasses runs both Topic vector passes. Round is the synchronous seam;
// Start and Stop make it a serve runtime worker.
type TopicPasses struct {
	store        *store.Store
	upgradeHold  func() bool
	clock        Clock
	idleInterval time.Duration
	log          io.Writer

	// Used by the loop, or synchronous Round calls, never both at once.
	staleNext    bool
	stateFailing bool
	deletion     topicPassCounts
	stale        topicPassCounts

	lifeMu  sync.Mutex
	started bool
	cancel  context.CancelFunc
	stopped chan struct{}
}

type topicPassCounts struct {
	begun   bool
	failing bool
	nextLog time.Time
	rows    int64
	vectors int64
	records int64
}

// NewTopicPasses constructs the worker; a nil Store is an error.
func NewTopicPasses(opts TopicPassesOptions) (*TopicPasses, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.NewTopicPasses: Store is required")
	}
	w := &TopicPasses{
		store: opts.Store, upgradeHold: opts.UpgradeHold, clock: opts.Clock,
		idleInterval: opts.IdleInterval, log: opts.Log,
	}
	if w.clock == nil {
		w.clock = RealClock{}
	}
	if w.idleInterval <= 0 {
		w.idleInterval = DefaultTopicPassIdleInterval
	}
	if w.log == nil {
		w.log = io.Discard
	}
	return w, nil
}

// Held reports the runtime's message-upgrade hold. Unlike clean-up, passes
// have no independent pause-file seam or lease sweep.
func (w *TopicPasses) Held() bool {
	return w.upgradeHold != nil && w.upgradeHold()
}

// Round reads the singleton and runs at most one eligible batch. The result
// is the store's committed outcome; DidWork includes a partial row with zero
// RowsCovered and the final empty completion batch. A zero result means idle,
// held or superseded work. Errors are returned and logged with fixed classes
// once per failure streak. No sleep is added beyond the store's spacing.
// Do not call Round concurrently or while Start's loop is running.
func (w *TopicPasses) Round(ctx context.Context) (store.TopicPassBatch, error) {
	if err := ctx.Err(); err != nil {
		return store.TopicPassBatch{}, err
	}
	if w.Held() {
		return store.TopicPassBatch{}, nil
	}
	// One SELECT reads every field from the same snapshot, released before
	// any write or spacing wait. Selection never owns a write lock.
	state, err := w.store.ReadTopicEmbeddingState(ctx)
	if err != nil {
		if ctx.Err() == nil && !w.stateFailing {
			w.logf("state", "state_read_failed", topicPassCounts{})
			w.stateFailing = true
		}
		return store.TopicPassBatch{}, err
	}
	w.stateFailing = false
	deletion := state.Phase == store.TopicPhaseSteady && len(state.ModelList) != 0
	stale := state.Phase != store.TopicPhaseMessageUpgrade && state.StaleVectorModel != ""
	if len(state.ModelList) == 0 {
		w.deletion = topicPassCounts{}
	}
	if state.StaleVectorModel == "" {
		w.stale = topicPassCounts{}
	}
	if (!deletion && !stale) || w.Held() {
		return store.TopicPassBatch{}, nil
	}
	kind, counts := "deletion", &w.deletion
	run := w.store.RunTopicVectorDeletionBatch
	if stale && (!deletion || w.staleNext) {
		kind, counts, run = "stale", &w.stale, w.store.RunTopicStaleVectorBatch
	}
	// A failure must not starve the other pass. Every next round rereads
	// durable state; this flag chooses order only, never a cursor or guard.
	w.staleNext = kind == "deletion"
	batch, err := run(ctx)
	if err != nil {
		if ctx.Err() == nil && !counts.failing {
			w.logf(kind, "batch_failed", topicPassCounts{})
			counts.failing = true
		}
		return store.TopicPassBatch{}, err
	}
	counts.failing = false
	if !batch.DidWork {
		return batch, nil
	}
	now := w.clock.Now()
	if !counts.begun {
		counts.begun = true
		counts.nextLog = now.Add(TopicPassLogInterval)
		w.logf(kind, "started", topicPassCounts{})
	}
	counts.rows += batch.RowsCovered
	counts.vectors += batch.VectorsRemoved
	counts.records += batch.RecordsCleared
	if batch.Ended {
		w.logf(kind, "ended", *counts)
		*counts = topicPassCounts{}
	} else if !now.Before(counts.nextLog) {
		w.logf(kind, "progress", *counts)
		counts.nextLog = now.Add(TopicPassLogInterval)
	}
	return batch, nil
}

// Start launches one loop and returns immediately. A second start while
// running is refused. Its child context covers store work and idle waits.
func (w *TopicPasses) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("worker.TopicPasses.Start: already started")
	}
	ctx, cancel := context.WithCancel(ctx)
	w.cancel, w.stopped, w.started = cancel, make(chan struct{}), true
	stopped := w.stopped
	go func() {
		defer close(stopped)
		defer cancel()
		for ctx.Err() == nil {
			batch, err := w.Round(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil || !batch.DidWork {
				w.clock.Sleep(ctx, w.idleInterval)
			}
		}
	}()
	return nil
}

// Stop cancels both store work and idle waits, then joins the loop, bounded
// by ctx. It is idempotent. No store work survives a successful Stop.
func (w *TopicPasses) Stop(ctx context.Context) error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	w.cancel()
	stopped := w.stopped
	w.lifeMu.Unlock()
	select {
	case <-stopped:
		w.lifeMu.Lock()
		if w.stopped == stopped {
			w.started = false
		}
		w.lifeMu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *TopicPasses) logf(kind, class string, counts topicPassCounts) {
	// Only fixed local kinds/classes and aggregate counts reach this call.
	// A diagnostic sink failure is nonfatal, as in the clean-up worker.
	_, _ = fmt.Fprintf(w.log, "topic passes: kind=%s class=%s rows_covered=%d vectors_removed=%d records_cleared=%d\n",
		kind, class, counts.rows, counts.vectors, counts.records)
}
