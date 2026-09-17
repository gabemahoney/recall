package propagate

// Delete propagation handler (E11 Task 2, SR-2.3).
//
// # Delete handler in one sentence
//
// Drain a coretype.PendingDeletePropagate row, run store.PropagateDelete
// (one write transaction: dissolve every containing chunk, delete the
// item + FTS + embeddings + annotations, enqueue one re-chunk trigger
// keyed by a survivor if any survivors remain), then CompletePending.
// No item / no survivors ⇒ complete-no-op.
//
// # Lifecycle discipline
//
// Structurally isomorphic to EditWorker in edit_handler.go: Options /
// NewDeleteWorker, Start / Stop / Drain / DrainN / ProcessOne,
// in-memory exponential backoff, RequeueInProgress on Start-side and
// Stop-side unwind, malformed payload → FailPending, deleted / missing
// item → complete-no-op. Copying that shape means the SR-9 crash-safety
// arguments written against EditWorker transfer verbatim.
//
// # ID retirement
//
// Deleting an item removes the row. items.id is AUTOINCREMENT so
// sqlite_sequence guarantees the internal ID is never reused (PM
// decision: allocator-internal state only — NOT queryable, NOT
// surfaced on any API). No retirement table exists; a subsequent
// ingest of the same (source, external_id) receives a fresh internal
// ID via ordinary AUTOINCREMENT allocation.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// DeleteWorker drains coretype.PendingDeletePropagate rows.
type DeleteWorker struct {
	store *store.Store

	poolSize     int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	pollInterval time.Duration
	clock        Clock

	backoffMu sync.Mutex
	backoff   map[int64]backoffEntry

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{}
}

// NewDeleteWorker constructs a DeleteWorker. Store is required.
// The Options struct is shared with EditWorker — same knobs, same
// defaults, same Clock seam.
func NewDeleteWorker(opts Options) (*DeleteWorker, error) {
	if opts.Store == nil {
		return nil, errors.New("propagate.NewDeleteWorker: Store is required")
	}
	w := &DeleteWorker{
		store:        opts.Store,
		poolSize:     opts.PoolSize,
		baseBackoff:  opts.BaseBackoff,
		maxBackoff:   opts.MaxBackoff,
		pollInterval: opts.PollInterval,
		clock:        opts.Clock,
		backoff:      map[int64]backoffEntry{},
		inFlight:     map[int64]struct{}{},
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

// Start spawns the background pool. Any 'in_progress' delete-propagate
// rows from a prior process are requeued first so a crashed
// predecessor does not leave rows claimed forever.
func (w *DeleteWorker) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("propagate.DeleteWorker.Start: already started")
	}
	if _, err := w.store.RequeueInProgress(ctx, coretype.PendingDeletePropagate); err != nil {
		return fmt.Errorf("propagate.DeleteWorker.Start: requeue prior in-progress: %w", err)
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
		requeueCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = w.store.RequeueInProgress(requeueCtx, coretype.PendingDeletePropagate)
		close(w.stopped)
	}()
	return nil
}

// Stop signals the pool to halt and waits for it to unwind.
func (w *DeleteWorker) Stop(ctx context.Context) error {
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

func (w *DeleteWorker) runLoop(ctx context.Context) {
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
			w.clock.Sleep(ctx, w.pollInterval)
			continue
		}
		if worked {
			continue
		}
		w.clock.Sleep(ctx, w.pollInterval)
	}
}

// Drain synchronously processes delete-propagate rows until no
// claimable row remains. Does not sleep. Retryable failures accumulate
// into Stats.Failed; the row is left pending for the next Drain.
func (w *DeleteWorker) Drain(ctx context.Context) (Stats, error) {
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

// DrainN processes at most n delete-propagate rows. n <= 0 returns
// zeroed stats without touching the queue.
func (w *DeleteWorker) DrainN(ctx context.Context, n int) (Stats, error) {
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

// ProcessOne claims and processes at most one delete-propagate row.
func (w *DeleteWorker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

// deletePayload mirrors the shape core.IngestSink writes into the
// PendingDeletePropagate payload (see internal/core/ingest.go). Adding
// fields is safe; removing them is not — this is the E1/E11 contract.
type deletePayload struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
	ItemID     int64  `json:"item_id,omitempty"`
	Unresolved bool   `json:"unresolved,omitempty"`
}

// errMalformedDeletePayload is the dead-letter sentinel for a payload
// that cannot be decoded or is missing required fields.
var errMalformedDeletePayload = errors.New("propagate: malformed delete-propagate payload")

func (w *DeleteWorker) processOne(ctx context.Context) (Stats, bool, error) {
	exclude := w.backoffExclusions()
	row, ok, err := w.store.ClaimPending(ctx, coretype.PendingDeletePropagate, exclude)
	if err != nil {
		return Stats{}, false, err
	}
	if !ok {
		return Stats{}, false, nil
	}
	w.markInFlight(row.ID, true)
	defer w.markInFlight(row.ID, false)

	attemptErr := w.processRow(ctx, row)
	if errors.Is(attemptErr, errMalformedDeletePayload) {
		w.clearBackoff(row.ID)
		if err := w.store.FailPending(ctx, row.ID); err != nil {
			return Stats{Failed: 1}, true, err
		}
		return Stats{Failed: 1}, true, nil
	}
	if attemptErr == nil {
		w.clearBackoff(row.ID)
		if err := w.store.CompletePending(ctx, row.ID); err != nil {
			return Stats{Processed: 1}, true, err
		}
		return Stats{Processed: 1}, true, nil
	}
	w.bumpBackoff(row.ID)
	if err := w.store.RetryPending(ctx, row.ID); err != nil {
		return Stats{Failed: 1}, true, err
	}
	return Stats{Failed: 1}, true, nil
}

// processRow is the pure per-row work. Resolves the item (by ItemID
// if the payload carries one, otherwise by (Source, ExternalID)),
// then calls store.PropagateDelete which owns the atomic transaction.
//
// Complete-no-op paths:
//   - Payload marked Unresolved AND the item still cannot be resolved:
//     the original ingest event referred to an item the store had
//     never seen. Nothing to delete — drop the signal.
//   - The item resolved cleanly at enqueue time but was deleted
//     between enqueue and drain (ErrNotFound from PropagateDelete).
//     Same disposition as the edit handler's deleted-item path.
func (w *DeleteWorker) processRow(ctx context.Context, row store.PendingRow) error {
	var payload deletePayload
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return errMalformedDeletePayload
	}
	if payload.Source == "" || payload.ExternalID == "" {
		return errMalformedDeletePayload
	}

	itemID := payload.ItemID
	if itemID <= 0 {
		it, err := w.store.LookupItemByExternalID(ctx, payload.Source, payload.ExternalID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				// Still unresolved — complete-no-op.
				return nil
			}
			return err
		}
		itemID = it.ID
	}

	if err := w.store.PropagateDelete(ctx, store.DeletePropagation{
		ItemID: itemID,
	}); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Item already gone (concurrent delete). No-op.
			return nil
		}
		return err
	}
	return nil
}

func (w *DeleteWorker) backoffExclusions() []int64 {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	if len(w.backoff) == 0 {
		return nil
	}
	now := w.clock.Now()
	var out []int64
	for id, e := range w.backoff {
		if now.Before(e.notBefore) {
			out = append(out, id)
		}
	}
	return out
}

func (w *DeleteWorker) clearBackoff(id int64) {
	w.backoffMu.Lock()
	delete(w.backoff, id)
	w.backoffMu.Unlock()
}

func (w *DeleteWorker) bumpBackoff(id int64) {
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

func (w *DeleteWorker) markInFlight(id int64, on bool) {
	w.lifeMu.Lock()
	if on {
		w.inFlight[id] = struct{}{}
	} else {
		delete(w.inFlight, id)
	}
	w.lifeMu.Unlock()
}
