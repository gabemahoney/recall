// Package propagate owns the queue-driven edit (E11 Task 1) and delete
// (E11 Task 2, forthcoming) propagation handlers. It is consumed only
// by cmd/recall's server wiring — nothing in the query path (internal/
// core query files, internal/rest, internal/mcp, cmd/recall query
// helpers) imports it. SR-9 keeps propagation off the query path.
//
// # Edit handler in one sentence
//
// Drain a coretype.PendingEditPropagate row, run store.PropagateEdit
// (atomic canonical + FTS replace, dissolve every chunk containing the
// item, delete the item's vectors, enqueue re-chunk + re-embed for the
// affected scope neighborhood — all one transaction), then
// CompletePending. Annotations untouched.
//
// # Lifecycle discipline
//
// Structurally isomorphic to internal/worker's embed / chunk / summary
// workers: Options / New*, Start / Stop / Drain / DrainN / ProcessOne,
// in-memory exponential backoff, RequeueInProgress on Start-side and
// Stop-side unwind, malformed payload → FailPending, deleted / missing
// item → complete-no-op. Copying that shape means the SR-9 crash-safety
// arguments written against the embed worker transfer verbatim.
//
// # SR-9 isolation
//
//   - This file imports internal/store and internal/coretype (write path
//     dependencies). It does NOT import internal/core, internal/rest,
//     internal/mcp, cmd/recall, or internal/llm.
//   - The handler is callable ONLY from a queue worker: EditWorker's
//     Start / Drain / DrainN / ProcessOne. There is no synchronous public
//     entry point exposed to a request path.
package propagate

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

// Default* mirror the internal/worker constants so operators reading a
// pod status page see identical drain cadence across the three worker
// families. Duplicated (rather than imported) so this package does
// NOT depend on internal/worker (which imports llm / core in ways
// that would enlarge propagate's dependency footprint).
const (
	DefaultPoolSize     = 1
	DefaultBaseBackoff  = 100 * time.Millisecond
	DefaultMaxBackoff   = 5 * time.Second
	DefaultPollInterval = 250 * time.Millisecond
)

// Clock is the test seam for wall-time. Matches internal/worker.Clock
// verbatim so a shared testkit fake fits both.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration)
}

// RealClock is the wall-clock implementation used in production.
type RealClock struct{}

// Now returns time.Now().
func (RealClock) Now() time.Time { return time.Now() }

// Sleep blocks for d or until ctx is done, whichever comes first.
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

// Stats is the per-Drain result. Matches worker.Stats field-for-field.
type Stats struct {
	// Processed counts rows that reached CompletePending on this call —
	// the edit propagation committed, or the target item was absent
	// (deleted-item no-op) so the row terminates on 'done' with no
	// side effect.
	Processed int
	// Failed counts attempts returned to 'pending' via RetryPending.
	// A single row may contribute multiple Failed increments across
	// successive drains if the store keeps returning transient errors.
	Failed int
}

// Options configures NewEditWorker. Store is required; Clock zero
// picks RealClock; the other knobs pick the Default* constants.
type Options struct {
	Store *store.Store

	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Clock        Clock
}

// EditWorker drains coretype.PendingEditPropagate rows.
type EditWorker struct {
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

type backoffEntry struct {
	notBefore time.Time
	attempts  int
}

// NewEditWorker constructs an EditWorker. Store is required.
func NewEditWorker(opts Options) (*EditWorker, error) {
	if opts.Store == nil {
		return nil, errors.New("propagate.NewEditWorker: Store is required")
	}
	w := &EditWorker{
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

// Start spawns the background pool. Any 'in_progress' edit-propagate
// rows from a prior process are requeued first so a crashed
// predecessor does not leave rows claimed forever. Mirrors
// worker.Worker.Start.
func (w *EditWorker) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("propagate.EditWorker.Start: already started")
	}
	if _, err := w.store.RequeueInProgress(ctx, coretype.PendingEditPropagate); err != nil {
		return fmt.Errorf("propagate.EditWorker.Start: requeue prior in-progress: %w", err)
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
		_, _ = w.store.RequeueInProgress(requeueCtx, coretype.PendingEditPropagate)
		close(w.stopped)
	}()
	return nil
}

// Stop signals the pool to halt and waits for it to unwind.
func (w *EditWorker) Stop(ctx context.Context) error {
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

func (w *EditWorker) runLoop(ctx context.Context) {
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

// Drain synchronously processes edit-propagate rows until no claimable
// row remains. Does not sleep. Retryable failures accumulate into
// Stats.Failed; the row is left pending for the next Drain.
func (w *EditWorker) Drain(ctx context.Context) (Stats, error) {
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

// DrainN processes at most n edit-propagate rows. n <= 0 returns
// zeroed stats without touching the queue.
func (w *EditWorker) DrainN(ctx context.Context, n int) (Stats, error) {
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

// ProcessOne claims and processes at most one edit-propagate row.
func (w *EditWorker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

// editPayload mirrors the shape core.IngestSink writes into the
// PendingEditPropagate payload (see internal/core/ingest.go). Adding
// fields is safe; removing them is not — this is the E1/E11 contract.
type editPayload struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
	ItemID     int64  `json:"item_id,omitempty"`
	NewText    string `json:"new_text"`
	Unresolved bool   `json:"unresolved,omitempty"`
}

// errMalformedPayload is the dead-letter sentinel for a payload that
// cannot be decoded or is missing required fields. Same discipline as
// the internal/worker sentinels.
var errMalformedPayload = errors.New("propagate: malformed edit-propagate payload")

func (w *EditWorker) processOne(ctx context.Context) (Stats, bool, error) {
	exclude := w.backoffExclusions()
	row, ok, err := w.store.ClaimPending(ctx, coretype.PendingEditPropagate, exclude)
	if err != nil {
		return Stats{}, false, err
	}
	if !ok {
		return Stats{}, false, nil
	}
	w.markInFlight(row.ID, true)
	defer w.markInFlight(row.ID, false)

	attemptErr := w.processRow(ctx, row)
	if errors.Is(attemptErr, errMalformedPayload) {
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
// then calls store.PropagateEdit which owns the atomic transaction.
//
// Complete-no-op paths:
//   - Payload marked Unresolved AND the item still cannot be resolved:
//     the original ingest event referred to an item the store had
//     never seen (per SR-2.1's park-and-preserve policy). Drop the
//     signal now — a subsequent new-item event will land the canonical
//     row fresh; nothing to re-play.
//   - The item resolved cleanly at enqueue time but was deleted
//     between enqueue and drain (ErrNotFound from PropagateEdit).
//     Same disposition as the embed worker's deleted-item path.
func (w *EditWorker) processRow(ctx context.Context, row store.PendingRow) error {
	var payload editPayload
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return errMalformedPayload
	}
	if payload.Source == "" || payload.ExternalID == "" {
		return errMalformedPayload
	}

	itemID := payload.ItemID
	if itemID <= 0 {
		// Payload carried ItemID=0 (unresolved at enqueue time) OR an
		// older event shape that never populated it. Try one lookup
		// by natural key — if a matching item has since landed we
		// propagate against it.
		it, err := w.store.LookupItemByExternalID(ctx, payload.Source, payload.ExternalID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				// Still unresolved — complete-no-op. See processRow
				// doc-comment for the rationale.
				return nil
			}
			return err
		}
		itemID = it.ID
	}

	if err := w.store.PropagateEdit(ctx, store.EditPropagation{
		ItemID:  itemID,
		NewText: payload.NewText,
	}); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Item deleted between enqueue and drain — no-op.
			return nil
		}
		return err
	}
	return nil
}

func (w *EditWorker) backoffExclusions() []int64 {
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

func (w *EditWorker) clearBackoff(id int64) {
	w.backoffMu.Lock()
	delete(w.backoff, id)
	w.backoffMu.Unlock()
}

func (w *EditWorker) bumpBackoff(id int64) {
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

func (w *EditWorker) markInFlight(id int64, on bool) {
	w.lifeMu.Lock()
	if on {
		w.inFlight[id] = struct{}{}
	} else {
		delete(w.inFlight, id)
	}
	w.lifeMu.Unlock()
}
