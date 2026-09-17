package worker

// The chunker worker (SR-3.1 tier-1, SR-3.2 background drain, SR-9
// query-path isolation). Lifecycle discipline mirrors embed.go
// verbatim — Start / Stop / Drain / DrainN / ProcessOne, in-memory
// exponential backoff, RequeueInProgress on Start-side backstop and
// on Stop unwind, replace-not-duplicate write via the transactional
// store.WriteChunk. Keeping the two workers structurally isomorphic
// means SR-9 crash-safety proofs written against embed transfer to
// chunker without re-derivation.
//
// # What the chunker does per pending_chunk row
//
// A pending_chunk row's payload is (source, external_id) — the same
// shape as pending_embed — because the row is enqueued by core's
// ingest sink alongside the item write in one transaction (see
// internal/core/ingest.go handleNewItem). The chunker resolves the
// item, then re-derives the SOURCE+SCOPE BATCH the item belongs to
// (every canonical item in that source+scope, chronologically ASC).
// Boundary heuristics partition the uncovered suffix of that batch
// into confident spans + unresolved boundaries; confident spans of
// two or more items become chunks, unresolved boundaries invoke the
// UnresolvedHandler (a no-op in E7 — E8 wires the tier-2 LLM).
//
// # Why re-derive the batch each drain
//
// The payload carries the trigger item, but the boundary decision at
// every position depends on both neighbours — so the chunker cannot
// decide about item N without looking at N-1 and N+1. Re-deriving
// the full source+scope batch each drain keeps the decision correct
// under out-of-order arrivals and lets a re-drain of the same row
// re-run heuristics idempotently against the ChunkCoveredItemIDs
// filter (items already grouped by a prior chunker run are skipped
// so no duplicate chunk row appears).
//
// # Tier-2 seam
//
// UnresolvedHandler receives adjacent-pair positions the heuristics
// could not confidently resolve. Its E7 implementation is a no-op
// (NoopUnresolvedHandler): unresolved spans PRODUCE NO CHUNK ROW
// and their items remain singletons (SR-1.3). E8's tier-2 LLM
// implements the interface; this Epic ships the seam only.
//
// # Threshold constants
//
// Threshold values are PM-locked (t3.o7w.23.ca.93): no operator-
// config knobs, no environment variables. Values chosen to satisfy
// the tier-1 acceptance criteria against the test corpus without
// over-fragmenting a mixed-participant chat.
//
// # SR-9 isolation
//
// Nothing in this file reads pending_work outside the ClaimPending /
// CompletePending / RetryPending / RequeueInProgress state machine
// that already gates the embed worker. Nothing here is imported by
// internal/core query files or by cmd/recall; the structural
// isolation test in internal/core/imports_test.go pins that.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// ChunkTimeGapThreshold is the minimum inter-message interval that
// fires the "conversation cooled off, this is a new topic" signal
// (SR-3.1 tier-1 boundary signal 1). 30 minutes is long enough that a
// live chat exchange (typically seconds to a few minutes between
// replies) stays inside one chunk, but short enough that a resumed
// conversation the next work-day surfaces as a distinct chunk. The
// value is PM-locked; there is deliberately no config knob (t3.o7w.
// 23.ca.93 — "THRESHOLDS ARE INTERNAL CONSTANTS").
const ChunkTimeGapThreshold = 30 * time.Minute

// ChunkBorderlineGapThreshold is the sub-confident time-gap band. A
// pair whose interval is BELOW ChunkTimeGapThreshold but at least
// this value is "not a topic shift by time alone" — long enough to
// look like a lull, short enough not to fire the confident boundary
// signal. Combined with an author change on a short (below-monologue)
// preceding run, that lull is the tier-1 "cannot decide" case: the
// heuristics reject the confident-boundary conclusion and the
// confident-continuation conclusion equally, so the pair escalates
// to the tier-2 seam as Unresolved. 10 minutes is chosen as roughly
// 1/3 of ChunkTimeGapThreshold — long enough that a real "the
// conversation paused, someone new chimed in" pattern surfaces
// (typical chat cadence is seconds to a couple of minutes), short
// enough that ordinary reply latency in a live thread never trips
// it. PM-locked; no operator knob.
const ChunkBorderlineGapThreshold = 10 * time.Minute

// ChunkAuthorMonologueRunLen is the length at which an unbroken
// same-author run counts as a "monologue" — an author-run break at
// its end fires the boundary signal (SR-3.1 tier-1 boundary signal 2).
// Set to 4 so a two-participant back-and-forth (author change every
// message) never fires, and a two-turn statement by one participant
// followed by a reply also never fires; only a genuine long
// same-author stretch ending (4+ messages before someone else
// finally posts) counts as a topic shift. PM-locked.
const ChunkAuthorMonologueRunLen = 4

// UnresolvedBoundary is the input to an UnresolvedHandler. It
// identifies the adjacent pair of items the tier-1 heuristics could
// not confidently resolve — the caller (chunker) has already declined
// to chunk across this boundary, and the handler decides whether the
// pair should be revisited by a higher tier.
//
// The pair items are supplied by value (not by ID) so an E8
// implementation can reason about the boundary without a second DB
// round-trip; the chunker already had them loaded.
type UnresolvedBoundary struct {
	// Left is the earlier item in the pair (position i in the
	// chronological batch); Right is the later item (position i+1).
	Left  coretype.Item
	Right coretype.Item
}

// UnresolvedHandler is the tier-2 escalation seam (SR-3.1). E7 wires
// a no-op implementation (NoopUnresolvedHandler); E8 will supply an
// LLM-backed one. The interface is deliberately narrow — one method
// per unresolved boundary, sync, no return — so a slow / failing
// tier-2 cannot back-pressure the tier-1 drain (SR-9 spirit: the
// chunker is a background worker, not a query dependency).
//
// Implementations MUST return promptly. Long work belongs on a
// separate queue kind the tier-2 owns.
type UnresolvedHandler interface {
	HandleUnresolved(ctx context.Context, b UnresolvedBoundary)
}

// NoopUnresolvedHandler is the E7 default. Every unresolved boundary
// is dropped on the floor; the items stay singletons per SR-1.3.
type NoopUnresolvedHandler struct{}

// HandleUnresolved is a no-op.
func (NoopUnresolvedHandler) HandleUnresolved(ctx context.Context, b UnresolvedBoundary) {}

// BoundaryDecision is the per-pair verdict the tier-1 heuristics
// return. The chunker walks the batch and accumulates a running
// confident-continuation span; a ConfidentBoundary closes the span
// and opens a new one; an Unresolved decision closes the span AND
// invokes the tier-2 handler (no chunk row for the boundary; items
// stay singletons unless a subsequent decision groups them).
type BoundaryDecision int

const (
	// ConfidentContinuation says "these two items belong to the
	// same span" — no boundary fires.
	ConfidentContinuation BoundaryDecision = iota
	// ConfidentBoundary says "a signal fired; these two items are
	// in different spans".
	ConfidentBoundary
	// Unresolved says "the heuristics could not decide" — the span
	// closes, no chunk row crosses the pair, and the tier-2 handler
	// is invoked with the boundary. The borderline rule in
	// decideBoundary (sub-confident gap + author change + short
	// preceding run) is the only path that returns this today; E8's
	// tier-2 LLM decides whether the pair is actually a boundary.
	Unresolved
)

// decideBoundary is the tier-1 boundary decision for one adjacent
// pair. Confident signals fire → ConfidentBoundary; a genuinely
// ambiguous pattern (see the borderline rule below) → Unresolved;
// everything else defaults to ConfidentContinuation.
//
// The confident signals, in evaluation order:
//
//  1. Inter-message time gap: right.Timestamp - left.Timestamp >
//     ChunkTimeGapThreshold. A conversation with a gap of 30+
//     minutes has cooled off; the next arrival starts a new span.
//
//  2. Author-run break at monologue length: if left ends a run of
//     ChunkAuthorMonologueRunLen or more same-author items and
//     right.Author differs, the monologue is closing and the
//     transition is a topic shift. A short two-participant volley
//     never fires this — same-author runs of length 1..3 followed
//     by an author change are treated as normal dialogue.
//
//  3. Slack structural marker: if the two items disagree on their
//     Slack thread grouping (metadata_json.thread_ts), one item
//     belongs to a thread and the other doesn't (or the two
//     threads differ). Thread walls are hard structural boundaries
//     in Slack semantics — a threaded reply is a sub-conversation.
//
// The borderline (Unresolved) rule:
//
//   - The inter-message gap is in the "not a live back-and-forth,
//     but not cold either" band (>= ChunkBorderlineGapThreshold
//     AND <= ChunkTimeGapThreshold), AND
//   - The author changes across the pair, AND
//   - The ending same-author run at left is SHORT (below
//     ChunkAuthorMonologueRunLen) so signal 2 did not fire.
//
// That triple describes the classic "someone paused, someone else
// finally chimed in" pattern the tier-1 signals cannot rule on —
// signal 1 abstained because the pause did not cross the topic-shift
// threshold, signal 2 abstained because the preceding stretch was
// dialogue-shaped, signal 3 abstained because there is no Slack
// marker. The chunker declines to chunk across an Unresolved
// boundary (items on either side stay singletons) and escalates the
// pair to the UnresolvedHandler for a possible tier-2 decision. E8
// implements the handler; E7 ships a no-op (NoopUnresolvedHandler).
//
// runLen is the length of the same-author run ENDING at left
// (inclusive). The caller tracks it so signal 2 (and the borderline
// rule) can consult a position-independent condition without a
// second scan.
func decideBoundary(left, right coretype.Item, runLen int) BoundaryDecision {
	gap := right.Timestamp.Sub(left.Timestamp)

	// Signal 1: confident time gap.
	if gap > ChunkTimeGapThreshold {
		return ConfidentBoundary
	}
	// Signal 2: author-run break at monologue length.
	if left.Author != right.Author && runLen >= ChunkAuthorMonologueRunLen {
		return ConfidentBoundary
	}
	// Signal 3: Slack thread marker mismatch. Absent metadata is
	// treated as "no thread"; a bare mismatch (either side has a
	// thread_ts the other lacks, or the two thread_ts values differ)
	// fires.
	if slackThreadKey(left) != slackThreadKey(right) {
		return ConfidentBoundary
	}
	// Borderline rule: sub-confident gap + author change + short
	// preceding run → tier-1 cannot decide, escalate to tier-2.
	// Ordering matters — this fires only AFTER the three confident
	// signals have declined, so a pair that ANY confident signal
	// resolves stays confident.
	if gap >= ChunkBorderlineGapThreshold &&
		left.Author != right.Author &&
		runLen < ChunkAuthorMonologueRunLen {
		return Unresolved
	}
	return ConfidentContinuation
}

// slackThreadKey extracts the item's Slack thread grouping key from
// its opaque MetadataJSON blob. Returns "" when the item has no
// thread_ts (either not a Slack message, or a top-level channel
// message). Malformed metadata is treated as "" — the chunker
// doesn't want a JSON parse error to fail a chunk decision.
func slackThreadKey(it coretype.Item) string {
	if it.MetadataJSON == "" {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		return ""
	}
	v, ok := m["thread_ts"]
	if !ok {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	default:
		return ""
	}
}

// span is an accumulator for a confident-continuation run of items
// during the chunker walk. The chunker flushes a span when it hits a
// ConfidentBoundary or Unresolved decision, or at end-of-batch.
type span struct {
	items []coretype.Item
}

// partitionSpans walks the batch left-to-right and returns
// (confident spans, unresolved boundaries). A confident span with
// fewer than two items is dropped by the caller — the chunker never
// writes a chunk row for a singleton (SR-3.1 acceptance criterion).
//
// The batch MUST already be filtered to uncovered items and MUST be
// in chronological (timestamp ASC, id ASC) order. The caller owns
// that shape.
func partitionSpans(batch []coretype.Item) ([]span, []UnresolvedBoundary) {
	if len(batch) == 0 {
		return nil, nil
	}
	var spans []span
	var unresolved []UnresolvedBoundary
	current := span{items: []coretype.Item{batch[0]}}
	runLen := 1
	for i := 1; i < len(batch); i++ {
		left, right := batch[i-1], batch[i]
		switch decideBoundary(left, right, runLen) {
		case ConfidentContinuation:
			current.items = append(current.items, right)
			if right.Author == left.Author {
				runLen++
			} else {
				runLen = 1
			}
		case ConfidentBoundary:
			spans = append(spans, current)
			current = span{items: []coretype.Item{right}}
			runLen = 1
		case Unresolved:
			spans = append(spans, current)
			unresolved = append(unresolved, UnresolvedBoundary{Left: left, Right: right})
			current = span{items: []coretype.Item{right}}
			runLen = 1
		}
	}
	spans = append(spans, current)
	return spans, unresolved
}

// ChunkOptions configures NewChunkWorker. Store and Embedder are
// required; the rest fall back to Default* constants shared with
// embed.go.
type ChunkOptions struct {
	Store    *store.Store
	Embedder core.Embedder

	// Handler is the tier-2 escalation seam. Nil defaults to
	// NoopUnresolvedHandler (E7 behaviour: drop).
	Handler UnresolvedHandler

	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Clock        Clock
}

// ChunkWorker drains pending_chunk rows and writes derived chunks
// via the transactional store.WriteChunk. Lifecycle discipline is
// intentionally identical to Worker (embed) — see the embed.go
// package doc for the shared crash-safety and concurrency contract.
type ChunkWorker struct {
	store   *store.Store
	emb     core.Embedder
	handler UnresolvedHandler

	poolSize     int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	pollInterval time.Duration
	clock        Clock

	bootstrapMu   sync.Mutex
	bootstrapped  bool
	activeModelID string

	backoffMu sync.Mutex
	backoff   map[int64]backoffEntry

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{}
}

// NewChunkWorker constructs a chunker Worker. Store and Embedder are
// required; a nil Handler defaults to NoopUnresolvedHandler.
func NewChunkWorker(opts ChunkOptions) (*ChunkWorker, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.NewChunkWorker: Store is required")
	}
	if opts.Embedder == nil {
		return nil, errors.New("worker.NewChunkWorker: Embedder is required")
	}
	h := opts.Handler
	if h == nil {
		h = NoopUnresolvedHandler{}
	}
	w := &ChunkWorker{
		store:        opts.Store,
		emb:          opts.Embedder,
		handler:      h,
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

// Start mirrors Worker.Start on the chunk pending kind. See embed.go
// for the shared lifecycle contract.
func (w *ChunkWorker) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return errors.New("worker.ChunkWorker.Start: already started")
	}
	if _, err := w.store.RequeueInProgress(ctx, coretype.PendingChunk); err != nil {
		return fmt.Errorf("worker.ChunkWorker.Start: requeue prior in-progress: %w", err)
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
		_, _ = w.store.RequeueInProgress(requeueCtx, coretype.PendingChunk)
		close(w.stopped)
	}()
	return nil
}

// Stop mirrors Worker.Stop on the chunk pending kind.
func (w *ChunkWorker) Stop(ctx context.Context) error {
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

func (w *ChunkWorker) runLoop(ctx context.Context) {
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

// Drain mirrors Worker.Drain. Retryable failures are absorbed as
// Failed counts; returned rows are left pending for the next Drain.
func (w *ChunkWorker) Drain(ctx context.Context) (Stats, error) {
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

// DrainN processes at most n chunk rows.
func (w *ChunkWorker) DrainN(ctx context.Context, n int) (Stats, error) {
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

// ProcessOne claims and processes at most one chunk row.
func (w *ChunkWorker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

func (w *ChunkWorker) processOne(ctx context.Context) (Stats, bool, error) {
	if err := w.ensureBootstrap(ctx); err != nil {
		return Stats{}, false, err
	}
	exclude := w.backoffExclusions()
	row, ok, err := w.store.ClaimPending(ctx, coretype.PendingChunk, exclude)
	if err != nil {
		return Stats{}, false, err
	}
	if !ok {
		return Stats{}, false, nil
	}
	w.markInFlight(row.ID, true)
	defer w.markInFlight(row.ID, false)

	attemptErr := w.processRow(ctx, row)
	if errors.Is(attemptErr, errChunkMalformedPayload) {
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

// errChunkMalformedPayload is the sentinel processRow returns for a
// row whose payload cannot be decoded or is missing required fields.
// Terminal 'failed' — same discipline as the embed worker's
// errMalformedPayload.
var errChunkMalformedPayload = errors.New("worker: malformed chunk payload")

// processRow is the pure per-row work: resolve the trigger item,
// load its source+scope batch, filter to uncovered items, partition
// into spans, and write chunks for confident spans of >=2 items.
// The trigger item itself may end up in a chunk, in a singleton
// span, or already covered by a prior chunker run — all three
// outcomes complete the pending row.
func (w *ChunkWorker) processRow(ctx context.Context, row store.PendingRow) error {
	var payload struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return errChunkMalformedPayload
	}
	if payload.Source == "" || payload.ExternalID == "" {
		return errChunkMalformedPayload
	}

	trigger, err := w.store.LookupItemByExternalID(ctx, payload.Source, payload.ExternalID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Deleted-item no-op: matches the embed worker's
			// deleted-item path. Complete the row without side effect.
			return nil
		}
		return err
	}

	batch, err := w.store.ListItemsChronological(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return err
	}
	if len(batch) < 2 {
		// Nothing to chunk: at most one item in this source+scope,
		// so no adjacent pair exists.
		return nil
	}

	covered, err := w.store.ChunkCoveredItemIDs(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return err
	}

	// Filter the batch to items not already grouped by a prior
	// chunker run. Skipping covered items keeps re-drains idempotent
	// (SR-1.7): the same pending row processed twice produces the
	// same result the second time — the covered set has grown to
	// include whatever spans the first pass wrote.
	uncovered := make([]coretype.Item, 0, len(batch))
	for _, it := range batch {
		if _, ok := covered[it.ID]; ok {
			continue
		}
		uncovered = append(uncovered, it)
	}
	if len(uncovered) < 2 {
		return nil
	}

	spans, unresolved := partitionSpans(uncovered)

	// Route unresolved boundaries to the tier-2 seam. In E7 this is
	// a no-op; the items on either side of the boundary remain
	// singletons (no chunk row) which matches SR-1.3.
	for _, b := range unresolved {
		w.handler.HandleUnresolved(ctx, b)
	}

	// Write chunks for confident spans of two or more items. A
	// single-item span is never a chunk row — the acceptance
	// criterion, the 003 trigger, and the Go-side ErrChunkTooFewItems
	// all agree on that.
	for _, sp := range spans {
		if len(sp.items) < 2 {
			continue
		}
		if err := w.writeChunkSpan(ctx, sp.items); err != nil {
			return err
		}
	}
	return nil
}

// writeChunkSpan builds the derived chunk text, embeds it, and
// commits the transactional chunk write. Any error from embedding
// or writing is returned so processOne routes the row to RetryPending
// and the chunker re-runs later — the write is fully rolled back on
// failure, so a retry sees a clean slate.
func (w *ChunkWorker) writeChunkSpan(ctx context.Context, items []coretype.Item) error {
	if len(items) < 2 {
		// Defensive: partitionSpans + processRow already gate this,
		// but the assertion keeps the invariant visible.
		return fmt.Errorf("worker.writeChunkSpan: span has %d items, need >=2", len(items))
	}

	ids := make([]int64, len(items))
	texts := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.ID
		texts[i] = it.Text
	}
	// Derived chunk text: constituent bodies joined with newlines.
	// This is the tier-1 default; later tiers may reshape (SR-3.1
	// summarised chunk text is E8's).
	chunkText := strings.Join(texts, "\n")

	vec, err := w.emb.EmbedOne(ctx, chunkText)
	if err != nil {
		return err
	}

	// TSStart / TSEnd bracket the constituent timestamps. Because the
	// batch was chronologically ordered, the first and last items
	// are the extremes.
	_, err = w.store.WriteChunk(ctx, store.ChunkWrite{
		Source:             items[0].Source,
		Scope:              items[0].Scope,
		ConstituentItemIDs: ids,
		ChunkText:          chunkText,
		TSStart:            items[0].Timestamp,
		TSEnd:              items[len(items)-1].Timestamp,
		ModelID:            w.activeModelID,
		Vector:             vec,
	})
	return err
}

// ensureBootstrap mirrors Worker.ensureBootstrap. The bootstrap logic
// is duplicated (rather than shared) between the two workers because
// each carries its own activeModelID cache — a shared bootstrap
// helper would add cross-worker coupling for no code-size win.
func (w *ChunkWorker) ensureBootstrap(ctx context.Context) error {
	w.bootstrapMu.Lock()
	defer w.bootstrapMu.Unlock()
	if w.bootstrapped {
		return nil
	}
	probe, err := w.emb.Probe(ctx)
	if err != nil {
		return err
	}
	active, ok, err := w.store.GetActiveModelID(ctx)
	if err != nil {
		return err
	}
	if !ok {
		if err := w.store.SetActiveModelID(ctx, probe.ModelID); err != nil {
			return err
		}
		w.activeModelID = probe.ModelID
		w.bootstrapped = true
		return nil
	}
	if active != probe.ModelID {
		return &core.ProbeMismatchError{
			ActiveModelID: active,
			ProbedModelID: probe.ModelID,
		}
	}
	w.activeModelID = active
	w.bootstrapped = true
	return nil
}

func (w *ChunkWorker) backoffExclusions() []int64 {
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

func (w *ChunkWorker) clearBackoff(id int64) {
	w.backoffMu.Lock()
	delete(w.backoff, id)
	w.backoffMu.Unlock()
}

func (w *ChunkWorker) bumpBackoff(id int64) {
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

func (w *ChunkWorker) markInFlight(id int64, on bool) {
	w.lifeMu.Lock()
	if on {
		w.inFlight[id] = struct{}{}
	} else {
		delete(w.inFlight, id)
	}
	w.lifeMu.Unlock()
}
