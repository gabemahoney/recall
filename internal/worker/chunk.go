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
// two or more items become chunks, unresolved boundaries are resolved
// by the tier-2 Resolver when one is wired (nil Resolver: E7
// behaviour, each unresolved boundary stands as a split).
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
// so no duplicate chunk row appears). That filter is read outside
// WriteChunk's transaction, so it only holds when derivations run
// one at a time: ChunkWorker.deriveMu serializes them across the
// pool and any concurrent Drain caller.
//
// # Tier-2 seam (E8)
//
// Resolver receives every unresolved boundary of ONE chunker job in
// a single batched call and returns a per-boundary split/no-split
// verdict. A no-split verdict MERGES the two spans partitionSpans
// left on either side of the boundary; a split keeps them apart.
// The Resolver interface lives in boundary.go; a nil Resolver on
// ChunkOptions preserves the exact E7 behaviour (unresolved
// boundaries are not escalated and stand as splits; each side still
// becomes a chunk when its span holds two or more items, and only a
// one-item side stays a singleton per SR-1.3) so the pure-tier-1
// wiring is untouched.
//
// The old fire-and-forget UnresolvedHandler seam (E7) has been
// superseded — a decision-returning Resolver replaces it. See the
// t3.o7w.fq.kn ticket's stale-check amendments.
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

// UnresolvedBoundary is the input to a tier-2 Resolver call. It
// identifies the adjacent pair of items the tier-1 heuristics could
// not confidently resolve — the caller (chunker) has partitioned the
// batch around this pair and is asking the Resolver whether the two
// sides belong to the same span (no-split, merge) or different spans
// (split, keep apart).
//
// The pair items are supplied by value (not by ID) so an E8 Resolver
// implementation can render prompt context without a second DB
// round-trip; the chunker already had them loaded.
//
// The Resolver interface itself lives in boundary.go so the tier-1
// walk in this file need not import the llm package (SR-9 keeps
// internal/core off llm; the chunker's boundary walk stays free of
// LLM-shaped types too — Resolver is defined in worker/ but its
// LLM-backed implementation is the sole llm importer).
type UnresolvedBoundary struct {
	// Left is the earlier item in the pair (position i in the
	// chronological batch); Right is the later item (position i+1).
	Left  coretype.Item
	Right coretype.Item
}

// BoundaryDecision is the per-pair verdict the tier-1 heuristics
// return. The chunker walks the batch and accumulates a running
// confident-continuation span; a ConfidentBoundary closes the span
// and opens a new one; an Unresolved decision does the same AND
// records the pair for the tier-2 Resolver (when one is wired). The
// spans on either side are still chunked on their own when they hold
// two or more items; only a tier-2 no-split verdict merges them.
type BoundaryDecision int

const (
	// ConfidentContinuation says "these two items belong to the
	// same span" — no boundary fires.
	ConfidentContinuation BoundaryDecision = iota
	// ConfidentBoundary says "a signal fired; these two items are
	// in different spans".
	ConfidentBoundary
	// Unresolved says "the heuristics could not decide" — the span
	// closes, so at tier 1 no chunk row crosses the pair, and the
	// pair is escalated to the tier-2 Resolver when one is wired.
	// The borderline rule in decideBoundary (sub-confident gap +
	// author change + short preceding run) is the only path that
	// returns this today; E8's tier-2 LLM decides whether the pair
	// is actually a boundary, and a no-split verdict merges the two
	// spans so the resulting chunk row does cross the pair.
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
//  3. Thread wall: if the two items disagree on their thread
//     grouping, one item belongs to a thread and the other doesn't
//     (or the two threads differ). Thread walls are hard structural
//     boundaries — a threaded reply is a sub-conversation. The
//     grouping is read by itemThreadSignal: a connector item's
//     source-neutral thread key, a legacy item's Slack thread_ts
//     (metadata_json.thread_ts), unchanged for legacy items.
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
// dialogue-shaped, signal 3 abstained because there is no thread
// wall. Tier-1 splits at an Unresolved boundary: the current span
// closes and a new one opens at right, and each side still becomes
// its own chunk when its span holds two or more items (only a
// one-item side stays a singleton). The pair is then escalated to a
// tier-2 Resolver if one is wired; a no-split verdict merges the two
// spans. When no Resolver is wired (nil Resolver, exact E7
// semantics) the split stands silently.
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
	// Signal 3: thread wall. Absent metadata is treated as "no
	// thread"; a bare mismatch (either side has a thread the other
	// lacks, or the two threads differ) fires. See itemThreadSignal.
	if itemThreadSignal(left) != itemThreadSignal(right) {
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

// legacyThreadKey is the Slack thread marker legacy items carry in
// their metadata (SR-4.5, SR-17: legacy items keep it unchanged).
const legacyThreadKey = "thread_ts"

// threadSignal is one item's thread grouping for signal 3. Two items
// are in the same thread grouping exactly when their signals are
// equal.
type threadSignal struct {
	// connector marks a connector item: its metadata carries the
	// source-neutral conversation-kind key (coretype.MetaConversationKind),
	// which the connector message path writes on every connector item
	// and legacy items never carry.
	connector bool
	// key is the thread grouping: a connector item's thread key
	// (coretype.MetaThreadKey), or a legacy item's thread_ts. "" means
	// "no thread".
	key string
}

// itemThreadSignal reads the item's thread grouping from its opaque
// MetadataJSON blob, parsing it once:
//
//   - a connector item (see threadSignal.connector) is grouped by its
//     thread key alone; its thread_ts, if any, is ignored, and no
//     thread key means "no thread";
//   - any other (legacy) item is grouped by thread_ts exactly as
//     before: "" when it has none (not a Slack message, or a
//     top-level channel message) or when the value is not a string.
//
// Malformed or absent metadata is a legacy item with no thread — the
// chunker doesn't want a JSON parse error to fail a chunk decision.
//
// Because the connector flag is part of the signal, a pair of one
// connector item and one legacy item always differs and fires the
// wall. Such a pair cannot occur within one (source, scope) — a
// connector's source is its instance name, never the legacy source —
// but the outcome is deterministic either way. Legacy pairs compare
// exactly as before (both flags false).
func itemThreadSignal(it coretype.Item) threadSignal {
	if it.MetadataJSON == "" {
		return threadSignal{}
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		return threadSignal{}
	}
	if _, ok := m[coretype.MetaConversationKind]; ok {
		return threadSignal{connector: true, key: metaString(m, coretype.MetaThreadKey)}
	}
	return threadSignal{key: metaString(m, legacyThreadKey)}
}

// metaString returns m[key] when it is a string, else "".
func metaString(m map[string]any, key string) string {
	if s, ok := m[key].(string); ok {
		return s
	}
	return ""
}

// span is an accumulator for a confident-continuation run of items
// during the chunker walk. The chunker flushes a span when it hits a
// ConfidentBoundary or Unresolved decision, or at end-of-batch.
type span struct {
	items []coretype.Item
}

// partitionSpans walks the batch left-to-right and returns
// (confident spans, unresolved boundaries, boundaryAfterSpanIdx).
// A span still holding fewer than two items after any tier-2 merge
// is dropped by the caller — the chunker never writes a chunk row
// for a singleton (SR-3.1 acceptance criterion).
//
// boundaryAfterSpanIdx parallels the unresolved slice: entry k is
// the index i such that unresolved[k] sits between spans[i] and
// spans[i+1] in the returned span sequence. The tier-2 wiring in
// processRow uses this to fold "no-split" verdicts by merging the
// adjacent span pairs — without the index, "which spans does this
// boundary separate?" would require a second walk to reconstruct.
// A ConfidentBoundary is NEVER exposed via this array; the tier-2
// resolver only ever ratifies the tier-1 borderline pattern.
//
// The batch MUST already be filtered to uncovered items and MUST be
// in chronological (timestamp ASC, id ASC) order. The caller owns
// that shape.
func partitionSpans(batch []coretype.Item) ([]span, []UnresolvedBoundary, []int) {
	if len(batch) == 0 {
		return nil, nil, nil
	}
	var spans []span
	var unresolved []UnresolvedBoundary
	var boundaryAfterSpanIdx []int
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
			// The boundary sits between the span we are about to
			// flush (index len(spans) BEFORE the append) and the one
			// we are opening. Capture the pre-append index so the
			// mapping stays stable even if spans grows further.
			boundaryAfterSpanIdx = append(boundaryAfterSpanIdx, len(spans))
			spans = append(spans, current)
			unresolved = append(unresolved, UnresolvedBoundary{Left: left, Right: right})
			current = span{items: []coretype.Item{right}}
			runLen = 1
		}
	}
	spans = append(spans, current)
	return spans, unresolved, boundaryAfterSpanIdx
}

// ChunkOptions configures NewChunkWorker. Store and Embedder are
// required; the rest fall back to Default* constants shared with
// embed.go.
type ChunkOptions struct {
	Store    *store.Store
	Embedder core.Embedder

	// Resolver is the tier-2 escalation seam (E8). Nil preserves the
	// exact E7 behaviour: unresolved boundaries are not escalated and
	// stand as splits — the spans on either side stay apart, and each
	// still becomes a chunk when it holds two or more items. Non-nil:
	// after tier-1 partitions the batch, ONE Resolver call routes every
	// unresolved boundary through tier-2 and the returned verdicts
	// merge or keep-apart the adjacent spans before chunk rows are
	// written.
	Resolver Resolver

	// PoolSize sets the Start goroutine count. Derivations are
	// serialized by deriveMu, so a larger pool overlaps only
	// claim/complete, not derivation.
	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Clock        Clock
}

// ChunkWorker drains pending_chunk rows and writes derived chunks
// via the transactional store.WriteChunk. Lifecycle discipline is
// intentionally identical to Worker (embed) — see the embed.go
// package doc for the shared crash-safety contract. Concurrency
// differs: deriveMu serializes every derivation, so a pool above
// one overlaps only claim/complete, not derivation.
type ChunkWorker struct {
	store    *store.Store
	emb      core.Embedder
	resolver Resolver // may be nil — see ChunkOptions.Resolver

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

	// deriveMu serializes processRow across every claimer on this
	// worker: the Start pool goroutines and any concurrent Drain,
	// DrainN or ProcessOne caller. processRow reads the covered-item
	// set (ChunkCoveredItemIDs) and commits chunks (WriteChunk) in
	// separate transactions, so two claimers whose rows share a
	// source+scope would otherwise both see the same items as
	// uncovered and each write the same chunk (b.5vp). Holding the
	// lock across the read-derive-write sequence makes concurrent rows
	// behave as if drained one after another. It is held across the
	// Resolver and embed calls; the pool defaults to one goroutine, so
	// the lock is uncontended unless a caller drains alongside a
	// started worker.
	deriveMu sync.Mutex

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{}
}

// NewChunkWorker constructs a chunker Worker. Store and Embedder are
// required; Resolver is optional — a nil Resolver keeps the exact E7
// semantics (unresolved boundaries are not escalated and stand as
// splits) so operators can run the chunker against a stack without
// an LLM sidecar in front of it.
func NewChunkWorker(opts ChunkOptions) (*ChunkWorker, error) {
	if opts.Store == nil {
		return nil, errors.New("worker.NewChunkWorker: Store is required")
	}
	if opts.Embedder == nil {
		return nil, errors.New("worker.NewChunkWorker: Embedder is required")
	}
	w := &ChunkWorker{
		store:        opts.Store,
		emb:          opts.Embedder,
		resolver:     opts.Resolver, // nil is a first-class value here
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
// outcomes complete the pending row. Calls are serialized by
// deriveMu so concurrent claimers cannot write the same chunk twice.
func (w *ChunkWorker) processRow(ctx context.Context, row store.PendingRow) error {
	w.deriveMu.Lock()
	defer w.deriveMu.Unlock()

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

	spans, unresolved, boundaryAfterSpanIdx := partitionSpans(uncovered)

	// Tier-2 escalation (E8). With a Resolver wired, batch every
	// unresolved boundary of this job into ONE Resolver call and
	// fold "no-split" verdicts by merging the adjacent spans. With
	// no Resolver (E7 semantics), unresolved boundaries stand as
	// splits silently: the spans on either side stay apart, and each
	// still becomes a chunk below when it holds two or more items.
	//
	// Errors from the Resolver propagate untouched so processOne
	// routes the row to RetryPending — queue-level retry is
	// deliberately the only retry surface (tier-2 must not spin
	// against a wedged LLM sidecar; SR-9 keeps the drain honest).
	if w.resolver != nil && len(unresolved) > 0 {
		verdicts, err := w.resolver.Resolve(ctx, unresolved)
		if err != nil {
			return err
		}
		if len(verdicts) != len(unresolved) {
			// Belt-and-braces: the Resolver contract requires a
			// verdict per boundary, but a mis-behaving implementation
			// must not silently produce a wrong merge. Treat this as
			// a retryable error — the row goes back on the queue and
			// a re-drain re-derives the batch.
			return fmt.Errorf(
				"worker.ChunkWorker.processRow: resolver returned %d verdicts, want %d",
				len(verdicts), len(unresolved))
		}
		spans = applyBoundaryVerdicts(spans, verdicts, boundaryAfterSpanIdx)
	}

	// Write chunks for spans of two or more items. A single-item
	// span is never a chunk row — the acceptance criterion, the 003
	// trigger, and the Go-side ErrChunkTooFewItems all agree on
	// that.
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

// applyBoundaryVerdicts folds a Resolver's per-boundary verdicts back
// into the span sequence tier-1 produced. Merge semantics:
//
//   - verdicts[k].Split == true keeps spans[boundaryAfterSpanIdx[k]]
//     and spans[boundaryAfterSpanIdx[k]+1] apart (tier-2 confirmed
//     the boundary; it becomes a confident boundary retroactively).
//   - verdicts[k].Split == false MERGES those two spans into one —
//     tier-2 said "no topic shift; treat this as one conversation".
//     Merged item lists are concatenated in walk order which is
//     already chronological because partitionSpans walked the batch
//     in timestamp ASC / id ASC.
//
// Consecutive no-split verdicts on adjacent boundaries cascade
// (spans i, i+1, i+2 all collapse into one) because the walk builds
// a running accumulator: when the boundary immediately after the
// currently-open span says merge, the next span is appended into the
// accumulator without flushing. That preserves chronological order
// (the accumulator only ever absorbs the next span, never rewinds).
//
// The union operation is O(len(spans)) with a single pass; no
// union-find needed because merges are strictly between neighbours
// in walk order.
func applyBoundaryVerdicts(spans []span, verdicts []BoundaryVerdict, boundaryAfterSpanIdx []int) []span {
	if len(spans) == 0 {
		return spans
	}
	// mergeAfter[i] == true means "do not close the span after spans[i];
	// fold spans[i+1] into it". Populated from the parallel verdict/
	// boundary-index arrays so the walk below is a straight-line
	// merge.
	mergeAfter := make([]bool, len(spans))
	for k, v := range verdicts {
		if k >= len(boundaryAfterSpanIdx) {
			// Length mismatch is caught before we get here, but the
			// bounds check keeps this helper safe for future callers.
			break
		}
		if !v.Split {
			mergeAfter[boundaryAfterSpanIdx[k]] = true
		}
	}
	out := make([]span, 0, len(spans))
	current := span{items: append([]coretype.Item(nil), spans[0].items...)}
	for i := 0; i < len(spans)-1; i++ {
		next := spans[i+1]
		if mergeAfter[i] {
			// Absorb next into current. The next span's leading item
			// is Right of the boundary being dissolved; chronological
			// order is preserved because partitionSpans walked ASC.
			current.items = append(current.items, next.items...)
			continue
		}
		out = append(out, current)
		current = span{items: append([]coretype.Item(nil), next.items...)}
	}
	out = append(out, current)
	return out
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

// ensureBootstrap mirrors Worker.ensureBootstrap. Per E15
// t3.o7w.zn.3b.9m the worker itself no longer sets the active model
// ID — startup's config-driven routing owns the lifecycle. Bootstrap
// reads and caches the DB's recorded active model ID; if unset,
// startup routing has not yet run and the worker refuses to run.
func (w *ChunkWorker) ensureBootstrap(ctx context.Context) error {
	w.bootstrapMu.Lock()
	defer w.bootstrapMu.Unlock()
	if w.bootstrapped {
		return nil
	}
	active, ok, err := w.store.GetActiveModelID(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return store.ErrActiveModelUnset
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
