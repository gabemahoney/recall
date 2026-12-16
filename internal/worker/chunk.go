package worker

// The chunker worker (tier-1, background drain,
// query-path isolation). Lifecycle discipline mirrors embed.go
// verbatim — Start / Stop / Drain / DrainN / ProcessOne, in-memory
// exponential backoff, RequeueInProgress on Start-side backstop and
// on Stop unwind, replace-not-duplicate write via the transactional
// store.WriteChunk. Keeping the two workers structurally isomorphic
// means crash-safety proofs written against embed transfer to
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
// by the tier-2 Resolver when one is wired (nil Resolver: tier-1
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
// # Tier-2 seam
//
// The Resolver receives the unresolved boundaries of one chunker job
// in order, in batched calls of at most boundaryBatchMax boundaries and
// boundaryBatchBytes of rendered items (small enough for a CPU-only
// chunker to answer each inside the llm client's timeout, whatever the
// text; see boundary.go), and returns a per-boundary
// split/no-split verdict. A no-split verdict MERGES the two spans
// partitionSpans left on either side of the boundary; a split keeps
// them apart.
// The Resolver interface lives in boundary.go; a nil Resolver on
// ChunkOptions preserves the exact tier-1 behaviour (unresolved
// boundaries are not escalated and stand as splits; each side still
// becomes a chunk when its span holds two or more items, and only a
// one-item side stays a singleton) so the pure-tier-1
// wiring is untouched.
//
// A rejected Resolver call (isRejection: the prompt overflows the
// chunker's context, the response is truncated or malformed) would be
// rejected again on every retry, because the row re-derives the same
// batch. resolveBoundaries therefore halves the call's batch and
// resolves each half in its own call, recursively; a single boundary
// that is still rejected falls back to the tier-1 outcome and stands as a
// split. Search stays correct either way: the spans on its two sides
// stay apart, as they would with no Resolver. All of that only while
// the chunker is known to answer other requests (the health breaker in
// retry.go): a chunker that refuses every request (its setup, not this
// row's size) gets no bisection and no split; the row writes nothing
// and is retried.
//
// A boundary that stands as a split, answered so or refused even
// alone, with one item alone on each side leaves both items uncovered,
// so every later row of the conversation derives it again. A completed
// row remembers such boundaries, and later rows let them stand as
// splits without asking again (ChunkWorker.knownSplits). Any other
// boundary needs no memory: a no-split verdict merges its two sides
// into a span that is written, and a split with two or more items on
// a side writes that side; either way a side is covered, so the
// boundary is never derived again.
//
// A call that fails any other way (a timeout, an outage) ends the
// attempt and the row is retried, but the verdicts the attempt was
// given are not lost: the next attempt that meets the same boundaries
// uses them without asking again (ChunkWorker.carried), so a long
// backlog advances even when some of its calls time out.
//
// What the worker remembers holds only while the items are as they
// were. An edit rewrites an item's text in place, under the same ID
// (store.PropagateEdit), so a remembered boundary or carried verdict is
// keyed by its two items' texts and thread signals as well as their IDs
// (runKey): an edited or re-keyed item's boundaries are new ones, asked
// about again by whichever row meets them first. A piece given up on
// (below) is forgotten by the first row that finds one of its items
// edited, deleted or regrouped (runSet.forgetChanged), so its items are
// tried again.
//
// The decision-returning Resolver replaces the old fire-and-forget
// UnresolvedHandler seam; the worker rechecks items before writing.
//
// # Failures
//
// The failure policy is shared with SummaryWorker and documented in
// retry.go. The chunk worker never fails a row for a rejection: a
// rejection that is the row's own is worked around in the same attempt
// (the halved Resolver batch above; a span whose chunk text the
// embedder rejects is halved too, and a piece too small to halve is
// given up, see writeSpan), and any other failure, a backend that
// appears to refuse every request included, is retried without limit.
// Every retry moves the row behind the rest of the queue; failures and
// workarounds are logged to ChunkOptions.Log.
//
// A model upgrade is not a failure. While one is in progress the worker
// claims nothing (writeModel, embed.go), so no chunker call is spent on
// chunks the store would refuse; a write refused because an upgrade
// entered or a flip committed during the attempt (heldWrite) returns
// the row in place, unlogged, with the chunker's verdicts carried over,
// and the worker goes straight to its next check, which holds the queue
// or writes the row under the new model.
//
// An item edited or deleted during an attempt is not a failure either.
// The store writes a chunk only while every item of its span still
// holds the text the chunk was built from (store.WriteChunk), and
// otherwise skips it; the attempt then stops (errSpanChanged) and the
// row goes back in place, unlogged, with the verdicts carried over, like
// a held write, so the next attempt derives the conversation again from
// its stored items. An edit's own re-chunk row then finds them covered.
// A thread regrouped during an attempt is handled the same way:
// the store also skips a chunk when an item of its span no longer holds
// the metadata it was read with (a late root re-keyed by its first
// reply), or when the conversation's thread grouping generation, which
// processRow reads before the items, has moved on (a root stored after
// its replies). Either way the span's thread walls were decided on a
// grouping that no longer holds, and the re-chunk the regroup enqueued
// would take the stale chunk as covered. See "A chunk in flight" in
// store/thread_keys.go.
//
// # The embedder gate
//
// In recall serve the worker's chunk-text embeds are message batches of
// the embedder gate (ChunkOptions.Gate, internal/embedgate).
// writeChunkSpan opens one stretch (embedgate.ProducerChunk) per chunk
// span, each halved piece of a rejected span included, once the span's
// chunk text is built, and closes it, deferred, when it returns: after
// the chunk write commits, is refused (held for a model upgrade, say),
// is skipped because an item of the span changed (the store's re-check
// of the span's texts, errSpanChanged), or the span is abandoned on an
// embedder error, rejection or cancellation. The embed call is admitted
// as one message batch of one input immediately before it and completed
// as soon as it returns, before that re-check and the write. The
// embed-health answer, the re-send of the latest
// answered chunk text that the embedder's health breaker sends as its
// probe (retry.go), runs in its own stretch as one message batch
// (embedHealthResend), wherever the breaker invokes it. So no stretch
// spans a tier-2 Resolver call (the LLM sidecar never passes the gate),
// the breaker's decisions, a backoff, an idle poll or an upgrade hold.
// deriveMu still serializes derivations, so the worker has at most one
// stretch open at a time. A gate wait ended by the context fails the
// call with an error wrapping the context's, which is no rejection, so
// it takes the path a cancelled embed call takes: the row is retried.
// With no gate (nil, every construction outside serve) nothing changes.
//
// # Threshold constants
//
// Threshold values are fixed by design: no operator-
// config knobs, no environment variables. Values chosen to satisfy
// the tier-1 acceptance criteria against the test corpus without
// over-fragmenting a mixed-participant chat.
//
// # Query-path isolation
//
// Nothing in this file reads pending_work outside the ClaimPending /
// CompletePending / RetryPendingLast / FailPending / RequeueInProgress
// state machine that already gates the embed worker. Nothing here is
// imported by internal/core query files or by cmd/recall; the
// structural isolation test in internal/core/imports_test.go pins
// that.

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

// ChunkTimeGapThreshold is the minimum inter-message interval that
// fires the "conversation cooled off, this is a new topic" signal
// (tier-1 boundary signal 1). 30 minutes is long enough that a
// live chat exchange (typically seconds to a few minutes between
// replies) stays inside one chunk, but short enough that a resumed
// conversation the next work-day surfaces as a distinct chunk. The
// value is an internal constant; there is deliberately no config knob.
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
// it. Fixed by design; no operator knob.
const ChunkBorderlineGapThreshold = 10 * time.Minute

// ChunkAuthorMonologueRunLen is the length at which an unbroken
// same-author run counts as a "monologue" — an author-run break at
// its end fires the boundary signal (tier-1 boundary signal 2).
// Set to 4 so a two-participant back-and-forth (author change every
// message) never fires, and a two-turn statement by one participant
// followed by a reply also never fires; only a genuine long
// same-author stretch ending (4+ messages before someone else
// finally posts) counts as a topic shift. Fixed by design.
const ChunkAuthorMonologueRunLen = 4

// UnresolvedBoundary is the input to a tier-2 Resolver call. It
// identifies the adjacent pair of items the tier-1 heuristics could
// not confidently resolve — the caller (chunker) has partitioned the
// batch around this pair and is asking the Resolver whether the two
// sides belong to the same span (no-split, merge) or different spans
// (split, keep apart).
//
// The pair items are supplied by value (not by ID) so a tier-2 Resolver
// implementation can render prompt context without a second DB
// round-trip; the chunker already had them loaded.
//
// The Resolver interface itself lives in boundary.go so the tier-1
// walk in this file need not import the llm package (this keeps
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
	// returns this today; the tier-2 LLM decides whether the pair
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
// spans. When no Resolver is wired (nil Resolver, exact tier-1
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
// their metadata (legacy items keep it unchanged).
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
// for a singleton (acceptance criterion).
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
// embed.go and retry.go.
type ChunkOptions struct {
	Store    *store.Store
	Embedder core.Embedder

	// Resolver is the tier-2 escalation seam. Nil preserves the
	// exact tier-1 behaviour: unresolved boundaries are not escalated and
	// stand as splits — the spans on either side stay apart, and each
	// still becomes a chunk when it holds two or more items. Non-nil:
	// after tier-1 partitions the batch, Resolver calls of at most
	// boundaryBatchMax boundaries and boundaryBatchBytes of rendered
	// items each route every unresolved boundary through tier-2, in
	// order, and the returned verdicts merge or
	// keep-apart the adjacent spans before chunk rows are written. If a
	// call is rejected, smaller calls over halves of its batch replace
	// it (see resolveBoundaries).
	Resolver Resolver

	// PoolSize sets the Start goroutine count. Derivations are
	// serialized by deriveMu, so a larger pool overlaps only
	// claim/complete, not derivation.
	PoolSize     int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	PollInterval time.Duration
	Clock        Clock

	// Log receives the worker's failure and workaround lines
	// (retry.go). Nil discards them. Lines are written whole, one
	// Write each, from the pool's goroutines.
	Log io.Writer

	// Gate is the embedder gate the worker's chunk-text embeds and its
	// embed-health answer pass (see "The embedder gate" above). The
	// Resolver's calls never pass it. Nil is ungated: the worker
	// behaves exactly as it does without one.
	Gate *embedgate.Gate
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
	log          *failureLog

	// gate is the embedder gate (ChunkOptions.Gate); nil is ungated.
	gate *embedgate.Gate

	// resolverHealth and embedderHealth are the health breakers of the
	// chunker and the embedder (retry.go).
	resolverHealth *backendHealth
	embedderHealth *backendHealth

	// upgradeState reads the upgrade_state row, the upgrade gate,
	// before each claim (writeModel).
	upgradeState *availability.UpgradeStateReader

	backoffMu sync.Mutex
	backoff   map[int64]backoffEntry

	// givenUp holds the pieces of conversations whose chunk text the
	// embedder kept rejecting (writeSpan), whose items later rows of the
	// conversation leave out of every span (processRow), and knownSplits
	// the boundaries completed rows left as splits with one uncovered
	// item on each side, answered split or refused even alone
	// (rememberSplits), which later rows let stand as splits
	// (resolveUnresolved); so neither is re-sent. Their keys hold their
	// items' texts and thread signals (runKey), so changed boundaries
	// are new ones, and processRow forgets a piece one of whose items
	// has been edited, deleted or regrouped (runSet.forgetChanged).
	// Both are guarded by deriveMu.
	givenUp     *runSet
	knownSplits *runSet

	// carried holds the verdicts the chunker gave attempts that then
	// failed (a later call timed out, say), by boundary (runKey, its
	// items' texts and thread signals included), so the next
	// attempt that meets the same boundary uses its verdict without
	// asking again (resolveUnresolved): a failure partway through a long
	// backlog does not undo the calls before it. An entry is dropped
	// when used, and carried again if that attempt fails too
	// (carryVerdicts). A completed row drops the rest carried for its
	// conversation, whose boundaries no longer stand between two
	// uncovered items (processRow), so a healthy run leaves nothing
	// carried. Guarded by deriveMu.
	carried map[runKey]bool

	// deriveMu serializes processRow across every claimer on this
	// worker: the Start pool goroutines and any concurrent Drain,
	// DrainN or ProcessOne caller. processRow reads the covered-item
	// set (ChunkCoveredItemIDs) and commits chunks (WriteChunk) in
	// separate transactions, so two claimers whose rows share a
	// source+scope would otherwise both see the same items as
	// uncovered and each write the same chunk. Holding the
	// lock across the read-derive-write sequence makes concurrent rows
	// behave as if drained one after another. It is held across the
	// Resolver and embed calls, and across an embed call's wait at the
	// embedder gate (writeChunkSpan); the pool defaults to one goroutine, so
	// the lock is uncontended unless a caller drains alongside a
	// started worker. On a CPU-only chunker a long uncovered backlog
	// holds it for minutes: ~150 unresolved boundaries of ordinary chat
	// take ~38 Resolver calls, about 15 minutes, and text near 1 token a
	// byte about five times as long (boundaryBatchMax, boundaryBatchBytes).
	deriveMu sync.Mutex

	lifeMu   sync.Mutex
	started  bool
	stopping chan struct{}
	stopped  chan struct{}
	inFlight map[int64]struct{}
}

// NewChunkWorker constructs a chunker Worker. Store and Embedder are
// required; Resolver is optional — a nil Resolver keeps the exact tier-1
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
		upgradeState: availability.NewUpgradeStateReader(opts.Store.DB()),
		poolSize:     opts.PoolSize,
		baseBackoff:  opts.BaseBackoff,
		maxBackoff:   opts.MaxBackoff,
		pollInterval: opts.PollInterval,
		clock:        opts.Clock,
		gate:         opts.Gate,
		backoff:      map[int64]backoffEntry{},
		givenUp:      newRunSet(),
		knownSplits:  newRunSet(),
		carried:      map[runKey]bool{},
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
	w.log = newFailureLog(opts.Log, "recall chunk worker: ", w.clock)
	w.resolverHealth = newBackendHealth("chunker", chunkerRefusingHint, w.clock)
	w.embedderHealth = newBackendHealth("embedder",
		"check its maximum input length, version and model", w.clock)
	return w, nil
}

// chunkerRefusingHint is what to check when the chunker (llama-server)
// appears to refuse every request, for the chunk and summary workers.
const chunkerRefusingHint = "check its context size per slot, version and model"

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

// Drain mirrors Worker.Drain: it stops when no claimable chunk row
// remains, a model upgrade holds the queue, or a purging row steps aside.
// It goes round again after a write a model upgrade held back, or one the store
// skipped because an item of its span changed (errSpanChanged). Retryable
// failures are absorbed as Failed counts; returned rows are left
// pending for the next Drain.
// A purging conversation's row goes behind pending work without a Failed
// count and ends this drain. Background workers wait one poll interval before
// claiming again, so an all-purging queue cannot spin or hold the write lock
// while searching for an eligible conversation.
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

// DrainN processes at most n chunk rows, counting attempts as
// Worker.DrainN does.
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

// ProcessOne claims and processes at most one chunk row. worked means
// what it does for Worker.ProcessOne: an attempt whose write a model
// upgrade held back counts as work, and so does one sent back because
// an item of a span changed before its write (errSpanChanged).
// A purging row returns worked=false after stepping behind other pending
// work: the caller must yield until its next poll, not immediately reclaim it.
func (w *ChunkWorker) ProcessOne(ctx context.Context) (bool, error) {
	_, worked, err := w.processOne(ctx)
	return worked, err
}

func (w *ChunkWorker) processOne(ctx context.Context) (Stats, bool, error) {
	// Checked before the claim, so a row held for an upgrade costs no
	// chunker or embedder call (writeModel).
	model, held, err := writeModel(ctx, w.store, w.upgradeState)
	if err != nil || held {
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

	info, attemptErr := w.processRow(ctx, row, model)
	if errors.Is(attemptErr, store.ErrConversationPurging) {
		// Check only this claimed row, outside the claim transaction.
		// Step behind pending work with no failure, log or backoff growth.
		// worked=false ends a synchronous drain and makes runLoop wait one
		// poll interval, even when every pending row belongs to a purge.
		// After deletion, the same row takes the missing-item drain path.
		if err := w.store.RetryPendingLast(ctx, row.ID); err != nil {
			return Stats{}, false, err
		}
		return Stats{}, false, nil
	}
	if heldWrite(attemptErr) || errors.Is(attemptErr, errSpanChanged) {
		// As in Worker.processOne: not a failure, so no backoff, no
		// retry line, and RetryPending rather than RetryPendingLast, so
		// the row keeps its place; it counts as work with empty Stats,
		// so the caller goes straight to its next writeModel check
		// (heldWrite). The verdicts the chunker gave the attempt are
		// carried over (processRow) for the next attempt.
		//
		// The same goes for a span the store skipped because one of its
		// items was edited or deleted during the attempt
		// (errSpanChanged): the next attempt derives the conversation
		// again from its stored items, so the span's other items are
		// chunked with whatever replaced it. Completing the row instead
		// could leave them uncovered for good: a delete enqueues a
		// re-chunk only for the chunks it dissolves, and the skipped span
		// was never one. The chunks the attempt wrote before the skip
		// stay, as they would had the edit or delete landed after the
		// row; their items are covered, so the next attempt skips them.
		// The verdicts it carries over cannot steer an edited or re-keyed
		// item: their keys hold its text and thread signal (runKey), so
		// changed boundaries are asked about again. Thread walls are
		// never sent to the Resolver. A root
		// stored after its replies is a new item, so no carried verdict
		// names it. And it remembers no split and no given-up
		// piece: only a completed row does. An attempt is sent back only
		// when an edit or delete lands inside it, or a thread regroup
		// (a late-root re-key, a root stored after its replies),
		// each a one-time event (a regroup runs once per thread), so the
		// row does not spin; a new reply regroups nothing.
		if err := w.store.RetryPending(ctx, row.ID); err != nil {
			return Stats{}, true, err
		}
		return Stats{}, true, nil
	}
	if errors.Is(attemptErr, errChunkMalformedPayload) {
		w.clearBackoff(row.ID)
		w.log.printf("row %d: malformed payload, marked failed", row.ID)
		if err := w.store.FailPending(ctx, row.ID); err != nil {
			return Stats{Failed: 1}, true, err
		}
		return Stats{Failed: 1}, true, nil
	}
	if attemptErr == nil {
		w.clearBackoff(row.ID)
		if note := info.workarounds(); note != "" {
			w.log.printf("row %d (%s): %s", row.ID, info, note)
		}
		if err := w.store.CompletePending(ctx, row.ID); err != nil {
			return Stats{Processed: 1}, true, err
		}
		return Stats{Processed: 1}, true, nil
	}
	// Every other failure is retried: processRow has already worked
	// around each rejection that was the row's own, and a backend that
	// appears to refuse every request says so in attemptErr.
	note := info.workarounds()
	if note != "" {
		note = " [" + note + "]"
	}
	w.log.retry("row %d (%s): will retry: %v%s", row.ID, info, attemptErr, note)
	w.bumpBackoff(row.ID)
	if err := w.store.RetryPendingLast(ctx, row.ID); err != nil {
		return Stats{Failed: 1}, true, err
	}
	return Stats{Failed: 1}, true, nil
}

// errChunkMalformedPayload is the sentinel processRow returns for a
// row whose payload cannot be decoded or is missing required fields.
// Terminal 'failed' — same discipline as the embed worker's
// errMalformedPayload.
var errChunkMalformedPayload = errors.New("worker: malformed chunk payload")

// errSpanChanged is writeChunkSpan's report that the store skipped its
// chunk because an item of the span was edited, deleted or re-keyed, or
// a thread of the conversation regrouped, after processRow read the
// conversation (store.WriteChunk). The attempt stops
// there, and processOne sends the row back in place so the next attempt
// derives the conversation again from what is stored then. It is not a
// rejection, so writeSpan does not halve the span.
var errSpanChanged = errors.New("worker: an item of the span changed before its chunk was written")

// chunkRowInfo is what processRow learned about its row, for
// processOne's log lines.
type chunkRowInfo struct {
	// source and scope name the row's conversation; scope is empty
	// until the trigger item has been read.
	source, scope string
	// tier2 records the Resolver rejections resolveBoundaries worked
	// around; embed the embedder rejections writeSpan worked around.
	tier2 tier2Fallback
	embed embedFallback
}

func (i chunkRowInfo) String() string {
	return fmt.Sprintf("source %q, scope %q", i.source, i.scope)
}

// workarounds describes the rejections the attempt worked around, for
// the completed row's line or the tail of its retry line, so they are
// logged even when the row does not complete. It leaves out a backend
// the attempt stopped at, because it appears to refuse every request or
// its probe failed (its error reports that), and is empty when there
// is nothing to say.
func (i chunkRowInfo) workarounds() string {
	var parts []string
	if i.tier2.kept() {
		parts = append(parts, i.tier2.String())
	}
	if i.embed.kept() {
		parts = append(parts, i.embed.String())
	}
	return strings.Join(parts, "; ")
}

// tier2Fallback records one row's tier-2 resolution: the verdicts the
// chunker gave, and how resolveBoundaries worked around rejected
// Resolver calls.
type tier2Fallback struct {
	refusals
	batch  int // boundaries in the first rejected request
	halves int // Resolver calls made for halves of rejected requests
	splits int // boundaries left as splits because a one-boundary request was rejected

	// verdicts holds every verdict the chunker gave the attempt, by
	// boundary, those carried from earlier attempts included; should
	// the attempt fail, processRow carries them over to the next one
	// (carryVerdicts).
	verdicts map[runKey]bool
}

// noteVerdict records the chunker's verdict for the boundary k.
func (fb *tier2Fallback) noteVerdict(k runKey, split bool) {
	if fb.verdicts == nil {
		fb.verdicts = map[runKey]bool{}
	}
	fb.verdicts[k] = split
}

// String describes the workaround for the operator log. Only
// meaningful when kept reports true.
func (fb tier2Fallback) String() string {
	s := fmt.Sprintf("tier-2 resolver rejected a request for %d boundaries: %v; "+
		"bisected into %d more requests, %d boundaries left as splits",
		fb.batch, fb.first, fb.halves, fb.splits)
	if fb.answered == 0 {
		s += " (it rejected every request for this row, but still answers others)"
	}
	return s
}

// embedFallback records how writeSpan worked around chunk texts the
// embedder rejected for one row.
type embedFallback struct {
	refusals
	batch      int            // items in the first span whose chunk text was rejected
	gaveUp     []givenUpPiece // pieces still rejected when too small to halve
	remembered bool           // the row completed and gaveUp was remembered
}

// givenUpPiece is a piece of a span whose chunk text the embedder kept
// rejecting (writeSpan): its run, and the IDs of its items.
type givenUpPiece struct {
	key runKey
	ids []int64
}

// String describes the workaround for the operator log. Only
// meaningful when kept reports true.
func (ef embedFallback) String() string {
	s := fmt.Sprintf("embedder rejected the chunk text of a span of %d items: %v; "+
		"split it and wrote the pieces it accepted", ef.batch, ef.first)
	if len(ef.gaveUp) == 0 {
		return s
	}
	if !ef.remembered {
		return fmt.Sprintf("%s; %d pieces too small to split were still rejected", s, len(ef.gaveUp))
	}
	const listed = 5
	ranges := make([]string, 0, listed)
	for k, p := range ef.gaveUp {
		if k == listed {
			ranges = append(ranges, fmt.Sprintf("and %d more", len(ef.gaveUp)-listed))
			break
		}
		ranges = append(ranges, fmt.Sprintf("items %d-%d", p.key.first, p.key.last))
	}
	return fmt.Sprintf("%s; gave up on %d pieces it still rejected, left unchunked "+
		"and skipped by later rows until one of their items is edited or deleted, "+
		"or recall restarts: %s",
		s, len(ef.gaveUp), strings.Join(ranges, ", "))
}

// runKey names a run of a conversation's items (runKeyOf): a piece of a
// span whose chunk text the embedder kept rejecting (writeSpan), or the
// two items of a boundary (boundaryKey) left as a split (rememberSplits)
// or given a verdict (resolveUnresolved). It holds the run's source,
// scope, first and last item ID, and a fingerprint of its items' texts
// and thread signals. Text edits change the chunk text or boundary
// prompt; thread regrouping changes which items may join a span, even
// when their texts and the conversation's grouping generation stay the
// same (a late-root re-key). Either change gives the run a new key.
// Thread signals use the same interpretation as the thread walls
// (itemThreadSignal), so unrelated metadata changes keep the key.
// The stale key goes in time: knownSplits forgets its oldest past
// maxRunSetMembers, and carried drops a conversation's verdicts when a
// row of it completes. A given-up piece needs more (runSet.forgetChanged),
// since later rows skip its items by ID.
type runKey struct {
	source, scope string
	first, last   int64
	fingerprint   uint64 // runFingerprint of the run's items
}

// runKeyOf is the runKey of items, a run of one conversation's items in
// chronological order.
func runKeyOf(items ...coretype.Item) runKey {
	first, last := items[0], items[len(items)-1]
	return runKey{source: first.Source, scope: first.Scope, first: first.ID, last: last.ID,
		fingerprint: runFingerprint(items)}
}

// boundaryKey is the runKey of a boundary's two items.
func boundaryKey(b UnresolvedBoundary) runKey {
	return runKeyOf(b.Left, b.Right)
}

// runSeed seeds runFingerprint. Runs are remembered in memory
// only, so a seed drawn per process serves.
var runSeed = maphash.MakeSeed()

// runFingerprint hashes each item's text and thread signal in order.
// Strings follow their lengths, and the connector flag is one byte, so
// different inputs share a fingerprint only by a 64-bit collision.
func runFingerprint(items []coretype.Item) uint64 {
	var h maphash.Hash
	h.SetSeed(runSeed)
	var n [8]byte
	for _, it := range items {
		thread := itemThreadSignal(it)
		for _, s := range []string{it.Text, thread.key} {
			binary.LittleEndian.PutUint64(n[:], uint64(len(s)))
			_, _ = h.Write(n[:])
			_, _ = h.WriteString(s)
		}
		var connector byte
		if thread.connector {
			connector = 1
		}
		_ = h.WriteByte(connector) // maphash writes never fail.
	}
	return h.Sum64()
}

// maxRunSetMembers bounds each runSet (ChunkWorker.givenUp and
// ChunkWorker.knownSplits). Past it the oldest run is forgotten, so
// later rows of its conversation may send it once more and give up on
// it, or remember its split, again; the memory stays bounded however
// much a backend refuses or a conversation is split. Every row of a
// conversation meets all of its remembered runs again, so one holding
// more than the bound would evict and re-send runs on every row: 65,536
// puts that out of any real conversation's reach for at most ~20 MB of
// knownSplits and ~30 MB of givenUp (measured, keys under 100 bytes).
const maxRunSetMembers = 1 << 16

// maxRememberedRuns bounds ChunkWorker.carried (carryVerdicts), which a
// completed row empties of its conversation's verdicts, so it holds
// only what failed attempts left for their next attempt.
const maxRememberedRuns = 1024

// runSet is a set of runs, each with the IDs of the items hasItem
// reports for it, that forgets its oldest member past
// maxRunSetMembers, and on forgetChanged each member whose items have
// changed. Not safe for concurrent use.
type runSet struct {
	runs  map[runKey][]int64 // each member's item IDs, nil when it has none
	order []runKey           // insertion order, oldest first
	items map[int64]struct{} // the item IDs of every member
}

func newRunSet() *runSet {
	return &runSet{runs: map[runKey][]int64{}, items: map[int64]struct{}{}}
}

// has reports whether the run k is a member.
func (s *runSet) has(k runKey) bool {
	_, ok := s.runs[k]
	return ok
}

// hasItem reports whether the item id belongs to a member.
func (s *runSet) hasItem(id int64) bool {
	_, ok := s.items[id]
	return ok
}

// add makes the run k a member, with the IDs ids (nil when only has is
// asked about it), unless it is one already.
func (s *runSet) add(k runKey, ids []int64) {
	if s.has(k) {
		return
	}
	if len(s.order) == maxRunSetMembers {
		oldest := s.order[0]
		for _, id := range s.runs[oldest] {
			delete(s.items, id)
		}
		delete(s.runs, oldest)
		s.order = s.order[1:]
	}
	s.runs[k] = ids
	s.order = append(s.order, k)
	for _, id := range ids {
		s.items[id] = struct{}{}
	}
}

// forgetChanged forgets each member that holds an item of batch, one
// conversation's items in chronological order, and whose items are no
// longer all in batch with the texts and thread signals its key was made
// from (runKeyOf): one of them has been edited in place (store.PropagateEdit
// keeps the item's ID), deleted or regrouped since it was added. hasItem
// then no longer reports its items, so they are tried again. The members
// must have their items' IDs in chronological order, and no item in two members,
// as givenUp's do: their items are left out of every later piece. A
// conversation with no member's item costs one lookup per item.
func (s *runSet) forgetChanged(batch []coretype.Item) {
	var held map[int64]coretype.Item // the items of batch some member holds
	for _, it := range batch {
		if s.hasItem(it.ID) {
			if held == nil {
				held = map[int64]coretype.Item{}
			}
			held[it.ID] = it
		}
	}
	if held == nil {
		return
	}
	for k, ids := range s.runs {
		n := 0
		for _, id := range ids {
			if _, ok := held[id]; ok {
				n++
			}
		}
		if n == 0 {
			continue // it holds no item of batch
		}
		if n == len(ids) {
			items := make([]coretype.Item, len(ids))
			for i, id := range ids {
				items[i] = held[id]
			}
			if runKeyOf(items...) == k {
				continue // unchanged
			}
		}
		s.remove(k)
	}
}

// remove forgets the member k and its items, which no other member may
// hold.
func (s *runSet) remove(k runKey) {
	for _, id := range s.runs[k] {
		delete(s.items, id)
	}
	delete(s.runs, k)
	s.order = slices.DeleteFunc(s.order, func(o runKey) bool { return o == k })
}

// processRow is the pure per-row work: resolve the trigger item,
// load its source+scope batch, filter to uncovered items, partition
// into spans, and write chunks for confident spans of >=2 items.
// The trigger item itself may end up in a chunk, in a singleton
// span, already covered by a prior chunker run, or in a piece an
// earlier row gave up on — all four outcomes complete the pending row.
// Calls are serialized by deriveMu so concurrent claimers cannot write
// the same chunk twice. An attempt that fails, or stops because the
// store skipped a span whose items changed since this read them
// (errSpanChanged), carries the verdicts the chunker gave it over to
// the next attempt (carryVerdicts); one that completes remembers its
// splits between two uncovered items (rememberSplits) and drops what is
// still carried for its conversation. Chunks are written under model
// (writeModel).
func (w *ChunkWorker) processRow(ctx context.Context, row store.PendingRow, model string) (info chunkRowInfo, err error) {
	w.deriveMu.Lock()
	defer w.deriveMu.Unlock()
	defer func() {
		if err != nil {
			w.carryVerdicts(info.tier2.verdicts)
		}
	}()

	var payload struct {
		Source     string `json:"source"`
		ExternalID string `json:"external_id"`
	}
	if err := json.Unmarshal([]byte(row.PayloadJSON), &payload); err != nil {
		return info, errChunkMalformedPayload
	}
	if payload.Source == "" || payload.ExternalID == "" {
		return info, errChunkMalformedPayload
	}
	info.source = payload.Source

	trigger, err := w.store.LookupItemByExternalID(ctx, payload.Source, payload.ExternalID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Deleted-item no-op: matches the embed worker's
			// deleted-item path. Complete the row without side effect.
			return info, nil
		}
		return info, err
	}
	info.scope = trigger.Scope
	// The claim has committed: check before deriving spans or consulting
	// either backend. WriteChunk repeats this under its write lock, so a
	// purge fixed later cannot be replenished by an attempt in flight.
	purging, err := w.store.ConversationPurgeRunning(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return info, err
	}
	if purging {
		return info, store.ErrConversationPurging
	}

	// The conversation's thread grouping generation, read BEFORE its
	// items: a root stored after its replies once the items are read
	// advances it, so the store skips every chunk this attempt writes
	// after that (store.WriteChunk). Read after the items, such a
	// regroup could fall between the two reads and go unseen.
	gen, err := w.store.ThreadGroupingGeneration(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return info, err
	}
	batch, err := w.store.ListItemsChronological(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return info, err
	}
	if len(batch) < 2 {
		// Nothing to chunk: at most one item in this source+scope,
		// so no adjacent pair exists.
		return info, nil
	}

	covered, err := w.store.ChunkCoveredItemIDs(ctx, trigger.Source, trigger.Scope)
	if err != nil {
		return info, err
	}

	// A piece an earlier row gave up on stands only while its items are
	// as they were: one of them edited in place since (store.PropagateEdit
	// keeps the item's ID), deleted or regrouped, the piece is forgotten,
	// so its items are tried again below. Whichever row of the conversation
	// comes first does it, the change's own or another. The remembered splits and
	// carried verdicts need no such step: their keys hold their items'
	// texts and thread signals (runKey), so changed boundaries are new ones.
	w.givenUp.forgetChanged(batch)

	// Filter the batch to items not already grouped by a prior
	// chunker run. Skipping covered items keeps re-drains idempotent: the
	// same pending row processed twice produces the
	// same result the second time — the covered set has grown to
	// include whatever spans the first pass wrote.
	//
	// The items of a piece an earlier row gave up on (w.givenUp) are
	// skipped as if covered. Kept, they would join the items around them,
	// pieces given up apart included, in a new span whose chunk text the
	// embedder rejects again for the same items: every later row would
	// re-send it, halve it back into the remembered pieces and log a
	// workaround that writes nothing.
	uncovered := make([]coretype.Item, 0, len(batch))
	for _, it := range batch {
		if _, ok := covered[it.ID]; ok {
			continue
		}
		if w.givenUp.hasItem(it.ID) {
			continue
		}
		uncovered = append(uncovered, it)
	}
	if len(uncovered) < 2 {
		return info, nil
	}

	spans, unresolved, boundaryAfterSpanIdx := partitionSpans(uncovered)

	// Tier-2 escalation. With a Resolver wired, send the
	// unresolved boundaries of this job to it in order, at most
	// boundaryBatchMax and boundaryBatchBytes of rendered items per call
	// (resolveUnresolved), and fold
	// "no-split" verdicts by merging the adjacent spans. With no
	// Resolver (tier-1 semantics), unresolved boundaries stand as splits
	// silently: the spans on either side stay apart, and each still
	// becomes a chunk below when it holds two or more items.
	//
	// A rejected call is not retried as is: resolveBoundaries halves
	// its batch instead, and stops the attempt, writing nothing, when
	// the chunker appears to refuse every request (retry.go). Any other
	// Resolver error propagates untouched so processOne routes the row
	// to retry — queue-level retry stays the only retry surface for an
	// outage (tier-2 must not spin against a wedged LLM sidecar) — and the
	// verdicts already given are
	// carried over to the next attempt.
	info.tier2.h = w.resolverHealth
	var verdicts []BoundaryVerdict
	if w.resolver != nil && len(unresolved) > 0 {
		if verdicts, err = w.resolveUnresolved(ctx, unresolved, &info.tier2); err != nil {
			return info, err
		}
		spans = applyBoundaryVerdicts(spans, verdicts, boundaryAfterSpanIdx)
	}

	// Write chunks for spans of two or more items. A single-item
	// span is never a chunk row — the acceptance criterion, the 003
	// trigger, and the Go-side ErrChunkTooFewItems all agree on
	// that.
	//
	// A span whose chunk text the embedder rejects (isRejection: a
	// text over its token limit, say) is halved and its pieces written
	// (writeSpan); the row's other spans are written either way. Any
	// other error (an outage, a store failure), or an embedder that
	// appears to refuse every request, returns at once; the spans
	// already written stay written, and their items are covered, so a
	// later attempt only re-derives the rest.
	info.embed.h = w.embedderHealth
	for _, sp := range spans {
		if len(sp.items) < 2 {
			continue
		}
		if err := w.writeSpan(ctx, sp.items, model, gen, &info.embed); err != nil {
			return info, err
		}
	}
	if len(info.embed.gaveUp) > 0 && !info.embed.rowsOwn(ctx) {
		return info, info.embed.stop()
	}

	// The row completes. Remember the splits whose two items stay
	// uncovered and what it gave up on, so later rows of the
	// conversation skip them instead of re-sending them, and the
	// completed row's log line is the only one that reports what it gave
	// up on. Every boundary of the conversation still between two
	// uncovered items has been met, and its carried verdict, if any,
	// used and dropped; the rest carried for the conversation is for
	// boundaries no later row meets (a failed attempt wrote the chunk
	// around them, say), so it is dropped too.
	w.rememberSplits(spans, unresolved, verdicts)
	for _, p := range info.embed.gaveUp {
		w.givenUp.add(p.key, p.ids)
	}
	info.embed.remembered = true
	maps.DeleteFunc(w.carried, func(k runKey, _ bool) bool {
		return k.source == trigger.Source && k.scope == trigger.Scope
	})
	return info, nil
}

// rememberSplits adds to w.knownSplits every boundary of unresolved
// whose verdict (verdicts, in the same order; nil when none was asked
// for) is a split with one item alone on each side in spans, the row's
// spans once the verdicts are applied. Those two items get no chunk and
// stay uncovered, so every later row of the conversation derives the
// same boundary and would ask about it again. Any other boundary has a
// written span on a side and is never derived again. The caller holds
// deriveMu.
func (w *ChunkWorker) rememberSplits(spans []span, unresolved []UnresolvedBoundary, verdicts []BoundaryVerdict) {
	if len(verdicts) == 0 {
		return
	}
	alone := map[int64]bool{}
	for _, sp := range spans {
		if len(sp.items) == 1 {
			alone[sp.items[0].ID] = true
		}
	}
	for k, v := range verdicts {
		if b := unresolved[k]; v.Split && alone[b.Left.ID] && alone[b.Right.ID] {
			w.knownSplits.add(boundaryKey(b), nil)
		}
	}
}

// resolveUnresolved returns a verdict for every unresolved boundary, in
// order. A boundary an earlier row left as a split between two items
// that stayed uncovered (w.knownSplits), because the chunker answered
// split or refused it even alone as the row's own refusal, stands as a
// split without a request: the same request would get the same split
// or refusal. A boundary the chunker gave a verdict for in an earlier
// attempt that failed (w.carried) gets that verdict without a request.
// Both match a boundary by its items' IDs, texts and thread signals
// (boundaryKey), so a boundary with an item edited or regrouped since
// is asked about again.
// resolveBoundaries resolves the rest, in order, each call taking as
// many as fit boundaryBatchMax and boundaryBatchBytes, and at least one
// (boundaryBatchLen), so that no request outlasts the llm client's
// timeout on a CPU-only chunker, whatever the text (see
// boundaryBatchMax); a failed call ends the attempt, and the verdicts of
// the calls before it are carried over (carryVerdicts).
func (w *ChunkWorker) resolveUnresolved(ctx context.Context, unresolved []UnresolvedBoundary, fb *tier2Fallback) ([]BoundaryVerdict, error) {
	verdicts := make([]BoundaryVerdict, len(unresolved))
	ask := make([]UnresolvedBoundary, 0, len(unresolved))
	at := make([]int, 0, len(unresolved)) // at[j]: the index in unresolved of ask[j]
	for k, b := range unresolved {
		key := boundaryKey(b)
		if w.knownSplits.has(key) {
			verdicts[k] = BoundaryVerdict{Split: true}
			continue
		}
		if split, ok := w.carried[key]; ok {
			delete(w.carried, key)
			fb.noteVerdict(key, split)
			verdicts[k] = BoundaryVerdict{Split: split}
			continue
		}
		ask = append(ask, b)
		at = append(at, k)
	}
	for start := 0; start < len(ask); {
		end := start + boundaryBatchLen(ask[start:])
		got, err := w.resolveBoundaries(ctx, ask[start:end], fb)
		if err != nil {
			return nil, err
		}
		for j, v := range got {
			verdicts[at[start+j]] = v
		}
		start = end
	}
	return verdicts, nil
}

// carryVerdicts keeps the verdicts the chunker gave a failed attempt
// (tier2Fallback.verdicts) for the next attempt that meets the same
// boundaries (w.carried). It empties w.carried first when the verdicts
// would take it past maxRememberedRuns, so it holds at most that many,
// or one attempt's verdicts; a verdict dropped that way is asked for
// again. The caller holds deriveMu.
func (w *ChunkWorker) carryVerdicts(verdicts map[runKey]bool) {
	if len(w.carried)+len(verdicts) > maxRememberedRuns {
		clear(w.carried)
	}
	maps.Copy(w.carried, verdicts)
}

// resolveBoundaries returns the Resolver's verdict for every boundary
// of bs, one call's batch (boundaryBatchLen), in input order.
// When the call is rejected (isRejection), it halves the batch and
// resolves each half in its own call, recursively: a prompt over the
// chunker's context fits once the batch is small enough. A single
// boundary that is still rejected stands as a split, the nil-Resolver
// (tier-1) outcome, so the row can complete.
//
// All of that only while the rejections are the row's own, which the
// chunker's health breaker decides (retry.go). At the first rejection
// the breaker stops the attempt at once, one request spent, when the
// chunker appears to refuse every request, except for a trial attempt.
// And when the halving is done, the splits stand only if the chunker
// answered another request of the attempt, or the probe sent then
// because it answered none: a one-boundary prompt is small
// (boundaryItemTextMax caps each item), so a chunker that refuses it
// and everything else is refusing every request (a context too small
// for any prompt, a server that cannot take the schema, a model that
// ignores it), not this row's size. Splitting would then write that
// fault into the chunks for good, so the attempt stops instead,
// writing nothing, and its items stay uncovered for a later attempt.
// That costs 2n-1 requests for the n boundaries of the first call and
// the probe, once: the breaker then stops every later attempt at its
// first rejection. Once a call of the attempt was answered, or the
// probe was, a later rejected call of the attempt is worked around
// without another probe. None of it changes what a healthy chunker is
// sent or what is written: the same halves are requested in the same
// order, and the probe's answer is discarded.
//
// Any other error aborts the whole resolution and propagates, so
// processOne retries the row. fb records the calls, verdicts and
// rejections.
func (w *ChunkWorker) resolveBoundaries(ctx context.Context, bs []UnresolvedBoundary, fb *tier2Fallback) ([]BoundaryVerdict, error) {
	verdicts, err := w.resolve(ctx, bs, fb)
	if err == nil || !isRejection(err) {
		return verdicts, err
	}
	if fb.first == nil {
		fb.batch = len(bs)
	}
	if !fb.reject(err) {
		return nil, fb.stop()
	}
	if verdicts, err = w.bisectBoundaries(ctx, bs, fb); err != nil {
		return nil, err
	}
	if !fb.rowsOwn(ctx) {
		return nil, fb.stop()
	}
	return verdicts, nil
}

// bisectBoundaries resolves bs, whose own request was rejected: a
// single boundary stands as a split (resolveBoundaries keeps it only if
// the rejections are the row's own); otherwise each half gets its own
// request, and a half that is rejected too is bisected in turn.
func (w *ChunkWorker) bisectBoundaries(ctx context.Context, bs []UnresolvedBoundary, fb *tier2Fallback) ([]BoundaryVerdict, error) {
	if len(bs) == 1 {
		fb.splits++
		return []BoundaryVerdict{{Split: true}}, nil
	}
	mid := len(bs) / 2
	out := make([]BoundaryVerdict, 0, len(bs))
	for _, half := range [][]UnresolvedBoundary{bs[:mid], bs[mid:]} {
		fb.halves++
		verdicts, err := w.resolve(ctx, half, fb)
		if err != nil {
			if !isRejection(err) {
				return nil, err
			}
			fb.reject(err)
			if verdicts, err = w.bisectBoundaries(ctx, half, fb); err != nil {
				return nil, err
			}
		}
		out = append(out, verdicts...)
	}
	return out, nil
}

// resolve makes one Resolver call for bs and, when answered, records it
// and its verdicts in fb and in the chunker's health breaker.
func (w *ChunkWorker) resolve(ctx context.Context, bs []UnresolvedBoundary, fb *tier2Fallback) ([]BoundaryVerdict, error) {
	verdicts, err := w.callResolver(ctx, bs)
	if err != nil {
		return nil, err
	}
	fb.answer(func(ctx context.Context) error {
		_, err := w.callResolver(ctx, bs)
		return err
	})
	for j, b := range bs {
		fb.noteVerdict(boundaryKey(b), verdicts[j].Split)
	}
	return verdicts, nil
}

// callResolver is one Resolver call that also checks the verdict count.
func (w *ChunkWorker) callResolver(ctx context.Context, bs []UnresolvedBoundary) ([]BoundaryVerdict, error) {
	verdicts, err := w.resolver.Resolve(ctx, bs)
	if err == nil && len(verdicts) != len(bs) {
		// Belt-and-braces: the Resolver contract requires a verdict
		// per boundary, but a mis-behaving implementation must not
		// silently produce a wrong merge. The same request would get
		// the same answer, so it counts as a rejection.
		return nil, fmt.Errorf("worker.ChunkWorker: resolver returned %d verdicts, want %d: %w",
			len(verdicts), len(bs), errVerdictMismatch)
	}
	return verdicts, err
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

// writeSpan writes items, a span of two or more of a conversation's
// uncovered items in chronological order, as one chunk under model. gen
// is the conversation's thread grouping generation processRow read
// before its items. It never holds an item of a piece an earlier
// row gave up on: processRow leaves those out of every span.
//
// When the embedder rejects the span's chunk text (isRejection: over
// its token limit, say), the same text would be rejected on every
// attempt and by every later row of the conversation, which re-derives
// the same span. So, once the embedder's health breaker admits the
// workaround (retry.go), the span is halved into two pieces of at least
// two items each, in order, and each is written the same way,
// recursively. A piece too small to halve (two or three items) that is
// still rejected is added to ef.gaveUp. Once every span is done,
// processRow gives up on those pieces only if the rejections are the
// row's own: the embedder answered another request of the attempt, or
// the probe. Then it remembers them, so later rows leave their items
// out, and the row completes; their items stay unchunked. When the
// breaker stops the attempt instead (the embedder appears to refuse
// every request), writeSpan returns ef.stop, writing nothing more. Any
// other error returns as is.
func (w *ChunkWorker) writeSpan(ctx context.Context, items []coretype.Item, model string, gen int64, ef *embedFallback) error {
	err := w.writeChunkSpan(ctx, items, model, gen, ef)
	if err == nil || !isRejection(err) {
		return err
	}
	if ef.first == nil {
		ef.batch = len(items)
	}
	if !ef.reject(err) {
		return ef.stop()
	}
	if len(items) < 4 {
		p := givenUpPiece{key: runKeyOf(items...)}
		for _, it := range items {
			p.ids = append(p.ids, it.ID)
		}
		ef.gaveUp = append(ef.gaveUp, p)
		return nil
	}
	mid := len(items) / 2
	if err := w.writeSpan(ctx, items[:mid], model, gen, ef); err != nil {
		return err
	}
	return w.writeSpan(ctx, items[mid:], model, gen, ef)
}

// writeChunkSpan builds the derived chunk text, embeds it, and
// commits the transactional chunk write under model, recording the
// embedder's answer in ef and its health breaker. Any error from
// embedding or writing is returned (writeSpan works around an embedder
// rejection); the write is fully rolled back on failure, so a retry
// sees a clean slate.
//
// It is the span's embedding stretch at the embedder gate: opened once
// the chunk text is built, ended when it returns (the write committed,
// refused, or skipped by the store's re-check of the span's items and
// the conversation's thread grouping, or the span abandoned), so each
// halved piece of a rejected span gets its own. The embed call is one
// message batch, completed as soon as the call returns, before that
// re-check and the write. A gate wait the context ends returns an error
// wrapping the context's, as a cancelled embed call does.
func (w *ChunkWorker) writeChunkSpan(ctx context.Context, items []coretype.Item, model string, gen int64, ef *embedFallback) error {
	if len(items) < 2 {
		// Defensive: partitionSpans + processRow already gate this,
		// but the assertion keeps the invariant visible.
		return fmt.Errorf("worker.writeChunkSpan: span has %d items, need >=2", len(items))
	}
	// A multi-span attempt may straddle purge fixing. Stop before the next
	// embed call; the transactional guard still decides whether a result
	// already in flight may be written.
	purging, err := w.store.ConversationPurgeRunning(ctx, items[0].Source, items[0].Scope)
	if err != nil {
		return err
	}
	if purging {
		return store.ErrConversationPurging
	}

	ids := make([]int64, len(items))
	texts := make([]string, len(items))
	metadata := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.ID
		texts[i] = it.Text
		metadata[i] = it.MetadataJSON
	}
	// Derived chunk text: constituent bodies joined with newlines.
	// This is the tier-1 default; later tiers may reshape it
	// (the summary worker supplies summarised chunk text).
	chunkText := strings.Join(texts, "\n")

	stretch := w.gate.StartStretch(embedgate.ProducerChunk)
	defer stretch.End()
	vec, err := w.embedChunkText(ctx, chunkText)
	if err != nil {
		return err
	}
	ef.answer(func(ctx context.Context) error {
		return w.embedHealthResend(ctx, chunkText)
	})

	// TSStart / TSEnd bracket the constituent timestamps. Because the
	// batch was chronologically ordered, the first and last items
	// are the extremes. ConstituentTexts are the texts the chunk text
	// was built from, so the store skips the write if an item has been
	// edited or deleted since processRow read the batch.
	// ConstituentMetadata and ThreadGroupingGeneration are what the
	// span's thread walls were decided on, so it also skips the write if
	// a late root of the span has been re-keyed, or a root stored after
	// its replies has regrouped a thread of the conversation, since then.
	_, skipped, err := w.store.WriteChunk(ctx, store.ChunkWrite{
		Source:                   items[0].Source,
		Scope:                    items[0].Scope,
		ConstituentItemIDs:       ids,
		ConstituentTexts:         texts,
		ConstituentMetadata:      metadata,
		ThreadGroupingGeneration: gen,
		ChunkText:                chunkText,
		TSStart:                  items[0].Timestamp,
		TSEnd:                    items[len(items)-1].Timestamp,
		ModelID:                  model,
		Vector:                   vec,
	})
	if err != nil {
		return err
	}
	if skipped {
		return errSpanChanged
	}
	return nil
}

// embedChunkText is one chunk-text embed call, admitted at the embedder
// gate as one message batch of one input immediately before the call
// and completed as soon as it returns. The caller holds the stretch.
// An admission the context ends returns the gate's error, which wraps
// the context's. ctx reaches the embedder unchanged. Done is
// idempotent; the deferred call only covers a panic.
func (w *ChunkWorker) embedChunkText(ctx context.Context, chunkText string) ([]float32, error) {
	batch, err := w.gate.AdmitMessage(ctx, 1)
	if err != nil {
		return nil, err
	}
	defer batch.Done()
	vec, err := w.emb.EmbedOne(ctx, chunkText)
	batch.Done()
	return vec, err
}

// embedHealthResend is the embedder health breaker's probe for the
// chunk worker (retry.go): the re-send of the latest answered chunk
// text. It is a background embed call, so it runs in its own stretch
// at the embedder gate, one message batch, wherever the breaker sends
// it; its answer is discarded.
func (w *ChunkWorker) embedHealthResend(ctx context.Context, chunkText string) error {
	stretch := w.gate.StartStretch(embedgate.ProducerChunk)
	defer stretch.End()
	_, err := w.embedChunkText(ctx, chunkText)
	return err
}

// backoffExclusions returns at most maxBackoffExclusions of the IDs
// whose backoff has not yet elapsed (see maxBackoffExclusions for why
// the cap is safe).
func (w *ChunkWorker) backoffExclusions() []int64 {
	w.backoffMu.Lock()
	defer w.backoffMu.Unlock()
	if len(w.backoff) == 0 {
		return nil
	}
	return backoffExclusions(w.backoff, w.clock.Now())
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
