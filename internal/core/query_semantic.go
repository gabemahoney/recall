package core

// Semantic query dispatch (SR-5.1 semantic, SR-5.2 filter-first,
// SR-9 isolation). The vec0 KNN primitive lives in the store
// (semantic.go); this file's job is (1) resolve the filtered candidate
// item population using the E1 filter path — first-class dimensions
// via ListItems, pair predicates in Go through matchesItem — (2) embed
// the query text with EXACTLY ONE synchronous EmbedOne call, (3) hand
// the (vector, candidate-IDs) pair to store.SemanticSearch, and (4)
// assemble SR-5.5 envelopes with mode=semantic and the store's
// higher-is-better similarity score.
//
// # SR-9 isolation contract (impl half of t3.o7w.cc.6t.d7)
//
// This package MUST NOT import internal/worker, and MUST NOT call any
// pending_work claim/read/existence API on the store. The semantic
// query path is one filter+KNN+embed round-trip; it never asks
// "is there queued work for this item?" or "is the embed backlog
// drained?". Two consequences:
//
//   - An item whose embedding row hasn't been written yet is SILENTLY
//     not a semantic candidate. KNNSearch drops its key from the vec0
//     IN-set, so the other candidates still rank, and no error is
//     raised. The query surface exposes no observable difference
//     between "item has no embedding yet" and "item was ranked below
//     top-K"; that is the correct SR-9 answer and it is what the SR-9
//     isolation tests (owned by the test writers) pin.
//   - The embed worker's health, queue depth, or drain state has NO
//     effect on this dispatch. Query readers and the worker are
//     independent processes coordinated only through the SQLite write
//     lock; this file never observes worker state.
//
// # Score transform site
//
// The distance→similarity transform lives on the STORE side of the
// boundary (internal/store/semantic.go). What arrives here is already
// higher-is-better in SemanticHit.Score; we pass it into Envelope.Score
// verbatim. Same convention as lexical's -bm25 negation in
// internal/store/lexical.go.
//
// # Embedder-unreachable behaviour
//
// When EmbedOne returns a *BackendUnreachableError, we wrap-and-forward
// it rather than swallowing it into an empty result. Operators need to
// distinguish "TEI is down" from "query has no matches"; the typed
// error carries the backend identity via the wrapped Op="embed" name
// so a binding can render a message like "embedding backend unreachable
// during embed: dial tcp 127.0.0.1:8080: connect: connection refused"
// without stringifying the wrap chain.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// ErrEmbedderNotConfigured is returned when a semantic query resolves
// but no Embedder was supplied via WithEmbedder. Distinct sentinel so
// the CLI (which always wires an embedder) can treat it as an internal
// invariant while unit tests that intentionally omit the option get a
// legible error rather than a nil-pointer panic.
var ErrEmbedderNotConfigured = errors.New("core: semantic query requires an Embedder (use WithEmbedder)")

// semanticLeg is the item semantic leg of one query, resolved once by
// newSemanticLeg and ranked at any depth by rank (the itemLegs contract,
// item_legs.go). Query reaches it when resolveMode returns
// RetrievalModeSemantic (and through newHybridLegs); resolveMode
// guarantees req.hasText() is true so this leg does not repeat the
// whitespace-only → browse normalization (that already happened
// upstream — a zero-embedder-call guarantee that this file preserves by
// not embedding until AFTER the candidate resolution).
//
// The resolved state is shared with the direct chunk legs without
// repeating work:
//
//   - vec lets the chunk semantic leg share this leg's one EmbedOne call
//     (SR-9 single-EmbedOne-per-semantic-query invariant). It is nil
//     when no embedding was issued (empty candidates, trivial-empty
//     filter). rank reuses it at every depth, so a deeper ranking never
//     embeds again.
//   - candIDs are the IDs of every item passing all active filters (the
//     KNN candidate set), which the chunk legs reuse as their pair-
//     filtered constituent restriction (chunkConstituentFilter) instead
//     of re-scanning. Non-nil once resolved, even when empty; nil only
//     for a trivial-empty filter.
//
// restr (the converted visibility decision) restricts the candidate
// population in filteredItems' ListItems SQL, so the KNN candidate set is
// exactly the visible filtered population: KNN pages past vec0MaxK within
// visible candidates (b.e4t), unembedded visible candidates are dropped
// inside KNNSearch without blanking the rest (b.xtx), and an empty visible
// population short-circuits below without an embed or a vec0 read.
type semanticLeg struct {
	source  string
	scope   string
	vec     []float32
	candIDs []int64
	byID    map[int64]coretype.Item
	// ranked caches the deepest KNN, made at k = rankedK. The KNN order
	// (similarity DESC, item-ID DESC) is head-stable, so a shallower depth
	// is a prefix of it and re-ranking shallower reads nothing.
	ranked  []store.SemanticHit
	rankedK int
}

// newSemanticLeg resolves the semantic leg for req: the filter-first
// candidate population (filteredItems) and then, unless it is empty, the
// query's one EmbedOne call.
//
// When EmbedOne returns a *BackendUnreachableError, it is wrapped and
// forwarded rather than swallowed into an empty result (file header).
func newSemanticLeg(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest, restr store.ConversationRestriction) (*semanticLeg, error) {
	if emb == nil {
		return nil, ErrEmbedderNotConfigured
	}
	leg := &semanticLeg{source: req.Filter.source, scope: req.Filter.scope}

	// Trivial-empty short-circuit mirrors browse/lexical. An After>Before
	// filter is a valid filter with a by-construction empty result;
	// return without touching either the store or the embedder.
	if req.Filter.TrivialEmpty() {
		return leg, nil
	}

	// Filter-first: resolve the candidate population (filteredItems).
	items, err := filteredItems(ctx, s, req.Filter, restr)
	if err != nil {
		return nil, fmt.Errorf("core.newSemanticLeg: list items: %w", err)
	}

	leg.candIDs = make([]int64, 0, len(items))
	leg.byID = make(map[int64]coretype.Item, len(items))
	for _, it := range items {
		leg.candIDs = append(leg.candIDs, it.ID)
		leg.byID[it.ID] = it
	}

	// Empty-candidate short-circuit: no embedder call, no vec0 touch.
	// Skipping EmbedOne here (rather than embedding-then-discarding)
	// saves the TEI round-trip when a caller narrows to an impossible
	// filter — same "cheap when trivial" posture as browse/lexical.
	if len(leg.candIDs) == 0 {
		return leg, nil
	}

	// One synchronous EmbedOne. The query hot path is single-shot: we
	// pay one embed round-trip per query and route the vector straight
	// into the store. No batching, no cache — E14 owns those. If the
	// backend is unreachable, forward the typed error so the CLI can
	// render "embedding backend unreachable" rather than a silent
	// empty result.
	leg.vec, err = emb.EmbedOne(ctx, req.Text)
	if err != nil {
		return nil, fmt.Errorf("core.newSemanticLeg: embed: %w", err)
	}
	return leg, nil
}

// rank returns the leg's k nearest candidates as semantic envelopes, in
// KNN order, and whether they are the whole embedded population (no
// deeper rank can return more).
func (l *semanticLeg) rank(ctx context.Context, s *store.Store, k int) ([]coretype.Envelope, bool, error) {
	envelopes := make([]coretype.Envelope, 0)
	if l.vec == nil {
		return envelopes, true, nil
	}
	if !l.full() && k > l.rankedK {
		hits, err := s.SemanticSearch(ctx, store.SemanticQuery{
			Vector:       l.vec,
			Source:       l.source,
			Scope:        l.scope,
			CandidateIDs: l.candIDs,
			K:            k,
		})
		if err != nil {
			return nil, false, fmt.Errorf("core.semanticLeg.rank: knn: %w", err)
		}
		l.ranked, l.rankedK = hits, k
	}

	for _, h := range l.ranked {
		it, ok := l.byID[h.ID]
		if !ok {
			// Defence-in-depth: SemanticSearch is constrained by row_key
			// IN (candIDs), so a hit outside byID would be a store bug.
			// Silently skip rather than return a malformed envelope.
			continue
		}
		envelopes = append(envelopes, semanticEnvelope(it, h.Score))
		if len(envelopes) >= k {
			break
		}
	}
	return envelopes, l.full() && len(l.ranked) <= k, nil
}

// full reports whether ranked holds every embedded candidate: the KNN
// returned fewer hits than asked, or was asked for the whole candidate
// set.
func (l *semanticLeg) full() bool {
	return l.rankedK > 0 && (len(l.ranked) < l.rankedK || l.rankedK >= len(l.candIDs))
}

// filteredItems resolves the filter-first item population: every item
// passing all active filters. First-class dimensions are pushed to
// ListItems; pair predicates are evaluated in Go through matchesItem —
// the SAME filter path browse/lexical use, so SR-1.6's "one shared
// evaluation site" is preserved (filter.matchesItem is the only pair
// evaluator called anywhere). Returned items carry Annotations when f
// has pairs. Errors are ListItems errors, returned unwrapped for the
// caller to name its own operation. restr (the converted visibility
// decision) is applied in the ListItems SQL, so only visible items are
// returned.
func filteredItems(ctx context.Context, s *store.Store, f Filter, restr store.ConversationRestriction) ([]coretype.Item, error) {
	lf := store.ListFilter{
		Source:          f.source,
		Scope:           f.scope,
		After:           f.after,
		Before:          f.before,
		Author:          f.author,
		Authors:         f.storeAuthors(),
		WithAnnotations: f.HasPairs(),
		Conversations:   restr,
	}
	items, err := s.ListItems(ctx, lf)
	if err != nil {
		return nil, err
	}
	passing := items[:0]
	for _, it := range items {
		if f.matchesItem(it) {
			passing = append(passing, it)
		}
	}
	return passing, nil
}

// semanticEnvelope maps one (Item, score) pair to the SR-5.5 envelope
// for mode=semantic. Constructs a singleton via the shared constructor
// in envelope.go; score is higher-is-better as produced by the store's
// centralized distance→similarity transform. E7 folds singletons into
// chunk envelopes downstream when the underlying item belongs to a
// chunk (see chunkify.go).
func semanticEnvelope(it coretype.Item, score float64) coretype.Envelope {
	return singleton(it, score, coretype.RetrievalModeSemantic)
}
