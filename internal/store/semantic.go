package store

// Semantic KNN retrieval primitive (SR-5.1 semantic, SR-5.2 filter-first,
// SR-9 isolation).
//
// # Discipline
//
//   - Filter-first, then KNN. The E1 filter path (ListItems + core-side
//     pair evaluation) produces the candidate item-ID set; the caller
//     hands that set to SemanticSearch, which then constrains vec0 to
//     `row_key IN (candidates)`. Over-fetch-then-post-filter is
//     explicitly ruled out — top-K is exact against the filtered
//     population, never against the world.
//   - One KNN SQL site. This file does NOT issue its own vec0 SELECT;
//     it composes a KNNQuery and calls the single KNNSearch constructor
//     in embeddings.go. The grep-audit target for SR-1.4 (the vec0 KNN
//     predicate literal) stays at exactly one live construction site.
//   - Empty candidate set short-circuits. The vec0 partition is not
//     touched, no active-model read is issued, and no embedder call is
//     required to reach this branch (the caller decides whether to
//     embed before or after resolving candidates). The contract mirrors
//     browse/lexical's "filter empty → empty envelope slice".
//   - Score transform. vec0's distance is lower-is-better; the
//     centralized higher-is-better transform lives on the store side
//     (mirrors the lexical.go bm25 negation convention). The chosen
//     mapping is `score = -distance`: monotone, order-preserving, and
//     0 stays "no signal". Downstream ranking (E4 RRF) inherits
//     whatever comes out of SemanticHit.Score.
//   - Deterministic total order. vec0 orders by distance; on equal
//     distance we apply an item-ID DESC tiebreak in Go so the returned
//     sequence is a total order — same convention as browse/lexical
//     (`ORDER BY timestamp DESC, id DESC` and `ORDER BY score DESC,
//     id DESC`). E5 pagination inherits it without special-casing.
//   - Source/Scope pushed into vec0 partition keys. Redundant with the
//     candidate ID set (the filter path already excluded rows outside
//     the partition) but requested by the ticket for structural
//     enforcement — a caller that assembled a mismatched candidate set
//     still cannot get a cross-partition hit out of vec0.
//   - SR-9 isolation: no pending_work read, no queue existence check,
//     no worker import. An item without an embedding row is silently
//     not a candidate. KNNSearch drops its key from the vec0 IN-set, so
//     the remaining candidates still rank, and the caller never learns
//     whether that miss was "no embedding yet" or "no such item". That's
//     the correct answer for SR-9: the query surface never distinguishes
//     the two.

import (
	"context"
	"fmt"
	"sort"
)

// SemanticQuery scopes a filter-first semantic KNN.
//
//   - Vector is the query embedding (must be EmbeddingDim floats).
//   - Source / Scope are the first-class partition filters. Pushed
//     down to vec0's partition keys for structural belt-and-braces
//     alongside the candidate ID set.
//   - CandidateIDs is the filtered population's item IDs — the output
//     of the caller's ListItems + core-side pair-predicate evaluation.
//     REQUIRED (an empty set short-circuits to []). Callers who want
//     "no filter" must pass every item's ID, which is the same shape
//     the browse/lexical filter-first convention produces.
//   - K is the cap on returned hits. Must be > 0, with no upper bound.
//     Passed straight to KNNSearch, which binds it to the vec0 `k = ?`
//     predicate and pages a K past vec0's per-statement limit: because
//     the KNN is constrained to row_key IN (CandidateIDs), the returned
//     rows are the exact top-K of the filtered population.
type SemanticQuery struct {
	Vector       []float32
	Source       string
	Scope        string
	CandidateIDs []int64
	K            int
}

// SemanticHit is one ranked KNN result: the internal item ID and its
// higher-is-better similarity score. Callers hydrate the item from
// their own ListItems result (the ID set they passed in already
// materialised those items), so this shape stays narrow — no
// duplicated fetch, no cross-package Item wire dependency.
type SemanticHit struct {
	ID    int64
	Score float64
}

// ChunkSemanticHit is one KNN result from the chunk embedding space:
// the chunk's internal ID and its higher-is-better similarity score.
type ChunkSemanticHit struct {
	ChunkID int64
	Score   float64
}

// SemanticSearchChunks runs a KNN query against EmbeddingKindChunk
// embeddings, restricted to the caller-supplied candidate chunk ID set.
// An empty candidateChunkIDs slice returns an empty result without
// calling KNNSearch (mirrors SemanticSearch's empty-candidate policy).
//
// Source and Scope are passed into the KNNQuery as partition-key
// filters for structural belt-and-braces alongside the candidate set.
// Returns an empty slice (not an error) when no active model ID is set.
func (s *Store) SemanticSearchChunks(ctx context.Context, vector []float32, source, scope string, candidateChunkIDs []int64, k int) ([]ChunkSemanticHit, error) {
	if k <= 0 {
		return nil, fmt.Errorf("store.SemanticSearchChunks: k must be > 0, got %d", k)
	}
	if len(candidateChunkIDs) == 0 {
		return []ChunkSemanticHit{}, nil
	}
	if _, ok, err := s.GetActiveModelID(ctx); err != nil {
		return nil, err
	} else if !ok {
		return []ChunkSemanticHit{}, nil
	}

	hits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:       vector,
		Kind:         EmbeddingKindChunk,
		Source:       source,
		Scope:        scope,
		CandidateIDs: candidateChunkIDs,
		K:            k,
	})
	if err != nil {
		return nil, err
	}

	out := make([]ChunkSemanticHit, 0, len(hits))
	for _, h := range hits {
		if h.Kind != EmbeddingKindChunk {
			continue
		}
		out = append(out, ChunkSemanticHit{ChunkID: h.ID, Score: -h.Distance})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ChunkID > out[j].ChunkID
	})
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

// SemanticSearch resolves the top-K nearest-neighbour item embeddings
// restricted to the caller-supplied candidate ID set. See the package-
// comment discipline block for the full contract; the essentials:
//
//   - Empty CandidateIDs → returns an empty slice WITHOUT calling
//     KNNSearch (vec0 untouched, no active-model read).
//   - Non-empty CandidateIDs → routed through the single KNNSearch
//     constructor with row_key IN (…) pushdown, source/scope in the
//     vec0 partition-key predicates, kind pinned to item.
//   - Distance → similarity via `score = -distance` (higher-is-better);
//     total order via distance ASC / ID DESC tiebreak.
//
// Errors returned by KNNSearch (ErrActiveModelUnset, dimension
// mismatches, transport failures) surface verbatim — this function
// never rewrites them into a lexical-style "empty result on error"
// fallback, because a semantic caller must be able to distinguish
// "no embedding backend" from "no matches".
func (s *Store) SemanticSearch(ctx context.Context, q SemanticQuery) ([]SemanticHit, error) {
	if q.K <= 0 {
		return nil, fmt.Errorf("store.SemanticSearch: k must be > 0, got %d", q.K)
	}
	// Empty-candidate short-circuit. Non-negotiable per SR-5.2: no vec0
	// touch, no active-model read, no partition scan on an empty set.
	if len(q.CandidateIDs) == 0 {
		return []SemanticHit{}, nil
	}

	// Unset-active-model short-circuit (SR-9 best-available). A DB
	// where the embed worker hasn't bootstrapped yet has no active
	// model ID; the KNNSearch primitive refuses that case structurally
	// (SR-1.4, pinned by modelid_test). At the semantic-query surface
	// the correct answer is "nothing has been embedded yet, so nothing
	// to rank" — an empty result, not an error. We resolve it HERE
	// (mirrors the empty-candidate short-circuit above) rather than
	// bubbling ErrActiveModelUnset up into core, so the softening lives
	// on the store side of the boundary alongside the other transform
	// conventions and KNNSearch's refusal stays intact and grep-visible.
	if _, ok, err := s.GetActiveModelID(ctx); err != nil {
		return nil, err
	} else if !ok {
		return []SemanticHit{}, nil
	}

	hits, err := s.KNNSearch(ctx, KNNQuery{
		Vector:       q.Vector,
		Kind:         EmbeddingKindItem,
		Source:       q.Source,
		Scope:        q.Scope,
		CandidateIDs: q.CandidateIDs,
		K:            q.K,
	})
	if err != nil {
		return nil, err
	}

	out := make([]SemanticHit, 0, len(hits))
	for _, h := range hits {
		// KNNSearch pinned Kind=item; a chunk row would be a store bug
		// (row_key IN set carried item:<id> keys only). Defensive skip
		// keeps the invariant grep-visible.
		if h.Kind != EmbeddingKindItem {
			continue
		}
		out = append(out, SemanticHit{ID: h.ID, Score: -h.Distance})
	}

	// Deterministic total order: similarity DESC, item-ID DESC tiebreak
	// on equal distance. vec0's ORDER BY distance is enough for the
	// primary sort; the tiebreak is what turns an SQL partial order into
	// a total one (equal-distance rows would otherwise depend on vec0
	// scan order). Same shape as lexical's ORDER BY score DESC, id DESC.
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > q.K {
		out = out[:q.K]
	}
	return out, nil
}
