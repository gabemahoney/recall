package core

// Chunk-direct retrieval legs (b.dog productionization of spike b.hpq).
//
// # Purpose
//
// The existing chunkifyEnvelopes stage (chunkify.go) promotes item hits to
// their containing chunk. That path misses items whose vocabulary does NOT
// match the query but whose CHUNK TEXT does (the b.56k vocabulary-mismatch
// failure). This file adds DIRECT chunk retrieval: FTS on chunk rows and/or
// KNN on chunk embeddings, producing chunk envelopes that are merged with
// whatever the existing item-side retrieval produced.
//
// # Integration model
//
// Unlike the spike (query_chunk_direct.go bolt-on), chunk legs are integrated
// as first-class retrieval steps:
//
//   - Lexical mode: appendChunkLexicalHits adds FTS chunk hits after item hits
//     have been collected and chunkified.
//   - Semantic mode: the caller (querySemantic) shares a SINGLE EmbedOne call
//     with the chunk semantic leg via appendChunkSemanticHits — satisfying
//     TestSR9_ExactlyOneEmbedderCallPerSemanticQuery.
//   - Hybrid mode: queryHybrid returns the query vector to Query, which then
//     calls appendChunkLexicalHits (OR semantics) and appendChunkSemanticHits
//     — sharing the single embed call that already served the item semantic leg.
//
// # Fusion with item hits
//
// Chunk envelopes enter the pipeline BEFORE resortRankedEnvelopes, so the
// final sort places them correctly relative to item envelopes. Chunk↔item
// dedup (dedupChunkVsConstituent) runs as usual. fuseRRF (hybrid) uses
// smallestConstituentID as the merge key so chunk envelopes participate
// correctly.
//
// # MatchedConstituents policy for direct chunk FTS hits
//
// A direct FTS chunk hit scored because the CHUNK TEXT contains the query
// tokens. Individual constituent items may or may not contain those tokens
// in their own body text. For precision, MatchedConstituents is restricted
// to only the constituents whose own text contains at least one of the query
// tokens (case-insensitive substring). This makes item_set graders (which
// read MatchedConstituents via the runner) see only the directly-relevant
// items, fixing the precision regression on exact-token queries.
//
// For KNN chunk hits, the chunk embedding represents the whole chunk's
// semantic meaning; all constituents are marked as matched (the semantic
// relevance of the chunk implies all its content is relevant).
//
// # Scope / time filtering in SQL
//
// Unlike the spike, first-class filter dimensions (source, scope, after,
// before) are pushed into the SQL query in LexicalSearchChunks and into
// ListChunkIDs for the semantic leg — no post-hoc Go-side filtering.
//
// # K coordination
//
// chunkRetrievalK is coordinated with the caller-supplied retrievalLimit.
// When retrievalLimit > 0 (paginated), chunkRetrievalK = retrievalLimit.
// When retrievalLimit == 0 (single-shot), chunkRetrievalK = k (the per-
// request k after DefaultK/MaxK resolution). This keeps chunk depth matched
// to item depth instead of the spike's hardcoded 30.
//
// # Backfill guarantee
//
// Chunk rows are guaranteed present for all eligible historical data because
// the ChunkWorker processes ALL pending_chunk rows regardless of when items
// were ingested. Any item ingested before the chunker started accumulates a
// pending_chunk row that is processed on the next ChunkWorker drain. No
// separate backfill path is needed; draining the chunk queue is sufficient.
//
// # SR-9 isolation
//
// This file imports store only. No worker imports. No pending_work reads.

import (
	"context"
	"fmt"
	"strings"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// appendChunkLexicalHits adds direct FTS chunk hits to the envelope list,
// deduplicating against chunk envelopes already present (from the item→chunk
// fold in chunkifyEnvelopes). The anyToken flag controls the FTS match
// semantics: true = OR (all callers — lexical and hybrid — pass true for
// recall-oriented chunk matching); false = AND is never used by callers but
// remains available for completeness. All production call sites pass true:
// the chunk leg is recall-oriented, matching the spike's proven b.56k
// vocabulary-mismatch win (a chunk containing "ECONNREFUSED" surfaces for
// "deploy failure" via the token "deploy" alone). Per-constituent precision
// is protected by lexicalMatchedConstituents, not by AND-ing the chunk FTS
// match.
//
// MatchedConstituents on each new chunk envelope is restricted to
// constituents whose own item text contains at least one of the query tokens
// (case-insensitive). This is the precision-regression fix for exact-token
// item_set queries.
//
// k controls the retrieval depth for the chunk FTS leg.
func appendChunkLexicalHits(
	ctx context.Context,
	s *store.Store,
	req QueryRequest,
	mode coretype.RetrievalMode,
	envs []coretype.Envelope,
	k int,
	anyToken bool,
) ([]coretype.Envelope, error) {
	if !req.hasText() {
		return envs, nil
	}

	lf := store.ListFilter{
		Source: req.Filter.source,
		Scope:  req.Filter.scope,
		After:  req.Filter.after,
		Before: req.Filter.before,
	}

	ftsHits, err := s.LexicalSearchChunks(ctx, req.Text, lf, k, anyToken)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkLexicalHits: fts chunks: %w", err)
	}
	if len(ftsHits) == 0 {
		return envs, nil
	}

	// Build the set of smallest-constituent-IDs for chunk envelopes already
	// in envs (from the item→chunk fold in chunkifyEnvelopes) so we don't
	// double-count the same chunk.
	existingChunkMinIDs := existingChunkMinIDSet(envs)

	// Collect all FTS chunk IDs and their scores. We'll post-filter to
	// newChunkIDs after a preliminary chunk-row fetch for dedup.
	allChunkIDs := make([]int64, 0, len(ftsHits))
	scoreByChunkID := make(map[int64]float64, len(ftsHits))
	for _, h := range ftsHits {
		scoreByChunkID[h.ChunkID] = h.Score
		allChunkIDs = append(allChunkIDs, h.ChunkID)
	}

	// Preliminary chunk-row fetch (constituent IDs only, no item reads):
	// used solely to compute newChunkIDs for dedup against existing
	// envelopes. Constituent membership is write-once after chunk
	// creation, so reading it outside the snapshot is safe here.
	allChunks, err := s.ChunksByIDs(ctx, allChunkIDs)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkLexicalHits: hydrate chunk rows: %w", err)
	}

	// Filter out chunks already represented in envs (same smallest
	// constituent ID → same chunk, already folded by chunkifyEnvelopes).
	newChunkIDs := make([]int64, 0, len(allChunkIDs))
	for _, chunkID := range allChunkIDs {
		ch, ok := allChunks[chunkID]
		if !ok {
			continue
		}
		minID := smallestInt64(ch.ConstituentItemIDs)
		if _, exists := existingChunkMinIDs[minID]; !exists {
			newChunkIDs = append(newChunkIDs, chunkID)
		}
	}
	if len(newChunkIDs) == 0 {
		return envs, nil
	}

	// SR-2.3: fetch only the new chunks and their constituent items in a
	// single WAL read snapshot so a PropagateDelete between the two reads
	// cannot yield a chunk row referencing a missing constituent (the
	// "constituent missing from hydration set" invariant in
	// buildChunkEnvelope). Items for filtered-out duplicate chunks are
	// not fetched (over-hydration fix).
	chunks, items, err := s.ReadDirectChunkSnapshot(ctx, newChunkIDs)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkLexicalHits: snapshot read: %w", err)
	}

	// Query tokens for MatchedConstituents precision filtering (case-insensitive).
	queryTokens := strings.Fields(strings.ToLower(req.Text))

	var newEnvs []coretype.Envelope
	for _, chunkID := range newChunkIDs {
		ch, ok := chunks[chunkID]
		if !ok {
			continue
		}

		env, err := buildChunkEnvelope(ch, items, mode)
		if err != nil {
			// Missing constituent — store invariant violation; skip.
			continue
		}
		env.Score = scoreByChunkID[chunkID]

		// MatchedConstituents: for FTS hits, only include constituents
		// whose own text contains at least one query token. This restricts
		// the grader-visible set to the directly-matching items, fixing
		// the precision regression on exact-token queries (b.dog scope 4).
		matched := lexicalMatchedConstituents(ch, items, queryTokens)
		if len(matched) == 0 {
			// Fallback: if token matching found nothing (e.g. the query
			// token is only in the stitched chunk_text due to tokenizer
			// normalization but not in any raw constituent body), fall back
			// to marking all constituents as matched. This should not happen
			// for exact-token queries but prevents empty MatchedConstituents
			// on edge cases.
			matched = allConstituents(ch, items)
		}
		env.MatchedConstituents = matched

		newEnvs = append(newEnvs, env)
	}

	if len(newEnvs) == 0 {
		return envs, nil
	}
	return append(envs, newEnvs...), nil
}

// appendChunkSemanticHits adds direct KNN chunk hits to the envelope list
// using the provided pre-computed query vector (shared with the item semantic
// leg to satisfy the single-EmbedOne-per-query invariant, SR-9).
//
// MatchedConstituents is set to all constituents: a KNN hit on a chunk means
// the whole chunk's semantic content is relevant.
func appendChunkSemanticHits(
	ctx context.Context,
	s *store.Store,
	req QueryRequest,
	mode coretype.RetrievalMode,
	vec []float32,
	envs []coretype.Envelope,
	k int,
) ([]coretype.Envelope, error) {
	// Resolve the candidate chunk ID set from the store (filter-first,
	// mirroring how querySemantic calls ListItems for item candidates).
	lf := store.ListFilter{
		Source: req.Filter.source,
		Scope:  req.Filter.scope,
		After:  req.Filter.after,
		Before: req.Filter.before,
	}
	candidateChunkIDs, err := s.ListChunkIDs(ctx, lf)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkSemanticHits: list chunk ids: %w", err)
	}
	if len(candidateChunkIDs) == 0 {
		return envs, nil
	}

	knnHits, err := s.SemanticSearchChunks(ctx, vec, req.Filter.source, req.Filter.scope, candidateChunkIDs, k)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkSemanticHits: knn chunks: %w", err)
	}
	if len(knnHits) == 0 {
		return envs, nil
	}

	existingChunkMinIDs := existingChunkMinIDSet(envs)

	allChunkIDs := make([]int64, 0, len(knnHits))
	scoreByChunkID := make(map[int64]float64, len(knnHits))
	for _, h := range knnHits {
		scoreByChunkID[h.ChunkID] = h.Score
		allChunkIDs = append(allChunkIDs, h.ChunkID)
	}

	// Preliminary chunk-row fetch (constituent IDs only, no item reads):
	// used solely to compute newChunkIDs for dedup. Constituent
	// membership is write-once after chunk creation.
	allChunks, err := s.ChunksByIDs(ctx, allChunkIDs)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkSemanticHits: hydrate chunk rows: %w", err)
	}

	// Filter out chunks already represented in envs.
	newChunkIDs := make([]int64, 0, len(allChunkIDs))
	for _, chunkID := range allChunkIDs {
		ch, ok := allChunks[chunkID]
		if !ok {
			continue
		}
		minID := smallestInt64(ch.ConstituentItemIDs)
		if _, exists := existingChunkMinIDs[minID]; !exists {
			newChunkIDs = append(newChunkIDs, chunkID)
		}
	}
	if len(newChunkIDs) == 0 {
		return envs, nil
	}

	// SR-2.3: fetch only the new chunks and their constituent items in a
	// single WAL read snapshot so a PropagateDelete between the two reads
	// cannot yield a chunk row referencing a missing constituent (the
	// "constituent missing from hydration set" invariant in
	// buildChunkEnvelope). Items for filtered-out duplicate chunks are
	// not fetched (over-hydration fix).
	chunks, items, err := s.ReadDirectChunkSnapshot(ctx, newChunkIDs)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkSemanticHits: snapshot read: %w", err)
	}

	var newEnvs []coretype.Envelope
	for _, chunkID := range newChunkIDs {
		ch, ok := chunks[chunkID]
		if !ok {
			continue
		}
		env, err := buildChunkEnvelope(ch, items, mode)
		if err != nil {
			continue
		}
		env.Score = scoreByChunkID[chunkID]
		// KNN hit: whole chunk is semantically relevant — all constituents matched.
		env.MatchedConstituents = allConstituents(ch, items)
		newEnvs = append(newEnvs, env)
	}

	if len(newEnvs) == 0 {
		return envs, nil
	}
	return append(envs, newEnvs...), nil
}

// existingChunkMinIDSet returns the set of smallest-constituent-IDs for
// all chunk envelopes already in envs. Used to skip new chunk hits that
// are already represented via the item→chunk fold in chunkifyEnvelopes.
//
// The smallest constituent ID is the stable, unique per-chunk key used
// throughout the pagination pipeline (smallestConstituentID in
// pagination_engine.go). The non-overlapping constituent policy (SR-1.3)
// guarantees two different chunks never share a smallest constituent ID.
func existingChunkMinIDSet(envs []coretype.Envelope) map[int64]struct{} {
	set := make(map[int64]struct{})
	for _, e := range envs {
		if !isChunkEnvelope(e) {
			continue
		}
		set[smallestConstituentID(e)] = struct{}{}
	}
	return set
}

// smallestInt64 returns the smallest value in a non-empty int64 slice,
// or 0 for an empty slice.
func smallestInt64(ids []int64) int64 {
	if len(ids) == 0 {
		return 0
	}
	min := ids[0]
	for _, id := range ids[1:] {
		if id < min {
			min = id
		}
	}
	return min
}

// lexicalMatchedConstituents returns only the constituents whose own item
// text (case-insensitive) contains at least one of the query tokens. Used to
// restrict MatchedConstituents on FTS chunk hits so exact-token item_set
// graders see only the directly-matching items.
func lexicalMatchedConstituents(ch *coretype.Chunk, items map[int64]coretype.Item, queryTokens []string) []coretype.Constituent {
	var matched []coretype.Constituent
	for _, cid := range ch.ConstituentItemIDs {
		it, ok := items[cid]
		if !ok {
			continue
		}
		lower := strings.ToLower(it.Text)
		for _, tok := range queryTokens {
			if strings.Contains(lower, tok) {
				matched = append(matched, coretype.Constituent{
					ItemID:    it.ID,
					SourceRef: it.SourceRef,
				})
				break
			}
		}
	}
	return matched
}

// allConstituents returns all constituents as MatchedConstituents (used for
// KNN chunk hits where the whole chunk's semantic content is the match).
func allConstituents(ch *coretype.Chunk, items map[int64]coretype.Item) []coretype.Constituent {
	matched := make([]coretype.Constituent, 0, len(ch.ConstituentItemIDs))
	for _, cid := range ch.ConstituentItemIDs {
		it, ok := items[cid]
		if !ok {
			continue
		}
		matched = append(matched, coretype.Constituent{
			ItemID:    it.ID,
			SourceRef: it.SourceRef,
		})
	}
	return matched
}
