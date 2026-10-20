package core

// Chunk-direct retrieval legs (b.dog productionization of spike b.hpq).
//
// # Purpose
//
// The chunkify fold (foldItemHits; chunkify.go) promotes item hits to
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
//   - Semantic mode: the item semantic leg (semanticLeg) shares its SINGLE
//     EmbedOne call with the chunk semantic leg via appendChunkSemanticHits —
//     satisfying TestSR9_ExactlyOneEmbedderCallPerSemanticQuery.
//   - Hybrid mode: Query takes the query vector from hybridLegs' semantic leg
//     and calls appendChunkLexicalHits (OR semantics) and appendChunkSemanticHits
//     — sharing the single embed call that already served the item semantic leg.
//
// # Fusion with item hits
//
// Chunk envelopes enter the pipeline BEFORE resortRankedEnvelopes, so the
// final sort places them correctly relative to item envelopes. Chunk↔item
// dedup (dedupChunkVsConstituent) runs as usual. Duplicate chunk scores
// merge by MAX, preserving the existing envelope's matched constituents.
// Hybrid fuses the two direct chunk legs separately before MAX-merging
// their RRF scores with folded item RRF scores; raw scores never cross
// into the fused pool. smallestConstituentID is the stable chunk key.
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
// # Filter admission (SR-5.2)
//
// Both legs apply chunkify.go's "# Admission (SR-5.2)" rule, deciding
// "passed all active filters" per constituent (passingConstituents /
// Filter.admitsItem): ONE constituent must pass every active filter at
// once. Specific to this file: the admitted list is the leg's hit list
// above intersected with the passing set, and a chunk whose
// intersection is empty is suppressed.
//
//   - KNN: every constituent is a hit, so MatchedConstituents is exactly
//     the passing constituents.
//   - FTS: the token-matching constituents that pass. The all-
//     constituents fallback fires only when NO constituent token-matches,
//     as it does unfiltered, so a filter only ever removes constituents
//     from, or suppresses, the unfiltered hit; it never marks a
//     non-token-matching constituent as matched.
//
// With no filter, or only --source / --scope, every constituent passes
// (WriteChunk rejects a constituent whose source or scope differs from
// its chunk's), so admission is a no-op and both legs return every hit.
//
// # Filter-first retrieval
//
// Source, scope and time are pushed into LexicalSearchChunks and
// ListChunkIDs as a chunk-level pre-filter (time as span overlap). When
// --author, --poster or a --filter pair is active, both store calls also
// take a store.ConstituentFilter (chunkConstituentFilter) that keeps only
// chunks with >= 1 constituent passing every active filter, so k is
// taken over the admissible chunks, as on the item legs, rather than
// spent on chunks admission then rejects. The chunk KNN leg's top-k is
// therefore final. The chunk FTS leg can still suppress an admissible
// chunk whose passing constituents do not token-match, so with --author,
// --poster or a --filter pair (chunkAdmissionFiltered) it fetches its
// ranked list uncapped and admits k at a time until k slots fill
// (appendChunkLexicalHits).
//
// # Visibility (SR-12.4 items 6-8)
//
// A chunk is visible if and only if its conversation is. Both legs push
// the converted visibility decision into the same store calls as the
// filters above: on the chunk's own (source, scope) in
// LexicalSearchChunks and ListChunkIDs, before ranking, LIMIT and the KNN
// top-k, so an invisible chunk never takes a slot or counts toward k; per
// constituent through the ConstituentFilter (chunkConstituentFilter), which
// a restricted decision always produces; and in every hydration read
// (ChunksByIDsWithin, ReadDirectChunkSnapshot), so no chunk text, topic
// summary or constituent from an invisible conversation is returned even
// for an invisible ID. Under the open decision none of these adds SQL, so
// open-mode chunk results are unchanged.
//
// Depth caveat: --after / --before alone add no restriction (the
// chunk-level span overlap only), so a hit left with no admitted
// constituent (none inside the window, or on the FTS leg none inside it
// that token-matches) can take a slot and then be suppressed. A chunk
// lying wholly inside the window always admits, so only chunks
// straddling a window bound are exposed.
//
// # K coordination
//
// chunkRetrievalK is coordinated with the caller-supplied retrievalLimit.
// When retrievalLimit > 0 (paginated), chunkRetrievalK = retrievalLimit.
// When retrievalLimit == 0 (single-shot), chunkRetrievalK = k (the per-
// request k after DefaultK/MaxK resolution). This matches chunk depth to
// the item legs' base depth instead of the spike's hardcoded 30. The item
// legs may then be deepened past it (foldItemHits, b.vwm); the chunk legs
// are not, because their hits are chunks and the depth already counts
// envelopes (Query).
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
// MAX-merging scores into chunk envelopes already present (from the
// item→chunk chunkify fold, foldItemHits). The anyToken flag controls the FTS match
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
// item_set queries. That list is then narrowed to the constituents passing
// every active filter, and a chunk with none is suppressed (SR-5.2
// admission, see the file header and chunkify.go).
//
// k is the leg's depth: it fills at most k slots, walking the FTS ranking
// in order, where a slot is one hit that is admitted (a new envelope) or
// already represented in envs (deduplicated). Without --author, --poster
// or a --filter pair, admission cannot suppress a hit beyond what it does
// unfiltered, so the store's LIMIT k is that cap and every returned hit is
// considered. With one, the store keeps only chunks with a passing
// constituent (cf), but the token-precision intersection can still
// suppress a hit, so the ranked list is fetched uncapped and hydrated k
// hits at a time until k slots fill or the list runs out. That mirrors
// the item lexical leg's cap-after-filtering, and hydration stops as soon as k
// slots fill.
//
// restr, the converted visibility decision (SR-12.4 item 7), restricts
// the FTS candidate chunks on their own (source, scope) in the same
// statement as MATCH, so an invisible chunk never takes a rank, a LIMIT
// slot or a leg slot; every hydration read takes it too, so no chunk row,
// constituent or topic summary from an invisible conversation is
// returned. cf, when non-nil, carries it per constituent as well.
func appendChunkLexicalHits(
	ctx context.Context,
	s *store.Store,
	req QueryRequest,
	mode coretype.RetrievalMode,
	envs []coretype.Envelope,
	k int,
	anyToken bool,
	cf *store.ConstituentFilter,
	restr store.ConversationRestriction,
) ([]coretype.Envelope, error) {
	// Trivial-empty short-circuit mirrors the item legs: an After>Before
	// filter admits no constituent, so skip the FTS scan entirely.
	if !req.hasText() || req.Filter.TrivialEmpty() {
		return envs, nil
	}

	lf := store.ListFilter{
		Source:        req.Filter.source,
		Scope:         req.Filter.scope,
		After:         req.Filter.after,
		Before:        req.Filter.before,
		Conversations: restr,
	}

	limit := k
	if chunkAdmissionFiltered(req.Filter) {
		limit = 0
	}
	ftsHits, err := s.LexicalSearchChunks(ctx, req.Text, lf, cf, limit, anyToken)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkLexicalHits: fts chunks: %w", err)
	}
	if len(ftsHits) == 0 {
		return envs, nil
	}

	// Retain existing envelopes so a duplicate direct hit can improve its
	// score without rehydrating or changing its matched constituents.
	existingChunks := existingChunkEnvelopes(envs)

	// Query tokens for MatchedConstituents precision filtering (case-insensitive).
	queryTokens := strings.Fields(strings.ToLower(req.Text))

	var newEnvs []coretype.Envelope
	slots := k
	for start := 0; start < len(ftsHits) && slots > 0; start += k {
		window := ftsHits[start:min(start+k, len(ftsHits))]
		newEnvs, slots, err = appendChunkLexicalWindow(ctx, s, req, mode, window, existingChunks, queryTokens, newEnvs, slots, restr)
		if err != nil {
			return nil, err
		}
	}

	if len(newEnvs) == 0 {
		return envs, nil
	}
	return append(envs, newEnvs...), nil
}

// appendChunkLexicalWindow hydrates one rank-ordered window of chunk FTS
// hits and appends each admitted hit's envelope to newEnvs, spending one of
// the remaining slots per hit that is admitted or already represented in
// existingChunks, in rank order, and stopping when none remain. Duplicate
// hits MAX-merge their scores into the existing envelopes. It
// returns the extended newEnvs and the slots left. restr restricts every
// chunk and item read (see appendChunkLexicalHits).
func appendChunkLexicalWindow(
	ctx context.Context,
	s *store.Store,
	req QueryRequest,
	mode coretype.RetrievalMode,
	window []store.ChunkLexicalHit,
	existingChunks map[int64]*coretype.Envelope,
	queryTokens []string,
	newEnvs []coretype.Envelope,
	slots int,
	restr store.ConversationRestriction,
) ([]coretype.Envelope, int, error) {
	windowIDs := make([]int64, 0, len(window))
	for _, h := range window {
		windowIDs = append(windowIDs, h.ChunkID)
	}

	// Preliminary chunk-row fetch (constituent IDs only, no item reads):
	// used solely to compute newChunkIDs for dedup against existing
	// envelopes. Constituent membership is write-once after chunk
	// creation, so reading it outside the snapshot is safe here. Read
	// under restr like every other chunk read on the query path.
	allChunks, err := s.ChunksByIDsWithin(ctx, windowIDs, restr)
	if err != nil {
		return nil, 0, fmt.Errorf("core.appendChunkLexicalHits: hydrate chunk rows: %w", err)
	}

	// Chunks already represented in envs (same smallest constituent ID →
	// same chunk, already folded by the chunkify fold, foldItemHits) are not
	// re-emitted.
	isDup := func(chunkID int64) bool {
		_, dup := existingChunks[smallestInt64(allChunks[chunkID].ConstituentItemIDs)]
		return dup
	}
	newChunkIDs := make([]int64, 0, len(windowIDs))
	for _, chunkID := range windowIDs {
		if _, ok := allChunks[chunkID]; ok && !isDup(chunkID) {
			newChunkIDs = append(newChunkIDs, chunkID)
		}
	}

	// SR-2.3: fetch only the new chunks and their constituent items in a
	// single WAL read snapshot so a PropagateDelete between the two reads
	// cannot yield a chunk row referencing a missing constituent (the
	// "constituent missing from hydration set" invariant in
	// buildChunkEnvelope). Items for filtered-out duplicate chunks are
	// not fetched (over-hydration fix). Annotations are hydrated in the
	// same snapshot only when pair predicates need them for admission.
	var (
		chunks map[int64]*coretype.Chunk
		items  map[int64]coretype.Item
	)
	if len(newChunkIDs) > 0 {
		chunks, items, err = s.ReadDirectChunkSnapshot(ctx, newChunkIDs, req.Filter.HasPairs(), restr)
		if err != nil {
			return nil, 0, fmt.Errorf("core.appendChunkLexicalHits: snapshot read: %w", err)
		}
	}

	for _, h := range window {
		if slots == 0 {
			break
		}
		if _, ok := allChunks[h.ChunkID]; !ok {
			continue
		}
		if isDup(h.ChunkID) {
			env := existingChunks[smallestInt64(allChunks[h.ChunkID].ConstituentItemIDs)]
			env.Score = max(env.Score, h.Score)
			slots--
			continue
		}
		ch, ok := chunks[h.ChunkID]
		if !ok {
			continue
		}

		env, err := buildChunkEnvelope(ch, items, mode)
		if err != nil {
			// Missing constituent — store invariant violation; skip.
			continue
		}
		env.Score = h.Score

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
		// SR-5.2 admission (chunkify.go "# Admission (SR-5.2)"): keep only
		// the hit constituents that pass every active filter; suppress the
		// chunk when none do. The fallback above is deliberately decided
		// BEFORE filtering, on token matches alone, so a filter can never
		// promote a non-token-matching constituent into the matched list
		// (see the file header's "Filter admission" section).
		matched = passingConstituents(matched, items, req.Filter)
		if len(matched) == 0 {
			continue
		}
		env.MatchedConstituents = matched

		newEnvs = append(newEnvs, env)
		slots--
	}
	return newEnvs, slots, nil
}

// appendChunkSemanticHits adds direct KNN chunk hits to the envelope list
// using the provided pre-computed query vector (shared with the item semantic
// leg to satisfy the single-EmbedOne-per-query invariant, SR-9).
//
// MatchedConstituents is set to all constituents: a KNN hit on a chunk means
// the whole chunk's semantic content is relevant. That list is then narrowed
// to the constituents passing every active filter, and a chunk with none is
// suppressed (SR-5.2 admission, see the file header and chunkify.go). With
// no filter dimension active every constituent passes.
//
// cf is the constituent restriction from chunkConstituentFilter (nil when
// none of --author, --poster or a --filter pair is active and the decision is
// open). It narrows the KNN candidate set, so the top-k is taken over
// admissible chunks only.
//
// restr, the converted visibility decision (SR-12.4 item 8), restricts the
// KNN candidate chunks (ListChunkIDs) on their own (source, scope) before
// the top-k, so the KNN depth counts visible chunks only and pages past
// the vector index's per-statement limit within them; every hydration
// read takes it too. A restricted-empty decision yields no candidates, so
// the leg returns before any vector read.
func appendChunkSemanticHits(
	ctx context.Context,
	s *store.Store,
	req QueryRequest,
	mode coretype.RetrievalMode,
	vec []float32,
	envs []coretype.Envelope,
	k int,
	cf *store.ConstituentFilter,
	restr store.ConversationRestriction,
) ([]coretype.Envelope, error) {
	// Resolve the KNN candidate chunk IDs before ranking, as the item
	// semantic leg resolves its candidate items: chunk-level source, scope
	// and time-span overlap, plus cf's per-constituent restriction when
	// set. The KNN ranks
	// only these candidates, so with cf set every returned chunk has a
	// passing constituent and admission below suppresses none; with
	// --after / --before alone it can (file header, "Depth caveat").
	lf := store.ListFilter{
		Source:        req.Filter.source,
		Scope:         req.Filter.scope,
		After:         req.Filter.after,
		Before:        req.Filter.before,
		Conversations: restr,
	}
	candidateChunkIDs, err := s.ListChunkIDs(ctx, lf, cf)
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

	existingChunks := existingChunkEnvelopes(envs)

	allChunkIDs := make([]int64, 0, len(knnHits))
	scoreByChunkID := make(map[int64]float64, len(knnHits))
	for _, h := range knnHits {
		scoreByChunkID[h.ChunkID] = h.Score
		allChunkIDs = append(allChunkIDs, h.ChunkID)
	}

	// Preliminary chunk-row fetch (constituent IDs only, no item reads):
	// used solely to compute newChunkIDs for dedup. Constituent
	// membership is write-once after chunk creation. Read under restr like
	// every other chunk read on the query path.
	allChunks, err := s.ChunksByIDsWithin(ctx, allChunkIDs, restr)
	if err != nil {
		return nil, fmt.Errorf("core.appendChunkSemanticHits: hydrate chunk rows: %w", err)
	}

	// MAX-merge scores for chunks already represented in envs, retaining
	// their metadata and avoiding duplicate constituent hydration.
	newChunkIDs := make([]int64, 0, len(allChunkIDs))
	for _, chunkID := range allChunkIDs {
		ch, ok := allChunks[chunkID]
		if !ok {
			continue
		}
		minID := smallestInt64(ch.ConstituentItemIDs)
		if env, exists := existingChunks[minID]; exists {
			env.Score = max(env.Score, scoreByChunkID[chunkID])
		} else {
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
	// not fetched (over-hydration fix). Annotations are hydrated in the
	// same snapshot only when pair predicates need them for admission.
	chunks, items, err := s.ReadDirectChunkSnapshot(ctx, newChunkIDs, req.Filter.HasPairs(), restr)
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
		// KNN hit: whole chunk is semantically relevant — every constituent
		// is a hit. SR-5.2 admission (chunkify.go "# Admission (SR-5.2)"):
		// keep only those passing every active filter; suppress the chunk
		// when none do.
		matched := passingConstituents(allConstituents(ch, items), items, req.Filter)
		if len(matched) == 0 {
			continue
		}
		env.MatchedConstituents = matched
		newEnvs = append(newEnvs, env)
	}

	if len(newEnvs) == 0 {
		return envs, nil
	}
	return append(envs, newEnvs...), nil
}

// existingChunkEnvelopes indexes chunk envelopes by smallest constituent
// ID so direct hits can MAX-merge scores into an already-folded chunk.
// Callers must finish using the pointers before appending to envs, since
// an append can reallocate its backing array.
//
// The smallest constituent ID is the stable, unique per-chunk key used
// throughout the pagination pipeline (smallestConstituentID in
// pagination_engine.go). The non-overlapping constituent policy (SR-1.3)
// guarantees two different chunks never share a smallest constituent ID.
func existingChunkEnvelopes(envs []coretype.Envelope) map[int64]*coretype.Envelope {
	byID := make(map[int64]*coretype.Envelope)
	for i := range envs {
		if !isChunkEnvelope(envs[i]) {
			continue
		}
		byID[smallestConstituentID(envs[i])] = &envs[i]
	}
	return byID
}

// mergeChunkScores combines scores on the same scale, preserving the
// existing envelope and its matched constituents when both paths hit it.
// New chunk envelopes retain the direct legs' admission and metadata.
func mergeChunkScores(envs, chunks []coretype.Envelope) []coretype.Envelope {
	existing := existingChunkEnvelopes(envs)
	var newEnvs []coretype.Envelope
	for _, ch := range chunks {
		if env, ok := existing[smallestConstituentID(ch)]; ok {
			env.Score = max(env.Score, ch.Score)
		} else {
			newEnvs = append(newEnvs, ch)
		}
	}
	return append(envs, newEnvs...)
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

// chunkAdmissionFiltered reports whether f has a dimension that SR-5.2
// chunk admission evaluates per constituent beyond what the chunk-level
// pre-filter already decides: --author, --poster (SR-9.1) or a --filter
// pair. Source and
// scope cannot fail a constituent (WriteChunk keeps a chunk's constituents
// in its source and scope), and time alone keeps the chunk-level span
// overlap (file header, "Depth caveat"). The visibility decision is not a
// dimension here: it never changes which constituents admission passes.
func chunkAdmissionFiltered(f Filter) bool {
	return f.author != "" || f.posterActive() || f.HasPairs()
}

// chunkConstituentFilter builds the SR-5.2 filter-first restriction both
// direct chunk legs push into their store call: only chunks with >= 1
// constituent passing every active filter on its own are candidates (file
// header, "Filter-first retrieval"). Under the open decision it returns
// nil — no restriction, so the store issues its unrestricted SQL — unless
// --author, --poster or a --filter pair is active; source and scope cannot fail a
// constituent, and time alone keeps the chunk-level span overlap.
//
// First-class dimensions (source, scope, after, before, author) and the
// poster filter's resolved set (as the store's author set) are evaluated
// per constituent in SQL. Pair predicates are evaluated only in
// Go (SR-1.6), so with pairs the restriction also carries the IDs of the
// items passing every filter. passingIDs is that population when the item
// semantic leg already resolved it (semantic and hybrid modes); when nil it
// is resolved here through the same filteredItems path.
//
// restr, the converted visibility decision (SR-12.4 item 7), rides on the
// filter's Items as the per-constituent conversation restriction, so it
// intersects with every other constituent predicate and with ItemIDs.
// Under a restricted decision a filter is returned even with no --author
// or pair active: it then carries the conversation restriction alone (no
// time predicate, so the time-only span-overlap behaviour is the same as
// under open). The legs also restrict the chunk rows themselves on their
// own (source, scope); the per-constituent check is the same decision
// applied to the constituents. With pairs, ItemIDs is never nil: an empty
// passing population (for example under a restricted-empty decision)
// yields a present, empty set, which admits no chunk, never "no filter".
func chunkConstituentFilter(ctx context.Context, s *store.Store, f Filter, restr store.ConversationRestriction, passingIDs []int64) (*store.ConstituentFilter, error) {
	if f.TrivialEmpty() {
		return nil, nil
	}
	if !chunkAdmissionFiltered(f) {
		if !restr.IsRestricted() {
			return nil, nil
		}
		return &store.ConstituentFilter{Items: store.ListFilter{Conversations: restr}}, nil
	}
	cf := &store.ConstituentFilter{Items: store.ListFilter{
		Source:        f.source,
		Scope:         f.scope,
		After:         f.after,
		Before:        f.before,
		Author:        f.author,
		Authors:       f.storeAuthors(),
		Conversations: restr,
	}}
	if !f.HasPairs() {
		return cf, nil
	}
	if passingIDs == nil {
		// filteredItems takes restr, so the resolved population is the
		// visible one, as passingIDs from the item semantic leg already is.
		items, err := filteredItems(ctx, s, f, restr)
		if err != nil {
			return nil, fmt.Errorf("core.chunkConstituentFilter: list items: %w", err)
		}
		passingIDs = make([]int64, 0, len(items))
		for _, it := range items {
			passingIDs = append(passingIDs, it.ID)
		}
	}
	if len(passingIDs) == 0 {
		// Present but empty: admits no chunk (store.ConstituentFilter,
		// "Empty ID set"). Normalised explicitly so a nil from any future
		// producer can never widen to "no ID predicate".
		passingIDs = []int64{}
	}
	cf.ItemIDs = passingIDs
	return cf, nil
}

// passingConstituents is the SR-5.2 admission step shared by both direct
// chunk legs (chunkify.go "# Admission (SR-5.2)"). It returns the subset of
// hits whose item passes EVERY active filter dimension on that one item
// (Filter.admitsItem), preserving the input's constituent order. An empty
// result means the chunk has zero passing constituents and the caller must
// suppress it. items must carry Annotations when f.HasPairs().
func passingConstituents(hits []coretype.Constituent, items map[int64]coretype.Item, f Filter) []coretype.Constituent {
	passing := make([]coretype.Constituent, 0, len(hits))
	for _, c := range hits {
		it, ok := items[c.ItemID]
		if !ok || !f.admitsItem(it) {
			continue
		}
		passing = append(passing, c)
	}
	return passing
}
