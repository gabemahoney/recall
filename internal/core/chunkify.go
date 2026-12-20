package core

// Envelope construction stage. This
// file grafts chunk-shaped envelopes onto the ranked/scored hit stream
// produced by the retrieval legs. Query runs it through the chunkify fold
// (foldItemHits, item_legs.go) for every ranked mode (lexical, semantic,
// hybrid) — browse is bypassed because
// the browse contract is "always synthesize singletons, never chunks"
// (see query.go's browse branch and browseEnvelope's doc).
//
// # Contract
//
// This stage brings chunks into the candidate set ONLY via item-hit →
// containing-chunk mapping; it runs no chunk-KNN or chunk-FTS of its
// own. Direct chunk candidacy is a separate step (query_chunk.go)
// that Query runs after this stage, deduplicating against the chunk
// envelopes folded here. What arrives here is a list of scored singleton
// envelopes. What leaves is a list of envelopes where every item that
// belongs to a chunk has been folded into that chunk's envelope, and
// every other item passes through unchanged.
//
// # Score aggregation
//
// A chunk envelope's Score is the MAXIMUM of its scored constituents'
// scores. Rationale (documented so an operator debugging a surprise
// rank can trace the choice back to a design decision, not an
// implementation accident):
//
//   - MAX preserves the "strongest match wins" intuition — if one
//     constituent is a near-perfect hit and the others are weak, the
//     chunk should surface where the strong match would have.
//   - MAX is monotone: adding a weakly-scored constituent to a chunk
//     never demotes it. Sum/avg would change chunk rank whenever a
//     tangentially-relevant sibling is also a hit; MAX doesn't.
//   - MAX is deterministic and cheap. Any tie among constituents
//     yields the same chunk score; there is no float ordering artifact
//     inside the aggregation.
//
// # Admission
//
// A chunk envelope is emitted iff >= 1 constituent passed all active
// filters. "Passed all filters" means "was in the input ranked list",
// because the ranking pipeline pre-filters the candidate population
// (see filter.go's matchesItem call sites in browseQuery, lexicalLeg,
// semanticLeg). Non-hit constituents did NOT necessarily pass the
// filters — they may have been below the time-range window, or on a
// different author — so they surface as text inside the chunk envelope
// but MUST NOT appear in MatchedConstituents. That list is exactly the
// passing item IDs in constituent order.
//
// A chunk with zero passing constituents is fully suppressed. On this
// fold path that case cannot arise (a chunk is only reachable via a hit,
// and a hit is by construction passing), but the invariant is stated
// so a future refactor that reintroduces chunk-side candidacy inherits
// the invariant by contract rather than by accident. The direct chunk legs in
// query_chunk.go are such candidacy: their hits are chunks, not
// pre-filtered items, so they evaluate "passed all active filters" per
// constituent (passingConstituents / Filter.admitsItem) under this rule.
//
// # Time-range behaviour
//
// A chunk is admitted when ANY constituent falls inside an --after /
// --before window. The envelope may therefore contain constituent text
// whose timestamp is OUTSIDE the range: the ranked hit brought the
// chunk in, and the other constituents come along for context. The
// envelope's TimestampRange spans all constituents, not just the
// in-window ones.
//
// # Snapshot reads
//
// Each ranking/snapshot attempt makes one batched chunk lookup through
// store.ReadChunkifySnapshot. Chunk membership scans chunk rows;
// constituent hydration reads items by ID. Lookup, hydration and optional
// annotations share one read snapshot under the visibility restriction.
// The fold adds no FTS5 or vec0 ranking. foldItemHits may repeat the
// snapshot read as ranking depth increases (item_legs.go, Cost).

import (
	"context"
	"fmt"
	"sort"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// chunkifySnapshot is what the chunkify fold (foldItemHits) folds from:
// one store.ReadChunkifySnapshot read of the chunk holding each hit,
// mapped from EVERY constituent of those chunks, and those chunks'
// constituent items. A snapshot read for some hits also folds any subset
// of them: foldItemHits folds a shallower ranking's hits from the deepest
// ranking's snapshot, since a shallower ranking's hits are a subset of a
// deeper one's (a prefix for a single leg; not for hybrid, whose RRF
// order changes with depth).
type chunkifySnapshot struct {
	chunkForItem map[int64]*coretype.Chunk
	items        map[int64]coretype.Item
}

// readChunkifySnapshot reads the chunkify snapshot for the hits in envs,
// under restr.
//
// restr is the converted visibility decision. It is
// applied inside the snapshot read, so no chunk row (text, topic summary,
// constituent list) and no hydrated constituent from an invisible
// conversation reaches the fold. The hits arriving here already come from
// visible-only item legs, and a chunk shares its constituents'
// conversation, so under a correct store the restriction removes nothing
// the fold would otherwise use; it is applied regardless, so visibility
// never rests on that invariant alone.
func readChunkifySnapshot(ctx context.Context, s *store.Store, envs []coretype.Envelope, withAnnotations bool, restr store.ConversationRestriction) (chunkifySnapshot, error) {
	if len(envs) == 0 {
		return chunkifySnapshot{}, nil
	}

	// Collect the hit item IDs so we can ask the store which of them
	// belong to a chunk. Singletons carry exactly one constituent (the
	// item itself) — that invariant is enforced by every dispatcher
	// (browseEnvelope / lexicalEnvelope / semanticEnvelope route through
	// singleton() in envelope.go).
	//
	// Chunk envelopes (isChunkEnvelope true) are already folded — they
	// arrived from the direct chunk retrieval leg. Skip them so we don't
	// attempt to re-fold them into another chunk envelope.
	hitIDs := make([]int64, 0, len(envs))
	for _, e := range envs {
		if isChunkEnvelope(e) {
			// Defense-in-depth: if a future call-order change causes
			// direct chunk envelopes to arrive here before the append
			// legs run, skip them so they are not re-folded. In the
			// current call order (query.go runs chunkify first, then
			// appends direct chunks) this branch is not reached.
			continue
		}
		if len(e.Constituents) == 0 {
			// Defense-in-depth: a malformed leg output shouldn't blow up
			// the pipeline. Skip and let the entry pass through unmodified
			// at the end.
			continue
		}
		hitIDs = append(hitIDs, e.Constituents[0].ItemID)
	}

	// The chunk-for-item lookup and the constituent
	// hydration MUST share ONE WAL read snapshot. A sequential
	// ChunksForItems + ItemsByIDs pair opens its own snapshot per call,
	// so a PropagateEdit / PropagateDelete tx committing between them
	// yields a spliced view: a chunk row from the pre-commit snapshot
	// referencing an item row that the post-commit snapshot no longer
	// has — the "chunk N constituent M missing from hydration set"
	// invariant violation. store.ReadChunkifySnapshot wraps both reads
	// in one BEGIN DEFERRED read-only tx; under WAL that snapshot is
	// stable across both reads and does not block concurrent writers
	// (query and propagation goroutines run in parallel without lock
	// contention). This is where the "internally consistent
	// pre- or post-change state, never a mix" guarantee is enforced on
	// the query path.
	chunkForItem, items, err := s.ReadChunkifySnapshot(ctx, hitIDs, withAnnotations, restr)
	if err != nil {
		return chunkifySnapshot{}, fmt.Errorf("core.readChunkifySnapshot: snapshot read: %w", err)
	}
	return chunkifySnapshot{chunkForItem: chunkForItem, items: items}, nil
}

// foldedCount is the number of envelopes fold makes of the item hits in
// envs: one per chunk they touch, one per other hit.
func (snap chunkifySnapshot) foldedCount(envs []coretype.Envelope) int {
	chunks := map[int64]struct{}{}
	n := 0
	for _, e := range envs {
		if len(e.Constituents) > 0 {
			if ch, ok := snap.chunkForItem[e.Constituents[0].ItemID]; ok {
				chunks[ch.ID] = struct{}{}
				continue
			}
		}
		n++
	}
	return n + len(chunks)
}

// fold folds the ranked singleton stream envs into chunk envelopes where
// an item belongs to a chunk, and passes non-chunked items through
// unchanged. snap must have been read (readChunkifySnapshot) for envs or
// for a superset of their hits. Order-preserving: the returned slice's
// order mirrors the input order under the rule "each output envelope
// appears at the position of the FIRST hit that contributed to it".
// Ranking stability across ties is inherited from the input.
//
// The mode argument threads through to every produced envelope's Mode
// field; a hybrid input yields hybrid chunk envelopes, a semantic input
// yields semantic chunk envelopes, and so on. Score aggregation is MAX
// across scored constituents (see file header).
func (snap chunkifySnapshot) fold(envs []coretype.Envelope, mode coretype.RetrievalMode, req QueryRequest) ([]coretype.Envelope, error) {
	chunkForItem, items := snap.chunkForItem, snap.items
	if len(chunkForItem) == 0 {
		// No hit belongs to a chunk — the ranked stream is already the
		// desired singleton list. Return the input untouched so the
		// common (no-chunks-in-store or no-chunk-hit) case pays zero
		// downstream cost.
		return envs, nil
	}

	// Assembly bookkeeping: touchedChunks lets the MatchedConstituents
	// finalisation below iterate the chunk-order constituent list once
	// per touched chunk. Every constituent ID observed here comes from
	// the same snapshot as its item hydration, so the missing-item
	// check in buildChunkEnvelope only fires on a genuine store
	// invariant violation (never on a propagation-window race).
	touchedChunks := map[int64]*coretype.Chunk{}
	for _, c := range chunkForItem {
		if _, seen := touchedChunks[c.ID]; seen {
			continue
		}
		touchedChunks[c.ID] = c
	}

	// Assembly. Walk the input in order; for each envelope decide
	// whether it belongs to a chunk. If yes, either fold it into the
	// existing chunk envelope (which was created at the first hit for
	// that chunk) or create the chunk envelope now. If no, pass the
	// singleton through.
	type chunkAcc struct {
		outIdx   int     // index in out[] where this chunk envelope lives
		hitIDs   []int64 // item IDs of hits that touched this chunk (dedup + matched-list)
		maxScore float64 // running MAX across contributing hits
		hasScore bool    // guards the first-hit initialisation of maxScore
	}
	byChunk := map[int64]*chunkAcc{}
	out := make([]coretype.Envelope, 0, len(envs))
	for _, e := range envs {
		if isChunkEnvelope(e) {
			// Already a chunk envelope from direct chunk retrieval.
			// Register it in byChunk via any constituent that appears in
			// chunkForItem, so constituent singletons arriving later in
			// the loop fold into this envelope (MAX score) rather than
			// creating a duplicate.
			outIdx := len(out)
			out = append(out, e)
			// Find the chunk DB ID through any constituent.
			for _, c := range e.Constituents {
				if ch, ok := chunkForItem[c.ItemID]; ok {
					if _, already := byChunk[ch.ID]; !already {
						existingHitIDs := make([]int64, 0, len(e.MatchedConstituents))
						for _, mc := range e.MatchedConstituents {
							existingHitIDs = append(existingHitIDs, mc.ItemID)
						}
						byChunk[ch.ID] = &chunkAcc{
							outIdx:   outIdx,
							hitIDs:   existingHitIDs,
							maxScore: e.Score,
							hasScore: true,
						}
					}
					break // one matching constituent is enough
				}
			}
			continue
		}
		if len(e.Constituents) == 0 {
			out = append(out, e)
			continue
		}
		itemID := e.Constituents[0].ItemID
		ch, ok := chunkForItem[itemID]
		if !ok {
			// Non-chunked item: pass the singleton through unchanged so
			// its wire shape stays byte-identical to an unfolded singleton.
			out = append(out, e)
			continue
		}
		if acc, exists := byChunk[ch.ID]; exists {
			// Second (or later) hit of the same chunk: fold — the
			// envelope was already emitted at the first hit's position,
			// which preserves the input ordering rule (see fold's doc).
			// MAX over scored constituents.
			if e.Score > acc.maxScore {
				acc.maxScore = e.Score
				out[acc.outIdx].Score = acc.maxScore
			}
			if !containsInt64(acc.hitIDs, itemID) {
				acc.hitIDs = append(acc.hitIDs, itemID)
			}
			continue
		}
		env, admitErr := buildChunkEnvelope(ch, items, mode, req)
		if admitErr != nil {
			return nil, admitErr
		}
		// Seed with THIS hit's score; the MAX aggregation runs against
		// subsequent hits in the fold branch above.
		env.Score = e.Score
		acc := &chunkAcc{
			outIdx:   len(out),
			hitIDs:   []int64{itemID},
			maxScore: e.Score,
			hasScore: true,
		}
		byChunk[ch.ID] = acc
		out = append(out, env)
	}

	// Fill in MatchedConstituents from the accumulated hit IDs per
	// chunk. The list is in CONSTITUENT ORDER (not hit-arrival order),
	// so an operator reading the wire should see the passing
	// items in the same order they appear in the chunk itself.
	for chunkID, acc := range byChunk {
		ch := touchedChunks[chunkID]
		matched := make([]coretype.Constituent, 0, len(acc.hitIDs))
		for _, cid := range ch.ConstituentItemIDs {
			if !containsInt64(acc.hitIDs, cid) {
				continue
			}
			it := items[cid]
			matched = append(matched, itemConstituent(it))
		}
		out[acc.outIdx].MatchedConstituents = matched
	}

	return out, nil
}

// buildChunkEnvelope assembles a chunk envelope from the store's chunk
// row, hydrating each constituent from items. Fields other than Score
// and MatchedConstituents are set here; those two are set by the
// caller (score is folded across contributing hits, matched list is
// finalised after all hits are seen).
//
// Field values:
//   - Text: the chunk's derived aggregate (chunks.chunk_text), excerpted
//     from constituent bodies when over the query text limit. The summary
//     worker separately populates TopicSummary.
//   - Constituents: every item in ch.ConstituentItemIDs in the stored
//     order. A constituent whose item row is unexpectedly
//     missing from the hydration map yields an error rather than a
//     silent hole — the chunk write path forbids dangling constituents,
//     so this is an invariant violation worth surfacing.
//   - Timestamp: TSEnd, the LATEST constituent timestamp. Matches
//     newest-constituent semantics used by decay and by browse-style
//     keyset ordering (see coretype.Envelope doc).
//   - TimestampRange: {TSStart, TSEnd}. Populated as a pointer so its
//     presence is the wire signal for "this is a chunk envelope".
//   - TopicSummary: the stored summary, empty until the summary worker runs.
//   - Author: dropped (empty). A chunk has no canonical single author;
//     leaving it empty avoids picking an ordering and serializes as absent
//     under `omitempty`.
func buildChunkEnvelope(ch *coretype.Chunk, items map[int64]coretype.Item, mode coretype.RetrievalMode, req QueryRequest) (coretype.Envelope, error) {
	constituents := make([]coretype.Constituent, 0, len(ch.ConstituentItemIDs))
	for _, cid := range ch.ConstituentItemIDs {
		it, ok := items[cid]
		if !ok {
			return coretype.Envelope{}, fmt.Errorf(
				"core.buildChunkEnvelope: chunk %d constituent %d missing from hydration set (store invariant violation)",
				ch.ID, cid,
			)
		}
		constituents = append(constituents, itemConstituent(it))
	}
	tsRange := &coretype.TimestampRange{
		Start: ch.TSStart,
		End:   ch.TSEnd,
	}
	env := coretype.Envelope{
		Source:         ch.Source,
		Scope:          ch.Scope,
		Text:           ch.ChunkText,
		Constituents:   constituents,
		Timestamp:      ch.TSEnd,
		TimestampRange: tsRange,
		// TopicSummary is the one-line summary. Empty until the
		// SummaryWorker has drained the chunk's pending_summary
		// row; `omitempty` on Envelope keeps it off the wire in that
		// interim state. Singletons never reach this constructor.
		// ZERO LLM involvement here — this is a pure pass-through of
		// the value the store read from chunks.topic_summary.
		TopicSummary:        ch.TopicSummary,
		Mode:                mode,
		MatchedConstituents: nil, // filled in by caller after all hits are seen
	}
	if len(constituents) > 0 {
		env.ConversationName = constituents[0].ConversationName
		env.ConversationKind = constituents[0].ConversationKind
		for _, c := range constituents[1:] {
			if c.ConversationName != env.ConversationName || c.ConversationKind != env.ConversationKind {
				// Agreement is on the pair, including an unknown name. Never
				// label a mixed snapshot with just one constituent's values.
				env.ConversationName, env.ConversationKind = "", ""
				break
			}
		}
	}
	setExcerpt(&env, chunkExcerpt(ch, items, req, mode))
	return env, nil
}

// containsInt64 reports membership in a small unordered slice. O(n) is
// fine for accumulator lists that never exceed a chunk's constituent
// count (single-digit in practice).
func containsInt64(xs []int64, x int64) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// resortRankedEnvelopes re-establishes per-mode ordering after the
// chunkify fold (foldItemHits) has folded singleton hits into chunk
// envelopes.
// Necessary because MAX aggregation may promote a chunk whose FIRST hit
// was mid-list (its final score equals the strongest constituent, not
// the first-hit constituent). Deterministic order:
//
//   - Score DESC.
//   - Mode-specific tiebreak: lexical/semantic use item-ID DESC (matches
//     internal/store/lexical.go's BM25 tiebreak and semantic.go's KNN
//     tiebreak); hybrid uses item-ID ASC (matches fusion.go's tiebreak).
//     The tiebreak reads off smallestConstituentID so chunk envelopes
//     (multi-constituent) participate under a single, stable key.
//
// Ordering must mirror the pinned per-mode total order so downstream
// pagination keyset compares (pagination_engine.go's atOrBefore) do not
// stall on an equal-score cluster.
//
// Browse never lands here — browse always returns singletons, so the
// chunkify fold (foldItemHits) is never invoked from the browse branch
// and the re-sort is unnecessary.
func resortRankedEnvelopes(envs []coretype.Envelope, mode coretype.RetrievalMode) {
	hybrid := mode == coretype.RetrievalModeHybrid
	sort.SliceStable(envs, func(i, j int) bool {
		if envs[i].Score != envs[j].Score {
			return envs[i].Score > envs[j].Score
		}
		ai := smallestConstituentID(envs[i])
		aj := smallestConstituentID(envs[j])
		if hybrid {
			return ai < aj
		}
		return ai > aj
	})
}
