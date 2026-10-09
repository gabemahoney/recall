package core

// Chunk-vs-constituent envelope dedup (SR-5.4, E7 Task 3). Pure
// function over the scored, post-decay, pre-pagination envelope list.
//
// # Contract
//
// For each chunk envelope in the input, remove any singleton envelope
// whose item ID is one of that chunk's constituents. When a chunk and
// its constituent both scored into the candidate set, exactly ONE
// survives: the higher-scoring of the pair. On an exact score tie the
// CHUNK is kept — chunks carry richer context (multi-item span, later
// a topic summary) and losing them on a tie would systematically
// starve the wider-context envelope shape.
//
// Stable across pages: this stage runs inside Query — which is called
// once per page by the pagination engine (see pagination_engine.go's
// QueryPage) — so every page sees the same deduped list before the
// slice. E5's cursor / keyset logic is unaffected: the paginator
// simply receives a shorter list. Keyset positions are computed from
// envelopes (positionFrom / smallestConstituentID) and each chunk
// envelope carries a stable smallest-constituent ID, so per-mode
// keyset ordering interacts sanely with the shorter, deduped list.
//
// # Determinism / stability
//
// Survivor relative order is preserved (stable): a survivor's index in
// the output equals its index in the input minus the count of dropped
// entries at strictly-smaller indices. No sort, no reshuffling, no
// store access, no reliance on wall-clock or map iteration order.
//
// # Pipeline placement
//
// Called by Query immediately AFTER the SR-5.3 recency-decay stage
// (applyRecencyDecay) and strictly BEFORE the pagination engine slices
// (QueryPage in pagination_engine.go slices the list Query returns, so
// placing dedup at the tail of Query satisfies "before slicing"). Dedup
// operates on POST-decay final scores so the "higher score wins" rule
// respects the bias.
//
// Browse never invokes dedup: the browse contract is "always
// synthesize singletons, never chunks" (browseEnvelope's doc), so
// there is no chunk envelope for a browse-mode result to be deduped
// against.
//
// # Not called during chunk envelope construction
//
// Dedup runs after the chunkify fold (foldItemHits) has folded hits
// into chunk envelopes. That means a hit that got folded into a chunk
// envelope no longer appears as its own singleton in the input — so dedup here
// is exclusively about cross-envelope pairs (a chunk envelope from
// hit A vs. a separate singleton for constituent B of the same chunk,
// where B was not itself in the ranked hit list this query). That
// case is unreachable today (a constituent of a chunk cannot surface
// as a singleton unless it was in the hit list, and if it was in the
// hit list it would have been folded into the chunk envelope) — the
// dedup stage is nonetheless kept as a defence-in-depth so a future
// refactor that reintroduces cross-shape hit routing inherits SR-5.4
// by contract rather than by accident.

import (
	"github.com/gabemahoney/recall/internal/coretype"
)

// dedupChunkVsConstituent removes any singleton envelope whose item ID
// is a constituent of a chunk envelope that also appears in the list.
// On the chunk-vs-constituent pair, the higher-scoring of the two
// survives; on an exact tie the chunk wins.
//
// Returns a new slice with the survivors in their input order (stable).
// The input slice is not mutated so callers can safely diff before/
// after or reuse the input for logging.
func dedupChunkVsConstituent(envs []coretype.Envelope) []coretype.Envelope {
	if len(envs) < 2 {
		// A one-element (or empty) list can never have a chunk/constituent
		// collision — return without allocating a fresh backing slice.
		return envs
	}

	// Pass 1: for every chunk envelope, index each of its constituent
	// item IDs → the chunk envelope's index in envs and its score. When
	// two chunks share a constituent (allowed in principle even if the
	// tier-1 chunker's non-overlap policy makes it not-in-practice), the
	// HIGHER-scoring chunk claims the tiebreak — we keep the mapping to
	// the highest-scoring chunk covering that constituent, so a singleton
	// dedup decision compares against the strongest chunk in play.
	type chunkClaim struct {
		envIdx int
		score  float64
	}
	claimedBy := map[int64]chunkClaim{}
	for i, e := range envs {
		if !isChunkEnvelope(e) {
			continue
		}
		for _, c := range e.Constituents {
			cur, exists := claimedBy[c.ItemID]
			if !exists || e.Score > cur.score {
				claimedBy[c.ItemID] = chunkClaim{envIdx: i, score: e.Score}
			}
		}
	}
	if len(claimedBy) == 0 {
		// No chunk envelopes present — nothing can be deduped.
		return envs
	}

	// Pass 2: decide which envelopes survive.
	//
	//   - Chunk envelope: survives unless a HIGHER-scoring singleton
	//     covers one of its constituents (tie goes to the chunk, per
	//     the contract).
	//   - Singleton envelope: survives unless its item ID is claimed by
	//     a chunk with score >= the singleton's score (tie goes to the
	//     chunk).
	//
	// The chunk-loses-to-singleton decision needs a second index: for
	// each chunk envelope, is there a singleton for one of its
	// constituents with strictly higher score? Build it upfront so the
	// survival loop is O(len(envs)).
	singletonScore := map[int64]float64{}
	singletonPresent := map[int64]bool{}
	for _, e := range envs {
		if isChunkEnvelope(e) {
			continue
		}
		if len(e.Constituents) == 0 {
			continue
		}
		id := e.Constituents[0].ItemID
		// Multiple singletons for one item cannot occur under normal
		// dispatch, but if they did we keep the max score so the chunk
		// comparison remains monotone.
		if cur, ok := singletonScore[id]; !ok || e.Score > cur {
			singletonScore[id] = e.Score
		}
		singletonPresent[id] = true
	}

	survivors := make([]coretype.Envelope, 0, len(envs))
	for _, e := range envs {
		if isChunkEnvelope(e) {
			drop := false
			for _, c := range e.Constituents {
				sScore, ok := singletonScore[c.ItemID]
				if !ok {
					continue
				}
				if sScore > e.Score {
					// Strictly-higher singleton beats the chunk — chunk
					// dropped. (Equal-score keeps the chunk per contract.)
					drop = true
					break
				}
			}
			if drop {
				continue
			}
			survivors = append(survivors, e)
			continue
		}
		// Singleton branch.
		if len(e.Constituents) == 0 {
			survivors = append(survivors, e)
			continue
		}
		id := e.Constituents[0].ItemID
		claim, claimed := claimedBy[id]
		if !claimed {
			survivors = append(survivors, e)
			continue
		}
		// A chunk covers this singleton's item. Higher score wins;
		// chunk wins on tie.
		if e.Score > claim.score {
			survivors = append(survivors, e)
			continue
		}
		// Chunk >= singleton: singleton dropped.
	}
	return survivors
}

// isChunkEnvelope returns true if e is a multi-item chunk envelope
// (SR-5.5). The wire-visible signal is the TimestampRange field: the
// canonical envelope constructor (buildChunkEnvelope in chunkify.go)
// sets it exactly when the envelope wraps a chunks row, and singleton
// synthesis (singleton in envelope.go) leaves it nil. Reading that
// field is O(1) and does not depend on Constituents length — which
// matters because a defensively-shaped envelope could in principle
// have zero or one constituent without being a chunk.
func isChunkEnvelope(e coretype.Envelope) bool {
	return e.TimestampRange != nil
}
