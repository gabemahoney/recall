package core

// Unit-level pins for dedupChunkVsConstituent (SR-5.4). The chunkify
// fold (foldItemHits) folds every ranked constituent hit into its
// chunk envelope BEFORE dedup runs, so the "chunk vs its own
// constituent as a separate singleton in the same list" collision is
// unreachable through the shipped query pipeline today (see
// internal/core/dedup.go's doc-comment). The behavior is nonetheless
// a contract — a future refactor that reintroduces chunk-side
// candidacy must inherit SR-5.4 without a re-derivation — so this
// file drives dedupChunkVsConstituent directly with synthetic input
// envelopes and pins the "higher score survives; chunk on tie" rule
// in both directions.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
)

// mkChunkEnv builds a synthetic chunk envelope wrapping the given
// constituent item IDs (non-nil TimestampRange is the isChunkEnvelope
// wire signal; the times themselves are inert for the dedup path).
func mkChunkEnv(constituentIDs []int64, score float64) coretype.Envelope {
	cs := make([]coretype.Constituent, 0, len(constituentIDs))
	for _, id := range constituentIDs {
		cs = append(cs, coretype.Constituent{ItemID: id})
	}
	return coretype.Envelope{
		Constituents:        cs,
		Score:               score,
		Mode:                coretype.RetrievalModeLexical,
		TimestampRange:      &coretype.TimestampRange{}, // non-nil ⇒ chunk envelope
		MatchedConstituents: cs,
	}
}

// mkSingletonEnv builds a synthetic singleton envelope for one item.
func mkSingletonEnv(itemID int64, score float64) coretype.Envelope {
	c := coretype.Constituent{ItemID: itemID}
	return coretype.Envelope{
		Constituents:        []coretype.Constituent{c},
		Score:               score,
		Mode:                coretype.RetrievalModeLexical,
		MatchedConstituents: []coretype.Constituent{c},
	}
}

// TestDedup_ChunkBeatsSingletonOnTie pins the SR-5.4 tiebreak: when a
// chunk envelope and one of its constituent singletons carry exactly
// the same score, the CHUNK survives and the singleton is dropped.
func TestDedup_ChunkBeatsSingletonOnTie(t *testing.T) {
	chunk := mkChunkEnv([]int64{100, 101, 102}, 1.5)
	single := mkSingletonEnv(101, 1.5) // equal score, one of chunk's constituents

	out := dedupChunkVsConstituent([]coretype.Envelope{chunk, single})
	if len(out) != 1 {
		t.Fatalf("survivors: got %d, want 1", len(out))
	}
	if out[0].TimestampRange == nil {
		t.Errorf("survivor is a singleton; chunk should win on tie")
	}
}

// TestDedup_HigherSingletonBeatsChunk: a singleton strictly outscoring
// the chunk covering it survives; the chunk is dropped.
func TestDedup_HigherSingletonBeatsChunk(t *testing.T) {
	chunk := mkChunkEnv([]int64{200, 201}, 0.5)
	single := mkSingletonEnv(200, 1.0)

	out := dedupChunkVsConstituent([]coretype.Envelope{chunk, single})
	if len(out) != 1 {
		t.Fatalf("survivors: got %d, want 1", len(out))
	}
	if out[0].TimestampRange != nil {
		t.Errorf("survivor is a chunk; higher-score singleton should have won")
	}
	if out[0].Constituents[0].ItemID != 200 {
		t.Errorf("survivor item ID = %d; want 200", out[0].Constituents[0].ItemID)
	}
}

// TestDedup_HigherChunkBeatsSingleton: a chunk strictly outscoring the
// singleton for one of its constituents survives; the singleton is
// dropped. Symmetric mirror of the higher-singleton case.
func TestDedup_HigherChunkBeatsSingleton(t *testing.T) {
	chunk := mkChunkEnv([]int64{300, 301}, 2.0)
	single := mkSingletonEnv(301, 0.5)

	out := dedupChunkVsConstituent([]coretype.Envelope{chunk, single})
	if len(out) != 1 {
		t.Fatalf("survivors: got %d, want 1", len(out))
	}
	if out[0].TimestampRange == nil {
		t.Errorf("survivor is a singleton; higher-score chunk should have won")
	}
}

// TestDedup_NoCollisionPassThrough: a chunk envelope and a singleton
// that share NO constituent ID both survive — the dedup stage does
// not touch envelopes it has no coverage relation for.
func TestDedup_NoCollisionPassThrough(t *testing.T) {
	chunk := mkChunkEnv([]int64{400, 401}, 1.0)
	single := mkSingletonEnv(500, 0.9)

	out := dedupChunkVsConstituent([]coretype.Envelope{chunk, single})
	if len(out) != 2 {
		t.Fatalf("survivors: got %d, want 2", len(out))
	}
}

// TestDedup_StableOrder: survivors preserve their INPUT ORDER; the
// stage is stable (documented in dedup.go's file header).
func TestDedup_StableOrder(t *testing.T) {
	a := mkSingletonEnv(1, 3.0)
	chunk := mkChunkEnv([]int64{2, 3}, 2.0)
	b := mkSingletonEnv(4, 1.0)
	// Add a colliding singleton after the chunk that will be dropped
	// (equal score → chunk wins), verifying survivors' original order
	// is preserved for the non-dropped envelopes.
	dropped := mkSingletonEnv(3, 2.0)

	out := dedupChunkVsConstituent([]coretype.Envelope{a, chunk, b, dropped})
	if len(out) != 3 {
		t.Fatalf("survivors: got %d, want 3", len(out))
	}
	if out[0].Constituents[0].ItemID != 1 ||
		out[1].TimestampRange == nil ||
		out[2].Constituents[0].ItemID != 4 {
		t.Errorf("survivor order not stable: got IDs [%d, chunk?=%v, %d]",
			out[0].Constituents[0].ItemID,
			out[1].TimestampRange != nil,
			out[2].Constituents[0].ItemID)
	}
}
