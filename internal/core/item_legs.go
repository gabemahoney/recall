package core

// Item-leg depth on a chunked store.
//
// The paginated pipeline delivers envelopes, and its budget (max_total) and
// has-more probe (the +1) count envelopes. The item legs rank items, and
// the chunkify fold (foldItemHits) folds every hit that belongs to a chunk
// into that chunk's one envelope. So maxTotal+1 ranked items can fold into
// fewer than maxTotal+1 envelopes: the probe slot, and then delivery
// slots, are spent on constituents of a chunk already present, while
// matching items ranked below the cut are never seen. The chain under-delivers and reports
// more_beyond_budget false with results remaining.
//
// foldItemHits therefore counts the depth in envelopes. It ranks the legs
// at the base depth (maxTotal+1, saturating at math.MaxInt) and folds the
// hits. When the fold is short of maxTotal+1 envelopes and the legs have
// more to give, it re-ranks at doubling depths until the fold reaches
// maxTotal+1 envelopes or the legs are exhausted, then cuts back to the
// SMALLEST depth whose fold reaches maxTotal+1 envelopes. The item-leg
// depth is thus:
//
//	the smallest depth >= maxTotal+1 whose hits fold into at least
//	maxTotal+1 envelopes, or the legs' whole population.
//
// It is a pure function of the cursor-frozen normalized query and the store,
// and is independent of the doubling schedule (up to the KNN's tie handling
// at the cut), so every page of a chain ranks at the same depth and sees the
// same total order. Where the base depth already folds into
// maxTotal+1 envelopes (any store without chunks, or a ranking whose head is
// not crowded by constituents) it is the base depth and nothing changes.
// Hybrid deepens both legs together, so its depth stays uniform; its fused
// order depends on that depth, as it always has on maxTotal.
//
// The direct chunk legs then add their chunk hits on top (Query,
// query_chunk.go). So the list the pagination engine slices holds at least
// maxTotal+1 envelopes whenever the matching population does (up to the
// chunk legs' --after/--before depth caveat). For the head-stable modes
// (lexical, semantic), and before recency decay, no item-derived envelope
// it leaves out could rank among the first maxTotal+1: each of the fold's
// maxTotal+1 envelopes scores at least as high. That does not hold for
// hybrid, whose RRF fused scores change with depth (an item left below
// the depth could fuse higher at a deeper one), nor under
// --half-life-days, where applyRecencyDecay re-scores the list after the
// fold. Deepening changes neither limitation.
//
// # Cost
//
// When the base depth folds into maxTotal+1 envelopes there is one
// ranking, as before; on a chunked corpus a crowded head makes deepening
// routine rather than rare. Deepening re-ranks the legs from state
// resolved once per query: the semantic leg reuses its one query
// embedding and its candidate list, so each extra ranking is one KNN
// over the visible candidates; the lexical leg issues one FTS statement, or
// none on the pairs path, whose full ranked fetch is reused. Each ranking
// also takes one chunkify snapshot read. The depth doubles, so a query takes
// about 1 + log2(population / (maxTotal+1)) rankings at most, and when the
// fold reaches maxTotal+1 envelopes the deepest ranking asked for less than
// twice the depth finally used. The cut-back reads nothing: each leg's
// order is head-stable, so a shallower ranking is served from the legs'
// caches. For a single leg it is a prefix of the deepest ranking; hybrid
// re-fuses the legs' shallower prefixes, and RRF order changes with depth,
// so its shallower fused list is a subset of the deeper one, not a prefix.
// Correctness needs only the subset: the deepest ranking's chunkify
// snapshot covers every shallower hit, so a shallower ranking is counted
// and folded against it, and fold counts only grow with depth.
//
// Single-shot Query uses the same envelope-counted depth with k as its
// target, and caps the final envelope list after the direct chunk legs.

import (
	"context"
	"math"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// itemLegs is a ranked mode's item retrieval for one query: lexicalLeg,
// semanticLeg or hybridLegs. Per-query work (the candidate population, the
// one query embedding) is done once when the legs are built; rank may then
// be called at any depth.
type itemLegs interface {
	// rank returns the top depth item hits as singleton envelopes in the
	// mode's ranking order (for hybrid, the fused union of both legs at
	// that depth), and whether they are every hit: no deeper rank can
	// return more. A depth no deeper than an earlier call's returns a
	// subset of that call's hits without reading the store: a prefix of
	// its ranking for a single leg, whose order is head-stable, but not
	// for hybrid, whose re-fused RRF order changes with depth. Callers
	// rely only on the subset (foldItemHits counts and folds a shallower
	// ranking against a deeper one's chunkify snapshot).
	rank(ctx context.Context, s *store.Store, depth int) (hits []coretype.Envelope, all bool, err error)
}

// newItemLegs builds the item legs for a ranked mode and returns the
// ranking depth to start from: the paginated retrieval limit, or the
// validated request k on the single-shot path. vec and candIDs are the
// semantic leg's query embedding and filtered candidate population, for
// the direct chunk legs (nil in lexical mode). The embedder check and the
// k bound check run before any store read or embed call.
func newItemLegs(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest, restr store.ConversationRestriction, mode coretype.RetrievalMode, retrievalLimit int) (legs itemLegs, depth int, vec []float32, candIDs []int64, err error) {
	// Semantic and hybrid need an embedder: both refuse with the SAME
	// sentinel (ErrEmbedderNotConfigured), so unit tests that omit the
	// option get a legible error rather than a nil-pointer panic, before
	// the k check and before either leg reads anything.
	if mode != coretype.RetrievalModeLexical && emb == nil {
		return nil, 0, nil, nil, ErrEmbedderNotConfigured
	}
	depth, err = validateK(req.K)
	if err != nil {
		return nil, 0, nil, nil, err
	}
	if retrievalLimit > 0 {
		depth = retrievalLimit
	}
	switch mode {
	case coretype.RetrievalModeLexical:
		return newLexicalLeg(req, restr, false), depth, nil, nil, nil
	case coretype.RetrievalModeSemantic:
		sem, err := newSemanticLeg(ctx, s, emb, req, restr)
		if err != nil {
			return nil, 0, nil, nil, err
		}
		return sem, depth, sem.vec, sem.candIDs, nil
	case coretype.RetrievalModeHybrid:
		hyb, err := newHybridLegs(ctx, s, emb, req, restr)
		if err != nil {
			return nil, 0, nil, nil, err
		}
		return hyb, depth, hyb.sem.vec, hyb.sem.candIDs, nil
	default:
		// resolveMode already validated the enum; this is unreachable.
		return nil, 0, nil, nil, &UnknownModeError{Mode: mode}
	}
}

// foldItemHits ranks legs and folds the hits into chunk envelopes (the
// chunkify fold: readChunkifySnapshot, then chunkifySnapshot.fold,
// chunkify.go), deepening the ranking until the fold holds want
// envelopes (file header). want is the paginated retrieval limit or
// single-shot k; zero disables deepening.
func foldItemHits(ctx context.Context, s *store.Store, legs itemLegs, mode coretype.RetrievalMode, req QueryRequest, restr store.ConversationRestriction, depth, want int) ([]coretype.Envelope, error) {
	hits, all, err := legs.rank(ctx, s, depth)
	if err != nil {
		return nil, err
	}
	snap, err := readChunkifySnapshot(ctx, s, hits, req.Filter.HasPairs(), restr)
	if err != nil {
		return nil, err
	}
	folded := snap.foldedCount(hits)
	if all || folded >= want {
		return snap.fold(hits, mode, req)
	}

	// Deepen. short is the deepest depth known to fold into fewer than
	// want envelopes.
	short := depth
	for !all && folded < want && depth < math.MaxInt {
		short = depth
		depth = doubledDepth(depth)
		if hits, all, err = legs.rank(ctx, s, depth); err != nil {
			return nil, err
		}
		if snap, err = readChunkifySnapshot(ctx, s, hits, req.Filter.HasPairs(), restr); err != nil {
			return nil, err
		}
		folded = snap.foldedCount(hits)
	}

	if folded >= want {
		// Cut back to the smallest depth in (short, depth] whose hits
		// still fold into want envelopes. Fold counts only grow with
		// depth, so a binary search finds it. Each probe ranks from the
		// legs' caches and counts against the deepest snapshot, which
		// covers every shallower hit, so the search reads nothing; the
		// cut-back hits fold from that same snapshot (one
		// consistent read).
		lo, hi := short, depth
		for hi-lo > 1 {
			mid := lo + (hi-lo)/2
			probe, _, err := legs.rank(ctx, s, mid)
			if err != nil {
				return nil, err
			}
			if snap.foldedCount(probe) >= want {
				hi = mid
			} else {
				lo = mid
			}
		}
		if hits, _, err = legs.rank(ctx, s, hi); err != nil {
			return nil, err
		}
	}
	// Otherwise the legs ran out first, and hits are their whole
	// population.
	return snap.fold(hits, mode, req)
}

// doubledDepth is the next deepening depth, saturating at math.MaxInt.
func doubledDepth(depth int) int {
	if depth > math.MaxInt/2 {
		return math.MaxInt
	}
	return 2 * depth
}
