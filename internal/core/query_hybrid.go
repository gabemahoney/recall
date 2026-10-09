package core

// Hybrid query dispatch (SR-5.1 hybrid, SR-5.2 filter-first,
// SR-7.1 core-internal fusion). This is the wiring layer that composes
// the two existing retrieval legs (semanticLeg + lexicalLeg) and hands
// their ranked outputs to fuseRRF. All fusion logic lives in fusion.go —
// this file's job is dispatch discipline:
//
//  1. Require an embedder (hybrid's semantic leg needs one; without it
//     newItemLegs surfaces the same ErrEmbedderNotConfigured a bare
//     semantic query gets, before either leg reads anything).
//  2. Rank both legs at the depth Query hands in, which Query has
//     validated against the SR-5.1 k bounds (default 25, max 1000; the
//     max was raised 50 -> 1000 under b.h7s) or set to the paginated
//     retrieval limit.
//  3. Invoke both legs with the SAME QueryRequest. The shared
//     req.Filter is what enforces SR-5.2's "one pre-filtered candidate
//     population per query" contract: each leg resolves the filtered
//     population identically because it does so from the same filter
//     value. This file does NOT re-implement filter evaluation —
//     that would violate SR-1.6's "one shared evaluation site".
//  4. Fuse via fuseRRF (pure function) and cap at k AFTER fusion, per
//     SR-5.1's hybrid-k contract.
//
// # Empty-text short-circuit
//
// hasText()==false requests never reach this file: core.Query's
// resolveMode normalizes them to browse before the switch. The
// empty-text hybrid → browse case is thus handled upstream (verified
// by the mode_test TestMode_NoTextAllModesEquivBrowse pins).
//
// # SR-9 isolation
//
// hybridLegs inherits SR-9 by construction: the two legs are the SR-9
// compliance sites (query_semantic.go, query_lexical.go). This file adds
// no store call of its own and never touches pending_work, so nothing
// here can regress SR-9.

import (
	"context"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// hybridLegs is hybrid's item retrieval for one query: the semantic and
// the OR-token lexical leg, resolved once by newHybridLegs and ranked at
// any depth by rank (the itemLegs contract, item_legs.go). Query reaches
// it when resolveMode returns RetrievalModeHybrid; req.hasText() is
// guaranteed true by resolveMode (empty text is normalized to browse
// upstream, so this file never has to re-check).
//
// Leg-depth policy: rank runs BOTH legs at the same depth (uniform
// depth), fuseRRF merges their union, and the k cap (single-shot only)
// applies AFTER fusion. Single-shot calls rank once at the request's own
// k. Paginated calls rank at the cursor-frozen maxTotal+1 depth
// (saturating at math.MaxInt; see QueryPage), deepened uniformly when the
// fused hits fold into too few envelopes (foldItemHits; deep fusion — see
// SR-5.1's fusion-depth clarification). Each leg runs at that depth and
// the fusion output is the FULL fused pool (up to ~2x the depth across
// the union of the two legs) — the pagination engine slices from that
// pool. Because the depth is a pure function of the cursor-frozen
// normalized query, the fused total order is identical on every page
// (SR-5.4 page-invariance), even though RRF fused scores are
// leg-depth-sensitive. The known cost is RRF depth dilution: the
// conceptual-only trio member sits ~rank 14 on the seed corpus, so the
// SR-10.4 trio pin is top-20 rather than top-10.
//
// sem.vec, the query embedding produced by the semantic leg, is what
// Query passes to appendChunkSemanticHits so hybrid mode gets a chunk
// KNN leg without a second EmbedOne call (SR-9 single-embed invariant);
// sem.candIDs is the semantic leg's filtered candidate population, passed
// through unchanged for the direct chunk legs (see semanticLeg).
//
// restr (the converted visibility decision) is passed to both legs, so
// both rank the same visible population and fusion never sees an
// invisible item.
type hybridLegs struct {
	sem *semanticLeg
	lex *lexicalLeg
	// capAtK applies the single-shot hybrid-k contract: the fused list is
	// cut to the ranking depth k. Paginated hybrid keeps the full pool.
	capAtK bool
}

// newHybridLegs resolves both legs for req. capAtK is true on the
// single-shot path (Query without a retrieval limit).
func newHybridLegs(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest, restr store.ConversationRestriction, capAtK bool) (*hybridLegs, error) {
	// Both legs receive the SAME request. That is how SR-5.2's
	// "one pre-filtered candidate population per query" is enforced:
	// each leg resolves the filtered population identically because
	// it does so from an identical filter value. Do NOT hoist filter
	// evaluation here and pre-compute a candidate list — the legs
	// already handle their own store call shape (ListItems + KNN for
	// semantic; FTS5 + Go-side pair rejection for lexical) and
	// duplicating that would violate SR-1.6.
	//
	// The semantic leg makes this query's ONE EmbedOne call (SR-9
	// single-embed invariant) and an After>Before filter short-circuits
	// it without an embed; the lexical leg's rank short-circuits the
	// same way, so a trivial-empty hybrid touches neither leg's store
	// path nor the embedder.
	sem, err := newSemanticLeg(ctx, s, emb, req, restr)
	if err != nil {
		return nil, fmt.Errorf("core.newHybridLegs: semantic leg: %w", err)
	}
	// Hybrid's lexical leg uses OR-token semantics (anyToken=true)
	// rather than the AND semantics of pure `--mode lexical`.
	// Rationale: RRF (SR-5.1) expects each leg to produce a broad,
	// BM25-ranked recall population — an all-tokens-must-appear leg
	// zeroes out on typical multi-word natural-language hybrid queries
	// (PRD mixed-query criterion), which degenerates fusion to
	// semantic-only. E2's exact-token AND contract is preserved for pure
	// lexical mode. Decision recorded on t2.o7w.id.ot.
	return &hybridLegs{sem: sem, lex: newLexicalLeg(req, restr, true), capAtK: capAtK}, nil
}

// rank runs both legs at depth k and fuses them. The fused hits are
// every hit when both legs are.
func (h *hybridLegs) rank(ctx context.Context, s *store.Store, k int) ([]coretype.Envelope, bool, error) {
	semHits, semAll, err := h.sem.rank(ctx, s, k)
	if err != nil {
		return nil, false, fmt.Errorf("core.hybridLegs.rank: semantic leg: %w", err)
	}
	lexHits, lexAll, err := h.lex.rank(ctx, s, k)
	if err != nil {
		return nil, false, fmt.Errorf("core.hybridLegs.rank: lexical leg: %w", err)
	}

	// Pure fusion — no I/O, no side effects on inputs. Output is
	// deterministically ordered by fused score desc, ItemID asc.
	fused := fuseRRF(semHits, lexHits)

	// Apply k AFTER fusion, per SR-5.1's hybrid-k contract. Doing so
	// AFTER (rather than pre-capping each leg to k/2 or similar)
	// preserves the invariant that an item strongly favored by one
	// leg can still appear in the top-k even if the other leg missed
	// it entirely (the one-leg-only degeneration in the RRF formula).
	//
	// Paginated hybrid skips this final cap: the pagination engine
	// slices the fused pool page-by-page under the cursor-frozen k.
	// Capping here would truncate the pool to k items and starve every
	// page past the first, defeating pagination.
	if h.capAtK && len(fused) > k {
		fused = fused[:k]
	}
	return fused, semAll && lexAll, nil
}
