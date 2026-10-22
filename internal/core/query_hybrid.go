package core

// Hybrid query dispatch (hybrid, filter-first,
// core-internal fusion). This is the wiring layer that composes
// the two existing retrieval legs (semanticLeg + lexicalLeg) and hands
// their ranked outputs to fuseRRF. All fusion logic lives in fusion.go —
// this file's job is dispatch discipline:
//
//  1. Require an embedder (hybrid's semantic leg needs one; without it
//     newItemLegs surfaces the same ErrEmbedderNotConfigured a bare
//     semantic query gets, before either leg reads anything).
//  2. Rank both legs at the depth Query hands in, which Query has
//     validated against the k bounds (default 25, max 1000) or set to the paginated
//     retrieval limit.
//  3. Invoke both legs with the SAME QueryRequest. The shared
//     req.Filter is what enforces the "one pre-filtered candidate
//     population per query" contract: each leg resolves the filtered
//     population identically because it does so from the same filter
//     value. This file does NOT re-implement filter evaluation —
//     that would violate the "one shared evaluation site".
//  4. Fuse via fuseRRF (pure function), preserving the full pool for the
//     chunkify fold. Query caps single-shot k after envelope construction;
//     QueryPage slices its pages from the full envelope pool.
//
// # Empty-text short-circuit
//
// hasText()==false requests never reach this file: core.Query's
// resolveMode normalizes them to browse before the switch. The
// empty-text hybrid → browse case is thus handled upstream (verified
// by the mode_test TestMode_NoTextAllModesEquivBrowse pins).
//
// # Isolation
//
// hybridLegs inherits query/worker isolation from its two legs
// (query_semantic.go, query_lexical.go). This file adds no store call of
// its own and never touches pending_work, preserving that isolation.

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
// depth), and fuseRRF merges their full union. Single-shot starts at the
// request's own k; pagination starts at cursor-frozen maxTotal+1 depth
// (saturating at math.MaxInt; see QueryPage), deepened uniformly when the
// fused hits fold into too few envelopes (foldItemHits). Each leg runs at that depth
// and
// the fusion output is the FULL fused pool (up to ~2x the depth across
// the union of the two legs) — the pagination engine slices from that
// pool. Because the depth is a pure function of the cursor-frozen
// normalized query, the fused total order is identical on every page
// (page-invariance), even though RRF fused scores are
// leg-depth-sensitive. The known cost is RRF depth dilution: the
// conceptual-only trio member sits ~rank 14 on the seed corpus, so the
// trio pin is top-20 rather than top-10.
//
// sem.vec, the query embedding produced by the semantic leg, is what
// Query passes to appendChunkSemanticHits so hybrid mode gets a chunk
// KNN leg without a second EmbedOne call (single-embed invariant);
// sem.candIDs is the semantic leg's filtered candidate population, passed
// through unchanged for the direct chunk legs (see semanticLeg).
//
// restr (the converted visibility decision) is passed to both legs, so
// both rank the same visible population and fusion never sees an
// invisible item.
type hybridLegs struct {
	sem *semanticLeg
	lex *lexicalLeg
}

// newHybridLegs resolves both legs for req.
func newHybridLegs(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest, restr store.ConversationRestriction) (*hybridLegs, error) {
	// Both legs receive the SAME request. That is how the
	// "one pre-filtered candidate population per query" rule is enforced:
	// each leg resolves the filtered population identically because
	// it does so from an identical filter value. Do NOT hoist filter
	// evaluation here and pre-compute a candidate list — the legs
	// already handle their own store call shape (ListItems + KNN for
	// semantic; FTS5 + Go-side pair rejection for lexical) and
	// duplicating that would create a second filter-evaluation site.
	//
	// The semantic leg makes this query's ONE EmbedOne call
	// (single-embed invariant) and an After>Before filter short-circuits
	// it without an embed; the lexical leg's rank short-circuits the
	// same way, so a trivial-empty hybrid touches neither leg's store
	// path nor the embedder.
	sem, err := newSemanticLeg(ctx, s, emb, req, restr)
	if err != nil {
		return nil, fmt.Errorf("core.newHybridLegs: semantic leg: %w", err)
	}
	// Hybrid's lexical leg uses OR-token semantics (anyToken=true)
	// rather than the AND semantics of pure `--mode lexical`.
	// Rationale: RRF expects each leg to produce a broad,
	// BM25-ranked recall population — an all-tokens-must-appear leg
	// zeroes out on typical multi-word natural-language hybrid queries,
	// which degenerates fusion to semantic-only. The exact-token AND
	// contract is preserved for pure lexical mode.
	return &hybridLegs{sem: sem, lex: newLexicalLeg(req, restr, true)}, nil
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

	// Preserve the union: foldItemHits needs every shallower ranking to
	// be a subset of a deeper one, and all=true must mean the full pool.
	// A fused-item cap can violate both properties as RRF order changes
	// with depth. Single-shot k is applied to the final envelopes instead.
	return fused, semAll && lexAll, nil
}
