package core

// Hybrid query dispatch (SR-5.1 hybrid, SR-5.2 filter-first,
// SR-7.1 core-internal fusion). This is the wiring layer that composes
// the two existing retrieval legs (querySemantic + queryLexical) and
// hands their ranked outputs to fuseRRF. All fusion logic lives in
// fusion.go — this file's job is dispatch discipline:
//
//  1. Guard the "requires embedder" precondition (hybrid's semantic
//     leg needs one; without it we surface the same
//     ErrEmbedderNotConfigured a bare semantic query would).
//  2. Validate k against the SR-5.1 bounds (default 25, max 1000; the
//     max was raised 50 -> 1000 under b.h7s).
//  3. Invoke both legs with the SAME QueryRequest. The shared
//     req.Filter is what enforces SR-5.2's "one pre-filtered candidate
//     population per query" contract: each leg resolves the filtered
//     population identically because it does so from the same filter
//     value. This function does NOT re-implement filter evaluation —
//     that would violate SR-1.6's "one shared evaluation site".
//  4. Fuse via fuseRRF (pure function) and cap at k AFTER fusion, per
//     SR-5.1's hybrid-k contract.
//
// # Empty-text short-circuit
//
// hasText()==false requests never reach this function: core.Query's
// resolveMode normalizes them to browse before the switch. The
// empty-text hybrid → browse case is thus handled upstream (verified
// by the mode_test TestMode_NoTextAllModesEquivBrowse pins).
//
// # SR-9 isolation
//
// queryHybrid inherits SR-9 by construction: the two leg functions
// are the SR-9 compliance sites (query_semantic.go, query_lexical.go).
// This file adds no store call of its own and never touches
// pending_work, so nothing here can regress SR-9.

import (
	"context"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// queryHybrid runs a text+hybrid request. Called by Query when
// resolveMode returns RetrievalModeHybrid; req.hasText() is
// guaranteed true by resolveMode (empty text is normalized to browse
// upstream, so this function never has to re-check).
//
// Leg-depth policy: single-shot calls (retrievalLimit==0) invoke each
// leg with the request's own k; paginated calls run the legs at the
// cursor-frozen maxTotal+1 depth (saturating at math.MaxInt; see
// QueryPage) (deep fusion — see the retrievalLimit comment below and SR-5.1's fusion-depth clarification). In both
// cases the legs rank the SAME filtered population, fuseRRF merges
// their union, and the k cap (single-shot only) applies AFTER fusion.
//
// The returned []float32 is the query embedding vector produced by the
// semantic leg. The caller (Query) passes it to appendChunkSemanticHits
// so hybrid mode gets a chunk KNN leg without a second EmbedOne call
// (SR-9 single-embed invariant). The vector is nil when no embed was
// issued (trivial-empty filter, empty candidates). The returned []int64
// is the semantic leg's filtered candidate population, passed through
// unchanged for the direct chunk legs (see querySemanticWithVec).
//
// restr (the converted visibility decision) is passed to both legs, so
// both rank the same visible population and fusion never sees an
// invisible item.
func queryHybrid(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest, restr store.ConversationRestriction, retrievalLimit int) ([]coretype.Envelope, []float32, []int64, error) {
	// Precondition: hybrid's semantic leg needs an embedder. Surface
	// the SAME sentinel a bare semantic query would (ErrEmbedderNot-
	// Configured) so unit tests that omit the option get a legible
	// error rather than a nil-pointer panic deep in querySemantic.
	// Kept HERE (not delegated) so the failure mode is identifiable
	// as a hybrid-path failure at the top of the branch, and so the
	// lexical leg is never invoked speculatively when we already know
	// the query cannot complete.
	if emb == nil {
		return nil, nil, nil, ErrEmbedderNotConfigured
	}
	k, err := validateK(req.K)
	if err != nil {
		return nil, nil, nil, err
	}
	// Pagination signal: retrievalLimit > 0 iff QueryPage is driving
	// this call. On the paginated path, QueryPage pins retrievalLimit
	// to the cursor-frozen maxTotal+1 (saturating at math.MaxInt; see
	// QueryPage) (deep fusion — same depth as the
	// other modes, per /tmp/hybrid-mode-analysis.md, superseding the E5
	// escalation-#1 cursor-frozen-k choice). Each leg runs at that
	// depth and the hybrid fusion output is the FULL fused pool (up to
	// ~2x the depth across the union of the two legs) — the pagination
	// engine slices from that pool. Because maxTotal lives inside the
	// cursor-frozen normalized query, the fused total order is
	// identical on every page (SR-5.4 page-invariance), even though
	// RRF fused scores are leg-depth-sensitive. The known cost is RRF
	// depth dilution: the conceptual-only trio member sits ~rank 14 on
	// the seed corpus, so the SR-10.4 trio pin is top-20 rather than
	// top-10. Single-shot callers pass retrievalLimit==0, and the
	// final `fused[:k]` cap below preserves E4's hybrid-k contract
	// byte-identically.
	paginated := retrievalLimit > 0
	if paginated {
		k = retrievalLimit
	}

	// Never nil — an empty result is a zero-length slice so the JSON
	// contract stays `[]` rather than `null`.
	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit mirrors the other modes: an
	// After>Before filter is a valid filter with a by-construction
	// empty result. Return without touching either leg — no embed
	// round-trip, no FTS query, no vec0 read.
	if req.Filter.TrivialEmpty() {
		return envelopes, nil, nil, nil
	}

	// Both legs receive the SAME request. That is how SR-5.2's
	// "one pre-filtered candidate population per query" is enforced:
	// each leg resolves the filtered population identically because
	// it does so from an identical filter value. Do NOT hoist filter
	// evaluation here and pre-compute a candidate list — the legs
	// already handle their own store call shape (ListItems + KNN for
	// semantic; FTS5 + Go-side pair rejection for lexical) and
	// duplicating that would violate SR-1.6.
	//
	// querySemanticWithVec runs the item KNN leg using ONE EmbedOne call
	// (SR-9 single-embed invariant). We capture the returned vector so
	// the caller (Query) can pass it to appendChunkSemanticHits for the
	// hybrid chunk KNN leg — no second EmbedOne is needed.
	semHits, queryVec, candIDs, err := querySemanticWithVec(ctx, s, emb, req, restr, retrievalLimit)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("core.queryHybrid: semantic leg: %w", err)
	}
	// Hybrid's lexical leg uses OR-token semantics (queryLexicalAny)
	// rather than the AND semantics of pure `--mode lexical`
	// (queryLexical). Rationale: RRF (SR-5.1) expects each leg to
	// produce a broad, BM25-ranked recall population — an all-tokens-
	// must-appear leg zeroes out on typical multi-word natural-language
	// hybrid queries (PRD mixed-query criterion), which degenerates
	// fusion to semantic-only. E2's exact-token AND contract is
	// preserved for pure lexical mode, which continues to dispatch
	// through queryLexical unchanged. Decision recorded on
	// t2.o7w.id.ot.
	lexHits, err := queryLexicalAny(ctx, s, req, restr, retrievalLimit)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("core.queryHybrid: lexical leg: %w", err)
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
	// slices the fused pool page-by-page under the cursor-frozen k
	// (see paginated branch above). Capping here would truncate the
	// pool to k items and starve every page past the first, defeating
	// pagination.
	if !paginated && len(fused) > k {
		fused = fused[:k]
	}
	// Return the query vector so Query can pass it to appendChunkSemanticHits
	// for the hybrid chunk KNN leg (SR-9 single-embed invariant), and the
	// candidate population for the chunk legs' constituent restriction.
	return fused, queryVec, candIDs, nil
}
