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
//  2. Validate k against the SR-5.1 bounds (default 8, max 50).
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
// Leg-depth policy: each leg is invoked with the request's own k.
// Both legs return their top-k ranked items over the SAME filtered
// population; fuseRRF merges their union, and Query caps the fused
// list at k. This is the least-committal shape — no hidden depth
// multiplier, no separate "fusion k" — matching the plain reading
// of SR-5.1. A future recall-tuning epic can widen the leg-side
// candidate depth without changing the fusion contract.
func queryHybrid(ctx context.Context, s *store.Store, emb Embedder, req QueryRequest) ([]coretype.Envelope, error) {
	// Precondition: hybrid's semantic leg needs an embedder. Surface
	// the SAME sentinel a bare semantic query would (ErrEmbedderNot-
	// Configured) so unit tests that omit the option get a legible
	// error rather than a nil-pointer panic deep in querySemantic.
	// Kept HERE (not delegated) so the failure mode is identifiable
	// as a hybrid-path failure at the top of the branch, and so the
	// lexical leg is never invoked speculatively when we already know
	// the query cannot complete.
	if emb == nil {
		return nil, ErrEmbedderNotConfigured
	}
	k, err := validateK(req.K)
	if err != nil {
		return nil, err
	}

	// Never nil — an empty result is a zero-length slice so the JSON
	// contract stays `[]` rather than `null`.
	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit mirrors the other modes: an
	// After>Before filter is a valid filter with a by-construction
	// empty result. Return without touching either leg — no embed
	// round-trip, no FTS query, no vec0 read.
	if req.Filter.TrivialEmpty() {
		return envelopes, nil
	}

	// Both legs receive the SAME request. That is how SR-5.2's
	// "one pre-filtered candidate population per query" is enforced:
	// each leg resolves the filtered population identically because
	// it does so from an identical filter value. Do NOT hoist filter
	// evaluation here and pre-compute a candidate list — the legs
	// already handle their own store call shape (ListItems + KNN for
	// semantic; FTS5 + Go-side pair rejection for lexical) and
	// duplicating that would violate SR-1.6.
	semHits, err := querySemantic(ctx, s, emb, req)
	if err != nil {
		return nil, fmt.Errorf("core.queryHybrid: semantic leg: %w", err)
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
	lexHits, err := queryLexicalAny(ctx, s, req)
	if err != nil {
		return nil, fmt.Errorf("core.queryHybrid: lexical leg: %w", err)
	}

	// Pure fusion — no I/O, no side effects on inputs. Output is
	// deterministically ordered by fused score desc, ItemID asc.
	fused := fuseRRF(semHits, lexHits)

	// Apply k AFTER fusion, per SR-5.1's hybrid-k contract. Doing so
	// AFTER (rather than pre-capping each leg to k/2 or similar)
	// preserves the invariant that an item strongly favored by one
	// leg can still appear in the top-k even if the other leg missed
	// it entirely (the one-leg-only degeneration in the RRF formula).
	if len(fused) > k {
		fused = fused[:k]
	}
	return fused, nil
}
