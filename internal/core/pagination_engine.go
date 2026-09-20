package core

// Pagination engine: keyset page slicing + max_total enforcement.
//
// This file grafts pagination onto the ranked/browse envelope pipeline.
// The single-shot Query entry point is unchanged; QueryPage is the
// paginated sibling that wraps it. Positioning of the slice happens
// AFTER ranking (SR-5.4: when E7 introduces chunk-vs-constituent dedup,
// dedup runs upstream of this slice).
//
// # Retrieval-widening discipline
//
// The single-shot pipeline threads req.K down as the retrieval limit
// (browse cap, FTS LIMIT, KNN k, hybrid legs). Page k must NOT be what
// bounds retrieval, or paginating past k items would silently truncate.
// QueryPage passes a widened retrievalLimit through the queryConfig
// override (see withRetrievalLimit) so the underlying pipeline fetches
// enough candidates to serve the current page plus a has-more probe.
//
// # Sort keys
//
// The pipeline yields envelopes in deterministic order, and the tie
// direction differs by mode. Each mode's keyset compare must mirror
// that mode's actual pinned total order — otherwise a resume slice
// either re-delivers the anchor or skips past the item right after it
// (equal-score-cluster walks are the failure mode: they stall on the
// anchor or omit siblings).
//
//   - Lexical  (internal/store/lexical.go):  score DESC,      item-ID DESC on tie.
//   - Semantic (internal/store/semantic.go): similarity DESC, item-ID DESC on tie.
//   - Hybrid   (internal/core/fusion.go):    fused score DESC, item-ID ASC on tie
//     (E4-pinned "ascending per this ticket").
//   - Browse:  timestamp DESC, item-ID DESC on tie.
//
// The "at-or-before position" predicate implemented here compares
// against the exact same per-mode ordering.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// QueryPage runs a paginated query. It validates the PageRequest,
// decodes the cursor (if any), widens the underlying retrieval, calls
// Query, slices the result, and — on non-final pages — issues the
// next cursor.
//
// Returns a *Page. The Results field is always non-nil (empty is a
// zero-length slice, per the same invariant Query holds). NextCursor
// is nil on the final page so JSON serialization omits the key
// entirely (design pin: cursor field ABSENT, not present-but-empty).
func QueryPage(ctx context.Context, s *store.Store, req PageRequest, opts ...QueryOption) (*Page, error) {
	k, maxTotal, err := validatePageRequest(req)
	if err != nil {
		return nil, err
	}

	// Resolve the SR-3.1 surface label ONCE from the caller's opts,
	// defaulting to SurfaceDirect when no binding passed WithSurface. This
	// is the single resolution seam the query-log capture stage (SR-3,
	// Task 2) reads; it is positioned here — before the fresh/resume
	// branch and the Query dispatch — so the capture write can name the
	// surface on every returned Page (fresh, resumed, refused, or quota-
	// exhausted). Carried but otherwise unused pending Task 2.
	surface := resolveSurface(opts)
	_ = surface

	// Fresh-vs-resume branching. On resume, we take the normalized
	// query, delivered count, position, and reference time from the
	// cursor VERBATIM. The CLI is required to reject fresh-query flags
	// alongside --cursor (surface enforcement), but the core re-derives
	// query shape from the cursor payload so any surface that failed
	// to enforce that pin cannot silently ship a mixed request.
	var (
		norm      NormalizedQuery
		delivered int
		refTime   time.Time
		pos       *KeysetPosition
		// requestID is the SR-2.1 chain id: minted on the fresh branch
		// (after validation, before Query, so refusals carry it), taken
		// VERBATIM from the decoded cursor on the continuation branch
		// (empty for pre-feature cursors, never re-minted). It stamps
		// every emitted cursor and every returned Page under the
		// absent-not-empty rule.
		requestID string
	)
	if req.Cursor != "" {
		payload, derr := DecodeCursor(req.Cursor)
		if derr != nil {
			return nil, derr
		}
		norm = payload.Query
		delivered = payload.Delivered
		refTime = payload.ReferenceTime
		requestID = payload.RequestID
		p := payload.Position
		pos = &p
	} else {
		// Fresh query: mint the request id now — after validation, before
		// Query — so a refusal surfacing from the Query call below can be
		// stamped with it (SR-2.3). Minting is unconditional (SR-2.1: no
		// dependency on logging/config state).
		requestID = newRequestID()
		// Freeze the reference time now (page 1). Round-tripped verbatim
		// through every subsequent cursor; E6 consumes it, E5 preserves
		// it. UTC so the wire format is timezone-invariant.
		refTime = time.Now().UTC()
		norm = NormalizedQuery{
			Mode:         req.Mode,
			Text:         req.Text,
			Filter:       req.Filter.Spec(),
			K:            k,
			MaxTotal:     maxTotal,
			HalfLifeDays: req.HalfLifeDays,
		}
	}

	// stampRequestID applies the SR-2.1 request-id to a page under the
	// absent-not-empty rule (Page.RequestID contract): nil when the chain
	// has no id (pre-feature-cursor continuation), a pointer to the id
	// otherwise. Applied to EVERY returned Page — including the cursorless
	// quota-exhausted early return.
	stampRequestID := func(page *Page) *Page {
		if requestID != "" {
			id := requestID
			page.RequestID = &id
		}
		return page
	}

	// Post-decode: replay the codec-carried k/max_total. This is the
	// single source of truth for a resumed chain — any drift means the
	// caller violated the --cursor exclusivity contract.
	if req.Cursor != "" {
		k = norm.K
		maxTotal = norm.MaxTotal
	}

	// Rebuild a Filter from the normalized-query blob so a resumed
	// chain uses the SAME filter the fresh query captured. NewFilter
	// re-validates (an empty pair key would have already been rejected
	// on page 1, so this is defense-in-depth).
	filter, err := NewFilter(norm.Filter)
	if err != nil {
		return nil, fmt.Errorf("core.QueryPage: rebuild filter: %w", err)
	}

	qreq := QueryRequest{
		Filter: filter,
		// K=0 → validateK maps to DefaultK; the retrievalLimit override
		// then supersedes it inside each mode. Passing 0 rather than a
		// large value keeps validateK's contract intact (0 means
		// "absent" on this legacy surface).
		K:    0,
		Text: norm.Text,
		Mode: norm.Mode,
	}
	// Resolve the effective mode once so we can pick the right
	// retrieval depth AND so slicing uses the same ordering the
	// pipeline produced. resolveMode is deterministic. Resolved BEFORE
	// the quota-exhausted early return so that path can still attach the
	// browse-only total_matching (the field must be non-nil on EVERY
	// browse page of a chain — see the contract on core.Page).
	mode, err := qreq.resolveMode()
	if err != nil {
		return nil, err
	}

	// pairsTotal receives the browse total_matching computed inline from
	// the page fetch on the pairs path (b.b81 single-fetch). It stays nil
	// on the no-pairs path (indexed COUNT(*) fallback) and for the quota-
	// exhausted early return (which never runs the page fetch).
	var pairsTotal *int64

	// attachBrowseTotal attaches the browse-only total_matching magnitude
	// (b.b81) to a page. Ranked modes leave it nil (omitempty). Shared
	// between the quota-exhausted early return and the normal path so the
	// field is present on EVERY browse page, even an empty one. When the
	// page fetch already counted the total inline (pairs path), it is
	// reused; otherwise the cheap indexed COUNT(*) serves it.
	attachBrowseTotal := func(page *Page) (*Page, error) {
		if mode != coretype.RetrievalModeBrowse {
			return page, nil
		}
		if pairsTotal != nil {
			page.TotalMatching = pairsTotal
			return page, nil
		}
		total, terr := browseNoPairsTotal(ctx, s, filter)
		if terr != nil {
			return nil, terr
		}
		page.TotalMatching = &total
		return page, nil
	}

	// Quota exhausted (including the clean-boundary case where the cap
	// was reached exactly at the end of the previous page): empty page
	// with no cursor. A browse response still carries total_matching so
	// field presence reliably signals browse mode on every page. No page
	// fetch runs on this path, so the total always comes from COUNT(*).
	quota := maxTotal - delivered
	if quota <= 0 {
		return attachBrowseTotal(stampRequestID(&Page{Results: make([]coretype.Envelope, 0), HasMore: false}))
	}
	pageSize := k
	if quota < pageSize {
		pageSize = quota
	}

	// Retrieval depth is a pure function of the normalized query
	// (SR-5.4 no-overlap/no-omission). Every page of a chain computes
	// the same depth and therefore sees the same total order.
	//
	// Uniform depth = maxTotal + 1 for ALL modes (deep-fusion decision,
	// /tmp/hybrid-mode-analysis.md, superseding the E5 escalation-#1
	// cursor-frozen-k mode-split):
	//
	//   - Browse / lexical / semantic are head-stable — the ranking of
	//     the first N results is independent of the retrieval limit for
	//     any N <= limit (browse uses `ORDER BY timestamp DESC, id DESC
	//     LIMIT`; lexical is BM25 with deterministic id-DESC tiebreak;
	//     semantic KNN orders by distance). Deepening only extends the
	//     tail, so pagination can slice at any depth up to maxTotal.
	//
	//   - Hybrid RRF fused scores ARE leg-depth-sensitive, but maxTotal
	//     is inside the cursor-frozen normalized query, so the fused
	//     total order is identical on every page of a chain — SR-5.4
	//     page-invariance holds by construction. Deep legs cost a known,
	//     bounded quality dilution (the conceptual-only trio member
	//     sits ~rank 14 instead of top-10 on the seed corpus; the
	//     SR-10.4 trio pin is top-20 accordingly) and buy back a fully
	//     paginable hybrid pool (~maxTotal envelopes instead of ~2k).
	//     Single-shot hybrid is unchanged (queryHybrid retains its
	//     final `fused[:k]` cap when retrievalLimit==0).
	retrievalLimit := maxTotal + 1
	widened := append([]QueryOption(nil), opts...)
	widened = append(widened, withRetrievalLimit(retrievalLimit))
	// Arm the SR-5.3 decay stage from the normalized-query blob so
	// resumed pages decay against the same half-life the fresh query
	// captured. refTime is the frozen page-1 instant round-tripped via
	// the cursor. HalfLifeDays == 0 is the disabled sentinel; the option
	// still flows through and the stage no-ops inside Query.
	widened = append(widened, withRecencyDecay(norm.HalfLifeDays, refTime))
	// Arm the b.b81 single-fetch: on a pairs-bearing browse, Query counts
	// total_matching from the SAME rows it pages, writing the count here
	// rather than issuing a second heavy fetch. No-op for ranked modes
	// and the no-pairs browse path.
	if mode == coretype.RetrievalModeBrowse {
		widened = append(widened, withBrowseTotalSink(&pairsTotal))
	}

	all, err := Query(ctx, s, qreq, widened...)
	if err != nil {
		// Stamp the SR-2.3 request-id onto a refusal surfacing from Query.
		// checkAvailabilityGate builds *QueryRefusalError with no request-id
		// awareness, so QueryPage sets it here to the chain's id (freshly
		// minted on a fresh query; the decoded cursor id — possibly empty —
		// on a continuation). All other errors propagate untouched.
		var refusal *QueryRefusalError
		if errors.As(err, &refusal) {
			refusal.RequestID = requestID
		}
		return nil, err
	}

	// Drop everything at-or-before the stored keyset position, then
	// take pageSize items; the (pageSize+1)-th item, if present, is
	// the has-more probe.
	remaining := dropAtOrBefore(all, mode, pos)
	pageEnvs := make([]coretype.Envelope, 0, pageSize)
	moreCandidates := false
	if len(remaining) > pageSize {
		pageEnvs = append(pageEnvs, remaining[:pageSize]...)
		moreCandidates = true
	} else {
		pageEnvs = append(pageEnvs, remaining...)
	}

	newDelivered := delivered + len(pageEnvs)
	// has_more requires BOTH more candidates AND remaining quota after
	// this page. Quota-exhaustion mid-corpus is a legitimate stop
	// signal even when the store has more items.
	hasMore := moreCandidates && newDelivered < maxTotal

	page := stampRequestID(&Page{Results: pageEnvs, HasMore: hasMore})

	// Browse-only total_matching (b.b81). Browse silently truncates to
	// newest-k; attaching the full matching count lets any caller SEE the
	// magnitude of what the newest-k window omitted and learn that a
	// text-bearing ranked query would rank over the ENTIRE filtered
	// history. Ranked modes leave this nil (omitempty). On the pairs path
	// the count was derived inline from the page fetch (pairsTotal); the
	// no-pairs path uses a cheap indexed COUNT(*). See attachBrowseTotal.
	if _, terr := attachBrowseTotal(page); terr != nil {
		return nil, terr
	}

	if hasMore {
		nextPos := positionFrom(pageEnvs[len(pageEnvs)-1], mode)
		tok, err := EncodeCursor(&CursorPayload{
			Query:         norm,
			ReferenceTime: refTime,
			Position:      nextPos,
			Delivered:     newDelivered,
			RequestID:     requestID,
		})
		if err != nil {
			return nil, fmt.Errorf("core.QueryPage: encode cursor: %w", err)
		}
		page.NextCursor = &tok
	}
	return page, nil
}

// QueryPageStateDir is the pagination analogue of QueryStateDir: opens
// the store, runs QueryPage, closes. This is the seam the CLI imports
// so cmd/recall stays clear of internal/store (SR-7.1).
func QueryPageStateDir(ctx context.Context, stateDir string, req PageRequest, opts ...QueryOption) (*Page, error) {
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return QueryPage(ctx, s, req, opts...)
}

// validatePageRequest applies the SR-5.4 surface contract to a
// PageRequest and returns the resolved (k, maxTotal). Errors name the
// offending field so surfaces can propagate the message verbatim.
//
// The rules (design-pinned, must not silently clamp or default):
//   - K absent (KHasValue=false)      → DefaultK.
//   - K present && K <= 0             → validation error.
//   - K present && K >  MaxK          → validation error.
//   - MaxTotal == 0                    → DefaultMaxTotal.
//   - MaxTotal <  0                    → validation error.
func validatePageRequest(req PageRequest) (int, int, error) {
	k := DefaultK
	if req.KHasValue {
		if req.K <= 0 {
			return 0, 0, fmt.Errorf("--k: must be >= 1 (got %d)", req.K)
		}
		if req.K > MaxK {
			return 0, 0, fmt.Errorf("--k: must be <= %d (got %d)", MaxK, req.K)
		}
		k = req.K
	}
	maxTotal := DefaultMaxTotal
	if req.MaxTotal != 0 {
		if req.MaxTotal < 0 {
			return 0, 0, fmt.Errorf("--max-total: must be >= 1 (got %d)", req.MaxTotal)
		}
		maxTotal = req.MaxTotal
	}
	return k, maxTotal, nil
}

// dropAtOrBefore returns the suffix of envs strictly AFTER pos in the
// mode's deterministic total order. pos==nil means "first page" — every
// envelope is after the (non-existent) prior anchor, so envs returns
// unchanged.
//
// The tie direction is mode-specific and must mirror each pipeline's
// pinned total order exactly (see atOrBefore doc). If the tie direction
// disagrees with the pipeline, a resume walk over an equal-key cluster
// either stalls on the anchor (never advances) or skips a sibling.
func dropAtOrBefore(envs []coretype.Envelope, mode coretype.RetrievalMode, pos *KeysetPosition) []coretype.Envelope {
	if pos == nil {
		return envs
	}
	for i, e := range envs {
		if !atOrBefore(e, mode, *pos) {
			return envs[i:]
		}
	}
	return nil
}

// atOrBefore reports whether env's ordering position is <= pos under
// the mode's total order. "<= pos" means "already delivered or the
// anchor itself"; the resume slice drops these.
//
// Per-mode tie directions (must mirror the pinned pipeline order):
//
//   - Browse (timestamp DESC, item-ID DESC): equal-timestamp-and-
//     ID>=pos.ItemID is at-or-before.
//   - Lexical (BM25 DESC, item-ID DESC — internal/store/lexical.go)
//     and Semantic (similarity DESC, item-ID DESC —
//     internal/store/semantic.go): equal-score-and-ID>=pos.ItemID is
//     at-or-before.
//   - Hybrid (fused score DESC, item-ID ASC — internal/core/fusion.go,
//     E4-pinned "ascending per this ticket"): equal-score-and-
//     ID<=pos.ItemID is at-or-before.
//
// A prior implementation used ID ASC ties for ALL ranked modes; that
// stalled lexical/semantic walks over equal-scored clusters because
// the compare disagreed with the pipeline's ID-DESC tie direction.
func atOrBefore(env coretype.Envelope, mode coretype.RetrievalMode, pos KeysetPosition) bool {
	envID := smallestConstituentID(env)
	if mode == coretype.RetrievalModeBrowse {
		if env.Timestamp.After(pos.Timestamp) {
			return true
		}
		if env.Timestamp.Before(pos.Timestamp) {
			return false
		}
		return envID >= pos.ItemID
	}
	// Ranked: score DESC. Tie direction mode-split (see doc above).
	if env.Score > pos.SortKey {
		return true
	}
	if env.Score < pos.SortKey {
		return false
	}
	if mode == coretype.RetrievalModeHybrid {
		// fused: item-ID ASC on tie.
		return envID <= pos.ItemID
	}
	// lexical / semantic: item-ID DESC on tie.
	return envID >= pos.ItemID
}

// positionFrom builds the KeysetPosition anchoring the last delivered
// envelope. Mode picks which scalar is the sort key vs. tiebreak.
func positionFrom(env coretype.Envelope, mode coretype.RetrievalMode) KeysetPosition {
	p := KeysetPosition{ItemID: smallestConstituentID(env)}
	if mode == coretype.RetrievalModeBrowse {
		p.Timestamp = env.Timestamp
		return p
	}
	p.SortKey = env.Score
	return p
}

// smallestConstituentID returns the smallest constituent item ID on
// the envelope. Item-shaped envelopes (E1-E4) carry exactly one
// constituent; the smallest is trivially that ID. E7 chunk envelopes
// will carry multiple, and the smallest-ID tiebreak is what pins the
// deterministic order.
//
// A defensively empty envelope (no constituents) returns 0 — no valid
// pipeline output can produce this today, and 0 is safe because
// pipeline IDs are positive.
func smallestConstituentID(env coretype.Envelope) int64 {
	if len(env.Constituents) == 0 {
		return 0
	}
	min := env.Constituents[0].ItemID
	for _, c := range env.Constituents[1:] {
		if c.ItemID < min {
			min = c.ItemID
		}
	}
	return min
}
