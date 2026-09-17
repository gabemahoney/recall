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
	)
	if req.Cursor != "" {
		payload, derr := DecodeCursor(req.Cursor)
		if derr != nil {
			return nil, derr
		}
		norm = payload.Query
		delivered = payload.Delivered
		refTime = payload.ReferenceTime
		p := payload.Position
		pos = &p
	} else {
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

	// Post-decode: replay the codec-carried k/max_total. This is the
	// single source of truth for a resumed chain — any drift means the
	// caller violated the --cursor exclusivity contract.
	if req.Cursor != "" {
		k = norm.K
		maxTotal = norm.MaxTotal
	}

	// Quota exhausted (including the clean-boundary case where the cap
	// was reached exactly at the end of the previous page): empty page
	// with no cursor.
	quota := maxTotal - delivered
	if quota <= 0 {
		return &Page{Results: make([]coretype.Envelope, 0), HasMore: false}, nil
	}
	pageSize := k
	if quota < pageSize {
		pageSize = quota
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
	// pipeline produced. resolveMode is deterministic.
	mode, err := qreq.resolveMode()
	if err != nil {
		return nil, err
	}

	// Retrieval depth is a pure function of the normalized query
	// (SR-5.4 no-overlap/no-omission). Every page of a chain computes
	// the same depth and therefore sees the same total order.
	//
	// Mode-split (orchestrator decision E5 escalation #1):
	//
	//   - Browse / lexical / semantic: retrievalLimit = maxTotal + 1.
	//     These modes are head-stable — the ranking of the first N
	//     results is independent of the retrieval limit for any N <=
	//     limit (browse uses `ORDER BY timestamp DESC, id DESC LIMIT`;
	//     lexical is BM25 with deterministic id-DESC tiebreak; semantic
	//     KNN orders by distance). Deepening only extends the tail, so
	//     pagination can slice at any depth up to maxTotal safely.
	//
	//   - Hybrid: retrievalLimit = the cursor-frozen k (norm.K).
	//     RRF fused scores are leg-depth-sensitive — an item at
	//     lexical rank 12 contributes nothing when the leg depth is 9
	//     and does when it's 17. Widening hybrid to maxTotal+1 dilutes
	//     the E4 PRD "conceptual-only + literal-token both in top
	//     results" criterion (the conceptual-only trio member slips
	//     from top-k to well below it under a 100-deep RRF), so
	//     hybrid pins depth to the cursor-frozen k. Single-shot
	//     hybrid stays byte-identical to E4 (queryHybrid retains its
	//     final `fused[:k]` cap when retrievalLimit==0). Paginated
	//     hybrid walks the fused pool (up to ~2k envelopes across the
	//     union of the two legs) and exhausts with more:false before
	//     max_total in practice — accepted semantics for E5.
	retrievalLimit := maxTotal + 1
	if mode == coretype.RetrievalModeHybrid {
		retrievalLimit = k
	}
	widened := append([]QueryOption(nil), opts...)
	widened = append(widened, withRetrievalLimit(retrievalLimit))
	// Arm the SR-5.3 decay stage from the normalized-query blob so
	// resumed pages decay against the same half-life the fresh query
	// captured. refTime is the frozen page-1 instant round-tripped via
	// the cursor. HalfLifeDays == 0 is the disabled sentinel; the option
	// still flows through and the stage no-ops inside Query.
	widened = append(widened, withRecencyDecay(norm.HalfLifeDays, refTime))

	all, err := Query(ctx, s, qreq, widened...)
	if err != nil {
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

	page := &Page{Results: pageEnvs, HasMore: hasMore}
	if hasMore {
		nextPos := positionFrom(pageEnvs[len(pageEnvs)-1], mode)
		tok, err := EncodeCursor(&CursorPayload{
			Query:         norm,
			ReferenceTime: refTime,
			Position:      nextPos,
			Delivered:     newDelivered,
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
