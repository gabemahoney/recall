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
	"math"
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
//
// vis is the required visibility decision (visibility.go). The access gate
// runs first, then the missing-decision check (the zero Visibility returns
// *MissingVisibilityError), and both run before validation, cursor decode,
// request-id minting, the availability gate, any store read, any embed
// call and any query_log write. The decision restricts every item and
// chunk leg's candidate population, so k, max_total, has_more,
// more_beyond_budget and total_matching count visible results only.
// Cursors carry no visibility: a resumed page is evaluated under the
// decision passed with that call (SR-12.5), and the internal Query call
// carries the same decision.
//
// A poster filter (SR-9.1) is resolved once, on the fresh query, after
// validation and before Query (ResolvePosterFilter, poster records only),
// and the full matched-poster list is frozen in the cursor's normalized
// query. Every page of the chain filters by that list and carries it as
// matched_posters; a continuation never re-resolves. No match is an
// empty, final page with `[]` matched_posters and no error.
//
// The page's envelopes carry their SR-9.2 posters (hit_posters.go),
// attached once to the sliced page, never to the widened retrieval list,
// under this call's decision.
func QueryPage(ctx context.Context, s *store.Store, req PageRequest, vis Visibility, opts ...QueryOption) (*Page, error) {
	// Monotonic entry instant for the SR-1.1 latency_ms measurement,
	// captured BEFORE validation so a fresh-gate refusal's latency also
	// covers the full entry-to-refusal span. time.Since reads the
	// monotonic clock, so latency is immune to wall-clock adjustments and
	// is independent of the frozen refTime (which is the log ROW timestamp,
	// not the latency origin).
	entry := time.Now()

	// SR-11.3 caller gate (access.go). First of all: before
	// validation, cursor decode, the availability gate, any embedder
	// access and any other store read or write, so a refusal carries
	// nothing. A fresh query's refusal at step 3, 4 or 5 writes its one
	// refused query_log row while logging is on (logAccessRefusal); a
	// continuation or a config-error refusal writes nothing. No-op in
	// open and disabled mode.
	// A gated decision becomes the gate's outcome (open, or an accepted
	// caller's visible set), evaluated for this request: a cursor carries
	// no decision, so a continuation is evaluated under its presenter's.
	var gateCfg queryConfig
	for _, o := range opts {
		o(&gateCfg)
	}
	vis, aud, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, gateCfg.deployment)
	if err != nil {
		var refusal *AccessRefusalError
		if errors.As(err, &refusal) && accessRefusalLogged(req, refusal, opts) {
			logAccessRefusal(ctx, s, newRequestID(), req, refusal, opts, entry)
		}
		return nil, err
	}
	// SR-12.1 missing-decision check, right after the access gate. restr
	// serves the browse total below; Query converts the same decision
	// itself for its legs.
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}

	k, maxTotal, err := validatePageRequest(req)
	if err != nil {
		return nil, err
	}

	// Resolve the SR-3 capture config ONCE from the caller's opts: the
	// SR-3.1 surface label (defaulting to SurfaceDirect when no binding
	// passed WithSurface), the SR-3.4 diagnostics sink (nil = silent), and
	// the logging-enabled gate (DEFAULT ENABLED). This is the single
	// resolution seam the query-log capture stage reads; it is positioned
	// here — before the fresh/resume branch and the Query dispatch — so the
	// capture write can name the surface on every returned Page (fresh,
	// resumed, refused, or quota-exhausted).
	var logCfg queryConfig
	for _, o := range opts {
		o(&logCfg)
	}
	// resolveSurface is the SINGLE surface-resolution seam (SR-3.1): it
	// re-folds opts and applies the SurfaceDirect default, so the
	// direct-default rule lives in exactly one place rather than being
	// duplicated inline here. The logCfg fold above still serves the
	// other two capture fields (diagnostics sink + logging-enabled gate).
	surface := resolveSurface(opts)
	logEnabled := logCfg.queryLoggingEnabled()
	logDiag := logCfg.queryLogDiag

	// SR-5.1 intent normalization happens ONCE here (trim; empty ⇒ SQL
	// NULL) so both FRESH-row writes below — the executed-query row and
	// the SR-3.2 refused fresh-query row — stamp the SAME trimmed value.
	// Intent is deliberately absent from the cursor, so continuations
	// never read it: the value is scoped to the fresh (req.Cursor == "")
	// branches only.
	intent := normalizeIntent(req.Intent)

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
		// SR-9.1 poster filter: resolved ONCE, here on the fresh query,
		// from poster records only (no caller or visibility input), and
		// frozen in the normalized query so every page of the chain filters
		// by, and reports, the same set; a continuation never re-resolves.
		// No match freezes nothing: the page is empty and final.
		if req.Filter.posterActive() {
			matched, rerr := ResolvePosterFilter(ctx, s, *req.Filter.poster)
			if rerr != nil {
				return nil, rerr
			}
			norm.MatchedPosters = matched
		}
	}

	// stampChain applies the chain-wide fields to a page. The SR-2.1
	// request-id follows the absent-not-empty rule (Page.RequestID
	// contract): nil when the chain has no id (pre-feature-cursor
	// continuation), a pointer to the id otherwise. The SR-9.1
	// matched_posters is the frozen list, non-nil whenever the chain's
	// filter uses a poster value (so no match is `[]`) and nil otherwise
	// (absent). Applied to EVERY returned Page — including the cursorless
	// quota-exhausted early return.
	stampChain := func(page *Page) *Page {
		if requestID != "" {
			id := requestID
			page.RequestID = &id
		}
		if norm.Filter.Poster != nil {
			page.MatchedPosters = append(make([]MatchedPoster, 0, len(norm.MatchedPosters)), norm.MatchedPosters...)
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
	// Attach the poster filter's frozen set (no-op when unused), so Query
	// and every leg read the chain's set and never resolve again. An empty
	// set makes the filter TrivialEmpty: every leg returns nothing, the
	// browse total is 0, and the page is final with no cursor.
	filter = filter.withMatchedPosters(norm.MatchedPosters)

	qreq := QueryRequest{
		Filter: filter,
		// K=0 → validateK maps to DefaultK; the retrievalLimit override
		// then supersedes it inside each mode. Passing 0 rather than a
		// large value keeps validateK's contract intact (0 means
		// "absent" on this legacy surface).
		K:    0,
		Text: norm.Text,
		Mode: norm.Mode,
		// The declaration rides beside the query, never inside norm: it
		// comes from this call's request, fresh or continued.
		Caller: req.Caller,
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
		total, terr := browseNoPairsTotal(ctx, s, filter, restr)
		if terr != nil {
			return nil, terr
		}
		page.TotalMatching = &total
		return page, nil
	}

	// Quota exhausted: empty page with no cursor. A browse response still
	// carries total_matching so field presence reliably signals browse
	// mode on every page. No page fetch runs on this path, so the total
	// always comes from COUNT(*).
	//
	// b.rgh edge case (MoreBeyondBudget): this path runs NO fetch, so it
	// cannot compute the truthful "there are more" signal itself. It is
	// left false (the Page zero value) as a CONSCIOUS choice, because the
	// path is unreachable in practice: a cursor is emitted only when
	// hasMore is true, and hasMore requires newDelivered < maxTotal, so
	// every cursor carries Delivered < maxTotal and every continuation
	// therefore has quota = maxTotal - delivered >= 1. The page that DID
	// exhaust the budget already flipped MoreBeyondBudget true and emitted
	// no cursor, so the caller was told the truth at the boundary; this
	// defensive early return, if ever reached, is a signal-free empty
	// page rather than a lie. No cursor plumbing is added for a dead path.
	quota := maxTotal - delivered
	if quota <= 0 {
		// SR-3.3 ruling (final): the quota-exhausted early return is a
		// SERVED continuation slice (an empty page, no cursor), so it
		// performs the SAME absolute append as any other continuation page:
		// zero result rows, result_count = cursor Delivered, has_more =
		// false. Absolute counters make this replay-safe — a re-served
		// exhausted page re-sets the row to the identical values without
		// inflating anything. Only when logging is enabled and the cursor
		// carried a request_id (non-pre-feature); store.ErrNotFound is
		// silent, latency is never touched (append API omits it), and the
		// returned Page is untouched regardless of write outcome. quota<=0
		// only arises on a continuation (a fresh query has delivered=0 and
		// a validated maxTotal>=1), so no fresh-insert path is reachable here.
		if logEnabled && requestID != "" {
			swallowAppendQueryResults(ctx, s, logDiag, requestID, nil, int64(delivered), false)
		}
		return attachBrowseTotal(stampChain(&Page{Results: make([]coretype.Envelope, 0), HasMore: false}))
	}
	pageSize := k
	if quota < pageSize {
		pageSize = quota
	}

	// Retrieval depth is a pure function of the normalized query and the
	// store (SR-5.4 no-overlap/no-omission). Every page of a chain computes
	// the same depth and therefore sees the same total order.
	//
	// Uniform depth = maxTotal + 1 for ALL modes (deep-fusion decision,
	// /tmp/hybrid-mode-analysis.md, superseding the E5 escalation-#1
	// cursor-frozen-k mode-split), counted in ENVELOPES (b.vwm): when the
	// ranked modes' item hits fold into fewer than maxTotal + 1 envelopes
	// (several hits in one chunk), the item legs are deepened to the
	// smallest depth whose hits fold into maxTotal + 1, or to their whole
	// population (foldItemHits, item_legs.go), so the +1 probe and the
	// budget are never spent on a chunk's extra constituents:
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
	//     Single-shot hybrid is unchanged (hybridLegs retains its
	//     final `fused[:k]` cap when retrievalLimit==0). Deepening runs
	//     both legs at the same depth, so the depth stays uniform.
	//
	// The +1 SATURATES at math.MaxInt (b.im2). An unsaturated
	// maxTotal+1 wraps negative for max_total == MaxInt, every mode's
	// `retrievalLimit > 0` widening check then fails, and retrieval
	// silently falls back to single-shot depth (DefaultK) — the b.rgh
	// silent-truncation failure. Saturating here, at the one depth
	// computation, covers fresh requests and resumed cursors alike and
	// keeps the depth a pure function of the cursor-frozen maxTotal.
	retrievalLimit := maxTotal
	if maxTotal < math.MaxInt {
		retrievalLimit++
	}
	// At maxTotal == MaxInt the dropped +1 probe is never needed: delivering
	// MaxInt items is physically impossible, so the budget can never be the
	// binding stop and moreBeyondBudget can never be owed.
	widened := append([]QueryOption(nil), opts...)
	// The gate ran above: queryEnvelopes runs under its outcome (vis) and
	// the caller's audience, and does not run it again.
	widened = append(widened, withRetrievalLimit(retrievalLimit), withoutAccessGate(aud))
	// Arm the SR-5.3 decay stage from the normalized-query blob so
	// resumed pages decay against the same half-life the fresh query
	// captured. refTime is the frozen page-1 instant round-tripped via
	// the cursor. HalfLifeDays == 0 is the disabled sentinel; the option
	// still flows through and the stage no-ops inside runQueryPipeline.
	widened = append(widened, withRecencyDecay(norm.HalfLifeDays, refTime))
	// Arm the b.b81 single-fetch: on a pairs-bearing browse, the pipeline
	// counts total_matching from the SAME rows it pages, writing the count
	// here rather than issuing a second heavy fetch. No-op for ranked
	// modes and the no-pairs browse path.
	if mode == coretype.RetrievalModeBrowse {
		widened = append(widened, withBrowseTotalSink(&pairsTotal))
	}

	// queryEnvelopes is Query without the SR-9.2 posters: they are
	// attached below to the sliced page only, never to the widened list.
	all, _, err := queryEnvelopes(ctx, s, qreq, vis, widened...)
	if err != nil {
		// Stamp the SR-2.3 request-id onto a refusal surfacing from
		// queryEnvelopes.
		// checkAvailabilityGate builds *QueryRefusalError with no request-id
		// awareness, so QueryPage sets it here to the chain's id (freshly
		// minted on a fresh query; the decoded cursor id — possibly empty —
		// on a continuation). All other errors propagate untouched.
		var refusal *QueryRefusalError
		if errors.As(err, &refusal) {
			refusal.RequestID = requestID
			// SR-3.2 fresh-gate refusal capture: a FRESH query refused by
			// the availability gate writes ONE refused=1 row (reason, zero
			// result rows, result_count=0, has_more=0, latency entry-to-
			// refusal). Continuation refusals write NOTHING — the refusal
			// write is fresh-only (SR-3.3) — and a disabled logger writes
			// nothing. Non-refusal query errors and all validation failures
			// fall outside this errors.As branch, so they write nothing;
			// the propagated error is untouched regardless.
			if logEnabled && req.Cursor == "" {
				rec := buildQueryLogRecord(queryLogInputs{
					requestID:     requestID,
					timestamp:     refTime.Unix(),
					surface:       surface,
					text:          norm.Text,
					mode:          mode,
					filterSpec:    norm.Filter,
					k:             norm.K,
					halfLifeDays:  norm.HalfLifeDays,
					intent:        intent,
					refused:       true,
					refusalReason: refusal.Reason,
					latencyMS:     time.Since(entry).Milliseconds(),
					resultCount:   0,
					hasMore:       false,
				})
				swallowInsertQueryLog(ctx, s, logDiag, rec, nil)
			}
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

	// SR-9.2 posters on hits: attached once, to the delivered page only,
	// after visibility filtering and slicing, under this call's decision.
	if err := attachHitPosters(ctx, s, pageEnvs, restr); err != nil {
		return nil, err
	}

	newDelivered := delivered + len(pageEnvs)
	// has_more governs cursor emission: a NEXT page in this chain exists
	// only when there are more candidates AND the delivery quota still
	// permits another page. When the quota is exhausted mid-corpus we
	// emit no cursor (the chain stops), but that stop is NOT the same as
	// genuine completion — see moreBeyondBudget below, which carries the
	// truthful "delivered N, there are more" signal (b.rgh). The engine
	// already knows this for free: the retrievalLimit = maxTotal + 1
	// probe above (saturated at MaxInt, and counted in envelopes on a
	// chunked store) makes moreCandidates true whenever a surviving probe
	// envelope exists beyond what this page delivered.
	hasMore := moreCandidates && newDelivered < maxTotal
	// moreBeyondBudget is TRUE exactly when the chain stops HERE because
	// the delivery budget is exhausted (newDelivered >= maxTotal) while
	// matching candidates remain (moreCandidates). It is the b.rgh
	// reversal of the old "quota exhaustion is a legitimate silent stop"
	// contract: truncation must announce itself. It is mutually exclusive
	// with hasMore (hasMore implies newDelivered < maxTotal), so it can
	// only be true on a terminal, cursorless page.
	moreBeyondBudget := moreCandidates && newDelivered >= maxTotal

	page := stampChain(&Page{Results: pageEnvs, HasMore: hasMore, MoreBeyondBudget: moreBeyondBudget})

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

	// SR-3.1/3.3 capture of an executed page. The page is fully assembled
	// above (Results, HasMore, TotalMatching, NextCursor); latency is
	// measured HERE so it covers entry-to-page-assembly but EXCLUDES the
	// write itself (the wrappers below are pure side effects). Two shapes:
	//
	//   - Fresh (req.Cursor == ""): InsertQueryLog writes ONE query_log row
	//     + n query_results rows in one transaction. result_count is the
	//     page's delivered count (page-1 absolute); ranks are 1..n; has_more
	//     is the page value; latency is the measured span.
	//   - Continuation (non-empty decoded request_id): AppendQueryResults
	//     appends this page's rows under the originating row, ranks
	//     continuing Delivered+1..Delivered+n, with ABSOLUTE result_count =
	//     cursor Delivered + page count and has_more = page value. latency
	//     is NEVER passed to the append API (it belongs to the fresh query).
	//     A pre-feature cursor (empty decoded request_id) skips entirely.
	//     store.ErrNotFound is silent; other failures hit logDiag only.
	//
	// Both wrappers are failure-swallowing (SR-3.4): the returned Page and
	// error are untouched regardless of write outcome. A disabled logger
	// writes nothing on either path.
	if logEnabled {
		if req.Cursor == "" {
			rec := buildQueryLogRecord(queryLogInputs{
				requestID:    requestID,
				timestamp:    refTime.Unix(),
				surface:      surface,
				text:         norm.Text,
				mode:         mode,
				filterSpec:   norm.Filter,
				k:            norm.K,
				halfLifeDays: norm.HalfLifeDays,
				intent:       intent,
				refused:      false,
				latencyMS:    time.Since(entry).Milliseconds(),
				resultCount:  int64(len(pageEnvs)),
				hasMore:      hasMore,
			})
			rows := buildQueryResultRows(pageEnvs, 1)
			swallowInsertQueryLog(ctx, s, logDiag, rec, rows)
		} else if requestID != "" {
			rows := buildQueryResultRows(pageEnvs, int64(delivered)+1)
			swallowAppendQueryResults(ctx, s, logDiag, requestID, rows, int64(newDelivered), hasMore)
		}
	}
	return page, nil
}

// QueryPageStateDir opens the store for stateDir, runs QueryPage, and
// closes. This is the seam the CLI imports so cmd/recall stays clear of
// internal/store (SR-7.1: cmd/ has zero store imports; grep-audited).
// Options forward verbatim to QueryPage so the CLI can inject the TEI
// embedder without this function knowing anything about backends.
//
// vis is the required visibility decision. The access gate
// (CheckQueryAccessStateDir, reading the database read-only) and then the
// missing-decision check both refuse before the store is opened for the
// query, so a refused call creates no database; the gate opens an
// existing one only to log a refused fresh query. QueryPage then runs
// under the gate's outcome, without running the gate again.
func QueryPageStateDir(ctx context.Context, stateDir string, req PageRequest, vis Visibility, opts ...QueryOption) (*Page, error) {
	// The access gate refuses before the store is opened.
	vis, aud, err := checkQueryAccessStateDir(ctx, stateDir, req, vis, opts)
	if err != nil {
		return nil, err
	}
	// So does a missing decision.
	if _, err := vis.StoreRestriction(); err != nil {
		return nil, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	gated := append(append([]QueryOption(nil), opts...), withoutAccessGate(aud))
	return QueryPage(ctx, s, req, vis, gated...)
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
