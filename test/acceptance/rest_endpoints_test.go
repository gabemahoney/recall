package acceptance

// Endpoint-behavior tests for the loopback REST surface exposed by
// `recall serve` (SR-7.1, SR-7.2, E10 Task 3 subtask 88 —
// t3.o7w.w7.ox.88.md). Drives the real subprocess over the loopback
// TCP listener via the shared restTest harness, exercising the same
// code path an on-box operator would with curl.
//
// Coverage pins (mapping to the ticket's DELIVERABLE bullets):
//
//   (a) Happy paths:
//         POST /v1/query with mode=browse over a testkit-seeded scope
//         returns 200 + application/json + a non-empty core.Page whose
//         envelopes carry the internal item IDs the fixture registry
//         resolves.
//
//         POST /v1/annotate against a corpus item (source + external_id
//         form) attaches a tag; the annotation is then visible via a
//         follow-up POST /v1/query whose filters[] carries the same
//         key. This is the "annotate → filtered query" acceptance path.
//
//   (b) Malformed / empty / unknown-field bodies each surface as 400
//         with a JSON {"error": "..."} envelope. Cursor + fresh-query-
//         parameter conflict surfaces as 400 with an offender list.
//
//   (c) Non-POST verbs on both routes return 405 with Allow: POST and
//         the shared JSON error envelope. Two verbs (GET + DELETE) are
//         probed against each route.
//
//   (d) Core-validation 400s: bad mode (UnknownModeError), k > MaxK
//         (surface bound), bad RFC3339 in `after` (parseRFC3339 error).
//
// No corpus literals appear here — item identity flows from
// testkit.Source*, testkit.Channel*, and testkit.Item* constants. The
// happy-path query assertion re-derives the expected item-ID set by
// mirroring testkit.Load off to the side (same discipline as
// scopeItemIDs in mcp_query_test.go).

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// TestRESTQuery_BrowseHappyPath pins deliverable (a) first-half: a
// browse-mode POST /v1/query returns 200 + application/json + a page
// whose envelopes carry the expected fixture item IDs. Browse mode is
// used so no embedder is required — the serve subprocess degrades the
// embedder resolver cleanly (see serveEnv in serve_lifecycle_test.go)
// and semantic / hybrid modes would trip that path.
func TestRESTQuery_BrowseHappyPath(t *testing.T) {
	rt := startRESTServe(t)

	body := map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	}
	resp := restJSON(t, rt, restQueryPath, body)
	page := decodePageBody(t, resp)

	if len(page.Results) == 0 {
		t.Fatalf("expected non-empty page.Results for browse(%s); got 0",
			testkit.ChannelSecTriageRing)
	}
	seen := map[int64]struct{}{}
	for i, env := range page.Results {
		if len(env.Constituents) == 0 {
			t.Errorf("results[%d]: no constituents", i)
			continue
		}
		id := env.Constituents[0].ItemID
		if id <= 0 {
			t.Errorf("results[%d]: item_id = %d, want > 0", i, id)
		}
		seen[id] = struct{}{}
	}

	// Union pin: the returned page must be a subset of the fixture's
	// enumerated scope items (default k covers the full 7-item scope
	// in a single page). Reusing scopeItemIDs from mcp_query_test.go
	// keeps the fixture-vs-page ID contract enforced in one place.
	expected := scopeItemIDs(t, testkit.ChannelSecTriageRing)
	if len(expected) == 0 {
		t.Fatalf("no fixture items resolved for scope %q; testkit registry drift?",
			testkit.ChannelSecTriageRing)
	}
	for id := range seen {
		if _, ok := expected[id]; !ok {
			t.Errorf("page item_id=%d is not in fixture scope %q",
				id, testkit.ChannelSecTriageRing)
		}
	}
}

// TestRESTAnnotate_HappyPathVisibleViaFilteredQuery pins deliverable
// (a) second-half: POST /v1/annotate attaches a tag to a corpus item;
// a subsequent POST /v1/query with a filters[] entry keyed on that tag
// returns the same item. This is the round-trip contract between the
// two REST routes.
func TestRESTAnnotate_HappyPathVisibleViaFilteredQuery(t *testing.T) {
	rt := startRESTServe(t)

	// Kept distinct from every fixture constant so the follow-up
	// filter matches only the row this test wrote.
	const tag = "e10-rest-endpoint-tag"

	annResp := restJSON(t, rt, restAnnotatePath, map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": testkit.ItemInfraOncallBoot,
		"tags":        []string{tag},
	})
	ann := decodeAnnotateBody(t, annResp)
	if ann.ItemID <= 0 {
		t.Fatalf("annotate item_id = %d; want > 0", ann.ItemID)
	}
	if len(ann.NewTags) != 1 || ann.NewTags[0] != tag {
		t.Errorf("NewTags = %v; want [%q]", ann.NewTags, tag)
	}

	// Follow-up filtered query: the bare-key predicate (no value) is
	// the SR-1.6 marker form (any-value key-exists). The tag we just
	// wrote is unique to this test so it must return the item.
	qResp := restJSON(t, rt, restQueryPath, map[string]any{
		"filters": []map[string]any{{"key": tag}},
	})
	page := decodePageBody(t, qResp)
	if !pageContainsItem(page, ann.ItemID) {
		t.Errorf("filtered query for %q did not return item_id=%d; got %s",
			tag, ann.ItemID, itemIDsOf(page))
	}
}

// TestRESTQuery_MalformedBodiesReturn400 pins deliverable (b) for
// POST /v1/query: three body-decode failure modes each return 400 with
// a JSON {"error": "..."} envelope.
func TestRESTQuery_MalformedBodiesReturn400(t *testing.T) {
	rt := startRESTServe(t)

	cases := []struct {
		name    string
		body    []byte
		wantSub string
	}{
		{
			// Truncated / structurally invalid JSON.
			name:    "malformed_json",
			body:    []byte(`{"mode":"browse"`),
			wantSub: "invalid JSON body",
		},
		{
			// Empty body — decoder returns io.EOF, which the handler
			// reshapes as "invalid JSON body".
			name:    "empty_body",
			body:    []byte(``),
			wantSub: "invalid JSON body",
		},
		{
			// Unknown field — DisallowUnknownFields is on so a typo in
			// a field name surfaces loudly rather than being silently
			// dropped.
			name:    "unknown_field",
			body:    []byte(`{"totally-not-a-field":true}`),
			wantSub: "unknown field",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp := restRaw(t, rt, http.MethodPost, restQueryPath, tc.body, "application/json")
			if resp.Status != http.StatusBadRequest {
				t.Fatalf("status = %d; want %d\n--- body ---\n%s",
					resp.Status, http.StatusBadRequest, string(resp.Body))
			}
			msg := decodeErrorField(t, resp)
			if !strings.Contains(msg, tc.wantSub) {
				t.Errorf("error = %q; want it to contain %q", msg, tc.wantSub)
			}
		})
	}
}

// TestRESTQuery_CursorConflictReturns400WithOffenders pins the SR-5.4
// cursor-exclusivity branch: when cursor is set alongside a fresh-
// query parameter (text) the handler must return 400 naming the
// offender so the caller can drop exactly the wrong field. Multiple
// offenders are also probed to prove the join order stays stable.
func TestRESTQuery_CursorConflictReturns400WithOffenders(t *testing.T) {
	rt := startRESTServe(t)

	resp := restJSON(t, rt, restQueryPath, map[string]any{
		"cursor": "not-a-real-cursor",
		"text":   "hello",
		"mode":   "lexical",
	})
	if resp.Status != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400\n--- body ---\n%s",
			resp.Status, string(resp.Body))
	}
	msg := decodeErrorField(t, resp)
	if !strings.Contains(msg, "cursor is exclusive with fresh-query parameters") {
		t.Errorf("error = %q; want it to explain cursor exclusivity", msg)
	}
	for _, offender := range []string{"text", "mode"} {
		if !strings.Contains(msg, offender) {
			t.Errorf("error = %q; want it to name offender %q", msg, offender)
		}
	}
}

// TestRESTQuery_CoreValidationReturns400 pins deliverable (d): three
// surface-validation branches on POST /v1/query all return 400 with
// self-descriptive messages.
func TestRESTQuery_CoreValidationReturns400(t *testing.T) {
	rt := startRESTServe(t)

	cases := []struct {
		name    string
		body    map[string]any
		wantSub string
	}{
		{
			// Unknown mode via core.UnknownModeError, reshape in
			// classifyQueryError.
			name:    "bad_mode",
			body:    map[string]any{"mode": "not-a-mode", "text": "x"},
			wantSub: "not a valid retrieval mode",
		},
		{
			// k > core.MaxK (50); the handler rejects at the surface.
			name:    "k_over_cap",
			body:    map[string]any{"mode": "browse", "k": core.MaxK + 1},
			wantSub: "k must be <=",
		},
		{
			// Bad RFC3339 in `after` — parseRFC3339 names the field so
			// the caller can locate the offending timestamp.
			name:    "bad_rfc3339_after",
			body:    map[string]any{"mode": "browse", "after": "not-a-timestamp"},
			wantSub: "after: not a valid RFC3339 timestamp",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp := restJSON(t, rt, restQueryPath, tc.body)
			if resp.Status != http.StatusBadRequest {
				t.Fatalf("status = %d; want 400\n--- body ---\n%s",
					resp.Status, string(resp.Body))
			}
			msg := decodeErrorField(t, resp)
			if !strings.Contains(msg, tc.wantSub) {
				t.Errorf("error = %q; want it to contain %q", msg, tc.wantSub)
			}
		})
	}
}

// TestRESTRoutes_NonPOSTReturns405WithAllow pins deliverable (c):
// every non-POST verb on either route returns 405 with the Allow
// header pinned to POST and the shared JSON error envelope. Two verbs
// (GET + DELETE) are probed against each route so a future refactor
// that special-cases GET (e.g., for a browser probe) is caught.
func TestRESTRoutes_NonPOSTReturns405WithAllow(t *testing.T) {
	rt := startRESTServe(t)

	verbs := []string{http.MethodGet, http.MethodDelete}
	paths := []string{restQueryPath, restAnnotatePath}
	for _, path := range paths {
		for _, verb := range verbs {
			verb, path := verb, path
			t.Run(verb+"_"+strings.TrimPrefix(path, "/v1/"), func(t *testing.T) {
				resp := restRaw(t, rt, verb, path, nil, "")
				if resp.Status != http.StatusMethodNotAllowed {
					t.Fatalf("status = %d; want %d\n--- body ---\n%s",
						resp.Status, http.StatusMethodNotAllowed, string(resp.Body))
				}
				if got := resp.Header.Get("Allow"); got != http.MethodPost {
					t.Errorf("Allow = %q; want %q", got, http.MethodPost)
				}
				msg := decodeErrorField(t, resp)
				if !strings.Contains(msg, "method not allowed") {
					t.Errorf("error = %q; want it to explain 405", msg)
				}
			})
		}
	}
}

// --- SR-5.4 optional `intent` diagnostic parameter (t3.vfd.g3.zy.9c) ---
//
// The landed implementation adds an optional `intent` JSON field to the
// query request; the handler forwards it raw to core.PageRequest.Intent
// (trim + empty⇒NULL are the core's job) and it is recorded ONLY in
// query_log.intent. Non-empty intent joins the cursor-exclusivity
// offender list under the existing 400 shape. These tests drive the real
// serve subprocess over loopback (raw map[string]any bodies via restJSON,
// error text via decodeErrorField — deliberately raw-body so this suite
// does not depend on any testkit request-type change) and read the
// persisted intent back through the typed state-dir reader.
//
// The row is located by the request_id the browse response echoes (never
// by table index or row count — several surfaces write into the same
// shared query_log under one resident serve process, so index order is
// meaningless), mirroring query_log_surfaces_test.go. NULL is asserted via
// sql.NullString.Valid, the exact string via .String.
//
// These intent literals are diagnostic strings authored for this test, NOT
// corpus data; they share no substring with any testkit constant or corpus
// text fragment, so SR-10.1's no-corpus-literals-outside-testkit lint stays
// green (they are not in the deny-set).

// restIntentBrowseRow drives one fresh browse query carrying the given body
// (the caller sets or omits `intent`) through POST /v1/query, then returns
// the single persisted query_log row located by the echoed request_id. It
// fails the test if the response omits a request_id or no row carries it.
func restIntentBrowseRow(t *testing.T, rt *restTest, body map[string]any) testkit.QueryLogEntry {
	t.Helper()
	resp := restJSON(t, rt, restQueryPath, body)
	page := decodePageBody(t, resp)
	if page.RequestID == nil {
		t.Fatalf("browse response omitted request_id; a fresh query mints one (SR-2.1)")
	}
	requestID := *page.RequestID

	row, found, err := testkit.ReadQueryLogByRequestIDStateDir(
		context.Background(), rt.StateDir, requestID)
	if err != nil {
		t.Fatalf("ReadQueryLogByRequestIDStateDir(%q): %v", requestID, err)
	}
	if !found {
		t.Fatalf("no query_log row carries the echoed request_id %q", requestID)
	}
	return row
}

// TestRESTQuery_IntentLandsInQueryLog pins the SR-5.4 happy path: an
// `intent` in the body is accepted (200) and the exact string lands in
// query_log.intent, read back through the typed state-dir reader.
func TestRESTQuery_IntentLandsInQueryLog(t *testing.T) {
	rt := startRESTServe(t)

	// A diagnostic intent string authored for this test — deliberately
	// distinct from every testkit constant and corpus text fragment so the
	// SR-10.1 lint has nothing to match.
	const intent = "rest-intent-diagnostic-followup-after-oncall-escalation"

	row := restIntentBrowseRow(t, rt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"intent": intent,
	})
	if !row.Intent.Valid {
		t.Fatalf("query_log.intent = NULL; want the forwarded intent string %q", intent)
	}
	if row.Intent.String != intent {
		t.Errorf("query_log.intent = %q; want the exact forwarded string %q",
			row.Intent.String, intent)
	}
}

// TestRESTQuery_IntentNullWhenAbsentOrBlank pins the two NULL branches: a
// body without `intent` and a body whose `intent` is empty/whitespace both
// persist SQL NULL (sql.NullString.Valid == false) — the core trims and
// maps empty-after-trim to NULL. Each case is a distinct fresh query with
// its own echoed request_id, so the rows never collide.
func TestRESTQuery_IntentNullWhenAbsentOrBlank(t *testing.T) {
	rt := startRESTServe(t)

	cases := []struct {
		name string
		body map[string]any
	}{
		{
			name: "absent",
			body: map[string]any{
				"mode":   "browse",
				"source": testkit.SourceSlackfake,
				"scope":  testkit.ChannelSecTriageRing,
			},
		},
		{
			name: "empty_string",
			body: map[string]any{
				"mode":   "browse",
				"source": testkit.SourceSlackfake,
				"scope":  testkit.ChannelSecTriageRing,
				"intent": "",
			},
		},
		{
			name: "whitespace_only",
			body: map[string]any{
				"mode":   "browse",
				"source": testkit.SourceSlackfake,
				"scope":  testkit.ChannelSecTriageRing,
				"intent": "   \t  ",
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			row := restIntentBrowseRow(t, rt, tc.body)
			if row.Intent.Valid {
				t.Errorf("query_log.intent = %q (Valid); want SQL NULL for %s body",
					row.Intent.String, tc.name)
			}
		})
	}
}

// TestRESTQuery_IntentWithCursorReturns400 pins the cursor-exclusivity
// branch for `intent`: a non-empty intent alongside a cursor is a fresh-
// query parameter conflict, so the handler returns 400 under the existing
// cursor-exclusivity error shape, naming `intent` among the offenders.
func TestRESTQuery_IntentWithCursorReturns400(t *testing.T) {
	rt := startRESTServe(t)

	resp := restJSON(t, rt, restQueryPath, map[string]any{
		"cursor": "not-a-real-cursor",
		"intent": "rest-intent-diagnostic-should-be-rejected-with-cursor",
	})
	if resp.Status != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400\n--- body ---\n%s",
			resp.Status, string(resp.Body))
	}
	msg := decodeErrorField(t, resp)
	if !strings.Contains(msg, "cursor is exclusive with fresh-query parameters") {
		t.Errorf("error = %q; want it to explain cursor exclusivity", msg)
	}
	if !strings.Contains(msg, "intent") {
		t.Errorf("error = %q; want it to name offender %q", msg, "intent")
	}
}

// TestRESTAnnotate_MalformedBodyReturns400 mirrors the query malformed-
// body pin on the annotate route so the error envelope contract is
// enforced on BOTH surfaces (a route-scoped regression that only
// affects one handler is otherwise invisible to the query-side test).
func TestRESTAnnotate_MalformedBodyReturns400(t *testing.T) {
	rt := startRESTServe(t)

	resp := restRaw(t, rt, http.MethodPost, restAnnotatePath, []byte(`{`), "application/json")
	if resp.Status != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400\n--- body ---\n%s",
			resp.Status, string(resp.Body))
	}
	msg := decodeErrorField(t, resp)
	if !strings.Contains(msg, "invalid JSON body") {
		t.Errorf("error = %q; want it to contain %q", msg, "invalid JSON body")
	}
}
