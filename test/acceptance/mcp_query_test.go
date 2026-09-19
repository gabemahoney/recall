package acceptance

// Behavior tests for the recall_query MCP tool exposed by
// `recall serve` (SR-7.1, E10 Task 2 subtask an —
// t3.o7w.w7.kw.an.md). Drives the real subprocess over the MCP
// Streamable HTTP transport via the modelcontextprotocol/go-sdk
// client, exercising the same code path an on-box agent would.
//
// Coverage pins:
//
//   1. Valid browse query — returns a well-formed page whose
//      envelopes carry an internal item ID and (JSON-encoded) score.
//      The corpus fixture is seeded via testkit.Load; no corpus
//      literals appear in this file (scope constants come from
//      testkit.ChannelSecTriageRing).
//
//   2. Invalid arguments — three surface-validation branches each
//      return CallToolResult.IsError=true with a self-descriptive
//      message. The subprocess must remain live across all three
//      calls, proving the handlers do not panic:
//        * unknown --mode value (UnknownModeError reshape)
//        * k > core.MaxK
//        * cursor + text conflict (SR-5.4 exclusivity)
//
//   3. Cursor round-trip — the target scope has more than k=4
//      corpus items; a browse at k=4 emits a page-1 envelope with
//      has_more=true + cursor set, and a page-2 envelope keyed on
//      that cursor with has_more=false and cursor ABSENT (pointer
//      omitempty). The two pages carry disjoint item-ID sets whose
//      union covers every item in the scope — the SR-5.4 no-
//      double-delivery / no-omission invariant.
//
// The Streamable HTTP client dial + initialize handshake lives in
// mcp_helpers_test.go so the annotate suite (t3.o7w.w7.kw.y1) can
// reuse it.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestMCPQuery_ValidBrowseReturnsResults pins scenario (a): a valid
// browse over a scope with a known corpus population returns a
// non-empty page whose envelopes carry the expected wire shape.
func TestMCPQuery_ValidBrowseReturnsResults(t *testing.T) {
	mt := startMCPServe(t)

	res := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	})
	page := decodePage(t, res)

	if len(page.Results) == 0 {
		t.Fatalf("expected non-empty page.Results for browse(%s); got 0",
			testkit.ChannelSecTriageRing)
	}
	for i, env := range page.Results {
		// Every browse envelope carries exactly one constituent (the
		// item itself); that constituent's ItemID must be a valid
		// internal ID (> 0).
		if len(env.Constituents) == 0 {
			t.Errorf("results[%d]: no constituents", i)
			continue
		}
		if env.Constituents[0].ItemID <= 0 {
			t.Errorf("results[%d]: item_id = %d, want > 0", i, env.Constituents[0].ItemID)
		}
	}

	// The score field is always emitted (no omitempty), so a decode
	// success is sufficient to prove "score present" — but the raw
	// TextContent is also byte-verified here as a belt-and-braces
	// pin against a future codec regression that silently drops it.
	if body := textOf(res); !strings.Contains(body, `"score"`) {
		t.Errorf("expected \"score\" key in serialized page JSON; got:\n%s", body)
	}
	if !strings.Contains(textOf(res), `"item_id"`) {
		t.Errorf("expected \"item_id\" key in serialized page JSON; got:\n%s", textOf(res))
	}
}

// TestMCPQuery_InvalidArgumentsReturnIsError pins scenario (b): each
// of three surface-validation cases returns IsError=true with a
// helpful message, and the subprocess survives the sequence so a
// following valid call still succeeds (proving no handler-side
// panic wedged the session).
func TestMCPQuery_InvalidArgumentsReturnIsError(t *testing.T) {
	mt := startMCPServe(t)

	cases := []struct {
		name    string
		args    map[string]any
		wantSub string
	}{
		{
			name:    "unknown-mode",
			args:    map[string]any{"mode": "not-a-mode", "text": "x"},
			wantSub: "not a valid retrieval mode",
		},
		{
			name:    "k-over-cap",
			args:    map[string]any{"mode": "browse", "k": 999},
			wantSub: "k must be <=",
		},
		{
			name:    "cursor-conflicts-text",
			args:    map[string]any{"cursor": "not-a-real-cursor", "text": "hello"},
			wantSub: "cursor is exclusive with fresh-query parameters",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			res := callRecallQuery(t, mt, tc.args)
			if !res.IsError {
				t.Fatalf("expected IsError=true; got IsError=false payload=%s", textOf(res))
			}
			body := textOf(res)
			if body == "" {
				t.Fatalf("expected non-empty error TextContent; got none")
			}
			if !strings.Contains(body, tc.wantSub) {
				t.Errorf("error text = %q; want it to contain %q", body, tc.wantSub)
			}
		})
	}

	// Survivor call: the session and the subprocess must still be
	// serving after the three bad calls above. A panic on any invalid
	// path would have wedged the sdk.Server.Run for this session; a
	// successful browse here is the proof of life.
	survivor := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	})
	if survivor.IsError {
		t.Fatalf("survivor call failed after invalid-argument sequence: %s", textOf(survivor))
	}
	page := decodePage(t, survivor)
	if len(page.Results) == 0 {
		t.Fatalf("survivor browse returned 0 results; session appears wedged")
	}
}

// TestMCPQuery_CursorRoundTrip pins scenario (c): a k=4 browse over
// ChannelSecTriageRing (7 items) walks in exactly two pages with
// disjoint item-ID sets whose union covers the full scope population.
// The final page must serialize with the cursor field ABSENT — a
// nil NextCursor pointer, matched by a JSON payload that does not
// carry the `"cursor"` key.
func TestMCPQuery_CursorRoundTrip(t *testing.T) {
	mt := startMCPServe(t)

	baseArgs := map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"k":      4,
	}

	// Page 1: fresh query, non-empty, must carry a cursor and
	// has_more=true (7 items > k=4).
	res1 := callRecallQuery(t, mt, baseArgs)
	page1 := decodePage(t, res1)
	if !page1.HasMore {
		t.Fatalf("page 1: has_more = false; want true (%d items > k=4)", len(page1.Results))
	}
	if page1.NextCursor == nil || *page1.NextCursor == "" {
		t.Fatalf("page 1: missing NextCursor; expected non-empty resume token")
	}
	if len(page1.Results) == 0 {
		t.Fatalf("page 1: empty Results")
	}

	// Page 2: cursor-only resume. Any fresh-query parameter co-set
	// with cursor is rejected by the surface validator, so we pass
	// exactly cursor.
	res2 := callRecallQuery(t, mt, map[string]any{
		"cursor": *page1.NextCursor,
	})
	page2 := decodePage(t, res2)
	if page2.HasMore {
		t.Fatalf("page 2: has_more = true; want false (7 - 4 = 3 remaining < k=4)")
	}
	if page2.NextCursor != nil {
		t.Fatalf("page 2: NextCursor = %q; want nil (final-page cursor MUST be absent)", *page2.NextCursor)
	}
	if len(page2.Results) == 0 {
		t.Fatalf("page 2: empty Results; expected the remaining scope items")
	}
	// SR-5.4 pin: the final-page JSON must omit the cursor key
	// entirely (omitempty on the NextCursor *string). A codec
	// regression that emits "cursor":null would silently break
	// downstream agents that gate on key presence.
	if body := textOf(res2); strings.Contains(body, `"cursor"`) {
		t.Errorf("final page JSON contains \"cursor\" key; want ABSENT. Payload:\n%s", body)
	}

	// Disjoint page assertion — collect internal item IDs across
	// both pages via the first-constituent slot (browse envelopes
	// are singletons).
	seen := map[int64]int{}
	for i, env := range page1.Results {
		if len(env.Constituents) == 0 {
			t.Fatalf("page 1 results[%d]: no constituents", i)
		}
		seen[env.Constituents[0].ItemID] = 1
	}
	for i, env := range page2.Results {
		if len(env.Constituents) == 0 {
			t.Fatalf("page 2 results[%d]: no constituents", i)
		}
		id := env.Constituents[0].ItemID
		if _, dup := seen[id]; dup {
			t.Errorf("page 2 results[%d]: item_id %d also appeared on page 1 (SR-5.4 no double delivery)",
				i, id)
		}
		seen[id] = 2
	}

	// Union pin: the target scope has exactly the items enumerated by
	// the testkit fixture registry. The two pages together must cover
	// every one of them (no omission).
	expectedIDs := scopeItemIDs(t, testkit.ChannelSecTriageRing)
	if len(expectedIDs) == 0 {
		t.Fatalf("no fixture items resolved for scope %q; testkit registry drift?",
			testkit.ChannelSecTriageRing)
	}
	if got, want := len(seen), len(expectedIDs); got != want {
		t.Errorf("union of page 1 + page 2 delivered %d unique item IDs; want %d "+
			"(scope %q)", got, want, testkit.ChannelSecTriageRing)
	}
	for id := range expectedIDs {
		if _, ok := seen[id]; !ok {
			t.Errorf("scope item id=%d missing from union of pages", id)
		}
	}

	// A third cursor-fed call on the terminal cursor is not defined;
	// the client should walk to has_more=false and stop, which is
	// exactly what this test does.
}

// scopeItemIDs enumerates the internal item IDs of every corpus item
// whose Scope matches the given channel. Loads a fresh testkit Handle
// off to the side so the assertion does not depend on the
// subprocess's opened database (which the test has no direct handle
// to). Deterministic because testkit.Load ingests the corpus in a
// fixed filename-then-line order and store.Store assigns internal
// IDs from a monotonic sequence — the mirrored Load reproduces the
// subprocess DB's exact ID assignment. The mirror MUST NOT pass a
// Channels filter: filtering shrinks the ingest set and shifts the
// remaining IDs relative to the subprocess's full-corpus DB.
func scopeItemIDs(t *testing.T, scope string) map[int64]struct{} {
	t.Helper()
	h := testkit.Load(t)
	defer func() { _ = h.Close() }()
	out := map[int64]struct{}{}
	for _, it := range h.Items {
		if it.Scope == scope {
			out[it.ID] = struct{}{}
		}
	}
	return out
}
