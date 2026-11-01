package acceptance

// Behavior tests for the recall_query MCP tool exposed by
// `recall serve`. Drives the real subprocess over the MCP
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
//        * unknown --mode value (enum enforced at the MCP boundary,
//          then reshaped to the shared CLI wording "not a
//          valid retrieval mode" — no longer a deep core reshape)
//        * k > core.MaxK
//        * cursor + text conflict (exclusivity)
//
//   3. Cursor round-trip — the target scope has more than k=4
//      corpus items; a browse at k=4 emits a page-1 envelope with
//      has_more=true + cursor set, and a page-2 envelope keyed on
//      that cursor with has_more=false and cursor ABSENT (pointer
//      omitempty). The two pages carry disjoint item-ID sets whose
//      union covers every item in the scope — the no-
//      double-delivery / no-omission invariant.
//
// The Streamable HTTP client dial + initialize handshake lives in
// mcp_helpers_test.go so the annotate suite can
// reuse it.

import (
	"context"
	"slices"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// callServedRecallQuery is only for the functional result assertions below.
// The generic MCP runner and the log-count/argument-refusal witnesses keep
// their one-attempt behavior. Every retry remains a real logged query.
func callServedRecallQuery(t *testing.T, mt *mcpTest, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	out := queryUntilProbesAnswer(t, t.Context(), "", func() testkit.MatrixOutcome {
		res := callRecallQuery(t, mt, args)
		return testkit.MatrixOutcome{Surface: testkit.StatusSurfaceMCP, Refused: res.IsError, Text: textOf(res), MCP: res}
	})
	return out.MCP
}

// TestMCPQuery_ValidBrowseReturnsResults pins scenario (a): a valid
// browse over a scope with a known corpus population returns a
// non-empty page whose envelopes carry the expected wire shape.
func TestMCPQuery_ValidBrowseReturnsResults(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	res := callServedRecallQuery(t, mt, map[string]any{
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
	t.Parallel()
	mt := startMCPServe(t)

	cases := []struct {
		name    string
		args    map[string]any
		wantSub string
	}{
		{
			// Mode enum violations are now enforced at the MCP schema
			// boundary (additionalProperties/enum enforcement), before
			// QueryFunc — not deep in the core. At the boundary the violation
			// is reshaped to the shared CLI-parity wording, so the tool error
			// reads "not a valid retrieval mode" (identical to the CLI's
			// message for the same mistake). That wording round-tripped: it
			// was the ORIGINAL pre-expectation here, restored now that
			// the reshape hook restates the boundary rejection in CLI terms.
			name:    "unknown-mode",
			args:    map[string]any{"mode": "not-a-mode", "text": "x"},
			wantSub: "not a valid retrieval mode",
		},
		{
			// core.MaxK+1 is symbolic (matching the CLI-side convention in
			// query_pagination_test.go), so this over-cap case tracks the
			// product-decided MaxK rather than a stale literal. Under the old
			// MaxK=50 a literal 999 tripped this; MaxK is now 1000, so 999 is
			// legal and only core.MaxK+1 exceeds the cap.
			name:    "k-over-cap",
			args:    map[string]any{"mode": "browse", "k": core.MaxK + 1},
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
	survivor := callServedRecallQuery(t, mt, map[string]any{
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

// TestMCPQuery_KAtNewCapAccepted is the accepted-side regression pin for
// the MaxK 50→1000 raise on the MCP surface. It is the fails-before /
// passes-after twin of the CLI-side pin, so the decision is pinned on
// BOTH co-equal surfaces per the surface-parity rule
// (docs/architecture/engineering-best-practices.md): a browse at
// k=core.MaxK (=1000) now succeeds with IsError=false and returns a
// well-formed page. Under the OLD MaxK=50 this exact call would have been
// rejected with IsError=true ("k must be <=") — so the assertion below
// witnesses the raise. (The value is symbolic: it tracks core.MaxK, not a
// literal 1000, so it stays correct if the cap moves again.)
func TestMCPQuery_KAtNewCapAccepted(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	res := callServedRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"k":      core.MaxK,
	})
	if res.IsError {
		t.Fatalf("browse at k=core.MaxK (%d) returned IsError=true; want acceptance "+
			"under the raised cap (old MaxK=50 would have rejected this). payload=%s",
			core.MaxK, textOf(res))
	}
	page := decodePage(t, res)
	if len(page.Results) == 0 {
		t.Fatalf("browse at k=core.MaxK returned 0 results; expected the scope population")
	}
}

// TestMCPQuery_CursorRoundTrip pins scenario (c): a k=4 browse over
// ChannelSecTriageRing (7 items) walks in exactly two pages with
// disjoint item-ID sets whose union covers the full scope population.
// The final page must serialize with the cursor field ABSENT — a
// nil NextCursor pointer, matched by a JSON payload that does not
// carry the `"cursor"` key.
func TestMCPQuery_CursorRoundTrip(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	baseArgs := map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"k":      4,
	}

	// Page 1: fresh query, non-empty, must carry a cursor and
	// has_more=true (7 items > k=4).
	res1 := callServedRecallQuery(t, mt, baseArgs)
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
	res2 := callServedRecallQuery(t, mt, map[string]any{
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
	// the contract pin: the final-page JSON must omit the cursor key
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
			t.Errorf("page 2 results[%d]: item_id %d also appeared on page 1 (no double delivery)",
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

// intentRequiredSubstr is the fresh-query intent-required refusal
// substring the handler emits BEFORE QueryFunc when a cursorless
// recall_query arrives with an absent, empty, or whitespace-only intent.
// Pinned as a substring (not full-string equality) so a future suffix
// tweak to the guidance does not break these tests while the contract —
// the message NAMES intent and says it is required on fresh queries —
// stays asserted.
const intentRequiredSubstr = "intent is required on fresh queries"

// cursorExclusiveRemove is the cursor-exclusivity refusal up to its
// offender list, after each surface's own prefix.
const cursorExclusiveRemove = "cursor is exclusive with fresh-query parameters; remove: "

// TestMCPQuery_FreshIntentRequired_RejectsWithoutInvokingQuery pins the
// The intent-required contract on the MCP surface: a FRESH (cursorless)
// recall_query whose intent is absent, empty, or whitespace-only is
// refused with IsError=true and a message naming intent — and the refusal
// happens BEFORE QueryFunc, so no query runs and no query_log row is
// written. The three cases use callRecallQueryRaw so the harness does NOT
// substitute the default intent on their behalf (the opt-out seam); each
// asserts no query_log row was persisted for the (never minted) request.
//
// "No QueryFunc invoked" is proven structurally: the refusal is emitted
// by the handler ahead of the query closure (a fresh row is written only
// inside QueryFunc), so a surviving-and-empty query_log after the refusal
// is the witness that the closure never ran. The subprocess must also
// stay live — a following defaulted call still succeeds.
func TestMCPQuery_FreshIntentRequired_RejectsWithoutInvokingQuery(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)
	ctx := context.Background()

	cases := []struct {
		name string
		args map[string]any
	}{
		{
			// intent key entirely absent from the fresh args.
			name: "absent",
			args: map[string]any{"mode": "browse", "source": testkit.SourceSlackfake, "scope": testkit.ChannelSecTriageRing},
		},
		{
			// intent present but empty string.
			name: "empty",
			args: map[string]any{"mode": "browse", "source": testkit.SourceSlackfake, "scope": testkit.ChannelSecTriageRing, "intent": ""},
		},
		{
			// intent present but only whitespace (trimmed-empty).
			name: "whitespace",
			args: map[string]any{"mode": "browse", "source": testkit.SourceSlackfake, "scope": testkit.ChannelSecTriageRing, "intent": "   \t  "},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			res := callRecallQueryRaw(t, mt, tc.args)
			if !res.IsError {
				t.Fatalf("fresh recall_query with %s intent: IsError=false; want a refusal (payload=%s)",
					tc.name, textOf(res))
			}
			body := textOf(res)
			if !strings.Contains(body, intentRequiredSubstr) {
				t.Errorf("refusal text = %q; want it to name intent via %q", body, intentRequiredSubstr)
			}
		})
	}

	// No QueryFunc ran on any of the three refusals: the shared query_log
	// carries no row. Reading the whole table (this is a fresh state dir
	// dedicated to this test) and finding it empty proves the refusals
	// fired ahead of the query closure — the closure is the sole writer of
	// a fresh row.
	rows, err := testkit.ReadQueryLogStateDir(ctx, mt.StateDir)
	if err != nil {
		t.Fatalf("ReadQueryLogStateDir: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("query_log has %d row(s) after intent-required refusals; want 0 "+
			"(refusal must precede QueryFunc, the sole fresh-row writer)", len(rows))
	}

	// Proof of life: a defaulted fresh call (intent supplied by the
	// harness seam) still succeeds after the three refusals.
	survivor := decodePage(t, callServedRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
	}))
	if len(survivor.Results) == 0 {
		t.Fatalf("survivor browse returned 0 results; session appears wedged after refusals")
	}
}

// TestQueryCursorOffenders_SameOrderOnBothSurfaces sends one cursor with
// fresh parameters out of canonical order (intent included, a fresh-query
// parameter forbidden on a continuation) to `recall query` and to
// recall_query on one serve, and pins that both name the same offenders in
// the same canonical order. These names are spelled alike on both surfaces
// apart from the CLI's "--"; each surface's full list is pinned in
// cmd/recall and internal/mcp. Uses callRecallQueryRaw so the harness does
// not strip or insert intent.
func TestQueryCursorOffenders_SameOrderOnBothSurfaces(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)
	const (
		cursor = "not-a-real-cursor"
		intent = "why is this here"
		after  = "2026-01-01T00:00:00Z"
		mode   = "lexical"
	)
	want := []string{"mode", "after", "author", "intent"}

	cli := runRecallCLI(t, mt.StateDir, []string{"query", "--cursor", cursor,
		"--intent", intent, "--after", after, "--author", testkit.ContractPosterID, "--mode", mode})
	cliList, ok := strings.CutPrefix(strings.TrimSuffix(cli.stderr, "\n"), testkit.CLIRefusalPrefix+"--"+cursorExclusiveRemove)
	if cli.exitCode == 0 || cli.stdout != "" || !ok {
		t.Fatalf("CLI: exit %d, stdout %q, stderr %q; want the cursor-exclusivity refusal", cli.exitCode, cli.stdout, cli.stderr)
	}
	var cliNames []string
	for _, flag := range strings.Split(cliList, ", ") {
		cliNames = append(cliNames, strings.TrimPrefix(flag, "--"))
	}

	res := callRecallQueryRaw(t, mt, map[string]any{
		"cursor": cursor,
		"intent": intent,
		"after":  after,
		"author": testkit.ContractPosterID,
		"mode":   mode,
	})
	mcpList, ok := strings.CutPrefix(textOf(res), toolQuery+": "+cursorExclusiveRemove)
	if !res.IsError || !ok {
		t.Fatalf("MCP: IsError=%v, text %q; want the cursor-exclusivity refusal", res.IsError, textOf(res))
	}
	mcpNames := strings.Split(mcpList, ", ")

	if !slices.Equal(cliNames, want) || !slices.Equal(mcpNames, want) {
		t.Errorf("offenders: CLI %q, MCP %q; want both %q", cliNames, mcpNames, want)
	}
}

// TestMCPQuery_FreshIntent_RoundTripsToQueryLogTrimmed pins the
// happy path on the MCP surface: a fresh recall_query carrying an
// explicit, whitespace-PADDED intent succeeds, and the EXACT trimmed
// intent lands in query_log.intent — located by the request_id the page
// echoed and read back through the typed testkit reader against the
// harness state dir. Whitespace padding proves the core trims before
// persisting.
//
// The intent string is authored inline (not a corpus/testkit literal) —
// it is a fresh diagnostic question, disjoint from the corpus, so it is
// not subject to the corpus-literal deny-set and (unlike
// testkit.DefaultMCPIntent) is not a testkit-authored constant. Choosing
// a value distinct from DefaultMCPIntent also proves the caller's
// explicit intent wins over the harness default.
func TestMCPQuery_FreshIntent_RoundTripsToQueryLogTrimmed(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)
	ctx := context.Background()

	const (
		intentTrimmed = "which service owns the triage ring rotation"
		intentPadded  = "  \t" + intentTrimmed + "  \n"
	)

	args := map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"intent": intentPadded,
	}
	out := loggedQueryUntilProbesAnswer(t, ctx, mt.StateDir, true, "", func() testkit.MatrixOutcome {
		// Replay exactly these raw arguments, preserving the padded intent.
		res := callRecallQueryRaw(t, mt, args)
		o := testkit.MatrixOutcome{Surface: testkit.StatusSurfaceMCP, Refused: res.IsError, MCP: res}
		if res.IsError {
			o.Text = textOf(res)
		} else {
			o.Page = decodePage(t, res)
		}
		return o
	})
	res := out.MCP
	page := decodePage(t, res)
	if page.RequestID == nil {
		t.Fatalf("fresh query response carries no request_id; a fresh query mints one")
	}
	requestID := *page.RequestID

	row, found, err := testkit.ReadQueryLogByRequestIDStateDir(ctx, mt.StateDir, requestID)
	if err != nil {
		t.Fatalf("ReadQueryLogByRequestIDStateDir: %v", err)
	}
	if !found {
		t.Fatalf("no query_log row carries the echoed request_id %q", requestID)
	}
	if !row.Intent.Valid {
		t.Fatalf("row intent = NULL; want the trimmed intent %q persisted", intentTrimmed)
	}
	if row.Intent.String != intentTrimmed {
		t.Errorf("row intent = %q; want padded intent stored TRIMMED as %q", row.Intent.String, intentTrimmed)
	}
	all, err := testkit.ReadQueryLogStateDir(ctx, mt.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range all {
		if !attempt.Intent.Valid || attempt.Intent.String != intentTrimmed {
			t.Errorf("attempt %s intent = %+v; want exact trimmed %q", attempt.RequestID, attempt.Intent, intentTrimmed)
		}
	}
	// Sanity: the persisted value carries no leading/trailing whitespace.
	if strings.TrimSpace(row.Intent.String) != row.Intent.String {
		t.Errorf("row intent = %q retains surrounding whitespace; want trimmed", row.Intent.String)
	}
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
