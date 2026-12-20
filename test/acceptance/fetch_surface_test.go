package acceptance

// Fetch acceptance through real CLI, HTTP MCP and stdio binaries: bounded
// reconstruction, exact rendering/parity, durable rejection evidence, discovery
// and availability. Core codec/packing details and caller mutations live elsewhere.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

func startFetchSurface(t *testing.T) (testkit.FetchSurfaceFixture, *testkit.ServeHarness) {
	t.Helper()
	f := testkit.LoadFetchSurfaceCorpus(t)
	requireNoServeWork(t, f.Handle.Store)
	if err := f.Handle.Close(); err != nil {
		t.Fatal(err)
	}
	// Disabled enforcement lets the raw stdio helper use its absent caller.
	// Keep the named connector: persisted instance data requires its config.
	disabled := testkit.VisibilityDisabled()
	h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: f.Handle.StateDir, Visibility: &disabled,
		Env: []string{config.QueryLogEnvVar + "=" + config.QueryLogOn}})
	if err != nil {
		t.Fatal(err)
	}
	return f, h
}

type fetchLogState struct {
	Queries []testkit.QueryLogEntry
	Results [][]testkit.QueryResultEntry
	Topics  int
}

func fetchLogs(t *testing.T, dir string) fetchLogState {
	t.Helper()
	ctx := t.Context()
	q, err := testkit.ReadQueryLogStateDir(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	s := fetchLogState{Queries: q}
	for _, row := range q {
		r, err := testkit.ReadQueryResultsStateDir(ctx, dir, row.ID)
		if err != nil {
			t.Fatal(err)
		}
		s.Results = append(s.Results, r)
	}
	s.Topics, err = testkit.CountTopicQueryLogStateDir(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func fetchParity(t *testing.T, h *testkit.ServeHarness, r testkit.FetchRequest) testkit.FetchResult {
	t.Helper()
	rs, err := testkit.RunFetch(t.Context(), h, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckFetchEquivalence(rs); err != nil {
		t.Fatal(err)
	}
	res := rs[testkit.StatusSurfaceCLI]
	if res.Rejected() {
		t.Fatalf("fetch unexpectedly rejected: %s", res)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(res.Output, &fields); err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"messages", "not_found", "changed", "has_more"}
	if res.Page.HasMore {
		wantKeys = append(wantKeys, "cursor")
	}
	if len(fields) != len(wantKeys) {
		t.Error("fetch response has missing or extra fields")
	}
	for _, key := range wantKeys {
		if value, ok := fields[key]; !ok || string(value) == "null" {
			t.Errorf("fetch response has missing/null %s", key)
		}
	}
	return res
}

// rawFetch observes actual wire fields, including structuredContent, with no
// SDK defaults. The bridge is primed with its existing status retry helper.
func rawFetch(t *testing.T, b *rawBridge, req testkit.FetchRequest, want []byte) json.RawMessage {
	t.Helper()
	raw := b.modernResult(t, "fetch", "tools/call", map[string]any{"name": "recall_fetch", "arguments": req.MCPArgs()})
	return checkRawFetch(t, raw, want)
}

// checkRawFetch checks either transport's complete result against CLI bytes and
// returns its original structured content for independent ID assertions.
func checkRawFetch(t *testing.T, raw json.RawMessage, want []byte) json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for key := range fields {
		// The SDK adds the bridge's serverInfo to every modern result's
		// envelope. It is outside the fetch payload and its structured value.
		if !slices.Contains([]string{"resultType", "_meta", "content", "structuredContent", "isError"}, key) {
			t.Errorf("unexpected fetch wire field %s", key)
		}
	}
	// The shared decoder checks one text block and exact structured/text
	// equality with UseNumber, before any typed fetch decoding.
	result, err := testkit.FetchResultFromMCP(raw)
	if err != nil {
		t.Error(err)
	}
	if result.IsError || !bytes.Equal(result.Output, want) {
		t.Fatal("raw fetch outcome differs from CLI bytes")
	}
	return fields["structuredContent"]
}

func TestFetchSurface_ChainsAndRecords(t *testing.T) {
	t.Parallel()
	f, h := startFetchSurface(t)
	k := 1
	query, err := testkit.RunCLIQueryOutcome(t.Context(), h, testkit.SurfaceRequest{Mode: "lexical", Text: testkit.QuerySizePhrase, K: &k})
	if err != nil || query.ExitCode != 0 {
		t.Fatalf("setup query: %v, exit %d: %s", err, query.ExitCode, query.Stderr)
	}
	var page core.Page
	if err := json.Unmarshal([]byte(query.Stdout), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Results) != 1 || len(page.Results[0].Constituents) != testkit.FetchSurfaceThreadCount || !page.Results[0].TextTruncated {
		t.Fatal("setup query did not return the truncated 192-message chunk")
	}
	var queried []int64
	if page.Results[0].ConversationName != "" || page.Results[0].ConversationKind != string(ingest.ConversationPublicChannel) {
		t.Fatal("query lost the JSONL conversation snapshot")
	}
	for _, c := range page.Results[0].Constituents {
		if c.ConversationName != "" || c.ConversationKind != string(ingest.ConversationPublicChannel) {
			t.Fatal("query constituent lost its JSONL snapshot")
		}
		queried = append(queried, c.ItemID)
	}
	if !slices.Equal(queried, f.ThreadIDs) {
		t.Fatal("query constituent IDs differ from seeded thread")
	}
	var threadLength int
	for _, id := range queried {
		threadLength += utf8.RuneCountInString(f.Messages[id].Text)
	}
	if threadLength < 95_000 || threadLength > 110_000 {
		t.Fatalf("thread length = %d, want about 100000", threadLength)
	}
	bridge := spawnRawBridge(t, h.StateDir, h.MCPPort)
	bridge.callModernTool(t, "recall_status")
	mcpPage, err := testkit.RunMCP(t.Context(), h, testkit.SurfaceRequest{Mode: "lexical", Text: testkit.QuerySizePhrase, K: &k})
	if err != nil {
		t.Fatal(err)
	}
	rawQuery := bridge.modernResult(t, "query snapshots", "tools/call", map[string]any{"name": "recall_query", "arguments": map[string]any{"mode": "lexical", "text": testkit.QuerySizePhrase, "intent": testkit.QuerySizePhrase, "k": k}})
	var queryResult struct {
		Structured core.Page `json:"structuredContent"`
		Content    []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(rawQuery, &queryResult); err != nil {
		t.Fatal(err)
	}
	if queryResult.IsError || len(queryResult.Content) != 1 {
		t.Fatal("stdio query has no single successful text result")
	}
	var textPage core.Page
	if err := json.Unmarshal([]byte(queryResult.Content[0].Text), &textPage); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(queryResult.Structured, textPage) {
		t.Fatal("stdio query text/structured results differ")
	}
	if err := testkit.CheckEquivalence(map[string]*core.Page{"cli": &page, "http": mcpPage, "stdio": &textPage}, 0); err != nil {
		t.Fatal(err)
	}
	before := fetchLogs(t, h.StateDir)
	invBefore, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	// Non-sorted request order, with a duplicate before the remaining IDs.
	threadIDs := append([]int64{queried[len(queried)-1], queried[0], queried[len(queried)-1]}, queried[1:len(queried)-1]...)
	for _, tc := range []struct {
		name string
		ids  []int64
	}{
		{"192_message_query_result", threadIDs}, {"unicode_pieces", []int64{f.LongID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids := tc.ids
			req := testkit.FetchRequest{IDs: &ids}
			joined := map[int64]string{}
			var order []int64
			var wantOrder []int64
			for _, id := range ids {
				if !slices.Contains(wantOrder, id) {
					wantOrder = append(wantOrder, id)
				}
			}
			cursors := map[string]bool{}
			pages, pieces := 0, 0
			for {
				res := fetchParity(t, h, req)
				pages++
				if utf8.RuneCount(res.Output) > 20_000 {
					t.Fatal("ordinary fetch page exceeded rendered bound")
				}
				p := res.Page
				if len(p.NotFound) != 0 || len(p.Changed) != 0 || len(p.Messages) == 0 {
					t.Fatal("chain failed to deliver message progress")
				}
				for _, m := range p.Messages {
					want, ok := f.Messages[m.ItemID]
					if !ok {
						t.Fatal("unrequested record")
					}
					if _, seen := joined[m.ItemID]; !seen {
						order = append(order, m.ItemID)
					}
					if order[len(order)-1] != m.ItemID {
						t.Fatal("record repeated after another record")
					}
					metadata := m
					metadata.Text = want.Text
					metadata.TextOffset = nil
					metadata.TextFullLength = nil
					if !reflect.DeepEqual(metadata, want) {
						t.Fatal("record metadata differs from stored public fields")
					}
					if m.TextOffset != nil {
						pieces++
						if m.TextFullLength == nil || *m.TextFullLength != utf8.RuneCountInString(want.Text) || *m.TextOffset != utf8.RuneCountInString(joined[m.ItemID]) || m.Text == "" {
							t.Fatal("Piece offset/full length/progress is incorrect")
						}
					} else if m.TextFullLength != nil || joined[m.ItemID] != "" || m.Text != want.Text {
						t.Fatal("whole record text or Piece fields differ")
					}
					joined[m.ItemID] += m.Text
				}
				// First, continued and terminal pages cross the actual raw bridge.
				if pages <= 2 || !p.HasMore {
					rawFetch(t, bridge, req, res.Output)
				}
				if !p.HasMore {
					if p.NextCursor != nil {
						t.Fatal("terminal page carries cursor")
					}
					break
				}
				cursor := res.NextCursor()
				if cursor == "" || cursors[cursor] {
					t.Fatal("missing or repeated continuation cursor")
				}
				cursors[cursor] = true
				req = testkit.FetchRequest{Cursor: cursor}
			}
			if pages < 2 || pieces == 0 || !slices.Equal(order, wantOrder) {
				t.Fatal("chain did not paginate or preserve first-occurrence request order")
			}
			for _, id := range wantOrder {
				if joined[id] != f.Messages[id].Text {
					t.Fatalf("item %d did not reconstruct exactly", id)
				}
			}
		})
	}
	t.Run("whole_empty_missing_and_readable", func(t *testing.T) {
		const missing int64 = 9_000_000_000_000
		ids := []int64{f.EmptyID, queried[0], f.EmptyID, missing}
		res := fetchParity(t, h, testkit.FetchRequest{IDs: &ids})
		want := &core.FetchResponse{Messages: []core.FetchMessage{f.Messages[f.EmptyID], f.Messages[queried[0]]}, NotFound: []int64{missing}, Changed: []int64{}}
		encoded, err := core.EncodeFetchResponse(want)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(res.Output, encoded) {
			t.Fatal("whole/empty/not-found records differ from independent expected response")
		}
		rawFetch(t, bridge, testkit.FetchRequest{IDs: &ids}, encoded)
		empty := f.Messages[f.EmptyID]
		out, err := testkit.RunCLICommandOutcome(t.Context(), h, testkit.SurfaceCaller{}, "fetch", strconv.FormatInt(f.EmptyID, 10))
		if err != nil || out.ExitCode != 0 || out.Stderr != testkit.PosterDisabledModeWarning+"\n" {
			t.Fatalf("readable fetch failed: %v", err)
		}
		field := func(s string) string {
			if s == "" {
				return "-"
			}
			return s
		}
		wantText := fmt.Sprintf("--- item %d  %s  %s  %s  %s  %s\n\n\n--- (no more results)\n", empty.ItemID, empty.Timestamp.Format(time.RFC3339), field(empty.Source), field(empty.Scope), field(empty.Author), field(empty.SourceRef))
		if out.Stdout != wantText {
			t.Error("readable empty record differs")
		}
	})
	if !reflect.DeepEqual(before, fetchLogs(t, h.StateDir)) {
		t.Error("fetch modified query_log or its companion rows")
	}
	invAfter, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(invBefore, invAfter) {
		t.Error("successful fetch wrote invocation_log")
	}
}

func TestFetchSurface_RejectionsAndLogs(t *testing.T) {
	t.Parallel()
	disabled := testkit.VisibilityDisabled()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true, Visibility: &disabled})
	heads := d.PrepareFetch(t)
	items := d.ConversationItems(testkit.JSONLChannelOne)
	if len(items) < 2 {
		t.Fatal("status deployment has no short control item")
	}
	short := items[1]
	d.Start(t)
	h := d.Serve
	k := 1
	setup, err := testkit.RunCLIQueryOutcome(t.Context(), h, testkit.SurfaceRequest{Mode: "browse", K: &k})
	if err != nil || setup.ExitCode != 0 {
		t.Fatalf("cursor setup query: %v, exit %d: %s", err, setup.ExitCode, setup.Stderr)
	}
	var qp core.Page
	if err := json.Unmarshal([]byte(setup.Stdout), &qp); err != nil {
		t.Fatal(err)
	}
	if qp.NextCursor == nil {
		t.Fatal("setup query has no cursor")
	}
	longIDs := []int64{heads[0]}
	first := fetchParity(t, h, testkit.FetchRequest{IDs: &longIDs})
	if first.NextCursor() == "" {
		t.Fatal("long message has no fetch cursor")
	}
	invalid, err := core.EncodeFetchCursor(&core.FetchCursor{})
	if err != nil {
		t.Fatal(err)
	}
	before := fetchLogs(t, h.StateDir)
	secret := testkit.NewAdminSecret(t)
	const principalVar = "RECALL_TEST_FETCH_LOG_CALLER"
	caller := testkit.CallerEnv(principalVar, secret.Reveal())
	session, err := testkit.DialMCPHTTPCaller(t.Context(), h.MCPURL, caller)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()
	repeats := make([]int64, 1001)
	cliRepeats := make([]string, len(repeats))
	for i := range repeats {
		repeats[i] = short.ID
		cliRepeats[i] = strconv.FormatInt(short.ID, 10)
	}
	const suffix = "; re-issue the query from page 1"
	type rejection struct {
		name               string
		cli                []string
		args               map[string]any
		cliText, mcpText   string
		cliClass, mcpClass core.RejectionClass
		schemaWords        []string
		skipCLI            bool
	}
	cases := []rejection{
		{name: "type", cli: []string{"oops"}, args: map[string]any{"ids": "oops"}, cliText: `<item-id>: not an integer: "oops"`, cliClass: core.RejectionCLIParse, mcpClass: core.RejectionMCPSchema, schemaWords: []string{"ids", "array"}},
		{name: "fraction", args: map[string]any{"ids": []float64{1.5}}, mcpClass: core.RejectionMCPSchema, schemaWords: []string{"ids", "integer"}, skipCLI: true},
		{name: "overflow", cli: []string{"9223372036854775808"}, args: map[string]any{"ids": json.RawMessage(`[9223372036854775808]`)}, cliText: `<item-id>: not an integer: "9223372036854775808"`, cliClass: core.RejectionCLIParse, mcpClass: core.RejectionMCPHandler, mcpText: "decode arguments"},
		{name: "unknown_input", cli: []string{"--text=unused"}, args: map[string]any{"ids": []int64{1}, "text": "unused"}, cliText: "unknown flag: --text", cliClass: core.RejectionCLIParse, mcpClass: core.RejectionMCPSchema, schemaWords: []string{"text"}},
		{name: "missing", args: map[string]any{}, cliText: "<item-id>: required on a fresh request", mcpText: "ids: required on a fresh request", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "empty_cursor_is_fresh", cli: []string{"--cursor="}, args: map[string]any{"cursor": ""}, cliText: "<item-id>: required on a fresh request", mcpText: "ids: required on a fresh request", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "empty_list", args: map[string]any{"ids": []int64{}}, mcpText: "ids: must list 1 to 1000 IDs (got 0)", mcpClass: core.RejectionMCPHandler, skipCLI: true},
		{name: "1001_supplied_repeats", cli: cliRepeats, args: map[string]any{"ids": repeats}, cliText: "<item-id>: must list 1 to 1000 IDs (got 1001)", mcpText: "ids: must list 1 to 1000 IDs (got 1001)", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "zero", cli: []string{"0"}, args: map[string]any{"ids": []int64{0}}, cliText: "<item-id>: must be >= 1 (got 0)", mcpText: "ids: must be >= 1 (got 0)", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "bare_negative", cli: []string{"-1"}, args: map[string]any{"ids": []int64{-1}}, cliText: "unknown shorthand flag: '1' in -1", mcpText: "ids: must be >= 1 (got -1)", cliClass: core.RejectionCLIParse, mcpClass: core.RejectionMCPHandler},
		{name: "negative_after_separator", cli: []string{"--", "-1"}, args: map[string]any{"ids": []int64{-1}}, cliText: "<item-id>: must be >= 1 (got -1)", mcpText: "ids: must be >= 1 (got -1)", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "exclusive", cli: []string{"--cursor", first.NextCursor(), "1"}, args: map[string]any{"ids": []int64{1}, "cursor": first.NextCursor()}, cliText: "--cursor is exclusive with fresh-query parameters; remove: <item-id>", mcpText: "cursor is exclusive with fresh-query parameters; remove: ids", cliClass: core.RejectionCLIValidation, mcpClass: core.RejectionMCPHandler},
		{name: "exclusive_empty_list", args: map[string]any{"ids": []int64{}, "cursor": first.NextCursor()}, mcpText: "cursor is exclusive with fresh-query parameters; remove: ids", mcpClass: core.RejectionMCPHandler, skipCLI: true},
	}
	for _, cursorCase := range []struct{ name, token, reason string }{
		{"malformed_cursor", "%%%", "malformed base64"}, {"invalid_payload", invalid, "invalid payload"}, {"query_cursor", *qp.NextCursor, "issued by a different operation"},
	} {
		cases = append(cases, rejection{name: cursorCase.name, cli: []string{"--cursor", cursorCase.token}, args: map[string]any{"cursor": cursorCase.token}, cliText: "--cursor: " + cursorCase.reason + suffix, mcpText: "cursor: " + cursorCase.reason + suffix})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, surface := range []string{"cli", "mcp"} {
				if surface == "cli" && tc.skipCLI {
					continue
				}
				t.Run(surface, func(t *testing.T) {
					rowsBefore, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
					if err != nil {
						t.Fatal(err)
					}
					var wantRaw, errorText string
					class := tc.mcpClass
					if surface == "cli" {
						class = tc.cliClass
						args := append([]string{"fetch", "--json"}, tc.cli...)
						o, err := testkit.RunCLICommandOutcome(t.Context(), h, caller, args...)
						if err != nil {
							t.Fatal(err)
						}
						testkit.AssertNoSecrets(t, "fetch CLI rejection", []byte(o.Stdout+o.Stderr), secret)
						if o.ExitCode != 1 || o.Stdout != "" {
							t.Fatal("CLI rejection must exit 1 with empty stdout")
						}
						warning := ""
						if class == "" {
							warning = testkit.PosterDisabledModeWarning + "\n"
						}
						if o.Stderr != warning+"recall: "+tc.cliText+"\n" {
							t.Error("CLI rejection text differs from the specified text")
						}
						errorText = tc.cliText
						wantRaw = expectedRawInputCLI(t, h.StateDir, append([]string{"--principal-env", principalVar}, args...))
					} else {
						res, err := testkit.CallMCPToolRaw(t.Context(), h.MCPURL, session, "recall_fetch", tc.args)
						if err != nil {
							t.Fatal(err)
						}
						out, err := testkit.FetchResultFromMCP(res)
						if err != nil {
							t.Fatal(err)
						}
						testkit.AssertNoSecrets(t, "fetch MCP rejection", []byte(out.ErrText), secret)
						if !out.IsError || len(out.Output) != 0 {
							t.Fatal("MCP rejection must be an error with no success output")
						}
						errorText = out.ErrText
						if tc.schemaWords != nil {
							if !strings.HasPrefix(errorText, "recall_fetch: invalid arguments:") {
								t.Error("wrong schema error prefix")
							}
							for _, word := range tc.schemaWords {
								if !strings.Contains(errorText, word) {
									t.Errorf("schema text does not name %s", word)
								}
							}
						} else if tc.name == "overflow" {
							if !strings.HasPrefix(errorText, "recall_fetch: invalid arguments:") {
								t.Error("wrong overflow decode prefix")
							}
						} else if errorText != "recall_fetch: "+tc.mcpText {
							t.Error("MCP rejection text differs from the specified text")
						}
						b, err := json.Marshal(tc.args)
						if err != nil {
							t.Fatal(err)
						}
						wantRaw = string(b)
					}
					after, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
					if err != nil {
						t.Fatal(err)
					}
					delta := 1
					if class == "" {
						delta = 0
					}
					if len(after) != len(rowsBefore)+delta {
						t.Fatalf("invocation rows delta %d, want %d", len(after)-len(rowsBefore), delta)
					}
					if !slices.Equal(rowsBefore, after[:len(rowsBefore)]) {
						t.Fatal("previous invocation rows changed")
					}
					if delta == 1 {
						row := after[len(after)-1]
						if row.RejectionClass != class || row.RawInput != wantRaw || row.ErrorText != errorText {
							t.Error("durable rejection class/evidence/error text differs")
						}
						if surface == "cli" && (row.Surface != core.SurfaceCLI || row.ToolName.Valid) {
							t.Error("wrong CLI row surface/tool")
						}
						if surface == "mcp" && (row.Surface != core.SurfaceMCP || !row.ToolName.Valid || row.ToolName.String != "recall_fetch") {
							t.Error("wrong MCP row surface/tool")
						}
						testkit.AssertNoSecrets(t, "fetch invocation evidence", []byte(row.RawInput+row.ErrorText), secret)
					}
				})
			}
		})
	}
	t.Run("1000_supplied_repeats_accepted", func(t *testing.T) {
		rows, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		ids := repeats[:1000]
		res := fetchParity(t, h, testkit.FetchRequest{IDs: &ids, Caller: caller})
		want := &core.FetchResponse{Messages: []core.FetchMessage{{ItemID: short.ID, Source: string(short.Source), SourceRef: short.SourceRef, Scope: short.Scope, ConversationName: testkit.JSONLChannelOneName, ConversationKind: string(ingest.ConversationPublicChannel), Author: short.Author, Timestamp: short.Timestamp.UTC(), Text: short.Text}}, NotFound: []int64{}, Changed: []int64{}}
		encoded, err := core.EncodeFetchResponse(want)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(res.Output, encoded) {
			t.Fatal("1000 repeats did not yield the exact short record in one terminal page")
		}
		after, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(rows, after) {
			t.Error("accepted 1000 IDs wrote invocation_log")
		}
	})
	t.Run("fetch_cursor_to_query", func(t *testing.T) {
		rows, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		o, err := testkit.RunCLIQueryOutcome(t.Context(), h, testkit.SurfaceRequest{Cursor: first.NextCursor()})
		if err != nil || o.ExitCode != 1 || o.Stdout != "" || o.Stderr != testkit.PosterDisabledModeWarning+"\nrecall: --cursor: issued by a different operation"+suffix+"\n" {
			t.Fatalf("query CLI operation binding failed: %v, %q", err, o.Stderr)
		}
		res, err := callToolRaw(t, session.ClientSession, "recall_query", map[string]any{"cursor": first.NextCursor()})
		if err != nil {
			t.Fatal(err)
		}
		if !res.IsError || textOf(res) != "recall_query: cursor: issued by a different operation"+suffix {
			t.Errorf("query MCP operation binding failed: %s", textOf(res))
		}
		after, err := testkit.ReadInvocationLogStateDir(t.Context(), h.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(rows, after) {
			t.Error("other-operation query cursor wrote invocation_log")
		}
	})
	if !reflect.DeepEqual(before, fetchLogs(t, h.StateDir)) {
		t.Error("fetch successes/rejections/cursor failures modified query log tables")
	}
}

func TestFetchSurface_HelpAndListing(t *testing.T) {
	t.Parallel()
	h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	http, bridge := dialBothTransports(t, h)
	for _, command := range []struct{ name, description string }{
		{"fetch", core.FetchDescription}, {"query", core.QuerySizeDescription},
	} {
		t.Run(command.name, func(t *testing.T) {
			o, err := testkit.RunCLICommandOutcome(t.Context(), h, testkit.SurfaceCaller{}, command.name, "--help")
			if err != nil || o.ExitCode != 0 || o.Stderr != "" {
				t.Fatalf("CLI help failed: %v", err)
			}
			if command.name == "fetch" && !strings.HasPrefix(o.Stdout, command.description+"\n") {
				t.Error("fetch long help differs from shared description")
			}
			if !strings.Contains(o.Stdout, command.description) {
				t.Error("CLI help lacks shared description")
			}
			for transport, session := range map[string]*sdk.ClientSession{"http": http, "stdio": bridge} {
				var found *sdk.Tool
				for _, tool := range listTools(t, transport, session) {
					if tool.Name == "recall_"+command.name {
						found = tool
					}
				}
				if found == nil {
					t.Fatalf("%s does not list %s", transport, command.name)
				}
				if command.name == "fetch" && found.Description != command.description {
					t.Errorf("%s fetch description differs", transport)
				}
				if !strings.Contains(found.Description, command.description) {
					t.Errorf("%s %s lacks shared description", transport, command.name)
				}
			}
		})
	}
}

func TestFetchSurface_Availability(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	tei.SetEmbedOutage(true)
	llama := testkit.StartFakeLlamaServer(t)
	llama.SetHealthy(false)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
	d.SetEnv(t, config.EmbedderEnvVar+"=", config.TEIEndpointEnvVar+"="+tei.URL, config.LLMEndpointEnvVar+"="+llama.URL)
	d.Start(t)
	items := d.ConversationItems(testkit.JSONLChannelOne)
	if len(items) == 0 {
		t.Fatal("status deployment has no known item")
	}
	it := items[0]
	// Large nonexistent IDs force a real continuation without adding another
	// long-message corpus to the availability fixture. The known record proves
	// that the read succeeds while both model dependencies are unavailable.
	ids := []int64{it.ID}
	for i := range 999 {
		ids = append(ids, 9_000_000_000_000_000_000+int64(i))
	}
	wantMessage := core.FetchMessage{ItemID: it.ID, Source: string(it.Source), SourceRef: it.SourceRef, Scope: it.Scope, ConversationName: testkit.JSONLChannelOneName, ConversationKind: string(ingest.ConversationPublicChannel), Author: it.Author, Timestamp: it.Timestamp.UTC(), Text: it.Text}
	before := fetchLogs(t, d.StateDir)
	// One small request isolates precision from the repeated availability
	// walks. Adjacent IDs above float64's exact range must remain distinct.
	t.Run("exact_missing_ids", func(t *testing.T) {
		missing := []int64{9007199254740992, 9007199254740993, 9223372036854775807}
		req := testkit.FetchRequest{IDs: &missing, Caller: d.Admin()}
		cli, err := testkit.RunCLIFetch(t.Context(), d.CLI, req)
		if err != nil {
			t.Fatal(err)
		}
		if cli.Rejected() || cli.ErrText != "" || !bytes.HasSuffix(cli.Output, []byte("\n")) {
			t.Fatal("large missing-ID CLI fetch must succeed with JSON and a final newline")
		}
		if !slices.Equal(cli.Page.NotFound, missing) || len(cli.Page.Messages) != 0 || len(cli.Page.Changed) != 0 || cli.Page.HasMore || cli.Page.NextCursor != nil {
			t.Fatal("large missing-ID CLI fetch must return exactly the requested IDs in one page")
		}
		session, err := testkit.DialMCPHTTPCaller(t.Context(), d.Serve.MCPURL, req.Caller)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		}()
		bridge := spawnRawBridge(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(d.Secrets.AdminSecret.Reveal()))
		bridge.callModernTool(t, "recall_status")
		for _, transport := range []string{"http", "stdio"} {
			t.Run(transport, func(t *testing.T) {
				var structured json.RawMessage
				if transport == "http" {
					raw, err := testkit.CallMCPToolRaw(t.Context(), d.Serve.MCPURL, session, "recall_fetch", req.MCPArgs())
					if err != nil {
						t.Fatal(err)
					}
					structured = checkRawFetch(t, raw, cli.Output)
				} else {
					structured = rawFetch(t, bridge, req, cli.Output)
				}
				// json.Number also retains an out-of-int64 rounded value for
				// useful red-run diagnostics. The parity check rejects strings.
				var got struct {
					NotFound []json.Number `json:"not_found"`
				}
				if err := json.Unmarshal(structured, &got); err != nil {
					t.Fatal(err)
				}
				want := make([]json.Number, len(missing))
				for i, id := range missing {
					want[i] = json.Number(strconv.FormatInt(id, 10))
				}
				if !slices.Equal(got.NotFound, want) {
					t.Errorf("structuredContent.not_found = %v, want %v", got.NotFound, want)
				}
			})
		}
	})
	for _, upgrade := range []bool{false, true} {
		if upgrade {
			d.SeedUpgrade(t, 1, 2)
		}
		t.Run(fmt.Sprintf("upgrade_%t", upgrade), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testkit.SurfaceCallTimeout)
			defer cancel()
			st, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) { return testkit.RunMCPStatusCaller(ctx, d.Serve, d.Admin()) }, func(st availability.Status, err error) string {
				if err != nil {
					return ""
				}
				if upgrade {
					return statusesSign(map[string]availability.Status{testkit.StatusSurfaceMCP: st}, upgradeBlockMissing)
				}
				return probeTimeoutSign(st)
			})
			if err != nil {
				t.Fatal(err)
			}
			if st.Query.State == availability.StateOperational || st.Ingest.State == availability.StateOperational || (st.Upgrade != nil) != upgrade {
				t.Fatal("outage/upgrade premise not observed")
			}
			embeds := tei.EmbedRequests()
			req := testkit.FetchRequest{IDs: &ids, Caller: d.Admin()}
			var messages []core.FetchMessage
			var missing []int64
			pages := 0
			seen := map[string]bool{}
			for {
				r := fetchParity(t, d.Serve, req)
				pages++
				if utf8.RuneCount(r.Output) > 20_000 || len(r.Page.Changed) != 0 {
					t.Fatal("availability chain has invalid shape/bound")
				}
				messages = append(messages, r.Page.Messages...)
				missing = append(missing, r.Page.NotFound...)
				if !r.Page.HasMore {
					if r.Page.NextCursor != nil {
						t.Error("terminal cursor present")
					}
					break
				}
				cursor := r.NextCursor()
				if cursor == "" || seen[cursor] || len(r.Page.Messages)+len(r.Page.NotFound) == 0 {
					t.Fatal("availability continuation made no progress")
				}
				seen[cursor] = true
				req = testkit.FetchRequest{Cursor: cursor, Caller: d.Admin()}
			}
			if pages < 2 || !reflect.DeepEqual(messages, []core.FetchMessage{wantMessage}) || !slices.Equal(missing, ids[1:]) {
				t.Error("outage/upgrade fetch chain differs from stored message and submitted missing IDs")
			}
			if tei.EmbedRequests() != embeds {
				t.Error("fetch sent an embedding request")
			}
		})
	}
	if !reflect.DeepEqual(before, fetchLogs(t, d.StateDir)) {
		t.Error("availability fetch modified query logs")
	}
}

// MCP's real closed-Runtime-store failure is covered by .bp's
// TestServeFetchClosure_ClosedStoreMCPFailure; DBFault only affects probes.
func TestFetchSurface_UnreadableDatabase(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	items := d.ConversationItems(testkit.JSONLChannelOne)
	if len(items) == 0 {
		t.Fatal("fixture has no message")
	}
	item := items[0]
	path := config.DBPath(d.StateDir)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.RemoveAll(path + suffix); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	o, err := testkit.RunCLICommandOutcome(t.Context(), d.CLI, d.Admin(), "fetch", "--json", strconv.FormatInt(item.ID, 10))
	if err != nil {
		t.Fatal(err)
	}
	testkit.AssertNoSecrets(t, "fetch database error", []byte(o.Stdout+o.Stderr), d.Secrets.AdminSecret)
	// Deployment resolution reads persisted instance names before fetch opens
	// its store. A genuinely unreadable database fails at that earlier read.
	if o.ExitCode != 1 || o.Stdout != "" {
		t.Error("CLI database failure must exit 1 with empty stdout")
	}
	if !strings.HasPrefix(o.Stderr, "recall: core.LoadDeploymentConfig:") || !strings.Contains(o.Stderr, "is not a regular file") {
		t.Error("CLI database failure must identify the deployment operation and unreadable file cause")
	}
	for _, private := range []string{fmt.Sprintf("[%d]", item.ID), `"ids"`, "item_id", "--json", item.Text, item.SourceRef, item.Scope, item.Author, item.ExternalID} {
		if private != "" && strings.Contains(o.Stderr, private) {
			t.Error("CLI database failure exposed submitted arguments or message-derived context")
		}
	}
	idText := strconv.FormatInt(item.ID, 10)
	// The quoted database path can contain the ID by chance. Longer numbers
	// cannot be this ID either; mask both before scanning decimal tokens.
	scanned := strings.ReplaceAll(o.Stderr, strconv.Quote(path), "#")
	longerNumbers := regexp.MustCompile(`[0-9]{` + strconv.Itoa(len(idText)+1) + `,}`)
	scanned = longerNumbers.ReplaceAllString(scanned, "#")
	if regexp.MustCompile(`(^|[^0-9])` + idText + `([^0-9]|$)`).MatchString(scanned) {
		t.Error("CLI database failure exposed the requested ID as a decimal token")
	}
}
