package mcp

// MCP recall_poster_list / recall_poster_get binding tests (SR-8.1), the
// poster counterpart of status_test.go.
//
// Both tools are thin bindings: they decode their arguments into the core
// request, call the injected PosterListFunc / PosterGetFunc, and render the
// shared *core.PosterPage / core.PosterRecord as JSON. Every case drives the
// real registration path (NewInProcess through newSDKServer, over the
// in-memory transport) with enforcement_test.go's enforcementDeps, whose
// poster closures capture the request they receive and return an
// overridable result. This file pins:
//
//   - the input-schema declarations: a closed object
//     (additionalProperties=false) whose properties are exactly the
//     operation's parameters, so neither tool has an identity, caller or
//     principal argument (SR-8.3);
//   - argument decoding: each argument reaches the core request faithfully,
//     with absence kept distinct from an explicit value (bot absent vs
//     false vs true; include_gone absent, so the core default true
//     applies, vs explicit), and poster_id passes verbatim;
//   - rendering: the TextContent is byte-equal to the indented JSON
//     encoding of the closure's returned struct, and StructuredContent
//     carries the same value;
//   - cursor-error parity: a cursor the core rejects is worded exactly as
//     recall_query words its own cursor errors.
//
// Deliberately elsewhere: the schema-boundary accept/reject decision
// (enforcement_test.go); the exact text and recording of the pre-closure
// rejections — cursor with fresh parameters, k / max_total bounds, empty
// source, malformed poster_id — (handler_rejection_recording_test.go); the
// text of closure errors — not-found naming the ID, the wrong-operation
// cursor — and their zero-row rule (the boundary-rule test in the same
// file); the SR-4.3 invariants (invariants_test.go); byte identity against
// the real CLI (test/acceptance).

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// Package-local poster IDs for this package's tests. Package mcp cannot
// import testkit (testkit imports internal/mcp, so the test build would be
// an import cycle), and the SR-10.1 lint forbids typing testkit's fixture
// IDs as literals. These are syntactically valid placeholder IDs of their
// own, the same approach internal/store/schema_test.go takes; nothing here
// depends on a fixture, only on the IDs being well formed and distinct.
const (
	mcpTestPosterID      = "work:U0MCPTEST01"
	mcpTestPosterIDOther = "work:U0MCPTEST02"
	// mcpTestPosterIDColonNative has a native ID that itself contains the
	// ':' separator.
	mcpTestPosterIDColonNative = "work:C0MCPTEST01:thread"
)

// ptr returns a pointer to v, for building the presence-tracked fields of
// core.PosterListRequest.
func ptr[T any](v T) *T { return &v }

// TestPosterMCP_SchemaDeclarations pins both poster tools' input schemas to
// their wire form: a closed object whose property set is exactly the
// operation's parameters. Exact set equality is what proves the SR-8.3 rule
// that no identity, caller or principal argument exists — any added
// property fails here. recall_poster_get additionally requires poster_id,
// and recall_poster_list declares include_gone's default as true.
func TestPosterMCP_SchemaDeclarations(t *testing.T) {
	cases := []struct {
		name         string
		schema       string
		wantProps    []string
		wantRequired []string
	}{
		{
			name:   posterListToolName,
			schema: posterListInputSchema,
			wantProps: []string{
				string(core.PosterParamBot),
				string(core.PosterParamSource),
				string(core.PosterParamIncludeGone),
				string(core.PosterParamK),
				string(core.PosterParamMaxTotal),
				string(core.PosterParamCursor),
			},
		},
		{
			name:         posterGetToolName,
			schema:       posterGetInputSchema,
			wantProps:    []string{string(core.PosterParamPosterID)},
			wantRequired: []string{string(core.PosterParamPosterID)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var schema struct {
				Type                 string                     `json:"type"`
				AdditionalProperties *bool                      `json:"additionalProperties"`
				Properties           map[string]json.RawMessage `json:"properties"`
				Required             []string                   `json:"required"`
			}
			if err := json.Unmarshal([]byte(tc.schema), &schema); err != nil {
				t.Fatalf("input schema is not valid JSON: %v", err)
			}
			if schema.Type != "object" {
				t.Errorf("type = %q; want object", schema.Type)
			}
			if schema.AdditionalProperties == nil || *schema.AdditionalProperties {
				t.Errorf("additionalProperties must be literal false; got %v", schema.AdditionalProperties)
			}
			props := make([]string, 0, len(schema.Properties))
			for name := range schema.Properties {
				props = append(props, name)
			}
			if !equalStringSets(props, tc.wantProps) {
				t.Errorf("properties = %v; want exactly %v (no identity, caller or principal property)", sorted(props), sorted(tc.wantProps))
			}
			got := append([]string(nil), schema.Required...)
			sort.Strings(got)
			if !equalStringSets(got, tc.wantRequired) {
				t.Errorf("required = %v; want %v", got, tc.wantRequired)
			}
		})
	}

	var includeGone struct {
		Default *bool `json:"default"`
	}
	var list struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal([]byte(posterListInputSchema), &list); err != nil {
		t.Fatalf("poster list schema: %v", err)
	}
	if err := json.Unmarshal(list.Properties[string(core.PosterParamIncludeGone)], &includeGone); err != nil {
		t.Fatalf("include_gone property: %v", err)
	}
	if includeGone.Default == nil || !*includeGone.Default {
		t.Errorf("include_gone default = %v; want true", includeGone.Default)
	}
}

// TestPosterMCP_ListArgumentsDecodeToCoreRequest pins that recall_poster_list
// hands the core exactly the request its arguments describe. Every fresh
// parameter is presence-tracked: an explicit false or a value equal to the
// core default is still a set parameter (it would be a cursor offender),
// while an absent one stays nil so the core applies its default. An empty
// cursor is absent, as on recall_query.
func TestPosterMCP_ListArgumentsDecodeToCoreRequest(t *testing.T) {
	cases := []struct {
		name string
		args map[string]any
		want core.PosterListRequest
	}{
		{name: "absent arguments", args: nil, want: core.PosterListRequest{}},
		{name: "empty object", args: map[string]any{}, want: core.PosterListRequest{}},
		{name: "bot true", args: map[string]any{"bot": true}, want: core.PosterListRequest{Bot: ptr(true)}},
		{name: "bot false", args: map[string]any{"bot": false}, want: core.PosterListRequest{Bot: ptr(false)}},
		{name: "include_gone false", args: map[string]any{"include_gone": false}, want: core.PosterListRequest{IncludeGone: ptr(false)}},
		{name: "include_gone true explicit", args: map[string]any{"include_gone": true}, want: core.PosterListRequest{IncludeGone: ptr(true)}},
		{name: "source", args: map[string]any{"source": "work"}, want: core.PosterListRequest{Source: ptr("work")}},
		{name: "k", args: map[string]any{"k": 7}, want: core.PosterListRequest{K: ptr(7)}},
		{name: "max_total", args: map[string]any{"max_total": 300}, want: core.PosterListRequest{MaxTotal: ptr(300)}},
		{
			name: "every fresh parameter",
			args: map[string]any{"bot": false, "source": "work", "include_gone": false, "k": 1000, "max_total": 1},
			want: core.PosterListRequest{Bot: ptr(false), Source: ptr("work"), IncludeGone: ptr(false), K: ptr(1000), MaxTotal: ptr(1)},
		},
		{name: "cursor alone", args: map[string]any{"cursor": "opaque-token"}, want: core.PosterListRequest{Cursor: "opaque-token"}},
		{name: "empty cursor is absent", args: map[string]any{"cursor": "", "k": 3}, want: core.PosterListRequest{K: ptr(3)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, posterListToolName, tc.args)
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.posterListReqs) != 1 {
				t.Fatalf("PosterListFunc received %d requests; want 1", len(rec.posterListReqs))
			}
			if got := rec.posterListReqs[0]; !reflect.DeepEqual(got, tc.want) {
				t.Errorf("core request = %s; want %s", describeListRequest(got), describeListRequest(tc.want))
			}
		})
	}
}

// describeListRequest prints a PosterListRequest with its pointers
// dereferenced, so a decode mismatch reads as values, not addresses.
func describeListRequest(r core.PosterListRequest) string {
	b, _ := json.Marshal(r)
	return string(b)
}

// TestPosterMCP_GetPassesPosterIDVerbatim pins that recall_poster_get hands
// the core the poster_id argument unchanged, including a native ID that
// itself contains the ':' separator.
func TestPosterMCP_GetPassesPosterIDVerbatim(t *testing.T) {
	for _, id := range []string{mcpTestPosterID, mcpTestPosterIDColonNative} {
		t.Run(id, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, posterGetToolName, map[string]any{"poster_id": id})
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.posterGetIDs) != 1 || rec.posterGetIDs[0] != id {
				t.Fatalf("PosterGetFunc received %q; want exactly [%q]", rec.posterGetIDs, id)
			}
		})
	}
}

// TestPosterMCP_ResultIsJSONOfClosureResult pins the render contract for
// both tools: the TextContent is byte-equal to the indented JSON encoding
// of exactly the struct the closure returned — the form recall_query uses
// and `recall poster list|get --json` prints — and StructuredContent
// carries the same value. The cases cover known and unknown flags, a poster
// with no current name, a page with and without a continuation cursor, and
// an empty page (results is [], never null).
func TestPosterMCP_ResultIsJSONOfClosureResult(t *testing.T) {
	first := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	last := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	full := core.PosterRecord{
		ID:          mcpTestPosterID,
		CurrentName: ptr("example-name"),
		Names: []core.PosterNameEntry{
			{Name: "earlier-name", FirstSeen: first, LastSeen: first, Current: false},
			{Name: "example-name", FirstSeen: first, LastSeen: last, Current: true},
		},
		IsBot:            ptr(false),
		Gone:             ptr(true),
		SourceIdentities: []string{mcpTestPosterID},
	}
	unknown := core.PosterRecord{
		ID:               mcpTestPosterIDOther,
		Names:            []core.PosterNameEntry{},
		SourceIdentities: []string{},
	}

	cases := []struct {
		name string
		tool string
		args map[string]any
		want any // what the closure returns; the result must render exactly this
	}{
		{
			name: "list page with cursor",
			tool: posterListToolName,
			args: map[string]any{"k": 2},
			want: &core.PosterPage{Results: []core.PosterRecord{full, unknown}, HasMore: true, NextCursor: ptr("next-token")},
		},
		{
			name: "list terminal page beyond budget",
			tool: posterListToolName,
			args: map[string]any{"cursor": "opaque"},
			want: &core.PosterPage{Results: []core.PosterRecord{unknown}, MoreBeyondBudget: true},
		},
		{
			name: "list empty page",
			tool: posterListToolName,
			args: map[string]any{"source": "nowhere"},
			want: &core.PosterPage{Results: []core.PosterRecord{}},
		},
		{
			name: "get known record",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": full.ID},
			want: full,
		},
		{
			name: "get record with unknown flags and no name",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": unknown.ID},
			want: unknown,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			switch v := tc.want.(type) {
			case *core.PosterPage:
				rec.posterList = func(context.Context, core.PosterListRequest) (*core.PosterPage, error) { return v, nil }
			case core.PosterRecord:
				rec.posterGet = func(context.Context, string) (core.PosterRecord, error) { return v, nil }
			default:
				t.Fatalf("unexpected want type %T", tc.want)
			}

			res := callTool(t, session, tc.tool, tc.args)
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(res.Content) != 1 {
				t.Fatalf("result has %d content blocks; want exactly one TextContent", len(res.Content))
			}

			wantBytes, err := json.MarshalIndent(tc.want, "", "  ")
			if err != nil {
				t.Fatalf("marshal expected: %v", err)
			}
			if got := textOfResult(res); got != string(wantBytes) {
				t.Errorf("TextContent is not the closure result's JSON\n got: %s\nwant: %s", got, wantBytes)
			}

			// StructuredContent crosses the wire as JSON, so the client holds
			// it decoded; it must decode to the same value as the struct.
			var wantDecoded any
			if err := json.Unmarshal(wantBytes, &wantDecoded); err != nil {
				t.Fatalf("decode expected: %v", err)
			}
			if !reflect.DeepEqual(res.StructuredContent, wantDecoded) {
				got, _ := json.Marshal(res.StructuredContent)
				t.Errorf("StructuredContent differs from the closure result\n got: %s\nwant: %s", got, wantBytes)
			}
		})
	}
}

// TestPosterMCP_CursorErrorWordedLikeQuery pins surface-internal parity for
// cursor rejections: a cursor the core rejects reads the same on
// recall_poster_list as on recall_query — "<tool>: cursor: " followed by the
// codec's message. The errors are the real codec's wrong-operation
// rejections (SR-8.8): a poster-list cursor handed to the query, and a
// query cursor handed to the poster list. The codec's message itself begins
// "cursor: ", so on both tools the word appears twice; the doubling is
// pinned here as shared behaviour, so a change to it is a change to both.
func TestPosterMCP_CursorErrorWordedLikeQuery(t *testing.T) {
	posterToken, err := core.EncodePosterListCursor(&core.PosterListCursor{IncludeGone: true, K: 1, MaxTotal: 2, Delivered: 1, After: mcpTestPosterID})
	if err != nil {
		t.Fatalf("encode poster-list cursor: %v", err)
	}
	queryToken, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{Mode: coretype.RetrievalModeBrowse, K: 1, MaxTotal: 2}})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}
	_, queryErr := core.DecodeCursor(posterToken)
	_, posterErr := core.DecodePosterListCursor(queryToken)
	for name, e := range map[string]error{"query decode": queryErr, "poster-list decode": posterErr} {
		if !errors.Is(e, core.ErrCursorOperation) {
			t.Fatalf("%s of the other operation's cursor: err = %v; want one wrapping core.ErrCursorOperation", name, e)
		}
	}

	session, rec := newEnforcementSession(t)
	rec.posterList = func(context.Context, core.PosterListRequest) (*core.PosterPage, error) { return nil, posterErr }
	posterRes := callTool(t, session, posterListToolName, map[string]any{"cursor": queryToken})

	queryDeps := (&enforcementDeps{}).baseDeps()
	queryDeps.Query = func(context.Context, core.PageRequest) (*core.Page, error) { return nil, queryErr }
	queryRes := callTool(t, newSessionFromDeps(t, queryDeps), queryToolName, map[string]any{"cursor": posterToken})

	if !posterRes.IsError || !queryRes.IsError {
		t.Fatalf("IsError: poster list=%v query=%v; want both true", posterRes.IsError, queryRes.IsError)
	}
	posterText, queryText := textOfResult(posterRes), textOfResult(queryRes)
	const want = ": cursor: cursor: issued by a different operation; re-issue the query from page 1"
	if posterText != posterListToolName+want {
		t.Errorf("poster list text = %q; want %q", posterText, posterListToolName+want)
	}
	if queryText != queryToolName+want {
		t.Errorf("query text = %q; want %q", queryText, queryToolName+want)
	}
	if p, q := strings.TrimPrefix(posterText, posterListToolName), strings.TrimPrefix(queryText, queryToolName); p != q {
		t.Errorf("cursor-error wording differs after the tool name:\n poster list: %q\n query:       %q", p, q)
	}
}
