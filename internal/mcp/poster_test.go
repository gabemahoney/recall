package mcp

// MCP recall_poster_list / recall_poster_get / recall_poster_lookup and
// membership-read recall_poster_conversations / recall_conversation_members
// binding tests, the poster counterpart of
// status_test.go.
//
// The tools are thin bindings: they decode their arguments into the core
// request, call the injected PosterListFunc / PosterGetFunc /
// PosterLookupFunc / PosterConversationsFunc / ConversationMembersFunc,
// and render the shared *core.PosterPage / core.PosterRecord /
// *core.PosterLookupPage / *core.PosterConversationsPage /
// *core.ConversationMembersPage as JSON. Every case drives the
// real registration path (NewInProcess through newSDKServer, over the
// in-memory transport) with enforcement_test.go's enforcementDeps, whose
// poster closures capture the request they receive and return an
// overridable result. This file pins:
//
//   - the input-schema declarations: a closed object
//     (additionalProperties=false) whose properties are exactly the
//     operation's parameters, so no tool has an identity, caller or
//     principal argument;
//   - argument decoding: each argument reaches the core request faithfully,
//     with absence kept distinct from an explicit value (bot absent vs
//     false vs true; include_gone absent, so the core default true
//     applies, vs explicit; exact absent vs false vs true; an empty name
//     still present), and poster_id, name and conversation pass verbatim;
//   - rendering: the TextContent is byte-equal to the indented JSON
//     encoding of the closure's returned struct, and StructuredContent
//     carries the same value;
//   - cursor-error parity: a cursor the core rejects is worded exactly as
//     recall_query words its own cursor errors.
//
// Deliberately elsewhere: the schema-boundary accept/reject decision
// (enforcement_test.go); the exact text and recording of the pre-closure
// rejections — cursor with fresh parameters (every offender named), a
// lookup with no name, a membership read with no positional, k /
// max_total bounds, empty source, malformed poster_id or conversation —
// (handler_rejection_recording_test.go); the text of closure errors —
// not-found naming the ID, the wrong-operation cursor, a lookup name
// empty after normalization, a membership read's caller refusal — and
// their zero-row rule (the boundary-rule test in the same file); the
// Handler invariants (invariants_test.go); the caller declaration reaching
// the membership closures and byte identity against the real CLI
// (test/acceptance).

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
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary
)

// Package-local poster IDs for this package's tests. Package mcp cannot
// import testkit (testkit imports internal/mcp, so the test build would be
// an import cycle), and the lint forbids typing testkit's fixture
// IDs as literals. These are syntactically valid placeholder IDs of their
// own, the same approach internal/store/schema_test.go takes; nothing here
// depends on a fixture, only on the IDs being well formed and distinct.
const (
	mcpTestPosterID      = "work:U0MCPTEST01"
	mcpTestPosterIDOther = "work:U0MCPTEST02"
	// mcpTestPosterIDColonNative has a native ID that itself contains the
	// ':' separator.
	mcpTestPosterIDColonNative = "work:C0MCPTEST01:thread"
	// mcpTestConversationRef is a well-formed conversation reference
	// <instance>:<native-conversation-id>, on the same terms as the IDs.
	mcpTestConversationRef = "work:C0MCPTEST01"
)

// Package-local lookup names, on the same terms as the IDs above: the
// lookup closure is a stub here, so no name is matched and none needs to
// come from testkit's name-lookup fixture (which this package cannot
// import). mcpTestLookupName is any non-empty name; mcpTestLookupBlankName
// is present but empty after normalization (whitespace and a lone '@').
const (
	mcpTestLookupName      = "mcp-test-name"
	mcpTestLookupBlankName = "  @ "
)

// lookupNameEmptyErr returns the real core error for a lookup name empty
// after normalization, so the cases that inject it into a lookup closure
// inject exactly what core.PosterLookup returns. PosterLookupStateDir
// rejects such a name before opening the store, so the temp dir is never
// written.
func lookupNameEmptyErr(t *testing.T) error {
	t.Helper()
	_, err := core.PosterLookupStateDir(context.Background(), t.TempDir(), core.PosterLookupRequest{Name: ptr(mcpTestLookupBlankName)})
	if !errors.Is(err, core.ErrPosterLookupNameEmpty) {
		t.Fatalf("core lookup of a blank name: err = %v; want one wrapping core.ErrPosterLookupNameEmpty", err)
	}
	return err
}

// ptr returns a pointer to v, for building the presence-tracked fields of
// core.PosterListRequest.
func ptr[T any](v T) *T { return &v }

// TestPosterMCP_SchemaDeclarations pins every poster tool's input schema to
// its wire form: a closed object whose property set is exactly the
// operation's parameters. Exact set equality is what proves the rule
// that no identity, caller or principal argument exists — any added
// property fails here. recall_poster_get additionally requires poster_id;
// recall_poster_lookup and the membership reads require nothing in the
// schema (name, poster_id and conversation are required only on a fresh
// request, which the handler enforces); recall_poster_list
// declares include_gone's default as true and recall_poster_lookup
// declares exact's default as false.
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
		{
			name:   posterLookupToolName,
			schema: posterLookupInputSchema,
			wantProps: []string{
				string(core.PosterParamName),
				string(core.PosterParamExact),
				string(core.PosterParamK),
				string(core.PosterParamMaxTotal),
				string(core.PosterParamCursor),
			},
		},
		{
			name:   posterConversationsToolName,
			schema: posterConversationsInputSchema,
			wantProps: []string{
				string(core.PosterParamPosterID),
				string(core.PosterParamK),
				string(core.PosterParamMaxTotal),
				string(core.PosterParamCursor),
			},
		},
		{
			name:   conversationMembersToolName,
			schema: conversationMembersInputSchema,
			wantProps: []string{
				string(core.PosterParamConversation),
				string(core.PosterParamHumansOnly),
				string(core.PosterParamK),
				string(core.PosterParamMaxTotal),
				string(core.PosterParamCursor),
			},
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

	defaults := []struct {
		schema string
		param  core.PosterParam
		want   bool
	}{
		{posterListInputSchema, core.PosterParamIncludeGone, true},
		{posterLookupInputSchema, core.PosterParamExact, false},
	}
	for _, d := range defaults {
		var schema struct {
			Properties map[string]json.RawMessage `json:"properties"`
		}
		if err := json.Unmarshal([]byte(d.schema), &schema); err != nil {
			t.Fatalf("schema: %v", err)
		}
		var prop struct {
			Default *bool `json:"default"`
		}
		if err := json.Unmarshal(schema.Properties[string(d.param)], &prop); err != nil {
			t.Fatalf("%s property: %v", d.param, err)
		}
		if prop.Default == nil || *prop.Default != d.want {
			t.Errorf("%s default = %v; want %v", d.param, prop.Default, d.want)
		}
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

// TestPosterMCP_LookupArgumentsDecodeToCoreRequest pins that
// recall_poster_lookup hands the core exactly the request its arguments
// describe. exact is presence-tracked (absent, false and true are three
// requests), the name passes raw — an empty one is still present, for the
// core to reject — and an empty cursor is absent, as on recall_query.
func TestPosterMCP_LookupArgumentsDecodeToCoreRequest(t *testing.T) {
	cases := []struct {
		name string
		args map[string]any
		want core.PosterLookupRequest
	}{
		{name: "name only, exact absent", args: map[string]any{"name": mcpTestLookupName}, want: core.PosterLookupRequest{Name: ptr(mcpTestLookupName)}},
		{name: "exact false", args: map[string]any{"name": mcpTestLookupName, "exact": false}, want: core.PosterLookupRequest{Name: ptr(mcpTestLookupName), Exact: ptr(false)}},
		{name: "exact true", args: map[string]any{"name": mcpTestLookupName, "exact": true}, want: core.PosterLookupRequest{Name: ptr(mcpTestLookupName), Exact: ptr(true)}},
		{name: "name passed raw", args: map[string]any{"name": mcpTestLookupBlankName}, want: core.PosterLookupRequest{Name: ptr(mcpTestLookupBlankName)}},
		{name: "empty name is present", args: map[string]any{"name": ""}, want: core.PosterLookupRequest{Name: ptr("")}},
		{
			name: "every fresh parameter",
			args: map[string]any{"name": mcpTestLookupName, "exact": true, "k": 1000, "max_total": 1},
			want: core.PosterLookupRequest{Name: ptr(mcpTestLookupName), Exact: ptr(true), K: ptr(1000), MaxTotal: ptr(1)},
		},
		{name: "cursor alone", args: map[string]any{"cursor": "opaque-token"}, want: core.PosterLookupRequest{Cursor: "opaque-token"}},
		{name: "empty cursor is absent", args: map[string]any{"cursor": "", "name": mcpTestLookupName}, want: core.PosterLookupRequest{Name: ptr(mcpTestLookupName)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, posterLookupToolName, tc.args)
			if res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.posterLookupReqs) != 1 {
				t.Fatalf("PosterLookupFunc received %d requests; want 1", len(rec.posterLookupReqs))
			}
			if got := rec.posterLookupReqs[0]; !reflect.DeepEqual(got, tc.want) {
				gb, _ := json.Marshal(got)
				wb, _ := json.Marshal(tc.want)
				t.Errorf("core request = %s; want %s", gb, wb)
			}
		})
	}
}

// TestPosterMCP_MembershipArgumentsDecodeToCoreRequest pins that
// recall_poster_conversations and recall_conversation_members hand the
// core exactly the request their arguments describe. Every fresh
// parameter is presence-tracked (an empty positional is still present,
// for the handler to reject; a cursor alone carries none), the positional
// passes verbatim — a native ID containing ':' included — and an empty
// cursor is absent, as on recall_query. No caller is declared on the
// in-process transport, so the request's declaration is the zero value.
func TestPosterMCP_MembershipArgumentsDecodeToCoreRequest(t *testing.T) {
	conversations := []struct {
		name string
		args map[string]any
		want core.PosterConversationsRequest
	}{
		{name: "poster_id only", args: map[string]any{"poster_id": mcpTestPosterID}, want: core.PosterConversationsRequest{PosterID: ptr(mcpTestPosterID)}},
		{name: "poster_id with colon in native id", args: map[string]any{"poster_id": mcpTestPosterIDColonNative}, want: core.PosterConversationsRequest{PosterID: ptr(mcpTestPosterIDColonNative)}},
		{
			name: "every fresh parameter",
			args: map[string]any{"poster_id": mcpTestPosterID, "k": 1000, "max_total": 1},
			want: core.PosterConversationsRequest{PosterID: ptr(mcpTestPosterID), K: ptr(1000), MaxTotal: ptr(1)},
		},
		{name: "cursor alone", args: map[string]any{"cursor": "opaque-token"}, want: core.PosterConversationsRequest{Cursor: "opaque-token"}},
		{name: "empty cursor is absent", args: map[string]any{"cursor": "", "poster_id": mcpTestPosterID}, want: core.PosterConversationsRequest{PosterID: ptr(mcpTestPosterID)}},
	}
	for _, tc := range conversations {
		t.Run(posterConversationsToolName+"/"+tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			if res := callTool(t, session, posterConversationsToolName, tc.args); res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.posterConversationsReqs) != 1 {
				t.Fatalf("PosterConversationsFunc received %d requests; want 1", len(rec.posterConversationsReqs))
			}
			if got := rec.posterConversationsReqs[0]; !reflect.DeepEqual(got, tc.want) {
				gb, _ := json.Marshal(got)
				wb, _ := json.Marshal(tc.want)
				t.Errorf("core request = %s; want %s", gb, wb)
			}
		})
	}

	members := []struct {
		name string
		args map[string]any
		want core.ConversationMembersRequest
	}{
		{name: "explicit false", args: map[string]any{"conversation": mcpTestConversationRef, "humans_only": false}, want: core.ConversationMembersRequest{Conversation: ptr(mcpTestConversationRef), HumansOnly: ptr(false)}},
		{name: "conversation only", args: map[string]any{"conversation": mcpTestConversationRef}, want: core.ConversationMembersRequest{Conversation: ptr(mcpTestConversationRef)}},
		{
			name: "every fresh parameter",
			args: map[string]any{"conversation": mcpTestConversationRef, "k": 1, "max_total": 300, "humans_only": true},
			want: core.ConversationMembersRequest{Conversation: ptr(mcpTestConversationRef), K: ptr(1), MaxTotal: ptr(300), HumansOnly: ptr(true)},
		},
		{name: "cursor alone", args: map[string]any{"cursor": "opaque-token"}, want: core.ConversationMembersRequest{Cursor: "opaque-token"}},
		{name: "empty cursor is absent", args: map[string]any{"cursor": "", "conversation": mcpTestConversationRef}, want: core.ConversationMembersRequest{Conversation: ptr(mcpTestConversationRef)}},
	}
	for _, tc := range members {
		t.Run(conversationMembersToolName+"/"+tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			if res := callTool(t, session, conversationMembersToolName, tc.args); res.IsError {
				t.Fatalf("IsError=true; payload=%s", textOfResult(res))
			}
			if len(rec.conversationMembersReqs) != 1 {
				t.Fatalf("ConversationMembersFunc received %d requests; want 1", len(rec.conversationMembersReqs))
			}
			if got := rec.conversationMembersReqs[0]; !reflect.DeepEqual(got, tc.want) {
				gb, _ := json.Marshal(got)
				wb, _ := json.Marshal(tc.want)
				t.Errorf("core request = %s; want %s", gb, wb)
			}
		})
	}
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
// every poster tool: the TextContent is byte-equal to the indented JSON
// encoding of exactly the struct the closure returned — the form
// recall_query uses and `recall poster list|get|lookup --json` prints — and
// StructuredContent carries the same value. The cases cover known and
// unknown flags, a poster with no current name, a page with and without a
// continuation cursor, an empty page (results is [], never null), lookup
// candidates with a known and an unknown current name and a score that is
// not a short decimal, and membership entries with known and unknown
// names and flags.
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
	exactCand := core.PosterLookupCandidate{
		PosterID:             mcpTestPosterID,
		MatchedName:          "example-name",
		MatchedNameIsCurrent: true,
		CurrentName:          ptr("example-name"),
		Score:                1,
		MatchKind:            "exact",
	}
	formerCand := core.PosterLookupCandidate{
		PosterID:    mcpTestPosterIDOther,
		MatchedName: "earlier-name",
		CurrentName: nil,
		Score:       151.0 / 180.0,
		MatchKind:   "substring",
	}
	namedConv := core.PosterConversation{
		Conversation: mcpTestConversationRef,
		CurrentName:  ptr("example-channel"),
		Kind:         "channel",
		FirstSeen:    first,
		LastSeen:     last,
	}
	unnamedConv := core.PosterConversation{
		Conversation: mcpTestPosterIDColonNative,
		Kind:         "channel",
		FirstSeen:    first,
		LastSeen:     first,
	}
	knownMember := core.ConversationMember{PosterID: mcpTestPosterID, CurrentName: ptr("example-name"), IsBot: ptr(true), Gone: ptr(false)}
	unknownMember := core.ConversationMember{PosterID: mcpTestPosterIDOther}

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
		{
			name: "lookup page with cursor",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName, "k": 2},
			want: &core.PosterLookupPage{Results: []core.PosterLookupCandidate{exactCand, formerCand}, HasMore: true, NextCursor: ptr("next-token")},
		},
		{
			name: "lookup terminal page beyond budget",
			tool: posterLookupToolName,
			args: map[string]any{"cursor": "opaque"},
			want: &core.PosterLookupPage{Results: []core.PosterLookupCandidate{formerCand}, MoreBeyondBudget: true},
		},
		{
			name: "lookup empty page",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName, "exact": true},
			want: &core.PosterLookupPage{Results: []core.PosterLookupCandidate{}},
		},
		{
			name: "poster conversations page with cursor",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID, "k": 2},
			want: &core.PosterConversationsPage{Results: []core.PosterConversation{namedConv, unnamedConv}, HasMore: true, NextCursor: ptr("next-token")},
		},
		{
			name: "poster conversations empty page",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterIDOther},
			want: &core.PosterConversationsPage{Results: []core.PosterConversation{}},
		},
		{
			name: "conversation members terminal page beyond budget",
			tool: conversationMembersToolName,
			args: map[string]any{"cursor": "opaque"},
			want: &core.ConversationMembersPage{Results: []core.ConversationMember{knownMember, unknownMember}, MoreBeyondBudget: true},
		},
		{
			name: "conversation members empty page",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef},
			want: &core.ConversationMembersPage{Results: []core.ConversationMember{}},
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
			case *core.PosterLookupPage:
				rec.posterLookup = func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) { return v, nil }
			case *core.PosterConversationsPage:
				rec.posterConversations = func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
					return v, nil
				}
			case *core.ConversationMembersPage:
				rec.conversationMembers = func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
					return v, nil
				}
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
// recall_poster_list as on recall_query — "<tool>: " followed by the
// codec's message. The errors are the real codec's wrong-operation
// rejections: a poster-list cursor handed to the query, and a
// query cursor handed to the poster list. The codec's message itself begins
// "cursor: ", so on both tools the word appears once; the wording is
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
	const want = ": cursor: issued by a different operation; re-issue the query from page 1"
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

// membershipCallerSentence is the closing sentence both membership tools'
// advertised descriptions carry: the caller gate's refusals.
const membershipCallerSentence = "Conversation membership is protected: in a connector deployment with enforcement on, " +
	"an undeclared or unrecognized caller is refused, and without visibility.yaml every caller but admin is refused " +
	"(visibility config missing); while a recall config file is invalid, every caller is refused, admin included."

// TestPosterMCP_MembershipDescriptionsEndWithCallerSentence pins that
// recall_poster_conversations and recall_conversation_members, as
// advertised over tools/list, both end with the caller sentence.
func TestPosterMCP_MembershipDescriptionsEndWithCallerSentence(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	descriptions := make(map[string]string, len(res.Tools))
	for _, tool := range res.Tools {
		descriptions[tool.Name] = tool.Description
	}
	for _, name := range []string{posterConversationsToolName, conversationMembersToolName} {
		desc, ok := descriptions[name]
		if !ok {
			t.Errorf("%s not advertised", name)
			continue
		}
		if !strings.HasSuffix(desc, " "+membershipCallerSentence) {
			t.Errorf("%s description does not end with the caller sentence:\n%s", name, desc)
		}
	}
}

// TestPosterToolDescriptions_CarryThePrivacySentence pins
// for the tool descriptions: the poster list, get and lookup descriptions
// each end with core's one privacy sentence, once, and that sentence says
// Topics are private to their owner. The membership reads' descriptions
// carry the caller sentence instead and no privacy sentence.
func TestPosterToolDescriptions_CarryThePrivacySentence(t *testing.T) {
	if !strings.Contains(core.PosterPrivacyClause, "Topics are private to their owner") {
		t.Fatalf("core.PosterPrivacyClause = %q; want it to say Topics are private to their owner", core.PosterPrivacyClause)
	}
	if !strings.HasSuffix(core.PosterNotPrivateSentence, core.PosterPrivacyClause+".") {
		t.Fatalf("core.PosterNotPrivateSentence = %q; want it to end with the clause", core.PosterNotPrivateSentence)
	}
	descriptions := map[string]string{}
	for _, tool := range Tools() {
		descriptions[tool.Name] = tool.Description
	}
	for _, name := range []string{posterListToolName, posterGetToolName, posterLookupToolName} {
		desc, ok := descriptions[name]
		if !ok {
			t.Errorf("%s not registered", name)
			continue
		}
		if !strings.HasSuffix(desc, " "+core.PosterNotPrivateSentence) {
			t.Errorf("%s description does not end with the privacy sentence:\n%s", name, desc)
		}
		if n := strings.Count(desc, core.PosterPrivacyClause); n != 1 {
			t.Errorf("%s description holds the privacy clause %d times; want once", name, n)
		}
	}
	for _, name := range []string{posterConversationsToolName, conversationMembersToolName} {
		if strings.Contains(descriptions[name], core.PosterPrivacyClause) {
			t.Errorf("%s description carries the poster privacy clause; it belongs to the poster records' descriptions", name)
		}
	}
}

// Reject wrong filter types and either explicit value beside a cursor
// before calling core.
func TestPosterMCP_HumansOnlyRejections(t *testing.T) {
	for _, args := range []map[string]any{
		{"conversation": mcpTestConversationRef, "humans_only": "true"},
		{"cursor": "opaque", "humans_only": true},
		{"cursor": "opaque", "humans_only": false},
	} {
		session, rec := newEnforcementSession(t)
		res := callTool(t, session, conversationMembersToolName, args)
		if !res.IsError || len(rec.conversationMembersReqs) != 0 {
			t.Fatalf("filter rejection: result=%s calls=%d", textOfResult(res), len(rec.conversationMembersReqs))
		}
		if _, ok := args["cursor"]; ok && !strings.Contains(textOfResult(res), "humans_only") {
			t.Errorf("missing offender: %s", textOfResult(res))
		}
	}
}
