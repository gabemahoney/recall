package mcp

// mcp_handler rejection-recording and boundary-rule tests. This file pins the handler-tier half of the pre-core
// rejection log: the mcp_handler class the handlers stamp through the
// shared handlerRejection funnel (server.go), and the discriminator
// that separates a recorded row from a silent tool error.
//
// # The discriminator: "closure invoked"
//
// The MCP no-record set is defined by whether the bound CORE CLOSURE
// (Query / Annotate / Status / PosterList / PosterGet / PosterLookup /
// PosterConversations / ConversationMembers / TopicUsage) was INVOKED — NOT by whether a core call
// conceptually happened. This is the deliberate asymmetry with the CLI's
//  rule (which keys on the core CALL). Concretely:
//
//   - A pre-closure rejection (bad args caught before the handler dispatches
//     to the bound closure) records exactly ONE mcp_handler row and the
//     closure counter stays ZERO: row recorded => closure not invoked.
//
//   - A post-closure error (the closure ran and returned a plain error, a
//     QueryRefusalError, an IngestRefusalError, annotate's admin-only
//     OperatorRefusalError, a CursorError that
//     reshapeQueryError, handlePosterList or handlePosterLookup restates,
//     a PosterNotFoundError, poster lookup's empty-after-normalization
//     PosterValidationError, or a membership read's AccessRefusalError or
//     CursorError) surfaces a tool error to the client but
//     records ZERO rows, with the closure counter proving the closure WAS
//     invoked: closure invoked => no row.
//
// This file asserts the discriminator BOTH ways. The handler-recording table
// pins the pre-closure direction (one row, zero closure calls) for every
// reachable pre-closure raise site; the boundary-rule test pins the
// post-closure direction (zero rows, closure demonstrably invoked) for
// failing closures, both refusal shapes, reshaped CursorErrors (query,
// poster list, poster lookup and the membership reads), poster get's
// not-found, poster lookup's empty-after-normalization name and the
// membership reads' caller refusal.
//
// # Reachability notes (structurally-covered, not tested here)
//
//   - core.NewFilter failure inside handleQuery is UNREACHABLE through the
//     real registration path: buildKVPairs shadows NewFilter's only error
//     (an empty pair key) before NewFilter is called. It is covered
//     structurally by the impl's uniform handlerRejection helper and its
//     boundary comment; this file does not manufacture it.
//
//   - recall_status's takes-no-arguments handler probe is likewise
//     UNREACHABLE through a real session: statusInputSchema declares
//     additionalProperties=false with no properties, so any argument object
//     with a key is rejected at the schema boundary (an mcp_schema row, owned
//     by the schema-recording sibling test) before handleStatus's defensive
//     probe runs. The probe is retained as defense in depth; it is not an
//     mcp_handler row through the registration wiring, so it is not asserted
//     as one here.
//
//   - half_life_days NaN / +Inf reach a distinct handler branch, but neither
//     is expressible as a JSON number, so they cannot arrive through a real
//     CallTool. The reachable non-positive branch (half_life_days <= 0) is
//     covered below; the NaN/Inf branches are covered structurally by the
//     shared handlerRejection helper.
//
// Every case drives the REAL in-process registration path (NewInProcess via
// newEnforcementSessionRecording, reusing enforcement_test.go's capturing
// recorder and its per-closure invocation counters). The verbatim
// raw arguments are asserted byte-for-byte against the exact JSON payload the
// caller sent (json.RawMessage in, bytesEqual out — the recorder must not
// reserialize or normalize). Class comparisons use core.RejectionMCPHandler;
// tool names use the queryToolName/… constants. No class or tool-name string
// literals.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/topickey"
)

// callRawRecording drives one tool call through a fresh recording in-process
// session with the VERBATIM raw JSON bytes (not a map, so the recorded
// rawArgs can be asserted byte-for-byte). It returns the result and the
// recorder holding the captured rows and the per-closure invocation
// counters.
func callRawRecording(t *testing.T, tool string, raw json.RawMessage) (*sdk.CallToolResult, *enforcementDeps) {
	t.Helper()
	session, rec := newEnforcementSessionRecording(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      tool,
		Arguments: raw,
	})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", tool, err)
	}
	return res, rec
}

// TestMCPHandlerRejectionRecording is the pre-closure direction of the
// discriminator: every reachable handler-tier raise site records EXACTLY ONE
// mcp_handler row and dispatches to NO core closure. Each row carries the
// class (core.RejectionMCPHandler), the attempted tool name, the VERBATIM raw
// arguments (byte-identical to what the caller sent), and error_text equal to
// the exact tool-error text the client sees. Every closure counter must be
// zero: a recorded row means the bound closure was NOT invoked.
//
// The poster cases pin pre-closure rejections, each worded in
// recall_query's conventions: a cursor with one or with every fresh
// parameter (every offender named in snake_case, in canonical order), the
// k / max_total bounds, an empty source, and a malformed or empty
// poster_id. The recall_poster_lookup cases pin its pre-closure
// rejections the same way: a cursor with one or with every fresh
// parameter (name and exact included, even when empty or false), a fresh
// lookup with no name, the k / max_total bounds and an argument the
// typed decode cannot hold. The recall_query poster cases pin pre-closure rejections: poster as a cursor offender (alone, empty and
// beside its neighbours) and a fresh poster empty after normalization.
// The recall_poster_conversations and
// recall_conversation_members cases pin the membership reads' pre-closure
// rejections under the same conventions, with the positional (poster_id,
// conversation) worded "<param>: <reason>": a cursor with one or with
// every fresh parameter, a missing or malformed positional, the k /
// max_total bounds and an argument the typed decode cannot hold.
//
// Only raise sites REACHABLE through the real registration path appear here.
// The schema-shadowed sites (core.NewFilter, the recall_status probe, the
// half_life_days NaN/Inf branches) are covered structurally per the file
// docstring, not manufactured.
func TestMCPHandlerRejectionRecording(t *testing.T) {
	cases := []struct {
		name    string
		tool    string
		raw     json.RawMessage
		wantMsg string
		// wantPrefix, when non-empty, is a product-owned prefix the
		// tool-error text must start with, for cases whose text is not
		// pinned exactly.
		wantPrefix string
		// pinExactText selects the assertion posture for the tool-error text.
		// When true (the default for product-owned wording), the client-facing
		// text and the row errText are pinned byte-equal to wantMsg. When false,
		// wantMsg is left empty and the load-bearing property — the row
		// errText byte-equals the tool-error text the caller saw — is asserted
		// against textOfResult(res) instead, so cases whose message embeds
		// Go-stdlib error prose (time.Parse / encoding/json wording, fragile
		// across Go releases) are not pinned to that prose verbatim.
		pinExactText bool
	}{
		{name: "fetch/id-overflows-int64", tool: fetchToolName, raw: json.RawMessage(`{"ids":[9223372036854775808]}`), wantPrefix: "recall_fetch: invalid arguments: "},
		{name: "fetch/missing-ids", tool: fetchToolName, raw: json.RawMessage(`{}`), wantMsg: "recall_fetch: ids: required on a fresh request", pinExactText: true},
		// Non-Topic tools preserve the convention that top-level null means absent arguments.
		{name: "fetch/null-object", tool: fetchToolName, raw: json.RawMessage(`null`), wantMsg: "recall_fetch: ids: required on a fresh request", pinExactText: true},
		{name: "fetch/empty-cursor-is-fresh", tool: fetchToolName, raw: json.RawMessage(`{"cursor":""}`), wantMsg: "recall_fetch: ids: required on a fresh request", pinExactText: true},
		{name: "fetch/empty-ids", tool: fetchToolName, raw: json.RawMessage(`{"ids":[]}`), wantMsg: "recall_fetch: ids: must list 1 to 1000 IDs (got 0)", pinExactText: true},
		{name: "fetch/cursor-with-empty-ids", tool: fetchToolName, raw: json.RawMessage(`{"cursor":"opaque","ids":[]}`), wantMsg: "recall_fetch: cursor is exclusive with fresh-query parameters; remove: ids", pinExactText: true},
		{name: "fetch/overlong-ids", tool: fetchToolName, raw: wireBytes(t, map[string]any{"ids": make([]int64, core.MaxFetchIDs+1)}), wantMsg: "recall_fetch: ids: must list 1 to 1000 IDs (got 1001)", pinExactText: true},
		{name: "fetch/nonpositive-id", tool: fetchToolName, raw: json.RawMessage(`{"ids":[-9223372036854775808]}`), wantMsg: "recall_fetch: ids: must be >= 1 (got -9223372036854775808)", pinExactText: true},
		{
			// Fresh query with no cursor and no intent: conditional
			// requiredness the flat schema cannot express, enforced in-handler.
			name:         "query/missing-intent",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"text":"deploy rollback"}`),
			wantMsg:      "recall_query: intent is required on fresh queries; pass the underlying natural-language question verbatim",
			pinExactText: true,
		},
		{
			// Cursor exclusivity: the offender is named so the caller
			// drops exactly the wrong parameter.
			name:         "query/cursor-exclusivity",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","text":"x"}`),
			wantMsg:      "recall_query: cursor is exclusive with fresh-query parameters; remove: text",
			pinExactText: true,
		},
		{
			// the poster filter is fresh-query only (its resolved
			// set is frozen in the cursor), so it is a cursor offender on
			// its own.
			name:         "query/cursor-exclusivity-poster",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","poster":"` + mcpTestPosterID + `"}`),
			wantMsg:      "recall_query: cursor is exclusive with fresh-query parameters; remove: poster",
			pinExactText: true,
		},
		{
			// A present-but-empty poster is still a supplied fresh-query
			// parameter: exclusivity runs before the empty-value check, so
			// the refusal names poster rather than reporting it empty.
			name:         "query/cursor-exclusivity-poster-empty",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","poster":""}`),
			wantMsg:      "recall_query: cursor is exclusive with fresh-query parameters; remove: poster",
			pinExactText: true,
		},
		{
			// poster beside its canonical neighbours, given in reverse key
			// order: offenders are named in canonical order, after before
			// author and poster right after author.
			name:         "query/cursor-exclusivity-poster-combined-order",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","poster":"` + mcpTestPosterID + `","author":"` + mcpTestPosterIDOther + `","after":"2026-01-01T00:00:00Z"}`),
			wantMsg:      "recall_query: cursor is exclusive with fresh-query parameters; remove: after, author, poster",
			pinExactText: true,
		},
		{
			// Every fresh parameter, in scrambled key order: each is named
			// in the CLI's cursorConflictFlags order (positional text
			// first, intent last), in snake_case.
			name: "query/cursor-exclusivity-every-fresh-parameter",
			tool: queryToolName,
			raw: json.RawMessage(`{"half_life_days":7,"k":5,"intent":"q","filters":[{"key":"k"}],"before":"2026-02-01T00:00:00Z",` +
				`"poster":"` + mcpTestPosterID + `","max_total":10,"author":"` + mcpTestPosterIDOther + `","after":"2026-01-01T00:00:00Z",` +
				`"scope":"s","source":"src","mode":"lexical","text":"x","cursor":"opaque"}`),
			wantMsg: "recall_query: cursor is exclusive with fresh-query parameters; remove: " +
				"text, mode, source, scope, after, before, author, poster, filters, k, max_total, half_life_days, intent",
			pinExactText: true,
		},
		{
			// a fresh query whose poster is empty after
			// normalization (whitespace only; the JSON \t escape decodes to
			// a tab) is rejected in-handler before the closure runs.
			name:         "query/poster-empty",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","poster":" \t "}`),
			wantMsg:      "recall_query: poster: must not be empty after normalization",
			pinExactText: true,
		},
		{
			// Non-positive k: explicit 0 is a surface error (absence would take
			// the core default). Integer type passes the schema; the bound is
			// a handler check.
			name:         "query/k-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","k":0}`),
			wantMsg:      "recall_query: k must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			// k above core.MaxK (1000): the schema has no maximum, so the ceiling
			// is a handler check.
			name:         "query/k-over-max",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","k":1001}`),
			wantMsg:      "recall_query: k must be <= 1000 (got 1001)",
			pinExactText: true,
		},
		{
			name:         "query/max-total-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","max_total":0}`),
			wantMsg:      "recall_query: max_total must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			// half_life_days non-positive: the reachable bad shape (NaN / +Inf
			// are not expressible as JSON numbers, so they cannot arrive here).
			name:         "query/half-life-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","half_life_days":-1.5}`),
			wantMsg:      "recall_query: half_life_days must be > 0 (got -1.5)",
			pinExactText: true,
		},
		{
			// Malformed RFC3339 after: string type passes the schema; the parse
			// is a handler check. The message embeds time.Parse's stdlib prose
			// (fragile across Go releases), so the exact text is NOT pinned — only
			// the property (row errText == the tool-error text the caller
			// saw) is asserted for this case.
			name: "query/after-malformed",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","after":"nope"}`),
		},
		{
			// Malformed RFC3339 before: the sibling field, to pin that both
			// bounds funnel through the same handler raise site with their own
			// field name. Same stdlib-prose fragility as after-malformed, so the
			// exact text is not pinned — only the errText == wire-text
			// property is asserted.
			name: "query/before-malformed",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","before":"nope"}`),
		},
		{
			// Empty filter key: the schema requires the "key" property to be
			// present, but an empty string satisfies it — buildKVPairs rejects
			// the empty value in the handler, naming the entry position.
			name:         "query/empty-filter-key",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","filters":[{"key":""}]}`),
			wantMsg:      "recall_query: filters[0]: empty key",
			pinExactText: true,
		},
		{
			// Typed-struct unmarshal failure: an integer within the schema's
			// "integer" type but overflowing Go int. The schema map-decode
			// accepts it; the handler's json.Unmarshal into queryArgs.k fails,
			// funnelling through the same mcp_handler raise site. The message
			// embeds encoding/json's stdlib prose (fragile across Go releases), so
			// the exact text is not pinned — only the errText == wire-text
			// property is asserted.
			name:       "query/args-unmarshal-failure",
			tool:       queryToolName,
			raw:        json.RawMessage(`{"intent":"q","k":99999999999999999999}`),
			wantPrefix: "recall_query: invalid arguments: ",
		},
		{
			// max_total has no service-imposed maximum, but one past
			// math.MaxInt64 cannot be represented. It is rejected, like an
			// oversized k above, never clamped into a silently truncating
			// chain. math.MaxInt64 itself is accepted (see
			// test/acceptance/cross_surface_max_total_test.go).
			name:       "query/max-total-past-max-int64",
			tool:       queryToolName,
			raw:        json.RawMessage(`{"intent":"q","max_total":9223372036854775808}`),
			wantPrefix: "recall_query: invalid arguments: ",
		},
		{
			// Annotate item-reference conflict: both item_id and
			// source/external_id supplied (buildItemRef rejects "both").
			name:         "annotate/item-reference-conflict",
			tool:         annotateToolName,
			raw:          json.RawMessage(`{"item_id":1,"source":"s","external_id":"e","tags":["x"]}`),
			wantMsg:      "recall_annotate: item reference: item_id and source/external_id are mutually exclusive; supply exactly one form",
			pinExactText: true,
		},
		{
			name:         "poster-list/cursor-with-one-fresh-parameter",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","k":5}`),
			wantMsg:      "recall_poster_list: cursor is exclusive with fresh-query parameters; remove: k",
			pinExactText: true,
		},
		{
			// Every fresh parameter, sent in non-canonical order and with
			// falsy values (bot=false, include_gone=false, source=""): each
			// is still present, so each is an offender, named in canonical
			// order.
			name:         "poster-list/cursor-with-every-fresh-parameter",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"max_total":1,"k":1,"include_gone":false,"source":"","bot":false,"cursor":"opaque"}`),
			wantMsg:      "recall_poster_list: cursor is exclusive with fresh-query parameters; remove: bot, source, include_gone, k, max_total",
			pinExactText: true,
		},
		{
			name:         "poster-list/k-non-positive",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"k":0}`),
			wantMsg:      "recall_poster_list: k must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			name:         "poster-list/k-over-max",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"k":1001}`),
			wantMsg:      "recall_poster_list: k must be <= 1000 (got 1001)",
			pinExactText: true,
		},
		{
			name:         "poster-list/max-total-non-positive",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"max_total":0}`),
			wantMsg:      "recall_poster_list: max_total must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			name:         "poster-list/empty-source",
			tool:         posterListToolName,
			raw:          json.RawMessage(`{"source":""}`),
			wantMsg:      "recall_poster_list: source must not be empty",
			pinExactText: true,
		},
		{
			// The reason after the quoted ID is internal/ident's parse
			// error, owned by that package's tests, so only the
			// product-owned prefix (parameter name and quoted value) is
			// pinned here.
			name:       "poster-get/malformed-poster-id",
			tool:       posterGetToolName,
			raw:        json.RawMessage(`{"poster_id":"no-separator"}`),
			wantPrefix: `recall_poster_get: poster_id: malformed poster ID "no-separator": `,
		},
		{
			// An empty string satisfies the schema's required string; the
			// handler rejects it as malformed.
			name:       "poster-get/empty-poster-id",
			tool:       posterGetToolName,
			raw:        json.RawMessage(`{"poster_id":""}`),
			wantPrefix: `recall_poster_get: poster_id: malformed poster ID "": `,
		},
		{
			name:         "poster-lookup/cursor-with-one-fresh-parameter",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","name":"` + mcpTestLookupName + `"}`),
			wantMsg:      "recall_poster_lookup: cursor is exclusive with fresh-query parameters; remove: name",
			pinExactText: true,
		},
		{
			// Every fresh parameter, sent in non-canonical order with an
			// empty name and exact=false: each is present, so each is an
			// offender, named in canonical order.
			name:         "poster-lookup/cursor-with-every-fresh-parameter",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"max_total":1,"k":1,"exact":false,"name":"","cursor":"opaque"}`),
			wantMsg:      "recall_poster_lookup: cursor is exclusive with fresh-query parameters; remove: name, exact, k, max_total",
			pinExactText: true,
		},
		{
			name:         "poster-lookup/missing-name",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"exact":true}`),
			wantMsg:      "recall_poster_lookup: name: required on a fresh lookup",
			pinExactText: true,
		},
		{
			name:         "poster-lookup/k-non-positive",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"name":"` + mcpTestLookupName + `","k":0}`),
			wantMsg:      "recall_poster_lookup: k must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			name:         "poster-lookup/k-over-max",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"name":"` + mcpTestLookupName + `","k":1001}`),
			wantMsg:      "recall_poster_lookup: k must be <= 1000 (got 1001)",
			pinExactText: true,
		},
		{
			name:         "poster-lookup/max-total-non-positive",
			tool:         posterLookupToolName,
			raw:          json.RawMessage(`{"name":"` + mcpTestLookupName + `","max_total":0}`),
			wantMsg:      "recall_poster_lookup: max_total must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			// An integer the schema accepts but Go int cannot hold: the
			// typed decode fails (encoding/json prose, so prefix only).
			name:       "poster-lookup/args-unmarshal-failure",
			tool:       posterLookupToolName,
			raw:        json.RawMessage(`{"name":"` + mcpTestLookupName + `","k":99999999999999999999}`),
			wantPrefix: "recall_poster_lookup: invalid arguments: ",
		},
		{
			// Every fresh parameter, in non-canonical order and with an
			// empty poster_id: each is present, so each is named, in
			// canonical order.
			name:         "poster-conversations/cursor-with-every-fresh-parameter",
			tool:         posterConversationsToolName,
			raw:          json.RawMessage(`{"max_total":1,"k":1,"poster_id":"","cursor":"opaque"}`),
			wantMsg:      "recall_poster_conversations: cursor is exclusive with fresh-query parameters; remove: poster_id, k, max_total",
			pinExactText: true,
		},
		{
			name:         "poster-conversations/missing-poster-id",
			tool:         posterConversationsToolName,
			raw:          json.RawMessage(`{"k":5}`),
			wantMsg:      "recall_poster_conversations: poster_id: required on a fresh request",
			pinExactText: true,
		},
		{
			// internal/ident's reason follows the quoted ID: prefix only,
			// as on recall_poster_get.
			name:       "poster-conversations/malformed-poster-id",
			tool:       posterConversationsToolName,
			raw:        json.RawMessage(`{"poster_id":"no-separator"}`),
			wantPrefix: `recall_poster_conversations: poster_id: malformed poster ID "no-separator": `,
		},
		{
			name:         "poster-conversations/k-over-max",
			tool:         posterConversationsToolName,
			raw:          json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `","k":1001}`),
			wantMsg:      "recall_poster_conversations: k must be <= 1000 (got 1001)",
			pinExactText: true,
		},
		{
			name:         "poster-conversations/max-total-non-positive",
			tool:         posterConversationsToolName,
			raw:          json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `","max_total":0}`),
			wantMsg:      "recall_poster_conversations: max_total must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			name:       "poster-conversations/args-unmarshal-failure",
			tool:       posterConversationsToolName,
			raw:        json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `","k":99999999999999999999}`),
			wantPrefix: "recall_poster_conversations: invalid arguments: ",
		},
		{
			name:         "conversation-members/cursor-with-one-fresh-parameter",
			tool:         conversationMembersToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","conversation":"` + mcpTestConversationRef + `"}`),
			wantMsg:      "recall_conversation_members: cursor is exclusive with fresh-query parameters; remove: conversation",
			pinExactText: true,
		},
		{
			name:         "conversation-members/missing-conversation",
			tool:         conversationMembersToolName,
			raw:          json.RawMessage(`{}`),
			wantMsg:      "recall_conversation_members: conversation: required on a fresh request",
			pinExactText: true,
		},
		{
			// internal/ident's reason follows the quoted reference.
			name:       "conversation-members/malformed-conversation",
			tool:       conversationMembersToolName,
			raw:        json.RawMessage(`{"conversation":"no-separator"}`),
			wantPrefix: `recall_conversation_members: conversation: malformed conversation reference "no-separator": `,
		},
		{
			name:       "conversation-members/empty-conversation",
			tool:       conversationMembersToolName,
			raw:        json.RawMessage(`{"conversation":""}`),
			wantPrefix: `recall_conversation_members: conversation: malformed conversation reference "": `,
		},
		{
			name:         "conversation-members/k-non-positive",
			tool:         conversationMembersToolName,
			raw:          json.RawMessage(`{"conversation":"` + mcpTestConversationRef + `","k":0}`),
			wantMsg:      "recall_conversation_members: k must be >= 1 (got 0)",
			pinExactText: true,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			res, rec := callRawRecording(t, tc.tool, tc.raw)

			// Client-facing tool error: IsError. When the message is product-
			// owned wording (pinExactText), the exact text is pinned to wantMsg;
			// otherwise the wire text carries stdlib prose and is not pinned here.
			if !res.IsError {
				t.Fatalf("%s: IsError=false; want a handler rejection. payload=%s", tc.tool, textOfResult(res))
			}
			wireText := textOfResult(res)
			if tc.pinExactText {
				if wireText != tc.wantMsg {
					t.Fatalf("%s: tool-error text = %q; want %q", tc.tool, wireText, tc.wantMsg)
				}
			}
			if !strings.HasPrefix(wireText, tc.wantPrefix) {
				t.Fatalf("%s: tool-error text = %q; want prefix %q", tc.tool, wireText, tc.wantPrefix)
			}

			// Exactly one recorded row.
			if rec.rejectionCalls != 1 {
				t.Fatalf("%s: recorded %d rejection rows; want exactly 1: %+v", tc.tool, rec.rejectionCalls, rec.rejections)
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPHandler {
				t.Errorf("%s: row class = %q, want %q", tc.tool, row.class, core.RejectionMCPHandler)
			}
			if row.attempted != tc.tool {
				t.Errorf("%s: row attempted = %q, want %q", tc.tool, row.attempted, tc.tool)
			}
			if !bytesEqual(row.rawArgs, tc.raw) {
				t.Errorf("%s: row rawArgs = %s, want verbatim %s", tc.tool, row.rawArgs, tc.raw)
			}
			// The load-bearing property (asserted for EVERY case): the row
			// error_text is byte-equal to the tool-error text the caller saw — the
			// recorder stamps the SAME string handed to the caller, with no second
			// spelling or re-extraction. This holds regardless of whether the text
			// is product-owned wording or embeds stdlib error prose.
			if row.errText != wireText {
				t.Errorf("%s: row errText = %q, want %q (equal to the wire tool-error text)", tc.tool, row.errText, wireText)
			}

			// The discriminator's pre-closure direction: NO core closure ran.
			// A recorded row means the closure was NOT invoked.
			if rec.coreCalls() != 0 {
				t.Fatalf("%s: closure invoked on a pre-closure rejection: %s; want all 0 "+
					"(a recorded mcp_handler row means the bound closure was NOT reached)",
					tc.tool, rec.describeCoreCalls())
			}
		})
	}
}

// boundaryDeps builds a capturing Deps whose Query, Annotate, PosterList,
// PosterGet, PosterLookup, PosterConversations and ConversationMembers
// closures are supplied per-case (so a case can inject a closure that
// returns a plain error, a QueryRefusalError, an IngestRefusalError, a
// reshaped CursorError, a PosterNotFoundError, lookup's empty-name
// PosterValidationError or an AccessRefusalError) while COUNTING its own
// invocation. A case sets only the closures its tool calls. The rejection recorder is
// always wired, so "zero rows" is a positive assertion on captured state.
// This is the post-closure fixture the shared enforcementDeps cannot provide:
// enforcementDeps counts invocations but its closures always succeed, and
// invariantDeps injects errors but does not count invocations — the
// boundary pin needs BOTH (an error-returning closure whose invocation is
// proven), so it lives here rather than mutating a sibling helper.
type boundaryDeps struct {
	fetch        FetchFunc
	fetchCalls   int
	query        QueryFunc
	annotate     AnnotateFunc
	posterList   PosterListFunc
	posterGet    PosterGetFunc
	posterLookup PosterLookupFunc

	posterConversations PosterConversationsFunc
	conversationMembers ConversationMembersFunc
	topicUsage          TopicUsageFunc
	topicAdd            TopicAddFunc
	topicRemove         TopicRemoveFunc
	topicDelete         TopicDeleteFunc
	topicGet            TopicGetFunc
	topicList           TopicListFunc
	topicOwners         TopicOwnersFunc
	topicSearch         TopicSearchFunc
	topicAliasAdd       TopicAliasAddFunc
	topicAliasRemove    TopicAliasRemoveFunc
	topicMerge          TopicMergeFunc
	topicMergeCalls     int

	topicAliasAddCalls    int
	topicAliasRemoveCalls int
	topicGetCalls         int
	topicListCalls        int
	topicOwnersCalls      int
	topicSearchCalls      int
	topicUsageCalls       int
	topicAddCalls         int
	topicRemoveCalls      int
	topicDeleteCalls      int
	queryCalls            int
	annotateCalls         int
	posterListCalls       int
	posterGetCalls        int
	posterLookupCalls     int

	posterConversationsCalls int
	conversationMembersCalls int

	rejections []rejectionRecord
}

func (d *boundaryDeps) deps() Deps {
	return Deps{
		Fetch: func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error) {
			d.fetchCalls++
			if d.fetch != nil {
				return d.fetch(ctx, req)
			}
			return &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}, nil
		},
		Query: func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
			d.queryCalls++
			return d.query(ctx, req)
		},
		Annotate: func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
			d.annotateCalls++
			return d.annotate(ctx, req)
		},
		PosterList: func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
			d.posterListCalls++
			return d.posterList(ctx, req)
		},
		PosterGet: func(ctx context.Context, posterID string) (core.PosterRecord, error) {
			d.posterGetCalls++
			return d.posterGet(ctx, posterID)
		},
		PosterLookup: func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
			d.posterLookupCalls++
			return d.posterLookup(ctx, req)
		},
		PosterConversations: func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
			d.posterConversationsCalls++
			return d.posterConversations(ctx, req)
		},
		ConversationMembers: func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
			d.conversationMembersCalls++
			return d.conversationMembers(ctx, req)
		},
		TopicUsage: func(ctx context.Context, req core.TopicRequest) (core.TopicUsageResult, error) {
			d.topicUsageCalls++
			if d.topicUsage != nil {
				return d.topicUsage(ctx, req)
			}
			return core.TopicUsageResult{}, nil
		},
		TopicAdd: func(ctx context.Context, req core.TopicAddRequest) (core.TopicAddResult, error) {
			d.topicAddCalls++
			if d.topicAdd != nil {
				return d.topicAdd(ctx, req)
			}
			return core.TopicAddResult{}, nil
		},
		TopicRemove: func(ctx context.Context, req core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
			d.topicRemoveCalls++
			if d.topicRemove != nil {
				return d.topicRemove(ctx, req)
			}
			return core.TopicRemoveResult{}, nil
		},
		TopicDelete: func(ctx context.Context, req core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
			d.topicDeleteCalls++
			if d.topicDelete != nil {
				return d.topicDelete(ctx, req)
			}
			return core.TopicDeleteResult{State: core.TopicStateAbsent}, nil
		},
		TopicGet: func(ctx context.Context, req core.TopicGetRequest) (core.TopicGetResult, error) {
			d.topicGetCalls++
			if d.topicGet != nil {
				return d.topicGet(ctx, req)
			}
			return core.TopicGetResult{}, nil
		},
		TopicList: func(ctx context.Context, req core.TopicListRequest) (core.TopicListResult, error) {
			d.topicListCalls++
			if d.topicList != nil {
				return d.topicList(ctx, req)
			}
			return core.TopicListResult{}, nil
		},
		TopicOwners: func(ctx context.Context, req core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			d.topicOwnersCalls++
			if d.topicOwners != nil {
				return d.topicOwners(ctx, req)
			}
			return core.TopicOwnersResult{}, nil
		},
		TopicSearch: func(ctx context.Context, req core.TopicSearchRequest) (core.TopicSearchResult, error) {
			d.topicSearchCalls++
			if d.topicSearch != nil {
				return d.topicSearch(ctx, req)
			}
			return core.TopicSearchResult{}, nil
		},
		TopicAliasAdd: func(ctx context.Context, req core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
			d.topicAliasAddCalls++
			if d.topicAliasAdd != nil {
				return d.topicAliasAdd(ctx, req)
			}
			return core.TopicAliasAddResult{}, nil
		},
		TopicAliasRemove: func(ctx context.Context, req core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
			d.topicAliasRemoveCalls++
			if d.topicAliasRemove != nil {
				return d.topicAliasRemove(ctx, req)
			}
			return core.TopicAliasRemoveResult{}, nil
		},
		TopicMerge: func(ctx context.Context, req core.TopicMergeRequest) (core.TopicMergeResult, error) {
			d.topicMergeCalls++
			if d.topicMerge != nil {
				return d.topicMerge(ctx, req)
			}
			return core.TopicMergeResult{}, nil
		},
		Status: func(context.Context, core.CallerDeclaration) availability.Status {
			return availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			}
		},
		RecordRejection: func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
			d.rejections = append(d.rejections, rejectionRecord{
				class:     class,
				attempted: attempted,
				rawArgs:   rawArgs,
				errText:   errText,
			})
		},
	}
}

// TestMCPHandlerBoundaryRule_ClosureInvokedNoRow is the post-closure direction
// of the discriminator: when the bound core closure IS invoked and then
// fails — a plain error, a QueryRefusalError, an IngestRefusalError, a
// CursorError the handler restates, poster get's PosterNotFoundError,
// poster lookup's empty-after-normalization name, or a membership read's
// caller refusal —
// the client sees a tool error
// but ZERO rows are recorded, with the closure counter proving the closure
// ran. This is the mirror of the recording table above: closure invoked => no
// row.
func TestMCPHandlerBoundaryRule_ClosureInvokedNoRow(t *testing.T) {
	// A CursorError reshaped by reshapeQueryError: the handler runs the Query
	// closure (a cursor resume dispatches to the core), which returns the typed
	// error; its message already starts "cursor: " as the core's codec
	// messages do, so the tool-error text adds only the tool name.
	cursorErr := &core.CursorError{Kind: core.CursorErrMalformed, Msg: "cursor: malformed base64; re-issue the query from page 1"}

	// The real codec's rejection of a query cursor handed to the poster
	// list: what core.PosterList returns for it.
	queryToken, err := core.EncodeCursor(&core.CursorPayload{
		Query: core.NormalizedQuery{Mode: coretype.RetrievalModeBrowse, K: 1, MaxTotal: 2},
	})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}
	_, wrongOpErr := core.DecodePosterListCursor(queryToken)
	if !errors.Is(wrongOpErr, core.ErrCursorOperation) {
		t.Fatalf("decoding a query cursor as a poster-list cursor: err = %v; want one wrapping core.ErrCursorOperation", wrongOpErr)
	}
	// The same rejection of a query cursor handed to the poster lookup.
	_, lookupWrongOpErr := core.DecodePosterLookupCursor(queryToken)
	if !errors.Is(lookupWrongOpErr, core.ErrCursorOperation) {
		t.Fatalf("decoding a query cursor as a poster-lookup cursor: err = %v; want one wrapping core.ErrCursorOperation", lookupWrongOpErr)
	}
	// What core.PosterLookup returns for a name empty after normalization.
	nameEmptyErr := lookupNameEmptyErr(t)
	// The real codec's rejections of another operation's cursor by the
	// membership reads: a query cursor handed to poster
	// conversations, and a poster-conversations cursor handed to
	// conversation members (the two membership reads do not share cursors).
	_, convWrongOpErr := core.DecodePosterConversationsCursor(queryToken)
	convToken, err := core.EncodePosterConversationsCursor(&core.PosterConversationsCursor{
		PosterID: mcpTestPosterID, K: 1, MaxTotal: 2, Delivered: 1, After: mcpTestConversationRef,
	})
	if err != nil {
		t.Fatalf("encode poster-conversations cursor: %v", err)
	}
	_, membersWrongOpErr := core.DecodeConversationMembersCursor(convToken)
	for name, e := range map[string]error{"poster conversations": convWrongOpErr, "conversation members": membersWrongOpErr} {
		if !errors.Is(e, core.ErrCursorOperation) {
			t.Fatalf("%s decode of another operation's cursor: err = %v; want one wrapping core.ErrCursorOperation", name, e)
		}
	}
	// The caller gate's refusal, as the membership closures return it.
	refusal := &core.AccessRefusalError{Text: core.RefusalCallerNotRecognized, Kind: core.AccessRefusalCaller}

	cases := []struct {
		name    string
		tool    string
		raw     json.RawMessage
		deps    func() *boundaryDeps
		wantMsg string
		// wantQuery / wantAnnotate / wantPosterList / wantPosterGet /
		// wantPosterLookup: which closure counter must be 1 afterward.
		wantFetch        int
		wantQuery        int
		wantAnnotate     int
		wantPosterList   int
		wantPosterGet    int
		wantPosterLookup int

		wantPosterConversations int
		wantConversationMembers int
		wantTopicUsage          int
		wantTopicAdd            int
		wantTopicRemove         int
		wantTopicDelete         int
	}{
		{name: "fetch/plain-error", tool: fetchToolName, raw: json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) {
						return nil, errors.New("database read failed")
					},
				}
			}, wantFetch: 1, wantMsg: "recall_fetch: database read failed"},
		{name: "fetch/canceled", tool: fetchToolName, raw: json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, context.Canceled },
				}
			}, wantFetch: 1, wantMsg: "recall_fetch: context canceled"},
		{name: "fetch/caller-refusal", tool: fetchToolName, raw: json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, refusal },
				}
			}, wantFetch: 1, wantMsg: core.RefusalCallerNotRecognized},
		{name: "fetch/cursor-refusal", tool: fetchToolName, raw: json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, cursorErr },
				}
			}, wantFetch: 1, wantMsg: fetchToolName + ": " + cursorErr.Error()},
		{
			// Query closure returns a plain error → reshapeQueryError wraps it.
			name: "query/plain-error",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","text":"deploy"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, errString("boom")
					},
				}
			},
			wantMsg:   "recall_query: boom",
			wantQuery: 1,
		},
		{
			// Query closure returns a QueryRefusalError → the bare reason is
			// surfaced (request id absent → no adjacent line), no row.
			name: "query/refusal",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","text":"deploy"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, &core.QueryRefusalError{Reason: "query path is down"}
					},
				}
			},
			wantMsg:   "query path is down",
			wantQuery: 1,
		},
		{
			// Query closure returns a CursorError → reshapeQueryError restates
			// it under the tool name, "cursor:" once, no row.
			name: "query/cursor-error-reshaped",
			tool: queryToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, cursorErr
					},
				}
			},
			wantMsg:   "recall_query: cursor: malformed base64; re-issue the query from page 1",
			wantQuery: 1,
		},
		{
			// Annotate closure returns a plain error → reshapeAnnotateError
			// passes the message through with the recall_annotate prefix.
			name: "annotate/plain-error",
			tool: annotateToolName,
			raw:  json.RawMessage(`{"item_id":1,"tags":["x"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, errString("core exploded")
					},
				}
			},
			wantMsg:      "recall_annotate: core exploded",
			wantAnnotate: 1,
		},
		{
			// Annotate closure returns an IngestRefusalError → the bare reason
			// constant is surfaced with NO recall_annotate prefix, no row.
			name: "annotate/ingest-refusal",
			tool: annotateToolName,
			raw:  json.RawMessage(`{"item_id":1,"tags":["x"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, &core.IngestRefusalError{Reason: "ingest path is down"}
					},
				}
			},
			wantMsg:      "ingest path is down",
			wantAnnotate: 1,
		},
		{
			// Annotate closure returns the admin-only refusal (annotate is admin only in a connector deployment) → its bare
			// fixed text, NO recall_annotate prefix, the CLI's line minus
			// "recall: ", no row.
			name: "annotate/admin-only-refusal",
			tool: annotateToolName,
			raw:  json.RawMessage(`{"item_id":1,"tags":["x"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, &core.OperatorRefusalError{}
					},
				}
			},
			wantMsg:      core.RefusalAdminCallerRequired,
			wantAnnotate: 1,
		},
		{
			// Poster-list closure rejects another operation's cursor: the
			// codec's text under the tool name. The codec's own message
			// already starts "cursor: ", so the word appears once — exactly
			// as recall_query renders its own cursor errors (poster_test.go
			// pins that parity).
			name: "poster-list/cursor-wrong-operation",
			tool: posterListToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
						return nil, wrongOpErr
					},
				}
			},
			wantMsg:        "recall_poster_list: cursor: issued by a different operation; re-issue the query from page 1",
			wantPosterList: 1,
		},
		{
			name: "poster-list/plain-error",
			tool: posterListToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
						return nil, errString("store closed")
					},
				}
			},
			wantMsg:        "recall_poster_list: store closed",
			wantPosterList: 1,
		},
		{
			// A well-formed ID naming no poster: the read's own result,
			// handled like recall_annotate's unknown item (no row), with the
			// text naming the requested ID.
			name: "poster-get/not-found",
			tool: posterGetToolName,
			raw:  json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterGet: func(_ context.Context, posterID string) (core.PosterRecord, error) {
						return core.PosterRecord{}, &core.PosterNotFoundError{ID: posterID}
					},
				}
			},
			wantMsg:       "recall_poster_get: poster not found: " + mcpTestPosterID,
			wantPosterGet: 1,
		},
		{
			// The name passes the handler (it is present) and the core
			// rejects it as empty after normalization: a closure error, so
			// no row, worded "name: <reason>" like the missing name.
			name: "poster-lookup/name-empty-after-normalization",
			tool: posterLookupToolName,
			raw:  json.RawMessage(`{"name":"` + mcpTestLookupBlankName + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, nameEmptyErr
					},
				}
			},
			wantMsg:          "recall_poster_lookup: name: must not be empty after normalization",
			wantPosterLookup: 1,
		},
		{
			// Another operation's cursor, worded as recall_query's and
			// recall_poster_list's: "cursor: " once.
			name: "poster-lookup/cursor-wrong-operation",
			tool: posterLookupToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, lookupWrongOpErr
					},
				}
			},
			wantMsg:          "recall_poster_lookup: cursor: issued by a different operation; re-issue the query from page 1",
			wantPosterLookup: 1,
		},
		{
			name: "poster-lookup/plain-error",
			tool: posterLookupToolName,
			raw:  json.RawMessage(`{"name":"` + mcpTestLookupName + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, errString("store closed")
					},
				}
			},
			wantMsg:          "recall_poster_lookup: store closed",
			wantPosterLookup: 1,
		},
		{
			// A caller refusal is the bare fixed text: no tool-name
			// prefix, no request_id line, as on recall_query.
			name: "poster-conversations/caller-refused",
			tool: posterConversationsToolName,
			raw:  json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
						return nil, refusal
					},
				}
			},
			wantMsg:                 core.RefusalCallerNotRecognized,
			wantPosterConversations: 1,
		},
		{
			name: "poster-conversations/cursor-wrong-operation",
			tool: posterConversationsToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
						return nil, convWrongOpErr
					},
				}
			},
			wantMsg:                 "recall_poster_conversations: cursor: issued by a different operation; re-issue the query from page 1",
			wantPosterConversations: 1,
		},
		{
			name: "poster-conversations/plain-error",
			tool: posterConversationsToolName,
			raw:  json.RawMessage(`{"poster_id":"` + mcpTestPosterID + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					posterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
						return nil, errString("store closed")
					},
				}
			},
			wantMsg:                 "recall_poster_conversations: store closed",
			wantPosterConversations: 1,
		},
		{
			name: "conversation-members/caller-refused",
			tool: conversationMembersToolName,
			raw:  json.RawMessage(`{"conversation":"` + mcpTestConversationRef + `"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					conversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
						return nil, refusal
					},
				}
			},
			wantMsg:                 core.RefusalCallerNotRecognized,
			wantConversationMembers: 1,
		},
		{
			name: "conversation-members/cursor-wrong-operation",
			tool: conversationMembersToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					conversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
						return nil, membersWrongOpErr
					},
				}
			},
			wantMsg:                 "recall_conversation_members: cursor: issued by a different operation; re-issue the query from page 1",
			wantConversationMembers: 1,
		},
		{
			// A Topic refusal after the closure ran: bare catalogue text, no
			// row (a Topic tool has no pre-closure raise site, so it has no
			// mcp_handler row at all).
			name: "topic-usage/admin-required",
			tool: topicUsageToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, core.ErrTopicAdminCallerRequired
					},
				}
			},
			wantMsg:        core.TopicTextAdminCallerRequired,
			wantTopicUsage: 1,
		},
		{
			name: "topic-usage/owner-required",
			tool: topicUsageToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, core.ErrTopicOwnerRequired
					},
				}
			},
			wantMsg:        core.TopicTextOwnerRequired,
			wantTopicUsage: 1,
		},
		{
			name: "topic-usage/owner-malformed",
			tool: topicUsageToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, core.ErrTopicOwnerMalformed
					},
				}
			},
			wantMsg:        core.TopicTextOwnerMalformed,
			wantTopicUsage: 1,
		},
		{
			name: "topic-usage/database-unavailable",
			tool: topicUsageToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, core.ErrTopicDatabaseUnavailable
					},
				}
			},
			wantMsg:        core.TopicTextDatabaseUnavailable,
			wantTopicUsage: 1,
		},
		{
			name: "topic-usage/plain-error",
			tool: topicUsageToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, errString("store closed")
					},
				}
			},
			wantMsg:        core.TopicTextDatabaseUnavailable,
			wantTopicUsage: 1,
		},
		{
			// Topic add refusals after the closure ran: bare text, no row.
			name: "topic-add/value-position-error",
			tool: topicAddToolName,
			raw:  json.RawMessage(`{"key":"k","values":["a",""]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicAdd: func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
						return core.TopicAddResult{}, core.TopicValueError(1, core.TopicValueEmpty)
					},
				}
			},
			wantMsg:      core.TopicValueError(1, core.TopicValueEmpty).Text(),
			wantTopicAdd: 1,
		},
		{
			name: "topic-add/plain-error",
			tool: topicAddToolName,
			raw:  json.RawMessage(`{"key":"k","values":["a"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicAdd: func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
						return core.TopicAddResult{}, errString("store closed")
					},
				}
			},
			wantMsg:      core.TopicTextDatabaseUnavailable,
			wantTopicAdd: 1,
		},
		{
			// Topic remove and delete refusals after the closure ran: bare
			// text, no row.
			name: "topic-remove/value-position-error",
			tool: topicRemoveToolName,
			raw:  json.RawMessage(`{"key":"k","values":["a",""]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicRemove: func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
						return core.TopicRemoveResult{}, core.TopicValueError(1, core.TopicValueEmpty)
					},
				}
			},
			wantMsg:         core.TopicValueError(1, core.TopicValueEmpty).Text(),
			wantTopicRemove: 1,
		},
		{
			name: "topic-remove/plain-error",
			tool: topicRemoveToolName,
			raw:  json.RawMessage(`{"key":"k","values":["a"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicRemove: func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
						return core.TopicRemoveResult{}, errString("store closed")
					},
				}
			},
			wantMsg:         core.TopicTextDatabaseUnavailable,
			wantTopicRemove: 1,
		},
		{
			name: "topic-delete/key-error",
			tool: topicDeleteToolName,
			raw:  json.RawMessage(`{}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicDelete: func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
						return core.TopicDeleteResult{State: core.TopicStateAbsent}, core.ErrTopicKeyRequired
					},
				}
			},
			wantMsg:         core.ErrTopicKeyRequired.Text(),
			wantTopicDelete: 1,
		},
		{
			name: "topic-delete/plain-error",
			tool: topicDeleteToolName,
			raw:  json.RawMessage(`{"key":"k"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					topicDelete: func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
						return core.TopicDeleteResult{State: core.TopicStateAbsent}, errString("store closed")
					},
				}
			},
			wantMsg:         core.TopicTextDatabaseUnavailable,
			wantTopicDelete: 1,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			d := tc.deps()
			session, closeFn, err := NewInProcess(context.Background(), d.deps())
			if err != nil {
				t.Fatalf("NewInProcess: %v", err)
			}
			t.Cleanup(closeFn)

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			res, cerr := session.CallTool(ctx, &sdk.CallToolParams{Name: tc.tool, Arguments: tc.raw})
			if cerr != nil {
				t.Fatalf("%s CallTool transport error: %v", tc.tool, cerr)
			}

			if !res.IsError {
				t.Fatalf("%s: IsError=false; want a post-closure tool error. payload=%s", tc.tool, textOfResult(res))
			}
			if got := textOfResult(res); got != tc.wantMsg {
				t.Fatalf("%s: tool-error text = %q; want %q", tc.tool, got, tc.wantMsg)
			}

			// The discriminator's post-closure direction: the closure WAS
			// invoked, and ZERO rows were recorded.
			if len(d.rejections) != 0 {
				t.Fatalf("%s: post-closure failure recorded %d row(s); want 0 (closure invoked => no row): %+v",
					tc.tool, len(d.rejections), d.rejections)
			}
			if d.fetchCalls != tc.wantFetch {
				t.Fatalf("fetchCalls = %d; want %d", d.fetchCalls, tc.wantFetch)
			}
			if d.queryCalls != tc.wantQuery {
				t.Fatalf("%s: queryCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.queryCalls, tc.wantQuery)
			}
			if d.annotateCalls != tc.wantAnnotate {
				t.Fatalf("%s: annotateCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.annotateCalls, tc.wantAnnotate)
			}
			if d.posterListCalls != tc.wantPosterList {
				t.Fatalf("%s: posterListCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.posterListCalls, tc.wantPosterList)
			}
			if d.posterGetCalls != tc.wantPosterGet {
				t.Fatalf("%s: posterGetCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.posterGetCalls, tc.wantPosterGet)
			}
			if d.posterLookupCalls != tc.wantPosterLookup {
				t.Fatalf("%s: posterLookupCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.posterLookupCalls, tc.wantPosterLookup)
			}
			if d.posterConversationsCalls != tc.wantPosterConversations {
				t.Fatalf("%s: posterConversationsCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.posterConversationsCalls, tc.wantPosterConversations)
			}
			if d.conversationMembersCalls != tc.wantConversationMembers {
				t.Fatalf("%s: conversationMembersCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.conversationMembersCalls, tc.wantConversationMembers)
			}
			if d.topicUsageCalls != tc.wantTopicUsage {
				t.Fatalf("%s: topicUsageCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.topicUsageCalls, tc.wantTopicUsage)
			}
			if d.topicAddCalls != tc.wantTopicAdd {
				t.Fatalf("%s: topicAddCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.topicAddCalls, tc.wantTopicAdd)
			}
			if d.topicRemoveCalls != tc.wantTopicRemove || d.topicDeleteCalls != tc.wantTopicDelete {
				t.Fatalf("%s: topicRemoveCalls = %d, topicDeleteCalls = %d, want %d and %d (the closure must be demonstrably invoked)",
					tc.tool, d.topicRemoveCalls, d.topicDeleteCalls, tc.wantTopicRemove, tc.wantTopicDelete)
			}
		})
	}
}

// TestMCPHandlerBoundaryRule_TopicReadRefusalsNoRow: the get, list and owners
// tools have no pre-closure raise site, so every refusal they return (the
// tier 2 to 9 texts and a plain error) comes after the closure ran and
// writes no row of any class.
func TestMCPHandlerBoundaryRule_TopicReadRefusalsNoRow(t *testing.T) {
	refusals := []struct {
		err  error
		want string
	}{
		{core.ErrTopicDatabaseUnavailable, core.TopicTextDatabaseUnavailable},
		{core.ErrTopicCallerIdentityRequired, core.ErrTopicCallerIdentityRequired.Text()},
		{core.ErrTopicAdminCallerRequired, core.TopicTextAdminCallerRequired},
		{core.ErrTopicOwnerRequired, core.TopicTextOwnerRequired},
		{core.ErrTopicOwnerMalformed, core.TopicTextOwnerMalformed},
		{errString("store closed"), core.TopicTextDatabaseUnavailable},
		{core.ErrTopicTextRequired, core.TopicTextTextRequired},
		{core.TopicModeError("m"), core.TopicModeError("m").Text()},
		{core.TopicSearchTextTooLargeError(9000), core.TopicSearchTextTooLargeError(9000).Text()},
		{core.ErrTopicEmbedderUnavailable, core.TopicTextEmbedderUnavailable},
	}
	tools := []struct {
		name  string
		arm   func(d *boundaryDeps, err error)
		calls func(d *boundaryDeps) int
	}{
		{topicGetToolName, func(d *boundaryDeps, err error) {
			d.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
				return core.TopicGetResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicGetCalls }},
		{topicListToolName, func(d *boundaryDeps, err error) {
			d.topicList = func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
				return core.TopicListResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicListCalls }},
		{topicOwnersToolName, func(d *boundaryDeps, err error) {
			d.topicOwners = func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
				return core.TopicOwnersResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicOwnersCalls }},
		{topicSearchToolName, func(d *boundaryDeps, err error) {
			d.topicSearch = func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
				return core.TopicSearchResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicSearchCalls }},
	}
	for _, tool := range tools {
		for _, r := range refusals {
			t.Run(tool.name+"/"+r.want, func(t *testing.T) {
				d := &boundaryDeps{}
				tool.arm(d, r.err)
				session, closeFn, err := NewInProcess(context.Background(), d.deps())
				if err != nil {
					t.Fatalf("NewInProcess: %v", err)
				}
				t.Cleanup(closeFn)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				res, cerr := session.CallTool(ctx, &sdk.CallToolParams{Name: tool.name, Arguments: json.RawMessage(`{"k":3,"intent":"i"}`)})
				if cerr != nil {
					t.Fatalf("CallTool transport error: %v", cerr)
				}
				if !res.IsError || textOfResult(res) != r.want {
					t.Fatalf("IsError=%v text %q; want the bare %q", res.IsError, textOfResult(res), r.want)
				}
				if n := tool.calls(d); n != 1 {
					t.Fatalf("closure ran %d times; want 1", n)
				}
				if len(d.rejections) != 0 {
					t.Fatalf("a refusal after the closure recorded %d row(s); want 0: %+v", len(d.rejections), d.rejections)
				}
			})
		}
	}
}

// TestMCPHandlerBoundaryRule_TopicAliasRefusalsNoRow: recall_topic_alias_add
// and recall_topic_alias_remove have no pre-closure raise site, so every
// refusal they return (tiers 2 to 9, the alias texts at every position and a
// plain error) comes after the closure ran and writes no row of any class
// (no mcp_handler row at any tier).
func TestMCPHandlerBoundaryRule_TopicAliasRefusalsNoRow(t *testing.T) {
	refusals := []*core.TopicError{
		core.ErrTopicDatabaseUnavailable,
		core.ErrTopicCallerIdentityRequired,
		core.ErrTopicAdminCallerRequired,
		core.ErrTopicOwnerRequired,
		core.ErrTopicOwnerMalformed,
		core.ErrTopicKeyRequired,
		core.ErrTopicKeyInvalidUTF8,
		core.ErrTopicAliasesNoneGiven,
		core.ErrTopicAliasesLastKey,
		core.TopicAliasError(2, topickey.RuleEmpty),
		core.TopicAliasesOverCallLimitError(1 << 21),
		core.TopicAliasTooLargeError(1, 300, 256),
		core.TopicAliasesBoundError(9000),
		core.TopicAliasConflictError(3),
	}
	tools := []struct {
		name  string
		arm   func(d *boundaryDeps, err error)
		calls func(d *boundaryDeps) int
	}{
		{topicAliasAddToolName, func(d *boundaryDeps, err error) {
			d.topicAliasAdd = func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
				return core.TopicAliasAddResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicAliasAddCalls }},
		{topicAliasRemoveToolName, func(d *boundaryDeps, err error) {
			d.topicAliasRemove = func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
				return core.TopicAliasRemoveResult{}, err
			}
		}, func(d *boundaryDeps) int { return d.topicAliasRemoveCalls }},
	}
	plain := errString("store closed")
	for _, tool := range tools {
		cases := []struct {
			err  error
			want string
		}{{plain, core.TopicTextDatabaseUnavailable}}
		for _, r := range refusals {
			cases = append(cases, struct {
				err  error
				want string
			}{r, r.Text()})
		}
		for _, r := range cases {
			t.Run(tool.name+"/"+r.want, func(t *testing.T) {
				d := &boundaryDeps{}
				tool.arm(d, r.err)
				session, closeFn, err := NewInProcess(context.Background(), d.deps())
				if err != nil {
					t.Fatalf("NewInProcess: %v", err)
				}
				t.Cleanup(closeFn)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				res, cerr := session.CallTool(ctx, &sdk.CallToolParams{Name: tool.name, Arguments: json.RawMessage(`{"key":"k","aliases":["a"]}`)})
				if cerr != nil {
					t.Fatalf("CallTool transport error: %v", cerr)
				}
				if !res.IsError || textOfResult(res) != r.want {
					t.Fatalf("IsError=%v text %q; want the bare %q", res.IsError, textOfResult(res), r.want)
				}
				if n := tool.calls(d); n != 1 {
					t.Fatalf("closure ran %d times; want 1", n)
				}
				if len(d.rejections) != 0 {
					t.Fatalf("a refusal after the closure recorded %d row(s); want 0: %+v", len(d.rejections), d.rejections)
				}
			})
		}
	}
}

// TestMCPHandlerRejectionRecording_NilRecorderControl is the
// NOT-INSTALLED pin for the handler tier: with a nil recorder (the pre-feature
// server), a pre-closure handler rejection surfaces the SAME tool-error result
// — byte-identical Content and IsError — as the recording server, but records
// nothing. Only the side effect differs; the caller-facing bytes do not.
func TestMCPHandlerRejectionRecording_NilRecorderControl(t *testing.T) {
	const tool = queryToolName
	raw := json.RawMessage(`{"intent":"q","k":0}`)

	// Recording server: one row, and the reference result.
	recSession, rec := newEnforcementSessionRecording(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	recRes, err := recSession.CallTool(ctx, &sdk.CallToolParams{Name: tool, Arguments: raw})
	if err != nil {
		t.Fatalf("recording session CallTool: %v", err)
	}
	if rec.rejectionCalls != 1 {
		t.Fatalf("recording session recorded %d rows; want 1", rec.rejectionCalls)
	}

	// Nil-recorder control: same call, nothing recorded.
	nilSession, nilRec := newEnforcementSession(t)
	nilCtx, nilCancel := context.WithTimeout(t.Context(), time.Minute)
	defer nilCancel()
	nilRes, nerr := nilSession.CallTool(nilCtx, &sdk.CallToolParams{Name: tool, Arguments: raw})
	if nerr != nil {
		t.Fatalf("nil-recorder session CallTool: %v", nerr)
	}
	if nilRec.rejectionCalls != 0 {
		t.Fatalf("nil-recorder session recorded %d rows; want 0 (recorder NOT installed)", nilRec.rejectionCalls)
	}

	// Byte-identical caller-facing result: IsError and the TextContent bytes.
	if recRes.IsError != nilRes.IsError {
		t.Errorf("IsError differs: recording=%v nil=%v", recRes.IsError, nilRes.IsError)
	}
	if got, want := textOfResult(nilRes), textOfResult(recRes); got != want {
		t.Errorf("nil-recorder tool-error text = %q; want it identical to the recording-server text %q", got, want)
	}
}

// errString is a minimal error carrying a fixed message, for a core closure
// that must return a plain (untyped) error the handler passes through
// reshapeQueryError / reshapeAnnotateError unchanged.
type errString string

func (e errString) Error() string { return string(e) }
