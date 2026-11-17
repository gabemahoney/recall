package mcp

// Schema-enforcement tests for the MCP tool boundary, plus the
// shared rejection-recorder capture fixture consumed across internal/mcp
// test files.
//
// Scope: proves that the hand-written input schemas' "additionalProperties":
// false declaration is now ENFORCED at the tool-call boundary, not merely
// declared, for every registered tool. Before the fix, internal/mcp
// registered its tools via the SDK's method-form AddTool, which never
// validates arguments against the schema — so an unknown property (e.g. the
// canonical `recall_query {"txet": "deploy rollback"}` typo) was silently
// dropped and the request degraded to a plausible-looking success.
// status_test.go and poster_test.go pin the schema DECLARATIONS; this file
// pins the ENFORCEMENT (a violating body — an unknown property, a value of
// the wrong type, a missing required property — yields an IsError tool
// result naming the offending property, and no core closure runs).
//
// The tests drive the REAL tool-call path: mcp.NewInProcess wires every
// tool through the same newSDKServer registration the HTTP transport uses,
// over the SDK's in-memory transport pair (no net.Listen, no subprocess).
// A validator-in-isolation unit test would not exercise the registration
// wiring where the bug lived — the point of the bug was that the wiring
// never called validate. Driving through CallTool exercises exactly that
// wiring.
//
// This file deliberately does NOT re-assert the render/behavior contracts
// (those live in status_test.go and the acceptance suites); it asserts only
// the accept/reject decision at the schema boundary and that valid calls are
// untouched.
//
// # Shared rejection-recorder fixture
//
// enforcementDeps counts every core-closure invocation (query, annotate,
// status, poster list, poster get, poster lookup, poster conversations,
// conversation members, topic usage) and additionally captures every
// RecordRejection call so
// in-package tests can assert pre-core rejection recording without a real
// store: rejectionCalls counts them and rejections holds the full row
// (class, tool name, verbatim raw arguments, error text — matching the
// Deps.RecordRejection signature). Two session-construction shapes are
// exported to sibling test files (middleware, toolset, invariant):
//
//   - newEnforcementSession — the nil-recorder control shape: the
//     server is bit-for-bit the pre-feature server, RecordRejection off.
//   - newEnforcementSessionRecording — the capturing shape: Deps carries a
//     recorder closure that appends to the recorder's captured rows.
//
// Class/tool comparisons in consumers use internal/core (RejectionClass)
// and the queryToolName/… constants, never string literals.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// rejectionRecord is one captured Deps.RecordRejection call, holding every
// argument the RejectionRecorderFunc signature carries. rawArgs is the
// verbatim payload (json.RawMessage) as handed to the recorder — kept
// unparsed so a consumer can assert on the exact bytes the hook captured.
type rejectionRecord struct {
	class     core.RejectionClass
	attempted string
	rawArgs   json.RawMessage
	errText   string
}

// enforcementDeps returns a Deps bundle whose closures record whether they
// were invoked. The bug's signature is that a violating recall_query
// reaches QueryFunc and returns a browse success; the counters prove the
// schema boundary short-circuits BEFORE the handler dispatches to the core.
// Every closure is non-nil (newSDKServer requires them all) and succeeds by
// default, so every tool's enforcement case can assert the same
// short-circuit.
//
// The poster and membership closures also capture the request they
// received (posterListReqs / posterGetIDs / posterLookupReqs /
// posterConversationsReqs / conversationMembersReqs), and their results
// are overridable per test through posterList / posterGet / posterLookup /
// posterConversations / conversationMembers: a non-nil override is
// consulted at call time (after the counter and capture), so a test may
// set it after building the session. A nil override returns an empty page
// / a bare record carrying the requested ID / an empty lookup page / an
// empty membership page.
//
// It also captures every Deps.RecordRejection call: rejectionCalls
// counts them and rejections holds the full row. These fields are populated
// only through depsRecording()/newEnforcementSessionRecording — the plain
// deps()/newEnforcementSession path leaves RecordRejection nil (the
// control shape), so rejectionCalls stays 0 there.
type enforcementDeps struct {
	fetchCalls        int
	fetchReqs         []core.FetchRequest
	fetch             FetchFunc
	queryCalls        int
	annotateCalls     int
	statusCalls       int
	posterListCalls   int
	posterGetCalls    int
	posterLookupCalls int

	posterConversationsCalls int
	conversationMembersCalls int
	topicUsageCalls          int
	topicAddCalls            int
	topicRemoveCalls         int
	topicDeleteCalls         int
	topicGetCalls            int
	topicListCalls           int
	topicOwnersCalls         int
	topicSearchCalls         int
	topicAliasAddCalls       int
	topicAliasRemoveCalls    int

	topicAliasAddReqs       []core.TopicAliasAddRequest
	topicAliasAdd           TopicAliasAddFunc
	topicAliasRemoveReqs    []core.TopicAliasRemoveRequest
	topicAliasRemove        TopicAliasRemoveFunc
	topicMerge              TopicMergeFunc
	topicMergeCalls         int
	topicMergeReqs          []core.TopicMergeRequest
	topicGetReqs            []core.TopicGetRequest
	topicGet                TopicGetFunc
	topicListReqs           []core.TopicListRequest
	topicList               TopicListFunc
	topicOwnersReqs         []core.TopicOwnersRequest
	topicOwners             TopicOwnersFunc
	topicSearchReqs         []core.TopicSearchRequest
	topicSearch             TopicSearchFunc
	topicUsageReqs          []core.TopicRequest
	topicUsage              TopicUsageFunc
	topicAddReqs            []core.TopicAddRequest
	topicAdd                TopicAddFunc
	topicRemoveReqs         []core.TopicRemoveRequest
	topicRemove             TopicRemoveFunc
	topicDeleteReqs         []core.TopicDeleteRequest
	topicDelete             TopicDeleteFunc
	posterListReqs          []core.PosterListRequest
	posterGetIDs            []string
	posterLookupReqs        []core.PosterLookupRequest
	posterConversationsReqs []core.PosterConversationsRequest
	conversationMembersReqs []core.ConversationMembersRequest
	posterList              PosterListFunc
	posterGet               PosterGetFunc
	posterLookup            PosterLookupFunc
	posterConversations     PosterConversationsFunc
	conversationMembers     ConversationMembersFunc

	rejectionCalls int
	rejections     []rejectionRecord
}

// coreCalls is the total number of core-closure invocations across every
// tool: a schema- or handler-boundary rejection must leave it at zero.
func (d *enforcementDeps) coreCalls() int {
	return d.fetchCalls + d.queryCalls + d.annotateCalls + d.statusCalls + d.posterListCalls + d.posterGetCalls + d.posterLookupCalls +
		d.posterConversationsCalls + d.conversationMembersCalls + d.topicUsageCalls + d.topicAddCalls +
		d.topicRemoveCalls + d.topicDeleteCalls + d.topicGetCalls + d.topicListCalls + d.topicOwnersCalls +
		d.topicSearchCalls + d.topicAliasAddCalls + d.topicAliasRemoveCalls + d.topicMergeCalls
}

// describeCoreCalls names every closure counter, for failure messages.
func (d *enforcementDeps) describeCoreCalls() string {
	return fmt.Sprintf("fetch=%d query=%d annotate=%d status=%d poster_list=%d poster_get=%d poster_lookup=%d poster_conversations=%d conversation_members=%d topic_usage=%d topic_add=%d topic_remove=%d topic_delete=%d topic_get=%d topic_list=%d topic_owners=%d topic_search=%d topic_alias_add=%d topic_alias_remove=%d",
		d.fetchCalls, d.queryCalls, d.annotateCalls, d.statusCalls, d.posterListCalls, d.posterGetCalls, d.posterLookupCalls,
		d.posterConversationsCalls, d.conversationMembersCalls, d.topicUsageCalls, d.topicAddCalls,
		d.topicRemoveCalls, d.topicDeleteCalls, d.topicGetCalls, d.topicListCalls, d.topicOwnersCalls, d.topicSearchCalls,
		d.topicAliasAddCalls, d.topicAliasRemoveCalls)
}

// baseDeps builds the always-non-nil handler closures shared by both the
// nil-recorder and capturing construction shapes. RecordRejection is left
// unset by the caller (deps) or set by depsRecording.
func (d *enforcementDeps) baseDeps() Deps {
	return Deps{
		Fetch: func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error) {
			d.fetchCalls++
			d.fetchReqs = append(d.fetchReqs, req)
			if d.fetch != nil {
				return d.fetch(ctx, req)
			}
			return &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}, nil
		},
		Query: func(context.Context, core.PageRequest) (*core.Page, error) {
			d.queryCalls++
			// A minimal well-formed empty page: enough for renderPage to
			// succeed on the valid-call cases without needing a real store.
			return &core.Page{Results: []coretype.Envelope{}}, nil
		},
		Annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
			d.annotateCalls++
			return core.AnnotateResult{}, nil
		},
		Status: func(context.Context, core.CallerDeclaration) availability.Status {
			d.statusCalls++
			return availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			}
		},
		PosterList: func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error) {
			d.posterListCalls++
			d.posterListReqs = append(d.posterListReqs, req)
			if d.posterList != nil {
				return d.posterList(ctx, req)
			}
			return &core.PosterPage{Results: []core.PosterRecord{}}, nil
		},
		PosterGet: func(ctx context.Context, posterID string) (core.PosterRecord, error) {
			d.posterGetCalls++
			d.posterGetIDs = append(d.posterGetIDs, posterID)
			if d.posterGet != nil {
				return d.posterGet(ctx, posterID)
			}
			return core.PosterRecord{ID: posterID, Names: []core.PosterNameEntry{}, SourceIdentities: []string{}}, nil
		},
		PosterLookup: func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
			d.posterLookupCalls++
			d.posterLookupReqs = append(d.posterLookupReqs, req)
			if d.posterLookup != nil {
				return d.posterLookup(ctx, req)
			}
			return &core.PosterLookupPage{Results: []core.PosterLookupCandidate{}}, nil
		},
		PosterConversations: func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
			d.posterConversationsCalls++
			d.posterConversationsReqs = append(d.posterConversationsReqs, req)
			if d.posterConversations != nil {
				return d.posterConversations(ctx, req)
			}
			return &core.PosterConversationsPage{Results: []core.PosterConversation{}}, nil
		},
		ConversationMembers: func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
			d.conversationMembersCalls++
			d.conversationMembersReqs = append(d.conversationMembersReqs, req)
			if d.conversationMembers != nil {
				return d.conversationMembers(ctx, req)
			}
			return &core.ConversationMembersPage{Results: []core.ConversationMember{}}, nil
		},
		TopicUsage: func(ctx context.Context, req core.TopicRequest) (core.TopicUsageResult, error) {
			d.topicUsageCalls++
			d.topicUsageReqs = append(d.topicUsageReqs, req)
			if d.topicUsage != nil {
				return d.topicUsage(ctx, req)
			}
			return core.TopicUsageResult{}, nil
		},
		TopicAdd: func(ctx context.Context, req core.TopicAddRequest) (core.TopicAddResult, error) {
			d.topicAddCalls++
			d.topicAddReqs = append(d.topicAddReqs, req)
			if d.topicAdd != nil {
				return d.topicAdd(ctx, req)
			}
			return core.TopicAddResult{}, nil
		},
		TopicRemove: func(ctx context.Context, req core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
			d.topicRemoveCalls++
			d.topicRemoveReqs = append(d.topicRemoveReqs, req)
			if d.topicRemove != nil {
				return d.topicRemove(ctx, req)
			}
			return core.TopicRemoveResult{}, nil
		},
		TopicDelete: func(ctx context.Context, req core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
			d.topicDeleteCalls++
			d.topicDeleteReqs = append(d.topicDeleteReqs, req)
			if d.topicDelete != nil {
				return d.topicDelete(ctx, req)
			}
			return core.TopicDeleteResult{State: core.TopicStateAbsent}, nil
		},
		TopicGet: func(ctx context.Context, req core.TopicGetRequest) (core.TopicGetResult, error) {
			d.topicGetCalls++
			d.topicGetReqs = append(d.topicGetReqs, req)
			if d.topicGet != nil {
				return d.topicGet(ctx, req)
			}
			return core.TopicGetResult{}, nil
		},
		TopicList: func(ctx context.Context, req core.TopicListRequest) (core.TopicListResult, error) {
			d.topicListCalls++
			d.topicListReqs = append(d.topicListReqs, req)
			if d.topicList != nil {
				return d.topicList(ctx, req)
			}
			return core.TopicListResult{}, nil
		},
		TopicOwners: func(ctx context.Context, req core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			d.topicOwnersCalls++
			d.topicOwnersReqs = append(d.topicOwnersReqs, req)
			if d.topicOwners != nil {
				return d.topicOwners(ctx, req)
			}
			return core.TopicOwnersResult{}, nil
		},
		TopicSearch: func(ctx context.Context, req core.TopicSearchRequest) (core.TopicSearchResult, error) {
			d.topicSearchCalls++
			d.topicSearchReqs = append(d.topicSearchReqs, req)
			if d.topicSearch != nil {
				return d.topicSearch(ctx, req)
			}
			return core.TopicSearchResult{}, nil
		},
		TopicAliasAdd: func(ctx context.Context, req core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
			d.topicAliasAddCalls++
			d.topicAliasAddReqs = append(d.topicAliasAddReqs, req)
			if d.topicAliasAdd != nil {
				return d.topicAliasAdd(ctx, req)
			}
			return core.TopicAliasAddResult{}, nil
		},
		TopicAliasRemove: func(ctx context.Context, req core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
			d.topicAliasRemoveCalls++
			d.topicAliasRemoveReqs = append(d.topicAliasRemoveReqs, req)
			if d.topicAliasRemove != nil {
				return d.topicAliasRemove(ctx, req)
			}
			return core.TopicAliasRemoveResult{}, nil
		},
		TopicMerge: func(ctx context.Context, req core.TopicMergeRequest) (core.TopicMergeResult, error) {
			d.topicMergeCalls++
			d.topicMergeReqs = append(d.topicMergeReqs, req)
			if d.topicMerge != nil {
				return d.topicMerge(ctx, req)
			}
			return core.TopicMergeResult{}, nil
		},
	}
}

// deps is the control shape: RecordRejection is nil, so newSDKServer
// leaves the dispatch middleware unregistered and the server is bit-for-bit
// the pre-feature server. The schema-enforcement tests below use this shape.
func (d *enforcementDeps) deps() Deps {
	return d.baseDeps()
}

// depsRecording is the capturing shape: RecordRejection appends the full
// row to d.rejections and bumps d.rejectionCalls. Installing a non-nil
// RecordRejection arms the middleware and hook sites (per server.go).
func (d *enforcementDeps) depsRecording() Deps {
	deps := d.baseDeps()
	deps.RecordRejection = func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
		d.rejectionCalls++
		d.rejections = append(d.rejections, rejectionRecord{
			class:     class,
			attempted: attempted,
			rawArgs:   rawArgs,
			errText:   errText,
		})
	}
	return deps
}

// callTool drives one tool call through the in-process registration wiring
// and returns the result. args is the argument object as a generic map so
// the test does not import the server-side arg structs; a nil map sends an
// absent Arguments body.
func callTool(t *testing.T, session *InProcessSession, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", name, err)
	}
	return res
}

// newEnforcementSession wires NewInProcess with a fresh recorder in the
// nil-recorder control shape: RecordRejection is off, so no
// rejection rows are captured. Returns the live session and the recorder;
// registers cleanup.
func newEnforcementSession(t *testing.T) (*InProcessSession, *enforcementDeps) {
	t.Helper()
	rec := &enforcementDeps{}
	session, closeFn, err := NewInProcess(context.Background(), rec.deps())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session, rec
}

// newEnforcementSessionRecording wires NewInProcess with a fresh recorder in
// the capturing shape: Deps carries the rejection-recorder closure,
// arming the dispatch middleware and hook sites. After a call that rejects
// pre-core, rec.rejectionCalls and rec.rejections hold the captured rows.
// Returns the live session and the recorder; registers cleanup.
func newEnforcementSessionRecording(t *testing.T) (*InProcessSession, *enforcementDeps) {
	t.Helper()
	rec := &enforcementDeps{}
	session, closeFn, err := NewInProcess(context.Background(), rec.depsRecording())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session, rec
}

// TestMCPEnforcement_SchemaViolationRejected is the regression pin
// for every registered tool. Each case sends an argument body that violates
// the tool's schema in exactly one property — an unknown property alongside
// otherwise-valid fields, a value of the wrong JSON type, or a missing
// required property — and the schema boundary must reject it with
// IsError=true and a message naming the offending property. Before the fix,
// an unknown key was silently dropped and the call succeeded — so this test
// fails against pre-fix code (recall_query would return a browse success,
// the other tools would proceed to their handlers).
//
// The recall_query txet case IS the canonical bug repro: {"txet": "..."}
// must NOT degrade to a browse success. The poster cases pin the boundary for recall_poster_list, recall_poster_get,
// recall_poster_lookup and the membership reads
// recall_poster_conversations and recall_conversation_members: an
// identity-shaped argument (`caller`, `principal`) is an unknown property
// like any other, since no poster tool takes one (the membership reads'
// caller is declared out of band, never as an argument).
func TestMCPEnforcement_SchemaViolationRejected(t *testing.T) {
	cases := []struct {
		name     string
		tool     string
		args     map[string]any
		property string // the offending property that must be named
	}{
		{name: "recall_fetch/identity-argument", tool: fetchToolName, args: map[string]any{"ids": []int64{1}, "caller": mcpTestPosterIDOther}, property: "caller"},
		{name: "recall_fetch/query-argument", tool: fetchToolName, args: map[string]any{"ids": []int64{1}, "k": 1}, property: "k"},
		{name: "recall_fetch/ids-string", tool: fetchToolName, args: map[string]any{"ids": "1"}, property: "ids"},
		{name: "recall_fetch/ids-null", tool: fetchToolName, args: map[string]any{"ids": nil}, property: "ids"},
		{name: "recall_fetch/ids-item-string", tool: fetchToolName, args: map[string]any{"ids": []any{"1"}}, property: "ids"},
		{name: "recall_fetch/ids-item-fraction", tool: fetchToolName, args: map[string]any{"ids": []any{1.5}}, property: "ids"},
		{name: "recall_fetch/ids-item-null", tool: fetchToolName, args: map[string]any{"ids": []any{nil}}, property: "ids"},
		{name: "recall_fetch/cursor-number", tool: fetchToolName, args: map[string]any{"cursor": 1}, property: "cursor"},
		{name: "recall_fetch/cursor-null", tool: fetchToolName, args: map[string]any{"cursor": nil}, property: "cursor"},
		{
			// Canonical reproduction: a misspelled `text`.
			name:     "recall_query/txet-typo",
			tool:     queryToolName,
			args:     map[string]any{"txet": "deploy rollback", "intent": "find deploy rollback discussion"},
			property: "txet",
		},
		{
			name:     "recall_annotate/bogus-property",
			tool:     annotateToolName,
			args:     map[string]any{"item_id": 1, "tags": []any{"x"}, "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_status/stray-argument",
			tool:     statusToolName,
			args:     map[string]any{"unexpected": "value"},
			property: "unexpected",
		},
		{
			name:     "recall_poster_list/unknown-property",
			tool:     posterListToolName,
			args:     map[string]any{"k": 5, "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_poster_list/identity-argument",
			tool:     posterListToolName,
			args:     map[string]any{"caller": mcpTestPosterID},
			property: "caller",
		},
		{
			name:     "recall_poster_list/bot-not-boolean",
			tool:     posterListToolName,
			args:     map[string]any{"bot": "yes"},
			property: "bot",
		},
		{
			name:     "recall_poster_list/include-gone-not-boolean",
			tool:     posterListToolName,
			args:     map[string]any{"include_gone": "false"},
			property: "include_gone",
		},
		{
			name:     "recall_poster_list/k-string",
			tool:     posterListToolName,
			args:     map[string]any{"k": "5"},
			property: "k",
		},
		{
			name:     "recall_poster_list/max-total-string",
			tool:     posterListToolName,
			args:     map[string]any{"max_total": "100"},
			property: "max_total",
		},
		{
			name:     "recall_poster_list/source-number",
			tool:     posterListToolName,
			args:     map[string]any{"source": 7},
			property: "source",
		},
		{
			name:     "recall_poster_list/cursor-number",
			tool:     posterListToolName,
			args:     map[string]any{"cursor": 7},
			property: "cursor",
		},
		{
			name:     "recall_poster_get/unknown-property",
			tool:     posterGetToolName,
			args:     map[string]any{"poster_id": mcpTestPosterID, "caller": mcpTestPosterID},
			property: "caller",
		},
		{
			name:     "recall_poster_get/poster-id-number",
			tool:     posterGetToolName,
			args:     map[string]any{"poster_id": 42},
			property: "poster_id",
		},
		{
			name:     "recall_poster_get/poster-id-missing",
			tool:     posterGetToolName,
			args:     map[string]any{},
			property: "poster_id",
		},
		{
			// An identity-shaped argument is an unknown property: the
			// lookup takes no caller.
			name:     "recall_poster_lookup/unknown-property",
			tool:     posterLookupToolName,
			args:     map[string]any{"name": mcpTestLookupName, "caller": mcpTestPosterID},
			property: "caller",
		},
		{
			name:     "recall_poster_lookup/name-not-string",
			tool:     posterLookupToolName,
			args:     map[string]any{"name": 7},
			property: string(core.PosterParamName),
		},
		{
			name:     "recall_poster_lookup/exact-not-boolean",
			tool:     posterLookupToolName,
			args:     map[string]any{"name": mcpTestLookupName, "exact": "true"},
			property: string(core.PosterParamExact),
		},
		{
			name:     "recall_poster_lookup/k-string",
			tool:     posterLookupToolName,
			args:     map[string]any{"name": mcpTestLookupName, "k": "5"},
			property: string(core.PosterParamK),
		},
		{
			name:     "recall_poster_conversations/identity-argument",
			tool:     posterConversationsToolName,
			args:     map[string]any{"poster_id": mcpTestPosterID, "caller": mcpTestPosterIDOther},
			property: "caller",
		},
		{
			name:     "recall_poster_conversations/poster-id-number",
			tool:     posterConversationsToolName,
			args:     map[string]any{"poster_id": 42},
			property: string(core.PosterParamPosterID),
		},
		{
			name:     "recall_poster_conversations/k-string",
			tool:     posterConversationsToolName,
			args:     map[string]any{"poster_id": mcpTestPosterID, "k": "5"},
			property: string(core.PosterParamK),
		},
		{
			name:     "recall_poster_conversations/cursor-number",
			tool:     posterConversationsToolName,
			args:     map[string]any{"cursor": 7},
			property: string(core.PosterParamCursor),
		},
		{
			name:     "recall_conversation_members/identity-argument",
			tool:     conversationMembersToolName,
			args:     map[string]any{"conversation": mcpTestConversationRef, "principal": mcpTestPosterID},
			property: "principal",
		},
		{
			name:     "recall_conversation_members/conversation-number",
			tool:     conversationMembersToolName,
			args:     map[string]any{"conversation": 42},
			property: string(core.PosterParamConversation),
		},
		{
			name:     "recall_conversation_members/max-total-string",
			tool:     conversationMembersToolName,
			args:     map[string]any{"conversation": mcpTestConversationRef, "max_total": "100"},
			property: string(core.PosterParamMaxTotal),
		},
		{
			// A Topic tool's schema is checked in its own mode (topics.go):
			// the property is named, never its value.
			name:     "recall_topic_usage/unknown-property",
			tool:     topicUsageToolName,
			args:     map[string]any{"bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_usage/identity-argument",
			tool:     topicUsageToolName,
			args:     map[string]any{"owner": mcpTestPosterID, "caller": mcpTestPosterIDOther},
			property: "caller",
		},
		{
			name:     "recall_topic_usage/owner-number",
			tool:     topicUsageToolName,
			args:     map[string]any{"owner": 7},
			property: "owner",
		},
		{
			name:     "recall_topic_usage/intent-boolean",
			tool:     topicUsageToolName,
			args:     map[string]any{"intent": true},
			property: "intent",
		},
		{
			name:     "recall_topic_add/unknown-property",
			tool:     topicAddToolName,
			args:     map[string]any{"key": "k", "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_add/identity-argument",
			tool:     topicAddToolName,
			args:     map[string]any{"key": "k", "caller": mcpTestPosterIDOther},
			property: "caller",
		},
		{
			name:     "recall_topic_remove/unknown-property",
			tool:     topicRemoveToolName,
			args:     map[string]any{"key": "k", "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_remove/identity-argument",
			tool:     topicRemoveToolName,
			args:     map[string]any{"key": "k", "caller": mcpTestPosterIDOther},
			property: "caller",
		},
		{
			name:     "recall_topic_alias_add/unknown-property",
			tool:     topicAliasAddToolName,
			args:     map[string]any{"key": "k", "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_alias_add/identity-argument",
			tool:     topicAliasAddToolName,
			args:     map[string]any{"key": "k", "caller": mcpTestPosterIDOther},
			property: "caller",
		},
		{
			name:     "recall_topic_alias_add/aliases-string",
			tool:     topicAliasAddToolName,
			args:     map[string]any{"key": "k", "aliases": "a"},
			property: "aliases",
		},
		{
			name:     "recall_topic_alias_remove/unknown-property",
			tool:     topicAliasRemoveToolName,
			args:     map[string]any{"key": "k", "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_alias_remove/aliases-element-number",
			tool:     topicAliasRemoveToolName,
			args:     map[string]any{"key": "k", "aliases": []any{"a", 1}},
			property: "aliases",
		},
		{
			name:     "recall_topic_delete/unknown-property",
			tool:     topicDeleteToolName,
			args:     map[string]any{"key": "k", "bogus": true},
			property: "bogus",
		},
		{
			name:     "recall_topic_delete/values-is-unknown",
			tool:     topicDeleteToolName,
			args:     map[string]any{"key": "k", "values": []any{"a"}},
			property: "values",
		},
		{
			name:     "recall_topic_add/key-number",
			tool:     topicAddToolName,
			args:     map[string]any{"key": 7},
			property: "key",
		},
		{
			name:     "recall_topic_add/values-string",
			tool:     topicAddToolName,
			args:     map[string]any{"key": "k", "values": "v"},
			property: "values",
		},
		{
			name:     "recall_topic_add/values-element-number",
			tool:     topicAddToolName,
			args:     map[string]any{"key": "k", "values": []any{"a", 1}},
			property: "values",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, tc.tool, tc.args)
			if !res.IsError {
				t.Fatalf("%s violating property %q: IsError=false; want a schema rejection. payload=%s",
					tc.tool, tc.property, textOfResult(res))
			}
			body := textOfResult(res)
			if body == "" {
				t.Fatalf("%s: expected non-empty error TextContent; got none", tc.tool)
			}
			// The message must name the tool and the offending property so an
			// LLM caller can self-correct the exact mistake.
			if !strings.HasPrefix(body, tc.tool+": invalid arguments: ") {
				t.Errorf("error text = %q; want the schema-rejection prefix %q", body, tc.tool+": invalid arguments: ")
			}
			if !strings.Contains(body, tc.property) {
				t.Errorf("error text = %q; want it to name the offending property %q", body, tc.property)
			}
			// The reject must precede dispatch for EVERY tool: no core closure
			// may have run. Asserting the total across all tools (not just
			// tc.tool's) is the stronger claim — it proves the violating body
			// short-circuited at the schema boundary and no handler executed.
			if n := rec.coreCalls(); n != 0 {
				t.Fatalf("core closure(s) ran %d time(s) on a schema reject: %s; want all 0 "+
					"(the bug was that {\"txet\":...} degraded to a browse success — no handler must run)",
					n, rec.describeCoreCalls())
			}
		})
	}
}

// TestMCPEnforcement_EnumViolationRejectedAtBoundary pins that an invalid
// `mode` enum value is now rejected at the SCHEMA boundary (before QueryFunc)
// rather than surfacing later as a deep core error. The rejection still holds
// at the boundary — QueryFunc never runs — but the reshape hook restates the
// enum violation in the shared CLI-parity wording (best-practices surface-
// parity rule) rather than the generic "invalid arguments" schema shape. The
// wording is pinned exactly so a regression that drops the reshape (falling
// back to the raw jsonschema enum text) is caught.
func TestMCPEnforcement_EnumViolationRejectedAtBoundary(t *testing.T) {
	session, rec := newEnforcementSession(t)
	res := callTool(t, session, queryToolName, map[string]any{
		"mode":   "not-a-mode",
		"text":   "x",
		"intent": "some question",
	})
	if !res.IsError {
		t.Fatalf("recall_query with bad mode enum: IsError=false; want a schema rejection. payload=%s",
			textOfResult(res))
	}
	body := textOfResult(res)
	// The mode-enum violation is reshaped to the CLI-parity wording. Pin the
	// exact shared message (which names the rejected value and the allowed
	// modes) so a regression back to the generic "invalid arguments" schema
	// shape — or the raw jsonschema enum text — is caught.
	const wantMsg = `recall_query: mode "not-a-mode": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)`
	if !strings.Contains(body, wantMsg) {
		t.Errorf("error text = %q; want the shared CLI-parity mode wording %q", body, wantMsg)
	}
	if rec.queryCalls != 0 {
		t.Fatalf("QueryFunc invoked %d times on enum reject; want 0 (rejection must precede dispatch)", rec.queryCalls)
	}
}

// TestMCPEnforcement_ValidCallsUntouched pins the no-regression side of the
// fix: valid argument bodies still reach their handlers and succeed. Shapes
// the schema must keep accepting —
//
//   - recall_status with an empty {} object (nullary tool, empty instance
//     validates),
//   - a no-text browse recall_query (text absent → browse; the fix must not
//     start rejecting the legitimate browse path),
//   - recall_poster_list with no arguments and with every fresh parameter
//     (all of its parameters are optional), and
//   - recall_topic_usage with absent arguments, {}, every parameter and
//     present-but-empty strings (a supplied empty owner is valid at the
//     schema), and
//   - recall_poster_get with a well-formed poster_id, and
//   - recall_poster_lookup with every fresh parameter, and with a cursor
//     alone (name is required only on a fresh lookup, which the handler,
//     not the schema, enforces), and
//   - recall_poster_conversations and recall_conversation_members with
//     every fresh parameter, and with a cursor alone (the positional is
//     required only on a fresh request, which the handler enforces).
//
// If the validator over-rejected (e.g. treated {} or a browse as a
// violation), these would flip to IsError and the handlers would never run.
func TestMCPEnforcement_ValidCallsUntouched(t *testing.T) {
	t.Run("recall_status/empty-object", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		res := callTool(t, session, statusToolName, map[string]any{})
		if res.IsError {
			t.Fatalf("recall_status {} must succeed; got IsError=true payload=%s", textOfResult(res))
		}
		if rec.statusCalls != 1 {
			t.Fatalf("StatusFunc invoked %d times on valid {} call; want 1", rec.statusCalls)
		}
	})

	t.Run("recall_query/no-text-browse", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		// A fresh browse needs intent, but NO text — the browse
		// path the bug's degraded success masqueraded as. This must remain a
		// legitimate success under the fix.
		res := callTool(t, session, queryToolName, map[string]any{
			"mode":   "browse",
			"intent": "list newest items",
		})
		if res.IsError {
			t.Fatalf("no-text browse recall_query must succeed; got IsError=true payload=%s", textOfResult(res))
		}
		if rec.queryCalls != 1 {
			t.Fatalf("QueryFunc invoked %d times on valid browse; want 1", rec.queryCalls)
		}
	})

	topicUsage := []struct {
		name string
		args map[string]any
	}{
		{"recall_topic_usage/absent-arguments", nil},
		{"recall_topic_usage/empty-object", map[string]any{}},
		{"recall_topic_usage/every-parameter", map[string]any{"owner": mcpTestPosterID, "intent": "check my usage"}},
		{"recall_topic_usage/empty-strings-are-valid", map[string]any{"owner": "", "intent": ""}},
	}
	for _, tc := range topicUsage {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, topicUsageToolName, tc.args)
			if res.IsError {
				t.Fatalf("valid recall_topic_usage must succeed; got IsError=true payload=%s", textOfResult(res))
			}
			if rec.topicUsageCalls != 1 || rec.coreCalls() != 1 {
				t.Fatalf("TopicUsageFunc invoked %d times on a valid call (all closures: %s); want exactly its own, once",
					rec.topicUsageCalls, rec.describeCoreCalls())
			}
		})
	}

	// The schema accepts every shape of a valid-typed call, an empty
	// values array and an absent key included: those are the closure's
	// tiered refusals, never the schema's.
	topicAdd := []struct {
		name string
		args map[string]any
	}{
		{"recall_topic_add/absent-arguments", nil},
		{"recall_topic_add/empty-object", map[string]any{}},
		{"recall_topic_add/key-only", map[string]any{"key": "k"}},
		{"recall_topic_add/empty-values-array", map[string]any{"key": "k", "values": []any{}}},
		{"recall_topic_add/every-parameter", map[string]any{"key": "k", "values": []any{"a", "b"}, "owner": mcpTestPosterID, "intent": "add"}},
		{"recall_topic_add/empty-strings-are-valid", map[string]any{"key": "", "values": []any{""}, "owner": "", "intent": ""}},
	}
	for _, tc := range topicAdd {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, topicAddToolName, tc.args)
			if res.IsError {
				t.Fatalf("valid recall_topic_add must reach the closure and succeed; got IsError=true payload=%s", textOfResult(res))
			}
			if rec.topicAddCalls != 1 || rec.coreCalls() != 1 {
				t.Fatalf("TopicAddFunc invoked %d times on a valid call (all closures: %s); want exactly its own, once",
					rec.topicAddCalls, rec.describeCoreCalls())
			}
		})
	}

	topicRemove := []struct {
		name string
		args map[string]any
	}{
		{"recall_topic_remove/absent-arguments", nil},
		{"recall_topic_remove/key-only", map[string]any{"key": "k"}},
		{"recall_topic_remove/empty-values-array", map[string]any{"key": "k", "values": []any{}}},
		{"recall_topic_remove/every-parameter", map[string]any{"key": "k", "values": []any{"a", "b"}, "owner": mcpTestPosterID, "intent": "remove"}},
	}
	for _, tc := range topicRemove {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, topicRemoveToolName, tc.args)
			if res.IsError || rec.topicRemoveCalls != 1 || rec.coreCalls() != 1 {
				t.Fatalf("valid recall_topic_remove: IsError=%v payload=%s; closures: %s; want only its own, once",
					res.IsError, textOfResult(res), rec.describeCoreCalls())
			}
		})
	}
	topicAlias := []struct {
		name string
		tool string
		args map[string]any
	}{
		{"recall_topic_alias_add/absent-arguments", topicAliasAddToolName, nil},
		{"recall_topic_alias_add/key-only", topicAliasAddToolName, map[string]any{"key": "k"}},
		{"recall_topic_alias_add/empty-aliases-array", topicAliasAddToolName, map[string]any{"key": "k", "aliases": []any{}}},
		{"recall_topic_alias_add/every-parameter", topicAliasAddToolName, map[string]any{"key": "k", "aliases": []any{"a", "b"}, "owner": mcpTestPosterID, "intent": "alias"}},
		{"recall_topic_alias_remove/absent-arguments", topicAliasRemoveToolName, nil},
		{"recall_topic_alias_remove/empty-aliases-array", topicAliasRemoveToolName, map[string]any{"key": "k", "aliases": []any{}}},
		{"recall_topic_alias_remove/every-parameter", topicAliasRemoveToolName, map[string]any{"key": "k", "aliases": []any{"a", "b"}, "owner": mcpTestPosterID, "intent": "alias"}},
	}
	for _, tc := range topicAlias {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, tc.tool, tc.args)
			own := rec.topicAliasAddCalls
			if tc.tool == topicAliasRemoveToolName {
				own = rec.topicAliasRemoveCalls
			}
			if res.IsError || own != 1 || rec.coreCalls() != 1 {
				t.Fatalf("valid %s: IsError=%v payload=%s; closures: %s; want only its own, once",
					tc.tool, res.IsError, textOfResult(res), rec.describeCoreCalls())
			}
		})
	}
	topicDelete := []struct {
		name string
		args map[string]any
	}{
		{"recall_topic_delete/absent-arguments", nil},
		{"recall_topic_delete/key-only", map[string]any{"key": "k"}},
		{"recall_topic_delete/every-parameter", map[string]any{"key": "k", "owner": mcpTestPosterID, "intent": "delete"}},
	}
	for _, tc := range topicDelete {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, topicDeleteToolName, tc.args)
			if res.IsError || rec.topicDeleteCalls != 1 || rec.coreCalls() != 1 {
				t.Fatalf("valid recall_topic_delete: IsError=%v payload=%s; closures: %s; want only its own, once",
					res.IsError, textOfResult(res), rec.describeCoreCalls())
			}
		})
	}

	posterList := []struct {
		name string
		args map[string]any
	}{
		{"recall_poster_list/absent-arguments", nil},
		{"recall_poster_list/empty-object", map[string]any{}},
		{"recall_poster_list/every-fresh-parameter", map[string]any{
			"bot": false, "source": "work", "include_gone": false, "k": 10, "max_total": 20,
		}},
		{"recall_poster_list/cursor-alone", map[string]any{"cursor": "opaque"}},
	}
	for _, tc := range posterList {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, posterListToolName, tc.args)
			if res.IsError {
				t.Fatalf("valid recall_poster_list must succeed; got IsError=true payload=%s", textOfResult(res))
			}
			if rec.posterListCalls != 1 {
				t.Fatalf("PosterListFunc invoked %d times on a valid call; want 1", rec.posterListCalls)
			}
		})
	}

	t.Run("recall_poster_get/well-formed-id", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		res := callTool(t, session, posterGetToolName, map[string]any{"poster_id": mcpTestPosterID})
		if res.IsError {
			t.Fatalf("valid recall_poster_get must succeed; got IsError=true payload=%s", textOfResult(res))
		}
		if rec.posterGetCalls != 1 {
			t.Fatalf("PosterGetFunc invoked %d times on a valid call; want 1", rec.posterGetCalls)
		}
	})

	posterLookup := []struct {
		name string
		args map[string]any
	}{
		{"recall_poster_lookup/every-fresh-parameter", map[string]any{
			"name": mcpTestLookupName, "exact": true, "k": 10, "max_total": 20,
		}},
		{"recall_poster_lookup/cursor-alone", map[string]any{"cursor": "opaque"}},
	}
	for _, tc := range posterLookup {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, posterLookupToolName, tc.args)
			if res.IsError {
				t.Fatalf("valid recall_poster_lookup must succeed; got IsError=true payload=%s", textOfResult(res))
			}
			if rec.posterLookupCalls != 1 {
				t.Fatalf("PosterLookupFunc invoked %d times on a valid call; want 1", rec.posterLookupCalls)
			}
		})
	}

	membership := []struct {
		name  string
		tool  string
		args  map[string]any
		calls func(rec *enforcementDeps) int
	}{
		{"recall_fetch/ids-with-empty-cursor", fetchToolName,
			map[string]any{"ids": []int64{1, 1, 2}, "cursor": ""},
			func(rec *enforcementDeps) int { return rec.fetchCalls }},
		{"recall_fetch/cursor-alone", fetchToolName,
			map[string]any{"cursor": "opaque"},
			func(rec *enforcementDeps) int { return rec.fetchCalls }},
		{"recall_poster_conversations/every-fresh-parameter", posterConversationsToolName,
			map[string]any{"poster_id": mcpTestPosterID, "k": 10, "max_total": 20},
			func(rec *enforcementDeps) int { return rec.posterConversationsCalls }},
		{"recall_poster_conversations/cursor-alone", posterConversationsToolName,
			map[string]any{"cursor": "opaque"},
			func(rec *enforcementDeps) int { return rec.posterConversationsCalls }},
		{"recall_conversation_members/every-fresh-parameter", conversationMembersToolName,
			map[string]any{"conversation": mcpTestConversationRef, "k": 10, "max_total": 20},
			func(rec *enforcementDeps) int { return rec.conversationMembersCalls }},
		{"recall_conversation_members/cursor-alone", conversationMembersToolName,
			map[string]any{"cursor": "opaque"},
			func(rec *enforcementDeps) int { return rec.conversationMembersCalls }},
	}
	for _, tc := range membership {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, tc.tool, tc.args)
			if res.IsError {
				t.Fatalf("valid %s must succeed; got IsError=true payload=%s", tc.tool, textOfResult(res))
			}
			if n := tc.calls(rec); n != 1 || rec.coreCalls() != 1 {
				t.Fatalf("%s closure invoked %d times on a valid call (all closures: %s); want exactly its own, once", tc.tool, n, rec.describeCoreCalls())
			}
		})
	}
}
