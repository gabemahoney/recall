package mcp

// Handler invariant-guard tests. This file pins the two handler invariants
// that the dispatch-rejection middleware (middleware.go) documents at the
// tool registrations in server.go and treats as load-bearing for
// mcp_dispatch classification:
//
//   (1) No handler for a registered tool ever returns a non-nil Go error —
//       validation and execution failures surface as an IsError
//       CallToolResult with a nil Go error (toolError + (res, nil)).
//   (2) No handler emits an InputRequest (elicitation / sampling
//       round-trip), so res.InputRequests is always empty.
//
// Because recording keys positively on the attempted name being ABSENT from
// the canonical tool collection, both invariants are documented guards
// rather than correctness dependencies — but a regression that broke either
// (a handler returning a Go error, or opening a round-trip) would let an
// SDK-internal Go error surface for a REGISTERED name and corrupt the
// "hallucinated tool name" signal. This file fails loudly if either drifts.
//
// For EACH registered tool we assert the invariants across three shapes:
//
//   - Validation rejection (handler-level bad args): nil Go error,
//     IsError=true, no InputRequests, and — via the capturing recorder —
//     zero mcp_dispatch rows (the Topic tool's validation rejection is a
//     schema rejection, as it has no pre-closure handler check). The zero-row assertion here is CLASS-SCOPED
//     (mcp_dispatch only), NOT zero-total: handler-level recording adds
//     mcp_schema / mcp_handler rows through this same recorder for
//     registered-tool validation rejections, and a total-zero assertion
//     would incorrectly reject those rows. Execution-failure and success
//     cases assert zero rows of ANY class: dispatch rows are only ever
//     written for unregistered names.
//
//   - Execution failure (a failing Query / Annotate closure, a poster-list
//     or poster-lookup closure returning a cursor error, a Topic usage
//     closure returning each Topic refusal or a plain error, a poster-get
//     closure returning not-found, a poster-lookup closure returning its
//     empty-after-normalization error, a membership closure returning a
//     caller refusal, a cursor error or a plain error): nil Go error,
//     IsError=true, no InputRequests, zero rows of
//     any class. recall_status
//     has no execution-failure case by design — StatusFunc returns
//     availability.Status with no error in its signature, so the status
//     handler cannot fail past validation; that exception is documented on
//     the table entry rather than faked.
//
//   - Success path (valid arguments to completion): nil Go error,
//     IsError=false, no InputRequests, zero rows of any class. This
//     assertion is NORMATIVE, not a bonus: a rejection-only guard passes
//     vacuously because the SDK's multi-round-trip machinery (the only
//     place an InputRequest or a mid-round-trip Go error could arise) lives
//     on the success path. Exercising a real completion is what proves the
//     no-InputRequests / nil-Go-error invariants hold where they could
//     actually break.
//
// Every session is built through the REAL server (NewInProcess) with the
// capturing recorder wired, so "no row" is a positive assertion on captured
// state, not the absence of a recorder. Scope boundary: enforcement_test.go
// owns the schema-boundary accept/reject decision and the "which handler
// ran" short-circuit assertions; this file does not restate those — it
// asserts only the Go-error / InputRequests / dispatch-row
// invariants, including on the success path enforcement_test.go does not
// cover.

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// invariantDeps builds a capturing Deps whose handler closures are supplied
// per-case, so an execution-failure case can inject a Query / Annotate /
// PosterList / PosterGet / PosterLookup / PosterConversations /
// ConversationMembers that returns an error while the success case
// injects one that returns a valid value. The PosterLookup and the two
// membership closures also count their invocations (countedCalls), so
// each of their cases proves whether its failure or success came from the
// closure or from the handler before it. The rejection recorder is always wired (non-nil), arming the
// dispatch middleware and hook sites so "no row" is a positive assertion on
// captured state. Any closure left nil falls back to a benign success stub
// (a well-formed empty page / result / operational status / poster record)
// so a case only has to override the seam it exercises.
type invariantDeps struct {
	fetch        FetchFunc
	fetchCalls   int
	query        QueryFunc
	annotate     AnnotateFunc
	status       StatusFunc
	posterList   PosterListFunc
	posterGet    PosterGetFunc
	posterLookup PosterLookupFunc

	posterConversations PosterConversationsFunc
	conversationMembers ConversationMembersFunc
	topicUsage          TopicUsageFunc
	topicAdd            TopicAddFunc
	topicRemove         TopicRemoveFunc
	topicDelete         TopicDeleteFunc
	topicSearch         TopicSearchFunc
	topicAliasAdd       TopicAliasAddFunc
	topicAliasRemove    TopicAliasRemoveFunc
	topicMerge          TopicMergeFunc
	topicMergeCalls     int

	topicUsageCalls          int
	topicAddCalls            int
	topicRemoveCalls         int
	topicDeleteCalls         int
	topicSearchCalls         int
	topicAliasAddCalls       int
	topicAliasRemoveCalls    int
	posterLookupCalls        int
	posterConversationsCalls int
	conversationMembersCalls int

	rejections []rejectionRecord
}

func (d *invariantDeps) deps() Deps {
	q := d.query
	if q == nil {
		q = func(context.Context, core.PageRequest) (*core.Page, error) {
			return &core.Page{Results: []coretype.Envelope{}}, nil
		}
	}
	a := d.annotate
	if a == nil {
		a = func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
			return core.AnnotateResult{}, nil
		}
	}
	s := d.status
	if s == nil {
		s = func(context.Context, core.CallerDeclaration) availability.Status {
			return availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			}
		}
	}
	pl := d.posterList
	if pl == nil {
		pl = func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
			return &core.PosterPage{Results: []core.PosterRecord{}}, nil
		}
	}
	pg := d.posterGet
	if pg == nil {
		pg = func(_ context.Context, posterID string) (core.PosterRecord, error) {
			return core.PosterRecord{ID: posterID, Names: []core.PosterNameEntry{}, SourceIdentities: []string{}}, nil
		}
	}
	return Deps{
		Fetch: func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error) {
			d.fetchCalls++
			if d.fetch != nil {
				return d.fetch(ctx, req)
			}
			return &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}, nil
		},
		Query:      q,
		Annotate:   a,
		Status:     s,
		PosterList: pl,
		PosterGet:  pg,
		PosterLookup: func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error) {
			d.posterLookupCalls++
			if d.posterLookup != nil {
				return d.posterLookup(ctx, req)
			}
			return &core.PosterLookupPage{Results: []core.PosterLookupCandidate{}}, nil
		},
		PosterConversations: func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
			d.posterConversationsCalls++
			if d.posterConversations != nil {
				return d.posterConversations(ctx, req)
			}
			return &core.PosterConversationsPage{Results: []core.PosterConversation{}}, nil
		},
		ConversationMembers: func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
			d.conversationMembersCalls++
			if d.conversationMembers != nil {
				return d.conversationMembers(ctx, req)
			}
			return &core.ConversationMembersPage{Results: []core.ConversationMember{}}, nil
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
		TopicGet: func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
			return core.TopicGetResult{}, nil
		},
		TopicList: func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
			return core.TopicListResult{}, nil
		},
		TopicOwners: func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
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

// countedCalls returns how many times tool's closure ran, for the tools
// whose closure invariantDeps counts (counted is false for the others).
func (d *invariantDeps) countedCalls(tool string) (n int, counted bool) {
	switch tool {
	case fetchToolName:
		return d.fetchCalls, true
	case posterLookupToolName:
		return d.posterLookupCalls, true
	case posterConversationsToolName:
		return d.posterConversationsCalls, true
	case conversationMembersToolName:
		return d.conversationMembersCalls, true
	case topicUsageToolName:
		return d.topicUsageCalls, true
	case topicAddToolName:
		return d.topicAddCalls, true
	case topicRemoveToolName:
		return d.topicRemoveCalls, true
	case topicDeleteToolName:
		return d.topicDeleteCalls, true
	case topicAliasAddToolName:
		return d.topicAliasAddCalls, true
	case topicMergeToolName:
		return d.topicMergeCalls, true
	case topicAliasRemoveToolName:
		return d.topicAliasRemoveCalls, true
	case topicSearchToolName:
		return d.topicSearchCalls, true
	}
	return 0, false
}

// newInvariantSession wires NewInProcess with rec's capturing Deps through
// the real server and registers cleanup. rec.rejections holds any captured
// rows after a call.
func newInvariantSession(t *testing.T, rec *invariantDeps) *InProcessSession {
	t.Helper()
	session, closeFn, err := NewInProcess(context.Background(), rec.deps())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session
}

// callToolRaw drives one tool call and returns BOTH the result and the Go
// error, unlike enforcement_test.go's callTool which fatals on any transport
// error. Invariant (1) is precisely that this Go error is nil for a
// registered tool on every path, so the invariant tests must inspect it
// rather than fatal on it.
func callToolRaw(t *testing.T, session *InProcessSession, name string, args map[string]any) (*sdk.CallToolResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return session.CallTool(ctx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
}

// countClass returns how many captured rows carry the given class.
func countClass(rows []rejectionRecord, class core.RejectionClass) int {
	n := 0
	for _, r := range rows {
		if r.class == class {
			n++
		}
	}
	return n
}

// assertInvariants asserts the three invariants shared by every case:
// (a) nil Go error, (b) the expected IsError, (c) empty InputRequests. The
// zero-row rule differs per case shape and is asserted by the caller.
func assertInvariants(t *testing.T, tool string, res *sdk.CallToolResult, err error, wantIsError bool) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: CallTool returned a non-nil Go error: %v; handler invariant (1) requires handlers surface failures as an IsError result with a nil Go error", tool, err)
	}
	if res == nil {
		t.Fatalf("%s: nil result with nil error", tool)
	}
	if res.IsError != wantIsError {
		t.Fatalf("%s: IsError=%v, want %v; payload=%s", tool, res.IsError, wantIsError, textOfResult(res))
	}
	if len(res.InputRequests) != 0 {
		t.Fatalf("%s: res.InputRequests has %d entr(y/ies), want 0; handler invariant (2) forbids handlers opening an elicitation/sampling round-trip", tool, len(res.InputRequests))
	}
}

// TestHandlerInvariants_ValidationRejection covers the handler-level validation
// rejection path for each registered tool. Each case sends arguments that
// pass the schema boundary but fail a handler-level check (so the failure is
// a handler decision, distinct from enforcement_test.go's schema-boundary
// rejections). Invariants: nil Go error, IsError=true, no InputRequests, and
// zero mcp_dispatch rows — CLASS-SCOPED, because validation recording can
// write mcp_schema / mcp_handler rows for these same registered-tool
// rejections through this recorder.
func TestHandlerInvariants_ValidationRejection(t *testing.T) {
	cases := []struct {
		name string
		tool string
		args map[string]any
	}{
		{name: "recall_fetch/missing-ids", tool: fetchToolName, args: map[string]any{}},
		{
			// Fresh lookup with no name: the flat schema cannot require
			// name only when cursor is absent, so the handler rejects it.
			name: "recall_poster_lookup/missing-name",
			tool: posterLookupToolName,
			args: map[string]any{"exact": true},
		},
		{
			name: "recall_poster_lookup/cursor-with-fresh-parameter",
			tool: posterLookupToolName,
			args: map[string]any{"cursor": "opaque", "name": mcpTestLookupName},
		},
		{
			// Fresh query with no intent: handler-level reject
			// (the schema cannot express conditional requiredness).
			name: "recall_query/missing-intent",
			tool: queryToolName,
			args: map[string]any{"text": "deploy rollback"},
		},
		{
			// Neither item_id nor source/external_id: buildItemRef reject.
			name: "recall_annotate/no-item-reference",
			tool: annotateToolName,
			args: map[string]any{"tags": []any{"x"}},
		},
		{
			// k below 1: core.ValidatePosterListRequest reject (an integer
			// passes the schema; the bound is a handler check).
			name: "recall_poster_list/k-zero",
			tool: posterListToolName,
			args: map[string]any{"k": 0},
		},
		{
			// A cursor with a fresh parameter: the exclusivity reject.
			name: "recall_poster_list/cursor-with-fresh-parameter",
			tool: posterListToolName,
			args: map[string]any{"cursor": "opaque", "bot": true},
		},
		{
			// A string that is not <instance>:<native-id>: ValidatePosterID.
			name: "recall_poster_get/malformed-poster-id",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": "no-separator"},
		},
		{
			// Fresh request with no poster_id: required only without a
			// cursor, which the flat schema cannot express.
			name: "recall_poster_conversations/missing-poster-id",
			tool: posterConversationsToolName,
			args: map[string]any{"k": 5},
		},
		{
			name: "recall_poster_conversations/cursor-with-fresh-parameter",
			tool: posterConversationsToolName,
			args: map[string]any{"cursor": "opaque", "k": 5},
		},
		{
			name: "recall_poster_conversations/k-over-max",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID, "k": 1001},
		},
		{
			name: "recall_conversation_members/malformed-conversation",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": "no-separator"},
		},
		{
			name: "recall_conversation_members/cursor-with-fresh-parameter",
			tool: conversationMembersToolName,
			args: map[string]any{"cursor": "opaque", "conversation": mcpTestConversationRef},
		},
		{
			name: "recall_conversation_members/k-zero",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef, "k": 0},
		},
		{
			// A Topic tool has no handler-level pre-closure check: its
			// validation rejection is the schema's, an mcp_schema row.
			name: "recall_topic_usage/unknown-property",
			tool: topicUsageToolName,
			args: map[string]any{"bogus": true},
		},
		{
			name: "recall_topic_usage/owner-wrong-type",
			tool: topicUsageToolName,
			args: map[string]any{"owner": 7},
		},
		{
			name: "recall_topic_add/unknown-property",
			tool: topicAddToolName,
			args: map[string]any{"key": "k", "bogus": true},
		},
		{
			name: "recall_topic_add/values-wrong-type",
			tool: topicAddToolName,
			args: map[string]any{"key": "k", "values": "v"},
		},
		{
			name: "recall_topic_remove/unknown-property",
			tool: topicRemoveToolName,
			args: map[string]any{"key": "k", "bogus": true},
		},
		{
			name: "recall_topic_remove/values-wrong-type",
			tool: topicRemoveToolName,
			args: map[string]any{"key": "k", "values": "v"},
		},
		{
			name: "recall_topic_delete/values-is-unknown",
			tool: topicDeleteToolName,
			args: map[string]any{"key": "k", "values": []any{"v"}},
		},
		{
			name: "recall_topic_alias_add/unknown-property",
			tool: topicAliasAddToolName,
			args: map[string]any{"key": "k", "bogus": true},
		},
		{
			name: "recall_topic_alias_remove/aliases-wrong-type",
			tool: topicAliasRemoveToolName,
			args: map[string]any{"key": "k", "aliases": "a"},
		},
		{
			name: "recall_topic_get/k-wrong-type",
			tool: topicGetToolName,
			args: map[string]any{"key": "k", "k": "5"},
		},
		{
			name: "recall_topic_list/max-total-fraction",
			tool: topicListToolName,
			args: map[string]any{"max_total": 1.5},
		},
		{
			name: "recall_topic_owners/unknown-property",
			tool: topicOwnersToolName,
			args: map[string]any{"bogus": true},
		},
		{
			name: "recall_topic_search/text-wrong-type",
			tool: topicSearchToolName,
			args: map[string]any{"text": 7, "mode": "m"},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			rec := &invariantDeps{}
			session := newInvariantSession(t, rec)
			res, err := callToolRaw(t, session, tc.tool, tc.args)
			assertInvariants(t, tc.tool, res, err, true)
			// Class-scoped zero-row rule: no mcp_dispatch row for a
			// registered-tool validation rejection. NOT a zero-total
			// assertion — see the file docstring.
			if got := countClass(rec.rejections, core.RejectionMCPDispatch); got != 0 {
				t.Fatalf("%s validation rejection recorded %d mcp_dispatch row(s), want 0 (class-scoped): %+v",
					tc.tool, got, rec.rejections)
			}
			// The rejection is the handler's: no counted closure ran.
			for _, counted := range []string{fetchToolName, posterLookupToolName, posterConversationsToolName, conversationMembersToolName, topicUsageToolName, topicAddToolName, topicRemoveToolName, topicDeleteToolName, topicAliasAddToolName, topicAliasRemoveToolName, topicMergeToolName, topicSearchToolName} {
				if n, _ := rec.countedCalls(counted); n != 0 {
					t.Fatalf("%s validation rejection invoked the %s closure %d time(s); want 0", tc.tool, counted, n)
				}
			}
		})
	}
}

// TestHandlerInvariants_ExecutionFailure covers a failing core closure for each
// tool whose core seam can fail by signature. recall_status is EXCLUDED by
// design: StatusFunc returns availability.Status with no error component, so
// the status handler cannot fail past validation — there is no execution
// failure to force. Invariants: nil Go error, IsError=true, no
// InputRequests, and zero rows of ANY class (an execution failure is never a
// dispatch/schema/handler rejection — the row conditions are unrelated to a
// core error, always).
func TestHandlerInvariants_ExecutionFailure(t *testing.T) {
	execErr := errors.New("core exploded")
	nameEmptyErr := lookupNameEmptyErr(t)
	refusal := &core.AccessRefusalError{Text: core.RefusalCallerNotRecognized, Kind: core.AccessRefusalCaller}
	cursorErr := &core.CursorError{Kind: core.CursorErrMalformed, Msg: "cursor: issued by a different operation", Err: core.ErrCursorOperation}
	cases := []struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		{name: "recall_fetch/plain-error", tool: fetchToolName, args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, execErr },
				}
			}},
		{name: "recall_fetch/cancellation", tool: fetchToolName, args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, context.Canceled },
				}
			}},
		{name: "recall_fetch/caller-refusal", tool: fetchToolName, args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, refusal },
				}
			}},
		{name: "recall_fetch/cursor-refusal", tool: fetchToolName, args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) { return nil, cursorErr },
				}
			}},
		{
			name: "recall_query/query-fails",
			tool: queryToolName,
			args: map[string]any{"text": "deploy rollback", "intent": "find deploy rollback discussion"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, execErr
					},
				}
			},
		},
		{
			name: "recall_annotate/annotate-fails",
			tool: annotateToolName,
			args: map[string]any{"item_id": 1, "tags": []any{"x"}},
			rec: func() *invariantDeps {
				return &invariantDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, execErr
					},
				}
			},
		},
		{
			// The core rejects a cursor at decode time (another operation's,
			// or an unparseable one): a closure failure, not a rejection.
			name: "recall_poster_list/cursor-error",
			tool: posterListToolName,
			args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
						return nil, &core.CursorError{Kind: core.CursorErrMalformed, Msg: "cursor: issued by a different operation", Err: core.ErrCursorOperation}
					},
				}
			},
		},
		{
			name: "recall_poster_list/list-fails",
			tool: posterListToolName,
			args: map[string]any{},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
						return nil, execErr
					},
				}
			},
		},
		{
			name: "recall_poster_lookup/lookup-fails",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, execErr
					},
				}
			},
		},
		{
			// The core's own rejection of a name empty after
			// normalization: raised inside the closure, so a closure failure.
			name: "recall_poster_lookup/name-empty-after-normalization",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupBlankName},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, nameEmptyErr
					},
				}
			},
		},
		{
			name: "recall_poster_lookup/cursor-error",
			tool: posterLookupToolName,
			args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
						return nil, &core.CursorError{Kind: core.CursorErrMalformed, Msg: "cursor: issued by a different operation", Err: core.ErrCursorOperation}
					},
				}
			},
		},
		{
			// A well-formed ID that names no poster: the read's own result.
			name: "recall_poster_get/not-found",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterGet: func(_ context.Context, posterID string) (core.PosterRecord, error) {
						return core.PosterRecord{}, &core.PosterNotFoundError{ID: posterID}
					},
				}
			},
		},
		{
			// The core's caller gate refuses inside the closure.
			name: "recall_poster_conversations/caller-refused",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
						return nil, refusal
					},
				}
			},
		},
		{
			name: "recall_poster_conversations/cursor-error",
			tool: posterConversationsToolName,
			args: map[string]any{"cursor": "opaque"},
			rec: func() *invariantDeps {
				return &invariantDeps{
					posterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
						return nil, cursorErr
					},
				}
			},
		},
		{
			name: "recall_conversation_members/caller-refused",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef},
			rec: func() *invariantDeps {
				return &invariantDeps{
					conversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
						return nil, refusal
					},
				}
			},
		},
		{
			name: "recall_conversation_members/members-fail",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef},
			rec: func() *invariantDeps {
				return &invariantDeps{
					conversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
						return nil, execErr
					},
				}
			},
		},
		{
			name: "recall_topic_usage/plain-error",
			tool: topicUsageToolName,
			args: map[string]any{},
			rec: func() *invariantDeps {
				return &invariantDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, execErr
					},
				}
			},
		},
	}
	cases = append(cases, struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		name: "recall_topic_add/plain-error",
		tool: topicAddToolName,
		args: map[string]any{"key": "k", "values": []any{"v"}},
		rec: func() *invariantDeps {
			return &invariantDeps{
				topicAdd: func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
					return core.TopicAddResult{}, execErr
				},
			}
		},
	})
	cases = append(cases, struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		name: "recall_topic_remove/plain-error",
		tool: topicRemoveToolName,
		args: map[string]any{"key": "k", "values": []any{"v"}},
		rec: func() *invariantDeps {
			return &invariantDeps{
				topicRemove: func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
					return core.TopicRemoveResult{}, execErr
				},
			}
		},
	}, struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		name: "recall_topic_delete/plain-error",
		tool: topicDeleteToolName,
		args: map[string]any{"key": "k"},
		rec: func() *invariantDeps {
			return &invariantDeps{
				topicDelete: func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
					return core.TopicDeleteResult{State: core.TopicStateAbsent}, execErr
				},
			}
		},
	}, struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		name: "recall_topic_alias_add/plain-error",
		tool: topicAliasAddToolName,
		args: map[string]any{"key": "k", "aliases": []any{"a"}},
		rec: func() *invariantDeps {
			return &invariantDeps{
				topicAliasAdd: func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
					return core.TopicAliasAddResult{}, execErr
				},
			}
		},
	}, struct {
		name string
		tool string
		args map[string]any
		rec  func() *invariantDeps
	}{
		name: "recall_topic_alias_remove/plain-error",
		tool: topicAliasRemoveToolName,
		args: map[string]any{"key": "k", "aliases": []any{"a"}},
		rec: func() *invariantDeps {
			return &invariantDeps{
				topicAliasRemove: func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
					return core.TopicAliasRemoveResult{}, execErr
				},
			}
		},
	})
	// Every Topic refusal the closure can return is an execution failure
	// of the tool, not a rejection of any class.
	for name, refusal := range map[string]error{
		"database-unavailable": core.ErrTopicDatabaseUnavailable,
		"identity-required":    core.ErrTopicCallerIdentityRequired,
		"admin-required":       core.ErrTopicAdminCallerRequired,
		"owner-required":       core.ErrTopicOwnerRequired,
		"owner-malformed":      core.ErrTopicOwnerMalformed,
	} {
		cases = append(cases, struct {
			name string
			tool string
			args map[string]any
			rec  func() *invariantDeps
		}{
			name: "recall_topic_usage/" + name,
			tool: topicUsageToolName,
			args: map[string]any{"owner": mcpTestPosterID},
			rec: func() *invariantDeps {
				return &invariantDeps{
					topicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
						return core.TopicUsageResult{}, refusal
					},
				}
			},
		})
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			rec := tc.rec()
			session := newInvariantSession(t, rec)
			res, err := callToolRaw(t, session, tc.tool, tc.args)
			assertInvariants(t, tc.tool, res, err, true)
			// Zero rows of ANY class: an execution failure is not a
			// rejection of any kind.
			if len(rec.rejections) != 0 {
				t.Fatalf("%s execution failure recorded %d rejection row(s), want 0 of any class: %+v",
					tc.tool, len(rec.rejections), rec.rejections)
			}
			// A counted tool's failure must come from the closure, not the
			// handler.
			if n, counted := rec.countedCalls(tc.tool); counted && n != 1 {
				t.Fatalf("%s execution failure invoked its closure %d time(s); want 1", tc.tool, n)
			}
		})
	}
}

// TestHandlerInvariants_Success covers the success path for each registered
// tool with valid arguments driven to completion. This assertion is
// NORMATIVE: the SDK's multi-round-trip machinery — the only place an
// InputRequest or a mid-round-trip Go error could arise — lives on the
// success path, so a rejection-only guard passes vacuously. Invariants: nil
// Go error, IsError=false, no InputRequests, and zero rows of ANY class.
func TestHandlerInvariants_Success(t *testing.T) {
	cases := []struct {
		name string
		tool string
		args map[string]any
	}{
		{name: "recall_fetch/ids", tool: fetchToolName, args: map[string]any{"ids": []int64{1}}},
		{
			name: "recall_query/browse",
			tool: queryToolName,
			args: map[string]any{"mode": "browse", "intent": "list newest items"},
		},
		{
			name: "recall_annotate/tag",
			tool: annotateToolName,
			args: map[string]any{"item_id": 1, "tags": []any{"x"}},
		},
		{
			name: "recall_status/empty",
			tool: statusToolName,
			args: map[string]any{},
		},
		{
			name: "recall_poster_list/defaults",
			tool: posterListToolName,
			args: map[string]any{},
		},
		{
			name: "recall_poster_get/well-formed-id",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
		},
		{
			name: "recall_poster_lookup/name",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName},
		},
		{
			name: "recall_poster_conversations/poster-id",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
		},
		{
			name: "recall_conversation_members/conversation",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef},
		},
		{
			name: "recall_topic_usage/empty",
			tool: topicUsageToolName,
			args: map[string]any{},
		},
		{
			name: "recall_topic_add/key-and-values",
			tool: topicAddToolName,
			args: map[string]any{"key": "k", "values": []any{"v"}},
		},
		{
			name: "recall_topic_remove/key-and-values",
			tool: topicRemoveToolName,
			args: map[string]any{"key": "k", "values": []any{"v"}},
		},
		{
			name: "recall_topic_delete/key",
			tool: topicDeleteToolName,
			args: map[string]any{"key": "k"},
		},
		{
			name: "recall_topic_alias_add/key-and-aliases",
			tool: topicAliasAddToolName,
			args: map[string]any{"key": "k", "aliases": []any{"a"}},
		},
		{
			name: "recall_topic_alias_remove/key-and-aliases",
			tool: topicAliasRemoveToolName,
			args: map[string]any{"key": "k", "aliases": []any{"a"}},
		},
		{
			name: "recall_topic_get/key",
			tool: topicGetToolName,
			args: map[string]any{"key": "k", "k": 5},
		},
		{
			name: "recall_topic_list/empty",
			tool: topicListToolName,
			args: map[string]any{},
		},
		{
			name: "recall_topic_owners/empty",
			tool: topicOwnersToolName,
			args: map[string]any{},
		},
		{
			name: "recall_topic_search/text-key-mode",
			tool: topicSearchToolName,
			args: map[string]any{"text": "t", "key": "k", "mode": "lexical"},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			rec := &invariantDeps{}
			session := newInvariantSession(t, rec)
			res, err := callToolRaw(t, session, tc.tool, tc.args)
			assertInvariants(t, tc.tool, res, err, false)
			if len(rec.rejections) != 0 {
				t.Fatalf("%s success recorded %d rejection row(s), want 0 of any class: %+v",
					tc.tool, len(rec.rejections), rec.rejections)
			}
			if n, counted := rec.countedCalls(tc.tool); counted && n != 1 {
				t.Fatalf("%s success invoked its closure %d time(s); want 1", tc.tool, n)
			}
		})
	}
}
