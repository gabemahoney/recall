package mcp

// Per-request panic containment on the MCP surface: the
// recoverToolPanics and recoverRecorderPanics guards in recover.go and the
// diagnostics entry both write through logPanic.
//
// Scope:
//
//   - recoverToolPanics, called directly. A panicking handler (string,
//     error, runtime-error and nil panic values) is answered with the
//     generic internal-error tool result and a nil Go error (
//     invariant (1)). The panic value and stack reach only the diagnostics
//     writer, as exactly one Write. A nil writer is safe. A handler that
//     does not panic has its result and error passed through untouched.
//   - recoverRecorderPanics, called directly. A nil recorder stays nil
//     (NOT INSTALLED). A quiet recorder receives its arguments
//     unchanged. A panicking recorder is swallowed and logged once.
//   - The recorder guard's wiring through the REAL server (NewInProcess).
//     A recorder that panics at the schema or handler hook site leaves the
//     caller's rejection response exactly as it is with a quiet recorder,
//     and the session keeps serving.
//   - The tool guard around the Topic usage tool (a panicking Topic
//     closure through the real server; the diagnostics entry holds none
//     of the call's argument text) and around the poster tools (the record reads and
//     the membership reads) through the REAL server. A panicking poster
//     closure is answered with the generic
//     internal-error tool result under that tool's name, and the same
//     session keeps serving the next call.
//
// Every case here fails rather than crashing the test binary when a guard
// breaks. The direct calls run the guard on the test goroutine under
// callContained, which catches any panic that escapes it. In the wiring
// case the tool guard catches an escaped recorder panic, which changes the
// response the case compares.
//
// The poster-closure case is the exception: it runs the panic on the SDK's
// per-request goroutine, so if the guard were missing the test binary would
// crash rather than fail. That still fails the run loudly; it is kept
// in-process because it is the only check that the poster tools are
// registered behind the guard with their own names.
//
// Out of scope: the dispatch middleware's recorder site, and the guard on
// the original tools' registrations. Both run on the SDK's own per-request
// goroutine, where a missing guard kills the process, so
// cmd/recall/serve_panic_recovery_test.go pins them out of process.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// injectedPanic is the value the string-valued cases panic with.
const injectedPanic = "injected panic"

// panicSiteFrame is how raisePanic appears in a goroutine stack. The logged
// entry must contain it: it shows the stack was taken while the panicking
// frames were still live.
const panicSiteFrame = "mcp.raisePanic("

// raisePanic runs explode, which panics. Every injected panic goes through
// this named frame so the logged stack can be checked for the panic site.
func raisePanic(explode func()) { explode() }

// recoveredValue runs explode and returns the value it panics with. The
// expected log text is derived from it, not written as a literal.
func recoveredValue(explode func()) (v any) {
	defer func() { v = recover() }()
	explode()
	return nil
}

// callContained runs f and reports a panic that escaped it, so a guard that
// fails to recover fails the test instead of killing the test binary.
func callContained(f func()) (escaped any, didPanic bool) {
	defer func() {
		if v := recover(); v != nil {
			escaped, didPanic = v, true
		}
	}()
	f()
	return nil, false
}

// diagWrites is a race-safe diagnostics writer that keeps each Write call
// as a separate entry, so a test can assert that one recovered panic is
// exactly one Write.
type diagWrites struct {
	mu     sync.Mutex
	writes []string
}

func (d *diagWrites) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.writes = append(d.writes, string(p))
	return len(p), nil
}

func (d *diagWrites) entries() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.writes...)
}

// assertOnePanicEntry asserts diag holds exactly one Write, whose first
// line names every string in site and which carries the panic value and a
// stack reaching the panic site.
func assertOnePanicEntry(t *testing.T, diag *diagWrites, value string, site ...string) {
	t.Helper()
	got := diag.entries()
	if len(got) != 1 {
		t.Fatalf("diagnostics got %d writes, want exactly 1 entry: %q", len(got), got)
	}
	entry := got[0]
	header, _, _ := strings.Cut(entry, "\n")
	for _, s := range site {
		if !strings.Contains(header, s) {
			t.Errorf("entry header %q does not name %q", header, s)
		}
	}
	if !strings.Contains(entry, value) {
		t.Errorf("entry does not carry the panic value %q:\n%s", value, entry)
	}
	if !strings.Contains(entry, panicSiteFrame) {
		t.Errorf("entry stack does not reach the panic site %q:\n%s", panicSiteFrame, entry)
	}
}

// TestRecoverToolPanics_PanicAnsweredWithGenericToolError pins the handler
// guard. A panic is answered with the internal-error tool result and a nil
// Go error. The panic value and stack never reach the caller. They go to
// diagnostics as one entry, and a nil writer drops the entry safely.
func TestRecoverToolPanics_PanicAnsweredWithGenericToolError(t *testing.T) {
	cases := []struct {
		name    string
		explode func()
		nilDiag bool
	}{
		{name: "string value", explode: func() { panic(injectedPanic) }},
		{name: "error value", explode: func() { panic(errors.New(injectedPanic)) }},
		{name: "runtime error", explode: func() {
			var m map[string]int
			m["panic-key"]++
		}},
		// Since Go 1.21 recover returns *runtime.PanicNilError for panic(nil),
		// so a nil-valued panic must not slip past the guard as "no panic".
		{name: "nil value", explode: func() { panic(nil) }},
		{name: "nil diagnostics writer", explode: func() { panic(injectedPanic) }, nilDiag: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value := fmt.Sprint(recoveredValue(tc.explode))
			diag := &diagWrites{}
			var w io.Writer = diag
			if tc.nilDiag {
				w = nil
			}
			h := recoverToolPanics(queryToolName, w, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				raisePanic(tc.explode)
				return nil, nil
			})

			var res *sdk.CallToolResult
			var err error
			if v, ok := callContained(func() { res, err = h(context.Background(), &sdk.CallToolRequest{}) }); ok {
				t.Fatalf("panic escaped recoverToolPanics: %v", v)
			}
			if err != nil {
				t.Fatalf("recovered panic returned a Go error %v; handler invariant (1) requires a nil Go error", err)
			}
			if res == nil || !res.IsError {
				t.Fatalf("recovered panic: got %+v, want an IsError tool result", res)
			}
			if got, want := textOfResult(res), queryToolName+": "+internalErrorText; got != want {
				t.Errorf("client text = %q, want %q", got, want)
			}
			wire, merr := json.Marshal(res)
			if merr != nil {
				t.Fatalf("marshal result: %v", merr)
			}
			for _, leak := range []string{value, panicSiteFrame, "goroutine "} {
				if strings.Contains(string(wire), leak) {
					t.Errorf("client result leaks %q: %s", leak, wire)
				}
			}

			if tc.nilDiag {
				return
			}
			assertOnePanicEntry(t, diag, value, queryToolName)
		})
	}
}

// TestRecoverToolPanics_NonPanickingHandlerUntouched pins that the guard is
// transparent when nothing panics: the exact result and error values the
// handler returned come back, and nothing is logged.
func TestRecoverToolPanics_NonPanickingHandlerUntouched(t *testing.T) {
	cases := []struct {
		name string
		res  *sdk.CallToolResult
		err  error
	}{
		{name: "result", res: toolError("sentinel result")},
		{name: "go error", err: errors.New("sentinel error")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			diag := &diagWrites{}
			h := recoverToolPanics(queryToolName, diag, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return tc.res, tc.err
			})
			res, err := h(context.Background(), &sdk.CallToolRequest{})
			if res != tc.res || err != tc.err {
				t.Fatalf("guard returned (%p, %v), want the handler's exact (%p, %v)", res, err, tc.res, tc.err)
			}
			if got := diag.entries(); len(got) != 0 {
				t.Fatalf("non-panicking handler wrote diagnostics: %q", got)
			}
		})
	}
}

// TestRecoverRecorderPanics_NilAndQuietRecorderUnchanged pins the
// recorder guard's transparent paths: a nil recorder stays nil, so logging
// off is still NOT INSTALLED, and a quiet recorder receives exactly the
// arguments it was called with, once, with nothing logged.
func TestRecoverRecorderPanics_NilAndQuietRecorderUnchanged(t *testing.T) {
	if got := recoverRecorderPanics(nil, &diagWrites{}); got != nil {
		t.Fatal("recoverRecorderPanics(nil) returned a non-nil recorder; nil must stay nil")
	}

	diag := &diagWrites{}
	var calls []rejectionRecord
	record := recoverRecorderPanics(func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
		calls = append(calls, rejectionRecord{class: class, attempted: attempted, rawArgs: rawArgs, errText: errText})
	}, diag)
	want := rejectionRecord{class: core.RejectionMCPSchema, attempted: queryToolName, rawArgs: json.RawMessage(`{"txet":"x"}`), errText: "invalid arguments"}
	record(want.class, want.attempted, want.rawArgs, want.errText)

	if len(calls) != 1 {
		t.Fatalf("wrapped recorder ran %d times, want 1", len(calls))
	}
	got := calls[0]
	if got.class != want.class || got.attempted != want.attempted || !bytesEqual(got.rawArgs, want.rawArgs) || got.errText != want.errText {
		t.Errorf("wrapped recorder got %+v, want %+v", got, want)
	}
	if entries := diag.entries(); len(entries) != 0 {
		t.Errorf("quiet recorder wrote diagnostics: %q", entries)
	}
}

// TestRecoverRecorderPanics_PanicSwallowedAndLoggedOnce pins that a
// recording panic is swallowed like any other recording failure
// and logged once, naming the class and attempted tool. A nil writer is
// safe.
func TestRecoverRecorderPanics_PanicSwallowedAndLoggedOnce(t *testing.T) {
	const attempted = "recall_hallucinated"
	for _, nilDiag := range []bool{false, true} {
		t.Run(fmt.Sprintf("nil diagnostics writer=%v", nilDiag), func(t *testing.T) {
			diag := &diagWrites{}
			var w io.Writer = diag
			if nilDiag {
				w = nil
			}
			record := recoverRecorderPanics(func(core.RejectionClass, string, json.RawMessage, string) {
				raisePanic(func() { panic(injectedPanic) })
			}, w)

			if v, ok := callContained(func() {
				record(core.RejectionMCPDispatch, attempted, json.RawMessage(`{}`), "unknown tool")
			}); ok {
				t.Fatalf("panic escaped recoverRecorderPanics: %v", v)
			}
			if nilDiag {
				return
			}
			assertOnePanicEntry(t, diag, injectedPanic, string(core.RejectionMCPDispatch), attempted)
		})
	}
}

// TestRecorderPanicLeavesRejectionResponseUnchanged drives the recorder
// guard through the real server. A recorder that panics at the schema or
// handler hook site must leave the caller's rejection response exactly as
// it is with a quiet recorder. That means no internal-error substitution,
// one entry naming the class, and a session that keeps serving. If the
// guard were not wired to the hook sites, the tool guard would catch the
// panic instead and the response would change.
func TestRecorderPanicLeavesRejectionResponseUnchanged(t *testing.T) {
	cases := []struct {
		name  string
		args  map[string]any
		class core.RejectionClass
	}{
		{
			name:  "schema rejection",
			args:  map[string]any{"txet": "deploy rollback", "intent": "find deploy rollback discussion"},
			class: core.RejectionMCPSchema,
		},
		{
			name:  "handler rejection",
			args:  map[string]any{"text": "deploy rollback"},
			class: core.RejectionMCPHandler,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			quiet, _ := newEnforcementSessionRecording(t)
			want, err := callToolRaw(t, quiet, queryToolName, tc.args)
			if err != nil || !want.IsError {
				t.Fatalf("baseline %s: got (%+v, %v), want an IsError rejection", tc.name, want, err)
			}

			diag := &diagWrites{}
			deps := (&enforcementDeps{}).baseDeps()
			deps.Diagnostics = diag
			deps.RecordRejection = func(core.RejectionClass, string, json.RawMessage, string) {
				raisePanic(func() { panic(injectedPanic) })
			}
			session := newSessionFromDeps(t, deps)

			got, err := callToolRaw(t, session, queryToolName, tc.args)
			assertInvariants(t, queryToolName, got, err, true)
			if g, w := textOfResult(got), textOfResult(want); g != w {
				t.Errorf("rejection text with a panicking recorder = %q, want the quiet-recorder text %q", g, w)
			}
			assertOnePanicEntry(t, diag, injectedPanic, string(tc.class), queryToolName)

			res, err := callToolRaw(t, session, queryToolName, map[string]any{"mode": "browse", "intent": "list newest items"})
			assertInvariants(t, queryToolName, res, err, false)
		})
	}
}

// TestPosterClosurePanicAnsweredAndSessionKeepsServing pins the tool guard
// on every poster tool through the real server. The first call's closure
// panics: the caller gets the internal-error tool result under that tool's
// name (nil Go error, IsError), diagnostics get one entry naming the tool,
// and a second call on the same session, whose closure returns normally,
// succeeds.
func TestPosterClosurePanicAnsweredAndSessionKeepsServing(t *testing.T) {
	cases := []struct {
		name string
		tool string
		args map[string]any
		arm  func(rec *enforcementDeps, explode func())
	}{
		{
			name: "fetch", tool: fetchToolName, args: map[string]any{"ids": []int64{1}},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.fetch = func(context.Context, core.FetchRequest) (*core.FetchResponse, error) {
					if rec.fetchCalls == 1 {
						raisePanic(explode)
					}
					return &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}, nil
				}
			},
		},
		{
			name: "poster list",
			tool: posterListToolName,
			args: map[string]any{},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.posterList = func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
					if rec.posterListCalls == 1 {
						raisePanic(explode)
					}
					return &core.PosterPage{Results: []core.PosterRecord{}}, nil
				}
			},
		},
		{
			name: "poster get",
			tool: posterGetToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.posterGet = func(_ context.Context, posterID string) (core.PosterRecord, error) {
					if rec.posterGetCalls == 1 {
						raisePanic(explode)
					}
					return core.PosterRecord{ID: posterID}, nil
				}
			},
		},
		{
			name: "poster lookup",
			tool: posterLookupToolName,
			args: map[string]any{"name": mcpTestLookupName},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.posterLookup = func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
					if rec.posterLookupCalls == 1 {
						raisePanic(explode)
					}
					return &core.PosterLookupPage{Results: []core.PosterLookupCandidate{}}, nil
				}
			},
		},
		{
			name: "poster conversations",
			tool: posterConversationsToolName,
			args: map[string]any{"poster_id": mcpTestPosterID},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.posterConversations = func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
					if rec.posterConversationsCalls == 1 {
						raisePanic(explode)
					}
					return &core.PosterConversationsPage{Results: []core.PosterConversation{}}, nil
				}
			},
		},
		{
			name: "conversation members",
			tool: conversationMembersToolName,
			args: map[string]any{"conversation": mcpTestConversationRef},
			arm: func(rec *enforcementDeps, explode func()) {
				rec.conversationMembers = func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
					if rec.conversationMembersCalls == 1 {
						raisePanic(explode)
					}
					return &core.ConversationMembersPage{Results: []core.ConversationMember{}}, nil
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			explode := func() { panic(injectedPanic) }
			rec := &enforcementDeps{}
			tc.arm(rec, explode)
			diag := &diagWrites{}
			deps := rec.baseDeps()
			deps.Diagnostics = diag
			session := newSessionFromDeps(t, deps)

			got, err := callToolRaw(t, session, tc.tool, tc.args)
			assertInvariants(t, tc.tool, got, err, true)
			if g, w := textOfResult(got), tc.tool+": "+internalErrorText; g != w {
				t.Errorf("client text = %q, want %q", g, w)
			}
			assertOnePanicEntry(t, diag, injectedPanic, tc.tool)

			res, err := callToolRaw(t, session, tc.tool, tc.args)
			assertInvariants(t, tc.tool, res, err, false)
		})
	}
}

// TestTopicClosurePanicAnsweredWithoutArgumentText pins the tool guard on
// recall_topic_usage through the real server: a panicking Topic closure is
// answered with the generic internal-error tool result under the tool's
// name, the same session keeps serving, and the diagnostics entry (one
// Write naming the tool) holds none of the call's argument text.
// The owner and intent are distinctive and made at run time, so no fixed
// literal can agree with them by accident.
func TestTopicClosurePanicAnsweredWithoutArgumentText(t *testing.T) {
	owner := fmt.Sprintf("work:U%d", time.Now().UnixNano())
	intent := fmt.Sprintf("intent-%d", time.Now().UnixNano())
	rec := &enforcementDeps{}
	rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
		if rec.topicUsageCalls == 1 {
			raisePanic(func() { panic(injectedPanic) })
		}
		return core.TopicUsageResult{}, nil
	}
	diag := &diagWrites{}
	deps := rec.baseDeps()
	deps.Diagnostics = diag
	session := newSessionFromDeps(t, deps)
	args := map[string]any{"owner": owner, "intent": intent}

	got, err := callToolRaw(t, session, topicUsageToolName, args)
	assertInvariants(t, topicUsageToolName, got, err, true)
	if g, w := textOfResult(got), topicUsageToolName+": "+internalErrorText; g != w {
		t.Errorf("client text = %q, want %q", g, w)
	}
	assertOnePanicEntry(t, diag, injectedPanic, topicUsageToolName)
	for _, entry := range diag.entries() {
		for _, text := range []string{owner, intent} {
			if strings.Contains(entry, text) {
				t.Errorf("diagnostics entry holds argument text %q:\n%s", text, entry)
			}
		}
	}

	res, err := callToolRaw(t, session, topicUsageToolName, args)
	assertInvariants(t, topicUsageToolName, res, err, false)
}

// TestTopicAddClosurePanicAnsweredWithoutArgumentText: a panic in the add
// closure is answered with the fixed internal-error text and recorded in
// diagnostics without the key or a value, and the next call is served.
func TestTopicAddClosurePanicAnsweredWithoutArgumentText(t *testing.T) {
	key := fmt.Sprintf("key-%d", time.Now().UnixNano())
	value := fmt.Sprintf("value-%d", time.Now().UnixNano())
	rec := &enforcementDeps{}
	rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
		if rec.topicAddCalls == 1 {
			raisePanic(func() { panic(injectedPanic) })
		}
		return core.TopicAddResult{}, nil
	}
	diag := &diagWrites{}
	deps := rec.baseDeps()
	deps.Diagnostics = diag
	session := newSessionFromDeps(t, deps)
	args := map[string]any{"key": key, "values": []any{value}}

	got, err := callToolRaw(t, session, topicAddToolName, args)
	assertInvariants(t, topicAddToolName, got, err, true)
	if g, w := textOfResult(got), topicAddToolName+": "+internalErrorText; g != w {
		t.Errorf("client text = %q, want %q", g, w)
	}
	assertOnePanicEntry(t, diag, injectedPanic, topicAddToolName)
	for _, entry := range diag.entries() {
		for _, text := range []string{key, value} {
			if strings.Contains(entry, text) {
				t.Errorf("diagnostics entry holds argument text %q:\n%s", text, entry)
			}
		}
	}

	res, err := callToolRaw(t, session, topicAddToolName, args)
	assertInvariants(t, topicAddToolName, res, err, false)
}

// TestTopicRemoveDeleteClosurePanicAnsweredWithoutArgumentText: a panic in the
// remove or delete closure is answered with the fixed internal-error text and
// recorded in diagnostics without the key, a value or the intent, and the next
// call is served.
func TestTopicRemoveDeleteClosurePanicAnsweredWithoutArgumentText(t *testing.T) {
	key := fmt.Sprintf("key-%d", time.Now().UnixNano())
	value := fmt.Sprintf("value-%d", time.Now().UnixNano())
	intent := fmt.Sprintf("intent-%d", time.Now().UnixNano())
	for _, tool := range []string{topicRemoveToolName, topicDeleteToolName} {
		t.Run(tool, func(t *testing.T) {
			rec := &enforcementDeps{}
			rec.topicRemove = func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
				if rec.topicRemoveCalls == 1 {
					raisePanic(func() { panic(injectedPanic) })
				}
				return core.TopicRemoveResult{}, nil
			}
			rec.topicDelete = func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
				if rec.topicDeleteCalls == 1 {
					raisePanic(func() { panic(injectedPanic) })
				}
				return core.TopicDeleteResult{State: core.TopicStateAbsent}, nil
			}
			diag := &diagWrites{}
			deps := rec.baseDeps()
			deps.Diagnostics = diag
			session := newSessionFromDeps(t, deps)
			args := map[string]any{"key": key, "intent": intent}
			if tool == topicRemoveToolName {
				args["values"] = []any{value}
			}

			got, err := callToolRaw(t, session, tool, args)
			assertInvariants(t, tool, got, err, true)
			if g, w := textOfResult(got), tool+": "+internalErrorText; g != w {
				t.Errorf("client text = %q, want %q", g, w)
			}
			assertOnePanicEntry(t, diag, injectedPanic, tool)
			for _, entry := range diag.entries() {
				for _, text := range []string{key, value, intent} {
					if strings.Contains(entry, text) {
						t.Errorf("diagnostics entry holds argument text %q:\n%s", text, entry)
					}
				}
			}

			res, err := callToolRaw(t, session, tool, args)
			assertInvariants(t, tool, res, err, false)
		})
	}
}

// TestTopicAliasClosurePanicAnsweredWithoutArgumentText: a panic in the alias
// add or remove closure is answered with the fixed internal-error text and
// recorded in diagnostics without the key, an alias or the intent, and the
// next call is served.
func TestTopicAliasClosurePanicAnsweredWithoutArgumentText(t *testing.T) {
	key := fmt.Sprintf("key-%d", time.Now().UnixNano())
	alias := fmt.Sprintf("alias-%d", time.Now().UnixNano())
	intent := fmt.Sprintf("intent-%d", time.Now().UnixNano())
	for _, tool := range []string{topicAliasAddToolName, topicAliasRemoveToolName} {
		t.Run(tool, func(t *testing.T) {
			rec := &enforcementDeps{}
			rec.topicAliasAdd = func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
				if rec.topicAliasAddCalls == 1 {
					raisePanic(func() { panic(injectedPanic) })
				}
				return core.TopicAliasAddResult{}, nil
			}
			rec.topicAliasRemove = func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
				if rec.topicAliasRemoveCalls == 1 {
					raisePanic(func() { panic(injectedPanic) })
				}
				return core.TopicAliasRemoveResult{}, nil
			}
			diag := &diagWrites{}
			deps := rec.baseDeps()
			deps.Diagnostics = diag
			session := newSessionFromDeps(t, deps)
			args := map[string]any{"key": key, "aliases": []any{alias}, "intent": intent}

			got, err := callToolRaw(t, session, tool, args)
			assertInvariants(t, tool, got, err, true)
			if g, w := textOfResult(got), tool+": "+internalErrorText; g != w {
				t.Errorf("client text = %q, want %q", g, w)
			}
			assertOnePanicEntry(t, diag, injectedPanic, tool)
			for _, entry := range diag.entries() {
				for _, text := range []string{key, alias, intent} {
					if strings.Contains(entry, text) {
						t.Errorf("diagnostics entry holds argument text %q:\n%s", text, entry)
					}
				}
			}

			res, err := callToolRaw(t, session, tool, args)
			assertInvariants(t, tool, res, err, false)
		})
	}
}

// TestTopicReadClosurePanicAnsweredWithoutArgumentText: a panic in the get,
// list or owners closure is answered with the fixed internal-error text and
// recorded in diagnostics without the cursor or intent, and the next call is
// served.
func TestTopicReadClosurePanicAnsweredWithoutArgumentText(t *testing.T) {
	for _, tool := range topicReadTools {
		t.Run(tool.name, func(t *testing.T) {
			cursor := fmt.Sprintf("cursor-%d", time.Now().UnixNano())
			intent := fmt.Sprintf("intent-%d", time.Now().UnixNano())
			rec := &enforcementDeps{}
			tool.panicOn(rec, func() { panic(injectedPanic) })
			diag := &diagWrites{}
			deps := rec.baseDeps()
			deps.Diagnostics = diag
			session := newSessionFromDeps(t, deps)
			args := map[string]any{"cursor": cursor, "intent": intent}

			got, err := callToolRaw(t, session, tool.name, args)
			assertInvariants(t, tool.name, got, err, true)
			if g, w := textOfResult(got), tool.name+": "+internalErrorText; g != w {
				t.Errorf("client text = %q, want %q", g, w)
			}
			assertOnePanicEntry(t, diag, injectedPanic, tool.name)
			for _, entry := range diag.entries() {
				for _, text := range []string{cursor, intent} {
					if strings.Contains(entry, text) {
						t.Errorf("diagnostics entry holds argument text %q:\n%s", text, entry)
					}
				}
			}

			res, err := callToolRaw(t, session, tool.name, args)
			assertInvariants(t, tool.name, res, err, false)
		})
	}
}

// newSessionFromDeps wires NewInProcess over deps through the real server
// and registers cleanup.
func newSessionFromDeps(t *testing.T, deps Deps) *InProcessSession {
	t.Helper()
	session, closeFn, err := NewInProcess(context.Background(), deps)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session
}
