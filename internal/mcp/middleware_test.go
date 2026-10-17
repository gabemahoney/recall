package mcp

// Dispatch-rejection middleware tests (SR-4.1 positive discrimination, SR-4.2
// observer-only identity, SR-13.3 name-only unknown-tool rows). This file pins
// three things about dispatchRejectionMiddleware and its wiring:
//
//   - SR-4.2 identity: on EVERY path (recording, registered-name no-row,
//     non-tools/call passthrough, nil-error success) the middleware returns the
//     EXACT result and error values it received from the wrapped handler —
//     asserted by pointer identity, not equality, so a future change that wraps
//     or substitutes either value fails here — and forwards the EXACT request,
//     its distinctive argument bytes unchanged, to the wrapped handler. This is
//     proven at the stub level by composing the middleware over a stub
//     sdk.MethodHandler returning distinguished values; the stub composition is
//     epic-sanctioned for the SR-4.2 identity test ONLY (the SR-8.3 no-mock rule
//     applies to acceptance tests, not this unit).
//
//   - SR-4.1 positive discrimination: a row is produced IFF the wrapped handler
//     returned a non-nil Go error AND the attempted name is NOT a member of the
//     canonical toolNames collection. A registered name with a Go error records
//     nothing (that registered-name-with-Go-error case cannot be produced
//     through a real server — the SR-4.3 invariant — so it is covered at stub
//     level).
//
//   - SR-13.3 name only: an unknown name records exactly one row carrying the
//     attempted name as given, NO argument bytes (the recorder receives empty
//     raw input; core's invocation-log builder stores that as {}, pinned end to
//     end by the acceptance tests), and error_text == the Go error message. This
//     holds for every argument shape (absent, null, {}, populated object, array,
//     scalar, large object) and for unusual names (mixed case, a mistyped
//     Topic-like name).
//
// The unknown-name row case ALSO runs through a real in-process server
// (NewInProcess → identical newSDKServer dispatch) to prove the name reaches the
// row as given and no argument text does, and the nil-recorder control shape is
// pinned to record nothing while surfacing the same Go error. Tool names come
// from the in-package constants/toolNames collection (plus this file's
// unknown-name constants) and class constants from internal/core.
//
// This file deliberately does NOT re-assert schema enforcement (enforcement_
// test.go) or toolset consistency (its own file); it consumes enforcement_
// test.go's capturing-recorder session helpers but never modifies them.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// Unknown tool names this file sends. None is a member of toolNames.
// mistypedTopicToolName stands for a bot mistyping a Topic tool name (the
// Topic tool is registered under another name, so this one is unknown);
// mixedCaseQueryToolName differs from a registered name
// only in letter case, so the exact-match membership check treats it as
// unknown and the row must keep the case as given.
const (
	hallucinatedToolName  = "recall_hallucinated"
	mistypedTopicToolName = "recall_topic_ad"
)

var mixedCaseQueryToolName = strings.ToUpper(queryToolName[:1]) + queryToolName[1:]

// dispatchArgSentinel is distinctive argument text this file sends on unknown
// names; an unknown-tool row must never carry it (SR-13.3).
const dispatchArgSentinel = "zq-dispatch-arg-sentinel-5a"

// distinctiveArgs is a populated argument object carrying the sentinel in both
// a key and a value.
const distinctiveArgs = `{"` + dispatchArgSentinel + `-key":"` + dispatchArgSentinel + `-value","intent":"q"}`

// assertNameOnlyDispatchRow checks one captured unknown-tool row: class
// mcp_dispatch, the attempted name exactly as given, empty raw input (no
// argument bytes at all, SR-13.3), and error text free of the sentinel.
func assertNameOnlyDispatchRow(t *testing.T, row rejectionRecord, attempted string) {
	t.Helper()
	if row.class != core.RejectionMCPDispatch {
		t.Errorf("row class = %q, want %q", row.class, core.RejectionMCPDispatch)
	}
	if row.attempted != attempted {
		t.Errorf("row attempted name = %q, want %q exactly as given", row.attempted, attempted)
	}
	if len(row.rawArgs) != 0 {
		t.Errorf("row rawArgs = %q (%d bytes), want empty: an unknown-tool row records no argument bytes",
			row.rawArgs, len(row.rawArgs))
	}
	if strings.Contains(row.errText, dispatchArgSentinel) {
		t.Errorf("row errText = %q carries submitted argument text", row.errText)
	}
}

// stubResult is a distinguished, non-nil result the stub MethodHandler returns
// so identity assertions can compare the pointer the middleware returns against
// the exact pointer the wrapped handler produced. Result cannot be implemented
// outside the SDK (isResult is unexported), so a *sdk.CallToolResult stands in
// for the "some distinguished result value" the middleware must pass through
// untouched.
func newStubResult() *sdk.CallToolResult {
	return &sdk.CallToolResult{}
}

// rawArgsRequest builds a tools/call ServerRequest carrying a *CallToolParamsRaw
// with the given name and verbatim raw arguments — the exact params shape the
// middleware type-asserts and reads (Name, Arguments) before dispatch. A nil
// Session is fine: the middleware never touches the session.
func rawArgsRequest(name string, rawArgs json.RawMessage) sdk.Request {
	return &sdk.ServerRequest[*sdk.CallToolParamsRaw]{
		Params: &sdk.CallToolParamsRaw{
			Name:      name,
			Arguments: rawArgs,
		},
	}
}

// stubMiddlewareCall composes dispatchRejectionMiddleware over a stub
// MethodHandler that returns (wantRes, wantErr) for the given method/request,
// invokes it, and returns the recorder plus the values the middleware returned.
// The stub's returns are the distinguished values the identity assertions pin.
func stubMiddlewareCall(
	method string,
	req sdk.Request,
	wantRes sdk.Result,
	wantErr error,
) (rec *captureRecorder, gotRes sdk.Result, gotErr error) {
	rec = &captureRecorder{}
	stub := func(context.Context, string, sdk.Request) (sdk.Result, error) {
		return wantRes, wantErr
	}
	mw := dispatchRejectionMiddleware(rec.record)
	gotRes, gotErr = mw(stub)(context.Background(), method, req)
	return rec, gotRes, gotErr
}

// captureRecorder is a minimal RejectionRecorderFunc sink for the stub-level
// tests: it appends the full row so a test can assert exactly-one/zero rows and
// the captured field values. The through-the-real-server tests instead use
// enforcement_test.go's newEnforcementSessionRecording capture (SR-9.4).
type captureRecorder struct {
	rows []rejectionRecord
}

func (c *captureRecorder) record(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
	c.rows = append(c.rows, rejectionRecord{
		class:     class,
		attempted: attempted,
		rawArgs:   rawArgs,
		errText:   errText,
	})
}

// TestMiddlewareObserverIdentity pins SR-4.2: on every path the middleware
// returns the EXACT result and error values the wrapped handler produced.
// Identity (pointer / errors.Is-on-the-same-value) is asserted, not equality,
// so a future change that wraps or replaces either return value fails here.
// Each case also states whether a row is expected, so the identity pin and the
// side-effect classification are asserted together.
func TestMiddlewareObserverIdentity(t *testing.T) {
	wrappedErr := errors.New("distinguished wrapped-handler error")

	cases := []struct {
		name     string
		method   string
		toolName string // ignored for non-tools/call
		wantErr  error
		wantRows int
	}{
		{
			// Recording path: tools/call, unknown name, non-nil Go error =>
			// one row, and the SAME result+error still flow through.
			name:     "recording-path/unknown-name-error",
			method:   methodCallTool,
			toolName: "definitely_not_a_registered_tool",
			wantErr:  wrappedErr,
			wantRows: 1,
		},
		{
			// Registered-name no-row path: tools/call, REGISTERED name, non-nil
			// Go error => zero rows (positive discrimination), identity held.
			name:     "registered-name/no-row-error",
			method:   methodCallTool,
			toolName: queryToolName,
			wantErr:  wrappedErr,
			wantRows: 0,
		},
		{
			// Non-tools/call passthrough: method filtered out => zero
			// observation, identity held even with an unknown name + error.
			name:     "non-tools-call/passthrough/tools-list",
			method:   "tools/list",
			toolName: "definitely_not_a_registered_tool",
			wantErr:  wrappedErr,
			wantRows: 0,
		},
		{
			// A SECOND non-tools/call method, to prove the filter keys on the
			// method NOT being tools/call (not on a single literal): resources/list
			// with an unknown name + error is still zero observation, identity held.
			name:     "non-tools-call/passthrough/resources-list",
			method:   "resources/list",
			toolName: "definitely_not_a_registered_tool",
			wantErr:  wrappedErr,
			wantRows: 0,
		},
		{
			// Nil-error success path: tools/call, unknown name, but NIL error =>
			// zero rows (the row condition requires a non-nil error), identity
			// held on the nil error and the non-nil result.
			name:     "success/nil-error-unknown-name",
			method:   methodCallTool,
			toolName: "definitely_not_a_registered_tool",
			wantErr:  nil,
			wantRows: 0,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			wantRes := newStubResult()
			req := rawArgsRequest(tc.toolName, json.RawMessage(distinctiveArgs))

			// The stub records the request it was handed, so the forwarded
			// request can be checked against the one sent.
			var seenReq sdk.Request
			stub := func(_ context.Context, _ string, r sdk.Request) (sdk.Result, error) {
				seenReq = r
				return wantRes, tc.wantErr
			}
			rec := &captureRecorder{}
			gotRes, gotErr := dispatchRejectionMiddleware(rec.record)(stub)(context.Background(), tc.method, req)

			// Request identity: the wrapped handler gets the SAME request, and
			// its arguments are byte-identical to the distinctive text sent
			// (compared against a fresh copy, so an in-place edit fails too).
			if seenReq != req {
				t.Fatalf("forwarded request identity broken: wrapped handler got %p, want the sent %p", seenReq, req)
			}
			seenParams, ok := seenReq.GetParams().(*sdk.CallToolParamsRaw)
			if !ok {
				t.Fatalf("forwarded params type = %T, want *sdk.CallToolParamsRaw", seenReq.GetParams())
			}
			if !bytesEqual(seenParams.Arguments, json.RawMessage(distinctiveArgs)) {
				t.Errorf("forwarded arguments = %s, want byte-identical %s", seenParams.Arguments, distinctiveArgs)
			}
			if seenParams.Name != tc.toolName {
				t.Errorf("forwarded name = %q, want %q", seenParams.Name, tc.toolName)
			}

			// Result identity: the SAME pointer, on every path.
			if gotRes != sdk.Result(wantRes) {
				t.Errorf("result identity broken: got %p, want the wrapped handler's %p",
					gotRes, wantRes)
			}
			// Error identity: the SAME error value (nil stays nil; a non-nil
			// value is returned unwrapped, so it is == the original).
			if gotErr != tc.wantErr {
				t.Errorf("error identity broken: got %v, want the wrapped handler's %v",
					gotErr, tc.wantErr)
			}
			if len(rec.rows) != tc.wantRows {
				t.Fatalf("recorder invoked %d times, want %d", len(rec.rows), tc.wantRows)
			}
		})
	}
}

// TestDispatchPositiveDiscrimination pins SR-4.1 at the stub level: the row
// condition keys on the attempted name being ABSENT from the canonical
// collection, NEVER on the presence of a Go error.
//
//   - non-nil Go error + REGISTERED name => zero rows (the registered-name-with-
//     Go-error case, which the SR-4.3 invariant prevents on a real server, so it
//     is proven here).
//   - non-nil Go error + unknown name => exactly one row carrying the attempted
//     name, no argument bytes (SR-13.3), class == RejectionMCPDispatch, and
//     error_text == the Go error's message.
func TestDispatchPositiveDiscrimination(t *testing.T) {
	wrappedErr := errors.New("SDK-internal machinery error")

	t.Run("registered-name-with-go-error/no-row", func(t *testing.T) {
		// Drive every registered name through the row condition with a non-nil
		// Go error: positive discrimination must suppress the row for each.
		for _, name := range toolNames {
			req := rawArgsRequest(name, json.RawMessage(`{"intent":"q"}`))
			rec, _, gotErr := stubMiddlewareCall(methodCallTool, req, newStubResult(), wrappedErr)
			if gotErr != wrappedErr {
				t.Errorf("%s: error identity broken: got %v, want %v", name, gotErr, wrappedErr)
			}
			if len(rec.rows) != 0 {
				t.Fatalf("registered name %q + Go error recorded %d rows; want 0 "+
					"(discrimination keys on name absence, never on the error)",
					name, len(rec.rows))
			}
		}
	})

	t.Run("unknown-name-with-go-error/one-row", func(t *testing.T) {
		req := rawArgsRequest(hallucinatedToolName, json.RawMessage(distinctiveArgs))

		rec, _, gotErr := stubMiddlewareCall(methodCallTool, req, newStubResult(), wrappedErr)

		if gotErr != wrappedErr {
			t.Fatalf("error identity broken: got %v, want %v", gotErr, wrappedErr)
		}
		if len(rec.rows) != 1 {
			t.Fatalf("unknown name + Go error recorded %d rows; want exactly 1", len(rec.rows))
		}
		row := rec.rows[0]
		assertNameOnlyDispatchRow(t, row, hallucinatedToolName)
		if row.errText != wrappedErr.Error() {
			t.Errorf("row errText = %q, want the Go error message %q", row.errText, wrappedErr.Error())
		}
	})
}

// largeDistinctiveArgs builds an argument object of about 64 KiB whose every
// key and value carries the sentinel, so a row that kept any slice of it is
// caught.
func largeDistinctiveArgs() json.RawMessage {
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; b.Len() < 64<<10; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"%s-k%d":"%s-v%d"`, dispatchArgSentinel, i, dispatchArgSentinel, i)
	}
	b.WriteByte('}')
	return json.RawMessage(b.String())
}

// TestDispatchUnknownNameArgumentShapes pins SR-13.3 over every argument shape
// a tools/call can carry on an unknown name: each records exactly one row with
// the name and the same empty raw input, never any of the submitted bytes.
// (Forwarding the arguments unchanged is pinned by
// TestMiddlewareObserverIdentity.)
func TestDispatchUnknownNameArgumentShapes(t *testing.T) {
	wrappedErr := errors.New("unknown tool dispatch error")

	cases := []struct {
		name string
		args json.RawMessage // nil = no arguments sent
	}{
		{name: "absent", args: nil},
		{name: "null", args: json.RawMessage(`null`)},
		{name: "empty-object", args: json.RawMessage(`{}`)},
		{name: "populated-object", args: json.RawMessage(distinctiveArgs)},
		{name: "array", args: json.RawMessage(`["` + dispatchArgSentinel + `",7,{"k":"` + dispatchArgSentinel + `"}]`)},
		{name: "scalar-string", args: json.RawMessage(`"` + dispatchArgSentinel + `"`)},
		{name: "scalar-number", args: json.RawMessage(`57005`)},
		{name: "large-object", args: largeDistinctiveArgs()},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			req := rawArgsRequest(mistypedTopicToolName, tc.args)

			rec, _, gotErr := stubMiddlewareCall(methodCallTool, req, newStubResult(), wrappedErr)

			if gotErr != wrappedErr {
				t.Fatalf("error identity broken: got %v, want %v", gotErr, wrappedErr)
			}
			if len(rec.rows) != 1 {
				t.Fatalf("unknown name with %s arguments recorded %d rows; want exactly 1", tc.name, len(rec.rows))
			}
			row := rec.rows[0]
			assertNameOnlyDispatchRow(t, row, mistypedTopicToolName)
			if row.errText != wrappedErr.Error() {
				t.Errorf("row errText = %q, want the Go error message %q", row.errText, wrappedErr.Error())
			}
		})
	}
}

// TestDispatchUnknownToolThroughRealServer drives the row case through the REAL
// in-process server (NewInProcess → identical newSDKServer dispatch), not a
// direct middleware invocation. For each unknown name — including unusual ones
// (a registered name in mixed case, a mistyped Topic-like name) — a call with
// distinctive arguments via session.CallTool must surface a Go error to the
// caller AND produce exactly one captured rejection row carrying the name
// exactly as given, no argument bytes (SR-13.3) and the server-side error
// text; a subsequent valid call must still succeed, proving the middleware is
// a pure observer that did not poison the session.
func TestDispatchUnknownToolThroughRealServer(t *testing.T) {
	cases := []struct {
		name      string
		attempted string
	}{
		{name: "hallucinated", attempted: hallucinatedToolName},
		{name: "mixed-case-registered-name", attempted: mixedCaseQueryToolName},
		{name: "mistyped-topic-name", attempted: mistypedTopicToolName},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if isRegisteredTool(tc.attempted) {
				t.Fatalf("precondition: %q is a registered tool name; the case needs an unknown one", tc.attempted)
			}
			session, rec := newEnforcementSessionRecording(t)
			ctx := context.Background()

			_, err := session.CallTool(ctx, &sdk.CallToolParams{
				Name:      tc.attempted,
				Arguments: json.RawMessage(distinctiveArgs),
			})
			if err == nil {
				t.Fatalf("unknown tool %q via CallTool: got nil error; want a Go error", tc.attempted)
			}

			if rec.rejectionCalls != 1 {
				t.Fatalf("unknown tool recorded %d rejection rows; want exactly 1", rec.rejectionCalls)
			}
			row := rec.rejections[0]
			assertNameOnlyDispatchRow(t, row, tc.attempted)
			// The recorded error text is the SERVER-side Go error the middleware
			// observed (err.Error() at the hook). The client surfaces that same
			// error with an outer "calling \"tools/call\":" transport prefix, so
			// the recorded text is the un-prefixed core of what the caller saw —
			// assert it is non-empty and contained in the caller-surfaced text.
			if row.errText == "" {
				t.Errorf("row errText is empty; want the server-observed Go error message")
			}
			if !strings.Contains(err.Error(), row.errText) {
				t.Errorf("row errText = %q; want it to be the core of the caller-surfaced error %q",
					row.errText, err.Error())
			}

			// A subsequent valid call must still succeed: the observer did not
			// corrupt the session. A no-text browse needs only intent (SR-5.2).
			res, verr := session.CallTool(ctx, &sdk.CallToolParams{
				Name:      queryToolName,
				Arguments: json.RawMessage(`{"mode":"browse","intent":"list newest items"}`),
			})
			if verr != nil {
				t.Fatalf("valid call after an unknown-tool rejection: transport error %v", verr)
			}
			if res.IsError {
				t.Fatalf("valid call after an unknown-tool rejection: IsError=true payload=%s", textOfResult(res))
			}
			if rec.rejectionCalls != 1 {
				t.Fatalf("valid call after rejection recorded an extra row: total=%d, want still 1", rec.rejectionCalls)
			}
		})
	}
}

// TestDispatchNilRecorderPin pins the SR-5.1 NOT-INSTALLED control: with a nil
// recorder (newEnforcementSession leaves RecordRejection nil, so the middleware
// is never registered), an unknown tool via the in-process session surfaces the
// SAME Go error to the caller but records NOTHING. The error text is asserted
// equal to the recorder-session error text so the "logging off" path is proven
// behaviorally identical on the caller-facing side to the recording path — only
// the side effect differs.
func TestDispatchNilRecorderPin(t *testing.T) {
	const attempted = "recall_hallucinated"
	ctx := context.Background()

	// Recording session first, to capture the reference error text.
	recSession, rec := newEnforcementSessionRecording(t)
	_, recErr := recSession.CallTool(ctx, &sdk.CallToolParams{
		Name:      attempted,
		Arguments: json.RawMessage(`{"intent":"q"}`),
	})
	if recErr == nil {
		t.Fatalf("recording session: unknown tool %q got nil error; want a Go error", attempted)
	}
	if rec.rejectionCalls != 1 {
		t.Fatalf("recording session recorded %d rows; want 1", rec.rejectionCalls)
	}

	// Nil-recorder control: same unknown tool, same Go error, nothing recorded.
	nilSession, nilRec := newEnforcementSession(t)
	_, nilErr := nilSession.CallTool(ctx, &sdk.CallToolParams{
		Name:      attempted,
		Arguments: json.RawMessage(`{"intent":"q"}`),
	})
	if nilErr == nil {
		t.Fatalf("nil-recorder session: unknown tool %q got nil error; want the same Go error", attempted)
	}
	if nilRec.rejectionCalls != 0 {
		t.Fatalf("nil-recorder session recorded %d rows; want 0 (middleware NOT installed)", nilRec.rejectionCalls)
	}
	if nilErr.Error() != recErr.Error() {
		t.Errorf("nil-recorder error text = %q; want it identical to the recorder-session text %q",
			nilErr.Error(), recErr.Error())
	}
}

// bytesEqual compares two json.RawMessage payloads byte-for-byte. The verbatim-
// bytes assertions require exact equality (the middleware must not reserialize
// or normalize), so a plain byte comparison — not JSON-semantic equality — is
// the correct check.
func bytesEqual(a, b json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestDispatchTopicToolRecordsNothing pins that the registered Topic tools
// are never an mcp_dispatch row: a Go error under a Topic name at the stub
// level records nothing with the error returned unchanged, and through the
// real in-process server a Topic call that succeeds or is refused by the
// closure records no row of any class.
func TestDispatchTopicToolRecordsNothing(t *testing.T) {
	for _, tool := range []string{topicUsageToolName, topicAddToolName, topicRemoveToolName, topicDeleteToolName, topicAliasAddToolName, topicAliasRemoveToolName, topicMergeToolName, topicGetToolName, topicListToolName, topicOwnersToolName, topicSearchToolName} {
		t.Run(tool+"/stub/go-error-under-the-topic-name", func(t *testing.T) {
			wrappedErr := errors.New("SDK-internal machinery error")
			req := rawArgsRequest(tool, json.RawMessage(distinctiveArgs))
			rec, _, gotErr := stubMiddlewareCall(methodCallTool, req, newStubResult(), wrappedErr)
			if gotErr != wrappedErr {
				t.Fatalf("error identity broken: got %v, want %v", gotErr, wrappedErr)
			}
			if len(rec.rows) != 0 {
				t.Fatalf("Topic tool name + Go error recorded %d rows; want 0: %+v", len(rec.rows), rec.rows)
			}
		})
	}

	for _, tool := range []string{topicUsageToolName, topicAddToolName, topicRemoveToolName, topicDeleteToolName, topicAliasAddToolName, topicAliasRemoveToolName, topicMergeToolName, topicGetToolName, topicListToolName, topicOwnersToolName, topicSearchToolName} {
		t.Run(tool+"/real-server/success-and-refusal", func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			ctx := context.Background()
			call := func() *sdk.CallToolResult {
				res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: tool, Arguments: json.RawMessage(`{}`)})
				if err != nil {
					t.Fatalf("Topic CallTool transport error: %v", err)
				}
				return res
			}
			if res := call(); res.IsError {
				t.Fatalf("success call: IsError=true payload=%s", textOfResult(res))
			}
			rec.topicUsage = func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
				return core.TopicUsageResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicAdd = func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
				return core.TopicAddResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicRemove = func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
				return core.TopicRemoveResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicDelete = func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
				return core.TopicDeleteResult{State: core.TopicStateAbsent}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicAliasAdd = func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
				return core.TopicAliasAddResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicAliasRemove = func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
				return core.TopicAliasRemoveResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicMerge = func(context.Context, core.TopicMergeRequest) (core.TopicMergeResult, error) {
				return core.TopicMergeResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicGet = func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
				return core.TopicGetResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicList = func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
				return core.TopicListResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicOwners = func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
				return core.TopicOwnersResult{}, core.ErrTopicCallerIdentityRequired
			}
			rec.topicSearch = func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
				return core.TopicSearchResult{}, core.ErrTopicCallerIdentityRequired
			}
			if res := call(); !res.IsError || textOfResult(res) != core.ErrTopicCallerIdentityRequired.Text() {
				t.Fatalf("refusal call: IsError=%v payload=%q; want the bare identity refusal", res.IsError, textOfResult(res))
			}
			if rec.rejectionCalls != 0 {
				t.Fatalf("Topic success and closure refusal recorded %d rows; want 0: %+v", rec.rejectionCalls, rec.rejections)
			}
		})
	}
}
