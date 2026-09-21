package mcp

// Dispatch-rejection middleware tests (SR-4.1 positive discrimination, SR-4.2
// observer-only identity). This file pins two things about
// dispatchRejectionMiddleware and its wiring:
//
//   - SR-4.2 identity: on EVERY path (recording, registered-name no-row,
//     non-tools/call passthrough, nil-error success) the middleware returns the
//     EXACT result and error values it received from the wrapped handler —
//     asserted by pointer identity, not equality, so a future change that wraps
//     or substitutes either value fails here. This is proven at the stub level
//     by composing the middleware over a stub sdk.MethodHandler returning
//     distinguished values; the stub composition is epic-sanctioned for the
//     SR-4.2 identity test ONLY (the SR-8.3 no-mock rule applies to acceptance
//     tests, not this unit).
//
//   - SR-4.1 positive discrimination: a row is produced IFF the wrapped handler
//     returned a non-nil Go error AND the attempted name is NOT a member of the
//     canonical toolNames collection. A registered name with a Go error records
//     nothing (that registered-name-with-Go-error case cannot be produced
//     through a real server — the SR-4.3 invariant — so it is covered at stub
//     level); an unknown name records exactly one row carrying the attempted
//     name, verbatim raw-argument bytes, and error_text == the Go error message.
//
// The unknown-name row case ALSO runs through a real in-process server
// (NewInProcess → identical newSDKServer dispatch) to prove the row is produced
// end to end, and the nil-recorder control shape is pinned to record nothing
// while surfacing the same Go error. Tool names come from the in-package
// constants/toolNames collection and class constants from internal/core — no
// string literals for either.
//
// This file deliberately does NOT re-assert schema enforcement (enforcement_
// test.go) or toolset consistency (its own file); it consumes enforcement_
// test.go's capturing-recorder session helpers but never modifies them.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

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
			name:     "non-tools-call/passthrough",
			method:   "tools/list",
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
			req := rawArgsRequest(tc.toolName, json.RawMessage(`{}`))

			rec, gotRes, gotErr := stubMiddlewareCall(tc.method, req, wantRes, tc.wantErr)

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

// TestMiddlewareMethodFilter pins that a non-tools/call method passes through
// the stub with ZERO recorder invocations and identical return values, even
// when the (irrelevant) name is unknown and the wrapped handler errors. This is
// the method filter in isolation: the middleware must not observe anything on a
// method it does not handle.
func TestMiddlewareMethodFilter(t *testing.T) {
	wantRes := newStubResult()
	wantErr := errors.New("error on a non-tools/call method")
	req := rawArgsRequest("definitely_not_a_registered_tool", json.RawMessage(`{"x":1}`))

	rec, gotRes, gotErr := stubMiddlewareCall("resources/list", req, wantRes, wantErr)

	if len(rec.rows) != 0 {
		t.Fatalf("recorder invoked %d times on a non-tools/call method; want 0", len(rec.rows))
	}
	if gotRes != sdk.Result(wantRes) {
		t.Errorf("result identity broken on method filter: got %p, want %p", gotRes, wantRes)
	}
	if !errors.Is(gotErr, wantErr) || gotErr != wantErr {
		t.Errorf("error identity broken on method filter: got %v, want %v", gotErr, wantErr)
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
//     name, the verbatim raw-argument bytes, class == RejectionMCPDispatch, and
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
		const attempted = "recall_hallucinated"
		rawArgs := json.RawMessage(`{"txet":"deploy rollback","intent":"q"}`)
		req := rawArgsRequest(attempted, rawArgs)

		rec, _, gotErr := stubMiddlewareCall(methodCallTool, req, newStubResult(), wrappedErr)

		if gotErr != wrappedErr {
			t.Fatalf("error identity broken: got %v, want %v", gotErr, wrappedErr)
		}
		if len(rec.rows) != 1 {
			t.Fatalf("unknown name + Go error recorded %d rows; want exactly 1", len(rec.rows))
		}
		row := rec.rows[0]
		if row.class != core.RejectionMCPDispatch {
			t.Errorf("row class = %q, want %q", row.class, core.RejectionMCPDispatch)
		}
		if row.attempted != attempted {
			t.Errorf("row attempted name = %q, want %q", row.attempted, attempted)
		}
		// Verbatim raw-argument bytes: the middleware passes params.Arguments
		// UNTOUCHED, so the captured bytes must equal the exact input bytes.
		if !bytesEqual(row.rawArgs, rawArgs) {
			t.Errorf("row rawArgs = %s, want verbatim %s", row.rawArgs, rawArgs)
		}
		if row.errText != wrappedErr.Error() {
			t.Errorf("row errText = %q, want the Go error message %q", row.errText, wrappedErr.Error())
		}
	})
}

// TestDispatchUnknownToolThroughRealServer drives the row case through the REAL
// in-process server (NewInProcess → identical newSDKServer dispatch), not a
// direct middleware invocation. An unknown tool name via session.CallTool must
// surface a Go error to the caller AND produce exactly one captured rejection
// row (name, verbatim args, error text); a subsequent valid call must still
// succeed, proving the middleware is a pure observer that did not poison the
// session.
func TestDispatchUnknownToolThroughRealServer(t *testing.T) {
	session, rec := newEnforcementSessionRecording(t)

	const attempted = "recall_hallucinated"
	ctx := context.Background()
	rawArgs := json.RawMessage(`{"intent":"q"}`)

	_, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      attempted,
		Arguments: json.RawMessage(rawArgs),
	})
	if err == nil {
		t.Fatalf("unknown tool %q via CallTool: got nil error; want a Go error", attempted)
	}

	if rec.rejectionCalls != 1 {
		t.Fatalf("unknown tool recorded %d rejection rows; want exactly 1", rec.rejectionCalls)
	}
	row := rec.rejections[0]
	if row.class != core.RejectionMCPDispatch {
		t.Errorf("row class = %q, want %q", row.class, core.RejectionMCPDispatch)
	}
	if row.attempted != attempted {
		t.Errorf("row attempted name = %q, want %q", row.attempted, attempted)
	}
	if !bytesEqual(row.rawArgs, rawArgs) {
		t.Errorf("row rawArgs = %s, want verbatim %s", row.rawArgs, rawArgs)
	}
	// The recorded error text is the SERVER-side Go error the middleware
	// observed (err.Error() at the hook). The client surfaces that same error
	// with an outer "calling \"tools/call\":" transport prefix, so the recorded
	// text is the un-prefixed core of what the caller saw — assert it is
	// non-empty and contained in the caller-surfaced text.
	if row.errText == "" {
		t.Errorf("row errText is empty; want the server-observed Go error message")
	}
	if !strings.Contains(err.Error(), row.errText) {
		t.Errorf("row errText = %q; want it to be the core of the caller-surfaced error %q",
			row.errText, err.Error())
	}

	// A subsequent valid call must still succeed: the observer did not corrupt
	// the session. A no-text browse needs only intent (SR-5.2).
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
