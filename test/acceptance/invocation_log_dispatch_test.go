package acceptance

// Unknown-tool DISPATCH row acceptance over Streamable HTTP (SR-8.3 core
// criterion; Epic t1.d9w.72 Task t2.d9w.72.ys subtask t3.d9w.72.ys.zq; the
// SR-13.3 unknown-name rule, Task t2.f43.k2.rk). This file proves the
// row-producing half of the SR-8.3 transparency claim on the resident MCP
// surface: a hallucinated (unregistered) tool name driven through the REAL
// `recall serve` dispatch chain writes EXACTLY ONE mcp_dispatch invocation_log
// row, holding the name as given and {} in place of the arguments, while
// presenting an unchanged client-visible JSON-RPC error.
//
// # Why two live production servers, and what each proves
//
// The recorder-bearing dispatch middleware is installed ONLY when logging is on
// (it rides the SR-7 RECALL_QUERY_LOG gate — see cmd/recall/serve.go and
// internal/mcp/server.go), so the row assertion has teeth only against a
// LOGGING-ON subprocess. The control is the SAME production `recall serve`
// binary with logging OFF (config.QueryLogOff): with a nil recorder the
// dispatch middleware is never registered, so no test-only assembly is needed
// to obtain the "row-writing absent" posture — it is the production off-switch.
// Both harnesses are startMCPServeEnv (the production serve binary); neither
// mocks the middleware chain.
//
//   - Logging-ON harness (TestInvocationLogDispatch_UnknownToolRecordsOneRow):
//     an unknown tool with DISTINCTIVE raw arguments through callToolRaw yields
//     exactly one invocation_log row whose class is mcp_dispatch, surface is
//     mcp, tool name is the attempted name as given, raw_input is exactly {}
//     whatever arguments were sent (SR-13.3 unknown-name rule: the row keeps
//     the name and no argument text), none of the sent argument text appears
//     in raw_input or error_text, and error_text equals the exact wire error
//     message the client saw (the jsonrpc.Error.Message — the resident stamps
//     err.Error() of the SDK's *jsonrpc.Error, whose Error() is its bare
//     Message with no wrapper prose). It runs twice: for unknownToolName and,
//     as the Epic's demo witness, for mistypedTopicToolName (a mistyped Topic
//     tool name called with arguments).
//
//   - Wire control comparison
//     (TestInvocationLogDispatch_ErrorObjectUnchangedWithLoggingOff): the
//     identical unknown-tool call at the logging-ON and a separate logging-OFF
//     server yields the SAME JSON-RPC error OBJECT — identical Code, Message,
//     and Data (exactly those three members, SR-8.3), each side unwrapped to
//     the bare *jsonrpc.Error via errors.As. The comparison is scoped to the
//     error object; HTTP status and SSE/JSON framing are excluded by
//     construction (we never compare them). Recording is a pure side effect:
//     turning logging on must not perturb the client-visible error.
//
//   - Logging-off run: the off harness's invocation_log carries ZERO rows after
//     the same call (the recorder-bearing middleware is absent).
//
// Comparison shape precedent: query_log_off_switch_test.go (two production
// serve harnesses, one ON and one OFF against distinct state dirs) and
// mcp_stdio_transparency_test.go (errors.As unwrap to *jsonrpc.Error, Code /
// Message / Data identity). unknownToolName is shared with
// mcp_stdio_transparency_test.go — a name that is NOT a registered recall tool
// and NOT a corpus literal. The stdio-bridge leg of the same {} row is
// TestMCPStdioDispatch_UnknownToolRowInResidentLog (mcp_stdio_dispatch_test.go);
// the recorder-level argument-shape table is in internal/mcp/middleware_test.go.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// mistypedTopicToolName is the Epic's demo name: a one-letter typo of a Topic
// tool name. No registered recall tool carries it, so a call lands as an
// mcp_dispatch rejection, and the row must keep this name exactly as given
// with {} for its arguments. It names nothing in the corpus fixture.
const mistypedTopicToolName = "recall_topic_ad"

// dispatchDistinctiveArgs is the raw argument map sent with the unknown-tool
// call. It carries members no registered recall tool takes (a nonsense key and
// a nested value) so any trace of THIS call's arguments in the row is
// unmistakable — the "no sent text" assertion has teeth only if the text is
// distinctive. The keys are not corpus literals; they name nothing in the
// fixture, so the SR-10.1 no-literals lint does not apply.
var dispatchDistinctiveArgs = map[string]any{
	"halllucinated_key": "d9w-72-ys-zq",
	"nested":            map[string]any{"n": float64(7)},
}

// dispatchEmptyRawInput is the raw_input every unknown-tool row stores: the
// middleware passes no argument bytes and core's invocation-log builder stores
// the empty input as {} (SR-13.3).
const dispatchEmptyRawInput = "{}"

// assertDispatchRowHoldsNoSentText fails if any text of the sent arguments
// appears in the row's raw_input or error_text. The fragments are the whole
// marshaled argument object, each top-level key, each top-level value's JSON
// encoding and each top-level string value as sent — taken from args itself,
// so no fragment is typed here. Nested members are covered by their parent's
// JSON encoding (a lone short key such as "n" would match unrelated prose).
func assertDispatchRowHoldsNoSentText(t *testing.T, label string, args map[string]any, rawInput, errorText string) {
	t.Helper()
	if len(args) == 0 {
		t.Fatalf("%s: no sent arguments to scan for; the no-sent-text check needs a populated argument object", label)
	}
	whole, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("%s: marshal sent args: %v", label, err)
	}
	fragments := []string{string(whole)}
	for k, v := range args {
		fragments = append(fragments, k)
		enc, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s: marshal sent arg %q: %v", label, k, err)
		}
		fragments = append(fragments, string(enc))
		if s, ok := v.(string); ok {
			fragments = append(fragments, s)
		}
	}
	for _, f := range fragments {
		if strings.Contains(rawInput, f) {
			t.Errorf("%s: row raw_input %q holds sent argument text %q", label, rawInput, f)
		}
		if strings.Contains(errorText, f) {
			t.Errorf("%s: row error_text %q holds sent argument text %q", label, errorText, f)
		}
	}
}

// unknownToolWire drives one tools/call of the unregistered name with
// dispatchDistinctiveArgs on the harness's Streamable HTTP session via
// callToolRaw and returns the bare wire *jsonrpc.Error. It
// FATALS (loudly, not skip) if the call unexpectedly succeeded or if the
// transport error does not unwrap to *jsonrpc.Error — the row/identity
// assertions are meaningless without a real wire error. Unwrapping via
// errors.As yields the bare jsonrpc error object, never the Go error prose that
// might carry an SDK wrapper prefix. Mirrors unknownToolWireError in
// mcp_stdio_transparency_test.go but takes an *mcpTest (Streamable HTTP only).
func unknownToolWire(t *testing.T, label string, mt *mcpTest, name string) *jsonrpc.Error {
	t.Helper()
	res, err := callToolRaw(t, mt.Session, name, dispatchDistinctiveArgs)
	if err == nil {
		t.Fatalf("%s: tools/call for unknown tool %q unexpectedly succeeded (IsError=%v); expected a JSON-RPC error",
			label, name, res != nil && res.IsError)
	}
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		t.Fatalf("%s: unknown-tool error does not unwrap to *jsonrpc.Error: %v", label, err)
	}
	return wire
}

// TestInvocationLogDispatch_UnknownToolRecordsOneRow is the SR-8.3 core witness
// over Streamable HTTP, with the SR-13.3 unknown-name rule: an unregistered
// tool name called with distinctive arguments through the real serve dispatch
// chain writes exactly ONE mcp_dispatch row that keeps the name and none of
// the arguments.
//
// Each case runs against its own logging-on serve (a fresh state dir), so the
// whole table is the one row the call produced. The row's assertions cover,
// via the testkit reader and core constants (no SQL, no enum-label literals):
// class mcp_dispatch, surface mcp, the attempted tool name as given, raw_input
// exactly {}, no sent argument text in raw_input or error_text, and error_text
// equal to the exact wire error message the client received (the unwrapped
// jsonrpc.Error.Message). The mistyped_topic_tool case is the Epic's demo.
func TestInvocationLogDispatch_UnknownToolRecordsOneRow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		tool string
	}{
		{name: "hallucinated_tool", tool: unknownToolName},
		{name: "mistyped_topic_tool", tool: mistypedTopicToolName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mt := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOn})
			ctx := context.Background()

			wire := unknownToolWire(t, "logging-on", mt, tc.tool)

			rows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
			if err != nil {
				t.Fatalf("ReadInvocationLogStateDir: %v", err)
			}
			if len(rows) != 1 {
				t.Fatalf("invocation_log has %d row(s), want exactly 1 for one unknown-tool dispatch", len(rows))
			}
			row := rows[0]

			if row.RejectionClass != core.RejectionMCPDispatch {
				t.Errorf("row rejection_class = %q, want %q", row.RejectionClass, core.RejectionMCPDispatch)
			}
			if row.Surface != core.SurfaceMCP {
				t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceMCP)
			}
			if !row.ToolName.Valid || row.ToolName.String != tc.tool {
				t.Errorf("row tool_name = %#v, want valid %q (the attempted name as given)", row.ToolName, tc.tool)
			}
			if row.RawInput != dispatchEmptyRawInput {
				t.Errorf("row raw_input = %q, want exactly %q whatever arguments were sent", row.RawInput, dispatchEmptyRawInput)
			}
			assertDispatchRowHoldsNoSentText(t, tc.name, dispatchDistinctiveArgs, row.RawInput, row.ErrorText)
			// error_text is the resident's err.Error() of the SDK's
			// *jsonrpc.Error, whose Error() is its bare Message — so it equals
			// the exact wire message the client saw, with no SDK wrapper prose.
			if row.ErrorText != wire.Message {
				t.Errorf("row error_text does not equal the exact wire error message\n--- error_text ---\n%q\n--- wire message ---\n%q",
					row.ErrorText, wire.Message)
			}
		})
	}
}

// TestInvocationLogDispatch_ErrorObjectUnchangedWithLoggingOff is the wire
// control: the SAME unknown-tool call at a logging-ON and a logging-OFF
// production serve process (distinct state dirs) presents the SAME JSON-RPC
// error OBJECT — identical Code, Message, and Data (exactly those three
// members, SR-8.3) — and the logging-OFF process records ZERO rows.
//
// The two error objects are each unwrapped to the bare *jsonrpc.Error via
// errors.As, so the comparison is over the wire error object and never over Go
// error prose or the HTTP/SSE framing (which we do not read here). Recording is
// a pure side effect: turning logging on must not perturb the client-visible
// error. The OFF process has a nil recorder, so the dispatch middleware is
// never installed — its zero-row result is the production off posture, not a
// test-only assembly.
func TestInvocationLogDispatch_ErrorObjectUnchangedWithLoggingOff(t *testing.T) {
	t.Parallel()
	onMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOn})
	offMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOff})
	ctx := context.Background()

	onWire := unknownToolWire(t, "logging-on", onMT, unknownToolName)
	offWire := unknownToolWire(t, "logging-off", offMT, unknownToolName)

	if onWire.Code != offWire.Code {
		t.Errorf("unknown-tool error Code diverges with logging on vs off: on=%d off=%d",
			onWire.Code, offWire.Code)
	}
	if onWire.Message != offWire.Message {
		t.Errorf("unknown-tool error Message diverges with logging on vs off\n--- on ---\n%q\n--- off ---\n%q",
			onWire.Message, offWire.Message)
	}
	if !dataEqual(onWire.Data, offWire.Data) {
		t.Errorf("unknown-tool error Data diverges with logging on vs off\n--- on ---\n%s\n--- off ---\n%s",
			onWire.Data, offWire.Data)
	}

	// Logging-off run: the off harness recorded nothing (recorder-bearing
	// dispatch middleware absent under a nil recorder).
	offRows, err := testkit.ReadInvocationLogStateDir(ctx, offMT.StateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir (off): %v", err)
	}
	if len(offRows) != 0 {
		t.Errorf("logging-off invocation_log has %d row(s), want 0; the off process must record nothing", len(offRows))
	}
}
