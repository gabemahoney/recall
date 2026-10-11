package acceptance

// mcp_stdio_dispatch_test.go — the stdio-bridge leg of the SR-4.4 / SR-8.3
// dispatch-capture proof (Epic t1.d9w.72 Task t2.d9w.72.ys subtask
// t3.d9w.72.ys.ar). This is the plan's headline defect proof: the `recall
// mcp-stdio` bridge now FORWARDS every tools/call upstream (t3.d9w.36.sq.dy),
// so an unknown tool driven through a REAL `recall mcp-stdio` subprocess
// against a REAL resident `recall serve` must land as exactly one
// mcp_dispatch row in the RESIDENT's invocation_log — not swallowed by a
// bridge-local rejection.
//
// The transparency suite (mcp_stdio_transparency_test.go) already pins the
// cross-transport ERROR-OBJECT identity in isolation; its HONEST DETECTOR
// SCOPE note is explicit that the identity check alone does NOT prove the
// call reached the resident (pre- and post-change wire errors are
// byte-identical because both sides run the same SDK). THIS file supplies
// the forwarding-happened proof the transparency file defers to Epic
// t1.d9w.72: a row in the resident's log. It also re-pins the error-object
// identity here — but now against a LOGGING-ON resident with per-leg state
// dirs — so the row bookkeeping is deterministic and the identity assertion
// still fails loudly if the bridge ever stops unwrapping to the bare
// *jsonrpc.Error (the `calling "tools/call": ` SDK wrapper prefix must not
// leak into the compared Message).
//
// Real-wire only (SR-8.3): one healthy `recall serve` resident per leg
// (fake tier default, logging ON) plus a real `recall mcp-stdio`
// subprocess, driven through the shared spawnBridge / dialBothTransports
// seams (mcp_stdio_test.go) and the callToolRaw / unknownToolWireError /
// dataEqual helpers (mcp_helpers_test.go, mcp_stdio_transparency_test.go).
// No mocked middleware chain and no bridge-local harness duplication.
//
// Row bookkeeping is per-leg (each subtest starts its OWN logging-on
// resident with a fresh state dir) so an "exactly one row" assertion is
// deterministic: a shared resident would accumulate rows across the
// identity subtest's HTTP + bridge calls and defeat the count.
//
// Case 3 (TestMCPStdioDispatch_SchemaViolationRowInResidentLog) closes the
// mcp_schema-row half of the SR-4.4 / SR-8.3 proof that Epic t1.d9w.72
// deferred to this epic (t1.d9w.ph): the resident's schema validator now
// stamps an mcp_schema row (internal/mcp/server.go), and the bridge does NO
// local schema validation (SR-4.4), so a schema-violating registered-tool
// call driven through the bridge reaches the resident and records upstream
// (SR-8.3). That case asserts BOTH the resident's single mcp_schema row AND
// cross-transport RESPONSE non-suppression (the upstream tool-error still
// reaches the stdio client, in parity with HTTP).
//
// Case 4 (TestMCPStdioDispatch_TopicSchemaRejectionRowsInResidentLog) is the
// Topic counterpart: a recall_topic_usage schema rejection sent through the
// bridge records, in the resident's log, property names with placeholder
// values only (SR-13.3), the same rows as over HTTP
// (topicRejectionCases, mcp_invocation_log_test.go).
//
// Deliberately NOT asserted here:
//   - transport frames, _meta propagation, retry counts, or JSON-RPC
//     session-ID / error-framing envelope fields.

import (
	"context"
	"encoding/json"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// startLoggingOnBridgeLeg starts one healthy resident `recall serve` with
// the SR-7 query-log gate ON (config.QueryLogEnvVar=config.QueryLogOn — the
// invocation-log recorder rides that gate, so the dispatch-capture
// middleware is only installed when logging is on) against a FRESH state
// dir, then dials both the Streamable HTTP session and the stdio-bridge
// session against that one resident. It returns the two sessions plus the
// resident's state dir so the caller can read the resident's invocation_log
// via testkit.ReadInvocationLogStateDir.
//
// A per-leg resident (own state dir) is deliberate: the "exactly one row"
// assertions below are only deterministic when no other logged, dispatch-
// reaching call shares the log. This reuses the spawnBridge / dialBoth-
// Transports seams rather than startParityHarness because the parity
// harness starts a logging-OFF resident (no recorder installed) — against
// which a row assertion would be vacuous.
func startLoggingOnBridgeLeg(t *testing.T) (httpSession, bridgeSession *sdk.ClientSession, stateDir string) {
	t.Helper()
	sd := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: sd,
		Env:      []string{config.QueryLogEnvVar + "=" + config.QueryLogOn},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe (logging on): %v", err)
	}
	http, bridge := dialBothTransports(t, harness)
	return http, bridge, harness.StateDir
}

// TestMCPStdioDispatch_UnknownToolRowInResidentLog drives an unknown
// (unregistered) tool name with DISTINCTIVE raw arguments through the stdio
// BRIDGE session against a logging-on resident and asserts the RESIDENT's
// invocation_log carries exactly one row: an mcp_dispatch rejection (the
// receiving-middleware unknown-tool class), stamped with the attempted tool
// name and {} in place of the arguments, with none of the sent text in
// raw_input or error_text (SR-13.3). This is the forwarding-happened
// proof — a bridge-local rejection would swallow the call and leave the
// resident's log empty.
func TestMCPStdioDispatch_UnknownToolRowInResidentLog(t *testing.T) {
	t.Parallel()
	_, bridge, stateDir := startLoggingOnBridgeLeg(t)
	ctx := context.Background()

	// Distinctive raw arguments so any trace of THIS call's text in the row
	// is unmistakable (the no-sent-text assertion below needs it).
	// testkit corpus literals keep the SR-10.1 no-literals discipline; the
	// value is opaque to the resident since the tool name is unknown and the
	// call is rejected at dispatch before any handler decodes arguments.
	args := map[string]any{"source": testkit.SourceSlackfake}

	// The bridge forwards the call; the resident rejects the unknown tool at
	// dispatch and returns a wire error. We do not care about the error shape
	// here (that is the identity test's job) — only that the call was driven.
	if _, err := callToolRaw(t, bridge, unknownToolName, args); err == nil {
		t.Fatalf("unknown tool %q through bridge unexpectedly succeeded; expected a JSON-RPC error", unknownToolName)
	}

	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("resident invocation_log has %d row(s), want exactly 1 mcp_dispatch row for the forwarded unknown tool", len(rows))
	}

	row := rows[0]
	if row.Surface != core.SurfaceMCP {
		t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceMCP)
	}
	if row.RejectionClass != core.RejectionMCPDispatch {
		t.Errorf("row rejection_class = %q, want %q (unknown-tool dispatch rejection)", row.RejectionClass, core.RejectionMCPDispatch)
	}
	if !row.ToolName.Valid || row.ToolName.String != unknownToolName {
		t.Errorf("row tool_name = %+v, want the attempted name %q", row.ToolName, unknownToolName)
	}
	// SR-13.3 unknown-name rule: the row keeps the name and none of the
	// arguments, so raw_input is exactly {} and no sent text reaches
	// raw_input or error_text. The bridge forwards the call as sent; the
	// resident's dispatch middleware drops the arguments, so this holds on
	// the bridge leg exactly as on Streamable HTTP
	// (TestInvocationLogDispatch_UnknownToolRecordsOneRow).
	if row.RawInput != dispatchEmptyRawInput {
		t.Errorf("row raw_input = %q, want exactly %q whatever arguments were sent", row.RawInput, dispatchEmptyRawInput)
	}
	assertDispatchRowHoldsNoSentText(t, "stdio bridge", args, row.RawInput, row.ErrorText)
	if row.ErrorText == "" {
		t.Errorf("row error_text is empty; a dispatch rejection must record its error text")
	}
}

// TestMCPStdioDispatch_UnknownToolErrorIdentityLoggingOn re-pins the
// SR-8.3 cross-transport error-object identity — but against LOGGING-ON
// residents with PER-LEG state dirs so the row bookkeeping is explicit and
// deterministic. An identical unknown-tool tools/call is driven over the
// HTTP session (leg 1) and the bridge session (leg 2), each against its own
// fresh logging-on resident, and the two wire *jsonrpc.Error objects must
// match on Code, Message, and Data.
//
// The Message assertion is the unwrap detector (per the transparency file's
// HONEST DETECTOR SCOPE): a forward-without-unwrap bridge would leak the
// SDK client's `calling "tools/call": ` wrapper prefix into the bridge-leg
// Message and diverge from the HTTP leg — this test MUST fail if the bridge
// stops unwrapping to the bare *jsonrpc.Error. Because unknownToolWireError
// (mcp_stdio_transparency_test.go) extracts the bare wire error via
// errors.As, that wrapper prefix never leaks into the compared artifact on
// a correct implementation.
//
// Per-leg residents make the row accounting clean: each leg drives exactly
// one unknown-tool call, so each resident's log holds exactly one
// mcp_dispatch row, asserted explicitly below rather than left implicit.
func TestMCPStdioDispatch_UnknownToolErrorIdentityLoggingOn(t *testing.T) {
	t.Parallel()
	httpSession, _, httpStateDir := startLoggingOnBridgeLeg(t)
	_, bridgeSession, bridgeStateDir := startLoggingOnBridgeLeg(t)
	ctx := context.Background()

	httpWire := unknownToolWireError(t, "HTTP", httpSession)
	bridgeWire := unknownToolWireError(t, "stdio bridge", bridgeSession)

	if httpWire.Code != bridgeWire.Code {
		t.Errorf("unknown-tool error Code diverges across transports: HTTP=%d stdio bridge=%d",
			httpWire.Code, bridgeWire.Code)
	}
	if httpWire.Message != bridgeWire.Message {
		t.Errorf("unknown-tool error Message diverges across transports (unwrap detector)\n--- HTTP ---\n%q\n--- stdio bridge ---\n%q",
			httpWire.Message, bridgeWire.Message)
	}
	if !dataEqual(httpWire.Data, bridgeWire.Data) {
		t.Errorf("unknown-tool error Data diverges across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s",
			httpWire.Data, bridgeWire.Data)
	}

	// Deterministic per-leg row bookkeeping: each leg's resident saw exactly
	// one unknown-tool tools/call reach dispatch, so each log holds exactly
	// one mcp_dispatch row. Asserting this explicitly (per-leg state dirs)
	// keeps the identity comparison honest — both legs really did forward the
	// call to their resident, not answer it bridge-locally.
	assertSingleDispatchRow(ctx, t, "HTTP leg", httpStateDir)
	assertSingleDispatchRow(ctx, t, "stdio bridge leg", bridgeStateDir)
}

// TestMCPStdioDispatch_SchemaViolationRowInResidentLog drives a REGISTERED
// tool (recall_query) with a schema-violating argument through the stdio
// BRIDGE and makes the two assertions that together close the mcp_schema
// half of the SR-4.4 / SR-8.3 dispatch-capture proof deferred to this epic
// (t1.d9w.ph) by t2.d9w.72.ys / t3.d9w.72.ys.ar:
//
//  1. RESPONSE non-suppression (parity): the upstream tool-error still
//     reaches the stdio client — a tool-error CallToolResult (IsError=true)
//     with the SAME message the HTTP transport surfaces — so the bridge does
//     not suppress or reshape the schema rejection.
//  2. RESIDENT ROW: the resident behind the BRIDGE leg records EXACTLY ONE
//     invocation_log row for the forwarded call — class mcp_schema, the
//     recall_query tool name, the verbatim raw arguments (byte-equal to the
//     marshaled args), and error_text equal to the tool-error text the stdio
//     client observed. This is the forwarding-happened proof: the bridge
//     performs NO local schema validation (SR-4.4), so the violating call
//     reaches the resident and records upstream (SR-8.3). A bridge-local
//     rejection would leave the resident's log empty.
//
// Per-leg residents keep the row count deterministic: the HTTP leg and the
// bridge leg each run their OWN logging-on resident with a fresh state dir
// (mirroring the identity test above), so the bridge resident's log holds
// exactly the one row this test drives — a shared resident would also carry
// the HTTP leg's schema row and defeat the "exactly one" count. A schema
// violation surfaces as a tool-error RESULT (IsError=true), not a
// transport-level JSON-RPC error, so this uses the fatal-on-transport-error
// callTool and compares the decoded error text across transports.
func TestMCPStdioDispatch_SchemaViolationRowInResidentLog(t *testing.T) {
	t.Parallel()
	httpSession, _, _ := startLoggingOnBridgeLeg(t)
	_, bridgeSession, bridgeStateDir := startLoggingOnBridgeLeg(t)
	ctx := context.Background()

	// A mode outside the schema enum is rejected at the MCP schema boundary
	// (additionalProperties/enum enforcement, b.sa4) and reshaped to the
	// CLI-parity wording "not a valid retrieval mode" — a deterministic,
	// state-independent schema violation. Both transports must surface the
	// SAME tool-error to the client; the bridge must not swallow it.
	args := map[string]any{"mode": "not-a-mode", "text": testkit.TokenSolo}

	httpRes := callTool(t, httpSession, toolQuery, args)
	bridgeRes := callTool(t, bridgeSession, toolQuery, args)

	// assertErrorParity (mcp_stdio_test.go): both IsError=true, byte-
	// identical concatenated TextContent. This is the non-suppression proof
	// — the schema rejection is forwarded to the stdio client verbatim.
	assertErrorParity(t, "recall_query schema violation (bridge non-suppression)", httpRes, bridgeRes)

	// The exact tool-error text the stdio client observed, extracted the same
	// way assertErrorParity compares it. The resident stamps error_text with
	// the SAME msg string it hands the client (internal/mcp/server.go), so
	// this must byte-equal the row's error_text below.
	observedErrorText := textOf(bridgeRes)

	// The bridge leg's resident must carry exactly one mcp_schema row for the
	// forwarded call — no bridge-local suppression.
	rows, err := testkit.ReadInvocationLogStateDir(ctx, bridgeStateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("bridge resident invocation_log has %d row(s), want exactly 1 mcp_schema row for the forwarded schema violation", len(rows))
	}

	row := rows[0]
	if row.Surface != core.SurfaceMCP {
		t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceMCP)
	}
	if row.RejectionClass != core.RejectionMCPSchema {
		t.Errorf("row rejection_class = %q, want %q (registered-tool schema rejection)", row.RejectionClass, core.RejectionMCPSchema)
	}
	if !row.ToolName.Valid || row.ToolName.String != toolQuery {
		t.Errorf("row tool_name = %+v, want the registered tool %q", row.ToolName, toolQuery)
	}
	// Verbatim raw arguments round-trip byte-for-byte: the row's raw_input is
	// the MCP call's argument object serialised by the SDK with encoding/json
	// (deterministic key sort) and recorded untouched by the schema
	// validator, so json.Marshal of the same args map reproduces the exact
	// recorded bytes. Schema rows keep their arguments verbatim; only the
	// unknown-tool (mcp_dispatch) row above records {} instead (SR-13.3).
	wantRawInput, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args for expected raw_input: %v", err)
	}
	if row.RawInput != string(wantRawInput) {
		t.Errorf("row raw_input not verbatim-equal to the client's arguments\n--- got  ---\n%s\n--- want ---\n%s",
			row.RawInput, wantRawInput)
	}
	// error_text is the resident's single spelling of the rejection: the SAME
	// string the stdio client observed as the tool-error text. No second
	// spelling, no re-extraction — byte-equal to what the client saw.
	if row.ErrorText != observedErrorText {
		t.Errorf("row error_text not equal to the tool-error text the stdio client observed\n--- got  ---\n%q\n--- want ---\n%q",
			row.ErrorText, observedErrorText)
	}
}

// assertSingleDispatchRow reads the resident's invocation_log at stateDir
// and fails unless it holds exactly one row whose class is mcp_dispatch on
// the MCP surface — the deterministic per-leg bookkeeping the identity test
// relies on.
func assertSingleDispatchRow(ctx context.Context, t *testing.T, leg, stateDir string) {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("%s: ReadInvocationLogStateDir: %v", leg, err)
	}
	if len(rows) != 1 {
		t.Fatalf("%s: resident invocation_log has %d row(s), want exactly 1 mcp_dispatch row", leg, len(rows))
	}
	if rows[0].Surface != core.SurfaceMCP {
		t.Errorf("%s: row surface = %q, want %q", leg, rows[0].Surface, core.SurfaceMCP)
	}
	if rows[0].RejectionClass != core.RejectionMCPDispatch {
		t.Errorf("%s: row rejection_class = %q, want %q", leg, rows[0].RejectionClass, core.RejectionMCPDispatch)
	}
}

// TestMCPStdioDispatch_TopicSchemaRejectionRowsInResidentLog sends each
// Topic schema rejection of topicRejectionCases through the bridge to a
// logging-on resident: the client gets the tool error, and the resident's
// rows hold property names with placeholder values, no argument value.
func TestMCPStdioDispatch_TopicSchemaRejectionRowsInResidentLog(t *testing.T) {
	t.Parallel()
	op, err := testkit.TopicOperationFor(testkit.TopicOpUsage)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	_, bridgeSession, stateDir := startLoggingOnBridgeLeg(t)
	cases := topicRejectionCases(t)
	wire := make([]string, len(cases))
	for i, c := range cases {
		res, err := bridgeSession.CallTool(topicStepCtx(t), &sdk.CallToolParams{Name: op.Tool, Arguments: c.raw})
		if err != nil {
			t.Fatalf("%s: bridge CallTool: %v", c.name, err)
		}
		if !res.IsError {
			t.Fatalf("%s: IsError=false; want the resident's schema rejection (%s)", c.name, textOf(res))
		}
		wire[i] = textOf(res)
	}
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != len(cases) {
		t.Fatalf("resident invocation_log has %d row(s); want %d, one per forwarded rejection", len(rows), len(cases))
	}
	for i, c := range cases {
		assertTopicRejectionRow(t, rows[i], op.Tool, c, wire[i])
	}
}
