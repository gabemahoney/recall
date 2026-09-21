package acceptance

// mcp_stdio_transparency_test.go — cross-transport JSON-RPC error-object
// identity for the `recall mcp-stdio` bridge (Epic t1.d9w.36 Task
// t2.d9w.36.sq subtask t3.d9w.36.sq.fe; SR-4.4, SR-8.3). Scope: a
// tools/call forwarded through the stdio bridge must present the SAME
// JSON-RPC error object to its client as the resident MCP surface
// presents over its loopback Streamable HTTP transport. Real-wire only
// (SR-8.3): one healthy `recall serve` resident plus a real `recall
// mcp-stdio` subprocess, driven through the shared startParityHarness /
// spawnBridge seams (mcp_stdio_test.go) and the SR-9.4 callToolRaw
// helper (mcp_helpers_test.go). No mocked middleware chain.
//
// Covered here:
//
//   - Unknown-tool error-object identity: an unknown (unregistered) tool
//     name driven through BOTH transports yields a wire error that
//     unwraps to *jsonrpc.Error on each side, and Code, Message, and
//     Data are identical across the two transports — exactly those three
//     members (SR-8.3), with no framing or session-ID comparison.
//   - Registered-tool verbatim round-trip: one argument-free
//     deterministic registered-tool call (recall_status) returns a
//     decoded result identical across transports — a single sanity case
//     documenting the SR-4.4 forwarding AC.
//
// HONEST DETECTOR SCOPE (pinned by the task; do not overclaim):
// pre-change, the bridge's local unknown-tool rejection and the
// post-change forwarded resident rejection are byte-identical on the
// wire (same SDK version both sides), so the identity assertion does NOT
// prove the call reached the resident. What it genuinely detects is a
// forwarding-without-unwrap implementation — the bridge-baked
// `calling "tools/call": ` prefix would survive in the wire Message and
// fail the comparison. The Message assertion is that unwrap detector.
// The forwarding-happened proof (exactly one mcp_dispatch row in the
// RESIDENT's invocation_log) is owned by Epic t1.d9w.72, which depends
// on this epic.
//
// Deliberately NOT covered here:
//
//   - invocation_log rows / mcp_dispatch counts — Epic t1.d9w.72.
//   - three-tool decoded result parity — mcp_stdio_test.go (this file's
//     recall_status case is a single sanity round-trip, not that suite).
//   - the bridge's failure/exit posture (unreachable target, upstream
//     loss, exit-status attribution) — mcp_stdio_failure_test.go.
//   - transport frames, _meta propagation, retry counts, or JSON-RPC
//     session-ID / error-framing envelope fields.

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// unknownToolName is a tool name that is deliberately NOT a registered
// recall tool (the mirrored set is toolQuery/toolStatus/toolAnnotate)
// and is NOT a corpus literal — it names nothing in the fixture. Driving
// a tools/call with it exercises the resident's authoritative
// unknown-tool rejection (SR-4.4), whose wire error the bridge must
// forward byte-identically. Named (not a bare string) per the
// test-writing-guide surface-literal discipline.
const unknownToolName = "recall_does_not_exist"

// TestMCPStdioTransparency_UnknownToolErrorIdentity drives a tools/call
// for an unregistered tool name through the Streamable HTTP session and
// the stdio-bridge session against one healthy resident, and asserts the
// two wire errors are the SAME JSON-RPC error object: identical Code,
// Message, and Data (SR-8.3 — exactly those three members).
//
// Each side's transport-level error MUST unwrap to *jsonrpc.Error; a
// non-matching errors.As is a FATAL failure (not a skip), because a
// bridge that surfaced a differently-shaped error would be exactly the
// regression this test exists to catch. The Message comparison is the
// unwrap detector per the file's HONEST DETECTOR SCOPE: a
// forward-without-unwrap bridge would leak the `calling "tools/call": `
// prefix into the stdio-side Message and diverge from the HTTP side.
func TestMCPStdioTransparency_UnknownToolErrorIdentity(t *testing.T) {
	http, bridge := startParityHarness(t)

	httpWire := unknownToolWireError(t, "HTTP", http)
	bridgeWire := unknownToolWireError(t, "stdio bridge", bridge)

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
}

// unknownToolWireError drives one unknown-tool tools/call on the given
// session via callToolRaw and extracts the wire *jsonrpc.Error. It
// FATALS (SR-8.3: loudly, not skip) if the call unexpectedly succeeded
// or if the transport error does not unwrap to *jsonrpc.Error — the
// identity assertion is meaningless without a real wire error on both
// sides.
func unknownToolWireError(t *testing.T, transport string, session *sdk.ClientSession) *jsonrpc.Error {
	t.Helper()
	res, err := callToolRaw(t, session, unknownToolName, map[string]any{})
	if err == nil {
		t.Fatalf("%s: tools/call for unknown tool %q unexpectedly succeeded (IsError=%v); expected a JSON-RPC error",
			transport, unknownToolName, res != nil && res.IsError)
	}
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		t.Fatalf("%s: unknown-tool error does not unwrap to *jsonrpc.Error: %v", transport, err)
	}
	return wire
}

// dataEqual compares two JSON-RPC error Data payloads. A JSON-RPC error
// object MAY omit Data (json.RawMessage nil / empty), so a byte compare
// after normalising both absent forms to nil is the identity check —
// two errors that both omit Data are equal, and two present payloads
// must be byte-identical (both sides serialise from the same resident).
func dataEqual(a, b json.RawMessage) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return string(a) == string(b)
}

// TestMCPStdioTransparency_RegisteredToolRoundTrip pins a single
// sanity round-trip: recall_status (argument-free, deterministic) called
// through both transports returns a decoded result identical across
// them. This documents the SR-4.4 forwarding AC on the success path;
// full three-tool decoded parity remains mcp_stdio_test.go's job.
func TestMCPStdioTransparency_RegisteredToolRoundTrip(t *testing.T) {
	http, bridge := startParityHarness(t)

	httpStatus := decodeStatus(t, callTool(t, http, toolStatus, map[string]any{}))
	bridgeStatus := decodeStatus(t, callTool(t, bridge, toolStatus, map[string]any{}))
	assertJSONEqual(t, "recall_status round-trip", httpStatus, bridgeStatus)
}
