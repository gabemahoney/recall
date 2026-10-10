package acceptance

// Pre-dispatch no-row acceptance (SR-9.4, epic t1.d9w.72). Proves that a
// JSON-RPC frame rejected BEFORE the recorder-bearing dispatch middleware runs
// writes ZERO invocation_log rows AND does not wedge the server — a subsequent
// well-formed call still succeeds.
//
// # Why raw frames, and why a LOGGING-ON harness
//
// The recorder is installed only when logging is on (it rides the SR-7
// RECALL_QUERY_LOG gate — see cmd/recall/serve.go), so a zero-row assertion
// against a logging-OFF server is vacuous: the middleware that would write a row
// is not even present. These cases therefore run against a LOGGING-ON
// subprocess (config.QueryLogEnvVar=config.QueryLogOn), where a row WOULD be
// written if any of these shapes reached dispatch — the assertion has teeth only
// there.
//
// The SDK client never emits a malformed frame, so the four pre-dispatch shapes
// (missing id, missing params, unknown JSON-RPC method, unmarshalable
// tools/call params) can only be delivered over the raw JSON-RPC HTTP POST path
// (mcp_helpers_test.go's rawFramePOST). Each shape is rejected by the transport
// / JSON-RPC layer before the tool-dispatch middleware runs, so no row is
// recorded — the invocation-log capture is scoped to rejected TOOL invocations
// that reached dispatch, not to protocol-framing faults the SDK server turns
// away first.
//
// After each rejected frame the same live server must still answer a
// well-formed tool call, proving the malformed POST neither crashed the process
// nor left the Streamable HTTP session unusable.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// invocationLogCapBogusValue is a value config.ResolveInvocationLogCap rejects:
// not unset/empty and not a positive decimal integer. Named (not inlined) so the
// startup-failure test reads clearly and a future change to the accepted set has
// one edit site. It is not a corpus literal, so the SR-10.1 no-literals lint
// does not apply.
const invocationLogCapBogusValue = "not-an-int"

// TestInvocationLogPreDispatch_NoRowsAndServerKeepsServing table-drives the four
// SR-9.4 pre-dispatch frames against ONE logging-on subprocess. Each frame is
// POSTed raw; after each, the invocation_log carries zero rows (the frame was
// turned away before the recorder-bearing dispatch middleware) and a well-formed
// recall_query still succeeds on the same server. A single shared server is
// sufficient because none of these frames writes a row — the zero-row invariant
// holds cumulatively across the table, so a per-case fresh server would only
// slow the suite without strengthening the proof.
func TestInvocationLogPreDispatch_NoRowsAndServerKeepsServing(t *testing.T) {
	t.Parallel()
	mt := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOn})
	ctx := context.Background()

	cases := []struct {
		name  string
		frame []byte
		// wantJSONRPCError is true for the id-bearing frames the transport
		// answers with a JSON-RPC error RESPONSE object (extractJSONRPCError
		// must find one). The two id-less frames carry no id, so the transport
		// cannot address a response to them (notification semantics) — no error
		// object is returned and asserting one would be wrong; those cases leave
		// this false and the assertion below only checks the error object is
		// ABSENT.
		wantJSONRPCError bool
	}{
		{
			// Missing the id member: a JSON-RPC request without an id is not a
			// well-formed request the dispatcher will route (a request requires
			// an id; only a notification legitimately omits it, and method
			// "initialize" is not a notification). With no id, the transport has
			// nothing to address a response to, so no JSON-RPC error object comes
			// back.
			name:             "missing_id",
			frame:            []byte(`{"jsonrpc":"2.0","method":"initialize","params":{"protocolVersion":"2025-11-25"}}`),
			wantJSONRPCError: false,
		},
		{
			// Missing the params member on a method that requires them. The
			// initialize handshake is answered on its own channel by the SDK, not
			// as a tools/call JSON-RPC error frame on this POST, so this case does
			// not assert an error object either.
			name:             "missing_params",
			frame:            []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`),
			wantJSONRPCError: false,
		},
		{
			// Unknown JSON-RPC method: rejected at the method-routing layer,
			// which is distinct from an unknown TOOL name (the latter reaches
			// tools/call dispatch and DOES record a row — that is the dispatch
			// subtask's case, not this one). The transport turns this away at the
			// HTTP layer with a plain-text 400 ("JSON RPC not handled: ...
			// unsupported"), NOT a JSON-RPC error RESPONSE frame, so no error
			// object comes back.
			name:             "unknown_method",
			frame:            []byte(`{"jsonrpc":"2.0","id":1,"method":"no/such/method","params":{}}`),
			wantJSONRPCError: false,
		},
		{
			// tools/call whose params are structurally unmarshalable into the
			// call-params shape (params is an array, not an object), so the
			// JSON-RPC layer fails to decode the request before any tool
			// dispatch runs. The frame carries an id, so the transport answers
			// with a JSON-RPC error RESPONSE object.
			name:             "tools_call_unmarshalable_params",
			frame:            []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[1,2,3]}`),
			wantJSONRPCError: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// The raw POST is expected to be turned away; we assert on the
			// invocation_log, not on the specific HTTP status, since the exact
			// rejection framing (400 vs a JSON-RPC error body) is the
			// transport's business and not what SR-9.4 pins.
			_, body := rawFramePOST(t, mt.MCPURL, tc.frame)

			// For the id-bearing frames the transport answers with a JSON-RPC
			// error RESPONSE object; route that assertion through the shared
			// extractJSONRPCError so the extractor has a real consumer and the
			// error object is decoded once, framing-agnostically (bare object or
			// SSE data: line). A present error object must carry a non-empty
			// message; the id-less frames get no addressable response, so we
			// assert its ABSENCE instead.
			rpcErr, found := extractJSONRPCError(t, body)
			if tc.wantJSONRPCError {
				if !found {
					t.Errorf("%s: expected a JSON-RPC error object in the response, found none\n--- body ---\n%s",
						tc.name, body)
				} else if rpcErr.Message == "" {
					t.Errorf("%s: JSON-RPC error object has empty message: %+v", tc.name, rpcErr)
				}
			} else if found {
				t.Errorf("%s: unexpected JSON-RPC error object for an id-less frame: %+v\n--- body ---\n%s",
					tc.name, rpcErr, body)
			}

			rows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
			if err != nil {
				t.Fatalf("%s: ReadInvocationLogStateDir: %v", tc.name, err)
			}
			if len(rows) != 0 {
				t.Errorf("%s: invocation_log has %d row(s), want 0; a pre-dispatch framing fault must not be recorded",
					tc.name, len(rows))
			}

			// The server must still be serving: a well-formed browse query
			// succeeds on the same session after the malformed frame.
			assertServerStillServes(ctx, t, mt, tc.name)
		})
	}
}

// assertServerStillServes issues a well-formed browse recall_query on the live
// session and fails if it does not return a schema-valid page. This is the
// liveness half of the SR-9.4 claim: a rejected pre-dispatch frame must not
// crash the process or wedge the Streamable HTTP session.
func assertServerStillServes(ctx context.Context, t *testing.T, mt *mcpTest, when string) {
	t.Helper()
	k := 1
	res := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"k":      k,
	})
	if res.IsError {
		t.Fatalf("%s: recall_query after malformed frame returned IsError=true: %s",
			when, textOf(res))
	}
	body := textOf(res)
	if body == "" {
		t.Fatalf("%s: recall_query after malformed frame returned empty TextContent", when)
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &probe); err != nil {
		t.Fatalf("%s: recall_query page not a JSON object: %v\n--- payload ---\n%s", when, err, body)
	}
}

// TestInvocationLogCap_InvalidValueStartupFailure pins the SR-6.1 serve hard-
// fail: `recall serve` with config.InvocationLogCapEnvVar set to a non-integer
// value exits non-zero and its output names the variable. This is the
// invocation-log counterpart to TestQueryLogOffSwitch_InvalidValueStartupFailure
// and uses the same raw-exec pattern (serveEnv + startServe + waitWithTimeout)
// rather than testkit.StartServe, because the process aborts before binding
// either surface, so a readiness wait would merely time out and obscure the
// exit-code/output assertions. The cap resolution is UNCONDITIONAL — serve
// resolves it beside ResolveQueryLogging before OpenRuntime regardless of the
// query-log posture — so no RECALL_QUERY_LOG value is set here.
//
// Serial: the picked port must stay unbound for the not-accepting check,
// and in the band fallback the testkit/port_bands.go header describes the
// kernel can hand it to a parallel test's :0 listener or outgoing
// connection.
func TestInvocationLogCap_InvalidValueStartupFailure(t *testing.T) {
	stateDir := prepareStateDir(t)

	ctx, cancel := context.WithTimeout(context.Background(), serveShutdownTimeout)
	defer cancel()

	// serveEnv() strips any RECALL_INVOCATION_LOG_CAP on the developer's shell
	// so the child env is neutral, and we append the bogus value LAST via
	// extraEnv so os/exec's KEY=VALUE last-wins rule guarantees the subprocess
	// resolves it (SR-6.1 hard-fail).
	cmd, buf, mcpPort, _ := startServe(t, ctx, stateDir,
		config.InvocationLogCapEnvVar+"="+invocationLogCapBogusValue)
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	err := waitWithTimeout(t, cmd, serveShutdownTimeout)
	if exitCode(err) == 0 {
		t.Fatalf("expected non-zero exit on invalid %s; got 0\n--- subprocess output ---\n%s",
			config.InvocationLogCapEnvVar, buf.String())
	}

	if out := buf.String(); !strings.Contains(out, config.InvocationLogCapEnvVar) {
		t.Errorf("startup-failure output does not name the variable %q\n--- output ---\n%s",
			config.InvocationLogCapEnvVar, out)
	}

	// The process aborted before binding: the MCP listener must not be left
	// accepting connections (mirrors the lifecycle startup-failure assertion).
	if mcpPortAccepting(mcpPort) {
		t.Errorf("MCP HTTP port %d still accepting connections after startup failure", mcpPort)
	}
}
