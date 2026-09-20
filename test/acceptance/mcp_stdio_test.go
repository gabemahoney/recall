package acceptance

// mcp_stdio_test.go — cross-transport parity for the `recall mcp-stdio`
// bridge (E2 Task 7 subtask t3.8ym.ak.7e.eq; SR-5.1 / SR-8.3). Scope:
// decoded tool-call results for all three recall tools must be
// IDENTICAL whether a client speaks to the resident MCP surface over
// its loopback Streamable HTTP transport OR to the stdio bridge that
// re-serves that same surface. Two sessions, one resident process:
//
//   - HTTP session: testkit.DialMCPHTTP against the harness MCPURL.
//   - stdio session: the real `recall` binary spawned as
//     `recall mcp-stdio --mcp-port <resolved port>`, driven over
//     go-sdk's mcp.CommandTransport.
//
// Parity binds DECODED values, never wire bytes: recall_query pages via
// decodePage discipline (mcp_helpers_test.go), recall_status via exact
// availability.Status equality, recall_annotate via a deterministic
// error-path call (identical IsError + byte-identical error text). The
// backend-unavailable row (FakeTEIServer.SetHealthy(false)) drives all
// three tools on both transports and pins byte-identical refusal text.
//
// Deliberately NOT asserted here (accepted deviations per mcpstdio.go):
// serverInfo/capabilities (the bridge's local mirror answers
// initialize), tools/list listChanged, _meta propagation, SDK session
// internals, retry counts, or transport frames. Healthy-path annotate
// mutation parity is NOT required either — the bridge carries no
// per-tool code and HTTP-side annotate success stays covered by
// mcp_annotate_test.go; this file pins the deterministic error path,
// which is state-independent.
//
// The bridge's own failure/exit posture (unreachable target, upstream
// loss, exit-status attribution) lives in mcp_stdio_failure_test.go,
// which reuses the spawn seam (spawnBridge / bridgeSession) below.

import (
	"context"
	"encoding/json"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// requestIDPattern matches a canonical lowercase RFC 4122 version-4 UUID
// in 8-4-4-4-12 form — the exact shape core.newRequestID mints (SR-2.1).
// The version nibble is pinned to 4 and the variant nibble to 8/9/a/b so
// this is a genuine v4 assertion, not a loose hex-with-dashes check.
var requestIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// Flag literals for the bridge subcommand. Kept as named constants so a
// rename is a one-line change and the spawn/parity seams never carry a
// bare string (test-writing-guide: no hardcoded literals). The flag
// constants mirror cmd/recall/mcpstdio.go's Use + --mcp-port. These are
// the surface contract, not corpus literals.
// The tool-name constants (toolQuery/toolStatus/toolAnnotate) are shared
// package-wide from mcp_helpers_test.go.
const (
	bridgeSubcommand   = "mcp-stdio"
	bridgeMCPPortFlag  = "--mcp-port"
	bridgeStateDirFlag = "--state-dir"
)

// bridgeDialTimeout bounds the stdio bridge's initialize handshake. The
// bridge itself dials the resident surface (already proven reachable by
// the harness readiness wait) before it serves anything on stdout, so
// this budget is the SDK-side round-trip plus the bridge's own upstream
// Connect — kept generous relative to mcpClientDialTimeout because two
// handshakes are chained (stdio client -> bridge -> resident).
const bridgeDialTimeout = 15 * time.Second

// toolCallTimeout bounds a single CallTool on either transport in the
// parity suite. A healthy loopback round-trip is milliseconds; this is a
// hang-detector so a wedged tool call fails the assertion instead of
// stalling the suite. Named (not a bare literal) to match the deadline
// discipline of the failure suite.
const toolCallTimeout = 10 * time.Second

// bridgeSession bundles the artifacts a bridge-driven test needs: the
// live stdio *sdk.ClientSession and the *exec.Cmd of the spawned
// `recall mcp-stdio` process. The Cmd is exposed deliberately — the
// failure suite (mcp_stdio_failure_test.go) owns the Cmd/Wait so it can
// attribute the bridge's exit status when the upstream surface is torn
// down out from under it. The parity suite here just drives the Session
// and lets t.Cleanup tear the transport (and thus the subprocess) down.
type bridgeSession struct {
	Session *sdk.ClientSession
	Cmd     *exec.Cmd
}

// spawnBridge is the shared spawn seam for every bridge-driven
// acceptance test. It builds the real recall binary
// (testkit.EnsureRecallBinary), spawns it as
// `recall --state-dir <dir> mcp-stdio --mcp-port <mcpPort>`, and
// connects an SDK client over go-sdk's mcp.CommandTransport, returning
// the live session plus the underlying *exec.Cmd.
//
// GUARD (PM-required, SR-2.1): mcpPort MUST be the concrete resolved
// non-zero port of the resident surface. The harness's serve may have
// been started with an ephemeral --mcp-port 0, but the resolved
// ServeHarness.MCPPort is always a real port; passing 0 across the
// mcp-stdio process boundary is forbidden and fatals here rather than
// producing a bridge that dials a bogus target.
//
// mcp.CommandTransport.Connect calls Cmd.Start(), and the SDK session's
// Close drives Cmd.Wait via the transport's stdin-close teardown. So the
// parity suite registers a t.Cleanup that closes the session (normal
// teardown). The failure suite, which needs to observe the bridge's exit
// status after killing the resident, takes the returned Cmd and drives
// its own lifecycle — see mcp_stdio_failure_test.go.
func spawnBridge(t *testing.T, stateDir string, mcpPort int) *bridgeSession {
	t.Helper()

	// PM guard: never let an ephemeral 0 cross the process boundary.
	if mcpPort <= 0 {
		t.Fatalf("spawnBridge: refusing to spawn bridge with non-concrete --mcp-port %d (SR-2.1); pass the resident harness's resolved MCPPort", mcpPort)
	}

	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}

	// The bridge inherits the global --state-dir flag but does not open
	// the store itself (the resident process owns it); passing it keeps
	// the invocation contract identical across surfaces (SR-2.1).
	cmd := exec.Command(bin,
		bridgeStateDirFlag, stateDir,
		bridgeSubcommand,
		bridgeMCPPortFlag, strconv.Itoa(mcpPort),
	)

	transport := &sdk.CommandTransport{Command: cmd}
	client := sdk.NewClient(&sdk.Implementation{
		Name:    "recall-acceptance-stdio-client",
		Version: "0.1.0",
	}, nil)

	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("connect stdio bridge over mcp-stdio: %v", err)
	}

	bs := &bridgeSession{Session: session, Cmd: cmd}
	t.Cleanup(func() {
		// Session.Close closes stdin, which CommandTransport uses to
		// drive the subprocess to exit (then Wait). Best-effort — a
		// failed close must not mask a genuine test failure.
		_ = bs.Session.Close()
	})
	return bs
}

// callTool invokes a named tool on a session and returns the raw result,
// fatalling on a transport-level error. Both the HTTP and stdio sessions
// go through it so the two transports are exercised through byte-for-byte
// identical call code — any divergence is in the transport, not the
// harness.
func callTool(t *testing.T, session *sdk.ClientSession, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), toolCallTimeout)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("%s CallTool: %v", name, err)
	}
	return res
}

// TestMCPStdio_HealthyParity pins that recall_query, recall_status, and
// recall_annotate return identical decoded results across the HTTP and
// stdio transports against one healthy resident process.
func TestMCPStdio_HealthyParity(t *testing.T) {
	http, bridge := startParityHarness(t)

	t.Run("recall_query", func(t *testing.T) {
		// A lexical query on a single-item token is deterministic and
		// needs no embedder — the fake-tier default is healthy here, but
		// lexical avoids any KNN dependency so the parity is on the FTS
		// path alone. TokenSolo lands in exactly one corpus item.
		args := withDefaultMCPIntent(map[string]any{
			"mode": string(coretype.RetrievalModeLexical),
			"text": testkit.TokenSolo,
		})
		httpPage := decodePage(t, callTool(t, http, toolQuery, args))
		bridgePage := decodePage(t, callTool(t, bridge, toolQuery, args))
		// SR-2.1: each fresh query mints its own unique v4 request-id, so
		// the HTTP and bridge calls (two independent fresh queries against
		// one resident) legitimately carry DISTINCT request_ids. Everything
		// else on the page must still be byte-identical. First strengthen
		// the parity check by asserting BOTH transports surface a
		// well-formed request-id (shape-check the field the equality
		// comparison is about to drop), then normalise it away so the
		// strict equality below still catches any OTHER divergence.
		assertWellFormedRequestID(t, "recall_query page (HTTP)", httpPage)
		assertWellFormedRequestID(t, "recall_query page (stdio bridge)", bridgePage)
		httpPage.RequestID = nil
		bridgePage.RequestID = nil
		assertJSONEqual(t, "recall_query page", httpPage, bridgePage)
	})

	t.Run("recall_status", func(t *testing.T) {
		httpStatus := decodeStatus(t, callTool(t, http, toolStatus, map[string]any{}))
		bridgeStatus := decodeStatus(t, callTool(t, bridge, toolStatus, map[string]any{}))
		// Exact scalar/text equality (SR-5.2): the whole availability
		// snapshot must match field-for-field across transports.
		assertJSONEqual(t, "recall_status snapshot", httpStatus, bridgeStatus)
	})

	t.Run("recall_annotate_error_path", func(t *testing.T) {
		// Deterministic error path (PM-approved): a valid item reference
		// with zero tags AND zero entries is core.EmptyAnnotateError,
		// state-independent. Both transports must surface IsError=true
		// with byte-identical error text. Healthy-path mutation parity is
		// intentionally NOT asserted (see file docstring).
		args := map[string]any{
			"source":      testkit.SourceSlackfake,
			"external_id": testkit.ItemInfraOncallBoot,
		}
		httpRes := callTool(t, http, toolAnnotate, args)
		bridgeRes := callTool(t, bridge, toolAnnotate, args)
		assertErrorParity(t, "recall_annotate empty-payload", httpRes, bridgeRes)
	})
}

// TestMCPStdio_BackendUnavailableParity pins that with the embedder tier
// down (FakeTEIServer.SetHealthy(false); serve itself stays up) every
// tool behaves identically across both transports.
//
// recall_query and recall_annotate are REFUSING tools: the SR-8 gate
// sits before their work, so both return IsError=true with a
// byte-identical refusal message on each transport. recall_status is a
// REPORTING tool: it does NOT refuse — it succeeds and REPORTS
// not_operational. So status is asserted for decoded-value parity (the
// down snapshot must match across transports), not error parity. Pinning
// this distinction is the point: the bridge must preserve each tool's
// own down-state contract, not flatten them.
func TestMCPStdio_BackendUnavailableParity(t *testing.T) {
	http, bridge := startBackendDownParityHarness(t)

	// recall_query is a REFUSING tool that ALSO mints a per-fresh-query
	// SR-2.3 request-id: the refusal payload is `<reason>\nrequest_id:
	// <uuid>`, and the two transports run independent fresh queries so
	// they legitimately carry DISTINCT ids. Exact-text parity would flake
	// on that by-design distinctness, so recall_query is asserted with a
	// reason-line-pinning parity check that shape-checks both ids and
	// tolerates the value difference (mirrors the HTTP/stdio id-distinct
	// handling in the healthy-parity recall_query case above). recall_
	// annotate is a REFUSING tool with NO id (IngestRefusalError is out of
	// SR-2.3 scope), so it stays a byte-identical exact-text parity check.
	t.Run("recall_query", func(t *testing.T) {
		args := withDefaultMCPIntent(map[string]any{"mode": string(coretype.RetrievalModeSemantic), "text": testkit.TokenSolo})
		httpRes := callTool(t, http, toolQuery, args)
		bridgeRes := callTool(t, bridge, toolQuery, args)
		assertRefusalReasonParityDistinctID(t, "recall_query (backend down)", httpRes, bridgeRes)
	})

	t.Run("recall_annotate", func(t *testing.T) {
		args := map[string]any{
			"source":      testkit.SourceSlackfake,
			"external_id": testkit.ItemInfraOncallBoot,
		}
		httpRes := callTool(t, http, toolAnnotate, args)
		bridgeRes := callTool(t, bridge, toolAnnotate, args)
		assertErrorParity(t, "recall_annotate (backend down)", httpRes, bridgeRes)
	})

	t.Run("recall_status", func(t *testing.T) {
		// Reporting tool: succeeds on both transports and reports the
		// down state. Parity is on the decoded availability.Status.
		httpStatus := decodeStatus(t, callTool(t, http, toolStatus, map[string]any{}))
		bridgeStatus := decodeStatus(t, callTool(t, bridge, toolStatus, map[string]any{}))
		assertJSONEqual(t, "recall_status snapshot (backend down)", httpStatus, bridgeStatus)
	})
}

// startParityHarness starts one healthy resident `recall serve` (fake
// tier default) and returns an HTTP session and a stdio-bridge session,
// both attached to the SAME resolved MCP port. The PM guard lives in
// spawnBridge; here we thread the harness's resolved MCPPort — never 0.
func startParityHarness(t *testing.T) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()
	h := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: h})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return dialBothTransports(t, harness)
}

// startBackendDownParityHarness starts a resident process whose embedder
// tier probe genuinely fails: RECALL_EMBEDDER is cleared and
// RECALL_TEI_ENDPOINT points at a FakeTEIServer flipped unhealthy. The
// serve process still comes up (readiness only requires the listeners),
// so both transports attach and every tool refuses. Mirrors the wiring
// in status_embedder_down_test.go.
func startBackendDownParityHarness(t *testing.T) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	llama := testkit.StartFakeLlamaServer(t)

	stateDir := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env: []string{
			config.EmbedderEnvVar + "=", // clear the fake-tier default
			config.TEIEndpointEnvVar + "=" + tei.URL,
			config.LLMEndpointEnvVar + "=" + llama.URL,
		},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe (backend down): %v", err)
	}
	return dialBothTransports(t, harness)
}

// dialBothTransports opens the HTTP session (testkit.DialMCPHTTP) and the
// stdio-bridge session (spawnBridge) against one resident harness, both
// pinned to the resident's resolved MCPPort. Registers the HTTP session
// close in t.Cleanup; the bridge session's cleanup is owned by
// spawnBridge.
func dialBothTransports(t *testing.T, harness *testkit.ServeHarness) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()

	// PM guard, asserted at the call site too: the resident's resolved
	// port is what crosses into the bridge.
	if harness.MCPPort <= 0 {
		t.Fatalf("harness MCPPort = %d; expected a resolved non-zero port before spawning bridge", harness.MCPPort)
	}

	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	httpSession, err := testkit.DialMCPHTTP(ctx, harness.MCPURL)
	if err != nil {
		t.Fatalf("testkit.DialMCPHTTP %q: %v", harness.MCPURL, err)
	}
	t.Cleanup(func() { _ = httpSession.Close() })

	bridge := spawnBridge(t, harness.StateDir, harness.MCPPort)
	return httpSession, bridge.Session
}

// assertJSONEqual marshals both decoded values and fails if they differ.
// Parity is asserted on DECODED values (not wire bytes) by normalising
// through json.Marshal: two structurally-identical decoded results
// serialise byte-identically, so a mismatch is a real divergence.
func assertJSONEqual(t *testing.T, what string, httpVal, bridgeVal any) {
	t.Helper()
	httpJSON, err := json.Marshal(httpVal)
	if err != nil {
		t.Fatalf("%s: marshal HTTP value: %v", what, err)
	}
	bridgeJSON, err := json.Marshal(bridgeVal)
	if err != nil {
		t.Fatalf("%s: marshal bridge value: %v", what, err)
	}
	if string(httpJSON) != string(bridgeJSON) {
		t.Errorf("%s: decoded results diverge across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s",
			what, httpJSON, bridgeJSON)
	}
}

// assertWellFormedRequestID pins that a recall_query page carries a
// non-nil request_id (SR-2.1: minted on every fresh query) whose value is
// a canonical lowercase v4 UUID. Called on BOTH transports before the
// per-request id is normalised out of the cross-transport equality check:
// the two transports run independent fresh queries and so legitimately
// mint DISTINCT ids, but each must still be a valid id, and stripping it
// must not silently pass a page that never carried one.
func assertWellFormedRequestID(t *testing.T, what string, page *core.Page) {
	t.Helper()
	if page.RequestID == nil {
		t.Fatalf("%s: request_id absent; SR-2.1 mints one on every fresh query", what)
	}
	if !requestIDPattern.MatchString(*page.RequestID) {
		t.Errorf("%s: request_id %q is not a canonical lowercase v4 UUID", what, *page.RequestID)
	}
}

// assertErrorParity pins that a tool refused identically on both
// transports: same IsError, byte-identical concatenated TextContent. Uses
// the textOf-style helper (mcp_helpers_test.go) so the error string is
// compared exactly, matching the refusal-string discipline of
// upgrade_offline_window_refusal_test.go.
func assertErrorParity(t *testing.T, what string, httpRes, bridgeRes *sdk.CallToolResult) {
	t.Helper()
	if !httpRes.IsError {
		t.Fatalf("%s: HTTP transport returned success; expected IsError=true. text=%q", what, textOf(httpRes))
	}
	if !bridgeRes.IsError {
		t.Fatalf("%s: stdio bridge returned success; expected IsError=true. text=%q", what, textOf(bridgeRes))
	}
	httpText := textOf(httpRes)
	bridgeText := textOf(bridgeRes)
	if httpText == "" {
		t.Errorf("%s: HTTP error text empty; expected a non-empty refusal message", what)
	}
	if httpText != bridgeText {
		t.Errorf("%s: error text diverges across transports\n--- HTTP ---\n%q\n--- stdio bridge ---\n%q",
			what, httpText, bridgeText)
	}
}

// refusalIDLineSep is the SR-2.3 MCP adjacency separator: a refusal's
// reason and its request_id line share one TextContent, newline-joined
// (internal/mcp/server.go).
const refusalIDLineSep = "\nrequest_id: "

// assertRefusalReasonParityDistinctID pins cross-transport parity for a
// REFUSING tool that mints a per-fresh-query SR-2.3 request-id. Both
// transports must return IsError=true; the REASON line (everything before
// the adjacent `\nrequest_id: <uuid>` line) must be BYTE-IDENTICAL across
// transports; and BOTH ids must be well-formed v4 UUIDs — but their
// VALUES are allowed to differ, because each transport runs an
// independent fresh query and so legitimately mints a distinct id
// (SR-2.1). This is the refusal-path analogue of the healthy-parity
// recall_query handling (assertWellFormedRequestID + id normalisation).
func assertRefusalReasonParityDistinctID(t *testing.T, what string, httpRes, bridgeRes *sdk.CallToolResult) {
	t.Helper()
	if !httpRes.IsError {
		t.Fatalf("%s: HTTP transport returned success; expected IsError=true. text=%q", what, textOf(httpRes))
	}
	if !bridgeRes.IsError {
		t.Fatalf("%s: stdio bridge returned success; expected IsError=true. text=%q", what, textOf(bridgeRes))
	}
	httpReason, httpID := splitRefusalID(t, what+" (HTTP)", textOf(httpRes))
	bridgeReason, bridgeID := splitRefusalID(t, what+" (stdio bridge)", textOf(bridgeRes))
	if httpReason != bridgeReason {
		t.Errorf("%s: reason line diverges across transports\n--- HTTP ---\n%q\n--- stdio bridge ---\n%q",
			what, httpReason, bridgeReason)
	}
	if !requestIDPattern.MatchString(httpID) {
		t.Errorf("%s: HTTP request_id %q is not a canonical lowercase v4 UUID", what, httpID)
	}
	if !requestIDPattern.MatchString(bridgeID) {
		t.Errorf("%s: stdio bridge request_id %q is not a canonical lowercase v4 UUID", what, bridgeID)
	}
	// The ids are ALLOWED to differ (independent fresh queries); we do not
	// assert equality. The shape checks above are the parity contract.
}

// splitRefusalID splits a refusal payload into its reason line and the
// adjacent request_id value, fatalling if the SR-2.3 `\nrequest_id: `
// separator is absent (a fresh-query refusal always carries one).
func splitRefusalID(t *testing.T, what, text string) (reason, id string) {
	t.Helper()
	idx := strings.LastIndex(text, refusalIDLineSep)
	if idx < 0 {
		t.Fatalf("%s: refusal text %q missing adjacent %q line (SR-2.3)", what, text, refusalIDLineSep)
	}
	return text[:idx], text[idx+len(refusalIDLineSep):]
}

// decodeStatus decodes a recall_status result's TextContent JSON into an
// availability.Status, mirroring RunMCPStatus's decode. Fatals on an
// error result — the healthy row expects success on both transports.
func decodeStatus(t *testing.T, res *sdk.CallToolResult) availability.Status {
	t.Helper()
	if res.IsError {
		t.Fatalf("recall_status returned IsError=true: %s", textOf(res))
	}
	body := textOf(res)
	if body == "" {
		t.Fatalf("recall_status: expected non-empty TextContent; got none")
	}
	var s availability.Status
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		t.Fatalf("decode status JSON: %v\n--- payload ---\n%s", err, body)
	}
	return s
}
