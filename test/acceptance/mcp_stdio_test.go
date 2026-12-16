package acceptance

// mcp_stdio_test.go — cross-transport parity for the `recall mcp-stdio`
// bridge. Scope:
// decoded tool-call results for recall_query, recall_status and
// recall_annotate must be IDENTICAL whether a client speaks to the resident MCP surface over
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
// The poster tools' mirroring (tools/list and byte-identical calls) is
// pinned in mcp_stdio_transparency_test.go.
//
// Deliberately NOT asserted here (accepted deviations per mcpstdio.go):
// serverInfo/capabilities (the bridge's local server answers
// initialize), tools/list listChanged, _meta propagation, SDK session
// internals, retry counts, or transport frames. Healthy-path annotate
// mutation parity is NOT required either — the bridge carries no
// per-tool code and HTTP-side annotate success stays covered by
// mcp_annotate_test.go; this file pins the deterministic error path,
// which is state-independent.
//
// The bridge's own availability and exit posture (serve down at start,
// serve restarts, upstream loss, exit status) lives in
// mcp_stdio_failure_test.go, which reuses the spawn seam
// (spawnBridgeCapturingStderr / bridgeSession) below. Results under MCP
// protocol revision 2026-07-28 live in mcp_stdio_protocol_test.go,
// which speaks raw JSON-RPC to a bridge from the same seam (bridgeCommand).
//
// # Caller declaration through the bridge
//
// The bridge's own half of the caller declaration is also pinned here,
// through spawnBridgeDeclaring (the declaring variant of the spawn seam:
// `--principal <id>` or `--principal-env <VAR>`) and a test-owned
// loopback recording proxy (recordingProxy) placed between the bridge and
// the resident serve:
//
//   - forwarding: for the literal and the named-variable forms, every
//     upstream request the bridge makes (from its first tool call on: the
//     handshake, each tools/call, its standalone stream and its closing
//     request; tools/list is answered locally) carries
//     mcp.PrincipalHeader with exactly the declared value; with no
//     declaration, or a named variable that is unset or empty, no request
//     carries the header at all;
//   - reattach: after serve restarts behind the recording proxy, the
//     session the bridge attaches next carries the declaration on its
//     handshake, its standalone stream and its closing request too;
//   - tools/list through the bridge is identical with and without a
//     declaration, and no tool has an identity input;
//   - the declaration never leaves for another server: when the upstream
//     answers 302 to a second loopback server, at the handshake or in the
//     middle of a session, the bridge follows no redirect, the second
//     server receives no request, and a tool call gets the bridge's
//     "recall serve unavailable" tool error (the declared value is a
//     run-time admin secret, carried by the named-variable form, and is in
//     neither the bridge's stderr nor that result);
//   - a declared value that cannot be an HTTP header value is refused at
//     start with mcp.UnrepresentablePrincipalText, the value is not
//     echoed, stdout stays empty and nothing is dialled;
//   - a bridge with no declaration in a connector deployment (the
//     connector fixture, the poster-paging state) starts normally:
//     recall_query (fresh and cursor) and the membership reads
//     (recall_poster_conversations, recall_conversation_members) give
//     core.RefusalCallerIdentityMissing, recall_annotate (admin only) core.RefusalAdminCallerRequired, recall_topic_usage (a Topic
//     call, which needs an accepted caller or admin) the one
//     core.RefusalAcceptedCallerIdentityRequired, and the poster record
//     tools and recall_status succeed.
//
// Not covered here: the CLI flag surface (cmd/recall), serve's
// per-request header read and the gate's use of the declaration (later), and
// the invocation-log row of the start refusal
// (invocation_log_cli_rows_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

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
// bridge answers initialize itself, without dialling the resident
// surface, so this budget is a freshly started process's first stdio
// round trip; it is generous relative to mcpClientDialTimeout because the
// process starts inside it.
const bridgeDialTimeout = 15 * time.Second

// bridgeTerminateDuration is how long closing a bridge's session waits
// for the bridge to exit after its stdin closes before the SDK's
// CommandTransport sends SIGTERM (its own default is 5s). Generous, so a
// slow exit on a loaded host is never turned into a signal exit that
// mcp_stdio_failure_test.go's exit-status checks would misread.
const bridgeTerminateDuration = bridgeOutageDeadline

// toolCallTimeout bounds a single CallTool on either transport in the
// parity suite. A healthy loopback round-trip is milliseconds; this is a
// hang-detector so a wedged tool call fails the assertion instead of
// stalling the suite. Named (not a bare literal) to match the deadline
// discipline of the failure suite.
const toolCallTimeout = 10 * time.Second

// bridgeSession bundles the artifacts a bridge-driven test needs: the
// live stdio *sdk.ClientSession and the *exec.Cmd of the spawned
// `recall mcp-stdio` process. The Cmd is exposed deliberately — the
// failure suite (mcp_stdio_failure_test.go) reads its ProcessState once
// closing the session has reaped the bridge, to check its exit status;
// it never calls Wait itself, which the transport owns. The parity suite
// here just drives the Session and lets t.Cleanup tear the transport
// (and thus the subprocess) down.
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
// GUARD: mcpPort MUST be the concrete resolved
// non-zero port of the resident surface. The harness's serve may have
// been started with an ephemeral --mcp-port 0, but the resolved
// ServeHarness.MCPPort is always a real port; passing 0 across the
// mcp-stdio process boundary is forbidden and fatals here rather than
// producing a bridge that dials a bogus target.
//
// mcp.CommandTransport.Connect calls Cmd.Start(), and the SDK session's
// Close drives Cmd.Wait via the transport's stdin-close teardown,
// waiting bridgeTerminateDuration for the exit before any signal. So
// every bridge gets a t.Cleanup that closes the session (normal
// teardown); a test that checks the bridge's exit status closes it
// first and then reads the returned Cmd's ProcessState — see
// mcp_stdio_failure_test.go.
//
// The bridge answers initialize itself, so a bridge spawned against a
// port nothing serves connects too.
func spawnBridge(t *testing.T, stateDir string, mcpPort int) *bridgeSession {
	t.Helper()
	return spawnBridgeDeclaring(t, stateDir, mcpPort, bridgeDeclaration{})
}

// bridgeDeclaration is how a spawned bridge declares its caller. The
// zero value declares nothing and leaves the bridge's base environment
// unchanged, which is spawnBridge's behaviour.
type bridgeDeclaration struct {
	// Args are the declaration flags, appended after the subcommand's
	// own flags.
	Args []string
	// Env holds KEY=VALUE entries added to the bridge's environment.
	Env []string
	// Unset names variables removed from the bridge's environment.
	Unset []string
}

// Caller declaration flag literals: the global flags of cmd/recall's
// principal.go, the surface contract the bridge is configured with.
const (
	bridgePrincipalFlag    = "--principal"
	bridgePrincipalEnvFlag = "--principal-env"
)

// bridgeCallerVar is the variable the named-variable form names. recall
// has no built-in variable name; any name works, and this one is the
// test's own, removed from the inherited environment unless a case sets
// it.
const bridgeCallerVar = "ACCEPTANCE_BRIDGE_CALLER"

// declareLiteral declares value with `--principal <value>`.
func declareLiteral(value string) bridgeDeclaration {
	return bridgeDeclaration{Args: []string{bridgePrincipalFlag, value}}
}

// declareNamedVar declares through `--principal-env bridgeCallerVar`,
// with the variable set to value (an empty value is set but empty).
func declareNamedVar(value string) bridgeDeclaration {
	return bridgeDeclaration{
		Args:  []string{bridgePrincipalEnvFlag, bridgeCallerVar},
		Env:   []string{bridgeCallerVar + "=" + value},
		Unset: []string{bridgeCallerVar},
	}
}

// declareNamedVarUnset names bridgeCallerVar with
// `--principal-env` while the variable is absent from the environment.
func declareNamedVarUnset() bridgeDeclaration {
	return bridgeDeclaration{
		Args:  []string{bridgePrincipalEnvFlag, bridgeCallerVar},
		Unset: []string{bridgeCallerVar},
	}
}

// command returns the bridge's argv after the binary path:
// `--state-dir <dir> mcp-stdio --mcp-port <port> [declaration flags]`.
func (d bridgeDeclaration) command(stateDir string, mcpPort int) []string {
	args := []string{
		bridgeStateDirFlag, stateDir,
		bridgeSubcommand,
		bridgeMCPPortFlag, strconv.Itoa(mcpPort),
	}
	return append(args, d.Args...)
}

// env returns the bridge's environment over base: base without the
// Unset names, plus Env.
func (d bridgeDeclaration) env(base []string) []string {
	out := make([]string, 0, len(base)+len(d.Env))
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		if !slices.Contains(d.Unset, name) {
			out = append(out, kv)
		}
	}
	return append(out, d.Env...)
}

// spawnBridgeDeclaring is spawnBridge with a caller declaration: the
// same guard, binary, SDK connection and cleanup, with decl's flags on
// the bridge's argv and its variables in the bridge's environment. The
// bridge's stderr is discarded; spawnBridgeCapturingStderr keeps it.
func spawnBridgeDeclaring(t *testing.T, stateDir string, mcpPort int, decl bridgeDeclaration) *bridgeSession {
	t.Helper()
	return spawnBridgeCapturingStderr(t, stateDir, mcpPort, decl, nil)
}

// spawnBridgeCapturingStderr is spawnBridgeDeclaring with the bridge's
// stderr written to stderr (nil discards it, as before). stderr must be
// safe for concurrent use (safeBuffer); its content is complete once
// Session.Close has returned, which waits for the bridge to exit.
func spawnBridgeCapturingStderr(t *testing.T, stateDir string, mcpPort int, decl bridgeDeclaration, stderr *safeBuffer) *bridgeSession {
	t.Helper()
	cmd := bridgeCommand(t, stateDir, mcpPort, decl, stderr)
	transport := &sdk.CommandTransport{Command: cmd, TerminateDuration: bridgeTerminateDuration}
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

// bridgeCommand is the unstarted `recall mcp-stdio` command of the spawn
// seam: the guard, binary, argv, environment, stderr and death signal of
// spawnBridgeCapturingStderr, which connects an SDK client to it. A test
// that speaks raw JSON-RPC to the bridge hands it to an
// sdk.CommandTransport itself (spawnRawBridge).
func bridgeCommand(t *testing.T, stateDir string, mcpPort int, decl bridgeDeclaration, stderr *safeBuffer) *exec.Cmd {
	t.Helper()

	// Port guard: never let an ephemeral 0 cross the process boundary.
	if mcpPort <= 0 {
		t.Fatalf("spawnBridge: refusing to spawn bridge with non-concrete --mcp-port %d; pass the resident harness's resolved MCPPort", mcpPort)
	}

	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}

	// The bridge inherits the global --state-dir flag but does not open
	// the store itself (the resident process owns it); passing it keeps
	// the invocation contract identical across surfaces.
	// The base is serveEnv(), so the bridge, like every recall child,
	// runs with XDG_CONFIG_HOME on the harness config home and
	// RECALL_SECRETS_FILE pinned to empty: it never resolves
	// a developer's config or secrets file. Its sidecar endpoints stay on
	// the closed pin, checked after the declaration's own entries.
	cmd := exec.Command(bin, decl.command(stateDir, mcpPort)...)
	cmd.Env = decl.env(serveEnv())
	testkit.RequireSidecarEnv(t, cmd.Env)
	if stderr != nil {
		cmd.Stderr = stderr
	}
	// The bridge outlives every serve outage and exits only when its stdin
	// closes, so it dies with the test process, which a go test timeout
	// ends without running t.Cleanup.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd
}

// callTool invokes a named tool on a session and returns the raw result,
// fatalling on a transport-level error. Both the HTTP and stdio sessions
// go through it so the two transports are exercised through byte-for-byte
// identical call code — any divergence is in the transport, not the
// harness. Like callToolRaw, it calls again while the stdio bridge answers
// that serve is unavailable, so a bridge's first call, or its first after
// serve came back, gets serve's answer on the same session.
func callTool(t *testing.T, session *sdk.ClientSession, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	res, err := callToolRaw(t, session, name, args)
	if err != nil {
		t.Fatalf("%s CallTool: %v", name, err)
	}
	return res
}

// TestMCPStdio_HealthyParity pins that recall_query, recall_status, and
// recall_annotate return identical decoded results across the HTTP and
// stdio transports against one healthy resident process.
func TestMCPStdio_HealthyParity(t *testing.T) {
	t.Parallel()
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
		// each fresh query mints its own unique v4 request-id, so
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
		// Exact scalar/text equality: the whole availability
		// snapshot must match field-for-field across transports.
		assertJSONEqual(t, "recall_status snapshot", httpStatus, bridgeStatus)
	})

	t.Run("recall_annotate_error_path", func(t *testing.T) {
		// Deterministic error path (approved): a valid item reference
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
// recall_query and recall_annotate are REFUSING tools: the gate
// sits before their work, so both return IsError=true with a
// byte-identical refusal message on each transport. recall_status is a
// REPORTING tool: it does NOT refuse — it succeeds and REPORTS
// not_operational. So status is asserted for decoded-value parity (the
// down snapshot must match across transports), not error parity. Pinning
// this distinction is the point: the bridge must preserve each tool's
// own down-state contract, not flatten them.
func TestMCPStdio_BackendUnavailableParity(t *testing.T) {
	t.Parallel()
	http, bridge := startBackendDownParityHarness(t)

	// recall_query is a REFUSING tool that ALSO mints a per-fresh-query
	// request-id: the refusal payload is `<reason>\nrequest_id:
	// <uuid>`, and the two transports run independent fresh queries so
	// they legitimately carry DISTINCT ids. Exact-text parity would flake
	// on that by-design distinctness, so recall_query is asserted with a
	// reason-line-pinning parity check that shape-checks both ids and
	// tolerates the value difference (mirrors the HTTP/stdio id-distinct
	// handling in the healthy-parity recall_query case above). recall_
	// annotate is a REFUSING tool with NO id (IngestRefusalError is out of
	// scope), so it stays a byte-identical exact-text parity check.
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
// both attached to the SAME resolved MCP port. The Port guard lives in
// spawnBridge; here we thread the harness's resolved MCPPort — never 0.
//
// The state dir is settled (prepareSettledStateDir): serve starts with no
// queued work, so its chunk worker writes no chunk row into search_fts
// between the HTTP and the bridge call and the two lexical scores compare
// exactly.
func startParityHarness(t *testing.T) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()
	h := prepareSettledStateDir(t)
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

	// Port guard, asserted at the call site too: the resident's resolved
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
// non-nil request_id (minted on every fresh query) whose value is
// a canonical lowercase v4 UUID. Called on BOTH transports before the
// per-request id is normalised out of the cross-transport equality check:
// the two transports run independent fresh queries and so legitimately
// mint DISTINCT ids, but each must still be a valid id, and stripping it
// must not silently pass a page that never carried one.
func assertWellFormedRequestID(t *testing.T, what string, page *core.Page) {
	t.Helper()
	if page.RequestID == nil {
		t.Fatalf("%s: request_id absent; the contract mints one on every fresh query", what)
	}
	if !testkit.WellFormedRequestID(*page.RequestID) {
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

// refusalIDLineSep is the MCP adjacency separator: a refusal's
// reason and its request_id line share one TextContent, newline-joined
// (internal/mcp/server.go).
const refusalIDLineSep = "\nrequest_id: "

// assertRefusalReasonParityDistinctID pins cross-transport parity for a
// REFUSING tool that mints a per-fresh-query request-id. Both
// transports must return IsError=true; the REASON line (everything before
// the adjacent `\nrequest_id: <uuid>` line) must be BYTE-IDENTICAL across
// transports; and BOTH ids must be well-formed v4 UUIDs — but their
// VALUES are allowed to differ, because each transport runs an
// independent fresh query and so legitimately mints a distinct id
// This is the refusal-path analogue of the healthy-parity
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
	if !testkit.WellFormedRequestID(httpID) {
		t.Errorf("%s: HTTP request_id %q is not a canonical lowercase v4 UUID", what, httpID)
	}
	if !testkit.WellFormedRequestID(bridgeID) {
		t.Errorf("%s: stdio bridge request_id %q is not a canonical lowercase v4 UUID", what, bridgeID)
	}
	// The ids are ALLOWED to differ (independent fresh queries); we do not
	// assert equality. The shape checks above are the parity contract.
}

// splitRefusalID splits a refusal payload into its reason line and the
// adjacent request_id value, fatalling if the `\nrequest_id: `
// separator is absent (a fresh-query refusal always carries one).
func splitRefusalID(t *testing.T, what, text string) (reason, id string) {
	t.Helper()
	idx := strings.LastIndex(text, refusalIDLineSep)
	if idx < 0 {
		t.Fatalf("%s: refusal text %q missing adjacent %q line", what, text, refusalIDLineSep)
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

// readRawMCPStatusUntilProbesAnswer shares HTTP/stdio wire decoding and retries.
// It scans every result, compares raw text/structured objects and checks both
// forms before retry classification. Keys include the transport and form.
func readRawMCPStatusUntilProbesAnswer(t *testing.T, ctx context.Context, transport string, read func() (json.RawMessage, error), check func(string, []byte), secrets ...testkit.TestSecret) map[string][]byte {
	t.Helper()
	textKey, structuredKey := transport+" text", transport+" structured"
	unavailable := errors.New(bridgeUnavailableText)
	payloads, err := untilProbesAnswer(t, ctx, func() (map[string][]byte, error) {
		wire, err := read()
		requireStatusNoSecrets(t, transport+" raw status result", wire, secrets...)
		if err != nil {
			requireStatusNoSecrets(t, transport+" status runner error", []byte(err.Error()), secrets...)
			return nil, errors.New("status read failed; error omitted")
		}
		var result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			Structured json.RawMessage `json:"structuredContent"`
		}
		if err := json.Unmarshal(wire, &result); err != nil {
			return nil, err
		}
		if len(result.Content) != 1 || result.Content[0].Type != "text" {
			return nil, errors.New("status needs one text content block")
		}
		text := result.Content[0].Text
		requireStatusNoSecrets(t, textKey, []byte(text), secrets...)
		if result.IsError {
			if transport == "stdio" && strings.HasPrefix(text, bridgeUnavailableText) {
				return nil, unavailable
			}
			return nil, errors.New("status returned a tool error")
		}
		// Compare raw objects before decoding Status, so an unknown
		// or retired field cannot disappear in either representation.
		payloads := map[string][]byte{textKey: []byte(text), structuredKey: result.Structured}
		objects := map[string]map[string]any{}
		for form, raw := range payloads {
			requireStatusNoSecrets(t, form, raw, secrets...)
			var object map[string]any
			if err := json.Unmarshal(raw, &object); err != nil || object == nil {
				return nil, fmt.Errorf("status %s must be a JSON object: %v", form, err)
			}
			objects[form] = object
			check(form, raw)
		}
		if !reflect.DeepEqual(objects[textKey], objects[structuredKey]) {
			return nil, errors.New("status text and structured objects differ")
		}
		return payloads, nil
	}, func(payloads map[string][]byte, err error) string {
		if errors.Is(err, unavailable) {
			return bridgeUnavailableText
		}
		if err != nil {
			return ""
		}
		var st availability.Status
		if err := json.Unmarshal(payloads[textKey], &st); err != nil {
			return ""
		}
		return statusesSign(map[string]availability.Status{transport: st}, connectorBlockMissing)
	})
	if err != nil {
		requireStatusNoSecrets(t, transport+" status error", []byte(err.Error()), secrets...)
		t.Fatalf("%s status failed; output and error omitted", transport)
	}
	return payloads
}

// TestMCPStdio_SlackCredentialStatusParity checks the real bridge's raw
// text and structured status against HTTP and one-shot CLI for the Slack
// callers, including disabled visibility. TestVisibilityMatrix_Roster covers
// the full shared caller roster. A core-prepared Tenant matching the fake
// workspace is persisted before serve starts. The long cycle
// interval holds counts and binding still.
func TestMCPStdio_SlackCredentialStatusParity(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name                         string
		visibility                   testkit.VisibilityFixture
		persisted, disabled, refused bool
	}{
		{name: "enforced", visibility: testkit.VisibilityEmpty()},
		{name: "disabled", visibility: testkit.VisibilityDisabled()},
		{name: "enforced done", persisted: true},
		{name: "disabled done", persisted: true, disabled: true},
		{name: "enforced refusal", persisted: true, refused: true},
		{name: "disabled refusal", persisted: true, disabled: true, refused: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			var srv *testkit.SlackServe
			var callers []slackStatusCaller
			var purge *availability.ConnectorCutoverPurgeStatus
			state := testkit.ConnectorStateOK
			if mode.persisted {
				srv, callers, purge = startPersistedPurgeStatusServe(t, mode.disabled, mode.refused)
				state = string(ingest.ClassAuth)
			} else {
				srv = startSlackStatusServe(t, connectorServeEnv(t), mode.visibility, fakeslack.TeamID, testkit.SlackCycleInterval(dmListWarningCycleInterval))
				callers = slackStatusCallers(t, srv)
			}
			waitSlackEntry(t, t.Context(), srv, callers[0].caller, "successful cycle with all request counts committed", func(e availability.ConnectorStatus) bool {
				counts := requestCountsOf(t, availability.Status{Connectors: []availability.ConnectorStatus{e}}, e.Name, testkit.SecretsTokenKey)
				return e.State == state && (mode.persisted || len(counts) > 0) && maps.Equal(counts, srv.Fake.TokenCounts(testkit.SecretsTokenKey))
			})
			if !mode.persisted {
				purge = completedSlackStatusPurge(t, srv.StateDir)
			}
			for _, c := range callers {
				t.Run(c.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), connectorServeTimeout)
					defer cancel()
					view := slackStatusView{state: state, keys: testkit.ConnectorKeysSlackSucceeded, purge: purge,
						noRequests: mode.persisted,
						tenantID:   fakeslack.TeamID,
						horizon:    slackStatusHorizon, reread: slackStatusReread,
						rescanWindow: slackStatusDefaultRescanWindow, rescanPeriod: slackStatusDefaultRescanPeriod}
					view.readers = []availability.ConnectorCredentialStatus{{Key: testkit.SecretsTokenKey,
						State: testkit.CredentialStateOK, PosterID: testkit.SlackPosterID(fakeslack.UserBot)}}
					if mode.persisted {
						view.purgeLeakValues = purge
						view.tenantID = testkit.StatusTenantID
						view.readers = []availability.ConnectorCredentialStatus{{Key: testkit.SecretsTokenKey, State: testkit.CredentialStateAuth}}
						view.failing = 1
					}
					if c.admin {
						view.keys = testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin)
					}
					cli := assertSlackStatus(t, ctx, srv, c, view)
					if c.admin && !maps.Equal(requestCountsOf(t, cli, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey), srv.Fake.TokenCounts(testkit.SecretsTokenKey)) {
						t.Fatal("admin counts differ from the fake's independent request counters")
					}
					httpSession, err := testkit.DialMCPHTTPCaller(ctx, srv.MCPURL, c.caller)
					if err != nil {
						requireStatusNoSecrets(t, "HTTP status dial error", []byte(err.Error()), append(slackStatusSecrets(srv), c.secret)...)
						t.Fatal("dial HTTP status failed; error omitted")
					}
					defer func() { _ = httpSession.Close() }()
					// assertSlackStatus already compares raw stdio text/structured
					// content with CLI through one bridge. Add raw HTTP parity
					// against that same CLI baseline without another stdio read.
					payloads := readRawMCPStatusUntilProbesAnswer(t, ctx, "http", func() (json.RawMessage, error) {
						return testkit.CallMCPToolRaw(ctx, srv.MCPURL, httpSession, toolStatus, map[string]any{})
					}, func(form string, raw []byte) {
						assertSlackReaderSample(t, form, raw, c.admin, view.readers, view.failing)
						assertStatusTenantSample(t, form, raw, c.admin, view.tenantID)
						assertStatusPurgeSample(t, form, raw, c.admin, view)
					}, append(slackStatusSecrets(srv), c.secret)...)
					statuses := map[string]availability.Status{testkit.StatusSurfaceCLI: cli}
					for form, raw := range payloads {
						var st availability.Status
						if err := json.Unmarshal(raw, &st); err != nil {
							t.Fatalf("%s: decode status: %v", form, err)
						}
						statuses[form] = st
						var top struct {
							Connectors []json.RawMessage `json:"connectors"`
						}
						if err := json.Unmarshal(raw, &top); err != nil || len(top.Connectors) != 1 {
							t.Fatalf("%s: want one connector (err %v)", form, err)
						}
						assertJSONKeys(t, form+" connector", top.Connectors[0], "", view.keys)
					}
					if err := testkit.CheckStatusEquivalence(statuses); err != nil {
						t.Error(err)
					}
				})
			}
			requireStatusNoSecrets(t, "serve output", []byte(srv.Output.String()), slackStatusSecrets(srv)...)
		})
	}
}

// Declared caller values used by the forwarding cases: fixture poster
// IDs. The named-variable value adds an interior space, a tab and a
// non-ASCII byte sequence, all of which an HTTP header value may hold,
// so an exact match proves the bridge sends the value unchanged.
const (
	bridgeLiteralCaller  = testkit.PosterPagingWorkMultiID
	bridgeNamedVarCaller = testkit.PosterPagingWorkBotID + " (bot)\tqu\u00e9"
)

// upstreamRequest is one request the recording proxy saw: its method,
// its MCP session ID ("" for a request that opens a session) and every
// value of mcp.PrincipalHeader it carried (nil when absent).
type upstreamRequest struct {
	Method    string
	Session   string
	Principal []string
	Tool      string
	Arguments json.RawMessage
}

// mcpSessionHeader carries a Streamable HTTP session's ID on every request
// after the one that opened the session.
const mcpSessionHeader = "Mcp-Session-Id"

// recordingProxy is a loopback HTTP server between a bridge and the
// resident serve. It records every request it receives and, when it has
// a target, forwards the request unchanged (flushing each response write
// at once, so the standalone event stream flows); with no target it
// answers every request with 502.
type recordingProxy struct {
	srv            *httptest.Server
	mu             sync.Mutex
	seen           []upstreamRequest
	failureRelease <-chan struct{}
}

// startRecordingProxy starts a recording proxy on 127.0.0.1 forwarding
// to target (a base URL), or recording only when target is "". Its
// shutdown is registered in t.Cleanup before any bridge is spawned
// through it, so each bridge's own cleanup runs first.
func startRecordingProxy(t *testing.T, target string) *recordingProxy {
	t.Helper()
	p := &recordingProxy{}
	var forward http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	if target != "" {
		u, err := url.Parse(target)
		if err != nil {
			t.Fatalf("recording proxy target %q: %v", target, err)
		}
		rp := httputil.NewSingleHostReverseProxy(u)
		rp.FlushInterval = -1
		rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, _ error) {
			p.mu.Lock()
			release := p.failureRelease
			p.mu.Unlock()
			if release != nil {
				<-release
			}
			if h, ok := w.(http.Hijacker); ok {
				conn, _, err := h.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusBadGateway)
		}
		forward = rp
	}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values(mcp.PrincipalHeader)
		var call struct {
			Method string `json:"method"`
			Params struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"params"`
		}
		if r.Method == http.MethodPost && r.Body != nil {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "read request", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			_ = json.Unmarshal(body, &call)
		}
		p.mu.Lock()
		p.seen = append(p.seen, upstreamRequest{Method: r.Method, Session: r.Header.Get(mcpSessionHeader), Principal: slices.Clone(values), Tool: call.Params.Name, Arguments: call.Params.Arguments})
		p.mu.Unlock()
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		p.srv.CloseClientConnections()
		p.srv.Close()
	})
	return p
}

// port returns the proxy's loopback port, the bridge's --mcp-port.
func (p *recordingProxy) port(t *testing.T) int {
	t.Helper()
	u, err := url.Parse(p.srv.URL)
	if err != nil {
		t.Fatalf("recording proxy URL %q: %v", p.srv.URL, err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("recording proxy port %q: %v", u.Port(), err)
	}
	return port
}

// requests returns a copy of every request recorded so far.
func (p *recordingProxy) requests() []upstreamRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.seen)
}

// declarationForwardingCase is one way a bridge is started for the
// forwarding test, and the header value every upstream request must
// carry ("" = no request carries the header).
type declarationForwardingCase struct {
	name string
	decl bridgeDeclaration
	want string
}

// TestMCPStdio_DeclarationForwarding pins for the bridge: each
// bridge attaches to one open-mode resident through its own recording
// proxy at its first tool call, after initialize and tools/list, drives
// several tool calls, then closes. Every recorded request carries
// mcp.PrincipalHeader equal to the declared value, once; with no
// declaration, or a named variable unset
// or empty, no request carries the header. The tools/list each bridge
// served is then compared across the cases.
func TestMCPStdio_DeclarationForwarding(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	if harness.MCPPort <= 0 {
		t.Fatalf("harness MCPPort = %d; expected a resolved non-zero port before spawning bridges", harness.MCPPort)
	}

	cases := []declarationForwardingCase{
		{name: "no declaration", decl: bridgeDeclaration{}, want: ""},
		{name: "literal --principal", decl: declareLiteral(bridgeLiteralCaller), want: bridgeLiteralCaller},
		{name: "named variable set", decl: declareNamedVar(bridgeNamedVarCaller), want: bridgeNamedVarCaller},
		{name: "named variable unset", decl: declareNamedVarUnset(), want: ""},
		{name: "named variable empty", decl: declareNamedVar(""), want: ""},
	}
	toolLists := make(map[string]string, len(cases))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proxy := startRecordingProxy(t, harness.MCPURL)
			bridge := spawnBridgeDeclaring(t, harness.StateDir, proxy.port(t), tc.decl)

			tools := listTools(t, "stdio bridge", bridge.Session)
			toolLists[tc.name] = mustMarshal(t, "stdio bridge tools/list", tools)
			driveForwardingCalls(t, bridge.Session)

			// Close the session so the bridge exits and its closing
			// upstream request is recorded too.
			_ = bridge.Session.Close()
			assertUpstreamPrincipal(t, proxy.requests(), tc.want)
		})
	}

	t.Run("tools/list is identical with and without a declaration", func(t *testing.T) {
		base, ok := toolLists[cases[0].name]
		if !ok {
			t.Fatalf("no tools/list recorded for %q", cases[0].name)
		}
		for _, tc := range cases[1:] {
			got, ok := toolLists[tc.name]
			if !ok {
				t.Errorf("no tools/list recorded for %q", tc.name)
				continue
			}
			if got != base {
				t.Errorf("tools/list for %q differs from %q\n--- %s ---\n%s\n--- %s ---\n%s",
					tc.name, cases[0].name, cases[0].name, base, tc.name, got)
			}
		}
		assertNoIdentityInput(t, base)
	})
}

// driveForwardingCalls makes several tool calls through a bridge: status,
// a lexical query, an empty-payload annotate (a deterministic tool
// error) and a poster list. Each must come back as a result, never a
// transport error; the results themselves are other tests' concern.
func driveForwardingCalls(t *testing.T, session *sdk.ClientSession) {
	t.Helper()
	calls := []struct {
		name string
		args map[string]any
	}{
		{toolStatus, map[string]any{}},
		{toolQuery, withDefaultMCPIntent(map[string]any{
			"mode": string(coretype.RetrievalModeLexical),
			"text": testkit.TokenSolo,
		})},
		{toolAnnotate, map[string]any{
			"source":      testkit.SourceSlackfake,
			"external_id": testkit.ItemInfraOncallBoot,
		}},
		{toolPosterList, map[string]any{}},
	}
	for _, c := range calls {
		if res := callTool(t, session, c.name, c.args); res == nil {
			t.Fatalf("%s through the bridge returned no result", c.name)
		}
	}
}

// assertUpstreamPrincipal fails unless reqs holds at least one POST and
// the closing DELETE, and every request carries mcp.PrincipalHeader
// exactly once with value want, or, when want is "", carries no such
// header at all. A failure names the method and the header count, never
// the value.
func assertUpstreamPrincipal(t *testing.T, reqs []upstreamRequest, want string) {
	t.Helper()
	methods := make([]string, len(reqs))
	for i, r := range reqs {
		methods[i] = r.Method
	}
	t.Logf("upstream requests recorded: %v", methods)
	for _, m := range []string{http.MethodPost, http.MethodDelete} {
		if !slices.Contains(methods, m) {
			t.Errorf("no upstream %s recorded (methods %v); the proxy did not see the whole session", m, methods)
		}
	}
	for i, r := range reqs {
		switch {
		case want == "" && len(r.Principal) != 0:
			t.Errorf("request %d (%s) carries %s (%d value(s)); want none with no declaration",
				i, r.Method, mcp.PrincipalHeader, len(r.Principal))
		case want != "" && (len(r.Principal) != 1 || r.Principal[0] != want):
			t.Errorf("request %d (%s) carries %s with %d value(s) (first equals the declared value: %v); want exactly the declared value once",
				i, r.Method, mcp.PrincipalHeader, len(r.Principal), len(r.Principal) > 0 && r.Principal[0] == want)
		}
	}
}

// TestMCPStdio_DeclarationForwardedOnReattach pins across a
// reattach: a bridge declaring a literal caller attaches to serve
// through a recording proxy at its first tool call, serve restarts on
// the same port, and the next call, on the same stdio session, is served
// through a session the bridge attached after the restart. Every request
// the proxy saw carries the declaration once, and that later session's
// requests include POSTs, its standalone stream's GET and its closing
// DELETE.
func TestMCPStdio_DeclarationForwardedOnReattach(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	first, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	proxy := startRecordingProxy(t, first.MCPURL)
	bridge := spawnBridgeDeclaring(t, stateDir, proxy.port(t), declareLiteral(bridgeLiteralCaller))
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))

	if err := first.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}
	if _, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, MCPPort: first.MCPPort}); err != nil {
		t.Fatalf("testkit.StartServe again on port %d: %v", first.MCPPort, err)
	}
	_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))
	// Close the session so the bridge exits and the attached session's
	// closing request is recorded too.
	_ = bridge.Session.Close()

	reqs := proxy.requests()
	assertUpstreamPrincipal(t, reqs, bridgeLiteralCaller)
	var sessions []string
	methods := map[string][]string{}
	for _, r := range reqs {
		if r.Session == "" {
			continue
		}
		if _, seen := methods[r.Session]; !seen {
			sessions = append(sessions, r.Session)
		}
		methods[r.Session] = append(methods[r.Session], r.Method)
	}
	if len(sessions) < 2 {
		t.Fatalf("the proxy saw %d upstream session(s); want another attached after serve restarted", len(sessions))
	}
	last := methods[sessions[len(sessions)-1]]
	for _, m := range []string{http.MethodPost, http.MethodGet, http.MethodDelete} {
		if !slices.Contains(last, m) {
			t.Errorf("the session attached after serve restarted sent no %s (it sent %v)", m, last)
		}
	}
}

// redirectingUpstream is a loopback server between a bridge and its
// upstream. Until redirect is set it forwards every request unchanged to
// its target (or, with no target, answers 502); once set it answers every
// request with a 302 to sink, a second loopback server. Each records the
// mcp.PrincipalHeader values of every request it receives.
type redirectingUpstream struct {
	front, sink *recordingProxy
	redirect    atomic.Bool
}

// startRedirectingUpstream starts the sink, then the front server
// forwarding to target ("" for none). Both shut down at test end.
func startRedirectingUpstream(t *testing.T, target string) *redirectingUpstream {
	t.Helper()
	u := &redirectingUpstream{sink: startRecordingProxy(t, "")}
	location := u.sink.srv.URL + "/mcp"
	forward := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	if target != "" {
		tu, err := url.Parse(target)
		if err != nil {
			t.Fatalf("redirecting upstream target %q: %v", target, err)
		}
		rp := httputil.NewSingleHostReverseProxy(tu)
		rp.FlushInterval = -1

		forward = rp
	}
	front := &recordingProxy{}
	front.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		front.mu.Lock()
		front.seen = append(front.seen, upstreamRequest{Method: r.Method, Principal: slices.Clone(r.Header.Values(mcp.PrincipalHeader))})
		front.mu.Unlock()
		if u.redirect.Load() {
			http.Redirect(w, r, location, http.StatusFound)
			return
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		front.srv.CloseClientConnections()
		front.srv.Close()
	})
	u.front = front
	return u
}

// assertDeclarationStayed fails unless the front server saw at least one
// request carrying exactly the declared value and no request carrying
// anything else, and the sink saw no request at all. Values are never
// shown.
func assertDeclarationStayed(t *testing.T, u *redirectingUpstream, want string) {
	t.Helper()
	declared := 0
	for i, r := range u.front.requests() {
		switch {
		case len(r.Principal) == 1 && r.Principal[0] == want:
			declared++
		default:
			t.Errorf("upstream request %d (%s) carries %d %s value(s), not the declaration once",
				i, r.Method, len(r.Principal), mcp.PrincipalHeader)
		}
	}
	if declared == 0 {
		t.Errorf("no upstream request carried the declaration; the redirect was never reached")
	}
	if reqs := u.sink.requests(); len(reqs) != 0 {
		t.Errorf("the redirect target received %d request(s); want none (the bridge follows no redirect)", len(reqs))
	}
}

// redirectDeadline bounds a bridge whose upstream redirects.
const redirectDeadline = 30 * time.Second

// TestMCPStdio_DeclarationNotRedirected pins that a declaring bridge
// never carries its declaration to another server. The declared value
// is a run-time admin secret, set in the named variable only.
//
//   - at the handshake: the upstream answers every request with 302, so
//     the bridge's dial never completes; a tool call is the bridge's
//     "recall serve unavailable" tool error, stderr reports the failed
//     dial, closing stdin exits 0, and the secret is in neither stderr nor
//     the result;
//   - mid-session: the upstream forwards to a resident serve until a
//     first tool call has attached the bridge's upstream session, then
//     answers every request with 302; the next tool call (the
//     unavailable tool error) and the session's close go through it.
//
// In both, the upstream sees the declaration and the redirect target
// receives no request.
func TestMCPStdio_DeclarationNotRedirected(t *testing.T) {
	t.Parallel()
	t.Run("at the handshake", func(t *testing.T) {
		secret := testkit.NewAdminSecret(t)
		up := startRedirectingUpstream(t, "")
		up.redirect.Store(true)
		var stderr safeBuffer
		bridge := spawnBridgeCapturingStderr(t, t.TempDir(), up.front.port(t), declareNamedVar(secret.Reveal()), &stderr)

		// Once: the call must come back unavailable (callTool would call
		// again until the redirecting upstream answered, which it never
		// does). Its error is not shown, as it may hold the secret.
		res, err := callToolOnce(bridge.Session, toolStatus, map[string]any{})
		if err != nil {
			t.Fatalf("tool call through a redirecting upstream: transport error; want the %q tool error", bridgeUnavailableText)
		}
		// The result is checked for the secret before anything about it is
		// shown, and its text is never shown.
		testkit.AssertNoSecrets(t, "tool result", []byte(mustMarshal(t, "tool result", res)), secret)
		if !res.IsError || !strings.HasPrefix(textOf(res), bridgeUnavailableText) {
			t.Errorf("tool call through a redirecting upstream: is_error %v, text begins %q: %v; want the %q tool error",
				res.IsError, bridgeUnavailableText, strings.HasPrefix(textOf(res), bridgeUnavailableText), bridgeUnavailableText)
		}
		// Closing waits for the bridge to exit, so its stderr is complete;
		// stderr is not shown, as it may hold the secret.
		closeBridgeExpectExit0(t, bridge, nil)
		testkit.AssertNoSecrets(t, "bridge stderr", []byte(stderr.String()), secret)
		if !strings.Contains(stderr.String(), bridgeCannotReachText) {
			t.Errorf("bridge stderr (%d bytes) lacks %q; want the failed dial reported", len(stderr.String()), bridgeCannotReachText)
		}
		assertDeclarationStayed(t, up, secret.Reveal())
	})

	t.Run("mid-session", func(t *testing.T) {
		harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: prepareStateDir(t)})
		if err != nil {
			t.Fatalf("testkit.StartServe: %v", err)
		}
		secret := testkit.NewAdminSecret(t)
		up := startRedirectingUpstream(t, harness.MCPURL)
		var stderr safeBuffer
		bridge := spawnBridgeCapturingStderr(t, harness.StateDir, up.front.port(t), declareNamedVar(secret.Reveal()), &stderr)
		// The bridge dials on its first tool call: this one attaches the
		// upstream session through the front, before the redirect.
		if res := callTool(t, bridge.Session, toolStatus, map[string]any{}); res.IsError {
			t.Fatalf("%s before the redirect returned a tool error; want the session attached", toolStatus)
		}

		before := len(up.front.requests())
		up.redirect.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), toolCallTimeout)
		res, err := bridge.Session.CallTool(ctx, &sdk.CallToolParams{Name: toolStatus, Arguments: map[string]any{}})
		cancel()
		// The call must not succeed through the redirect: the bridge drops
		// the session the 302 broke, cannot dial a new one, and answers
		// with its unavailable tool error.
		if err != nil || res == nil || !res.IsError || !strings.HasPrefix(textOf(res), bridgeUnavailableText) {
			t.Errorf("%s once every upstream request answers 302: err %v, is_error %v; want the %q tool error",
				toolStatus, err != nil, res != nil && res.IsError, bridgeUnavailableText)
		}
		closed := make(chan struct{})
		go func() { _ = bridge.Session.Close(); close(closed) }()
		select {
		case <-closed:
		case <-time.After(redirectDeadline):
			t.Fatalf("the bridge did not exit within %s of its session closing", redirectDeadline)
		}
		if after := len(up.front.requests()); after <= before {
			t.Errorf("no upstream request after the redirect began (%d before, %d after); the redirect was never exercised", before, after)
		}
		testkit.AssertNoSecrets(t, "bridge stderr", []byte(stderr.String()), secret)
		assertDeclarationStayed(t, up, secret.Reveal())
	})
}

// identityInputMarkers are spellings that would mark a tool input as a
// caller identity. No tool may take one: the declaration is the bridge's
// header, which the model can neither see nor set.
var identityInputMarkers = []string{"principal", "caller", "identity"}

// assertNoIdentityInput fails if any tool in a tools/list (as JSON) has
// an input property whose name holds an identity marker, or if the list
// mentions mcp.PrincipalHeader anywhere.
func assertNoIdentityInput(t *testing.T, toolsJSON string) {
	t.Helper()
	if strings.Contains(strings.ToLower(toolsJSON), strings.ToLower(mcp.PrincipalHeader)) {
		t.Errorf("tools/list mentions %s:\n%s", mcp.PrincipalHeader, toolsJSON)
	}
	var tools []struct {
		Name        string `json:"name"`
		InputSchema struct {
			Properties map[string]json.RawMessage `json:"properties"`
		} `json:"inputSchema"`
	}
	if err := json.Unmarshal([]byte(toolsJSON), &tools); err != nil {
		t.Fatalf("decode tools/list: %v\n%s", err, toolsJSON)
	}
	if len(tools) == 0 {
		t.Fatalf("tools/list is empty; want the recall tool set")
	}
	for _, tool := range tools {
		if len(tool.InputSchema.Properties) == 0 && tool.Name != toolStatus {
			t.Errorf("tool %q has no input properties; the identity check would be vacuous", tool.Name)
		}
		for prop := range tool.InputSchema.Properties {
			for _, marker := range identityInputMarkers {
				if strings.Contains(strings.ToLower(prop), marker) {
					t.Errorf("tool %q has input %q, which looks like a caller identity", tool.Name, prop)
				}
			}
		}
	}
}

// bridgeRefusalDeadline caps a refused bridge start. The refusal happens
// before any dial, so this is a hang detector.
const bridgeRefusalDeadline = 30 * time.Second

// bridgeRefusalMarker is the distinctive part of every refused value, so
// an echo of the value in the bridge's output is detectable.
const bridgeRefusalMarker = "U0EXAMPLE09"

// TestMCPStdio_UnrepresentableDeclarationRefused pins the bridge's start
// refusal of a declared value that cannot be an HTTP header value, in
// both forms: exit 1, stderr exactly the "recall: " prefix plus
// mcp.UnrepresentablePrincipalText, nothing on stdout, no echo of the
// value, and no request reaching the target port. A value with interior
// whitespace and non-ASCII bytes is accepted (the forwarding test).
func TestMCPStdio_UnrepresentableDeclarationRefused(t *testing.T) {
	t.Parallel()
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}
	const id = "work:" + bridgeRefusalMarker
	values := []struct {
		name  string
		value string
	}{
		{"line feed", id + "\nX-Injected: 1"},
		{"carriage return", id + "\r"},
		{"escape byte", id + "\x1b[0m"},
		{"delete byte", id + "\x7f"},
		{"leading space", " " + id},
		{"trailing tab", id + "\t"},
	}
	for _, v := range values {
		for _, form := range []struct {
			name string
			decl bridgeDeclaration
		}{
			{"literal", declareLiteral(v.value)},
			{"named variable", declareNamedVar(v.value)},
		} {
			t.Run(v.name+"/"+form.name, func(t *testing.T) {
				proxy := startRecordingProxy(t, "")
				var stdout, stderr bytes.Buffer
				cmd := exec.Command(bin, form.decl.command(t.TempDir(), proxy.port(t))...)
				cmd.Env = form.decl.env(hermeticCLIEnv(t))
				testkit.RequireSidecarEnv(t, cmd.Env)
				cmd.Stdout = &stdout
				cmd.Stderr = &stderr
				if err := cmd.Start(); err != nil {
					t.Fatalf("start recall %s: %v", bridgeSubcommand, err)
				}
				waitErr := ownedWait(t, cmd, bridgeRefusalDeadline)

				if code := bridgeExitCode(waitErr); code != 1 {
					t.Errorf("exit code = %d; want 1", code)
				}
				if out := stdout.String(); out != "" {
					t.Errorf("stdout = %q; want empty (it is the MCP transport)", out)
				}
				if want := testkit.CLIRefusalPrefix + mcp.UnrepresentablePrincipalText + "\n"; stderr.String() != want {
					t.Errorf("stderr = %q; want %q", stderr.String(), want)
				}
				if strings.Contains(stderr.String(), bridgeRefusalMarker) {
					t.Errorf("stderr echoes the declared value: %q", stderr.String())
				}
				if reqs := proxy.requests(); len(reqs) != 0 {
					t.Errorf("refused bridge sent %d request(s) to its target; want none", len(reqs))
				}
			})
		}
	}
}

// noDeclarationTimeout bounds the connector-deployment bridge test.
const noDeclarationTimeout = 3 * time.Minute

// noDeclarationCursorK is the browse page size that mints the open-mode
// cursor: smaller than the browsed channel's item count, so the page has
// a cursor.
const noDeclarationCursorK = 1

// noDeclarationAnnotateTag is the tag of the refused annotate, so the
// call would be a real mutation if the gate let it through.
const noDeclarationAnnotateTag = "bridge-no-declaration"

// TestMCPStdio_NoDeclarationConnectorDeployment pins for the
// bridge: in a connector deployment (the poster-paging state served
// with both fixture instances, connectorServeEnv's fake sidecars) a
// bridge with no declaration starts normally. recall_query, fresh and
// continuing a real cursor, and both membership reads return
// core.RefusalCallerIdentityMissing as a tool error, and
// recall_annotate, admin only, core.RefusalAdminCallerRequired,
// and recall_topic_usage core.RefusalAcceptedCallerIdentityRequired;
// recall_poster_list, recall_poster_get and recall_status succeed.
//
// The poster-paging directory holds instance data from the start, so it
// is never open and cannot mint a query cursor itself. The cursor comes
// from an open directory (mintOpenModeCursor); cursors are not bound to
// a directory, and the gate refuses before a cursor is decoded.
func TestMCPStdio_NoDeclarationConnectorDeployment(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), noDeclarationTimeout)
	defer cancel()

	openCursor := mintOpenModeCursor(t, ctx, env)
	st := testkit.PreparePosterPagingState(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: env, Connectors: &st.Connectors, Visibility: ptr(testkit.VisibilityEmpty())})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	assertLatch(t, ctx, st.StateDir, true, "after serve started with configured instances")
	bridge := spawnBridge(t, srv.StateDir, srv.MCPPort)
	topicUsage, err := testkit.TopicOperationFor(testkit.TopicOpUsage)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}

	refused := []struct {
		name string
		tool string
		args map[string]any
		want string
	}{
		{"recall_query fresh", toolQuery, withDefaultMCPIntent(map[string]any{
			"mode":   string(coretype.RetrievalModeBrowse),
			"source": testkit.PosterPagingInstanceWork,
			"scope":  testkit.PosterPagingWorkChannel,
		}), core.RefusalCallerIdentityMissing},
		{"recall_query cursor", toolQuery, map[string]any{"cursor": openCursor}, core.RefusalCallerIdentityMissing},
		{"recall_annotate", toolAnnotate, map[string]any{
			"source":      testkit.PosterPagingInstanceWork,
			"external_id": testkit.PosterPagingMsgWorkBot,
			"tags":        []string{noDeclarationAnnotateTag},
		}, core.RefusalAdminCallerRequired},
		{"recall_poster_conversations", toolPosterConversations, map[string]any{
			string(core.PosterParamPosterID): testkit.PosterPagingWorkBotID,
		}, core.RefusalCallerIdentityMissing},
		{"recall_conversation_members", toolConversationMembers, map[string]any{
			string(core.PosterParamConversation): testkit.PosterPagingInstanceWork + ":" + testkit.PosterPagingWorkChannel,
		}, core.RefusalCallerIdentityMissing},
		{"recall_topic_usage", topicUsage.Tool, map[string]any{}, core.RefusalAcceptedCallerIdentityRequired},
	}
	for _, c := range refused {
		t.Run(c.name+" is refused", func(t *testing.T) {
			res := callTool(t, bridge.Session, c.tool, c.args)
			if !res.IsError {
				t.Fatalf("%s returned success; want the %q tool error. text=%q", c.tool, c.want, textOf(res))
			}
			if got := textOf(res); got != c.want {
				t.Errorf("%s error text = %q; want %q", c.tool, got, c.want)
			}
		})
	}

	t.Run("recall_poster_list succeeds", func(t *testing.T) {
		res := callPosterTool(t, "stdio bridge", bridge.Session, toolPosterList, map[string]any{})
		if res.IsError {
			t.Fatalf("%s returned IsError=true: %s", toolPosterList, textOf(res))
		}
		var page core.PosterPage
		if err := json.Unmarshal([]byte(textOf(res)), &page); err != nil {
			t.Fatalf("decode %s page: %v\n--- payload ---\n%s", toolPosterList, err, textOf(res))
		}
		if len(page.Results) == 0 {
			t.Errorf("%s page is empty; want the fixture's posters", toolPosterList)
		}
	})

	t.Run("recall_poster_get succeeds", func(t *testing.T) {
		args := map[string]any{string(core.PosterParamPosterID): testkit.PosterPagingWorkBotID}
		res := callPosterTool(t, "stdio bridge", bridge.Session, toolPosterGet, args)
		if res.IsError {
			t.Fatalf("%s returned IsError=true: %s", toolPosterGet, textOf(res))
		}
		if !strings.Contains(textOf(res), testkit.PosterPagingWorkBotID) {
			t.Errorf("%s result does not name %q: %s", toolPosterGet, testkit.PosterPagingWorkBotID, textOf(res))
		}
	})

	t.Run("recall_status succeeds", func(t *testing.T) {
		_ = decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{}))
	})
}

// mintOpenModeCursor runs one CLI browse of a testkit corpus channel in
// a fresh open directory (the testkit corpus only) and returns the
// page's cursor.
func mintOpenModeCursor(t *testing.T, ctx context.Context, env []string) string {
	t.Helper()
	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	open, err := testkit.NewCLIOnlyHarness(h.StateDir, env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	k := noDeclarationCursorK
	page, err := testkit.RunCLI(ctx, open, testkit.SurfaceRequest{
		Mode:   string(coretype.RetrievalModeBrowse),
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	if err != nil {
		t.Fatalf("open-mode browse query: %v", err)
	}
	if page.NextCursor == nil || *page.NextCursor == "" {
		t.Fatalf("open-mode browse page has no cursor (has_more=%v); want one to continue", page.HasMore)
	}
	return *page.NextCursor
}
