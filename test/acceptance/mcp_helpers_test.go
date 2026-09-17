package acceptance

// Shared MCP-client-over-unix-socket helpers for the E10 Task 2 MCP
// acceptance suites (t3.o7w.w7.kw.an — recall_query behavior;
// t3.o7w.w7.kw.y1 — recall_annotate behavior). Owned by tw-query.
//
// The helpers here layer on top of serve_lifecycle_test.go's binary
// harness (requireRecallBin / startServe / prepareStateDir /
// pickFreePort / waitForReadiness / mcp.SocketPath). What they add:
//
//   - dialMCP: launch `recall serve` against a testkit state dir,
//     wait for both surfaces to come up, dial the unix socket, hand
//     back an initialized *sdk.ClientSession, and register t.Cleanup
//     that closes the session and drains the subprocess. Every MCP
//     test uses this — the SDK client is not usable until the socket
//     transport is connected AND the initialize handshake has
//     succeeded, and Connect() drives both.
//
//   - callRecallQuery / callRecallAnnotate: thin wrappers around
//     sdk.ClientSession.CallTool that carry the tool's argument
//     shape as a generic map so the tests do not have to import the
//     server-side arg types (those live in an internal package).
//
//   - parsePage / parseAnnotateResult: decode the tool's TextContent
//     JSON into the shared core.Page / core.AnnotateResult shapes.
//     Per internal/mcp/render.go the server writes byte-identical
//     JSON into StructuredContent and TextContent; we parse the text
//     form so we exercise the fallback path a minimal MCP client
//     would take (and avoid a second decode step out of `any`).
//
// The subprocess launch model is deliberate: the transport under
// test IS the unix socket wired inside the resident `recall serve`
// process. Building an in-process SDK server would sidestep exactly
// the code path the E10 Task 2 tickets pin.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os/exec"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// mcpTest bundles the transport-layer artifacts each MCP test needs.
// Fields are exported so a test can, e.g., inspect the subprocess's
// buffered output on failure without another helper.
type mcpTest struct {
	StateDir   string
	SocketPath string
	Session    *sdk.ClientSession
	Cmd        *exec.Cmd
	Output     *safeBuffer
}

// mcpClientDialTimeout bounds the socket dial and initialize
// handshake. The socket has already been proven reachable by
// waitForReadiness; this budget is the SDK-side round-trip.
const mcpClientDialTimeout = 5 * time.Second

// mcpSubprocessShutdown bounds how long we wait for the subprocess
// to exit during t.Cleanup after SIGTERM. Mirrors serveShutdownTimeout
// intent but a bit tighter — no in-flight work at cleanup time.
const mcpSubprocessShutdown = 15 * time.Second

// startMCPServe launches `recall serve` against a testkit-prepared
// state dir, waits for both surfaces to come up, dials the MCP
// unix socket via an sdk.IOTransport backed by the raw conn, and
// runs the initialize handshake. The returned mcpTest carries the
// live *sdk.ClientSession plus enough context for a failure post-
// mortem. t.Cleanup tears down the session and the subprocess.
//
// The state dir is prepared via testkit.Load with h.Close() called
// before the subprocess starts so SQLite is not double-opened —
// matching the discipline in serve_lifecycle_test.go's
// prepareStateDir helper.
func startMCPServe(t *testing.T, opts ...testkit.Options) *mcpTest {
	t.Helper()
	h := testkit.Load(t, opts...)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	restPort := pickFreePort(t)
	socketPath := mcp.SocketPath(stateDir)

	// Detached ctx: we drive shutdown deterministically in t.Cleanup
	// via SIGTERM rather than by parent-ctx cancel — the ctx-cancel
	// path in startServe would race the CallTool sequences.
	cmd, buf := startServe(t, context.Background(), stateDir, restPort)

	if err := waitForReadiness(restPort, socketPath, serveReadinessTimeout); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("%v\n--- subprocess output ---\n%s", err, buf.String())
	}

	session, err := dialMCPSocket(t, socketPath)
	if err != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		t.Fatalf("dial MCP socket %q: %v\n--- subprocess output ---\n%s",
			socketPath, err, buf.String())
	}

	mt := &mcpTest{
		StateDir:   stateDir,
		SocketPath: socketPath,
		Session:    session,
		Cmd:        cmd,
		Output:     buf,
	}
	t.Cleanup(func() { mt.teardown(t) })
	return mt
}

// teardown closes the SDK session (best-effort — a failed session
// close should not mask a genuine test error) and signals the
// subprocess to exit. Bounded by mcpSubprocessShutdown so a wedged
// server never hangs `go test`.
func (mt *mcpTest) teardown(t *testing.T) {
	t.Helper()
	if mt.Session != nil {
		_ = mt.Session.Close()
	}
	if mt.Cmd == nil || mt.Cmd.ProcessState != nil {
		return
	}
	_ = mt.Cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- mt.Cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(mcpSubprocessShutdown):
		_ = mt.Cmd.Process.Kill()
		<-done
		t.Logf("mcp subprocess did not exit within %s; killed\n--- subprocess output ---\n%s",
			mcpSubprocessShutdown, mt.Output.String())
	}
}

// dialMCPSocket dials the unix socket and drives the SDK client's
// initialize handshake, mirroring the server's IOTransport-over-
// net.Conn wiring in internal/mcp/transport.go. Returns a live
// *sdk.ClientSession.
func dialMCPSocket(t *testing.T, socketPath string) (*sdk.ClientSession, error) {
	t.Helper()
	conn, err := net.DialTimeout("unix", socketPath, 2*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	// The SDK closes the transport when the session closes; wrap the
	// conn so the reader and writer halves cannot each independently
	// close the underlying fd. The transport package uses the same
	// discipline server-side.
	transport := &sdk.IOTransport{
		Reader: io.NopCloser(conn),
		Writer: nopWriteCloseConn{conn},
	}
	client := sdk.NewClient(&sdk.Implementation{
		Name:    "recall-acceptance-client",
		Version: "0.1.0",
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), mcpClientDialTimeout)
	defer cancel()
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("connect: %w", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return session, nil
}

// nopWriteCloseConn wraps a net.Conn so its Close call on the SDK's
// io.WriteCloser side is a no-op — the raw conn is closed exactly
// once via the t.Cleanup registered in dialMCPSocket.
type nopWriteCloseConn struct{ net.Conn }

func (nopWriteCloseConn) Close() error { return nil }

// callRecallQuery invokes the recall_query tool with the given
// argument map and returns the raw CallToolResult. Callers that
// expect success typically pass it through decodePage; error-flow
// callers assert on Result.IsError + Content directly.
func callRecallQuery(t *testing.T, mt *mcpTest, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := mt.Session.CallTool(ctx, &sdk.CallToolParams{
		Name:      "recall_query",
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("recall_query CallTool: %v\n--- subprocess output ---\n%s",
			err, mt.Output.String())
	}
	return res
}

// decodePage extracts the JSON page envelope from a successful
// recall_query result. Reads the (first) TextContent block — the
// server renders StructuredContent and TextContent from the same
// json.MarshalIndent(page) call so either yields byte-identical
// bytes; parsing the text form covers the fallback path a minimal
// MCP client would take.
func decodePage(t *testing.T, res *sdk.CallToolResult) *core.Page {
	t.Helper()
	if res.IsError {
		t.Fatalf("recall_query returned IsError=true: %s", textOf(res))
	}
	body := textOf(res)
	if body == "" {
		t.Fatalf("recall_query: expected non-empty TextContent; got none")
	}
	var page core.Page
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Fatalf("decode page JSON: %v\n--- payload ---\n%s", err, body)
	}
	return &page
}

// textOf returns the concatenation of every TextContent block on
// the result. Both the success and error paths of recall_query
// emit a single TextContent; a future multi-block shape is handled
// gracefully rather than silently truncated.
func textOf(res *sdk.CallToolResult) string {
	var out string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out += tc.Text
		}
	}
	return out
}
