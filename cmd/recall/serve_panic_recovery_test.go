package main

// Per-request panic containment on the resident `recall serve` MCP surface
// (b.f74). Scope: a panic raised while serving one tools/call, in a
// registered tool handler or in the rejection recorder the dispatch
// middleware calls for an unknown tool name, must be contained to THAT
// request. The caller gets a response that carries neither the panic value
// nor the stack. The diagnostics writer gets exactly one entry with both,
// and the resident process keeps serving the next request instead of taking
// the shared service down.
//
// # What is exercised
//
// The server is assembled the way serve.go's RunE assembles it: a real
// serve.Runtime opened on a temp state dir, the SR-8 availability provider
// bound onto rt.Availability AND threaded into buildMCPDeps (the two sites
// RunE binds availProbes to), mcp.New over those Deps, and serve.NewHost
// driving the Streamable HTTP listener on an ephemeral loopback port. The
// diagnostics writer handed to buildMCPDeps (stderr in RunE) is a buffer the
// scenario reads back. The client is the SDK Streamable HTTP client
// (testkit.DialMCPHTTP). Two things are substituted, each a switch that
// panics while armed:
//
//   - The availability provider. Each tool's real closure consults it
//     synchronously on the handler goroutine (recall_query via
//     core.QueryPage's pre-dispatch gate, recall_annotate via
//     core.Annotate's ingest gate, recall_status via core.Status), so the
//     injected panic unwinds through the real handler, SDK dispatch, and
//     transport stack. It stands in for any core-path panic; b.e4t's
//     makeslice at a huge max_total was one.
//   - The rejection recorder RunE builds when the query log is on. An
//     unknown tool name makes the dispatch middleware record outside any
//     tool handler, so only the recorder's own guard can contain that
//     panic.
//
// # Why a child process
//
// go-sdk v1.8.0 runs each tool handler on a goroutine it spawns itself
// (internal/jsonrpc2 Connection.handleAsync), not on net/http's per-request
// goroutine, so net/http's per-connection recover does not apply and an
// unrecovered handler panic terminates the process. In-process, that would
// kill this test binary and every test after it. Each case therefore
// re-executes the test binary as a child that runs the scenario; the parent
// asserts the child finished cleanly and otherwise reports the crash, with
// the panic excerpt, as an ordinary failure. The children run in parallel,
// one per subtest. Each child's TMPDIR and HOME point into its subtest's
// t.TempDir(), so a crashed child's state dir is still removed. The child
// never calls isolate(): the parent calls it once on the top-level test and
// the child inherits the fake-embedder env.
//
// # Out of scope
//
//   - The real availability.Probes. Its probes run on goroutines of their
//     own, which recover separately. That is pinned by
//     internal/availability/probes_test.go, and the resident provider's log
//     wiring by internal/serve/runtime_probes_test.go.
//   - Recorder panics at the schema and handler hook sites. They run inside
//     the guarded tool handler, and internal/mcp/recover_test.go pins them
//     in process.
//   - Startup, ingest, worker, upgrade, and Slack-tail paths, where crashing
//     is the intended posture.
//   - The mcp-stdio bridge: it carries no tool logic and forwards tools/call
//     to this same surface.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// toolPanicChildEnvVar names the case a re-executed child runs. It is
	// set only in the child's environment, never in the parent's.
	toolPanicChildEnvVar = "RECALL_TEST_TOOL_PANIC_CASE"

	// injectedRequestPanic is the value an armed switch panics with. The
	// parent keys crash detection on it so an unrelated child failure is
	// never misreported as this bug.
	injectedRequestPanic = "b.f74: injected per-request panic"

	// panicSiteFrame is how raiseInjectedPanic appears in a goroutine stack.
	// The logged entry must contain it: it shows the stack was taken while
	// the panicking frames were still live.
	panicSiteFrame = "/cmd/recall.raiseInjectedPanic("

	// toolPanicChildOK is logged by a child that completed the scenario.
	// Exit status 0 alone would also accept a child whose -test.run matched
	// nothing.
	toolPanicChildOK = "tool-panic child: server survived"

	// mcpAnnotateTool / mcpStatusTool are the registered wire names
	// (testkit exports only the query tool's name). mcpUnknownTool is a
	// hallucinated name no tool is registered under.
	mcpAnnotateTool = "recall_annotate"
	mcpStatusTool   = "recall_status"
	mcpUnknownTool  = "recall_hallucinated"

	toolPanicCallTimeout  = 15 * time.Second
	toolPanicBindTimeout  = 5 * time.Second
	toolPanicChildTimeout = 60 * time.Second
	// toolPanicChildKill is the parent's backstop; it exceeds the child's
	// own -test.timeout so a hung child dumps its goroutines before it is
	// killed.
	toolPanicChildKill = toolPanicChildTimeout + 30*time.Second
)

// toolPanicCase is one tools/call that panics while its switch is armed.
// For a registered tool, args are valid, so the call clears schema and
// handler validation and reaches the bound closure.
type toolPanicCase struct {
	name string
	tool string
	args map[string]any
	// queryLogOn mirrors RunE's RECALL_QUERY_LOG gate: on builds a
	// rejection recorder, which installs the dispatch-rejection receiving
	// middleware; off leaves it uninstalled. Recovery must hold in both
	// middleware chains.
	queryLogOn bool
	// recorderPanics arms the rejection recorder instead of the provider.
	// It needs queryLogOn and an unregistered tool, so the call is
	// rejected at dispatch and recorded outside any tool handler.
	recorderPanics bool
}

func toolPanicCases() []toolPanicCase {
	query := map[string]any{"intent": testkit.DefaultMCPIntent}
	return []toolPanicCase{
		{name: "recall_query panic, query log on", tool: testkit.MCPQueryToolName, args: query, queryLogOn: true},
		{name: "recall_query panic, query log off", tool: testkit.MCPQueryToolName, args: query, queryLogOn: false},
		{name: "recall_annotate panic", tool: mcpAnnotateTool, args: map[string]any{"item_id": 1, "tags": []string{"b-f74-probe"}}, queryLogOn: true},
		{name: "recall_status panic", tool: mcpStatusTool, args: map[string]any{}, queryLogOn: true},
		{name: "rejection recorder panic on an unknown tool", tool: mcpUnknownTool, args: query, queryLogOn: true, recorderPanics: true},
	}
}

// TestServeMCPToolPanicIsContainedToRequest pins b.f74. For each case, the
// panicking request must (b) be answered, not dropped. A tool-handler panic
// gets the generic internal-error IsError result (SR-4.3 invariant (1): no
// Go error). A recorder panic leaves the SDK's unknown-tool error
// unchanged. Neither response may carry the panic value or stack. Those go
// to the diagnostics writer as exactly one entry. The request must also (a)
// leave the resident server up, so a normal recall_query on the same
// session afterwards succeeds. A crash of the serve process fails the case
// with the child's panic excerpt.
func TestServeMCPToolPanicIsContainedToRequest(t *testing.T) {
	cases := toolPanicCases()
	if name := os.Getenv(toolPanicChildEnvVar); name != "" {
		for _, tc := range cases {
			if tc.name == name {
				runToolPanicScenario(t, tc)
				return
			}
		}
		t.Fatalf("%s=%q names no case", toolPanicChildEnvVar, name)
	}

	// isolate's t.Setenv is on the top-level test, so the parallel subtests
	// can share it: Go only denies t.Parallel to the test that set the env.
	// The env stays set until every subtest finishes.
	isolate(t)
	top := t.Name()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out, err := runToolPanicChild(t, top, tc.name)
			if err == nil && strings.Contains(out, toolPanicChildOK) {
				return
			}
			if strings.Contains(out, "panic: "+injectedRequestPanic) {
				t.Fatalf("recall serve crashed: the panic in the %s request was not recovered, "+
					"so the resident process died instead of failing one request (child: %v)\n%s",
					tc.tool, err, panicFrames(out, "panic: "+injectedRequestPanic, 40))
			}
			t.Fatalf("tool-panic child did not complete (child: %v)\n%s", err, lastLines(out, 60))
		})
	}
}

// runToolPanicChild re-executes this test binary with only the top-level
// test selected and the case named in the environment, returning its
// combined output. TMPDIR and HOME are redirected into this subtest's own
// t.TempDir()s, so concurrent children share no scratch and every child
// t.TempDir() is removed even when the child crashes.
func runToolPanicChild(t *testing.T, top, caseName string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), toolPanicChildKill)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0],
		"-test.run=^"+regexp.QuoteMeta(top)+"$",
		"-test.count=1",
		"-test.v",
		"-test.timeout="+toolPanicChildTimeout.String(),
	)
	cmd.Env = append(os.Environ(),
		toolPanicChildEnvVar+"="+caseName,
		"TMPDIR="+t.TempDir(),
		"HOME="+t.TempDir(),
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		err = fmt.Errorf("killed after %s: %w", toolPanicChildKill, err)
	}
	return string(out), err
}

// runToolPanicScenario is the child body: assemble the serve MCP stack,
// fire the panicking call, then prove the server still serves.
func runToolPanicScenario(t *testing.T, tc toolPanicCase) {
	stateDir, err := config.ResolveStateDir(filepath.Join(t.TempDir(), "s"))
	if err != nil {
		t.Fatalf("resolve state dir: %v", err)
	}
	rt, err := serve.OpenRuntime(context.Background(), stateDir, io.Discard)
	if err != nil {
		t.Fatalf("OpenRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	// Resolve the deployment as RunE does. No instance is configured, so
	// it resolves open; a zero Deployment would refuse query and annotate.
	if _, err := rt.ResolveDeployment(context.Background(), core.DeploymentConfig{}); err != nil {
		t.Fatalf("ResolveDeployment: %v", err)
	}

	// Bind the provider at the same two sites RunE binds availProbes.
	prov := &panicSwitchProvider{}
	prov.armed.Store(!tc.recorderPanics)
	rt.Availability = prov
	var recorderArmed atomic.Bool
	recorderArmed.Store(tc.recorderPanics)
	var record mcp.RejectionRecorderFunc
	if tc.queryLogOn {
		record = func(core.RejectionClass, string, json.RawMessage, string) {
			if recorderArmed.Load() {
				raiseInjectedPanic()
			}
		}
	}
	diag := &testkit.SafeBuffer{}
	srv := mcp.New(0, buildMCPDeps(rt, prov, diag, tc.queryLogOn, record))

	runCtx, stop := context.WithCancel(context.Background())
	hostDone := make(chan struct{})
	var hostErr error
	go func() {
		defer close(hostDone)
		hostErr = serve.NewHost(DefaultHostShutdownTimeout, srv).Run(runCtx)
	}()
	t.Cleanup(func() {
		stop()
		<-hostDone
	})
	addr := awaitMCPAddr(t, srv, hostDone, &hostErr, toolPanicBindTimeout)

	dialCtx, cancelDial := context.WithTimeout(context.Background(), toolPanicCallTimeout)
	defer cancelDial()
	session, err := testkit.DialMCPHTTP(dialCtx, "http://"+addr)
	if err != nil {
		t.Fatalf("dial MCP: %v", err)
	}
	defer func() { _ = session.Close() }()

	// (b) The panicking request is ANSWERED, with its usual shape and no
	// panic detail, and the panic is logged once, with its stack.
	res, err := callToolBounded(session, tc.tool, tc.args)
	if tc.recorderPanics {
		assertUnknownToolError(t, tc.tool, err)
		assertOnePanicEntry(t, diag.String(), string(core.RejectionMCPDispatch), tc.tool)
	} else {
		assertInternalToolError(t, tc.tool, res, err)
		assertOnePanicEntry(t, diag.String(), tc.tool)
	}

	// (a) The server survived: a normal query on the same session succeeds.
	prov.armed.Store(false)
	recorderArmed.Store(false)
	res, err = callToolBounded(session, testkit.MCPQueryToolName, map[string]any{"intent": testkit.DefaultMCPIntent})
	if err != nil {
		t.Fatalf("follow-up %s after a %s panic: %v", testkit.MCPQueryToolName, tc.tool, err)
	}
	if res.IsError {
		t.Fatalf("follow-up %s after a %s panic returned IsError=true: %+v", testkit.MCPQueryToolName, tc.tool, res.Content)
	}
	if n := strings.Count(diag.String(), injectedRequestPanic); n != 1 {
		t.Fatalf("diagnostics carry %d panic entries after the follow-up, want still 1:\n%s", n, diag.String())
	}
	t.Log(toolPanicChildOK)
}

// assertInternalToolError asserts a tool-handler panic was answered with
// the generic internal-error IsError result and a nil Go error, with no
// panic value or stack anywhere in the result.
func assertInternalToolError(t *testing.T, tool string, res *sdk.CallToolResult, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: panicking request got a Go error %v; want an IsError tool result (SR-4.3 invariant (1))", tool, err)
	}
	if !res.IsError {
		t.Fatalf("%s: panicking request reported success; want an IsError tool result", tool)
	}
	var text string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			text += tc.Text
		}
	}
	if !strings.HasPrefix(text, tool+": ") || !strings.Contains(text, "internal error") {
		t.Errorf("%s: panic answered with %q; want the %q-prefixed internal-error text", tool, text, tool+": ")
	}
	wire, merr := json.Marshal(res)
	if merr != nil {
		t.Fatalf("%s: marshal result: %v", tool, merr)
	}
	for _, leak := range []string{injectedRequestPanic, panicSiteFrame, "goroutine "} {
		if strings.Contains(string(wire), leak) {
			t.Errorf("%s: result leaks %q to the client: %s", tool, leak, wire)
		}
	}
}

// assertUnknownToolError asserts a request for an unregistered tool whose
// recording panicked still got the SDK's unknown-tool JSON-RPC error,
// untouched by the panic.
func assertUnknownToolError(t *testing.T, tool string, err error) {
	t.Helper()
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		t.Fatalf("%s: want the unknown-tool JSON-RPC error, got %v", tool, err)
	}
	if !strings.Contains(wire.Message, tool) {
		t.Errorf("%s: JSON-RPC error %q does not name the unknown tool", tool, wire.Message)
	}
	for _, leak := range []string{injectedRequestPanic, panicSiteFrame, "internal error"} {
		if strings.Contains(err.Error(), leak) {
			t.Errorf("%s: unknown-tool error %q carries %q; the recorder panic must not change it", tool, err, leak)
		}
	}
}

// assertOnePanicEntry asserts diag holds exactly one recovered-panic
// entry, whose header line names every string in site and whose stack
// reaches the panic site.
func assertOnePanicEntry(t *testing.T, diag string, site ...string) {
	t.Helper()
	if n := strings.Count(diag, injectedRequestPanic); n != 1 {
		t.Fatalf("diagnostics carry %d panic entries, want exactly 1:\n%s", n, diag)
	}
	i := strings.Index(diag, injectedRequestPanic)
	start := strings.LastIndex(diag[:i], "\n") + 1
	header, stack, _ := strings.Cut(diag[start:], "\n")
	for _, s := range site {
		if !strings.Contains(header, s) {
			t.Errorf("panic entry header %q does not name %q", header, s)
		}
	}
	if !strings.Contains(stack, panicSiteFrame) {
		t.Errorf("panic entry has no stack reaching %q:\n%s", panicSiteFrame, diag[start:])
	}
}

// raiseInjectedPanic is the named frame every injected panic comes from.
func raiseInjectedPanic() { panic(injectedRequestPanic) }

// panicSwitchProvider is the core.StatusProvider bound where RunE binds
// availProbes. Armed, every method panics with injectedRequestPanic on the
// calling handler goroutine; disarmed, it reports both paths operational so
// the real closures run to completion.
type panicSwitchProvider struct{ armed atomic.Bool }

var _ core.StatusProvider = (*panicSwitchProvider)(nil)

func (p *panicSwitchProvider) tripIfArmed() {
	if p.armed.Load() {
		raiseInjectedPanic()
	}
}

func (p *panicSwitchProvider) QueryRefusalReason(context.Context) (string, bool) {
	p.tripIfArmed()
	return "", false
}

func (p *panicSwitchProvider) QueryVerdict(context.Context) availability.QueryVerdict {
	p.tripIfArmed()
	return availability.QueryVerdict{}
}

func (p *panicSwitchProvider) IngestRefusalReason(context.Context) (string, bool) {
	p.tripIfArmed()
	return "", false
}

func (p *panicSwitchProvider) Status(context.Context) availability.Status {
	p.tripIfArmed()
	up := availability.PathStatus{State: availability.StateOperational}
	return availability.Status{Query: up, Ingest: up}
}

// awaitMCPAddr polls until the MCP listener is bound, failing if the host
// exits first or the bind budget elapses. The caller passes the budget:
// the tool-panic child keeps toolPanicBindTimeout inside its own
// -test.timeout, and a test in the main suite passes a minute-long
// backstop (bridgeWaitDeadline) that host load cannot use up.
func awaitMCPAddr(t *testing.T, srv *mcp.Server, hostDone <-chan struct{}, hostErr *error, budget time.Duration) string {
	t.Helper()
	deadline := time.After(budget)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if addr := srv.Addr(); addr != "" {
			return addr
		}
		select {
		case <-hostDone:
			t.Fatalf("serve host exited before the MCP surface bound: %v", *hostErr)
		case <-deadline:
			t.Fatalf("MCP surface did not bind within %s", budget)
		case <-tick.C:
		}
	}
}

func callToolBounded(s *sdk.ClientSession, name string, args map[string]any) (*sdk.CallToolResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), toolPanicCallTimeout)
	defer cancel()
	return s.CallTool(ctx, &sdk.CallToolParams{Name: name, Arguments: args})
}

// panicFrames returns up to n lines of the crash report starting at
// marker, keeping the panic line and function frames (ending with the
// "created by" line that names the goroutine's spawner) and dropping the
// tab-indented file:line lines.
func panicFrames(out, marker string, n int) string {
	if i := strings.Index(out, marker); i >= 0 {
		out = out[i:]
	}
	var kept []string
	for _, line := range strings.Split(out, "\n") {
		if line == "" || strings.HasPrefix(line, "\t") {
			continue
		}
		if len(kept) == n {
			kept = append(kept, "...")
			break
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// lastLines returns the final n lines of out.
func lastLines(out string, n int) string {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) > n {
		lines = append([]string{"..."}, lines[len(lines)-n:]...)
	}
	return strings.Join(lines, "\n")
}
