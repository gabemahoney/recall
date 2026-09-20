package testkit

// Cross-surface query runner (SR-10.2, E10 Task 4 subtask s5). Exported
// infrastructure that lets an acceptance test drive one SurfaceRequest
// through the CLI (subprocess), REST (loopback POST), and MCP (SDK
// client over loopback Streamable HTTP) surfaces against the SAME
// resident `recall serve` process, then structurally compare the
// *core.Page each returned.
//
// # Shape and forward compatibility (see queryrunner.go)
//
// The E2 core-executor runner in queryrunner.go pins the extension
// rule: E10 adds surface executors in a new file, never a rewrite of
// the core file. This file is that new file. The three surface
// executors here (RunCLI, RunREST, RunMCP) each accept a SurfaceRequest
// and return a *core.Page — decoded into the shared envelope shape so a
// caller can diff structurally rather than by wire form. CheckEquivalence
// consumes the map of surface-name → *core.Page and reports divergence.
//
// # Assertions and control flow
//
// Nothing in this file asserts via testing.TB.Fatalf on wire behaviour:
// the executors return (page, err) so a test can pin its own diagnostic.
// The one place we accept a testing.TB is for build-cache warmup and
// t.Cleanup wiring — consistent with the rest of testkit (see Load).
//
// # SQLite discipline
//
// Load holds the store handle open; the serve subprocess opens the
// same SQLite file. The store uses WAL journal mode (see
// internal/store/store_test.go TestOpen_JournalModeIsWAL) which lets
// concurrent readers run against the last-committed snapshot without
// blocking a writer. Callers who prefer belt-and-braces close the
// Load-side Handle (via Handle.Close) before StartServe — see
// test/acceptance/serve_lifecycle_test.go's prepareStateDir for the
// pattern. StartServe does not close a Load handle for you; that would
// hide the caller's own lifecycle mistake.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/rest"
)

// Default readiness / shutdown timeouts. Mirrored from the acceptance
// suite's serve_lifecycle_test.go constants so a suite that shares a
// harness with the lifecycle tests sees identical behaviour.
const (
	// DefaultReadinessTimeout bounds the wait for BOTH surfaces (REST
	// loopback + MCP loopback Streamable HTTP) to answer at the HTTP
	// level after Start.
	DefaultReadinessTimeout = 15 * time.Second

	// DefaultShutdownTimeout bounds the SIGTERM → Wait window on Close.
	// Generous so a wedged subprocess still exits within one test-scope
	// budget; tight enough that a hung shutdown fails the suite.
	DefaultShutdownTimeout = 20 * time.Second

	// mcpDialTimeout bounds the MCP Streamable HTTP connect + SDK
	// initialize handshake. Independent of readiness — readiness
	// already proved the SDK handler answers at the HTTP level.
	mcpDialTimeout = 5 * time.Second

	// httpDefaultTimeout bounds one REST round-trip. Generous for -race.
	httpDefaultTimeout = 10 * time.Second
)

// SurfaceRequest is the surface-neutral query shape. Fields mirror the
// three wire surfaces exactly:
//
//   - CLI: cmd/recall/query.go flags (--source/--scope/--author/--after/
//     --before/--filter/--k/--max-total/--cursor/--half-life-days/
//     --mode/--intent/--json).
//   - REST: internal/rest.queryRequest JSON body.
//   - MCP:  internal/mcp.queryArgs JSON body.
//
// Pointer discipline mirrors the wire types: K and HalfLifeDays are
// pointers so "absent" and "explicitly zero" are distinguishable
// (matches the CLI's cobra.Flag.Changed check and the REST/MCP
// pointer-body decode). Filter Value is a *string so a bare key-exists
// predicate (nil Value) round-trips distinctly from `key=` empty-string
// equality.
type SurfaceRequest struct {
	Text   string
	Mode   string
	Source string
	Scope  string
	Author string
	After  string
	Before string

	// Filters is the repeated key/value predicate. A nil Value is the
	// bare "key exists" predicate; a non-nil empty-string Value is
	// strict empty-string equality.
	Filters []SurfaceFilter

	// HalfLifeDays > 0 arms SR-5.3 recency-bias. Nil means "flag
	// omitted"; a non-nil zero/negative/non-finite value is a surface
	// validation error the executor surfaces verbatim.
	HalfLifeDays *float64

	// K is the requested page size. Nil means "flag omitted" (core
	// default applies); a non-nil zero is a surface validation error.
	K *int

	// Intent is the SR-5.2/SR-5.3 fresh-query diagnostic string (the
	// underlying natural-language question, recorded only in
	// query_log.intent). Explicit-absent discipline matches K: an empty
	// Intent means "caller did not supply one". CLI/REST pass an empty
	// Intent through as absent (both surfaces treat it as optional). The
	// MCP surface REQUIRES a non-empty intent on a fresh (cursorless)
	// recall_query and rejects intent alongside a cursor, so RunMCP
	// substitutes DefaultMCPIntent on a fresh request that lacks an
	// explicit one — see RunMCP. An explicit Intent always wins on every
	// surface; a continuation request (Cursor set) never carries intent.
	Intent string

	// MaxTotal is the SR-5.4 cumulative delivery cap. Zero means
	// omit; non-zero flows through to every surface identically.
	MaxTotal int

	// Cursor, when non-empty, resumes a prior chain. Exclusive with
	// every fresh-query field above — surface validation on all three
	// bindings enforces the exclusion.
	Cursor string
}

// SurfaceFilter is one filters[] entry. Value is a *string so absent
// (bare key predicate) and present-empty (`key=` strict empty match)
// stay distinguishable end-to-end.
type SurfaceFilter struct {
	Key   string
	Value *string
}

// ServeOptions controls a StartServe invocation. StateDir is required;
// callers prepare it via testkit.Load (h.Close closes the store handle,
// leaving the SQLite file for the subprocess to open) or supply a
// pre-populated directory built by other means.
type ServeOptions struct {
	// StateDir is the resolved SQLite state directory. Required.
	StateDir string

	// Env is extra "KEY=VALUE" pairs appended to the sanitised child
	// env (see sanitisedServeEnv). Use this to set test seams like
	// RECALL_SHUTDOWN_GRACE / RECALL_EMBEDDER without leaking into
	// other subprocesses.
	Env []string

	// ReadinessTimeout overrides DefaultReadinessTimeout when non-zero.
	ReadinessTimeout time.Duration

	// ShutdownTimeout overrides DefaultShutdownTimeout when non-zero.
	ShutdownTimeout time.Duration

	// RESTPort pins the REST loopback port. Zero means "pick a free
	// ephemeral port from :0"; pinning is useful for the startup-
	// failure scenario where a test pre-occupies the port.
	RESTPort int

	// MCPPort pins the MCP loopback port. Zero means "pick a free
	// ephemeral port from :0"; pinning is useful for the startup-
	// failure scenario where a test pre-occupies the port.
	MCPPort int
}

// ServeHarness owns one live `recall serve` subprocess plus the
// transport-layer artifacts the three executors consume. Fields are
// exported so tests can inspect the buffered subprocess output on a
// failure without another accessor.
type ServeHarness struct {
	StateDir string
	RESTPort int
	BaseURL  string
	// MCPPort is the resolved MCP loopback port and MCPURL is the
	// base URL the SDK Streamable HTTP client points its Endpoint at
	// (the transport mounts its handler at the root path). Analogous
	// to RESTPort/BaseURL.
	MCPPort int
	MCPURL  string
	BinPath string

	// Env is the caller-supplied ServeOptions.Env recorded at
	// StartServe time. RunCLI appends it to sanitisedServeEnv() so
	// the CLI subprocess sees BYTE-IDENTICAL environment to the
	// resident serve process — critical for semantic/hybrid queries
	// where the embedder tier is picked from RECALL_EMBEDDER +
	// tier-specific knobs (RECALL_TEI_ENDPOINT / RECALL_FAKE_CONCEPT_TABLE).
	// One source of truth: whatever a test passed to ServeOptions.Env
	// flows into every executor.
	Env []string

	// Cmd is the running subprocess. ProcessState is nil until Close
	// (or an out-of-band exit) is observed.
	Cmd *exec.Cmd

	// Output captures combined stdout+stderr from the subprocess for
	// post-mortem. Race-safe (exec's fd goroutines write concurrently
	// with the caller's reads).
	Output *SafeBuffer

	shutdownTimeout time.Duration
	closeOnce       sync.Once
	closeErr        error
}

// SafeBuffer is a race-safe io.Writer for capturing subprocess output.
// Exported because ServeHarness.Output is exported and tests do read it
// directly. Concurrent Write/String calls are safe.
type SafeBuffer struct {
	mu  sync.Mutex
	buf []byte
}

// Write appends p to the buffer.
func (b *SafeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, p...)
	return len(p), nil
}

// String returns the accumulated bytes as a string.
func (b *SafeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

// binOnce caches the `go build ./cmd/recall` output across every
// StartServe call in a single `go test` invocation. Placed at package
// scope so parallel subtests share one binary; the sync.Once records
// success (binPath) or failure (binErr) once and every subsequent
// caller sees the same result.
var (
	surfaceBinOnce sync.Once
	surfaceBinPath string
	surfaceBinErr  error
)

// EnsureRecallBinary builds the recall binary if it has not been built
// this test run and returns the absolute path. Errors are returned to
// the caller (not fatalled); callers that already hold a testing.TB
// typically pass it via StartServe which converts the error into a tb
// diagnostic.
//
// The output lives in an os.MkdirTemp directory that is intentionally
// not registered for cleanup — sync.Once means we don't know which test
// to attach a Cleanup to. The whole tree lives under $TMPDIR and is
// reaped by the OS.
func EnsureRecallBinary() (string, error) {
	surfaceBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "recall-testkit-surface-")
		if err != nil {
			surfaceBinErr = fmt.Errorf("mkdir: %w", err)
			return
		}
		surfaceBinPath = filepath.Join(dir, "recall")
		root, err := moduleRootFromRuntime()
		if err != nil {
			surfaceBinErr = fmt.Errorf("locate module root: %w", err)
			return
		}
		cmd := exec.Command("go", "build", "-o", surfaceBinPath, "./cmd/recall")
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			surfaceBinErr = fmt.Errorf("go build ./cmd/recall: %v\n%s", err, out)
			return
		}
	})
	if surfaceBinErr != nil {
		return "", surfaceBinErr
	}
	return surfaceBinPath, nil
}

// PickFreePort binds :0 on loopback, reads the resolved port, closes
// the listener, and returns the port. Racy in principle (the port
// might be re-taken between close and re-bind) but stable enough for a
// serial subprocess suite; if the port is stolen the subprocess fails
// startup and the caller observes it via readiness timeout.
func PickFreePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("listen :0: %w", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		return 0, fmt.Errorf("close probe listener: %w", err)
	}
	return port, nil
}

// StartServe launches `recall serve` against opts.StateDir, waits for
// both surfaces to become reachable, and returns a ServeHarness. tb is
// used only for build-cache warmup logging and a t.Cleanup that calls
// Close(); it is NOT used to fatal on wire behaviour. All errors are
// returned to the caller.
//
// The subprocess env is sanitised: RECALL_EMBEDDER, RECALL_TEI_ENDPOINT,
// RECALL_LLM_ENDPOINT, RECALL_FAKE_CONCEPT_TABLE, and RECALL_QUERY_LOG
// (config.QueryLogEnvVar) are stripped from the parent env before
// opts.Env is appended. This prevents a stray value on the developer's
// shell from steering the subprocess into an unreachable backend or the
// wrong query-log posture; a suite that WANTS a specific embedder tier
// or query-log posture passes the env vars via opts.Env.
func StartServe(tb testing.TB, opts ServeOptions) (*ServeHarness, error) {
	tb.Helper()
	if opts.StateDir == "" {
		return nil, errors.New("testkit.StartServe: ServeOptions.StateDir is required")
	}
	bin, err := EnsureRecallBinary()
	if err != nil {
		return nil, fmt.Errorf("build recall binary: %w", err)
	}
	port := opts.RESTPort
	if port == 0 {
		port, err = PickFreePort()
		if err != nil {
			return nil, err
		}
	}
	mcpPort := opts.MCPPort
	if mcpPort == 0 {
		mcpPort, err = PickFreePort()
		if err != nil {
			return nil, err
		}
	}
	readiness := opts.ReadinessTimeout
	if readiness == 0 {
		readiness = DefaultReadinessTimeout
	}
	shutdown := opts.ShutdownTimeout
	if shutdown == 0 {
		shutdown = DefaultShutdownTimeout
	}

	// E15 t3.o7w.zn.3b.fy wired the config loader into serve; every
	// resident process now refuses on a missing model_config.yaml.
	// Cross-cutting acceptance tests that predate E15 don't know
	// about the file, so testkit auto-writes a valid one naming the
	// fake tier's model ID BEFORE the subprocess starts. Tests that
	// intentionally exercise a config fault call WithMissingConfig /
	// WithUnparsableConfig / WithConfigModel BEFORE StartServe — the
	// helper is a no-op when the file already exists.
	ensureFakeModelConfigForStartServe(tb, opts.StateDir, opts.Env)

	buf := &SafeBuffer{}
	cmd := exec.Command(bin,
		"--state-dir", opts.StateDir,
		"serve",
		"--rest-port", fmt.Sprintf("%d", port),
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = append(sanitisedServeEnv(), opts.Env...)
	cmd.Stdout = buf
	cmd.Stderr = buf
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start recall serve: %w", err)
	}
	h := &ServeHarness{
		StateDir:        opts.StateDir,
		RESTPort:        port,
		BaseURL:         fmt.Sprintf("http://127.0.0.1:%d", port),
		MCPPort:         mcpPort,
		MCPURL:          fmt.Sprintf("http://127.0.0.1:%d", mcpPort),
		BinPath:         bin,
		Env:             append([]string(nil), opts.Env...),
		Cmd:             cmd,
		Output:          buf,
		shutdownTimeout: shutdown,
	}
	if err := waitForServeReadiness(port, h.MCPURL, readiness); err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("readiness: %w (subprocess output: %s)", err, buf.String())
	}
	tb.Cleanup(func() { _ = h.Close() })
	return h, nil
}

// Close signals SIGTERM to the subprocess and waits up to the harness's
// configured shutdown timeout. If the process is already gone, Close is
// a no-op. Idempotent.
func (h *ServeHarness) Close() error {
	h.closeOnce.Do(func() {
		if h.Cmd == nil {
			return
		}
		if h.Cmd.ProcessState != nil {
			return
		}
		if err := h.Cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			h.closeErr = fmt.Errorf("signal SIGTERM: %w", err)
		}
		done := make(chan error, 1)
		go func() { done <- h.Cmd.Wait() }()
		select {
		case err := <-done:
			// Non-zero exit from SIGTERM is fine (128+15 = 143); we
			// only record errors that indicate a supervision failure.
			var ee *exec.ExitError
			if err != nil && !errors.As(err, &ee) {
				h.closeErr = fmt.Errorf("wait: %w", err)
			}
		case <-time.After(h.shutdownTimeout):
			_ = h.Cmd.Process.Kill()
			<-done
			h.closeErr = fmt.Errorf("subprocess did not exit within %s; killed", h.shutdownTimeout)
		}
	})
	return h.closeErr
}

// RunCLI runs `recall query` as a subprocess with --json and returns
// the decoded *core.Page. The state-dir is the harness's — SQLite WAL
// journal mode lets a read-only CLI session run concurrently against
// the same DB the serve subprocess owns.
//
// Environment: the CLI subprocess sees BYTE-IDENTICAL env to the
// resident serve process — sanitisedServeEnv() (parent env minus the
// RECALL_* backend selectors) with the harness's recorded
// ServeOptions.Env appended. That means the embedder tier a suite
// picked via ServeOptions.Env (RECALL_EMBEDDER + tier-specific knobs
// like RECALL_TEI_ENDPOINT / RECALL_FAKE_CONCEPT_TABLE) flows into
// RunCLI automatically, so semantic and hybrid queries route through
// the same fake/real backend both surfaces do. One source of truth for
// the wire env: whatever the caller handed StartServe.
func RunCLI(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*core.Page, error) {
	if h == nil {
		return nil, errors.New("testkit.RunCLI: nil harness")
	}
	args := buildCLIArgs(h.StateDir, req)
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = append(sanitisedServeEnv(), h.Env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("recall query: %w\n--- stderr ---\n%s", err, stderr.String())
	}
	var page core.Page
	if err := json.Unmarshal(stdout.Bytes(), &page); err != nil {
		return nil, fmt.Errorf("decode CLI JSON: %w\n--- stdout ---\n%s", err, stdout.String())
	}
	return &page, nil
}

// buildCLIArgs maps a SurfaceRequest onto the `recall query` flag
// surface. Order matches cmd/recall/query.go so a reader can cross-
// check the two. Only cursor-set requests skip the fresh-query flags
// (surface validation on the CLI would reject them alongside --cursor).
func buildCLIArgs(stateDir string, req SurfaceRequest) []string {
	args := []string{"--state-dir", stateDir, "query", "--json"}
	if req.Cursor != "" {
		args = append(args, "--cursor", req.Cursor)
		// Text and other fresh-query fields are forbidden with cursor;
		// caller is responsible for not setting them. We omit
		// positional text and the fresh-query flags regardless of
		// their content so the CLI-side validation never trips.
		return args
	}
	if req.Mode != "" {
		args = append(args, "--mode", req.Mode)
	}
	if req.Source != "" {
		args = append(args, "--source", req.Source)
	}
	if req.Scope != "" {
		args = append(args, "--scope", req.Scope)
	}
	if req.Author != "" {
		args = append(args, "--author", req.Author)
	}
	if req.After != "" {
		args = append(args, "--after", req.After)
	}
	if req.Before != "" {
		args = append(args, "--before", req.Before)
	}
	for _, kv := range req.Filters {
		if kv.Value == nil {
			args = append(args, "--filter", kv.Key)
		} else {
			args = append(args, "--filter", kv.Key+"="+*kv.Value)
		}
	}
	if req.HalfLifeDays != nil {
		args = append(args, "--half-life-days", strconvFloat(*req.HalfLifeDays))
	}
	if req.Intent != "" {
		args = append(args, "--intent", req.Intent)
	}
	if req.K != nil {
		args = append(args, "--k", fmt.Sprintf("%d", *req.K))
	}
	if req.MaxTotal != 0 {
		args = append(args, "--max-total", fmt.Sprintf("%d", req.MaxTotal))
	}
	if req.Text != "" {
		args = append(args, req.Text)
	}
	return args
}

// strconvFloat renders a float with a repeatable non-scientific form.
// The CLI's flag parser accepts either strconv.FormatFloat 'f' or 'g'
// output; 'f' keeps the shell command reproducible when a test dumps
// its args for post-mortem.
func strconvFloat(f float64) string {
	// %v round-trips the value; avoids importing strconv for this one
	// call site (keeps testkit's import surface small).
	return fmt.Sprintf("%v", f)
}

// RunREST issues POST /v1/query to the harness's loopback REST server
// with the wire body corresponding to req. The response is decoded
// into *core.Page.
func RunREST(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*core.Page, error) {
	if h == nil {
		return nil, errors.New("testkit.RunREST: nil harness")
	}
	body := restBody(req)
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal REST body: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(buf))
	if err != nil {
		return nil, fmt.Errorf("build REST request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: httpDefaultTimeout}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("POST %s: %w", rest.QueryPath, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read REST body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("REST status %d: %s", resp.StatusCode, string(respBody))
	}
	var page core.Page
	if err := json.Unmarshal(respBody, &page); err != nil {
		return nil, fmt.Errorf("decode REST body: %w\n--- body ---\n%s", err, string(respBody))
	}
	return &page, nil
}

// restBody assembles the JSON body for POST /v1/query from req. The
// wire field names are pinned by internal/rest.queryRequest; we mirror
// them here without importing that unexported type — one type per
// surface, one place the mapping lives.
func restBody(req SurfaceRequest) map[string]any {
	out := map[string]any{}
	if req.Cursor != "" {
		out["cursor"] = req.Cursor
		return out
	}
	if req.Text != "" {
		out["text"] = req.Text
	}
	if req.Mode != "" {
		out["mode"] = req.Mode
	}
	if req.Source != "" {
		out["source"] = req.Source
	}
	if req.Scope != "" {
		out["scope"] = req.Scope
	}
	if req.Author != "" {
		out["author"] = req.Author
	}
	if req.After != "" {
		out["after"] = req.After
	}
	if req.Before != "" {
		out["before"] = req.Before
	}
	if len(req.Filters) > 0 {
		filters := make([]map[string]any, 0, len(req.Filters))
		for _, kv := range req.Filters {
			entry := map[string]any{"key": kv.Key}
			if kv.Value != nil {
				entry["value"] = *kv.Value
			}
			filters = append(filters, entry)
		}
		out["filters"] = filters
	}
	if req.HalfLifeDays != nil {
		out["half_life_days"] = *req.HalfLifeDays
	}
	if req.Intent != "" {
		out["intent"] = req.Intent
	}
	if req.K != nil {
		out["k"] = *req.K
	}
	if req.MaxTotal != 0 {
		out["max_total"] = req.MaxTotal
	}
	return out
}

// RunMCP calls the recall_query MCP tool over the harness's loopback
// Streamable HTTP transport, decodes the TextContent JSON (which the
// server writes byte-identical to StructuredContent — see
// internal/mcp/render.go), and returns the *core.Page.
//
// A fresh SDK session is opened per call because CallTool is stateful
// only within a session and the runner has no reason to share one
// across surfaces. Session teardown is deferred so a caller that
// fails midway does not leak the session.
//
// Default-intent seam: the MCP recall_query handler REQUIRES a non-empty
// intent on a fresh (cursorless) call and rejects intent alongside a
// cursor (SR-5.2 breaking change; see internal/mcp/server.go handleQuery).
// So RunMCP substitutes DefaultMCPIntent on a fresh request (empty Cursor)
// that carries no explicit Intent, keeping the acceptance suite green
// across the breaking change WITHOUT any test typing an intent literal.
// An explicit Intent always wins; a continuation request (Cursor set)
// never receives the default — mcpArgs already drops every fresh-query
// field, including intent, when Cursor is present. RunCLI/RunREST do NOT
// default, mirroring the CLI/REST surfaces where intent stays optional.
func RunMCP(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*core.Page, error) {
	if h == nil {
		return nil, errors.New("testkit.RunMCP: nil harness")
	}
	session, err := DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close() }()

	// Apply the fresh-query default intent before building mcpArgs. Fresh
	// = empty Cursor; a cursorless request lacking an explicit Intent gets
	// DefaultMCPIntent so the handler's required-on-fresh gate passes.
	if req.Cursor == "" && req.Intent == "" {
		req.Intent = DefaultMCPIntent
	}
	args := mcpArgs(req)
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{
		Name:      "recall_query",
		Arguments: args,
	})
	if err != nil {
		return nil, fmt.Errorf("recall_query CallTool: %w", err)
	}
	if res.IsError {
		return nil, fmt.Errorf("recall_query tool error: %s", mcpTextOf(res))
	}
	body := mcpTextOf(res)
	if body == "" {
		return nil, errors.New("recall_query: empty TextContent")
	}
	var page core.Page
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		return nil, fmt.Errorf("decode MCP TextContent: %w\n--- body ---\n%s", err, body)
	}
	return &page, nil
}

// mcpArgs mirrors internal/mcp.queryArgs field-by-field. Same absent-
// vs-explicit discipline as restBody.
func mcpArgs(req SurfaceRequest) map[string]any {
	out := map[string]any{}
	if req.Cursor != "" {
		out["cursor"] = req.Cursor
		return out
	}
	if req.Text != "" {
		out["text"] = req.Text
	}
	if req.Mode != "" {
		out["mode"] = req.Mode
	}
	if req.Source != "" {
		out["source"] = req.Source
	}
	if req.Scope != "" {
		out["scope"] = req.Scope
	}
	if req.Author != "" {
		out["author"] = req.Author
	}
	if req.After != "" {
		out["after"] = req.After
	}
	if req.Before != "" {
		out["before"] = req.Before
	}
	if len(req.Filters) > 0 {
		filters := make([]map[string]any, 0, len(req.Filters))
		for _, kv := range req.Filters {
			entry := map[string]any{"key": kv.Key}
			if kv.Value != nil {
				entry["value"] = *kv.Value
			}
			filters = append(filters, entry)
		}
		out["filters"] = filters
	}
	if req.HalfLifeDays != nil {
		out["half_life_days"] = *req.HalfLifeDays
	}
	if req.Intent != "" {
		out["intent"] = req.Intent
	}
	if req.K != nil {
		out["k"] = *req.K
	}
	if req.MaxTotal != 0 {
		out["max_total"] = req.MaxTotal
	}
	return out
}

// DialMCPHTTP opens an SDK client session over the MCP Streamable
// HTTP transport pointed at baseURL (the harness's MCPURL — the
// internal/mcp transport mounts its handler at the root path, so the
// Endpoint is the bare base URL). MaxRetries is left at the SDK
// default. Returns the live *sdk.ClientSession; the caller closes it
// (session.Close tears the HTTP session down — there is no raw
// net.Conn to manage over HTTP). This is the single canonical
// MCP-dial helper.
func DialMCPHTTP(ctx context.Context, baseURL string) (*sdk.ClientSession, error) {
	transport := &sdk.StreamableClientTransport{
		Endpoint: baseURL,
	}
	client := sdk.NewClient(&sdk.Implementation{
		Name:    "recall-testkit-surface",
		Version: "0.1.0",
	}, nil)
	dialCtx, cancel := context.WithTimeout(ctx, mcpDialTimeout)
	defer cancel()
	session, err := client.Connect(dialCtx, transport, nil)
	if err != nil {
		return nil, fmt.Errorf("MCP connect: %w", err)
	}
	return session, nil
}

// mcpTextOf returns the concatenation of every TextContent block on a
// CallToolResult. Success and error paths both emit a single block; a
// future multi-block shape is handled gracefully.
func mcpTextOf(res *sdk.CallToolResult) string {
	var out strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out.WriteString(tc.Text)
		}
	}
	return out.String()
}

// requestIDPattern matches a canonical lowercase RFC 4122 version-4
// UUID in 8-4-4-4-12 form: the version nibble is fixed to 4 and the
// variant nibble to one of 8/9/a/b, exactly the shape core.newRequestID
// mints (see internal/core/requestid.go). Anchored so a longer string
// that merely CONTAINS a UUID is rejected. Compiled once at package
// init — the acceptance suite calls WellFormedRequestID per page per
// surface and a recompile-per-call would show up in the hot path.
var requestIDPattern = regexp.MustCompile(
	`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// WellFormedRequestID reports whether s is a canonical lowercase v4
// UUID as minted by core.newRequestID (SR-2.1). It is the single shared
// well-formedness predicate for the acceptance suite: acceptance files
// assert request-id shape through this helper rather than hand-rolling
// the regex per file (mcp_stdio_test.go carried its own copy before this
// export). Uppercase hex, a wrong version/variant nibble, surrounding
// whitespace, or a substring match all return false.
func WellFormedRequestID(s string) bool {
	return requestIDPattern.MatchString(s)
}

// CheckEquivalence returns nil when every page in pages agrees on:
//
//   - result count and per-envelope constituent item IDs, in order
//   - per-envelope Score within epsilon
//   - HasMore flag
//   - NextCursor presence (nil vs non-nil; the token bytes themselves
//     are NOT compared — surfaces route the same NormalizedQuery through
//     an opaque codec, but token equality across surfaces is stronger
//     than the SR-10.2 requirement and would flake on codec micro-
//     changes)
//
// Additionally, EVERY page (baseline included) must carry a request_id
// that is present and a well-formed canonical lowercase v4 UUID
// (WellFormedRequestID). This is a per-page shape assertion, NOT a
// cross-surface comparison: request_id values are deliberately never
// compared across surfaces because each surface run in the equivalence
// suite is a distinct fresh query and so legitimately mints a DISTINCT
// id (SR-2.1, SR-7.2). Comparing ids would flake on that by-design
// distinctness; omitting the shape check would silently pass a surface
// that dropped the field. Cross-surface DISTINCTNESS is asserted only in
// the equivalence acceptance test, never here. The assertion is
// unconditional and holds at every call site, including continuation
// call sites — a continuation page carries its own chain's id, which is
// still a valid fresh-query id. Because the check requires a present,
// well-formed id, a pre-feature-cursor page (which carries NO request_id
// by design) must NEVER be routed through CheckEquivalence; the cursor
// acceptance test asserts key absence directly per surface instead.
//
// The returned error is a multi-line diagnostic naming the diverging
// (or malformed-id) surface and rank. Callers use it directly in
// t.Errorf or wrap it.
//
// One-entry maps do NOT pass trivially: the single page is still
// shape-checked for a present, well-formed request_id. Zero-entry maps
// return an error (there is nothing to compare — a caller bug).
func CheckEquivalence(pages map[string]*core.Page, epsilon float64) error {
	if len(pages) == 0 {
		return errors.New("testkit.CheckEquivalence: no pages supplied")
	}
	// Pick a stable baseline surface for the diff messages. Sorted
	// name order so the diagnostic is deterministic across runs.
	names := make([]string, 0, len(pages))
	for name := range pages {
		names = append(names, name)
	}
	sortStrings(names)

	var lines []string
	// Per-page request_id shape check, EVERY surface including the
	// baseline. Present + well-formed lowercase v4 UUID; values are
	// never compared (see the function comment). A missing or malformed
	// id names the offending surface in the same multi-line diagnostic.
	for _, name := range names {
		p := pages[name]
		if p == nil {
			continue // nil pages are reported by the comparison loop below
		}
		if p.RequestID == nil {
			lines = append(lines, fmt.Sprintf(
				"surface %q: request_id absent (SR-2.1 mints one on every fresh query)", name))
			continue
		}
		if !WellFormedRequestID(*p.RequestID) {
			lines = append(lines, fmt.Sprintf(
				"surface %q: request_id %q is not a canonical lowercase v4 UUID", name, *p.RequestID))
		}
	}

	baseName := names[0]
	base := pages[baseName]
	if base == nil {
		return fmt.Errorf("testkit.CheckEquivalence: surface %q returned nil page", baseName)
	}

	for _, name := range names[1:] {
		other := pages[name]
		if other == nil {
			lines = append(lines, fmt.Sprintf("surface %q returned nil page", name))
			continue
		}
		// HasMore
		if base.HasMore != other.HasMore {
			lines = append(lines, fmt.Sprintf(
				"has_more mismatch: %s=%v %s=%v",
				baseName, base.HasMore, name, other.HasMore))
		}
		// Cursor presence (not value)
		basePresent := base.NextCursor != nil
		otherPresent := other.NextCursor != nil
		if basePresent != otherPresent {
			lines = append(lines, fmt.Sprintf(
				"cursor-presence mismatch: %s=%v %s=%v",
				baseName, basePresent, name, otherPresent))
		}
		// Result count
		if len(base.Results) != len(other.Results) {
			lines = append(lines, fmt.Sprintf(
				"result count mismatch: %s=%d %s=%d",
				baseName, len(base.Results), name, len(other.Results)))
			continue
		}
		// Per-envelope: constituent IDs, then score
		for i := range base.Results {
			bIDs := constituentItemIDs(base.Results[i])
			oIDs := constituentItemIDs(other.Results[i])
			if !int64SliceEqual(bIDs, oIDs) {
				lines = append(lines, fmt.Sprintf(
					"rank %d constituent IDs mismatch: %s=%v %s=%v",
					i, baseName, bIDs, name, oIDs))
				continue
			}
			bs := base.Results[i].Score
			os := other.Results[i].Score
			if math.Abs(bs-os) > epsilon {
				lines = append(lines, fmt.Sprintf(
					"rank %d score mismatch (epsilon=%g): %s=%g %s=%g",
					i, epsilon, baseName, bs, name, os))
			}
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("cross-surface equivalence failed (baseline=%q):\n  %s",
		baseName, strings.Join(lines, "\n  "))
}

// constituentItemIDs extracts the ordered ItemID sequence from an
// envelope's Constituents. Empty envelopes yield a nil slice.
func constituentItemIDs(env coretype.Envelope) []int64 {
	if len(env.Constituents) == 0 {
		return nil
	}
	out := make([]int64, len(env.Constituents))
	for i, c := range env.Constituents {
		out[i] = c.ItemID
	}
	return out
}

func int64SliceEqual(a, b []int64) bool {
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

// sortStrings is strings.Sort without importing sort; used exactly
// once for a small name slice, keeps the import list tight.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// sanitisedServeEnv returns the parent process env with the recall
// backend selectors stripped, then APPENDS a fake-tier default:
// RECALL_EMBEDDER=fake plus RECALL_FAKE_CONCEPT_TABLE pointing at the
// process-wide testkit concept table file (EnsureFakeConceptTablePath).
//
// Two-part discipline:
//
//   - Strip: a stray RECALL_EMBEDDER / RECALL_TEI_ENDPOINT /
//     RECALL_LLM_ENDPOINT / RECALL_FAKE_CONCEPT_TABLE on the developer's
//     shell can't steer the subprocess into an unreachable backend, and a
//     stray RECALL_QUERY_LOG (config.QueryLogEnvVar) can't flip the SR-3
//     capture posture or hard-fail serve startup on an invalid value.
//   - Prime: E14 t2.o7w.kh.33's SR-8 status wiring introduced a
//     tier-aware embedder health probe. Without RECALL_EMBEDDER=fake +
//     RECALL_FAKE_CONCEPT_TABLE=<valid path>, the subprocess resolves
//     the default TEI tier, dials the loopback default, probe reports
//     down, and the query-refusal gate refuses EVERY query — including
//     browse — under SR-8's no-partial-degradation rule. Priming the
//     env to the fake tier here matches SR-10.2's "unit-tier CLI seam"
//     convention so every harness run defaults to a self-contained,
//     network-free embedder.
//
// Callers that WANT a different tier append their own env vars via
// ServeOptions.Env — later Env entries override earlier ones per the
// os/exec KEY=VALUE last-wins rule, so a caller supplying
// RECALL_EMBEDDER=tei + a live RECALL_TEI_ENDPOINT still gets the TEI
// tier without a helper.
//
// Errors from EnsureFakeConceptTablePath propagate as a warning-only
// signal: the priming pair is dropped so the sanitised env stays
// forward-compatible with callers that supply their own tier. In that
// (extremely unlikely) path the subprocess reverts to the default TEI
// tier and callers see the pre-fix behavior — same as before this
// rework.
func sanitisedServeEnv() []string {
	strip := map[string]struct{}{
		"RECALL_EMBEDDER":           {},
		"RECALL_TEI_ENDPOINT":       {},
		"RECALL_LLM_ENDPOINT":       {},
		"RECALL_FAKE_CONCEPT_TABLE": {},
		// A stray RECALL_QUERY_LOG on the developer's shell would leak into
		// every harness subprocess (serve + every RunCLI leg), silently
		// steering the SR-3 capture posture out from under a test — and
		// hard-failing serve startup entirely on an invalid value. Strip it
		// here so the child env is neutral; a suite that WANTS a specific
		// posture passes config.QueryLogEnvVar=... via ServeOptions.Env
		// (last-wins over this sanitised base).
		config.QueryLogEnvVar: {},
	}
	parent := os.Environ()
	out := make([]string, 0, len(parent)+2)
	for _, kv := range parent {
		eq := strings.IndexByte(kv, '=')
		if eq < 0 {
			out = append(out, kv)
			continue
		}
		if _, drop := strip[kv[:eq]]; drop {
			continue
		}
		out = append(out, kv)
	}
	if path, err := EnsureFakeConceptTablePath(); err == nil && path != "" {
		out = append(out,
			"RECALL_EMBEDDER=fake",
			"RECALL_FAKE_CONCEPT_TABLE="+path,
		)
	}
	return out
}

// waitForServeReadiness polls the REST loopback port (a bare TCP
// accept) and the MCP Streamable HTTP surface (an HTTP-level probe
// the SDK handler itself answers) until both are ready or the
// deadline elapses.
//
// The MCP check is deliberately NOT a bare TCP dial: the SDK
// Streamable HTTP handler is only meaningfully up once it answers an
// HTTP request. We POST an MCP-shaped body and treat ANY
// handler-originated HTTP response (any status code — the handler
// answers 400/405/406/200 depending on headers, all of which prove
// the handler is mounted and serving) as ready. Only a connection-
// level failure (dial refused, no response) is "not yet ready".
func waitForServeReadiness(restPort int, mcpURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	restAddr := fmt.Sprintf("127.0.0.1:%d", restPort)
	restReady, mcpReady := false, false
	probeClient := &http.Client{Timeout: 200 * time.Millisecond}
	for time.Now().Before(deadline) {
		if !restReady {
			if c, err := net.DialTimeout("tcp", restAddr, 200*time.Millisecond); err == nil {
				_ = c.Close()
				restReady = true
			}
		}
		if !mcpReady {
			if mcpHandlerAnswers(probeClient, mcpURL) {
				mcpReady = true
			}
		}
		if restReady && mcpReady {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("readiness timeout: rest=%v mcp=%v", restReady, mcpReady)
}

// mcpHandlerAnswers issues one MCP-shaped POST at the Streamable HTTP
// endpoint and reports whether the SDK handler produced ANY HTTP
// response. A returned response (regardless of status code) proves the
// handler is mounted and serving; a transport error (connection
// refused, timeout before headers) means the surface is not up yet.
func mcpHandlerAnswers(client *http.Client, baseURL string) bool {
	body := strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}`)
	req, err := http.NewRequest(http.MethodPost, baseURL, body)
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// moduleRootFromRuntime walks up from this source file until a go.mod
// is found. Uses runtime.Caller so `go build` runs from the module root
// regardless of a caller's working directory.
func moduleRootFromRuntime() (string, error) {
	// Reuse the same runtime.Caller trick moduleRoot uses in
	// lint_test.go, but return an error rather than fataling.
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("runtime.Caller: could not locate this file")
	}
	dir := filepath.Dir(self)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("walked past filesystem root without finding go.mod (started from %s)", filepath.Dir(self))
		}
		dir = parent
	}
}
