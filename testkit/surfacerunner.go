package testkit

// Cross-surface query runner. Exported
// infrastructure that lets an acceptance test drive one SurfaceRequest
// through the CLI (subprocess) and MCP (SDK client over loopback
// Streamable HTTP) surfaces against the SAME resident `recall serve`
// process, then structurally compare the *core.Page each returned.
//
// # Shape and forward compatibility (see queryrunner.go)
//
// The core-executor runner in queryrunner.go pins the extension
// rule: adds surface executors in a new file, never a rewrite of
// the core file. This file is that new file. The two surface
// executors here (RunCLI, RunMCP) each accept a SurfaceRequest
// and return a *core.Page — decoded into the shared envelope shape so a
// caller can diff structurally rather than by wire form. CheckEquivalence
// consumes the map of surface-name → *core.Page and reports divergence.
//
// # Caller declaration
//
// SurfaceRequest.Caller (a SurfaceCaller, see surfacecaller.go) is the
// request's caller declaration; the zero value declares nothing and
// leaves argv, the child env and the MCP session exactly as before.
// buildCLIArgs maps it onto `--principal` / `--principal-env`, RunCLI
// sets a named variable in the CLI child's environment only, and RunMCP
// sends it as the mcp.PrincipalHeader through DialMCPHTTPCaller; mcpArgs
// never carries it. Every error text RunCLI and RunMCP return has the
// declared value replaced by CallerRedactionMarker. The raw-outcome
// runners and the session whose header changes between calls live in
// surfacecaller.go.
//
// # Assertions and control flow
//
// Nothing in this file asserts via testing.TB.Fatalf on wire behaviour:
// the executors return (page, err) so a test can pin its own diagnostic.
// The one place we accept a testing.TB is for build-cache warmup, a
// StartServe retry's log line and t.Cleanup wiring — consistent with the
// rest of testkit (see Load).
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
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/sqlitewasm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// Default readiness / shutdown timeouts. Mirrored from the acceptance
// suite's serve_lifecycle_test.go constants so a suite that shares a
// harness with the lifecycle tests sees identical behaviour.
const (
	// DefaultReadinessTimeout bounds the wait, per launch, for serve to
	// hold its MCP loopback port and answer there at the HTTP level.
	DefaultReadinessTimeout = 15 * time.Second

	// ServeStartAttempts bounds the launches of serve on an unpinned MCP
	// port, by StartServe and the acceptance suite's startReadyServe: each
	// launch that loses its port to another process (ServePortLost) is
	// retried on a fresh port.
	ServeStartAttempts = 3

	// DefaultShutdownTimeout bounds the SIGTERM → Wait window on Close.
	// Generous so a wedged subprocess still exits within one test-scope
	// budget; tight enough that a hung shutdown fails the suite.
	DefaultShutdownTimeout = 20 * time.Second

	// mcpDialTimeout bounds the MCP Streamable HTTP connect + SDK
	// initialize handshake. Independent of readiness and each tool call,
	// with a generous backstop for functional tests under load.
	mcpDialTimeout = time.Minute

	// httpDefaultTimeout bounds one MCP tool call or tools/list round-trip.
	// Each operation gets a fresh backstop; an earlier parent still wins.
	httpDefaultTimeout = time.Minute
)

// SurfaceRequest is the surface-neutral query shape. Fields mirror the
// two wire surfaces exactly:
//
//   - CLI: cmd/recall/query.go flags (--source/--scope/--author/--poster/
//     --after/--before/--filter/--k/--max-total/--cursor/--half-life-days/
//     --mode/--intent/--json).
//   - MCP:  internal/mcp.queryArgs JSON body.
//
// Pointer discipline mirrors the wire types: K and HalfLifeDays are
// pointers so "absent" and "explicitly zero" are distinguishable
// (matches the CLI's cobra.Flag.Changed check and the MCP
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

	// Poster is the poster filter (--poster / poster). Nil means
	// "flag omitted"; a non-nil value is sent as given, so a non-nil
	// empty or whitespace-only string reaches each surface's validation
	// (present but empty is never "filter unused").
	Poster *string

	// Filters is the repeated key/value predicate. A nil Value is the
	// bare "key exists" predicate; a non-nil empty-string Value is
	// strict empty-string equality.
	Filters []SurfaceFilter

	// HalfLifeDays > 0 arms recency-bias. Nil means "flag
	// omitted"; a non-nil zero/negative/non-finite value is a surface
	// validation error the executor surfaces verbatim.
	HalfLifeDays *float64

	// K is the requested page size. Nil means "flag omitted" (core
	// default applies); a non-nil zero is a surface validation error.
	K *int

	// Intent is the fresh-query diagnostic string (the
	// underlying natural-language question, recorded only in
	// query_log.intent). Explicit-absent discipline matches K: an empty
	// Intent means "caller did not supply one". The CLI passes an empty
	// Intent through as absent (the surface treats it as optional). The
	// MCP surface REQUIRES a non-empty intent on a fresh (cursorless)
	// recall_query and rejects intent alongside a cursor, so RunMCP
	// substitutes DefaultMCPIntent on a fresh request that lacks an
	// explicit one — see RunMCP. An explicit Intent always wins on every
	// surface; a continuation request (Cursor set) never carries intent.
	Intent string

	// MaxTotal is the cumulative delivery cap. Zero means
	// omit; non-zero flows through to every surface identically.
	MaxTotal int

	// Cursor, when non-empty, resumes a prior chain. Exclusive with
	// every fresh-query field above — surface validation on both
	// bindings enforces the exclusion.
	Cursor string

	// Caller is the caller declaration (see SurfaceCaller): a global
	// flag on the CLI, the mcp.PrincipalHeader on MCP, never a tool
	// argument. It is environment rather than a query field, so it is
	// sent with a Cursor as well. The zero value declares nothing.
	Caller SurfaceCaller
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

	// BeforeLaunch, when non-nil, prepares state immediately before each
	// process launch, including port-loss retries after the previous process
	// has been reaped. An error stops startup without launching a process.
	BeforeLaunch func() error

	// MCPPort pins the MCP loopback port. Zero means "pick a free port
	// below the kernel's ephemeral range" (PickServePort), picked again
	// when serve loses it to another process (see StartServe). A pinned
	// port is never replaced: losing it (ServePortLost) is an error
	// wrapping ErrPortLost, which is also how a test that pre-occupies
	// the port sees serve's startup failure, whether serve had exited by
	// the readiness deadline or was still shutting down after its
	// refused bind. A serve on a pinned port that exits for any other
	// reason is an error wrapping ErrProcessExited and not ErrPortLost,
	// even if another process holds the port by then.
	MCPPort int

	// Connectors, when non-nil, is the connectors.yaml fixture (see
	// connectors_fixture.go). StartServe writes it into StateDir
	// before launching serve, right after the model-config auto-write,
	// replacing whatever connectors.yaml is there (an Absent fixture
	// removes it). Nil leaves the state directory's connectors.yaml
	// untouched.
	Connectors *ConnectorsFixture

	// Visibility, when non-nil, is the visibility.yaml fixture (see
	// visibility_config_fixture.go): present (with any options),
	// absent, or invalid. StartServe writes it into StateDir before
	// launching serve, right after Connectors, replacing whatever
	// visibility.yaml is there (an Absent fixture removes it, writing
	// nothing). Nil leaves the state directory's visibility.yaml
	// untouched. For a cross-file pair, pass the ConfigPairFixture's
	// Connectors and Visibility.
	Visibility *VisibilityFixture

	// TopicsConfig, when non-nil, is the topics.yaml fixture (see
	// topics_config_fixture.go): valid, absent, or invalid. StartServe
	// writes it into StateDir before launching serve, right after
	// Visibility, replacing whatever topics.yaml is there (an Absent
	// fixture removes it, writing nothing). Nil leaves the state
	// directory's topics.yaml untouched. Serve reads the file once, at
	// start.
	TopicsConfig *TopicsConfigFixture

	// Secrets, when non-nil, is the secrets file (secrets.go): its
	// location (default under a test-owned config home, or an override
	// path) and its run-time admin secret. StartServe writes it before
	// launching serve, outside StateDir, and appends its pins
	// (XDG_CONFIG_HOME, RECALL_SECRETS_FILE) after Env in serve's
	// environment and in ServeHarness.Env, so every runner's child reads
	// the same file. Env may then set neither variable. Nil leaves
	// sanitisedServeEnv's pins: no secrets file.
	Secrets *SecretsFixture

	// TopicCleanupHold, when non-empty, is a test-owned path (from
	// TopicCleanupHoldFile) that StartServe names in serve's
	// RECALL_TOPIC_CLEANUP_PAUSE, after Env: serve runs no Topic clean-up
	// batch until the file exists (ReleaseTopicCleanupHold creates it).
	// The expired-lease sweep is not held. Empty leaves the seam unset.
	TopicCleanupHold string

	// ConnectorBaseURL, when non-empty, is the loopback URL of a fake
	// source's web API (a fake's URL, such as the fake Slack Web API's):
	// StartServe sets config.ConnectorBaseURLEnvVar to it, after Env, in
	// serve's environment only, so the served connectors call the fake.
	// Empty leaves the variable unset (sanitisedServeEnv strips any
	// inherited value), so serve's connectors use their production URLs.
	ConnectorBaseURL string
}

// ServeHarness owns one live `recall serve` subprocess plus the
// transport-layer artifacts the three executors consume. Fields are
// exported so tests can inspect the buffered subprocess output on a
// failure without another accessor.
type ServeHarness struct {
	StateDir string
	// MCPPort is the resolved MCP loopback port and MCPURL is the
	// base URL the SDK Streamable HTTP client points its Endpoint at
	// (the transport mounts its handler at the root path). When
	// StartServe returns, Cmd's process holds the listener on MCPPort
	// (LoopbackPortHolder).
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
	// flows into every executor. With ServeOptions.Secrets set it also
	// ends with the secrets file's pins (Secrets.Env).
	Env []string

	// Secrets is the secrets file StartServe wrote for
	// ServeOptions.Secrets, or nil.
	Secrets *WrittenSecrets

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
// The output lives in a STABLE, reused directory (StableBuildDir) rather
// than a fresh os.MkdirTemp tree per test process. This is deliberate: the
// old code minted a random dir per `go test` invocation and never removed
// it, on the assumption that "$TMPDIR is reaped by the OS" — false on the
// shared VM this repo is developed on, where os.TempDir() lands on the
// home filesystem with no reaper (394 leaked dirs, 8.19 GB). A
// single reused location is self-limiting at one directory.
//
// os.UserCacheDir() is shared across every worktree and parallel `go test`
// process, and different worktrees need different binaries at the same
// time. So each process builds its own binary into its own instance of the
// stable dir (EnsureProcessArtifact): no other process rebuilds a binary
// this one execs, and building never waits on another process.
func EnsureRecallBinary() (string, error) {
	surfaceBinOnce.Do(func() {
		dir, err := StableBuildDir("surface-bin")
		if err != nil {
			surfaceBinErr = err
			return
		}
		root, err := moduleRootFromRuntime()
		if err != nil {
			surfaceBinErr = fmt.Errorf("locate module root: %w", err)
			return
		}
		inst, err := EnsureProcessArtifact(dir, func(inst string) error {
			cmd := exec.Command("go", "build", "-o", filepath.Join(inst, "recall"), "./cmd/recall")
			cmd.Dir = root
			if out, err := cmd.CombinedOutput(); err != nil {
				return fmt.Errorf("go build ./cmd/recall: %v\n%s", err, out)
			}
			return nil
		})
		if err != nil {
			surfaceBinErr = err
			return
		}
		surfaceBinPath = filepath.Join(inst, "recall")
		surfaceBinErr = warmRecallCompileCache(surfaceBinPath)
	})
	if surfaceBinErr != nil {
		return "", surfaceBinErr
	}
	return surfaceBinPath, nil
}

// PickFreePort binds :0 on loopback, reads the resolved port, closes
// the listener, and returns the port. The port comes from the kernel's
// ephemeral range and is free only at that moment (see
// port_ownership.go): any listener on :0 and any outgoing connection can
// be handed it next. A harness that launches serve picks its port with
// PickServePort instead (StartServe does), and one that launches a
// supervised child with PickSupervisorPort: both draw from below the
// ephemeral range (port_bands.go). A test that needs a port nothing
// answers on (e.g. asserting a dial is refused) uses ReserveClosedPort
// (closedport.Reserve in an in-package test of a package testkit
// imports), which holds the port closed until the test ends.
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
// the MCP surface to become reachable, and returns a ServeHarness. tb is
// used only for build-cache warmup logging, retry logging and a
// t.Cleanup that calls Close(); it is NOT used to fatal on wire
// behaviour. All errors are returned to the caller.
//
// An unpinned MCP port (ServeOptions.MCPPort zero) is picked with
// PickServePort, for the first launch and for every relaunch: it lies
// below the kernel's ephemeral range, so no listener on :0 and no
// outgoing connection is handed it while serve starts up, and it was
// never picked before in this process, so a relaunch never reuses a
// lost port. It stays reserved while this process lives, so no other
// test process's picker returns it, but a process that binds it by
// number without reserving it (port_bands.go) can still take it before
// serve binds it; the readiness wait and the relaunch below cover that.
//
// Readiness is WaitPortOwned: serve's process must hold the listener on
// its MCP port before the port is probed. The probe is sent only while
// serve held the port at the last read, and an answer from a socket
// serve lost or never held never counts, so readiness never passes on
// another process's answer. A serve that exits first fails readiness at
// once. A failed wait stops serve (SIGTERM, then a wait for its exit)
// before its output is read. When serve loses an unpinned port to
// another process (ServePortLost: its output reports its bind of the
// port refused as in use, whether it had exited by the deadline or was
// still tearing down then, or it is still running at the deadline while
// another process holds the port and serve holds none), StartServe
// launches again on a fresh port, up to ServeStartAttempts launches in
// all. A lost pinned port (ServeOptions.MCPPort) is returned at once.
// Any other readiness failure is returned at once without another
// launch.
//
// When a readiness wait fails, the returned error wraps ErrPortLost
// exactly when ServePortLost judged that launch's port lost: a pinned
// port lost, or an unpinned port lost on every launch. It also wraps
// ErrProcessExited exactly when that serve had exited by the deadline.
// A serve that exits for any other reason, even while another process
// holds its port, returns an error wrapping ErrProcessExited and not
// ErrPortLost; a serve still running at the deadline without having lost
// its port returns one wrapping neither. A failure to pick a port or to
// start serve wraps neither sentinel; after an earlier launch lost its
// port, the error names the ports lost.
//
// The subprocess env is sanitised: RECALL_EMBEDDER, RECALL_TEI_ENDPOINT,
// RECALL_LLM_ENDPOINT, RECALL_FAKE_CONCEPT_TABLE, and RECALL_QUERY_LOG
// (config.QueryLogEnvVar) are stripped from the parent env before
// opts.Env is appended, RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT are
// pinned to ClosedSidecarEndpoint, XDG_CONFIG_HOME is pinned to
// HarnessConfigHome() and RECALL_SECRETS_FILE (config.SecretsFileEnvVar)
// to empty. This prevents a stray value on the developer's
// shell from steering the subprocess into an unreachable backend or the
// wrong query-log posture, or into reading the developer's real
// supervisor config or secrets file, and keeps serve off the host's live
// sidecars; a suite that WANTS a specific embedder tier, sidecar (a
// fake's URL), query-log posture or config home passes the env vars
// via opts.Env, and a secrets file via opts.Secrets (written before
// launch; its pins are appended after opts.Env). StartServe refuses to
// launch serve, returning CheckSidecarEnv's error, when opts.Env leaves
// either sidecar endpoint unset, empty or on a production sidecar port;
// every runner refuses its CLI child the same way.
func StartServe(tb testing.TB, opts ServeOptions) (*ServeHarness, error) {
	tb.Helper()
	return startServe(tb, opts, PickServePort)
}

// startServe is StartServe with pickPort choosing each unpinned MCP
// port in place of PickServePort, so a test can hand serve a port
// another process holds.
func startServe(tb testing.TB, opts ServeOptions, pickPort func() (int, error)) (*ServeHarness, error) {
	tb.Helper()
	if opts.StateDir == "" {
		return nil, errors.New("testkit.StartServe: ServeOptions.StateDir is required")
	}
	bin, err := EnsureRecallBinary()
	if err != nil {
		return nil, fmt.Errorf("build recall binary: %w", err)
	}
	readiness := opts.ReadinessTimeout
	if readiness == 0 {
		readiness = DefaultReadinessTimeout
	}
	shutdown := opts.ShutdownTimeout
	if shutdown == 0 {
		shutdown = DefaultShutdownTimeout
	}

	// wired the config loader into serve; every
	// resident process now refuses on a missing model_config.yaml.
	// Cross-cutting acceptance tests that predate don't know
	// about the file, so testkit auto-writes a valid one naming the
	// fake tier's model ID BEFORE the subprocess starts. Tests that
	// intentionally exercise a config fault call WithMissingConfig /
	// WithUnparsableConfig / WithConfigModel BEFORE StartServe — the
	// helper is a no-op when the file already exists.
	ensureFakeModelConfigForStartServe(tb, opts.StateDir, opts.Env)
	if opts.Connectors != nil {
		if err := opts.Connectors.WriteTo(opts.StateDir); err != nil {
			return nil, err
		}
	}
	if opts.Visibility != nil {
		if err := opts.Visibility.WriteTo(opts.StateDir); err != nil {
			return nil, err
		}
	}
	if opts.TopicsConfig != nil {
		if err := opts.TopicsConfig.WriteTo(opts.StateDir); err != nil {
			return nil, err
		}
	}
	secrets, err := startServeSecrets(tb, opts)
	if err != nil {
		return nil, err
	}
	env := append([]string(nil), opts.Env...)
	if secrets != nil {
		env = append(env, secrets.Env...)
	}
	if opts.TopicCleanupHold != "" {
		env = append(env, TopicCleanupHoldEnv(opts.TopicCleanupHold))
	}
	// Registered before any launch, so it runs after the serve's stop.
	if !topicTxLogSet(env) {
		env = append(env, topicTxLogEntry(tb, func() time.Duration { return TopicBatchSpacingForEnv(env) }))
	}

	attempts := ServeStartAttempts
	if opts.MCPPort != 0 {
		attempts = 1
	}
	var lost []int
	// relaunchContext keeps the ports earlier launches lost on a failure
	// to pick a port or start serve again.
	relaunchContext := func(err error) error {
		if len(lost) > 0 {
			return fmt.Errorf("relaunch after serve lost MCP port(s) %v: %w", lost, err)
		}
		return err
	}
	for {
		mcpPort := opts.MCPPort
		if mcpPort == 0 {
			if mcpPort, err = pickPort(); err != nil {
				return nil, relaunchContext(err)
			}
		}
		if opts.BeforeLaunch != nil {
			if err := opts.BeforeLaunch(); err != nil {
				return nil, relaunchContext(fmt.Errorf("prepare serve launch: %w", err))
			}
		}
		h, err := launchServe(bin, opts, env, secrets, mcpPort, shutdown)
		if err != nil {
			return nil, relaunchContext(err)
		}
		err = waitServeReadiness(h, readiness)
		if err == nil {
			tb.Cleanup(func() { _ = h.Close() })
			return h, nil
		}
		// A serve that is still starting is stopped before anything else
		// runs on its state directory.
		_ = h.Close()
		output := h.Output.String()
		if !ServePortLost(err, output, mcpPort) {
			// Never wraps ErrPortLost: WaitPortOwned wraps it only for a
			// serve still running, which ServePortLost then counts as lost.
			return nil, fmt.Errorf("readiness: %w (subprocess output: %s)", err, output)
		}
		lost = append(lost, mcpPort)
		if !errors.Is(err, ErrPortLost) {
			// Serve's own output reports its bind refused as in use, which
			// WaitPortOwned cannot see: it never wraps ErrPortLost once serve
			// has exited, nor for a serve still running at the deadline (its
			// teardown after the refusal outlasting the wait) while no other
			// process listens on the port, as when a socket holds it bound
			// without listening. So the judgement is wrapped here; err keeps
			// ErrProcessExited exactly when serve had exited.
			err = fmt.Errorf("%w: serve's bind of 127.0.0.1:%d was refused as in use: %w", ErrPortLost, mcpPort, err)
		}
		switch {
		case opts.MCPPort != 0:
			return nil, fmt.Errorf("readiness: pinned MCP port %d: %w (subprocess output: %s)", mcpPort, err, output)
		case len(lost) == attempts:
			return nil, fmt.Errorf("readiness: serve lost its MCP port on all %d launches (ports %v): %w (subprocess output: %s)",
				attempts, lost, err, output)
		}
		tb.Logf("testkit.StartServe: serve lost MCP port %d to another process; launching again on a fresh port", mcpPort)
	}
}

// launchServe starts `recall serve` on mcpPort and returns its harness;
// it does not wait for readiness. It refuses to start serve, returning
// CheckSidecarEnv's error, when serve's final environment could reach a
// live sidecar (opts.Env undoing the closed-sidecar pin, say).
func launchServe(bin string, opts ServeOptions, env []string, secrets *WrittenSecrets, mcpPort int, shutdown time.Duration) (*ServeHarness, error) {
	buf := &SafeBuffer{}
	cmd := exec.Command(bin,
		"--state-dir", opts.StateDir,
		"serve",
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = append(sanitisedServeEnv(), env...)
	if opts.ConnectorBaseURL != "" {
		// Serve's environment only: a CLI child never calls a source.
		cmd.Env = append(cmd.Env, config.ConnectorBaseURLEnvVar+"="+opts.ConnectorBaseURL)
	}
	if err := CheckSidecarEnv(cmd.Env); err != nil {
		return nil, fmt.Errorf("start recall serve: %w", err)
	}
	cmd.Stdout = buf
	cmd.Stderr = buf
	// Die with the test process. A go test timeout panics and exits without
	// running t.Cleanup, which would otherwise leave this serve running
	// under init.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start recall serve: %w", err)
	}
	return &ServeHarness{
		StateDir:        opts.StateDir,
		MCPPort:         mcpPort,
		MCPURL:          fmt.Sprintf("http://127.0.0.1:%d", mcpPort),
		BinPath:         bin,
		Env:             env,
		Secrets:         secrets,
		Cmd:             cmd,
		Output:          buf,
		shutdownTimeout: shutdown,
	}, nil
}

// ServePortLost reports whether a failed readiness wait (WaitPortOwned's
// error, err) of a serve launched on MCP port means serve lost that port
// to another process, so a harness launches serve again on a fresh port
// and its error wraps ErrPortLost; output is serve's combined output,
// read after it has exited.
//
// The port is lost when serve's own output reports its bind of the port
// refused as in use (internal/mcp's "mcp: bind 127.0.0.1:<port>: ...
// address already in use"; the colon after the port keeps port 4600 from
// matching 46007), whether serve had exited by the deadline or was still
// running then. Serve prints that line only as it exits, after tearing
// down its runtime, and a loaded host can stretch that teardown past the
// deadline. A socket bound to the port without listening shows as no
// listener in the socket-table read, so serve's output is the only sign
// of that holder. When this reports true and err does not wrap
// ErrPortLost, a harness wraps it itself (StartServe does).
//
// Otherwise:
//
//   - Serve exited (err wraps ErrProcessExited): not lost, even if err
//     also wraps ErrPortLost or names another process holding the port
//     after serve exited. Serve may have refused to start for another
//     reason, such as its config, and another launch on the same state
//     directory would refuse the same way.
//   - Serve still running at the deadline: lost if another process held
//     the port and serve held none (err wraps ErrPortLost).
//
// Any other failure is not a lost port.
func ServePortLost(err error, output string, port int) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrPortLost) && !errors.Is(err, ErrProcessExited) {
		return true
	}
	bind := "bind " + net.JoinHostPort(mcp.LoopbackHost, fmt.Sprintf("%d", port)) + ":"
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(line, bind) && strings.Contains(line, syscall.EADDRINUSE.Error()) {
			return true
		}
	}
	return false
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
// RECALL_* backend selectors, sidecar endpoints on
// ClosedSidecarEndpoint) with the harness's recorded
// ServeOptions.Env appended. That means the embedder tier a suite
// picked via ServeOptions.Env (RECALL_EMBEDDER + tier-specific knobs
// like RECALL_TEI_ENDPOINT / RECALL_FAKE_CONCEPT_TABLE) flows into
// RunCLI automatically, so semantic and hybrid queries route through
// the same fake/real backend both surfaces do. One source of truth for
// the wire env: whatever the caller handed StartServe.
//
// req.Caller adds its flag (buildCLIArgs) and, for a named variable,
// sets that variable in this child's environment only. A refusal is an
// error whose text quotes stderr with the declared value redacted; use
// RunCLIQueryOutcome for the raw exit code and output.
func RunCLI(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*core.Page, error) {
	if h == nil {
		return nil, errors.New("testkit.RunCLI: nil harness")
	}
	args := buildCLIArgs(h.StateDir, req)
	ctx, cancel := context.WithTimeout(ctx, surfaceCallTimeout)
	defer cancel()
	cmd, err := cliCommand(ctx, h, args, req.Caller)
	if err != nil {
		return nil, req.Caller.redactErr(fmt.Errorf("recall query: %w", err))
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cliRunErr(ctx, cmd.Run()); err != nil {
		return nil, req.Caller.redactErr(fmt.Errorf("recall query: %w\n--- stderr ---\n%s", err, stderr.String()))
	}
	var page core.Page
	if err := json.Unmarshal(stdout.Bytes(), &page); err != nil {
		return nil, req.Caller.redactErr(fmt.Errorf("decode CLI JSON: %w\n--- stdout ---\n%s", err, stdout.String()))
	}
	return &page, nil
}

// buildCLIArgs maps a SurfaceRequest onto the `recall query` flag
// surface. Order matches cmd/recall/query.go so a reader can cross-
// check the two. Only cursor-set requests skip the fresh-query flags
// (surface validation on the CLI would reject them alongside --cursor).
// The caller declaration's global flag (if any) follows --state-dir,
// with or without a cursor.
func buildCLIArgs(stateDir string, req SurfaceRequest) []string {
	args := withCallerArgs([]string{"--state-dir", stateDir, "query", "--json"}, req.Caller)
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
	if req.Poster != nil {
		args = append(args, "--poster", *req.Poster)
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
// cursor (breaking change; see internal/mcp/server.go handleQuery).
// So RunMCP substitutes DefaultMCPIntent on a fresh request (empty Cursor)
// that carries no explicit Intent, keeping the acceptance suite green
// across the breaking change WITHOUT any test typing an intent literal.
// An explicit Intent always wins; a continuation request (Cursor set)
// never receives the default — mcpArgs already drops every fresh-query
// field, including intent, when Cursor is present. RunCLI does NOT
// default, mirroring the CLI surface where intent stays optional.
//
// req.Caller is sent as the mcp.PrincipalHeader on every request of the
// session (DialMCPHTTPCaller); with no declaration the session is
// DialMCPHTTP's. A tool error is an error whose text has the declared
// value redacted; use RunMCPQueryResult for the raw tool result.
func RunMCP(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*core.Page, error) {
	if h == nil {
		return nil, errors.New("testkit.RunMCP: nil harness")
	}
	// mcpQueryArgs applies the fresh-query default intent: a cursorless
	// request lacking an explicit Intent gets DefaultMCPIntent so the
	// handler's required-on-fresh gate passes.
	res, err := runMCPToolResult(ctx, h, MCPQueryToolName, mcpQueryArgs(req), req.Caller)
	if err != nil {
		return nil, err
	}
	if res.IsError {
		return nil, req.Caller.redactErr(fmt.Errorf("recall_query tool error: %s", mcpTextOf(res)))
	}
	body := mcpTextOf(res)
	if body == "" {
		return nil, errors.New("recall_query: empty TextContent")
	}
	var page core.Page
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		return nil, req.Caller.redactErr(fmt.Errorf("decode MCP TextContent: %w\n--- body ---\n%s", err, body))
	}
	return &page, nil
}

// mcpArgs mirrors internal/mcp.queryArgs field-by-field. Same absent-
// vs-explicit discipline as buildCLIArgs. req.Caller is never an
// argument: it travels only as the header.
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
	if req.Poster != nil {
		out["poster"] = *req.Poster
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
// MCP-dial helper; it sends no caller declaration. DialMCPHTTPCaller
// (surfacecaller.go) is the same dial with the mcp.PrincipalHeader on
// every request.
func DialMCPHTTP(ctx context.Context, baseURL string) (*sdk.ClientSession, error) {
	return dialMCP(ctx, baseURL, nil)
}

// dialMCP is DialMCPHTTP with the transport's HTTP client; nil keeps the
// SDK default client. Its session accepts response events up to
// mcp.MaxResponseEventBytes, the explicit bound the recall mcp-stdio
// bridge's upstream client also pins, so a test reads the largest Topic
// page through DialMCPHTTP and DialMCPHTTPCaller under the bridge's limit
// rather than whatever the SDK does with a zero MaxEventSize.
func dialMCP(ctx context.Context, baseURL string, httpClient *http.Client) (*sdk.ClientSession, error) {
	transport := &sdk.StreamableClientTransport{
		Endpoint:     baseURL,
		HTTPClient:   httpClient,
		MaxEventSize: mcp.MaxResponseEventBytes,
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
// UUID as minted by core.newRequestID. It is the single shared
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
//     than the requirement and would flake on codec micro-
//     changes)
//   - matched_posters: absent (nil) on one page and present on
//     another is a mismatch, as is an empty list against a non-empty
//     one; entries are compared in order, field by field, with a null
//     matched_name or current_name distinct from any value
//   - per-envelope posters: absent (nil) on one page and present
//     on another is a mismatch, as is an empty list against a non-empty
//     one; entries are compared in order, field by field: poster_id,
//     names_at_ingest (in order, a null list distinct from an empty one)
//     and current_name (null distinct from any value)
//
// Additionally, EVERY page (baseline included) must carry a request_id
// that is present and a well-formed canonical lowercase v4 UUID
// (WellFormedRequestID). This is a per-page shape assertion, NOT a
// cross-surface comparison: request_id values are deliberately never
// compared across surfaces because each surface run in the equivalence
// suite is a distinct fresh query and so legitimately mints a DISTINCT
// id. Comparing ids would flake on that by-design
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
				"surface %q: request_id absent (every fresh query mints one)", name))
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
		// matched_posters: presence, then entries in order.
		if diff := matchedPostersDiff(base.MatchedPosters, other.MatchedPosters); diff != "" {
			lines = append(lines, fmt.Sprintf(
				"matched_posters mismatch: %s, %s=%s %s=%s",
				diff, baseName, renderMatchedPosters(base.MatchedPosters),
				name, renderMatchedPosters(other.MatchedPosters)))
		}
		// Result count
		if len(base.Results) != len(other.Results) {
			lines = append(lines, fmt.Sprintf(
				"result count mismatch: %s=%d %s=%d",
				baseName, len(base.Results), name, len(other.Results)))
			continue
		}
		// Per-envelope: constituent identities and metadata, then score and posters.
		for i := range base.Results {
			bIDs := constituentItemIDs(base.Results[i])
			oIDs := constituentItemIDs(other.Results[i])
			if !int64SliceEqual(bIDs, oIDs) {
				lines = append(lines, fmt.Sprintf(
					"rank %d constituent IDs mismatch: %s=%v %s=%v",
					i, baseName, bIDs, name, oIDs))
				continue
			}
			b, o := base.Results[i], other.Results[i]
			if b.ConversationName != o.ConversationName || b.ConversationKind != o.ConversationKind ||
				!slices.Equal(b.Constituents, o.Constituents) || !slices.Equal(b.MatchedConstituents, o.MatchedConstituents) {
				lines = append(lines, fmt.Sprintf("rank %d conversation or constituent metadata mismatch between %s and %s", i, baseName, name))
			}
			bs := base.Results[i].Score
			os := other.Results[i].Score
			if math.Abs(bs-os) > epsilon {
				lines = append(lines, fmt.Sprintf(
					"rank %d score mismatch (epsilon=%g): %s=%g %s=%g",
					i, epsilon, baseName, bs, name, os))
			}
			bp, op := base.Results[i].Posters, other.Results[i].Posters
			if diff := hitPostersDiff(bp, op); diff != "" {
				lines = append(lines, fmt.Sprintf(
					"rank %d posters mismatch: %s, %s=%s %s=%s",
					i, diff, baseName, renderHitPosters(bp), name, renderHitPosters(op)))
			}
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("cross-surface equivalence failed (baseline=%q):\n  %s",
		baseName, strings.Join(lines, "\n  "))
}

// matchedPostersDiff describes the first difference between two pages'
// matched_posters, or returns "" when they agree. A nil list (the field
// absent) differs from any non-nil one, the empty list included.
func matchedPostersDiff(a, b []core.MatchedPoster) string {
	switch {
	case (a == nil) != (b == nil):
		return "present on one page only"
	case len(a) != len(b):
		return fmt.Sprintf("entry count %d vs %d", len(a), len(b))
	}
	for i := range a {
		switch {
		case a[i].PosterID != b[i].PosterID:
			return fmt.Sprintf("entry %d poster_id differs", i)
		case !sameOptionalName(a[i].MatchedName, b[i].MatchedName):
			return fmt.Sprintf("entry %d matched_name differs", i)
		case !sameOptionalName(a[i].CurrentName, b[i].CurrentName):
			return fmt.Sprintf("entry %d current_name differs", i)
		}
	}
	return ""
}

// sameOptionalName reports whether two nullable names agree: both null,
// or both present and equal.
func sameOptionalName(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// renderMatchedPosters renders a matched_posters list for a diagnostic:
// "absent" for nil, null names as null.
func renderMatchedPosters(ms []core.MatchedPoster) string {
	if ms == nil {
		return "absent"
	}
	name := func(p *string) string {
		if p == nil {
			return "null"
		}
		return fmt.Sprintf("%q", *p)
	}
	parts := make([]string, len(ms))
	for i, m := range ms {
		parts[i] = fmt.Sprintf("{%s matched=%s current=%s}", m.PosterID, name(m.MatchedName), name(m.CurrentName))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// hitPostersDiff describes the first difference between two envelopes'
// posters, or returns "" when they agree. A nil list (the field absent)
// differs from any non-nil one, the empty list included; within an entry
// a null names_at_ingest differs from an empty one.
func hitPostersDiff(a, b []coretype.HitPoster) string {
	switch {
	case (a == nil) != (b == nil):
		return "present on one page only"
	case len(a) != len(b):
		return fmt.Sprintf("entry count %d vs %d", len(a), len(b))
	}
	for i := range a {
		switch {
		case a[i].PosterID != b[i].PosterID:
			return fmt.Sprintf("entry %d poster_id differs", i)
		case (a[i].NamesAtIngest == nil) != (b[i].NamesAtIngest == nil):
			return fmt.Sprintf("entry %d names_at_ingest null on one page only", i)
		case !slices.Equal(a[i].NamesAtIngest, b[i].NamesAtIngest):
			return fmt.Sprintf("entry %d names_at_ingest differs", i)
		case !sameOptionalName(a[i].CurrentName, b[i].CurrentName):
			return fmt.Sprintf("entry %d current_name differs", i)
		}
	}
	return ""
}

// renderHitPosters renders an envelope's posters for a diagnostic:
// "absent" for nil, a null names_at_ingest or current_name as null.
func renderHitPosters(ps []coretype.HitPoster) string {
	if ps == nil {
		return "absent"
	}
	parts := make([]string, len(ps))
	for i, p := range ps {
		names := "null"
		if p.NamesAtIngest != nil {
			quoted := make([]string, len(p.NamesAtIngest))
			for j, n := range p.NamesAtIngest {
				quoted[j] = fmt.Sprintf("%q", n)
			}
			names = "[" + strings.Join(quoted, " ") + "]"
		}
		current := "null"
		if p.CurrentName != nil {
			current = fmt.Sprintf("%q", *p.CurrentName)
		}
		parts[i] = fmt.Sprintf("{%s at_ingest=%s current=%s}", p.PosterID, names, current)
	}
	return "[" + strings.Join(parts, " ") + "]"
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

// HermeticRecallEnv is the one builder of a test-launched recall child's
// environment. It returns base (typically os.Environ()) with the
// recall backend selectors stripped, RECALL_TEI_ENDPOINT and
// RECALL_LLM_ENDPOINT pinned to ClosedSidecarEndpoint, XDG_CONFIG_HOME
// pinned to HarnessConfigHome(), RECALL_SECRETS_FILE pinned to empty,
// RECALL_STATE_DIR stripped, XDG_DATA_HOME pinned to HarnessDataHome(),
// and a fake-tier default APPENDED: RECALL_EMBEDDER=fake plus
// RECALL_FAKE_CONCEPT_TABLE pointing at the process-wide testkit concept
// table file (EnsureFakeConceptTablePath). base is not modified.
// The SQLite compilation cache is also pinned to this test process's private
// temp directory, never inherited from base or set in the parent's environment.
//
// Every testkit launcher that starts recall from the test process's
// environment builds on it (sanitisedServeEnv), and a launcher outside
// testkit does too: append the child's own entries after it (os/exec's
// last entry wins), then check the final environment with
// CheckSidecarEnv or RequireSidecarEnv before starting the child. A
// launcher that needs more of the default locations pinned (HOME,
// XDG_STATE_HOME, XDG_CACHE_HOME), which it leaves inherited, appends them
// the same way.
//
// Three-part discipline:
//
//   - Strip: a stray RECALL_EMBEDDER / RECALL_TEI_ENDPOINT /
//     RECALL_LLM_ENDPOINT / RECALL_FAKE_CONCEPT_TABLE on the developer's
//     shell can't steer the subprocess into an unreachable backend, and a
//     stray RECALL_QUERY_LOG (config.QueryLogEnvVar) can't flip the
//     capture posture or hard-fail serve startup on an invalid value.
//   - Pin: RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT are re-set to
//     ClosedSidecarEndpoint (ClosedSidecarEnv, sidecar_endpoints.go)
//     rather than left unset, so the child never falls back to the
//     production defaults (127.0.0.1:8080 and :8081), the live sidecars of
//     a host running a recall stack. Serve dials the chunker whatever the
//     embedder tier: its chunker health probe on every status and query,
//     and its chunk and summary workers. A test that wants a sidecar sets
//     the variable to a fake's URL (StartFakeTEIServer,
//     StartFakeLlamaServer) via ServeOptions.Env.
//   - Prime: status wiring introduced a
//     tier-aware embedder health probe. Without RECALL_EMBEDDER=fake +
//     RECALL_FAKE_CONCEPT_TABLE=<valid path>, the subprocess resolves
//     the default TEI tier, dials the loopback default, probe reports
//     down, and the query-refusal gate refuses EVERY query of an open
//     install — including browse — under the no-partial-degradation
//     rule (a connector deployment would still serve browse and
//     lexical). Priming the
//     env to the fake tier here matches the "unit-tier CLI seam"
//     convention so every harness run defaults to a self-contained,
//     network-free embedder.
//   - Pin: XDG_CONFIG_HOME (config.ConfigHomeEnvVar) is stripped and
//     re-set to HarnessConfigHome(), so a harness subprocess never resolves
//     the developer's real ~/.config/recall/supervisor.yaml. The
//     pin applies even when the developer's shell leaves the variable unset:
//     the unset branch would fall back to $HOME/.config. A test that wants a
//     supervisor config appends SupervisorConfigFixture.Env() via
//     ServeOptions.Env. RECALL_SECRETS_FILE (config.SecretsFileEnvVar)
//     is pinned with it, to empty, so the secrets file resolves to
//     HarnessConfigHome()/recall/secrets.env, which never exists: no
//     harness child reads a developer's secrets file through either
//     variable. A test that wants one passes ServeOptions.Secrets or
//     WrittenSecrets.Env (secrets.go).
//   - Pin: RECALL_STATE_DIR (config.StateDirEnvVar) is stripped and
//     XDG_DATA_HOME re-set to HarnessDataHome(), a read-only directory,
//     so a child that resolves the default state directory (one run
//     without --state-dir, whose invocation-log write then resolves from
//     the environment) can never land on the developer's real
//     ~/.local/share/recall: the default resolves inside
//     HarnessDataHome(), where the resolver cannot create it. An
//     explicit --state-dir is unaffected (the flag wins, for a rejection
//     cobra refused before parsing it too); a test that wants an
//     env-resolved state dir appends RECALL_STATE_DIR via
//     ServeOptions.Env.
//   - Strip: config.ConnectorBaseURLEnvVar, the connectors' loopback
//     base-URL override, so a developer's shell never steers a test's
//     connectors; StartServe sets it only from
//     ServeOptions.ConnectorBaseURL.
//
// Callers that WANT a different tier append their own env vars via
// ServeOptions.Env — later Env entries override earlier ones per the
// os/exec KEY=VALUE last-wins rule, so a caller supplying
// RECALL_EMBEDDER=tei + a fake's RECALL_TEI_ENDPOINT still gets the TEI
// tier without a helper.
//
// Errors from EnsureFakeConceptTablePath propagate as a warning-only
// signal: the priming pair is dropped so the sanitised env stays
// forward-compatible with callers that supply their own tier. In that
// (extremely unlikely) path the subprocess reverts to the default TEI
// tier, whose endpoint is still ClosedSidecarEndpoint, so its embedder
// reports down rather than reaching a live one.
func HermeticRecallEnv(base []string) []string {
	strip := map[string]struct{}{
		"RECALL_EMBEDDER":           {},
		"RECALL_TEI_ENDPOINT":       {},
		"RECALL_LLM_ENDPOINT":       {},
		"RECALL_FAKE_CONCEPT_TABLE": {},
		// A stray RECALL_QUERY_LOG on the developer's shell would leak into
		// every harness subprocess (serve + every RunCLI leg), silently
		// steering the capture posture out from under a test — and
		// hard-failing serve startup entirely on an invalid value. Strip it
		// here so the child env is neutral; a suite that WANTS a specific
		// posture passes config.QueryLogEnvVar=... via ServeOptions.Env
		// (last-wins over this sanitised base).
		config.QueryLogEnvVar: {},
		// A stray RECALL_INVOCATION_LOG_CAP (config.InvocationLogCapEnvVar) is
		// stripped for the same reason: a bogus value on the developer's shell
		// would hard-fail serve startup (the resolver rejects any
		// non-positive-integer), and even a valid override would silently
		// reshape the retention bound out from under a test. A suite that WANTS
		// a specific cap passes config.InvocationLogCapEnvVar=... via
		// ServeOptions.Env (last-wins over this sanitised base).
		config.InvocationLogCapEnvVar: {},
		// Re-set below to the harness-owned config home.
		config.ConfigHomeEnvVar: {},
		// Re-set below to empty, so the secrets path resolves inside the
		// harness config home, where no secrets file exists.
		config.SecretsFileEnvVar: {},
		// Stripped, and XDG_DATA_HOME re-set below to the read-only
		// harness data home, so no child resolves the real default state
		// directory.
		config.StateDirEnvVar: {},
		xdgDataHomeEnvVar:     {},
		// The connectors' base-URL override: a stray value on the
		// developer's shell must never point a test's serve at another
		// source (or refuse its start). StartServe sets it only for a
		// test that hands serve a fake (ServeOptions.ConnectorBaseURL).
		config.ConnectorBaseURLEnvVar:    {},
		sqlitewasm.CompileCacheDirEnvVar: {},
		// Timing seams require an explicit child opt-in, including when a
		// serial test shortens only its own in-process setup work.
		store.TopicBatchSpacingEnvVar:  {},
		store.TopicRetryInitialEnvVar:  {},
		worker.TopicReembedCheckEnvVar: {},
		serve.SlackStartWaitEnvVar:     {},
	}
	out := make([]string, 0, len(base)+7)
	for _, kv := range base {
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
	out = append(out, ClosedSidecarEnv()...)
	out = append(out, secretsEnv(HarnessConfigHome(), "")...)
	out = append(out, xdgDataHomeEnvVar+"="+HarnessDataHome())
	out = append(out, recallCompileCacheEnv())
	if path, err := EnsureFakeConceptTablePath(); err == nil && path != "" {
		out = append(out,
			"RECALL_EMBEDDER=fake",
			"RECALL_FAKE_CONCEPT_TABLE="+path,
		)
	}
	return out
}

// sanitisedServeEnv is HermeticRecallEnv over the test process's own
// environment: the base every testkit launcher (serve, the CLI runners,
// the upgrade and visibility-matrix harnesses) appends a child's entries
// to.
func sanitisedServeEnv() []string {
	return HermeticRecallEnv(os.Environ())
}

// waitServeReadiness waits until h's serve process holds its MCP port
// and the MCP Streamable HTTP surface there answers an HTTP-level probe
// the SDK handler itself answers (WaitPortOwned), or serve exits, or
// the timeout elapses.
//
// The MCP check is deliberately NOT a bare TCP dial: the SDK
// Streamable HTTP handler is only meaningfully up once it answers an
// HTTP request. We POST an MCP-shaped body and treat ANY
// handler-originated HTTP response (any status code — the handler
// answers 400/405/406/200 depending on headers, all of which prove
// the handler is mounted and serving) as ready. Only a connection-
// level failure (dial refused, no response) is "not yet ready". Any
// answer counts only because WaitPortOwned sends the probe only while
// serve held the port at the last read, and counts it only if serve
// still holds the port after it.
func waitServeReadiness(h *ServeHarness, timeout time.Duration) error {
	probeClient := &http.Client{Timeout: 200 * time.Millisecond}
	return WaitPortOwned(h.Cmd.Process.Pid, h.MCPPort, timeout, func() bool {
		return mcpHandlerAnswers(probeClient, h.MCPURL)
	})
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
