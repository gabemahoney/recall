package acceptance

// SR-8 failure-matrix row: sqlite unavailable + SR-9/D1 hang
// responsiveness (E14 Task 3, t3.o7w.kh.hh.p2).
//
// Two contracts pinned in one file because both use the same
// in-process tri-surface harness (REST + MCP + direct statusFn) built
// once and driven with different fault knobs per subtest.
//
// # SQLite-down contract
//
//   - DBFault.SetDown(true) makes ProbeDB report down with
//     ReasonDatabaseUnavailable while the STATUS path stays answerable
//     — the D2 "status always 200" property is the whole point of the
//     unified availability seam.
//   - All three surfaces return within a bounded deadline (context, no
//     wall-clock sleep) and REST is HTTP 200 with both paths not_op
//     and reason=ReasonDatabaseUnavailable.
//
// # Hang responsiveness (SR-9 / D1)
//
//   - With FakeTEI.SetHang(true), Status answers within ~2×
//     DefaultProbeTimeout on all three surfaces; both paths not_op
//     with the embedder reason (either the bare ReasonEmbedderDown or
//     FormatTimeoutReason of it — the race between op-returns and
//     probeCtx.Done() picks one non-deterministically; both start with
//     the reason constant, so a prefix match covers both).
//   - With FakeLlama.SetHang(true) (embedder healthy), the matrix
//     result is chunker-down: query operational, ingest not_op with
//     the chunker reason (bare or timeout-suffixed, same rationale).
//
// # Why in-process tri-surface
//
// DBFault is a nil-swap on the *sql.DB handle — no env var reaches it,
// so the SQLite-down half REQUIRES the in-process harness team-lead's
// r5 brief pinned. SetHang controls are on the fake sidecar server —
// they work in-process too, and reusing the same harness for both
// halves lets each subtest exercise the timeout budget under one
// availability.Probes instance.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// hangResponsivenessBound bounds the per-surface Status latency under
// a hanging dependency. 2× DefaultProbeTimeout matches the r5 brief:
// one budget for the hang to fire the client-side deadline, one
// budget of head-room for the fan-out + surface encoding overhead
// under -race.
var hangResponsivenessBound = 2 * availability.DefaultProbeTimeout

// dbDownResponsivenessBound bounds Status latency with the DB fault
// armed. The DB probe returns instantly (nil handle short-circuits),
// so this is just the max of the other four probes' healthy latency
// plus surface overhead — 2× the probe timeout is generous under -race.
var dbDownResponsivenessBound = 2 * availability.DefaultProbeTimeout

// TestStatus_SqliteDownAndHangResponsiveness exercises the whole file
// against one shared in-process harness. Each subtest resets fault
// knobs so a later subtest sees a clean state.
func TestStatus_SqliteDownAndHangResponsiveness(t *testing.T) {
	h := startInProcessStatusHarness(t)

	t.Run("db_down_all_surfaces_answer", func(t *testing.T) {
		defer h.reset()
		h.dbFault.SetDown(true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Direct statusFn (CLI-equivalent JSON encoding is byte-for-byte
		// json.Marshal of the same struct; the CLI subcommand's
		// renderStatusJSON is the identity render).
		if _, err := h.timeStatusDirect(ctx, dbDownResponsivenessBound); err != nil {
			t.Fatalf("direct statusFn: %v", err)
		}
		// REST — must be HTTP 200 per D2; parse the body.
		restStatus, restBody, err := h.timeStatusREST(ctx, dbDownResponsivenessBound)
		if err != nil {
			t.Fatalf("REST /v1/status: %v", err)
		}
		if restStatus != http.StatusOK {
			t.Fatalf("REST /v1/status returned %d; D2 requires 200 even when DB is down\nbody=%s",
				restStatus, string(restBody))
		}
		var restDecoded availability.Status
		if err := json.Unmarshal(restBody, &restDecoded); err != nil {
			t.Fatalf("decode REST body: %v\n--- body ---\n%s", err, string(restBody))
		}
		assertDBDownStatus(t, "rest", restDecoded)

		// MCP — must return success (no IsError) with a decoded body.
		mcpDecoded, err := h.timeStatusMCP(ctx, dbDownResponsivenessBound)
		if err != nil {
			t.Fatalf("MCP recall_status: %v", err)
		}
		assertDBDownStatus(t, "mcp", mcpDecoded)

		// Direct = CLI equivalent — assert against the same struct.
		direct := h.probes.Status(ctx)
		assertDBDownStatus(t, "cli(direct)", direct)
	})

	t.Run("embedder_hang_all_surfaces_answer_within_bound", func(t *testing.T) {
		defer h.reset()
		h.fakeTEI.SetHang(true)
		defer h.fakeTEI.SetHang(false)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		direct, err := h.timeStatusDirect(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("direct statusFn under embedder hang: %v", err)
		}
		assertEmbedderDownStatus(t, "cli(direct)", direct)

		restStatus, restBody, err := h.timeStatusREST(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("REST /v1/status under embedder hang: %v", err)
		}
		if restStatus != http.StatusOK {
			t.Fatalf("REST /v1/status returned %d under embedder hang; want 200 per D2",
				restStatus)
		}
		var restDecoded availability.Status
		if err := json.Unmarshal(restBody, &restDecoded); err != nil {
			t.Fatalf("decode REST body: %v", err)
		}
		assertEmbedderDownStatus(t, "rest", restDecoded)

		mcpDecoded, err := h.timeStatusMCP(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("MCP recall_status under embedder hang: %v", err)
		}
		assertEmbedderDownStatus(t, "mcp", mcpDecoded)
	})

	t.Run("chunker_hang_all_surfaces_answer_within_bound", func(t *testing.T) {
		defer h.reset()
		h.fakeLlama.SetHang(true)
		defer h.fakeLlama.SetHang(false)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		direct, err := h.timeStatusDirect(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("direct statusFn under chunker hang: %v", err)
		}
		assertChunkerDownStatus(t, "cli(direct)", direct)

		restStatus, restBody, err := h.timeStatusREST(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("REST /v1/status under chunker hang: %v", err)
		}
		if restStatus != http.StatusOK {
			t.Fatalf("REST returned %d under chunker hang; want 200", restStatus)
		}
		var restDecoded availability.Status
		if err := json.Unmarshal(restBody, &restDecoded); err != nil {
			t.Fatalf("decode REST body: %v", err)
		}
		assertChunkerDownStatus(t, "rest", restDecoded)

		mcpDecoded, err := h.timeStatusMCP(ctx, hangResponsivenessBound)
		if err != nil {
			t.Fatalf("MCP recall_status under chunker hang: %v", err)
		}
		assertChunkerDownStatus(t, "mcp", mcpDecoded)
	})
}

// inProcessStatusHarness wires one availability.Probes closure into
// three surfaces (direct, REST, MCP), all reading the same statusFn.
// Fault knobs (dbFault, fakeTEI, fakeLlama, fakeTail) are exported so
// subtests can flip them; reset() puts every knob back to the
// "everything healthy" baseline.
type inProcessStatusHarness struct {
	probes    *availability.Probes
	dbFault   *testkit.DBFault
	fakeTEI   *testkit.FakeTEIServer
	fakeLlama *testkit.FakeLlamaServer
	fakeTail  *testkit.FakeTail
	// handle exposes the underlying testkit.Load handle so a
	// harness-consuming test can drive real corpus-backed
	// core.QueryPage calls through the same *store.Store the harness's
	// probes read.
	handle  *testkit.Handle
	restURL string
	mcpURL  string
}

// startInProcessStatusHarness builds the shared availability.Probes
// wired to fault-injectable fakes plus a real store, and stands up
// REST + MCP servers reading the same probes.Status closure.
func startInProcessStatusHarness(t *testing.T) *inProcessStatusHarness {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	handle := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})

	dbFault := testkit.NewDBFault(t, handle.Store.DB())
	fakeTEI := testkit.StartFakeTEIServer(t)
	fakeLlama := testkit.StartFakeLlamaServer(t)
	fakeTail := testkit.NewFakeTail()
	// Baseline healthy tail so ingest.state depends only on chunker/DB
	// signals under the hang/db scenarios.
	fakeTail.SetConnected(true)
	fakeTail.SetGapRepairComplete(true)

	// build fresh Probes on every Status call so DBFault.DB() is
	// re-read after SetDown flips — the closure encapsulates the same
	// pattern the team-lead brief called out.
	probes := &availability.Probes{
		DB:       dbFault.DB(),
		Embedder: fakeTEI.HealthChecker(),
		Chunker:  fakeLlama.HealthChecker(),
		Tail:     fakeTail,
		Upgrade:  availability.NewUpgradeStateReader(handle.Store.DB()),
	}
	// One statusFn every surface reads. The DB pointer is updated by
	// rewiring Probes.DB on every Status call so a mid-test SetDown
	// affects the very next fan-out.
	statusFn := rest.StatusFunc(func(ctx context.Context) availability.Status {
		probes.DB = dbFault.DB()
		return probes.Status(ctx)
	})

	// REST server on an ephemeral port. Query/Annotate are wired to
	// panic-if-invoked stubs — the acceptance file only exercises
	// GET /v1/status, so any invocation of the other closures is a
	// wiring bug we want to surface loudly.
	restSrv := rest.New(0, rest.Deps{
		Query:    panicRESTQuery(t),
		Annotate: panicRESTAnnotate(t),
		Status:   statusFn,
	})
	restReady := make(chan struct{})
	restCtx, restCancel := context.WithCancel(context.Background())
	var restWG sync.WaitGroup
	restWG.Add(1)
	go func() {
		defer restWG.Done()
		if err := restSrv.Start(restCtx, restReady); err != nil {
			t.Logf("rest.Start returned: %v", err)
		}
	}()
	select {
	case <-restReady:
	case <-time.After(3 * time.Second):
		restCancel()
		restWG.Wait()
		t.Fatalf("rest.Server.Start did not signal ready within 3s")
	}
	t.Cleanup(func() {
		restCancel()
		restWG.Wait()
	})

	// MCP server on an ephemeral loopback port (Addr() resolves the
	// bound host:port after ready).
	mcpDeps := mcp.Deps{
		Query:    panicMCPQuery(t),
		Annotate: panicMCPAnnotate(t),
		Status:   mcp.StatusFunc(statusFn),
	}
	mcpSrv := mcp.New(0, mcpDeps)
	mcpReady := make(chan struct{})
	mcpCtx, mcpCancel := context.WithCancel(context.Background())
	var mcpWG sync.WaitGroup
	mcpWG.Add(1)
	go func() {
		defer mcpWG.Done()
		if err := mcpSrv.Start(mcpCtx, mcpReady); err != nil {
			t.Logf("mcp.Start returned: %v", err)
		}
	}()
	select {
	case <-mcpReady:
	case <-time.After(3 * time.Second):
		mcpCancel()
		mcpWG.Wait()
		t.Fatalf("mcp.Server.Start did not signal ready within 3s")
	}
	t.Cleanup(func() {
		mcpCancel()
		mcpWG.Wait()
	})

	return &inProcessStatusHarness{
		probes:    probes,
		dbFault:   dbFault,
		fakeTEI:   fakeTEI,
		fakeLlama: fakeLlama,
		fakeTail:  fakeTail,
		handle:    handle,
		restURL:   "http://" + restSrv.Addr(),
		mcpURL:    "http://" + mcpSrv.Addr(),
	}
}

// reset returns every fault knob to the "healthy baseline" so a
// subtest that ran with a fault armed does not leak state into the
// next subtest.
func (h *inProcessStatusHarness) reset() {
	h.dbFault.SetDown(false)
	h.fakeTEI.SetHealthy(true)
	h.fakeTEI.SetHang(false)
	h.fakeLlama.SetHealthy(true)
	h.fakeLlama.SetHang(false)
	h.fakeTail.SetConnected(true)
	h.fakeTail.SetGapRepairComplete(true)
}

// timeStatusDirect calls probes.Status under a bounded sub-context and
// fails if latency exceeds the caller-supplied bound.
func (h *inProcessStatusHarness) timeStatusDirect(ctx context.Context, bound time.Duration) (availability.Status, error) {
	callCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	start := time.Now()
	// Rewire DB inside the harness's statusFn (the REST/MCP servers
	// hold the same closure, so this stays consistent).
	h.probes.DB = h.dbFault.DB()
	s := h.probes.Status(callCtx)
	elapsed := time.Since(start)
	if elapsed > bound {
		return s, errors.New("statusFn exceeded latency bound: " + elapsed.String() + " > " + bound.String())
	}
	return s, nil
}

// timeStatusREST issues GET /v1/status under a bounded sub-context and
// fails if latency exceeds bound. Returns the raw status code + body
// so the caller can assert D2 (200) and decode the availability.Status.
func (h *inProcessStatusHarness) timeStatusREST(ctx context.Context, bound time.Duration) (int, []byte, error) {
	callCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, h.restURL+rest.StatusPath, nil)
	if err != nil {
		return 0, nil, err
	}
	client := &http.Client{Timeout: bound + 200*time.Millisecond}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	elapsed := time.Since(start)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	if elapsed > bound {
		return resp.StatusCode, body,
			errors.New("REST /v1/status exceeded latency bound: " + elapsed.String() + " > " + bound.String())
	}
	return resp.StatusCode, body, nil
}

// timeStatusMCP calls the recall_status tool over the harness's HTTP
// MCP endpoint under a bounded sub-context and fails if latency
// exceeds bound. The bound applies to the CallTool round-trip.
func (h *inProcessStatusHarness) timeStatusMCP(ctx context.Context, bound time.Duration) (availability.Status, error) {
	var zero availability.Status
	callCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()

	session, err := testkit.DialMCPHTTP(callCtx, h.mcpURL)
	if err != nil {
		return zero, err
	}
	defer func() {
		_ = session.Close()
	}()

	start := time.Now()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{
		Name:      "recall_status",
		Arguments: map[string]any{},
	})
	elapsed := time.Since(start)
	if err != nil {
		return zero, err
	}
	if res.IsError {
		return zero, errors.New("recall_status IsError=true")
	}
	if elapsed > bound {
		return zero, errors.New("MCP recall_status exceeded latency bound: " + elapsed.String() + " > " + bound.String())
	}
	// Decode the TextContent JSON.
	var body string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			body += tc.Text
		}
	}
	if body == "" {
		return zero, errors.New("recall_status: empty TextContent")
	}
	var s availability.Status
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		return zero, err
	}
	return s, nil
}

// panicRESTQuery / panicRESTAnnotate / panicMCPQuery / panicMCPAnnotate
// are wiring guards: the acceptance suite here only exercises the
// status surface, so an invocation of a non-status closure is a wiring
// bug we want to surface loudly.
//
// # Why t.Errorf + return, not t.Fatalf
//
// These closures run on the REST/MCP server's request-handling
// goroutines, NOT the test goroutine. testing.T.FailNow (which
// t.Fatalf calls) is documented as undefined behavior outside the
// test goroutine — it uses runtime.Goexit, which unwinds the WRONG
// stack when called from a request handler. t.Errorf is safe from any
// goroutine (it only appends to the test's message buffer + marks
// failed), so we log the wiring bug loudly and return a bogus error
// to the caller; the test goroutine observes the failure via t.Failed
// on the enclosing subtest's return path.
func panicRESTQuery(t *testing.T) rest.QueryFunc {
	return func(context.Context, core.PageRequest) (*core.Page, error) {
		t.Errorf("Deps.Query invoked from a status-only test")
		return nil, errStatusOnlyStubInvoked
	}
}
func panicRESTAnnotate(t *testing.T) rest.AnnotateFunc {
	return func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
		t.Errorf("Deps.Annotate invoked from a status-only test")
		return core.AnnotateResult{}, errStatusOnlyStubInvoked
	}
}
func panicMCPQuery(t *testing.T) mcp.QueryFunc {
	return func(context.Context, core.PageRequest) (*core.Page, error) {
		t.Errorf("Deps.Query invoked from a status-only test")
		return nil, errStatusOnlyStubInvoked
	}
}
func panicMCPAnnotate(t *testing.T) mcp.AnnotateFunc {
	return func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
		t.Errorf("Deps.Annotate invoked from a status-only test")
		return core.AnnotateResult{}, errStatusOnlyStubInvoked
	}
}

// errStatusOnlyStubInvoked is the sentinel the panic-guard closures
// return when they fire. The message is intentionally distinctive so
// a caller who accidentally hits one sees the guard name rather than
// a plausible-looking core error and knows to check the wiring.
var errStatusOnlyStubInvoked = errors.New("acceptance: status-only test stub invoked")

// assertDBDownStatus asserts both paths not_operational with
// ReasonDatabaseUnavailable. Reason is the bare constant here — the
// nil-DB short-circuit returns before runBool spins any goroutine, so
// there is no timeout race to accommodate.
func assertDBDownStatus(t *testing.T, surface string, s availability.Status) {
	t.Helper()
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("surface %q: query.state = %q; want %q",
			surface, s.Query.State, availability.StateNotOperational)
	}
	if s.Query.Reason != availability.ReasonDatabaseUnavailable {
		t.Errorf("surface %q: query.reason = %q; want %q",
			surface, s.Query.Reason, availability.ReasonDatabaseUnavailable)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("surface %q: ingest.state = %q; want %q",
			surface, s.Ingest.State, availability.StateNotOperational)
	}
	if s.Ingest.Reason != availability.ReasonDatabaseUnavailable {
		t.Errorf("surface %q: ingest.reason = %q; want %q",
			surface, s.Ingest.Reason, availability.ReasonDatabaseUnavailable)
	}
}

// assertEmbedderDownStatus asserts both paths not_op with the embedder
// reason. Under hang mode the runBool select races between op-returns
// (bare reason) and probeCtx.Done() (FormatTimeoutReason of the same
// reason); both start with the reason constant, so a prefix match
// covers the non-determinism without loosening the semantic pin.
func assertEmbedderDownStatus(t *testing.T, surface string, s availability.Status) {
	t.Helper()
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("surface %q: query.state = %q; want %q",
			surface, s.Query.State, availability.StateNotOperational)
	}
	if !strings.HasPrefix(s.Query.Reason, availability.ReasonEmbedderDown) {
		t.Errorf("surface %q: query.reason = %q; want prefix %q",
			surface, s.Query.Reason, availability.ReasonEmbedderDown)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("surface %q: ingest.state = %q; want %q",
			surface, s.Ingest.State, availability.StateNotOperational)
	}
	if !strings.HasPrefix(s.Ingest.Reason, availability.ReasonEmbedderDown) {
		t.Errorf("surface %q: ingest.reason = %q; want prefix %q",
			surface, s.Ingest.Reason, availability.ReasonEmbedderDown)
	}
}

// assertChunkerDownStatus asserts query operational, ingest not_op
// with the chunker reason (prefix-matched to accept the hang timeout
// race — same rationale as assertEmbedderDownStatus).
func assertChunkerDownStatus(t *testing.T, surface string, s availability.Status) {
	t.Helper()
	if s.Query.State != availability.StateOperational {
		t.Errorf("surface %q: query.state = %q; want %q (D5: chunker gates ingest only)",
			surface, s.Query.State, availability.StateOperational)
	}
	if s.Query.Reason != "" {
		t.Errorf("surface %q: query.reason = %q; want empty on operational path",
			surface, s.Query.Reason)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("surface %q: ingest.state = %q; want %q",
			surface, s.Ingest.State, availability.StateNotOperational)
	}
	if !strings.HasPrefix(s.Ingest.Reason, availability.ReasonChunkerDown) {
		t.Errorf("surface %q: ingest.reason = %q; want prefix %q",
			surface, s.Ingest.Reason, availability.ReasonChunkerDown)
	}
}

// silence unused import warnings for stdlib packages only referenced
// via inlined helpers (net imported for potential future uses when
// the helper set grows; kept explicit rather than blank so a real use
// will find it).
var _ net.Conn
var _ coretype.RetrievalMode
