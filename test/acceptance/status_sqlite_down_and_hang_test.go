package acceptance

// failure-matrix row: sqlite unavailable + hang
// responsiveness.
//
// Two contracts pinned in one file because both use the same
// in-process two-surface harness (MCP + direct statusFn) built once and
// driven with different fault knobs per subtest.
//
// # SQLite-down contract
//
//   - DBFault.SetDown(true) makes ProbeDB report down with
//     ReasonDatabaseUnavailable while the STATUS path stays answerable
//     — the D2 "status always answerable" property is the whole point
//     of the unified availability seam.
//   - Both surfaces return within a bounded deadline (context, no
//     wall-clock sleep) with both paths not_op and
//     reason=ReasonDatabaseUnavailable.
//
// # Hang responsiveness
//
//   - With FakeTEI.SetHang(true), Status answers within ~2×
//     DefaultProbeTimeout on both surfaces; both paths not_op
//     with the embedder reason (either the bare ReasonEmbedderDown or
//     FormatTimeoutReason of it — the race between op-returns and
//     probeCtx.Done() picks one non-deterministically; both start with
//     the reason constant, so a prefix match covers both).
//   - With FakeLlama.SetHang(true) (embedder healthy), the matrix
//     result is chunker-down: query operational, ingest not_op with
//     the chunker reason (bare or timeout-suffixed, same rationale).
//
// # Serve's deadline, kept on purpose
//
// The harness's probes keep serve's per-probe deadline (Probes.Timeout
// zero, availability.DefaultProbeTimeout): the hang subtests test that
// deadline, and every subtest bounds status latency by it
// (hangResponsivenessBound, dbDownResponsivenessBound), which only holds
// while the deadline cuts a slow probe short. So
// testkit.ProbeBackstopTimeout is not used here. The db_down reason
// needs no backstop: a nil handle reports ReasonDatabaseUnavailable
// without running a probe, and the database outranks every other probe
// but an upgrade, which none of these subtests has in progress. The hang
// subtests do need the healthy probes ranked above the hung one (the
// database; for the chunker, the embedder too) to answer within the
// deadline, which a loaded host can miss: while one of them shows its
// timeout form, status is taken again, latency bound and all, under a
// wall-clock deadline (outrankingTimeoutSign, untilProbesAnswer).
//
// # Why in-process two-surface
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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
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
//
// Serial: it bounds status latency in this process to 2x DefaultProbeTimeout,
// which parallel load can exceed.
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

	// The hang subtests take each status again while a healthy probe
	// ranked above the hung one shows its timeout form; every take is
	// held to the latency bound.
	t.Run("embedder_hang_all_surfaces_answer_within_bound", func(t *testing.T) {
		defer h.reset()
		h.fakeTEI.SetHang(true)
		defer h.fakeTEI.SetHang(false)

		ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
		defer cancel()
		outranking := outrankingTimeoutSign(availability.ReasonEmbedderDown)

		direct, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) {
			return h.timeStatusDirect(ctx, hangResponsivenessBound)
		}, outranking)
		if err != nil {
			t.Fatalf("direct statusFn under embedder hang: %v", err)
		}
		assertEmbedderDownStatus(t, "cli(direct)", direct)

		mcpDecoded, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) {
			return h.timeStatusMCP(ctx, hangResponsivenessBound)
		}, outranking)
		if err != nil {
			t.Fatalf("MCP recall_status under embedder hang: %v", err)
		}
		assertEmbedderDownStatus(t, "mcp", mcpDecoded)
	})

	t.Run("chunker_hang_all_surfaces_answer_within_bound", func(t *testing.T) {
		defer h.reset()
		h.fakeLlama.SetHang(true)
		defer h.fakeLlama.SetHang(false)

		ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
		defer cancel()
		outranking := outrankingTimeoutSign(availability.ReasonChunkerDown)

		direct, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) {
			return h.timeStatusDirect(ctx, hangResponsivenessBound)
		}, outranking)
		if err != nil {
			t.Fatalf("direct statusFn under chunker hang: %v", err)
		}
		assertChunkerDownStatus(t, "cli(direct)", direct)

		mcpDecoded, err := untilProbesAnswer(t, ctx, func() (availability.Status, error) {
			return h.timeStatusMCP(ctx, hangResponsivenessBound)
		}, outranking)
		if err != nil {
			t.Fatalf("MCP recall_status under chunker hang: %v", err)
		}
		assertChunkerDownStatus(t, "mcp", mcpDecoded)
	})
}

// outrankingTimeoutSign returns the sign, for untilProbesAnswer, of a
// status taken while the dependency whose reason is hung hangs: either
// path's reason in the timeout form of a probe ranked above it
// (availability.Aggregate: database, then embedder, then chunker). Those
// dependencies are healthy, so their timeout form comes from load alone,
// and it hides the hung one's reason. The hung probe's own timeout form
// is no sign: it is the result under test. A take that failed (its
// latency bound included) shows no sign, so it is returned at once.
func outrankingTimeoutSign(hung string) func(availability.Status, error) string {
	return func(st availability.Status, err error) string {
		if err != nil {
			return ""
		}
		for _, reason := range []string{availability.ReasonDatabaseUnavailable, availability.ReasonEmbedderDown, availability.ReasonChunkerDown} {
			if reason == hung {
				return ""
			}
			timedOut := availability.FormatTimeoutReason(reason, availability.DefaultProbeTimeout)
			if st.Query.Reason == timedOut || st.Ingest.Reason == timedOut {
				return fmt.Sprintf("reason %q from a healthy probe ranked above the hung one", timedOut)
			}
		}
		return ""
	}
}

// inProcessStatusHarness wires one availability.Probes closure into
// two surfaces (direct + MCP), both reading the same statusFn. Fault
// knobs (dbFault, fakeTEI, fakeLlama) are exported so subtests can flip
// them; reset() puts every knob back to the "everything healthy"
// baseline.
type inProcessStatusHarness struct {
	probes    *availability.Probes
	dbFault   *testkit.DBFault
	fakeTEI   *testkit.FakeTEIServer
	fakeLlama *testkit.FakeLlamaServer
	// handle exposes the underlying testkit.Load handle so a
	// harness-consuming test can drive real corpus-backed
	// core.QueryPage calls through the same *store.Store the harness's
	// probes read.
	handle *testkit.Handle
	mcpURL string
}

// startInProcessStatusHarness builds the shared availability.Probes
// wired to fault-injectable fakes plus a real store, and stands up an
// MCP server reading the same probes.Status closure.
func startInProcessStatusHarness(t *testing.T, semanticOff ...bool) *inProcessStatusHarness {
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

	// build fresh Probes on every Status call so DBFault.DB() is
	// re-read after SetDown flips — the closure encapsulates the same
	// pattern the team-lead brief called out. An ingest source is
	// configured, so ingest.state depends only on chunker/DB signals
	// under the hang/db scenarios.
	probes := &availability.Probes{
		SemanticSearchOff:      len(semanticOff) > 0 && semanticOff[0],
		DB:                     dbFault.DB(),
		Embedder:               fakeTEI.HealthChecker(),
		Chunker:                fakeLlama.HealthChecker(),
		IngestSourceConfigured: true,
		Upgrade:                availability.NewUpgradeStateReader(handle.Store.DB()),
	}
	if probes.SemanticSearchOff {
		probes.Timeout = testkit.ProbeBackstopTimeout
	}
	// One statusFn every surface reads. The DB pointer is updated by
	// rewiring Probes.DB on every Status call so a mid-test SetDown
	// affects the very next fan-out.
	statusFn := func(ctx context.Context, _ core.CallerDeclaration) availability.Status {
		probes.DB = dbFault.DB()
		return probes.Status(ctx)
	}

	// MCP server on an ephemeral loopback port (Addr() resolves the
	// bound host:port after ready). Query/Annotate are wired to
	// panic-if-invoked stubs — the acceptance file only exercises the
	// status surface, so any invocation of the other closures is a
	// wiring bug we want to surface loudly.
	mcpDeps := mcp.Deps{
		Fetch: func(context.Context, core.FetchRequest) (*core.FetchResponse, error) {
			t.Errorf("Deps.Fetch invoked from a status-only test")
			return nil, errStatusOnlyStubInvoked
		},
		Query:    panicMCPQuery(t),
		Annotate: panicMCPAnnotate(t),
		Status:   mcp.StatusFunc(statusFn),
		PosterList: func(context.Context, core.PosterListRequest) (*core.PosterPage, error) {
			t.Errorf("Deps.PosterList invoked from a status-only test")
			return nil, errStatusOnlyStubInvoked
		},
		PosterGet: func(context.Context, string) (core.PosterRecord, error) {
			t.Errorf("Deps.PosterGet invoked from a status-only test")
			return core.PosterRecord{}, errStatusOnlyStubInvoked
		},
		PosterLookup: func(context.Context, core.PosterLookupRequest) (*core.PosterLookupPage, error) {
			t.Errorf("Deps.PosterLookup invoked from a status-only test")
			return nil, errStatusOnlyStubInvoked
		},
		PosterConversations: func(context.Context, core.PosterConversationsRequest) (*core.PosterConversationsPage, error) {
			t.Errorf("Deps.PosterConversations invoked from a status-only test")
			return nil, errStatusOnlyStubInvoked
		},
		ConversationMembers: func(context.Context, core.ConversationMembersRequest) (*core.ConversationMembersPage, error) {
			t.Errorf("Deps.ConversationMembers invoked from a status-only test")
			return nil, errStatusOnlyStubInvoked
		},
		TopicUsage: func(context.Context, core.TopicRequest) (core.TopicUsageResult, error) {
			t.Errorf("Deps.TopicUsage invoked from a status-only test")
			return core.TopicUsageResult{}, errStatusOnlyStubInvoked
		},
		TopicAdd: func(context.Context, core.TopicAddRequest) (core.TopicAddResult, error) {
			t.Errorf("Deps.TopicAdd invoked from a status-only test")
			return core.TopicAddResult{}, errStatusOnlyStubInvoked
		},
		TopicRemove: func(context.Context, core.TopicRemoveRequest) (core.TopicRemoveResult, error) {
			t.Errorf("Deps.TopicRemove invoked from a status-only test")
			return core.TopicRemoveResult{}, errStatusOnlyStubInvoked
		},
		TopicDelete: func(context.Context, core.TopicDeleteRequest) (core.TopicDeleteResult, error) {
			t.Errorf("Deps.TopicDelete invoked from a status-only test")
			return core.TopicDeleteResult{State: core.TopicStateAbsent}, errStatusOnlyStubInvoked
		},
		TopicGet: func(context.Context, core.TopicGetRequest) (core.TopicGetResult, error) {
			t.Errorf("Deps.TopicGet invoked from a status-only test")
			return core.TopicGetResult{}, errStatusOnlyStubInvoked
		},
		TopicList: func(context.Context, core.TopicListRequest) (core.TopicListResult, error) {
			t.Errorf("Deps.TopicList invoked from a status-only test")
			return core.TopicListResult{}, errStatusOnlyStubInvoked
		},
		TopicOwners: func(context.Context, core.TopicOwnersRequest) (core.TopicOwnersResult, error) {
			t.Errorf("Deps.TopicOwners invoked from a status-only test")
			return core.TopicOwnersResult{}, errStatusOnlyStubInvoked
		},
		TopicSearch: func(context.Context, core.TopicSearchRequest) (core.TopicSearchResult, error) {
			t.Errorf("Deps.TopicSearch invoked from a status-only test")
			return core.TopicSearchResult{}, errStatusOnlyStubInvoked
		},
		TopicAliasAdd: func(context.Context, core.TopicAliasAddRequest) (core.TopicAliasAddResult, error) {
			t.Errorf("Deps.TopicAliasAdd invoked from a status-only test")
			return core.TopicAliasAddResult{}, errStatusOnlyStubInvoked
		},
		TopicAliasRemove: func(context.Context, core.TopicAliasRemoveRequest) (core.TopicAliasRemoveResult, error) {
			t.Errorf("Deps.TopicAliasRemove invoked from a status-only test")
			return core.TopicAliasRemoveResult{}, errStatusOnlyStubInvoked
		},
		TopicMerge: func(context.Context, core.TopicMergeRequest) (core.TopicMergeResult, error) {
			t.Errorf("Deps.TopicMerge invoked from a status-only test")
			return core.TopicMergeResult{}, errStatusOnlyStubInvoked
		},
	}
	// The off precedence case drives real query dispatch with the same DB fault.
	// Existing status-only cases retain their panic-if-invoked query stub.
	if probes.SemanticSearchOff {
		mcpDeps.Query = func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
			p := &availability.Probes{
				SemanticSearchOff: true,
				DB:                dbFault.DB(),
				Upgrade:           probes.Upgrade,
				Timeout:           testkit.ProbeBackstopTimeout,
			}
			return core.QueryPage(ctx, handle.Store, req, testkit.OpenVisibility, core.WithAvailability(p))
		}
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
		handle:    handle,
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
}

// timeStatusDirect calls probes.Status under a bounded sub-context and
// fails if latency exceeds the caller-supplied bound.
func (h *inProcessStatusHarness) timeStatusDirect(ctx context.Context, bound time.Duration) (availability.Status, error) {
	callCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	start := time.Now()
	// Rewire DB inside the harness's statusFn (the MCP server
	// holds the same closure, so this stays consistent).
	h.probes.DB = h.dbFault.DB()
	s := h.probes.Status(callCtx)
	elapsed := time.Since(start)
	if elapsed > bound {
		return s, errors.New("statusFn exceeded latency bound: " + elapsed.String() + " > " + bound.String())
	}
	return s, nil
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

// panicMCPQuery / panicMCPAnnotate are wiring guards: the acceptance
// suite here only exercises the status surface, so an invocation of a
// non-status closure is a wiring bug we want to surface loudly.
//
// # Why t.Errorf + return, not t.Fatalf
//
// These closures run on the MCP server's request-handling goroutines,
// NOT the test goroutine. testing.T.FailNow (which t.Fatalf calls) is
// documented as undefined behavior outside the test goroutine — it uses
// runtime.Goexit, which unwinds the WRONG stack when called from a
// request handler. t.Errorf is safe from any goroutine (it only appends
// to the test's message buffer + marks failed), so we log the wiring
// bug loudly and return a bogus error to the caller; the test goroutine
// observes the failure via t.Failed on the enclosing subtest's return
// path.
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
