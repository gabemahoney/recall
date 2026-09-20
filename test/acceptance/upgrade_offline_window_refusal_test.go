package acceptance

// E15 Task-3 subtask t3.o7w.zn.yg.6p — acceptance: refusal on all
// surfaces plus standalone CLI (SR-4.2 offline-window contract).
//
// # Contract under test
//
// During the E15 upgrade window a resident `recall serve` process
// MUST:
//
//   - keep REST + MCP + CLI-status responsive (D4 concurrent
//     host-up-with-gates — E15 Task-1 wiring);
//   - refuse every query and every annotate/ingest entry point on
//     ALL three surfaces with the byte-identical "upgrade in
//     progress" reason string (D4 shared gate);
//   - answer REST /v1/query with HTTP 503 and the bare reason in
//     the error body (E14 D2 refusal contract);
//   - answer MCP recall_query / recall_annotate CallTool with
//     IsError=true and the bare reason as the tool text;
//   - answer CLI query / annotate subprocesses with a non-zero exit
//     and the bare reason on stderr;
//   - refuse the SAME way when an independent, cross-process
//     `recall query` binary is spawned against the state dir — the
//     testkit.SpawnStandaloneCLI seam is the SR-4.2 "standalone
//     process against the same state dir" vehicle.
//
// After the upgrade completes the gate must lift and every surface
// must serve normally again.
//
// # Pause mechanic
//
// The engine's pre-flip pause seam (RECALL_UPGRADE_PAUSE_BEFORE_FLIP,
// see internal/upgrade/flip.go) parks the engine after the last
// re-embed batch and BEFORE the flip transaction: durable state is
// (InProgress=true, Done=Total). We use that as the "mid-window"
// vantage — the engine has produced maximum measurable progress but
// the aggregator still projects "upgrade in progress" everywhere. A
// small seeded corpus (2 items + 1 chunk = 3 entries; one D1 batch)
// keeps the pre-pause churn short.
//
// # Byte-identity strategy
//
// Every surface's reason string is compared against the SAME
// availability.FormatUpgradeReason output derived from the durable
// row read via testkit.ReadUpgradeStateRow. That row is the D3
// single source of truth all four surfaces render from; a wording
// drift on any surface fails this test in exactly one place.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// offlineRefusalCorpusSize keeps the pre-pause re-embed short.
	// 2 items + 1 chunk = 3 entries (one D1 batch of 32 cap).
	offlineRefusalCorpusSize = 2

	// offlineRefusalUpgradeBudget bounds the whole lifecycle.
	offlineRefusalUpgradeBudget = 60 * time.Second

	// offlineRefusalPollInterval is the durable-row poll cadence.
	offlineRefusalPollInterval = 25 * time.Millisecond

	// offlineRefusalStandaloneTimeout bounds each SpawnStandaloneCLI
	// subprocess.
	offlineRefusalStandaloneTimeout = 20 * time.Second

	// offlineRefusalMCPTimeout bounds each MCP CallTool round-trip.
	offlineRefusalMCPTimeout = 5 * time.Second

	// offlineRefusalRESTTimeout bounds each REST round-trip.
	offlineRefusalRESTTimeout = 5 * time.Second

	// offlineRefusalDummyExternalID is the external-ID we hand to
	// the annotate surfaces during the window — the gate refuses
	// BEFORE resolveItemRef touches the store, so this never has
	// to exist.
	offlineRefusalDummyExternalID = "offline-window-refusal-dummy"

	// offlineRefusalDummyTag is the tag we ask annotate to attach
	// during the window — never applied because the gate refuses
	// first.
	offlineRefusalDummyTag = "offline-window-refusal-tag"
)

// TestUpgradeOfflineWindow_RefusalOnAllSurfacesPlusStandaloneCLI
// drives the SR-4.2 refusal contract end-to-end against a
// pause-before-flip-held upgrade.
func TestUpgradeOfflineWindow_RefusalOnAllSurfacesPlusStandaloneCLI(t *testing.T) {
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Seed under the OLD model. Small corpus so the engine reaches
	// the pause gate quickly.
	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := buildDurableProgressCorpus(offlineRefusalCorpusSize)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items)
	wantTotal := seed.EmbeddingCount

	// Config → NEW model so DecideStartup routes to upgrade.
	testkit.WithConfigModel(t, dir, newModel)

	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	// Pre-flip pause gate — the file's existence is the "go" signal.
	gatePath := fmt.Sprintf("%s/offline-window-refusal.gate", dir)

	baseEnv := []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		upgrade.PauseBeforeFlipEnvVar + "=" + gatePath,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}

	// Start serve. Per E15 Task-1 wiring (host.Run runs in a
	// goroutine alongside upgrade.Run) StartServe returns after
	// REST+MCP readiness — which happens DURING the paused upgrade
	// window.
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		Env:              baseEnv,
		ReadinessTimeout: offlineRefusalUpgradeBudget,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}

	rootCtx, rootCancel := context.WithTimeout(context.Background(), offlineRefusalUpgradeBudget)
	defer rootCancel()

	// Test-side WAL opener — reads the durable row while the
	// resident subprocess owns the file.
	insp := testkit.OpenStateForInspection(t, dir)

	// -----------------------------------------------------------------
	// Phase A: wait for the engine to reach the pause-before-flip
	// gate. Signal is durable Done == Total AND InProgress=true.
	// -----------------------------------------------------------------
	pausedRow := waitForPauseAtFlipGate(t, rootCtx, insp.DB(), wantTotal, h.Output)
	wantReason := availability.FormatUpgradeReason(availability.UpgradeProgress{
		InProgress: true,
		Done:       pausedRow.Done,
		Total:      pausedRow.Total,
	})

	// -----------------------------------------------------------------
	// Phase B: assert refusal shape on every surface. The engine is
	// parked at the flip gate — durable state does not shift, so
	// the reason string is byte-identical to wantReason on every
	// surface.
	// -----------------------------------------------------------------
	t.Run("mid_window_refusal_all_surfaces", func(t *testing.T) {
		assertMidWindowCLIStatus(t, rootCtx, h, wantReason, pausedRow)
		assertMidWindowRESTQuery503(t, rootCtx, h, wantReason)
		assertMidWindowRESTAnnotate503(t, rootCtx, h, wantReason)
		assertMidWindowMCPQueryRefused(t, rootCtx, h, wantReason)
		assertMidWindowMCPAnnotateRefused(t, rootCtx, h, wantReason)
		assertMidWindowStandaloneCLIQueryRefused(t, rootCtx, dir, baseEnv, wantReason)
		assertMidWindowStandaloneCLIAnnotateRefused(t, rootCtx, dir, baseEnv, wantReason)
	})

	// -----------------------------------------------------------------
	// Phase C: release the pause gate → engine finishes the flip
	// transaction and the deferred deletion pass. Wait for the
	// durable row to disappear.
	// -----------------------------------------------------------------
	if err := os.WriteFile(gatePath, []byte("go\n"), 0o600); err != nil {
		t.Fatalf("write pause-before-flip gate: %v", err)
	}
	waitForUpgradeCompletion(t, rootCtx, insp.DB(), h.Output)

	// -----------------------------------------------------------------
	// Phase D: post-completion — every surface operates normally.
	// -----------------------------------------------------------------
	t.Run("post_completion_all_surfaces_normal", func(t *testing.T) {
		assertPostCompletionCLIStatus(t, rootCtx, h)
		assertPostCompletionRESTQueryOK(t, rootCtx, h)
		assertPostCompletionMCPQueryOK(t, rootCtx, h)
		assertPostCompletionStandaloneCLIQueryOK(t, rootCtx, dir, baseEnv)
	})
}

// -----------------------------------------------------------------------
// Phase helpers
// -----------------------------------------------------------------------

// waitForPauseAtFlipGate polls the durable upgrade_state row until it
// shows Done == wantTotal under InProgress=true. The engine holds
// this state on the pre-flip pause seam; ctx cancel indicates the
// engine never reached the gate.
func waitForPauseAtFlipGate(t *testing.T, ctx context.Context, db *sql.DB, wantTotal int, buf *testkit.SafeBuffer) availability.UpgradeStateRow {
	t.Helper()
	deadline := time.Now().Add(offlineRefusalUpgradeBudget)
	tick := time.NewTicker(offlineRefusalPollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waitForPauseAtFlipGate: ctx cancelled\n--- subprocess output ---\n%s", buf.String())
			return availability.UpgradeStateRow{}
		case <-tick.C:
		}
		row := testkit.ReadUpgradeStateRow(t, db)
		if row.InProgress && row.Done == wantTotal && row.Total == wantTotal {
			return row
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForPauseAtFlipGate: engine did not reach flip gate within %s (last row=%+v want Done=Total=%d)\n--- subprocess output ---\n%s",
				offlineRefusalUpgradeBudget, row, wantTotal, buf.String())
			return availability.UpgradeStateRow{}
		}
	}
}

// waitForUpgradeCompletion polls until the durable row is absent
// (InProgress=false), signalling the flip transaction committed.
func waitForUpgradeCompletion(t *testing.T, ctx context.Context, db *sql.DB, buf *testkit.SafeBuffer) {
	t.Helper()
	deadline := time.Now().Add(offlineRefusalUpgradeBudget)
	tick := time.NewTicker(offlineRefusalPollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waitForUpgradeCompletion: ctx cancelled\n--- subprocess output ---\n%s", buf.String())
			return
		case <-tick.C:
		}
		row := testkit.ReadUpgradeStateRow(t, db)
		if !row.InProgress {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForUpgradeCompletion: upgrade row still present after %s (last row=%+v)\n--- subprocess output ---\n%s",
				offlineRefusalUpgradeBudget, row, buf.String())
			return
		}
	}
}

// -----------------------------------------------------------------------
// Mid-window assertions
// -----------------------------------------------------------------------

// assertMidWindowCLIStatus fans the three-surface status runner
// (Status equivalence check) so all three surfaces agree AND their
// Upgrade block reports the paused row. This one call proves
// cross-surface parity for the status endpoint AND that the reason
// string on Query+Ingest is byte-identical to wantReason.
func assertMidWindowCLIStatus(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string, want availability.UpgradeStateRow) {
	t.Helper()
	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("testkit.Status (mid-window equivalence): %v\n--- subprocess output ---\n%s",
			err, h.Output.String())
	}
	// Assert the CLI surface (canonical baseline) against the
	// paused row. Because Status() already asserted cross-surface
	// field-identical, all three carry the same values.
	cli := statuses[testkit.StatusSurfaceCLI]
	if cli.Upgrade == nil || !cli.Upgrade.InProgress {
		t.Fatalf("mid-window CLI status: Upgrade block absent or InProgress=false: %+v", cli.Upgrade)
	}
	if cli.Upgrade.Done != want.Done || cli.Upgrade.Total != want.Total {
		t.Errorf("mid-window CLI status: Upgrade = %+v; want Done=%d Total=%d",
			cli.Upgrade, want.Done, want.Total)
	}
	if cli.Query.State != availability.StateNotOperational {
		t.Errorf("mid-window CLI status: Query.State = %q; want %q",
			cli.Query.State, availability.StateNotOperational)
	}
	if cli.Query.Reason != wantReason {
		t.Errorf("mid-window CLI status: Query.Reason = %q; want %q", cli.Query.Reason, wantReason)
	}
	if cli.Ingest.State != availability.StateNotOperational {
		t.Errorf("mid-window CLI status: Ingest.State = %q; want %q",
			cli.Ingest.State, availability.StateNotOperational)
	}
	if cli.Ingest.Reason != wantReason {
		t.Errorf("mid-window CLI status: Ingest.Reason = %q; want %q", cli.Ingest.Reason, wantReason)
	}
}

// assertMidWindowRESTQuery503 asserts POST /v1/query returns HTTP
// 503 with the bare reason as the error body.
func assertMidWindowRESTQuery503(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string) {
	t.Helper()
	body := map[string]any{"text": "any text"}
	code, respBody := doREST(t, ctx, h.BaseURL+rest.QueryPath, body)
	if code != http.StatusServiceUnavailable {
		t.Errorf("mid-window REST /v1/query: status = %d; want 503\nbody=%s", code, respBody)
	}
	if !bodyContainsReason(respBody, wantReason) {
		t.Errorf("mid-window REST /v1/query body = %q; want to carry reason %q", respBody, wantReason)
	}
}

// assertMidWindowRESTAnnotate503 asserts POST /v1/annotate returns
// HTTP 503 with the bare reason as the error body.
func assertMidWindowRESTAnnotate503(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string) {
	t.Helper()
	body := map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": offlineRefusalDummyExternalID,
		"tags":        []string{offlineRefusalDummyTag},
	}
	code, respBody := doREST(t, ctx, h.BaseURL+rest.AnnotatePath, body)
	if code != http.StatusServiceUnavailable {
		t.Errorf("mid-window REST /v1/annotate: status = %d; want 503\nbody=%s", code, respBody)
	}
	if !bodyContainsReason(respBody, wantReason) {
		t.Errorf("mid-window REST /v1/annotate body = %q; want to carry reason %q", respBody, wantReason)
	}
}

// assertMidWindowMCPQueryRefused asserts recall_query returns
// IsError=true with the bare reason as the tool text FOLLOWED by the
// SR-2.3 adjacent request_id line in the SAME TextContent. A fresh query
// (no cursor) always mints an id, so the payload is
// `<reason>\nrequest_id: <uuid>`: the reason bytes are pinned EXACTLY as
// the prefix, then a newline-separated well-formed id. (This is the sole
// exact-equality MCP query-refusal assertion the SR-2.3 subtask owns
// reconciling; the sibling assertMidWindowMCPAnnotateRefused stays a bare
// exact-equality check because IngestRefusalError is out of SR-2.3 scope.)
func assertMidWindowMCPQueryRefused(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string) {
	t.Helper()
	res := callMCPTool(t, ctx, h, "recall_query", withDefaultMCPIntent(map[string]any{"text": "any text"}))
	if !res.IsError {
		t.Errorf("mid-window MCP recall_query: IsError = false; want true (text=%q)", mcpText(res))
	}
	got := mcpText(res)
	if !strings.HasPrefix(got, wantReason) {
		t.Fatalf("mid-window MCP recall_query text %q does not START with reason %q byte-identical", got, wantReason)
	}
	const idSep = "\nrequest_id: "
	tail := strings.TrimPrefix(got, wantReason)
	if !strings.HasPrefix(tail, idSep) {
		t.Fatalf("mid-window MCP recall_query text %q: reason not followed by %q (SR-2.3 adjacency)", got, idSep)
	}
	id := strings.TrimPrefix(tail, idSep)
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("mid-window MCP recall_query request_id %q is not a well-formed v4 UUID", id)
	}
}

// assertMidWindowMCPAnnotateRefused asserts recall_annotate returns
// IsError=true with the bare reason as the tool text.
func assertMidWindowMCPAnnotateRefused(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string) {
	t.Helper()
	args := map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": offlineRefusalDummyExternalID,
		"tags":        []string{offlineRefusalDummyTag},
	}
	res := callMCPTool(t, ctx, h, "recall_annotate", args)
	if !res.IsError {
		t.Errorf("mid-window MCP recall_annotate: IsError = false; want true (text=%q)", mcpText(res))
	}
	if got := mcpText(res); got != wantReason {
		t.Errorf("mid-window MCP recall_annotate text = %q; want %q (bare reason, no prefix)", got, wantReason)
	}
}

// assertMidWindowStandaloneCLIQueryRefused spawns `recall query` as
// a separate subprocess against the SAME state dir. This is the
// SR-4.2 "standalone CLI process refuses too" property — the durable
// gate holds across independent openers, not just inside the
// resident serve.
func assertMidWindowStandaloneCLIQueryRefused(t *testing.T, ctx context.Context, stateDir string, env []string, wantReason string) {
	t.Helper()
	subCtx, cancel := context.WithTimeout(ctx, offlineRefusalStandaloneTimeout)
	defer cancel()
	code, out, err := testkit.SpawnStandaloneCLI(subCtx, stateDir, env, "query", "any text")
	if err != nil {
		t.Fatalf("SpawnStandaloneCLI query: %v (out=%q)", err, string(out))
	}
	if code == 0 {
		t.Errorf("standalone CLI query: exit code = 0; want non-zero on refusal (out=%q)", string(out))
	}
	if !containsReasonBytes(out, wantReason) {
		t.Errorf("standalone CLI query stderr = %q; want to carry reason %q", string(out), wantReason)
	}
}

// assertMidWindowStandaloneCLIAnnotateRefused spawns `recall annotate`.
func assertMidWindowStandaloneCLIAnnotateRefused(t *testing.T, ctx context.Context, stateDir string, env []string, wantReason string) {
	t.Helper()
	subCtx, cancel := context.WithTimeout(ctx, offlineRefusalStandaloneTimeout)
	defer cancel()
	code, out, err := testkit.SpawnStandaloneCLI(subCtx, stateDir, env,
		"annotate",
		"--source", testkit.SourceSlackfake,
		"--external-id", offlineRefusalDummyExternalID,
		"--tag", offlineRefusalDummyTag,
	)
	if err != nil {
		t.Fatalf("SpawnStandaloneCLI annotate: %v (out=%q)", err, string(out))
	}
	if code == 0 {
		t.Errorf("standalone CLI annotate: exit code = 0; want non-zero on refusal (out=%q)", string(out))
	}
	if !containsReasonBytes(out, wantReason) {
		t.Errorf("standalone CLI annotate stderr = %q; want to carry reason %q", string(out), wantReason)
	}
}

// -----------------------------------------------------------------------
// Post-completion assertions
// -----------------------------------------------------------------------

// assertPostCompletionCLIStatus asserts the three-surface status
// runner reports Upgrade absent (or InProgress=false) on every
// surface and Query is operational on all three.
func assertPostCompletionCLIStatus(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("testkit.Status (post-completion): %v\n--- subprocess output ---\n%s",
			err, h.Output.String())
	}
	cli := statuses[testkit.StatusSurfaceCLI]
	if cli.Upgrade != nil && cli.Upgrade.InProgress {
		t.Errorf("post-completion CLI status: Upgrade block still InProgress: %+v", cli.Upgrade)
	}
	if cli.Query.State != availability.StateOperational {
		t.Errorf("post-completion CLI status: Query.State = %q reason=%q; want operational",
			cli.Query.State, cli.Query.Reason)
	}
	// Ingest may still be down (tail-down or gap-repair pending) —
	// SR-4.2's post-completion clause is about the UPGRADE gate
	// lifting, not the tail health. Any non-upgrade Ingest reason
	// is acceptable here; only guard against the upgrade reason
	// leaking through.
	if strings.Contains(cli.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-completion CLI status: Ingest.Reason still carries upgrade text: %q", cli.Ingest.Reason)
	}
}

// assertPostCompletionRESTQueryOK asserts POST /v1/query returns 200
// (a page shape, possibly empty).
func assertPostCompletionRESTQueryOK(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	body := map[string]any{"mode": "browse", "k": 3}
	code, respBody := doREST(t, ctx, h.BaseURL+rest.QueryPath, body)
	if code != http.StatusOK {
		t.Errorf("post-completion REST /v1/query: status = %d; want 200\nbody=%s", code, respBody)
	}
}

// assertPostCompletionMCPQueryOK asserts recall_query returns
// IsError=false.
func assertPostCompletionMCPQueryOK(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	res := callMCPTool(t, ctx, h, "recall_query", withDefaultMCPIntent(map[string]any{"mode": "browse", "k": 3}))
	if res.IsError {
		t.Errorf("post-completion MCP recall_query: IsError = true; text=%q", mcpText(res))
	}
}

// assertPostCompletionStandaloneCLIQueryOK asserts a standalone
// `recall query` exits 0 with a JSON page on stdout.
func assertPostCompletionStandaloneCLIQueryOK(t *testing.T, ctx context.Context, stateDir string, env []string) {
	t.Helper()
	subCtx, cancel := context.WithTimeout(ctx, offlineRefusalStandaloneTimeout)
	defer cancel()
	code, out, err := testkit.SpawnStandaloneCLI(subCtx, stateDir, env,
		"query", "--mode", "browse", "--k", "3", "--json",
	)
	if err != nil {
		t.Fatalf("SpawnStandaloneCLI query (post): %v (out=%q)", err, string(out))
	}
	if code != 0 {
		t.Errorf("post-completion standalone CLI query: exit code = %d; want 0 (out=%q)", code, string(out))
	}
}

// -----------------------------------------------------------------------
// Small utilities
// -----------------------------------------------------------------------

// doREST posts a JSON body and returns (status, body). Uses a short
// per-request timeout separate from the ambient ctx so a
// misbehaving handler cannot stall the harness.
func doREST(t *testing.T, ctx context.Context, url string, body any) (int, []byte) {
	t.Helper()
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal REST body: %v", err)
	}
	reqCtx, cancel := context.WithTimeout(ctx, offlineRefusalRESTTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(buf))
	if err != nil {
		t.Fatalf("build REST request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: offlineRefusalRESTTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do REST %s: %v", url, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read REST body: %v", err)
	}
	return resp.StatusCode, respBody
}

// callMCPTool dials the MCP HTTP endpoint, calls the tool with args,
// and returns the raw result. A transport-level error is a hard
// failure; tool-level errors (IsError=true) are returned to the caller
// for inspection.
func callMCPTool(t *testing.T, ctx context.Context, h *testkit.ServeHarness, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	dialCtx, dialCancel := context.WithTimeout(ctx, offlineRefusalMCPTimeout)
	defer dialCancel()
	session, err := testkit.DialMCPHTTP(dialCtx, h.MCPURL)
	if err != nil {
		t.Fatalf("DialMCPHTTP: %v", err)
	}
	defer func() {
		_ = session.Close()
	}()
	callCtx, callCancel := context.WithTimeout(ctx, offlineRefusalMCPTimeout)
	defer callCancel()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("MCP CallTool %s: %v", name, err)
	}
	return res
}

// mcpText concatenates every TextContent block on a CallToolResult.
// Duplicates testkit's private mcpTextOf so this file need not
// re-export it.
func mcpText(res *sdk.CallToolResult) string {
	var out strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out.WriteString(tc.Text)
		}
	}
	return out.String()
}

// bodyContainsReason returns true when the raw REST body (JSON
// wrapper — {"error":"<reason>"}) carries the reason string. We do
// a substring check on the raw bytes rather than JSON-parsing so
// the assertion also catches a bare-text body (belt and braces).
func bodyContainsReason(body []byte, reason string) bool {
	return bytes.Contains(body, []byte(reason))
}

// containsReasonBytes is the standalone-CLI variant — mirror of
// bodyContainsReason for a []byte returned from SpawnStandaloneCLI.
func containsReasonBytes(out []byte, reason string) bool {
	return bytes.Contains(out, []byte(reason))
}
