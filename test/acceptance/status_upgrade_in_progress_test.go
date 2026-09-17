package acceptance

// SR-8 failure-matrix row: upgrade in progress reporting
// (E14 Task 3, t3.o7w.kh.hh.6w).
//
// Contract (from the ticket / D3 canonical schema + D5 precedence):
//
//   - Both paths NOT_OPERATIONAL with the upgrade reason
//     (availability.FormatUpgradeReason of the seeded row) on every
//     surface. Byte-identical reason across CLI / REST / MCP.
//   - Status.Upgrade carries the seeded (Done, Total) counters.
//   - All four query modes fail with the upgrade reason on every
//     surface. REST responds 503 with the reason in the body (D2).
//   - Re-seeding the durable row mid-test with different counters is
//     reflected on the next Status poll — no stale caching (per-probe
//     read, no reader-side memoization).
//   - No E15 upgrade lifecycle runs; the row is seeded directly via
//     the canonical schema.
//
// # Why subprocess mode
//
// D5's aggregator gives upgrade precedence over every other signal,
// so this row exercises the aggregator's TOP branch and the
// UpgradeStateReader's live durable read on every Status fan-out.
// Subprocess mode lets us prove all three binding surfaces read the
// same reason string end-to-end without wiring an in-process fake.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// upgradeInProgressQueryText is the ranked-mode text payload. Content
// is irrelevant — every query is refused BEFORE mode dispatch — but
// keeping a constant here matches the shape of the other row tests.
const upgradeInProgressQueryText = "hello"

// Seeded progress counters. Two distinct pairs so the re-seed
// assertion has a non-trivial delta to observe.
const (
	upgradeSeedDone1  = 3
	upgradeSeedTotal1 = 10
	upgradeSeedDone2  = 7
	upgradeSeedTotal2 = 10
)

// TestStatus_UpgradeInProgress_Row exercises the SR-8 upgrade row:
// status + progress on all three surfaces, per-mode refusal, and the
// no-stale-caching property after a mid-test re-seed.
func TestStatus_UpgradeInProgress_Row(t *testing.T) {
	h := prepareUpgradeSeededHarness(t, upgradeSeedDone1, upgradeSeedTotal1)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	wantReason1 := availability.FormatUpgradeReason(availability.UpgradeProgress{
		InProgress: true,
		Done:       upgradeSeedDone1,
		Total:      upgradeSeedTotal1,
	})

	// (1) Cross-surface status parity — both paths not_op with the
	// upgrade reason and progress matching the seeded values.
	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}
	for _, surface := range []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceREST,
		testkit.StatusSurfaceMCP,
	} {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing", surface)
		}
		assertUpgradeStatus(t, surface, s, wantReason1, upgradeSeedDone1, upgradeSeedTotal1)
	}

	// (2) All four query modes fail on every surface with the upgrade
	// reason. Reason must be the FormatUpgradeReason of the seeded row.
	modes := []struct {
		name string
		req  testkit.SurfaceRequest
	}{
		{"browse", testkit.SurfaceRequest{Mode: "browse"}},
		{"lexical", testkit.SurfaceRequest{Text: upgradeInProgressQueryText, Mode: "lexical"}},
		{"semantic", testkit.SurfaceRequest{Text: upgradeInProgressQueryText, Mode: "semantic"}},
		{"hybrid", testkit.SurfaceRequest{Text: upgradeInProgressQueryText, Mode: "hybrid"}},
	}
	for _, m := range modes {
		m := m
		t.Run("cli_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunCLI(runCtx, h, m.req)
			assertRefusedWithUpgradeReason(t, testkit.StatusSurfaceCLI, m.name, err, wantReason1)
		})
		t.Run("mcp_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			_, err := testkit.RunMCP(runCtx, h, m.req)
			assertRefusedWithUpgradeReason(t, testkit.StatusSurfaceMCP, m.name, err, wantReason1)
		})
		t.Run("rest_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			status, body := postRawRESTQueryUpgrade(t, runCtx, h, m.req)
			if status != http.StatusServiceUnavailable {
				t.Errorf("REST mode %q: status = %d; want %d (D2 503 for refused query)\n--- body ---\n%s",
					m.name, status, http.StatusServiceUnavailable, string(body))
			}
			if !bytes.Contains(body, []byte(wantReason1)) {
				t.Errorf("REST mode %q: body %q does not contain reason %q",
					m.name, string(body), wantReason1)
			}
		})
	}

	// (3) No-stale-caching: re-seed with different (done, total). WAL
	// journal allows this cross-process write while the subprocess is
	// running. The next Status fan-out must report the NEW counters —
	// the availability reader has no cache, so the change appears on
	// the very next poll.
	testStore, err := store.Open(h.StateDir)
	if err != nil {
		t.Fatalf("open test-side store for re-seed: %v", err)
	}
	t.Cleanup(func() { _ = testStore.Close() })
	testkit.SeedUpgradeState(t, testStore.DB(), upgradeSeedDone2, upgradeSeedTotal2)

	wantReason2 := availability.FormatUpgradeReason(availability.UpgradeProgress{
		InProgress: true,
		Done:       upgradeSeedDone2,
		Total:      upgradeSeedTotal2,
	})
	if wantReason2 == wantReason1 {
		t.Fatalf("test invariant: re-seed produced identical reason %q; distinct pairs required", wantReason1)
	}

	statuses2, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status (post re-seed): %v", err)
	}
	if err := testkit.CheckStatusEquivalence(statuses2); err != nil {
		t.Fatalf("cross-surface divergence (post re-seed): %v", err)
	}
	for _, surface := range []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceREST,
		testkit.StatusSurfaceMCP,
	} {
		s := statuses2[surface]
		assertUpgradeStatus(t, surface+" (post re-seed)", s, wantReason2, upgradeSeedDone2, upgradeSeedTotal2)
	}
}

// prepareUpgradeSeededHarness builds the shared testkit state dir,
// starts the resident subprocess through the normal (match-model)
// routing so the REST/MCP surfaces come up, then seeds the canonical
// upgrade_state row directly via WAL. This exercises the SR-8
// aggregator's upgrade precedence branch against the SAME durable
// row shape the E15 engine writes at runtime — but without invoking
// the engine (which, with E15 Epic Task 2 wired, would flip the
// active model and delete the seed row as part of its own
// lifecycle).
//
// # Why not "seed BEFORE start" any more (E15 t3.o7w.zn.r4)
//
// The pre-engine test seeded the row before StartServe so the very
// first status poll observed it. With the upgrade engine now
// wired, that shape routes the subprocess to KindResumeUpgrade at
// startup — the engine reads the seeded row (Done=3, Total=10),
// recomputes total against the corpus, tries to re-embed under the
// config's model, and fails with ErrUpgradeModelIsActive (config
// model equals DB active model). The workaround is to route
// through KindNormalStartup (config == active) so surfaces come up
// cleanly, THEN seed the durable row so subsequent status polls
// see it via the same D5 precedence branch a real in-progress
// upgrade triggers.
func prepareUpgradeSeededHarness(t *testing.T, done, total int) *testkit.ServeHarness {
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
	// Close the Load handle so the subprocess can open the file cleanly.
	if err := handle.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := handle.StateDir

	// Fake-tier embedder (sanitisedServeEnv default) + no chunker
	// override — the resident process wires the fake embedder health
	// seam as always-up, so the upgrade signal (once we seed it
	// below) is the ONLY thing pinning both paths down.
	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env: []string{
			// Point RECALL_LLM_ENDPOINT at an unused loopback URL is
			// unnecessary — the D5 aggregator returns UPGRADE precedence
			// BEFORE evaluating chunker/tail, so a chunker-down or
			// tail-down signal cannot affect the reason. Leave the
			// subprocess with its sanitisedServeEnv defaults.
			config.LLMEndpointEnvVar + "=",
		},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}

	// Seed the durable upgrade_state row via WAL now that the
	// subprocess is up. The resident aggregator has no cache, so
	// the very next status poll observes the seeded row through
	// the same reader path a real in-progress upgrade would use.
	sideStore, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("open side store for post-start upgrade seed: %v", err)
	}
	t.Cleanup(func() { _ = sideStore.Close() })
	testkit.SeedUpgradeState(t, sideStore.DB(), done, total)
	return harness
}

// assertUpgradeStatus pins the seven properties the upgrade row
// contract requires on a single decoded availability.Status. Kept as
// one helper so a failure on any surface names the surface plus the
// diverging assertion.
func assertUpgradeStatus(t *testing.T, surface string, s availability.Status, wantReason string, wantDone, wantTotal int) {
	t.Helper()
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("surface %q: query.state = %q; want %q",
			surface, s.Query.State, availability.StateNotOperational)
	}
	if s.Query.Reason != wantReason {
		t.Errorf("surface %q: query.reason = %q; want %q",
			surface, s.Query.Reason, wantReason)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("surface %q: ingest.state = %q; want %q",
			surface, s.Ingest.State, availability.StateNotOperational)
	}
	if s.Ingest.Reason != wantReason {
		t.Errorf("surface %q: ingest.reason = %q; want %q",
			surface, s.Ingest.Reason, wantReason)
	}
	if s.Upgrade == nil {
		t.Errorf("surface %q: Upgrade progress absent; want non-nil for in-progress upgrade",
			surface)
		return
	}
	if !s.Upgrade.InProgress {
		t.Errorf("surface %q: Upgrade.InProgress = false; want true",
			surface)
	}
	if s.Upgrade.Done != wantDone {
		t.Errorf("surface %q: Upgrade.Done = %d; want %d",
			surface, s.Upgrade.Done, wantDone)
	}
	if s.Upgrade.Total != wantTotal {
		t.Errorf("surface %q: Upgrade.Total = %d; want %d",
			surface, s.Upgrade.Total, wantTotal)
	}
}

// assertRefusedWithUpgradeReason mirrors assertRefusedWithEmbedderReason
// from status_embedder_down_test.go but pins the upgrade-specific
// reason (which includes the "re-embedded X of Y" progress fragment).
// Substring match — CLI wraps stderr, MCP wraps tool text — and the
// reason format is fully deterministic given the seeded values.
func assertRefusedWithUpgradeReason(t *testing.T, surface, mode string, err error, wantReason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("surface %q mode %q: expected refusal, got success", surface, mode)
	}
	if !strings.Contains(err.Error(), wantReason) {
		t.Errorf("surface %q mode %q: error %q does not contain reason %q",
			surface, mode, err.Error(), wantReason)
	}
}

// postRawRESTQueryUpgrade is a task-#5-scoped variant of the raw REST
// query helper — same shape as status_embedder_down_test.go's
// postRawRESTQuery, kept as its own function so a package-level
// refactor of either file does not silently entangle the other. The
// duplication is deliberate per the E10-charter light-duplication
// convention for surface-shaped helpers.
func postRawRESTQueryUpgrade(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) (int, []byte) {
	t.Helper()
	body := map[string]any{}
	if req.Text != "" {
		body["text"] = req.Text
	}
	if req.Mode != "" {
		body["mode"] = req.Mode
	}
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal REST body: %v", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+rest.QueryPath, bytes.NewReader(buf))
	if err != nil {
		t.Fatalf("build REST request: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil {
		t.Fatalf("POST %s: %v", rest.QueryPath, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read REST body: %v", err)
	}
	return resp.StatusCode, respBody
}
