package acceptance

// Acceptance: refusal on all
// surfaces plus standalone CLI (offline-window contract).
//
// # Contract under test
//
// During the upgrade window a resident `recall serve` process
// MUST:
//
//   - keep MCP + CLI-status responsive (D4 concurrent
//     host-up-with-gates wiring);
//   - refuse every query and every annotate/ingest entry point on
//     BOTH surfaces with the byte-identical "upgrade in
//     progress" reason string (D4 shared gate);
//   - answer MCP recall_query / recall_annotate CallTool with
//     IsError=true and the bare reason as the tool text;
//   - answer CLI query / annotate subprocesses with a non-zero exit
//     and the bare reason on stderr;
//   - refuse the SAME way when an independent, cross-process
//     `recall query` binary is spawned against the state dir — the
//     testkit.SpawnStandaloneCLI seam is the "standalone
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
// single source of truth every surface renders from; a wording
// drift on any surface fails this test in exactly one place.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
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
// drives the refusal contract end-to-end against a
// pause-before-flip-held upgrade.
func TestUpgradeOfflineWindow_RefusalOnAllSurfacesPlusStandaloneCLI(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Begin on Alpha, then store messages while semantic search is off.
	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := testkit.DefaultUpgradeCorpusItems()
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items[:offlineRefusalCorpusSize])
	llmSrv := startFakeLlamaServer(t)
	testkit.WithSemanticSearchConfig(t, dir, "on", oldModel)
	on, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Env: []string{
		fake.EnvFakeModelID + "=" + oldModel,
		fmt.Sprintf("%s=0x%016x", fake.EnvFakeBasisSeed, testkit.UpgradeFakeSeedAlpha),
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := on.Close(); err != nil {
		t.Fatal(err)
	}
	testkit.WithSemanticSearchConfig(t, dir, "off", oldModel)
	off, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	stored := testkit.OpenStateForInspection(t, dir)
	allIDs := slices.Clone(seed.ItemIDs)
	for i, item := range items[offlineRefusalCorpusSize:] {
		row, err := stored.InsertItem(t.Context(), coretype.Item{
			Source: testkit.UpgradeCorpusSource, ExternalID: item.ExternalID, Scope: item.Scope,
			Text: item.Text, Author: "upgrade-seed", Timestamp: time.Unix(1_800_000_100+int64(i), 0).UTC(), MetadataJSON: "{}",
		})
		if err != nil {
			t.Fatal(err)
		}
		allIDs = append(allIDs, row.ID)
	}
	// Off-period rows have no vectors; the subsequent upgrade must cover them.
	if got := testkit.CountEmbeddingsByModel(t, stored.DB()); !reflect.DeepEqual(got, map[string]int{oldModel: seed.EmbeddingCount}) {
		t.Fatalf("off-period embeddings=%v", got)
	}
	if err := stored.Close(); err != nil {
		t.Fatal(err)
	}
	if err := off.Close(); err != nil {
		t.Fatal(err)
	}
	wantTotal := len(allIDs) + 1 // Every stored item plus the original chunk.
	testkit.WithSemanticSearchConfig(t, dir, "on", newModel)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	// Pre-flip pause gate — the file's existence is the "go" signal.
	gatePath := fmt.Sprintf("%s/offline-window-refusal.gate", dir)

	baseEnv := []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		upgrade.PauseBeforeFlipEnvVar + "=" + gatePath,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}

	// Start serve. With host-up-with-gates wiring (host.Run runs in a
	// goroutine alongside upgrade.Run) StartServe returns after
	// MCP readiness — which happens DURING the paused upgrade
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
		assertMidWindowQueriesRefused(t, rootCtx, h, wantReason)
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
	if active, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || active != newModel {
		t.Fatalf("active model=%q present=%v; want %q", active, ok, newModel)
	}
	gotItems, gotChunks, err := insp.EmbeddingIDsByModel(rootCtx, newModel)
	if err != nil || !slices.Equal(gotItems, allIDs) || !slices.Equal(gotChunks, []int64{seed.ChunkID}) {
		t.Fatalf("new-model vectors: items=%v chunks=%v err=%v; want items=%v chunk=%d", gotItems, gotChunks, err, allIDs, seed.ChunkID)
	}

	// -----------------------------------------------------------------
	// Phase D: post-completion — every surface operates normally.
	// -----------------------------------------------------------------
	t.Run("post_completion_all_surfaces_normal", func(t *testing.T) {
		assertPostCompletionCLIStatus(t, rootCtx, h)
		assertPostCompletionMCPQueryOK(t, rootCtx, h)
		assertPostCompletionStandaloneCLIQueryOK(t, rootCtx, dir, baseEnv)
		standalone, err := testkit.NewCLIOnlyHarness(dir, baseEnv)
		if err != nil {
			t.Fatal(err)
		}
		chains := map[string][]*core.Page{}
		for _, target := range []struct {
			h       *testkit.ServeHarness
			surface string
			label   string
		}{{h, testkit.StatusSurfaceCLI, "cli"}, {h, testkit.StatusSurfaceMCP, "mcp"}, {standalone, testkit.StatusSurfaceCLI, "standalone cli"}} {
			k := 1
			req := testkit.SurfaceRequest{Mode: "semantic", Text: "release bug developer guide", K: &k}
			d := &testkit.MatrixDeployment{StateDir: dir, CLI: target.h, Serve: target.h}
			chains[target.label] = matrixWalk(t, rootCtx, d, target.surface, req)
			seen := constituentIDs(chains[target.label]...)
			for _, id := range allIDs[offlineRefusalCorpusSize:] {
				if !seen[id] {
					t.Errorf("%s semantic result chain missed off-period item %d (seen=%v)", target.label, id, seen)
				}
			}
		}
		for label, pages := range chains {
			if len(pages) != len(chains["cli"]) {
				t.Fatalf("%s semantic chain has %d pages; CLI has %d", label, len(pages), len(chains["cli"]))
			}
		}
		for i := range chains["cli"] {
			pages := map[string]*core.Page{}
			for label, chain := range chains {
				pages[label] = chain[i]
			}
			if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
				t.Errorf("post-upgrade semantic page %d: %v", i+1, err)
			}
		}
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

// assertMidWindowCLIStatus fans the cross-surface status runner
// (Status equivalence check) so both surfaces agree AND their
// Upgrade block reports the paused row. This one call proves
// cross-surface parity for the status endpoint AND that the reason
// string on Query+Ingest is byte-identical to wantReason.
func assertMidWindowCLIStatus(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string, want availability.UpgradeStateRow) {
	t.Helper()
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{}, upgradeBlockMissing)
	if err != nil {
		t.Fatalf("testkit.Status (mid-window equivalence): %v\n--- subprocess output ---\n%s",
			err, h.Output.String())
	}
	// Assert the CLI surface (canonical baseline) against the
	// paused row. Because Status() already asserted cross-surface
	// field-identical, both carry the same values.
	cli := statuses[testkit.StatusSurfaceCLI]
	for surface, status := range statuses {
		if status.CatchUp != nil {
			t.Errorf("%s: catch_up present during model upgrade: %+v", surface, status.CatchUp)
		}
	}
	outputs := captureStatusOutputsUntilProbesAnswer(ctx, t, h, testkit.SurfaceCaller{})
	for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenMCPText} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(outputs[surface], &fields); err != nil {
			t.Fatal(err)
		}
		if _, exists := fields["catch_up"]; exists {
			t.Errorf("%s: catch_up must be omitted during model upgrade: %s", surface, outputs[surface])
		}
	}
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

// assertMidWindowQueriesRefused uses the shared raw outcomes and reason/ID
// assertions for every message-query mode on the existing CLI/MCP surfaces.
func assertMidWindowQueriesRefused(t *testing.T, ctx context.Context, h *testkit.ServeHarness, wantReason string) {
	t.Helper()
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	for _, mode := range []string{"browse", "lexical", "semantic", "hybrid"} {
		req := testkit.SurfaceRequest{Mode: mode}
		if mode != "browse" {
			req.Text = "release"
		}
		for _, surface := range matrixSurfaces {
			out := matrixQuery(t, ctx, d, surface, req)
			if !out.Refused || out.Page != nil || queryRefusalReason(out) != wantReason {
				t.Fatalf("%s %s: refusal=%v page=%v reason=%q; want %q", surface, mode, out.Refused, out.Page, queryRefusalReason(out), wantReason)
			}
			if surface == testkit.StatusSurfaceCLI {
				if out.CLI.Stdout != "" {
					t.Fatalf("refused CLI returned stdout: %q", out.CLI.Stdout)
				}
				assertCLIRefusalReasonBytes(t, []byte(out.CLI.Stderr), wantReason)
				assertCLIRequestIDLinePresent(t, []byte(out.CLI.Stderr), wantReason)
			} else {
				if out.MCP.StructuredContent != nil {
					t.Fatal("refused MCP returned structured content")
				}
				assertMCPRefusalReasonAndAdjacentID(t, out.MCP, wantReason)
			}
		}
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
// "standalone CLI process refuses too" property — the durable
// gate holds across independent openers, not just inside the
// resident serve.
func assertMidWindowStandaloneCLIQueryRefused(t *testing.T, ctx context.Context, stateDir string, env []string, wantReason string) {
	t.Helper()
	for _, mode := range []string{"browse", "lexical", "semantic", "hybrid"} {
		subCtx, cancel := context.WithTimeout(ctx, offlineRefusalStandaloneTimeout)
		args := []string{"query", "--mode", mode}
		if mode != "browse" {
			args = append(args, "release")
		}
		code, out, err := testkit.SpawnStandaloneCLI(subCtx, stateDir, env, args...)
		cancel()
		if err != nil {
			t.Fatalf("SpawnStandaloneCLI %s: %v (out=%q)", mode, err, out)
		}
		if code == 0 {
			t.Fatalf("standalone CLI %s succeeded: %s", mode, out)
		}
		assertCLIRefusalReasonBytes(t, out, wantReason)
		assertCLIRequestIDLinePresent(t, out, wantReason)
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

// assertPostCompletionCLIStatus asserts the cross-surface status
// runner reports Upgrade absent (or InProgress=false) on every
// surface and Query is operational on both. The real serve and CLI keep
// serve's probe deadline, so status is read again while a probe shows
// its timeout result (status_probe_deadline_test.go).
func assertPostCompletionCLIStatus(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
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
	// Ingest may still be down (open mode has no ingest source) —
	// the contract’s post-completion clause is about the UPGRADE gate
	// lifting, not the ingest path. Any non-upgrade Ingest reason
	// is acceptable here; only guard against the upgrade reason
	// leaking through.
	if strings.Contains(cli.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-completion CLI status: Ingest.Reason still carries upgrade text: %q", cli.Ingest.Reason)
	}
}

// assertPostCompletionMCPQueryOK asserts recall_query returns
// IsError=false.
func assertPostCompletionMCPQueryOK(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	k := 3
	servedSurfacePage(t, ctx, h, testkit.StatusSurfaceMCP, testkit.SurfaceRequest{Mode: "browse", K: &k})
}

// assertPostCompletionStandaloneCLIQueryOK asserts a standalone
// `recall query` exits 0 with a JSON page on stdout.
func assertPostCompletionStandaloneCLIQueryOK(t *testing.T, ctx context.Context, stateDir string, env []string) {
	t.Helper()
	h, err := testkit.NewCLIOnlyHarness(stateDir, env)
	if err != nil {
		t.Fatal(err)
	}
	k := 3
	servedSurfacePage(t, ctx, h, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Mode: "browse", K: &k})
}

// -----------------------------------------------------------------------
// Small utilities
// -----------------------------------------------------------------------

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

// containsReasonBytes reports whether the []byte returned from
// SpawnStandaloneCLI carries the reason string.
func containsReasonBytes(out []byte, reason string) bool {
	return bytes.Contains(out, []byte(reason))
}
