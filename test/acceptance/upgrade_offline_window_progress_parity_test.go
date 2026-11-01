package acceptance

// Acceptance: live progress
// parity across surfaces (cross-surface parity).
//
// # Contract under test
//
// During a running upgrade, at any two instants T1 < T2 in the
// window, CLI (`recall status --json`) and MCP (recall_status) MUST
// answer with field-identical availability.Status structs.
// Concretely:
//
//   - Query.State, Query.Reason, Ingest.State, Ingest.Reason,
//     Upgrade.InProgress, Upgrade.Done, Upgrade.Total agree across
//     both surfaces at each instant;
//   - Upgrade.Done at T2 > Upgrade.Done at T1 (progress observably
//     advances between the two instants);
//   - Query.Reason and Ingest.Reason carry the upgrade wording via
//     FormatUpgradeReason(Upgrade block) — same string every
//     surface renders;
//   - Status latency is bounded by context deadlines only — no
//     sleeps in the polling loop; the test proves responsiveness by
//     completing the whole cross-surface fan-out inside an explicit
//     deadline at each instant.
//
// T1 holds the second Embed after the first durable batch. T2 holds the
// existing pre-flip gate at Done == Total. Neither status read can straddle
// a progress commit, even when bounded probe rereads are necessary.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// progressParityCorpusSize = 65 forces three D1 batches (default
	// cap = 32; 65+1 chunk = 66 entries = 32+32+2). Two intermediate
	// progress commits (32, 66) and (64, 66) between the entry's
	// (0, 66) and the terminal (66, 66). T1 holds (32, 66); T2
	// holds (66, 66), independent of subprocess startup costs.
	progressParityCorpusSize = 65

	// progressParityPoll is the durable-row poll cadence.
	progressParityPoll = 25 * time.Millisecond

	// progressParityStatusDeadline bounds each cross-surface Status
	// fan-out — the "status responsive during window" guarantee.
	progressParityStatusDeadline = 8 * time.Second

	// progressParityRunBudget bounds the whole lifecycle.
	progressParityRunBudget = 60 * time.Second
)

// TestUpgradeOfflineWindow_LiveProgressParityAcrossSurfaces compares two
// explicitly held durable snapshots, then observes completion.
func TestUpgradeOfflineWindow_LiveProgressParityAcrossSurfaces(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := buildDurableProgressCorpus(progressParityCorpusSize)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items)
	wantTotal := seed.EmbeddingCount
	if wantTotal != progressParityCorpusSize+1 {
		t.Fatalf("seed shape: got EmbeddingCount=%d; want %d (items+chunk)",
			wantTotal, progressParityCorpusSize+1)
	}

	testkit.WithConfigModel(t, dir, newModel)

	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	// The flip waits for this file, so the upgrade stays in progress
	// until T2 has been read.
	gatePath := filepath.Join(dir, "progress-parity.gate")
	hold := newUpgradeProgressHold(t, dir)
	t.Cleanup(func() { releaseUpgradeGate(t, gatePath) })
	baseEnv := append(hold.env(), []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		upgrade.PauseBeforeFlipEnvVar + "=" + gatePath,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}...)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		Env:              baseEnv,
		ReadinessTimeout: progressParityRunBudget,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}

	rootCtx, rootCancel := context.WithTimeout(context.Background(), progressParityRunBudget)
	defer rootCancel()

	insp := testkit.OpenStateForInspection(t, dir)

	hold.wait(t, rootCtx, nil, h.Output)
	mid := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !mid.InProgress || mid.Done <= 0 || mid.Done >= mid.Total || mid.Total != wantTotal {
		t.Fatalf("T1 held Embed must follow a durable intermediate commit: %+v, want total %d", mid, wantTotal)
	}

	// -----------------------------------------------------------------
	// Instant T1 — first cross-surface fan-out. Poll both
	// surfaces under a bounded deadline.
	// -----------------------------------------------------------------
	statuses1, err := readStatusForAssertion(t, rootCtx, func() (map[string]availability.Status, error) {
		return runStatusUnderDeadline(rootCtx, h)
	}, true)
	if err != nil {
		t.Fatalf("T1 cross-surface Status: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	// D5 cross-surface: field-identical across both surfaces
	// (Status runner asserts this). Grab the CLI baseline for the
	// content checks below.
	t1 := statuses1[testkit.StatusSurfaceCLI]
	assertUpgradeInProgressWithReason(t, "T1", t1)
	if t1.Upgrade.Done != mid.Done || t1.Upgrade.Total != wantTotal {
		t.Fatalf("T1 status progress %+v; want held durable %+v", t1.Upgrade, mid)
	}
	hold.release(t)

	// -----------------------------------------------------------------
	// Wait for the engine to finish the re-embed and park at the
	// pre-flip gate: durable Done == Total with InProgress=true, past
	// any Done T1 read before the last batch commit. The upgrade then
	// stays in progress, its row still, however long T2's reads take.
	// -----------------------------------------------------------------
	waitForPauseAtFlipGate(t, rootCtx, insp.DB(), wantTotal, h.Output)

	// -----------------------------------------------------------------
	// Instant T2 — second cross-surface fan-out. Same responsiveness
	// budget; the surfaces must not stall under the upgrade window.
	// -----------------------------------------------------------------
	statuses2, err := readStatusForAssertion(t, rootCtx, func() (map[string]availability.Status, error) {
		return runStatusUnderDeadline(rootCtx, h)
	}, true)
	if err != nil {
		t.Fatalf("T2 cross-surface Status: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	t2 := statuses2[testkit.StatusSurfaceCLI]
	assertUpgradeInProgressWithReason(t, "T2", t2)
	if t2.Upgrade.Done != wantTotal || t2.Upgrade.Total != wantTotal {
		t.Errorf("T2 terminal progress %+v; want Done == Total == %d", t2.Upgrade, wantTotal)
	}

	// -----------------------------------------------------------------
	// Progress advances between T1 and T2.
	// -----------------------------------------------------------------
	if t2.Upgrade.Done <= t1.Upgrade.Done {
		t.Errorf("progress did not advance between T1 and T2: T1.Done=%d T2.Done=%d",
			t1.Upgrade.Done, t2.Upgrade.Done)
	}
	if t2.Upgrade.Total != t1.Upgrade.Total {
		t.Errorf("Total shifted between T1 and T2: T1.Total=%d T2.Total=%d (Total must be pinned at entry)",
			t1.Upgrade.Total, t2.Upgrade.Total)
	}

	// -----------------------------------------------------------------
	// Post-completion: release the gate, wait for row absent, then
	// confirm parity under the "no upgrade" shape — Query operational,
	// Upgrade cleared, both surfaces agree.
	// -----------------------------------------------------------------
	if err := os.WriteFile(gatePath, []byte("go\n"), 0o600); err != nil {
		t.Fatalf("write pause-before-flip gate: %v", err)
	}
	waitForRow(t, rootCtx, insp.DB(), func(r availability.UpgradeStateRow) bool {
		return !r.InProgress
	}, "InProgress=false (post-completion)", h.Output)
	assertUpgradeRowDeleted(t, rootCtx, insp.DB())
	// The real serve and CLI keep serve's probe deadline: read again,
	// each read under its own deadline, while a probe shows its timeout
	// result, which would make the query path not operational
	// (status_probe_deadline_test.go).
	statuses3, err := untilProbesAnswer(t, rootCtx, func() (map[string]availability.Status, error) {
		return runStatusUnderDeadline(rootCtx, h)
	}, func(sts map[string]availability.Status, _ error) string {
		return statusesSign(sts)
	})
	if err != nil {
		t.Fatalf("post-completion cross-surface Status: %v\n--- subprocess output ---\n%s",
			err, h.Output.String())
	}
	post := statuses3[testkit.StatusSurfaceCLI]
	if post.Upgrade != nil && post.Upgrade.InProgress {
		t.Errorf("post-completion CLI status: Upgrade still InProgress: %+v", post.Upgrade)
	}
	if post.Query.State != availability.StateOperational {
		t.Errorf("post-completion CLI status: Query.State = %q reason=%q; want operational",
			post.Query.State, post.Query.Reason)
	}
}

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

// waitForRow polls the durable upgrade_state row until pred returns
// true or ctx / the budget elapses. name is used in diagnostics so a
// timeout points at the specific predicate that never met.
func waitForRow(t *testing.T, ctx context.Context, db *sql.DB, pred func(availability.UpgradeStateRow) bool, name string, buf *testkit.SafeBuffer) availability.UpgradeStateRow {
	t.Helper()
	deadline := time.Now().Add(progressParityRunBudget)
	tick := time.NewTicker(progressParityPoll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waitForRow(%s): ctx cancelled\n--- subprocess output ---\n%s", name, buf.String())
			return availability.UpgradeStateRow{}
		case <-tick.C:
		}
		row := testkit.ReadUpgradeStateRow(t, db)
		if pred(row) {
			return row
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForRow(%s): predicate not met within %s (last row=%+v)\n--- subprocess output ---\n%s",
				name, progressParityRunBudget, row, buf.String())
			return availability.UpgradeStateRow{}
		}
	}
}

// runStatusUnderDeadline runs the cross-surface Status fan-out under
// progressParityStatusDeadline. A deadline hit is a hard failure —
// the contract pins that status stays responsive during the window.
func runStatusUnderDeadline(ctx context.Context, h *testkit.ServeHarness) (map[string]availability.Status, error) {
	ctx, cancel := context.WithTimeout(ctx, progressParityStatusDeadline)
	defer cancel()
	return testkit.Status(ctx, h)
}

// assertUpgradeInProgressWithReason pins the mid-window shape: an
// upgrade block with InProgress=true and both path reasons carrying
// FormatUpgradeReason(block) — the byte-identical wording the
// aggregator emits.
func assertUpgradeInProgressWithReason(t *testing.T, phase string, s availability.Status) {
	t.Helper()
	if s.Upgrade == nil || !s.Upgrade.InProgress {
		t.Fatalf("%s: Upgrade block absent or InProgress=false: %+v", phase, s.Upgrade)
	}
	want := availability.FormatUpgradeReason(*s.Upgrade)
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("%s: Query.State = %q; want %q", phase, s.Query.State, availability.StateNotOperational)
	}
	if s.Query.Reason != want {
		t.Errorf("%s: Query.Reason = %q; want %q", phase, s.Query.Reason, want)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("%s: Ingest.State = %q; want %q", phase, s.Ingest.State, availability.StateNotOperational)
	}
	if s.Ingest.Reason != want {
		t.Errorf("%s: Ingest.Reason = %q; want %q", phase, s.Ingest.Reason, want)
	}
	if !strings.Contains(want, availability.ReasonUpgradeInProgress) {
		t.Errorf("%s: formatted reason %q must contain %q",
			phase, want, availability.ReasonUpgradeInProgress)
	}
}
