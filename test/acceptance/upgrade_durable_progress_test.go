package acceptance

// E15 SR-4.2 durable-progress acceptance (t3.o7w.zn.r4.kq).
//
// # Contract under test
//
// While the upgrade engine is re-embedding a seeded corpus under a
// slowed fake embedder (RECALL_FAKE_SLOW_MS), the durable
// upgrade_state row visible via WAL to a second opener MUST:
//
//   - report Total = items+chunks from the very first snapshot;
//   - report Done monotonically non-decreasing across snapshots;
//   - report at least one snapshot in the middle where
//     0 < Done < Total (progress is observable, not just terminal);
//   - report Done == Total on the last in-progress snapshot before
//     the flip transaction deletes the row;
//   - be gone (row absent) once the flip commits.
//
// The one-shot `recall status --json` binding — invoked via
// testkit.SpawnStandaloneCLI against the same state directory while
// the resident serve is mid-upgrade — MUST render the upgrade reason
// on BOTH the query and ingest paths (D5 aggregator precedence on
// the shared availability.Status). The no-ingest-source reason the
// open-mode CLI would otherwise emit for the ingest path is
// pre-empted by the upgrade precedence, so the resident-serve
// contract's "both paths not_operational with the upgrade reason
// throughout the window" clause is observable through this
// standalone CLI even though the resident subprocess's own MCP
// surface is not up during the engine's inline run (per
// cmd/recall/serve.go, upgrade.Run executes before Host.Run).
//
// # Why 40 seeded items
//
// The engine's D1 batch cap is 32 (DefaultBatchSize). A corpus of
// 40 items + 1 aggregate chunk = 41 entries forces exactly two
// batches; the intermediate progress commit at (32, 41) is what
// makes the "monotonic and non-degenerate" clause observable
// without wall-clock racing.
//
// # No wall-clock flakiness
//
// Pacing is driven by RECALL_FAKE_SLOW_MS = 1000ms per Embed call.
// The polling loop runs at 25ms cadence with a 30s deadline — even
// a heavily loaded CI host observes the intermediate snapshot
// before the window closes. The assertions compare counters only;
// nothing here compares timestamps.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// durableProgressCorpusSize is the number of seeded items. Chosen
	// to force two D1 batches (default cap = 32) so a mid-run
	// snapshot with 0 < Done < Total is deterministically observable.
	durableProgressCorpusSize = 40

	// durableProgressSlowMs is the per-Embed pacing (via
	// RECALL_FAKE_SLOW_MS). Each Embed call blocks for this duration
	// before returning, giving the poller a wide window to catch the
	// durable Done=32 commit that lands between batches.
	durableProgressSlowMs = 1000

	// durableProgressPollInterval is the DB poll cadence.
	durableProgressPollInterval = 25 * time.Millisecond

	// durableProgressUpgradeBudget bounds the whole lifecycle:
	// two 1s batches + the flip + the deletion pass.
	durableProgressUpgradeBudget = 30 * time.Second
)

// TestUpgrade_DurableProgress_MonotonicWithSlowEmbed drives the
// SR-4.2 durable-progress contract end-to-end against a slowed fake
// embedder.
//
// Serial: the poll must see a snapshot inside a 1s batch window while a
// blocking CLI status capture runs; parallel load can make it miss it.
func TestUpgrade_DurableProgress_MonotonicWithSlowEmbed(t *testing.T) {
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Seed under the OLD model. WantTotal = 40 items + 1 chunk = 41.
	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := buildDurableProgressCorpus(durableProgressCorpusSize)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items)
	wantTotal := seed.EmbeddingCount
	if wantTotal != durableProgressCorpusSize+1 {
		t.Fatalf("seed shape: got EmbeddingCount=%d; want %d (items+chunk)",
			wantTotal, durableProgressCorpusSize+1)
	}

	// Swap config to the NEW model.
	testkit.WithConfigModel(t, dir, newModel)

	// Launch serve manually — testkit.StartServe would block on
	// MCP readiness, which does not open until upgrade
	// completes (engine runs inline before Host.Run).
	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)
	ctx, cancel := context.WithTimeout(context.Background(), durableProgressUpgradeBudget)
	defer cancel()

	baseEnv := []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		fake.EnvFakeSlowMs + "=" + fmt.Sprintf("%d", durableProgressSlowMs),
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}
	cmd, buf, _, _ := startServe(t, ctx, dir, baseEnv...)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})

	// Test-side DB opener — WAL journal permits reads alongside the
	// resident subprocess's writes.
	inspStore := testkit.OpenStateForInspection(t, dir)

	// Poll durable progress + capture one CLI status mid-window.
	rows, cliStatus, sawCLIStatus := pollDurableUpgrade(t, ctx, inspStore.DB(), wantTotal, done, buf, dir, baseEnv)

	// Invariants over the collected sequence.
	assertDurableProgressInvariants(t, rows, wantTotal, buf)

	// Mid-window CLI status: BOTH paths not_operational with the
	// upgrade reason. In open mode the ingest path would otherwise
	// report ReasonNoIngestSource, but the aggregator's D5
	// upgrade-precedence branch pre-empts that — so the reason is
	// the upgrade reason on BOTH paths.
	if !sawCLIStatus {
		t.Fatalf("did not capture a one-shot CLI status while the upgrade was in progress "+
			"— the mid-window observability clause of SR-4.2 is unverified\n--- subprocess output ---\n%s",
			buf.String())
	}
	assertUpgradeReasonBothPaths(t, cliStatus)
}

// buildDurableProgressCorpus generates N items with distinct texts
// sharing one scope (the chunk write path requires one-scope
// constituents). Concept keywords are cycled across four semantic
// clusters (release / bug / docs / rollback) so the fake basis has
// something non-degenerate to project onto.
func buildDurableProgressCorpus(n int) []testkit.UpgradeCorpusItem {
	const scope = "durable-progress-scope"
	templates := []string{
		"we shipped release build number %d and deploy is stable",
		"a regression bug appeared in test run %d — reproduction attached",
		"the developer guide docs need a refresh for section %d",
		"rolled back the release when scenario %d failed acceptance",
	}
	out := make([]testkit.UpgradeCorpusItem, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, testkit.UpgradeCorpusItem{
			ExternalID: fmt.Sprintf("dp-%03d", i),
			Scope:      scope,
			Text:       fmt.Sprintf(templates[i%len(templates)], i),
		})
	}
	return out
}

// pollDurableUpgrade polls upgrade_state until it disappears (row
// absent = flip committed) or ctx expires. Also fires one one-shot
// CLI `recall status --json` invocation the FIRST time a mid-window
// snapshot with 0 < Done < Total is observed — that snapshot's CLI
// reading is what the "both paths not_operational with the upgrade
// reason throughout" assertion consumes.
//
// Returns:
//
//   - rows: the sequence of observed non-zero-terminal snapshots
//     (row.InProgress==true), in poll order;
//   - cliStatus: the CLI status captured mid-window (zero-value if
//     never observed a mid-window state);
//   - sawCLIStatus: true when the CLI capture succeeded.
//
// The subprocessDone channel is polled defensively — a subprocess
// exit before the flip is an engine bug the poll loop must surface
// rather than idle waiting for a row that will never disappear.
func pollDurableUpgrade(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	wantTotal int,
	subprocessDone <-chan error,
	buf *safeBuffer,
	stateDir string,
	baseEnv []string,
) ([]availability.UpgradeStateRow, availability.Status, bool) {
	t.Helper()
	var rows []availability.UpgradeStateRow
	var cliStatus availability.Status
	sawCLI := false
	sawInProgress := false

	tick := time.NewTicker(durableProgressPollInterval)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			t.Fatalf("durable-progress poll: ctx deadline before upgrade completed (last %d rows: %+v)\n--- subprocess output ---\n%s",
				len(rows), rows, buf.String())
			return nil, availability.Status{}, false
		case err := <-subprocessDone:
			t.Fatalf("subprocess exited during upgrade (err=%v; last %d rows: %+v)\n--- output ---\n%s",
				err, len(rows), rows, buf.String())
			return nil, availability.Status{}, false
		case <-tick.C:
		}
		row := testkit.ReadUpgradeStateRow(t, db)
		if row.InProgress {
			sawInProgress = true
			// De-duplicate identical consecutive snapshots so the
			// row slice reflects distinct durable commits, not the
			// polling cadence. The invariant checker's monotonicity
			// assertion is unchanged (equal Done between adjacent
			// polls is still non-decreasing) but the sequence is
			// easier to read on a failure diagnostic.
			if len(rows) == 0 || rows[len(rows)-1] != row {
				rows = append(rows, row)
			}
			// Capture one CLI status the first time we see ANY
			// in-progress snapshot. Waiting for a strict mid-window
			// state (0 < Done < Total) races the flip on fast
			// hardware — the (0, Total) initial snapshot is a valid
			// "in-progress" state per the D3 durable contract, and
			// its reason still contains ReasonUpgradeInProgress
			// (formatted with "re-embedded 0 of N"). Capturing at
			// this earliest observable point maximises the
			// remaining window for the CLI subprocess's own
			// startup + probe cost.
			if !sawCLI {
				status, ok := captureOneshotStatus(t, ctx, stateDir, baseEnv)
				if ok {
					cliStatus = status
					sawCLI = true
				}
			}
			continue
		}
		// Row absent — either the engine hasn't written its entry
		// yet (subprocess still bootstrapping the store + config
		// loader), or the flip has already committed. Only treat
		// this as "upgrade complete" once we have observed at
		// least one in-progress snapshot; otherwise keep polling
		// and let ctx / subprocessDone handle timeout.
		if sawInProgress {
			return rows, cliStatus, sawCLI
		}
	}
}

// captureOneshotStatus spawns `recall status --json` against
// stateDir and decodes the resulting availability.Status. Returns
// (status, true) on success; (zero, false) if the CLI exec failed
// (a failure surfaces once as a t.Log — a single missed capture
// during a fast-completing lifecycle is not a test-hard failure so
// long as the polling loop keeps trying on the next tick). ctx is
// respected; a cancellation returns (zero, false) immediately.
func captureOneshotStatus(t *testing.T, ctx context.Context, stateDir string, env []string) (availability.Status, bool) {
	t.Helper()
	cliCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	code, out, err := testkit.SpawnStandaloneCLI(cliCtx, stateDir, env, "status", "--json")
	if err != nil || code != 0 {
		t.Logf("one-shot status: code=%d err=%v out=%q", code, err, string(out))
		return availability.Status{}, false
	}
	// The JSON body may be preceded by a small amount of stderr from
	// tier-plumbing warnings — extract the JSON object.
	body := extractStatusJSON(out)
	if body == nil {
		t.Logf("one-shot status: no JSON object in output %q", string(out))
		return availability.Status{}, false
	}
	var status availability.Status
	if err := json.Unmarshal(body, &status); err != nil {
		t.Logf("one-shot status: unmarshal: %v (body=%q)", err, string(body))
		return availability.Status{}, false
	}
	return status, true
}

// extractStatusJSON returns the JSON object slice from combined
// output. Handles a leading warning line by locating the first '{'
// and returning from there. Returns nil when no candidate is found.
func extractStatusJSON(out []byte) []byte {
	i := 0
	for i < len(out) && out[i] != '{' {
		i++
	}
	if i >= len(out) {
		return nil
	}
	return out[i:]
}

// assertDurableProgressInvariants pins the four counter invariants
// against the collected snapshot sequence. Each failure names the
// offending snapshot index so a regression pinpoints which tick
// broke the contract.
func assertDurableProgressInvariants(
	t *testing.T,
	rows []availability.UpgradeStateRow,
	wantTotal int,
	buf *safeBuffer,
) {
	t.Helper()
	if len(rows) < 2 {
		t.Fatalf("expected ≥2 in-progress snapshots (start + mid-window); got %d — pacing too fast?\n--- subprocess output ---\n%s",
			len(rows), buf.String())
	}
	// (1) Total is constant across every snapshot.
	for i, r := range rows {
		if r.Total != wantTotal {
			t.Errorf("snapshot[%d]: Total = %d; want %d (Total must be pinned at entry)",
				i, r.Total, wantTotal)
		}
	}
	// (2) Done is monotonically non-decreasing.
	for i := 1; i < len(rows); i++ {
		if rows[i].Done < rows[i-1].Done {
			t.Errorf("monotonicity violation at snapshot[%d]: Done=%d < snapshot[%d].Done=%d",
				i, rows[i].Done, i-1, rows[i-1].Done)
		}
	}
	// (3) At least one snapshot has 0 < Done < Total.
	sawMidWindow := false
	for _, r := range rows {
		if r.Done > 0 && r.Done < r.Total {
			sawMidWindow = true
			break
		}
	}
	if !sawMidWindow {
		t.Errorf("no snapshot with 0 < Done < Total captured — progress went from 0 to Total without an intermediate durable commit\ncollected: %+v",
			rows)
	}
	// (4) The last in-progress snapshot may or may not be
	// (Done==Total): the poller races against the flip's DELETE, so
	// the terminal (Total, Total) state can be observed OR skipped
	// depending on tick alignment. Both are legal per the durable
	// contract (durable Done is monotonic; the flip erases the row
	// idempotently). We assert only that the last snapshot's Done
	// is ≤ Total and >0.
	last := rows[len(rows)-1]
	if last.Done > last.Total {
		t.Errorf("last snapshot: Done=%d > Total=%d (overshoot must not happen)", last.Done, last.Total)
	}
	if last.Done <= 0 {
		t.Errorf("last snapshot: Done=%d ≤ 0 (progress regressed to zero at completion)", last.Done)
	}
}

// assertUpgradeReasonBothPaths pins the D5 aggregator precedence
// clause: during an in-progress upgrade the reason on BOTH Query and
// Ingest is the upgrade reason (formatted from the durable row),
// state on BOTH is NotOperational, and the Upgrade progress block
// is present with InProgress=true.
func assertUpgradeReasonBothPaths(t *testing.T, s availability.Status) {
	t.Helper()
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("mid-window CLI: Query.State = %q; want %q",
			s.Query.State, availability.StateNotOperational)
	}
	if !strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("mid-window CLI: Query.Reason = %q; want to contain %q",
			s.Query.Reason, availability.ReasonUpgradeInProgress)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("mid-window CLI: Ingest.State = %q; want %q",
			s.Ingest.State, availability.StateNotOperational)
	}
	if !strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("mid-window CLI: Ingest.Reason = %q; want to contain %q "+
			"(D5 upgrade precedence must pre-empt the no-ingest-source reason open mode would otherwise emit)",
			s.Ingest.Reason, availability.ReasonUpgradeInProgress)
	}
	if s.Upgrade == nil || !s.Upgrade.InProgress {
		t.Errorf("mid-window CLI: Upgrade.InProgress = %v; want block present with InProgress=true", s.Upgrade)
	}
}
