package acceptance

//   durable-progress acceptance.
//
// # Contract under test
//
// Hold the second Embed call after the first batch commits, then hold the
// pre-flip gate after the terminal commit. Observe durable progress and
// bounded CLI status reads without racing either commit or row deletion.
// The durable sequence must have a fixed total, monotonically increasing
// progress including 0 < Done < Total, terminal Done == Total, then no row.

import (
	"context"
	"database/sql"
	"encoding/json"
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
	// durableProgressCorpusSize is the number of seeded items. Chosen
	// to force two D1 batches (default cap = 32) so a mid-run
	// snapshot with 0 < Done < Total is deterministically observable.
	durableProgressCorpusSize = 40

	// durableProgressPollInterval is the DB poll cadence.
	durableProgressPollInterval = 25 * time.Millisecond

	// durableProgressUpgradeBudget bounds the whole lifecycle:
	// held status reads + both batches + the flip + the deletion pass.
	durableProgressUpgradeBudget = 30 * time.Second
)

// TestUpgrade_DurableProgress_MonotonicWithSlowEmbed keeps its historical
// name; progress is now held by gates rather than per-call timing.
func TestUpgrade_DurableProgress_MonotonicWithSlowEmbed(t *testing.T) {
	t.Parallel()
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

	// Launch manually so the durable observer also detects an unexpected
	// process exit while the upgrade is held.
	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)
	ctx, cancel := context.WithTimeout(context.Background(), durableProgressUpgradeBudget)
	defer cancel()

	hold := newUpgradeProgressHold(t, dir)
	flip := filepath.Join(dir, "durable-progress-flip")
	t.Cleanup(func() { releaseUpgradeGate(t, flip) })
	baseEnv := append(hold.env(), []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		upgrade.PauseBeforeFlipEnvVar + "=" + flip,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}...)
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
	rows, cliStatus, sawCLIStatus := pollDurableUpgrade(t, ctx, inspStore.DB(), wantTotal, done, buf, dir, baseEnv, hold, flip)

	// Invariants over the collected sequence.
	assertDurableProgressInvariants(t, rows, wantTotal, buf)

	// Mid-window CLI status: BOTH paths not_operational with the
	// upgrade reason. In open mode the ingest path would otherwise
	// report ReasonNoIngestSource, but the aggregator's D5
	// upgrade-precedence branch pre-empts that — so the reason is
	// the upgrade reason on BOTH paths.
	if !sawCLIStatus {
		t.Fatalf("did not capture a one-shot CLI status while the upgrade was in progress "+
			"— the mid-window observability clause is unverified\n--- subprocess output ---\n%s",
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

// pollDurableUpgrade records durable commits while the two gates prevent
// status reads from consuming the intermediate and terminal witnesses.
func pollDurableUpgrade(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	wantTotal int,
	subprocessDone <-chan error,
	buf *safeBuffer,
	stateDir string,
	baseEnv []string,
	hold upgradeProgressHold,
	flip string,
) ([]availability.UpgradeStateRow, availability.Status, bool) {
	t.Helper()
	var rows []availability.UpgradeStateRow
	var cliStatus availability.Status
	sawCLI := false
	sawInProgress := false
	releasedFlip := false
	hold.wait(t, ctx, subprocessDone, buf)
	mid := testkit.ReadUpgradeStateRow(t, db)
	if !mid.InProgress || mid.Done <= 0 || mid.Done >= mid.Total || mid.Total != wantTotal {
		t.Fatalf("held Embed must follow a durable intermediate commit: %+v, want total %d", mid, wantTotal)
	}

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
			if !sawCLI {
				cli, err := testkit.NewCLIOnlyHarness(stateDir, baseEnv)
				if err != nil {
					t.Fatal(err)
				}
				statuses, err := readStatusForAssertion(t, ctx, func() (map[string]availability.Status, error) {
					st, err := testkit.RunCLIStatus(ctx, cli)
					if err != nil {
						return nil, err
					}
					return map[string]availability.Status{testkit.StatusSurfaceCLI: st}, nil
				}, true)
				if err != nil {
					t.Fatalf("held CLI status: %v", err)
				}
				cliStatus = statuses[testkit.StatusSurfaceCLI]
				assertUpgradeInProgressWithReason(t, "held CLI", cliStatus)
				if cliStatus.Upgrade.Done != mid.Done || cliStatus.Upgrade.Total != wantTotal {
					t.Fatalf("held CLI progress %+v; want durable %+v", cliStatus.Upgrade, mid)
				}
				sawCLI = true
				hold.release(t)
			}
			if row.Done == wantTotal && !releasedFlip {
				releaseUpgradeGate(t, flip)
				releasedFlip = true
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
			if !releasedFlip {
				t.Fatal("upgrade row disappeared before the terminal held snapshot")
			}
			assertUpgradeRowDeleted(t, ctx, db)
			return rows, cliStatus, sawCLI
		}
	}
}

// captureOneshotStatus spawns `recall status --json` against
// stateDir and decodes the resulting availability.Status. Returns
// (status, true) on success; (zero, false) if the CLI exec failed
// (the caller treats false as a read error, never a retry signal).
// ctx is respected; a cancellation returns (zero, false) immediately.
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
		t.Fatalf("expected ≥2 in-progress snapshots (held intermediate + terminal); got %d\n--- subprocess output ---\n%s",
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
	// (4) The pre-flip gate makes the terminal commit mandatory evidence.
	last := rows[len(rows)-1]
	if last.Done != wantTotal || last.Total != wantTotal {
		t.Errorf("terminal snapshot = %+v; want Done == Total == %d", last, wantTotal)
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

// upgradeProgressHold uses the existing fake Embed gate. Probe remains live;
// cancellation also releases the held call. The paused file proves entry to
// the second Embed, after the first batch's durable commit.
type upgradeProgressHold struct{ paused, unblock string }

func newUpgradeProgressHold(t *testing.T, dir string) upgradeProgressHold {
	t.Helper()
	h := upgradeProgressHold{filepath.Join(dir, "progress-embed-paused"), filepath.Join(dir, "progress-embed-unblock")}
	t.Cleanup(func() { h.release(t) })
	return h
}

func (h upgradeProgressHold) env() []string {
	return []string{fake.EnvFakePauseAfterN + "=1", fake.EnvFakePausedFile + "=" + h.paused, fake.EnvFakeUnblockFile + "=" + h.unblock}
}

func (h upgradeProgressHold) release(t *testing.T) { t.Helper(); releaseUpgradeGate(t, h.unblock) }

func releaseUpgradeGate(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Errorf("release upgrade gate: %v", err)
	}
}

func (h upgradeProgressHold) wait(t *testing.T, ctx context.Context, done <-chan error, output interface{ String() string }) {
	t.Helper()
	tick := time.NewTicker(durableProgressPollInterval)
	defer tick.Stop()
	for {
		if _, err := os.Stat(h.paused); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatalf("read Embed pause signal: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for held Embed: %v\n%s", ctx.Err(), output.String())
		case err := <-done:
			t.Fatalf("serve exited before held Embed: %v\n%s", err, output.String())
		case <-tick.C:
		}
	}
}

// A cleared in-progress flag alone is not deletion evidence.
func assertUpgradeRowDeleted(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+availability.UpgradeStateTableName).Scan(&count); err != nil {
		t.Fatalf("count upgrade rows after completion: %v", err)
	}
	if count != 0 {
		t.Fatalf("upgrade rows after completion = %d; want row deleted", count)
	}
}
