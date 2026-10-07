package acceptance

// E15 SR-4.2 atomic-flip acceptance (t3.o7w.zn.r4.je).
//
// # Contract under test
//
// The upgrade engine's flip transaction (D2) is a single real-table
// SQLite transaction that BOTH updates
// service_metadata.active_embedding_model_id AND deletes the
// upgrade_state singleton row. No observer polling the state directory
// via WAL MAY see a "torn" state where the active model has flipped
// but the in-progress row still exists (or vice versa).
//
// The suite drives the pre-flip pause seam
// (RECALL_UPGRADE_PAUSE_BEFORE_FLIP — a file the engine polls for
// existence between the last ReEmbed batch and the flip transaction)
// so:
//
//   - Pre-release (engine parked at the gate): active_model_id is
//     still the OLD model; vec0 already holds new-model rows written
//     by the re-embed loop AND old-model rows waiting for the
//     deferred deletion pass; upgrade_state is still (InProgress=true,
//     Done=Total).
//   - The atomicity assertion: a tight polling loop (running from
//     BEFORE the release, spanning the release, and running AFTER)
//     reads (active_model_id, upgrade_state.InProgress) as ONE
//     snapshot per iteration. Every snapshot is one of two legal
//     shapes: (active=OLD, in-progress=true) OR (active=NEW,
//     in-progress=false). No snapshot MAY be (active=NEW,
//     in-progress=true) or (active=OLD, in-progress=false) — those
//     are torn states that would falsify the single-tx guarantee.
//   - Post-release: active_model_id == NEW; upgrade_state row
//     absent; the deferred deletion pass removes every old-model
//     vec0 row; a live semantic query returns items from the
//     seeded corpus.
//
// # Why test-side DB polling, not one-shot CLI
//
// The one-shot `recall status` binding could observe the same
// (upgrade reason, active model) pairing but spawning a subprocess
// per poll is ~500ms + occasionally flaky under load. Direct
// *sql.DB reads via testkit.ReadUpgradeStateRow and
// testkit.ReadActiveModelIDFromDB are ~microseconds each; a tight
// polling loop reliably straddles the flip's few-ms tx window. The
// D2 atomicity property being tested is what the flip transaction
// provides to ANY WAL reader — the CLI is just one such reader.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// atomicFlipCorpusSize is one D1 batch (default cap = 32).
	// Small enough that the engine reaches the pause-before-flip
	// gate quickly.
	atomicFlipCorpusSize = 8

	// atomicFlipReadyBudget bounds the wait for the engine to reach
	// the gate, and then the wait for the observer's pre-release
	// snapshots.
	atomicFlipReadyBudget = 20 * time.Second

	// atomicFlipCompleteBudget bounds the wait for post-release
	// completion (flip + deletion + Host readiness).
	atomicFlipCompleteBudget = 45 * time.Second

	// atomicFlipPollInterval is the DB read cadence for the
	// atomicity-observer goroutine. Very tight (2ms) so a flip tx
	// completing in a few ms is observed by multiple polls.
	atomicFlipPollInterval = 2 * time.Millisecond

	// atomicFlipPreReleaseSnapshots is how many pre-release
	// (active=OLD, in-progress=true) snapshots the observer must have
	// captured before the test releases the gate.
	atomicFlipPreReleaseSnapshots = 5
)

// TestUpgrade_AtomicFlip_NoObservableMixedState drives the SR-4.2
// atomic-flip contract via the engine's pre-flip pause seam.
func TestUpgrade_AtomicFlip_NoObservableMixedState(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Seed under the OLD model. 8 items + 1 chunk = 9 entries.
	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := buildDurableProgressCorpus(atomicFlipCorpusSize)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items)
	wantTotal := seed.EmbeddingCount

	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	// Pre-flip pause gate — created only when the test decides to
	// release the engine.
	gatePath := fmt.Sprintf("%s/pause-before-flip.gate", dir)

	baseEnv := []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + seedHex,
		upgrade.PauseBeforeFlipEnvVar + "=" + gatePath,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	}
	runCtx, runCancel := context.WithTimeout(context.Background(), atomicFlipCompleteBudget)
	defer runCancel()
	cmd, buf, _, _ := startServe(t, runCtx, dir, baseEnv...)
	subprocessDone := make(chan error, 1)
	go func() { subprocessDone <- cmd.Wait() }()
	t.Cleanup(func() {
		runCancel()
		select {
		case <-subprocessDone:
		case <-time.After(5 * time.Second):
		}
	})

	insp := testkit.OpenStateForInspection(t, dir)

	// -----------------------------------------------------------------
	// Phase A: wait for the engine to reach the pause gate. Signal
	// is durable Done == Total AND InProgress=true.
	// -----------------------------------------------------------------
	readyCtx, readyCancel := context.WithTimeout(runCtx, atomicFlipReadyBudget)
	defer readyCancel()
	waitForDurableDone(t, readyCtx, insp.DB(), wantTotal, wantTotal, subprocessDone, buf)

	// -----------------------------------------------------------------
	// Phase B: pre-release inspection. Active still OLD, both model
	// rows in vec0 (coexistence), upgrade_state present.
	// -----------------------------------------------------------------
	preFlipRow := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !preFlipRow.InProgress || preFlipRow.Done != wantTotal || preFlipRow.Total != wantTotal {
		t.Fatalf("pre-flip row = %+v; want {InProgress=true, Done=Total=%d}", preFlipRow, wantTotal)
	}
	if got, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || got != oldModel {
		t.Errorf("pre-flip active model = (%q, %v); want (%q, true) — flip must not have run yet",
			got, ok, oldModel)
	}
	preCounts := testkit.CountEmbeddingsByModel(t, insp.DB())
	if preCounts[oldModel] != wantTotal {
		t.Errorf("pre-flip old-model rows = %d; want %d (deletion pass must not have run yet)",
			preCounts[oldModel], wantTotal)
	}
	if preCounts[newModel] != wantTotal {
		t.Errorf("pre-flip new-model rows = %d; want %d (re-embed must have written every entry)",
			preCounts[newModel], wantTotal)
	}

	// -----------------------------------------------------------------
	// Phase C: start the atomicity-observer goroutine. Read
	// (active_model_id, upgrade_state row) as one snapshot per
	// iteration at atomicFlipPollInterval cadence. The snapshotter
	// runs BEFORE we release the gate, straddles the release, and
	// terminates when either (a) the terminal shape is observed
	// (active=NEW, in-progress=false) OR (b) the outer runCtx
	// cancels.
	// -----------------------------------------------------------------
	snapCtx, snapCancel := context.WithTimeout(runCtx, atomicFlipCompleteBudget)
	defer snapCancel()
	snapDone := make(chan struct{})
	var snapMu sync.Mutex
	var snapshots []flipSnapshot
	var mixedStateSnapshots []flipSnapshot
	var oldInProgSnapshots int

	go func() {
		defer close(snapDone)
		tick := time.NewTicker(atomicFlipPollInterval)
		defer tick.Stop()
		for {
			select {
			case <-snapCtx.Done():
				return
			case <-tick.C:
			}
			s := readFlipSnapshotNoFatal(insp.DB())
			snapMu.Lock()
			snapshots = append(snapshots, s)
			if s.activeOK && s.activeModelID == oldModel && s.inProgress {
				oldInProgSnapshots++
			}
			// Torn states: (active=NEW, in-progress=true) or
			// (active=OLD, in-progress=false) — either would falsify
			// the single-tx atomicity.
			if s.activeOK && s.activeModelID == newModel && s.inProgress {
				mixedStateSnapshots = append(mixedStateSnapshots, s)
			}
			if s.activeOK && s.activeModelID == oldModel && !s.inProgress && len(snapshots) > 1 {
				// The very first read might catch "no upgrade" if
				// the row is somehow absent momentarily — but the
				// engine is parked at the gate, so upgrade_state
				// MUST be present at that time. Any (old, !inProg)
				// after Phase B is a torn state.
				mixedStateSnapshots = append(mixedStateSnapshots, s)
			}
			// Terminal shape: active=NEW AND row absent. Exit.
			if s.activeOK && s.activeModelID == newModel && !s.inProgress {
				snapMu.Unlock()
				return
			}
			snapMu.Unlock()
		}
	}()

	// Wait until the observer has collected a handful of pre-release
	// snapshots so the sequence has demonstrable coverage of the
	// "before" shape. The engine is parked at the gate, so that shape
	// holds until the release below; the wait is bounded by wall-clock
	// time rather than a fixed sleep, which a loaded host can pass
	// before the observer is ever scheduled. Every failure here stops
	// and joins the observer first, so it is not left reading the DB.
	//
	// observerProgress reports the pre-release count, the total
	// snapshot count and the last snapshot, so a failure tells "no
	// snapshot yet" apart from "reads failing" (zero-value snapshots)
	// and "wrong shape".
	observerProgress := func() (pre, total int, last string) {
		snapMu.Lock()
		defer snapMu.Unlock()
		last = "none"
		if n := len(snapshots); n > 0 {
			last = fmt.Sprintf("%+v", snapshots[n-1])
		}
		return oldInProgSnapshots, len(snapshots), last
	}
	preDeadline := time.Now().Add(atomicFlipReadyBudget)
	for {
		select {
		case <-snapDone:
			// The observer has already returned (snapDone is closed);
			// the cancel only releases snapCtx.
			snapCancel()
			pre, total, last := observerProgress()
			t.Fatalf("atomicity observer exited before %d pre-release (active=%q, in-progress=true) snapshots: captured %d pre-release of %d total; last snapshot %s\n--- subprocess output ---\n%s",
				atomicFlipPreReleaseSnapshots, oldModel, pre, total, last, buf.String())
		default:
		}
		if pre, _, _ := observerProgress(); pre >= atomicFlipPreReleaseSnapshots {
			break
		}
		if !time.Now().Before(preDeadline) {
			snapCancel()
			<-snapDone
			pre, total, last := observerProgress()
			t.Fatalf("atomicity observer captured %d pre-release (active=%q, in-progress=true) snapshots of %d total within %s; want ≥%d; last snapshot %s\n--- subprocess output ---\n%s",
				pre, oldModel, total, atomicFlipReadyBudget, atomicFlipPreReleaseSnapshots, last, buf.String())
		}
		time.Sleep(atomicFlipPollInterval)
	}

	// -----------------------------------------------------------------
	// Phase D: release. Create the gate file → engine finishes the
	// flip transaction and runs the deletion pass.
	// -----------------------------------------------------------------
	if err := os.WriteFile(gatePath, []byte("go\n"), 0o600); err != nil {
		snapCancel()
		<-snapDone
		t.Fatalf("create pause-before-flip gate: %v", err)
	}

	// Wait for the observer to terminate (it exits on the terminal
	// (NEW, !inProgress) shape).
	select {
	case <-snapDone:
	case <-time.After(atomicFlipCompleteBudget):
		snapCancel()
		<-snapDone
		t.Fatalf("atomicity observer did not reach terminal shape within %s\n--- subprocess output ---\n%s",
			atomicFlipCompleteBudget, buf.String())
	}

	// -----------------------------------------------------------------
	// Phase E: atomicity assertion.
	// -----------------------------------------------------------------
	snapMu.Lock()
	got := append([]flipSnapshot(nil), snapshots...)
	mixed := append([]flipSnapshot(nil), mixedStateSnapshots...)
	snapMu.Unlock()

	if len(got) < 5 {
		t.Fatalf("observer captured %d snapshots; want ≥5 (pre-release + release + post-release coverage)\n--- subprocess output ---\n%s",
			len(got), buf.String())
	}
	if len(mixed) > 0 {
		t.Fatalf("observer captured %d MIXED-state snapshots — atomicity violated:\n  first mixed: %+v\n  all %d snapshots: %+v\n--- subprocess output ---\n%s",
			len(mixed), mixed[0], len(got), got, buf.String())
	}

	// Sanity: at least one snapshot each of the two legal shapes.
	sawOldInProg := false
	sawNewClear := false
	for _, s := range got {
		if s.activeOK && s.activeModelID == oldModel && s.inProgress {
			sawOldInProg = true
		}
		if s.activeOK && s.activeModelID == newModel && !s.inProgress {
			sawNewClear = true
		}
	}
	if !sawOldInProg {
		t.Errorf("no snapshot with (active=%q, in-progress=true) — pre-release window not covered", oldModel)
	}
	if !sawNewClear {
		t.Errorf("no snapshot with (active=%q, in-progress=false) — post-release window not covered", newModel)
	}

	// -----------------------------------------------------------------
	// Phase F: wait for the deferred deletion pass (may happen
	// after Host.Run begins) then verify final counts.
	// -----------------------------------------------------------------
	postFlipCtx, postFlipCancel := context.WithTimeout(runCtx, atomicFlipCompleteBudget)
	defer postFlipCancel()
	waitForOldRowsGone(t, postFlipCtx, insp.DB(), oldModel, subprocessDone, buf)

	finalCounts := testkit.CountEmbeddingsByModel(t, insp.DB())
	if finalCounts[oldModel] != 0 {
		t.Errorf("post-flip %q rows = %d; want 0", oldModel, finalCounts[oldModel])
	}
	if finalCounts[newModel] != wantTotal {
		t.Errorf("post-flip %q rows = %d; want %d", newModel, finalCounts[newModel], wantTotal)
	}

	// -----------------------------------------------------------------
	// Phase G: immediate live query succeeds against new vectors.
	// The subprocess opened its MCP surface after the flip.
	// The one-shot CLI `recall query` uses the same core.QueryPage
	// path the resident surfaces route through — spawning it here
	// against the state dir verifies the SR-1.4 KNN filter serves
	// hits under the NEW model.
	// -----------------------------------------------------------------
	queryCtx, queryCancel := context.WithTimeout(runCtx, 15*time.Second)
	defer queryCancel()
	code, out, err := testkit.SpawnStandaloneCLI(queryCtx, dir, baseEnv,
		"query", "--mode=semantic", "--json", "release deploy bug")
	if err != nil || code != 0 {
		t.Fatalf("post-flip CLI query: code=%d err=%v\n--- out ---\n%s\n--- serve output ---\n%s",
			code, err, string(out), buf.String())
	}
	if !strings.Contains(string(out), testkit.UpgradeCorpusSource) {
		t.Errorf("post-flip CLI query does not name %q as a result source\n--- out ---\n%s",
			testkit.UpgradeCorpusSource, string(out))
	}
}

// flipSnapshot is one (active_model_id, upgrade_state.InProgress)
// read pair captured by the atomicity observer.
type flipSnapshot struct {
	activeModelID string
	activeOK      bool
	inProgress    bool
}

// readFlipSnapshotNoFatal reads the active model ID (from
// service_metadata) and the upgrade_state row as ONE consistent
// snapshot — the shape the file docstring promises the observer
// takes. Both reads run inside a single deferred read transaction so
// SQLite's WAL snapshot isolation pins them to one point in time:
// the pair can never straddle the flip's commit (which updates
// service_metadata AND deletes the upgrade_state row in one tx), so
// the observer cannot manufacture a false torn state from two reads
// that landed on opposite sides of the commit.
//
// Returns the zero-value snapshot on any error. Non-fatal because the
// tight-loop observer runs in a goroutine where a t.Fatalf would race
// its teardown. A missing upgrade_state row (post-flip) is not an
// error: inProgress stays false, which is the legal terminal shape.
func readFlipSnapshotNoFatal(db *sql.DB) flipSnapshot {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// ReadOnly so the WAL reader takes a stable snapshot for the whole
	// transaction; both SELECTs below observe the same committed state.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return flipSnapshot{}
	}
	defer func() { _ = tx.Rollback() }()

	var s flipSnapshot
	var v sql.NullString
	if err := tx.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, "active_embedding_model_id",
	).Scan(&v); err != nil {
		return flipSnapshot{}
	}
	if v.Valid && v.String != "" {
		s.activeModelID = v.String
		s.activeOK = true
	}

	stmt := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = 1",
		availability.UpgradeStateColInProgress,
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
	)
	var inProgress int
	switch err := tx.QueryRowContext(ctx, stmt).Scan(&inProgress); err {
	case nil:
		s.inProgress = inProgress != 0
	case sql.ErrNoRows:
		// Post-flip: the row is gone. inProgress stays false — the
		// legal (active=NEW, in-progress=false) terminal shape.
	default:
		return flipSnapshot{}
	}
	return s
}

// waitForOldRowsGone polls until vec0 holds zero rows tagged with
// oldModel — the deferred deletion pass' terminal state.
func waitForOldRowsGone(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	oldModel string,
	subprocessDone <-chan error,
	buf *safeBuffer,
) {
	t.Helper()
	tick := time.NewTicker(resumePollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waitForOldRowsGone: ctx expired with %q rows still present\n--- subprocess output ---\n%s",
				oldModel, buf.String())
		case err := <-subprocessDone:
			t.Fatalf("subprocess exited before old rows deleted (err=%v)\n--- output ---\n%s", err, buf.String())
		case <-tick.C:
		}
		counts := testkit.CountEmbeddingsByModel(t, db)
		if counts[oldModel] == 0 {
			return
		}
	}
}

// _ suppresses the unused-import warning if the store package
// becomes unused after future refactors. Kept because the current
// implementation may drop *store.Store usage if only the *sql.DB is
// needed.
var _ = (*store.Store)(nil)
