package acceptance

// E15 SR-4.2 resume-after-interrupt acceptance (t3.o7w.zn.r4.3w), and
// serve's wait for the engine when a SIGTERM interrupts it (b.6d6).
//
// # Contract under test
//
// An upgrade interrupted mid-embed MUST resume from the durable
// progress counter, never restart from zero, and never double-embed
// an entry:
//
//   - Kill the resident subprocess after the first batch commits its
//     durable progress (K, Total) with its resume key. The
//     upgrade_state row visible via WAL to a second opener carries
//     (InProgress=true, Done=K, Total=N).
//   - Restart. The engine's DecideStartup routes to
//     KindResumeUpgrade (durable in_progress flag wins per priority
//     1). EnterUpgradeMode resumes after the saved key, Done recounted
//     as the entries at or below it (K: nothing was deleted).
//   - The first durable observation on the resume run shows
//     Done >= K — progress never regresses.
//   - Completion: upgrade_state row absent, active model = new,
//     vec0 holds exactly one row per corpus entry tagged with the
//     NEW model and zero rows tagged with the OLD model. The
//     WriteUpgradeEmbeddings DELETE+INSERT keyed by the full row_key
//     is what makes double-embedding structurally impossible even
//     if the resumed enumerator re-emitted an already-embedded row
//     — the exact-row-count assertion pins the union-of-call-logs
//     property indirectly through the durable side of the contract.
//
// # Why PauseAfter(1), not SlowEmbed
//
// SlowEmbed paces every call by the same duration; PauseAfter blocks
// the SECOND Embed call until an unblock file appears. The first
// batch (32 items) commits cleanly; the second batch's Embed call
// parks on the pause gate. That gives a deterministic "durable row
// = (32, N)" observation window bounded only by the poller's
// cadence, not by whatever RECALL_FAKE_SLOW_MS happened to pick.
//
// # No wall-clock flakiness
//
// The interrupt point is defined by counter equality
// (row.Done == 32), not by an elapsed-time comparison. The unblock
// file never exists (a t.TempDir()-derived path) so the subprocess
// is guaranteed to be parked when Kill fires.
//
// # SIGTERM mid-batch: serve waits for the engine, within the grace
//
// TestUpgrade_SIGTERMMidBatch_ServeWaitsForEngineWithinGrace interrupts
// the engine with SIGTERM instead. The engine writes into the store, so
// serve must not close the store under it: it waits for the engine, but
// only until the shutdown grace (RECALL_SHUTDOWN_GRACE) runs out, so a
// wedged engine cannot hold the process. The test holds the engine in
// its second batch's Embed call with a pause that ignores cancellation
// (RECALL_FAKE_PAUSE_IGNORES_CANCEL), as a backend call that does not
// honour cancellation would. At the grace serve names the engine on
// stderr, closes the store anyway and exits non-zero with "graceful
// shutdown exceeded". The durable row keeps the first batch's progress,
// so the next start resumes from it. A serve that does not wait for the
// engine closes the store under it as soon as the host has drained and
// exits 0, without the line.
//
// The test sends SIGTERM only once the engine is held. The held call
// says so: as it enters the pause, after every cancellation check in
// the call, the fake creates the file named by RECALL_FAKE_PAUSED_FILE,
// and from then on only the unblock file releases the call. So the
// SIGTERM's cancel always finds the engine in the held call, never
// between batches. The engine commits the first batch's progress before
// it makes that call, so the durable row then reads Done == 32.

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// resumeCorpusSize forces exactly two D1 batches (default cap =
	// 32); the second batch is what PauseAfter blocks so the first
	// 32 entries land durably before the interrupt fires.
	resumeCorpusSize = 40

	// resumeInterruptExpectedDone is the durable Done value the
	// poller waits for before killing the subprocess. Equals the
	// D1 batch cap because the first batch commits exactly 32
	// entries then the second batch parks.
	resumeInterruptExpectedDone = 32

	// resumePollInterval / resumePhaseBudget bound the polling loop
	// and the whole two-phase (interrupt → restart → complete)
	// lifecycle respectively.
	resumePollInterval = 25 * time.Millisecond
	resumePhaseBudget  = 30 * time.Second

	// sigtermHoldTimeout bounds the wait, from serve's start, for the
	// engine's second Embed call to enter the pause: serve's startup and
	// the first batch, with room for a loaded host.
	sigtermHoldTimeout = 2 * time.Minute

	// sigtermShutdownGrace is the RECALL_SHUTDOWN_GRACE serve runs under.
	// Long enough for the drain of an idle host, short to keep the test
	// fast. A drain that overruns it forces the same exit, and the
	// teardown then still finds the engine held.
	sigtermShutdownGrace = 2 * time.Second

	// sigtermExitTimeout bounds serve's exit after the SIGTERM: the
	// grace, then the runtime's worker stops (each bounded by
	// serve.DefaultWorkerStopTimeout), with room for a loaded host.
	sigtermExitTimeout = 2 * time.Minute

	// engineLeftBehindLine is the stderr line serve writes when the
	// upgrade engine is still running at the shutdown grace
	// (leftBehindLine in cmd/recall/serve.go).
	engineLeftBehindLine = "recall serve: upgrade engine still running at shutdown grace; closing store anyway"
)

// TestUpgrade_Resume_AfterMidUpgradeInterrupt drives the SR-4.2
// resume contract via a PauseAfter(1) interrupt at the batch
// boundary.
func TestUpgrade_Resume_AfterMidUpgradeInterrupt(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Seed under the OLD model. Total = 40 items + 1 chunk = 41.
	testkit.WithActiveModelInDB(t, dir, oldModel)
	items := buildDurableProgressCorpus(resumeCorpusSize)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, items)
	wantTotal := seed.EmbeddingCount

	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	// Persistent call-log file, shared across both subprocess runs
	// so the union assertion (each corpus entry embedded exactly
	// once across the interrupt+resume boundary) has something to
	// read.
	callLog := filepath.Join(dir, "embed-call-log.txt")

	// -----------------------------------------------------------------
	// Phase 1: launch → interrupt after the first batch commits. The
	// post-kill durable row (InProgress, Done=32, Total=41) is the
	// "interrupt point" the resume run must respect.
	// -----------------------------------------------------------------
	interruptUpgradeAfterFirstBatch(t, dir, newModel, newSeed, wantTotal,
		fake.EnvFakeCallLogFile+"="+callLog,
		config.LLMEndpointEnvVar+"="+llmSrv.URL,
	)
	insp := testkit.OpenStateForInspection(t, dir)

	// -----------------------------------------------------------------
	// Phase 2: restart → resume → complete. No pause, no slow.
	//
	// E15 Task 3 concurrent-host restructure: StartServe now returns
	// as soon as the MCP surface is ready, which may be BEFORE the
	// upgrade goroutine finishes the flip + deletion pass. The old
	// "StartServe return = engine done" invariant is gone by design
	// (SR-4.2 requires host up DURING the window). A waitForUpgradeAbsent
	// call below the StartServe barrier keeps the final-state
	// assertions deterministic.
	// -----------------------------------------------------------------
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: resumePhaseBudget,
		Env: []string{
			fake.EnvFakeModelID + "=" + newModel,
			fake.EnvFakeBasisSeed + "=" + seedHex,
			fake.EnvFakeCallLogFile + "=" + callLog,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe (phase 2 resume): %v", err)
	}

	// Barrier: wait for the resume run's upgrade to complete before
	// asserting on terminal durable state / model flip / row counts.
	//
	// waitForUpgradeAbsent polls until active model == newModel AND
	// upgrade_state is absent — see its doc for the race analysis.
	// waitForOldModelRowsGone bridges the window between the flip
	// transaction (which clears upgrade_state) and the deferred
	// DeleteSupersededVectors pass that removes old-model vec0 rows.
	waitForUpgradeAbsent(t, h, newModel)
	waitForOldModelRowsGone(t, h, oldModel)

	// -----------------------------------------------------------------
	// Assertions
	// -----------------------------------------------------------------

	// (a) Subprocess stderr on the resume run mentions "resuming"
	// with the preserved Done=K counter. This proves the engine's
	// DecideStartup → KindResumeUpgrade → EnterUpgradeMode branch
	// actually ran (rather than a stealthy fresh-entry that just
	// happened to reach the same terminal state).
	out := h.Output.String()
	if !strings.Contains(out, "resuming") {
		t.Errorf("resume run stderr missing 'resuming' marker\n--- output ---\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("done=%d/%d", resumeInterruptExpectedDone, wantTotal)) {
		t.Errorf("resume run stderr missing 'done=%d/%d' marker (engine did not honour the preserved counter)\n--- output ---\n%s",
			resumeInterruptExpectedDone, wantTotal, out)
	}

	// (b) Final durable state: upgrade_state absent.
	finalRow := testkit.ReadUpgradeStateRow(t, insp.DB())
	if finalRow.InProgress {
		t.Errorf("post-resume final row: InProgress=true; want row absent")
	}

	// (c) Active model flipped.
	if got, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || got != newModel {
		t.Errorf("post-resume active model = (%q, %v); want (%q, true)", got, ok, newModel)
	}

	// (d) Exactly one vec0 row per entry, all under the NEW model.
	// This is the "call log union covers the corpus exactly once
	// per entry" property observed through the durable side of the
	// contract: WriteUpgradeEmbeddings' DELETE+INSERT keyed by the
	// full (kind, id, model_id) row_key means the count IS the
	// distinct-entry count. A count > wantTotal would signal a bug
	// (impossible under the current schema), and count < wantTotal
	// means the resume path missed entries.
	counts := testkit.CountEmbeddingsByModel(t, insp.DB())
	if counts[oldModel] != 0 {
		t.Errorf("post-resume old-model row count = %d; want 0", counts[oldModel])
	}
	if counts[newModel] != wantTotal {
		t.Errorf("post-resume new-model row count = %d; want %d (one per item+chunk, no duplicates)",
			counts[newModel], wantTotal)
	}
	if len(counts) != 1 {
		t.Errorf("post-resume counts = %v; want exactly one key {%q}", counts, newModel)
	}

	// (e) Both surfaces answer status. Follow the routing-Match
	// precedent: Query operational, no upgrade reason on either
	// path.
	// The CLI keeps serve's probe deadline: read again while a probe
	// shows its timeout result (status_probe_deadline_test.go).
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	s, err := cliStatusUntilProbesAnswer(t, ctx, h)
	if err != nil {
		t.Fatalf("post-resume StatusSnapshot: %v", err)
	}
	if s.Query.State != availability.StateOperational {
		t.Errorf("post-resume Query.State = %q (reason=%q); want %q",
			s.Query.State, s.Query.Reason, availability.StateOperational)
	}
	if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-resume Query.Reason = %q; want no upgrade signal", s.Query.Reason)
	}
	if strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-resume Ingest.Reason = %q; want no upgrade signal", s.Ingest.Reason)
	}

	// (f) Exactly-once across both subprocess runs. The
	// RECALL_FAKE_CALL_LOG_FILE seam collected every embed input
	// from both runs into a single append-only file. The union MUST
	// cover the seeded corpus exactly once per entry.
	//
	// Expected set: the 40 item texts + the aggregate chunk text
	// (constituent texts joined with "\n") produced by
	// SeedUpgradeCorpus. We reconstruct the expected list from the
	// same buildDurableProgressCorpus + join-with-newline shape the
	// seed helper uses; if that reconstruction diverges from the
	// seed's real output, the test fatals loudly.
	assertExactlyOnceCallLog(t, callLog, items, wantTotal)
}

// TestUpgrade_SIGTERMMidBatch_ServeWaitsForEngineWithinGrace pins serve's
// upgrade wiring (b.6d6): on a SIGTERM exit serve waits for the upgrade
// engine before it closes the store, until the shutdown grace runs out,
// then names the engine, closes the store anyway and exits non-zero. See
// the file comment, "SIGTERM mid-batch".
func TestUpgrade_SIGTERMMidBatch_ServeWaitsForEngineWithinGrace(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, oldModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, buildDurableProgressCorpus(resumeCorpusSize))
	wantTotal := seed.EmbeddingCount
	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)

	// From the second Embed call on, the fake holds every call until the
	// unblock file exists, cancelled or not. Only the cleanup below creates
	// it. The first call to be held creates the paused file.
	unblock := filepath.Join(dir, "unblock-paused-embed")
	paused := filepath.Join(dir, "embed-call-paused")
	cmd, buf, _, _ := startServe(t, context.Background(), dir,
		fake.EnvFakeModelID+"="+newModel,
		fake.EnvFakeBasisSeed+"="+fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedBeta),
		fake.EnvFakePauseAfterN+"=1",
		fake.EnvFakeUnblockFile+"="+unblock,
		fake.EnvFakePauseIgnoresCancel+"=1",
		fake.EnvFakePausedFile+"="+paused,
		config.LLMEndpointEnvVar+"="+llmSrv.URL,
		"RECALL_SHUTDOWN_GRACE="+sigtermShutdownGrace.String(),
	)
	waitErr := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		waitErr <- cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		// Matters when the test stopped before serve exited: release the
		// held call so serve is not left hung, and make sure it is gone.
		if err := os.WriteFile(unblock, nil, 0o600); err != nil {
			t.Errorf("create the unblock file: %v", err)
		}
		_ = cmd.Process.Kill()
		<-exited
	})

	insp := testkit.OpenStateForInspection(t, dir)
	// Once the paused file exists, the engine's second Embed call is held
	// past the point where a cancel could release it, with the first
	// batch committed.
	waitForPausedEmbed(t, paused, sigtermHoldTimeout, waitErr, buf)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	var exitErr error
	select {
	case exitErr = <-waitErr:
	case <-time.After(sigtermExitTimeout):
		t.Fatalf("serve did not exit within %s of SIGTERM\n--- subprocess output ---\n%s", sigtermExitTimeout, buf.String())
	}

	out := buf.String()
	if exitCode(exitErr) == 0 {
		t.Errorf("exit code 0; want non-zero: serve must wait for the held upgrade engine until the shutdown grace runs out, then force the exit")
	}
	if n := strings.Count(out, engineLeftBehindLine); n != 1 {
		t.Errorf("%q appears %d times in the output; want once (serve waited for the engine until the grace, then closed the store without it)",
			engineLeftBehindLine, n)
	}
	if !strings.Contains(out, "graceful shutdown exceeded") {
		t.Errorf("output lacks %q; want the forced exit's error", "graceful shutdown exceeded")
	}
	row := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !row.InProgress || row.Done != resumeInterruptExpectedDone || row.Total != wantTotal {
		t.Errorf("upgrade_state after the exit = %+v; want InProgress with Done=%d, Total=%d (the next start resumes after the first batch)",
			row, resumeInterruptExpectedDone, wantTotal)
	}
	if t.Failed() {
		t.Logf("--- subprocess output ---\n%s", out)
	}
}

// assertExactlyOnceCallLog reads the persisted embed call log
// (union of every Embed input across both subprocess runs) and
// asserts each corpus entry — 40 items + one aggregate chunk —
// appears EXACTLY once. Row-level idempotence (WriteUpgradeEmbeddings'
// DELETE+INSERT keyed by (kind, id, model_id)) would mask a
// re-embed-then-overwrite bug at the store layer; this assertion
// pins the property at the SOURCE — the embedder — closing the last
// gap the durable-counts assertion leaves open.
func assertExactlyOnceCallLog(t *testing.T, path string, items []testkit.UpgradeCorpusItem, wantTotal int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read call log %q: %v", path, err)
	}
	// Split into lines. Trailing newline produces one empty final
	// entry; drop it.
	lines := strings.Split(string(data), "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	// Build the expected set: 40 item texts + one chunk text
	// (constituents joined with "\n"). The chunk text SPANS multiple
	// lines in the log — split() on the log file cannot distinguish
	// "one 40-line write" from "40 one-line writes" — so we reduce
	// the multi-line chunk down to its constituent lines for the
	// counting assertion. A double-embed of the chunk would show
	// each constituent line twice; a single embed shows each once.
	// Combined with the 40 individual item writes, each item text
	// should therefore appear exactly TWICE in the log (once as its
	// own item Embed, once as a line in the chunk Embed).
	wantByText := map[string]int{}
	for _, it := range items {
		wantByText[it.Text] += 1 // one item Embed
		wantByText[it.Text] += 1 // one line in the chunk Embed
	}
	// The 41st vec0 row (the chunk) contributes N lines (N=40); the
	// 40 item rows contribute 40 lines. Total lines = 80.
	wantLines := 2 * len(items)

	if len(lines) != wantLines {
		t.Errorf("call log line count = %d; want %d (each corpus entry embedded exactly once across the two runs)",
			len(lines), wantLines)
	}

	got := map[string]int{}
	for _, l := range lines {
		got[l]++
	}
	// Compare maps. Sort keys for deterministic diagnostic order.
	keys := make([]string, 0, len(wantByText))
	for k := range wantByText {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if got[k] != wantByText[k] {
			t.Errorf("call log: text %q appeared %d time(s); want %d (exact single-pass coverage across runs)",
				k, got[k], wantByText[k])
		}
	}
	// Report any unexpected texts (a stray Embed call outside the
	// corpus would indicate a re-embed pass touching entries the
	// resume path should have skipped).
	for k, n := range got {
		if _, ok := wantByText[k]; !ok {
			t.Errorf("call log: unexpected text %q (count=%d) — no corpus entry produced this input",
				k, n)
		}
	}
	_ = wantTotal // wantTotal (items+chunk) is left in the signature for future assertions that key on it.
}

// interruptUpgradeAfterFirstBatch hard-stops an upgrade after its first
// re-embed batch. dir's DB records the old model as active over a corpus
// of wantTotal entries and its model_config.yaml names newModel. Serve
// starts with the fake embedder serving newModel (basis seed newSeed)
// and its second Embed call held on a pause gate that never opens (a
// path under dir no test creates), so the first batch's progress is
// durable and the second batch never lands. Once the durable row shows
// Done == resumeInterruptExpectedDone, serve is SIGKILLed: a SIGTERM's
// graceful drain would let the held call exit cleanly, which is not a
// hard stop mid-upgrade. Fails the test unless the row survives the kill
// as (InProgress, Done=resumeInterruptExpectedDone, Total=wantTotal).
// extraEnv is appended to serve's environment.
func interruptUpgradeAfterFirstBatch(t *testing.T, dir, newModel string, newSeed uint64, wantTotal int, extraEnv ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), resumePhaseBudget)
	defer cancel()
	env := append([]string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", newSeed),
		fake.EnvFakePauseAfterN + "=1",
		fake.EnvFakeUnblockFile + "=" + filepath.Join(dir, "does-not-exist-ever"),
	}, extraEnv...)
	cmd, buf, _, _ := startServe(t, ctx, dir, env...)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	insp := testkit.OpenStateForInspection(t, dir)
	waitForDurableDone(t, ctx, insp.DB(), resumeInterruptExpectedDone, wantTotal, done, buf)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill the interrupted upgrade's serve: %v", err)
	}
	<-done

	row := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !row.InProgress {
		t.Fatalf("post-kill row: InProgress=false; want true (row must survive an interrupt)")
	}
	if row.Done != resumeInterruptExpectedDone {
		t.Fatalf("post-kill row: Done=%d; want %d (durable progress must not regress on kill)",
			row.Done, resumeInterruptExpectedDone)
	}
	if row.Total != wantTotal {
		t.Fatalf("post-kill row: Total=%d; want %d", row.Total, wantTotal)
	}
}

// waitForDurableDone polls the upgrade_state row every
// resumePollInterval until row.Done reaches wantDone with
// row.InProgress=true and row.Total=wantTotal. Fatals on the parent
// ctx expiring or on the subprocess exiting before the target
// counter is observed.
func waitForDurableDone(
	t *testing.T,
	ctx context.Context,
	db *sql.DB,
	wantDone, wantTotal int,
	subprocessDone <-chan error,
	buf *safeBuffer,
) {
	t.Helper()
	tick := time.NewTicker(resumePollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waitForDurableDone: ctx expired before Done=%d observed\n--- subprocess output ---\n%s",
				wantDone, buf.String())
		case err := <-subprocessDone:
			t.Fatalf("subprocess exited before Done=%d observed (err=%v)\n--- output ---\n%s",
				wantDone, err, buf.String())
		case <-tick.C:
		}
		row := testkit.ReadUpgradeStateRow(t, db)
		if row.InProgress && row.Done >= wantDone && row.Total == wantTotal {
			return
		}
	}
}

// waitForPausedEmbed polls every resumePollInterval for path, the file
// the fake embedder creates as an Embed call enters its pause
// (fake.EnvFakePausedFile). Fatals if the subprocess exits first or
// path has not appeared within timeout.
func waitForPausedEmbed(t *testing.T, path string, timeout time.Duration, subprocessDone <-chan error, buf *safeBuffer) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no Embed call entered the pause within %s (%s never appeared)\n--- subprocess output ---\n%s",
				timeout, path, buf.String())
		}
		select {
		case err := <-subprocessDone:
			t.Fatalf("subprocess exited before an Embed call entered the pause (err=%v)\n--- output ---\n%s",
				err, buf.String())
		case <-time.After(resumePollInterval):
		}
	}
}

// waitForOldModelRowsGone polls the embeddings vec0 table until zero
// rows remain tagged with oldModel. Bridges the window between the
// flip transaction (which clears upgrade_state.InProgress) and the
// deferred DeleteSupersededVectors pass that removes the actual
// row_key-tagged vectors. The concurrent-host restructure exposes
// this window to acceptance tests — pre-restructure the whole engine
// ran synchronously before serve readiness, so the deletion had
// already landed by the time a test could observe DB state.
//
// Uses the same deadline / poll cadence as waitForUpgradeAbsent so a
// stuck deletion surfaces with the same shape of diagnostic.
func waitForOldModelRowsGone(t *testing.T, h *testkit.ServeHarness, oldModel string) {
	t.Helper()
	deadline := time.Now().Add(reembedUpgradeReadinessTimeout)
	s := testkit.OpenStateForInspection(t, h.StateDir)
	for {
		counts := testkit.CountEmbeddingsByModel(t, s.DB())
		if counts[oldModel] == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("old-model %q rows still present after %s (counts=%v)\n--- subprocess output ---\n%s",
				oldModel, reembedUpgradeReadinessTimeout, counts, h.Output.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
