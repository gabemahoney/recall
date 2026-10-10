package acceptance

// E15 SR-4.2 re-embed correctness acceptance (t3.o7w.zn.r4.gc).
//
// # Contract under test
//
// After a config-swap upgrade completes end-to-end against the
// resident `recall serve` subprocess:
//
//   - The DB's active_embedding_model_id equals the NEW model.
//   - vec0 holds zero rows tagged with the OLD model — the flip's
//     deferred deletion pass (D2 backstopped by SR-1.4) provably
//     removed every superseded vector.
//   - vec0 holds one row per seeded item AND one row for the
//     aggregate chunk, all tagged with the NEW model — the engine's
//     re-embed loop covered the corpus completely.
//   - Both surfaces (Query + Ingest) carry no upgrade reason on the
//     first status poll after completion — the D5 aggregator has
//     dropped the upgrade precedence branch because upgrade_state is
//     absent. (The serve runs in open mode, so Ingest reports no
//     ingest source configured; as in TestUpgrade_StartupRouting_Match
//     / FirstRunInit, the routing acceptance asserts "no upgrade reason
//     on either path" rather than an operational ingest path.)
//   - A known-text semantic query against the resident MCP surface
//     returns items from the seeded corpus and NEVER surfaces an
//     upgrade reason.
//
// When the deferred deletion fails after the flip committed (b.qob),
// the upgrade is still complete: serve logs the engine's
// deletion-failure line and the exact line "recall serve: upgrade
// complete" (b.u26 dropped its "; releasing Slack tail"), never "upgrade
// failed" or "upgrade halted", keeps serving on the new model and
// exits 0 on SIGTERM. The old-model rows stay until the next start on
// the new model deletes them (OrphanCleanup), which internal/upgrade's
// TestRun_SupersededDeletionFails_UpgradeStillCompletes pins.
//
// # Distinguishable vector spaces
//
// The seed side installs vectors under the Alpha basis (via the
// testkit UpgradeFakeEmbedder). The subprocess side runs with
// RECALL_FAKE_BASIS_SEED pinned to the Beta seed so its re-embed
// pass produces mutually-independent vectors. This means "a
// post-upgrade query that succeeds against the new vectors" is
// structurally distinct from "a query that survived because the old
// vectors were still there" — the SR-1.4 model-ID filter guarantees
// the latter is impossible, but the distinct spaces make the first
// case observable through ranking as well.
//
// # No GPU, fully fake
//
// Every embedder call routes through internal/embed/fake; the LLM
// health probe is answered by startFakeLlamaServer.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

// reembedUpgradeReadinessTimeout bounds StartServe's readiness wait
// and the whole upgrade-outcome wait that follows it, from the first
// poll after StartServe returns ready: in waitForUpgradeAbsent, until
// the DB's active model equals the new model AND upgrade_state is
// absent; in TestUpgrade_OldVectorDeletionFails_ServeReportsComplete,
// until serve logs the upgrade complete. Generous so a loaded suite
// never times out on a genuinely completing engine; a fast
// fake-embedder run ends either wait after the first or second 25 ms
// poll.
const reembedUpgradeReadinessTimeout = 45 * time.Second

// reembedStatusPollTimeout bounds the post-upgrade CLI query. Enough
// for a slow first probe on the fake tier, not enough to mask a wedged
// surface. The status reads run under probeAnswerTimeout, which leaves
// room to read again while a probe misses serve's deadline.
const reembedStatusPollTimeout = 10 * time.Second

// TestUpgrade_Reembed_Correctness_AndOldVectorDeletion drives the
// full A→B upgrade lifecycle and asserts the correctness invariants
// from the t3.o7w.zn.r4.gc spec.
func TestUpgrade_Reembed_Correctness_AndOldVectorDeletion(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}

	// Phase 1: seed corpus under the OLD model. WithActiveModelInDB
	// is a no-op relative to SeedUpgradeCorpus (which idempotently
	// re-pins the active row) but its presence is grep-tellable in
	// the test — "the DB thinks it's on model oldModel before we
	// restart".
	testkit.WithActiveModelInDB(t, dir, oldModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, testkit.DefaultUpgradeCorpusItems())

	// Sanity: pre-swap the DB reads as "oldModel active" with every
	// vec0 row tagged oldModel and no other model IDs present. A
	// mistake in the seed helper would surface here rather than
	// masquerading as a post-upgrade assertion failure.
	{
		s := testkit.OpenStateForInspection(t, dir)
		if got, ok := testkit.ReadActiveModelIDFromDB(t, s); !ok || got != oldModel {
			t.Fatalf("pre-swap active model = (%q, %v); want (%q, true)", got, ok, oldModel)
		}
		counts := testkit.CountEmbeddingsByModel(t, s.DB())
		if len(counts) != 1 || counts[oldModel] != seed.EmbeddingCount {
			t.Fatalf("pre-swap embedding counts by model = %v; want {%q:%d}",
				counts, oldModel, seed.EmbeddingCount)
		}
	}

	// Phase 2: swap the config to the NEW model. The subprocess's
	// fake will now report newModel from Probe (RECALL_FAKE_MODEL_ID)
	// and generate vectors under the Beta seed
	// (RECALL_FAKE_BASIS_SEED) so its re-embed pass writes vectors
	// in a distinct space from the seeded Alpha vectors.
	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)
	seedHex := fmt.Sprintf("0x%016x", newSeed)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: reembedUpgradeReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + newModel,
			fake.EnvFakeBasisSeed + "=" + seedHex,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe (post-swap): %v", err)
	}

	// The E15 Task-3 concurrent-host restructure means the MCP host comes
	// up BEFORE upgrade.Run finishes — StartServe returning ready does
	// NOT imply the flip has committed. Poll until the active model in
	// the DB has flipped to newModel AND upgrade_state is absent so
	// the Phase-3 assertions below operate on stable post-upgrade
	// state. See waitForUpgradeAbsent for the full race analysis.
	// waitForOldModelRowsGone bridges the window between the flip
	// transaction (which clears upgrade_state) and the deferred
	// DeleteSupersededVectors pass; a deletion that never lands still
	// fails, via its deadline.
	waitForUpgradeAbsent(t, h, newModel)
	waitForOldModelRowsGone(t, h, oldModel)

	// Phase 3: assertions.

	// (a) Active model flipped.
	sInsp := testkit.OpenStateForInspection(t, dir)
	if got, ok := testkit.ReadActiveModelIDFromDB(t, sInsp); !ok || got != newModel {
		t.Errorf("post-upgrade active model = (%q, %v); want (%q, true)", got, ok, newModel)
	}

	// (b) Old rows deleted; new rows cover the corpus exactly.
	counts := testkit.CountEmbeddingsByModel(t, sInsp.DB())
	if n := counts[oldModel]; n != 0 {
		t.Errorf("post-upgrade %q rows = %d; want 0 (deletion pass must have removed them)", oldModel, n)
	}
	wantNewRows := seed.EmbeddingCount
	if n := counts[newModel]; n != wantNewRows {
		t.Errorf("post-upgrade %q rows = %d; want %d (one per item + one per chunk)",
			newModel, n, wantNewRows)
	}
	if len(counts) != 1 {
		// A stray key here (empty string, a third model ID) would
		// signal an orphan or a bug in the seed helper — surface
		// the map contents for diagnosis.
		t.Errorf("post-upgrade counts = %v; want exactly one key {%q}", counts, newModel)
	}

	// (c) Durable upgrade-state absent (flip's DELETE landed).
	row := testkit.ReadUpgradeStateRow(t, sInsp.DB())
	if row.InProgress {
		t.Errorf("post-upgrade upgrade_state row: InProgress=true; want row absent / cleared")
	}

	// (d) Status: no upgrade reason on either surface. Follow the
	// Match/FirstRunInit precedent: Query.State=Operational, no
	// upgrade signal, Ingest.Reason does not carry an upgrade
	// signal (open mode reports no ingest source, which is
	// orthogonal to the routing clause under test).
	// The CLI keeps serve's probe deadline: read again while a probe
	// shows its timeout result (status_probe_deadline_test.go).
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	st, err := cliStatusUntilProbesAnswer(t, ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot post-upgrade: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	if st.Query.State != availability.StateOperational {
		t.Errorf("post-upgrade Query.State = %q (reason=%q); want %q",
			st.Query.State, st.Query.Reason, availability.StateOperational)
	}
	if strings.Contains(st.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-upgrade Query.Reason %q contains %q; upgrade signal must be gone",
			st.Query.Reason, availability.ReasonUpgradeInProgress)
	}
	if strings.Contains(st.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("post-upgrade Ingest.Reason %q contains %q; upgrade signal must be gone",
			st.Ingest.Reason, availability.ReasonUpgradeInProgress)
	}
	if st.Upgrade != nil && st.Upgrade.InProgress {
		t.Errorf("post-upgrade Upgrade.InProgress = true; want no upgrade signal after completion")
	}

	// (e) A live query succeeds on the resident CLI surface (which
	// routes through the same core.QueryPage the MCP surface
	// shares). The seeded corpus's texts collectively activate the
	// deploy/bug/docs concepts, so a semantic query on those
	// keywords MUST return at least one hit — a zero-hit result
	// would signal the KNN filter is still targeting the (now
	// deleted) old-model rows.
	//
	// The query surface's identity signature is Source =
	// UpgradeCorpusSource on every hit — no other seeded rows exist
	// in this test's DB, so any hit is provably served by a
	// new-model vector.
	queryCtx, queryCancel := context.WithTimeout(context.Background(), reembedStatusPollTimeout)
	defer queryCancel()
	got, err := testkit.RunCLI(queryCtx, h, testkit.SurfaceRequest{
		Text: "release deploy bug",
		Mode: "semantic",
	})
	if err != nil {
		t.Fatalf("RunCLI semantic query post-upgrade: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	if len(got.Results) == 0 {
		t.Fatalf("post-upgrade semantic query returned zero results — new-model vectors did not populate the corpus")
	}
	for i, r := range got.Results {
		if r.Source != testkit.UpgradeCorpusSource {
			t.Errorf("result[%d]: source = %q; want %q (only seeded rows exist)",
				i, r.Source, testkit.UpgradeCorpusSource)
		}
	}
}

// waitForUpgradeAbsent polls the durable DB state until the upgrade
// has provably completed: the active embedding model equals wantModel
// AND the upgrade_state row is absent (InProgress=false). Fatals if
// the combined deadline elapses before both conditions are met.
//
// # Why active-model polling is more robust than InProgress polling
//
// The E15 Task-3 concurrent-host restructure launches the MCP
// surface concurrently with upgrade.Run. StartServe polls TCP + unix
// socket readiness, so it returns "ready" while upgrade.Run is still
// running — or, in a loaded suite, while upgrade.Run has already
// completed by the time the test calls this helper. Polling only on
// InProgress ambiguates two states: absent row BEFORE the engine
// writes EnterUpgradeMode (startup race) vs absent row AFTER the flip
// transaction commits and deletes the singleton (completion). Both
// look like InProgress=false.
//
// The active embedding model in the DB is the authoritative, monotone
// signal: it is oldModel until the single-transaction flip commits it
// to wantModel, and it never regresses. Observing wantModel guarantees
// the flip transaction committed. The additional InProgress=false
// check ensures the durable row was cleaned up by the same flip tx,
// which is the post-condition the caller's assertion (c) directly
// tests. In the common fast-path the flip has already committed by
// the time the first poll fires and both conditions are satisfied
// immediately.
//
// Polling interval is 25 ms; the full budget is only paid by a
// genuinely wedged engine.
func waitForUpgradeAbsent(t *testing.T, h *testkit.ServeHarness, wantModel string) {
	t.Helper()
	deadline := time.Now().Add(reembedUpgradeReadinessTimeout)
	s := testkit.OpenStateForInspection(t, h.StateDir)
	for {
		activeModel, _ := testkit.ReadActiveModelIDFromDB(t, s)
		row := testkit.ReadUpgradeStateRow(t, s.DB())
		if activeModel == wantModel && !row.InProgress {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("upgrade did not complete within %s (active=%q want=%q, InProgress=%v)\n--- subprocess output ---\n%s",
				reembedUpgradeReadinessTimeout, activeModel, wantModel, row.InProgress, h.Output.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// TestUpgrade_OldVectorDeletionFails_ServeReportsComplete pins serve's
// side of b.qob: a failed deletion of the old model's vectors after the
// flip committed does not fail the upgrade. The fault is a permanent
// trigger in the database file (testkit.BlockVectorDeletes), installed
// before serve starts; on a fresh upgrade nothing deletes a vector
// before the deferred deletion, so that is the first delete it refuses.
// The old-model rows it leaves prove the fault fired.
func TestUpgrade_OldVectorDeletionFails_ServeReportsComplete(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	// completeLine is serve's whole success line. Until b.u26 removed the
	// legacy Slack tail it read "...; releasing Slack tail"; the wait
	// matches it as a prefix, and the exact line is checked once seen.
	const completeLine = "recall serve: upgrade complete"
	// Serve's two upgrade-failure outcomes; each shuts serve down.
	failureLines := []string{"recall serve: upgrade failed", "recall serve: upgrade halted"}
	deletionFailedLine := fmt.Sprintf("recall serve: upgrade engine: delete superseded-model vectors (model=%q): ", oldModel)

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, oldModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, testkit.DefaultUpgradeCorpusItems())
	insp := testkit.OpenStateForInspection(t, dir)
	testkit.BlockVectorDeletes(t, insp.DB())
	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: reembedUpgradeReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + newModel,
			fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedBeta),
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe (post-swap): %v", err)
	}

	// Serve logs the engine's result once. Wait for "complete", failing at
	// once on a failure outcome or on serve's exit: nothing reaps serve
	// before Close, so an exit shows as a zombie ("Z") or a gone pid.
	pid := h.Cmd.Process.Pid
	deadline := time.Now().Add(reembedUpgradeReadinessTimeout)
	for out := h.Output.String(); !strings.Contains(out, completeLine); out = h.Output.String() {
		for _, line := range failureLines {
			if strings.Contains(out, line) {
				t.Fatalf("serve reported %q; the flip had committed, so the upgrade is complete\n--- subprocess output ---\n%s", line, out)
			}
		}
		if st, err := testkit.ReadProcStat(pid); err != nil || st.State == 'Z' || st.State == 'X' {
			t.Fatalf("serve (pid %d) exited while the test waited for the upgrade outcome: state %q, err %v\n--- subprocess output ---\n%s",
				pid, st.State, err, h.Output.String())
		}
		if time.Now().After(deadline) {
			t.Fatalf("serve logged no upgrade outcome within %s\n--- subprocess output ---\n%s", reembedUpgradeReadinessTimeout, out)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if lines := strings.Split(h.Output.String(), "\n"); !slices.Contains(lines, completeLine) {
		t.Errorf("serve logged no line that is exactly %q (b.u26: no Slack tail to release)\n--- subprocess output ---\n%s",
			completeLine, h.Output.String())
	}

	// Still serving, on the new model.
	// Read again while a probe shows its timeout result, as above.
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	st, err := cliStatusUntilProbesAnswer(t, ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot after the upgrade: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	if st.Query.State != availability.StateOperational {
		t.Errorf("Query.State after the upgrade = %q (reason=%q); want %q",
			st.Query.State, st.Query.Reason, availability.StateOperational)
	}

	if err := h.Close(); err != nil {
		t.Fatalf("stop serve: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	out := h.Output.String()
	if code := h.Cmd.ProcessState.ExitCode(); code != 0 {
		t.Errorf("serve's exit code on SIGTERM = %d; want 0 (the upgrade completed)", code)
	}
	for _, line := range failureLines {
		if strings.Contains(out, line) {
			t.Errorf("output reports %q; want none", line)
		}
	}
	if !strings.Contains(out, deletionFailedLine) {
		t.Errorf("output lacks %q; want the engine's deletion-failure line", deletionFailedLine)
	}
	if got, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || got != newModel {
		t.Errorf("active model = (%q, %v); want (%q, true)", got, ok, newModel)
	}
	if row := testkit.ReadUpgradeStateRow(t, insp.DB()); row.InProgress {
		t.Errorf("upgrade_state = %+v; want cleared by the flip, so the next start routes to normal", row)
	}
	counts := testkit.CountEmbeddingsByModel(t, insp.DB())
	for model, n := range map[string]int{oldModel: seed.EmbeddingCount, newModel: seed.EmbeddingCount} {
		if counts[model] != n {
			t.Errorf("%q rows = %d; want %d (counts=%v)", model, counts[model], n, counts)
		}
	}
	if t.Failed() {
		t.Logf("--- subprocess output ---\n%s", out)
	}
}
