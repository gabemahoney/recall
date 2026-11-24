package acceptance

//   startup-routing acceptance suite.
//
// # Contract under test
//
//   - Semantic search off skips routing and every sidecar request, preserves
//     model/vector/chunk state, and holds its switch until the next start.
//   - Match (config model ID == DB active model ID): serve reaches
//     readiness and both query + ingest paths report Operational on
//     the first status poll — no upgrade-mode entry.
//   - Mismatch (config != active): serve reaches readiness (status
//     is answerable from the moment of upgrade entry) and both paths
//     report NotOperational with a reason containing the upgrade-in-
//     progress prefix. The Upgrade progress block is present with
//     Done+Total accessible (Total=0 is legal — the upgrade engine
//     has not counted yet; the engine supplies the count).
//   - Config reverted mid-upgrade: an upgrade interrupted after
//     its first re-embed batch, then model_config.yaml set back to the
//     active model. The restart cancels the pending upgrade and serves
//     on the active model: upgrade_state cleared, the abandoned
//     target's partial vectors deleted, the active model's vectors
//     intact, both surfaces answering with no upgrade signal. Resuming
//     instead (the pre-fix routing) drove an upgrade to the model
//     already active, which can never finish, so serve exited on every
//     restart.
//   - Config reverted before the first re-embed batch: the
//     upgrade-state row records the target and no target vectors
//     exist. The cancel line still names the target, from the row.
//   - Never-wedge: mismatch + RECALL_FAKE_FAIL_AFTER_PROBE=1 arms a
//     backend that responds to the loader's probe but subsequently
//     refuses embed calls. Expected: the resident process either
//     exits with a non-zero code and an identifying error: embedding
//     cannot complete while the backend refuses calls. It must not idle
//     forever in NotOperational.
//
// # Failure after probing
//
// The never-wedge test requires the upgrade engine to drive the re-embed
// pass so a FAIL_AFTER_PROBE fault reaches the process exit path. Publishing
// an upgrade_state row while absorbing every embedding failure into a retry
// loop is insufficient: the process must exit non-zero within the bound.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

// Off startup is parse-only even with valid sidecars or an invalid backend
// selection. Missing database/table/row all mean no unfinished upgrade.
func TestUpgrade_SemanticOffStartsWithoutRouting(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"fresh", "missing table", "missing row", "completed upgrade"} {
		t.Run(shape, func(t *testing.T) {
			dir := t.TempDir()
			tei, llama := testkit.StartFakeTEIServer(t), testkit.StartFakeLlamaServer(t)
			model, backend := "", "not-a-backend"
			var before testkit.StartupSnapshot
			var topicBefore store.TopicEmbeddingState
			tables := []string{"service_metadata", "upgrade_state", "items", "chunks", "embeddings", "pending_work", "topics", "topic_keys", "topic_values", "topic_vectors"}
			if shape == "completed upgrade" {
				testkit.SeedSemanticOffState(t, dir)
				model, backend = testkit.UpgradeFakeModelIDGamma, config.EmbedderTierTEI
				before = testkit.ReadStartupSnapshot(t, dir, tables...)
				topicBefore = testkit.TopicEmbeddingSnapshot(t, dir)
			} else if shape != "fresh" {
				s := openStore(t, dir)
				testkit.ClearUpgradeState(t, s.DB())
				if shape == "missing table" {
					if _, err := s.DB().Exec("DROP TABLE upgrade_state"); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			}
			testkit.WithSemanticSearchConfig(t, dir, "off", model)
			configBefore, err := os.ReadFile(config.ModelConfigPath(dir))
			if err != nil {
				t.Fatal(err)
			}
			srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Env: []string{
				config.EmbedderEnvVar + "=" + backend,
				config.TEIEndpointEnvVar + "=" + tei.URL,
				config.LLMEndpointEnvVar + "=" + llama.URL,
			}})
			if err != nil {
				t.Fatal(err)
			}
			semanticOffResidentCalls(t, srv)
			if err := srv.Close(); err != nil {
				t.Fatal(err)
			}
			if tei.Requests() != 0 || llama.Requests() != 0 {
				t.Fatalf("off sidecar requests through joined shutdown: TEI=%d LLM=%d", tei.Requests(), llama.Requests())
			}
			configAfter, err := os.ReadFile(config.ModelConfigPath(dir))
			if err != nil || string(configAfter) != string(configBefore) {
				t.Fatalf("config changed: %v", err)
			}
			if shape == "completed upgrade" {
				after := testkit.ReadStartupSnapshot(t, dir, tables...)
				for _, table := range tables {
					if !reflect.DeepEqual(before.Rows[table], after.Rows[table]) {
						t.Errorf("off startup changed %s", table)
					}
				}
				if got := testkit.TopicEmbeddingSnapshot(t, dir); !reflect.DeepEqual(got, topicBefore) {
					t.Errorf("Topic routing changed: before=%+v after=%+v", topicBefore, got)
				}
			} else {
				s, err := store.OpenReadOnly(dir)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if model, ok := testkit.ReadActiveModelIDFromDB(t, s); ok || model != "" {
					t.Fatalf("initialized active model: %q", model)
				}
				if row := testkit.ReadUpgradeStateRow(t, s.DB()); row != (availability.UpgradeStateRow{}) {
					t.Fatalf("wrote upgrade row: %+v", row)
				}
				if model := testkit.TopicCurrentModel(t, dir); model != "" {
					t.Fatalf("initialized Topic model: %q", model)
				}
			}
		})
	}
}

func TestUpgrade_SemanticOffHoldsSwitchUntilRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	// Load must preserve the explicit operator config while preparing real work.
	h := testkit.Load(t, testkit.Options{StateDir: dir, Channels: []string{testkit.ChannelRecallStandup}})
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	tei, llama := testkit.StartFakeTEIServer(t), testkit.StartFakeLlamaServer(t)
	env := []string{config.EmbedderEnvVar + "=" + config.EmbedderTierTEI, config.TEIEndpointEnvVar + "=" + tei.URL, config.LLMEndpointEnvVar + "=" + llama.URL}
	before := testkit.ReadStartupSnapshot(t, dir, "pending_work")
	if len(before.Rows["pending_work"]) == 0 {
		t.Fatal("premise: no queued work")
	}
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	testkit.WithSemanticSearchConfig(t, dir, "on", tei.ModelID())
	semanticOffResidentCalls(t, srv)
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	after := testkit.ReadStartupSnapshot(t, dir, "pending_work")
	if !reflect.DeepEqual(before.Rows, after.Rows) {
		t.Fatal("running off serve consumed queued work after config edit")
	}
	if tei.Requests() != 0 || llama.Requests() != 0 {
		t.Fatalf("running off serve re-read config: TEI=%d LLM=%d", tei.Requests(), llama.Requests())
	}

	srv, err = testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	testkit.WaitTopicCondition(t, "restarted on serve drains message embeddings", func() (bool, string) {
		n, err := s.CountPending(t.Context(), coretype.PendingEmbed)
		if err != nil {
			t.Fatal(err)
		}
		return n.Pending == 0 && n.InProgress == 0 && n.Failed == 0 && n.Done > 0, fmt.Sprint(n)
	})
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if tei.EmbedRequests() == 0 {
		t.Fatal("restart did not enable embedding")
	}
}

// Only resident calls count here: one-shot status/query reads the edited file
// independently. The later availability task owns the exact off result shape.
func semanticOffResidentCalls(t *testing.T, srv *testkit.ServeHarness) {
	t.Helper()
	if _, err := testkit.RunMCPStatus(t.Context(), srv); err != nil {
		t.Fatalf("resident status: %v", err)
	}
	for _, mode := range []string{"lexical", "semantic", "hybrid"} {
		if result, err := testkit.RunMCPQueryResult(t.Context(), srv, testkit.SurfaceRequest{Text: testkit.TopicSemanticQuery, Mode: mode}); err != nil || result == nil {
			t.Fatalf("resident %s query: result=%v error=%v", mode, result, err)
		}
	}
	if _, err := testkit.RunMCPStatus(t.Context(), srv); err != nil {
		t.Fatalf("resident survived queries: %v", err)
	}
}

// upgradeRoutingReadinessTimeout is the outer budget for the harness
// to reach readiness. Mirrors testkit.DefaultReadinessTimeout so a
// wedged startup fails within one budget.
const upgradeRoutingReadinessTimeout = 20 * time.Second

// upgradeRoutingStatusPollTimeout bounds a single status fan-out. The
// mismatch case does not wait for progress to advance — one poll is
// enough because the aggregator answers with the durable row from the
// first read.
const upgradeRoutingStatusPollTimeout = 10 * time.Second

// TestUpgrade_StartupRouting_Match pins the happy path: config model
// ID matches the DB's active model ID, so DecideStartup selects
// KindNormalStartup and serve reaches Operational on both paths.
func TestUpgrade_StartupRouting_Match(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const modelID = testkit.UpgradeFakeModelIDAlpha

	testkit.WithConfigModel(t, dir, modelID)
	testkit.WithActiveModelInDB(t, dir, modelID)

	// Ingest.State depends on chunker health (LLM sidecar), so wire
	// a fake llama-server that reports healthy — otherwise a match
	// startup would report Ingest.NotOperational with chunker-down,
	// which is orthogonal to the routing signal under test but would
	// mask the "operational on match" clause.
	llmSrv := startFakeLlamaServer(t)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: upgradeRoutingReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + modelID,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}

	// The CLI keeps serve's probe deadline, so status is read again while
	// a probe shows its timeout result, which would make the query path
	// not operational (status_probe_deadline_test.go).
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	s, err := cliStatusUntilProbesAnswer(t, ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	// Match routing routes to KindNormalStartup — the observable
	// signal is (a) Query.State = Operational (no upgrade reason
	// masking the healthy query path) and (b) NEITHER path carries
	// an upgrade reason. Ingest.State also depends on tail health,
	// which requires live Slack credentials — orthogonal to routing
	// and asserted only NOT to be upgrade-related. Cross-precedent:
	// TestStatus_CrossSurfaceEquivalence_Healthy asserts Query only
	// for the same tail-independence reason.
	if s.Query.State != availability.StateOperational {
		t.Errorf("Query.State = %q; want %q\nreason = %q",
			s.Query.State, availability.StateOperational, s.Query.Reason)
	}
	if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q contains upgrade-in-progress on match path; want no upgrade signal",
			s.Query.Reason)
	}
	if strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q contains upgrade-in-progress on match path; want no upgrade signal",
			s.Ingest.Reason)
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = true on match path; want no upgrade signal")
	}
}

// TestUpgrade_StartupRouting_Mismatch pins the routing rule: on
// config/active mismatch, serve enters upgrade mode and status
// answers with reason + progress DURING the engine's run — an
// operator inspecting the state directory while the engine is
// mid-lifecycle sees the upgrade signal on both paths and the
// Upgrade progress block populated with the durable counters.
//
// # Adaptation
//
// The empty-DB shape the original test relied on now completes
// instantly (total=0 → straight to flip) — status would race the
// flip. We seed a small corpus AND arm the pre-flip pause seam so
// the engine parks at (Done=Total, InProgress=true) after the
// re-embed pass. StatusSnapshot via the resident MCP surface can't
// answer during the pause (Host.Run has not started), so this
// variant reads the durable row directly via test-side WAL and
// exercises the one-shot `recall status --json` binding for the
// aggregator-precedence assertion.
func TestUpgrade_StartupRouting_Mismatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const configModelID = testkit.UpgradeFakeModelIDAlpha
	const activeModelID = testkit.UpgradeFakeModelIDBeta

	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	// Seed under the active (old) model so the engine has something
	// to re-embed. 4 items + 1 chunk = 5 entries — one re-embed batch.
	testkit.WithActiveModelInDB(t, dir, activeModelID)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, activeModelID, testkit.DefaultUpgradeCorpusItems())
	wantTotal := seed.EmbeddingCount

	testkit.WithConfigModel(t, dir, configModelID)

	// Pre-flip pause gate — a path the engine polls for existence.
	// Never created in this test: the engine reaches Done=Total then
	// parks until t.Cleanup cancels the subprocess.
	gatePath := fmt.Sprintf("%s/mismatch-pause.gate", dir)

	baseEnv := []string{
		fake.EnvFakeModelID + "=" + configModelID,
		upgrade.PauseBeforeFlipEnvVar + "=" + gatePath,
	}
	runCtx, runCancel := context.WithTimeout(context.Background(), upgradeRoutingReadinessTimeout)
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

	// Wait for the engine to reach the pause gate: Done == Total,
	// InProgress=true. Poll the durable row directly.
	insp := testkit.OpenStateForInspection(t, dir)
	waitForDurableDone(t, runCtx, insp.DB(), wantTotal, wantTotal, subprocessDone, buf)

	// (a) Durable row present with populated counters — the status
	// signal an operator's status render pulls its Done/Total
	// from.
	row := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !row.InProgress {
		t.Fatalf("upgrade_state row: InProgress=false; want true")
	}
	if row.Total != wantTotal {
		t.Errorf("upgrade_state row: Total=%d; want %d", row.Total, wantTotal)
	}
	if row.Done < 0 || row.Total < 0 {
		t.Errorf("upgrade_state row: negative Done/Total: %+v", row)
	}

	// (b) One-shot CLI status: both paths not_operational with the
	// upgrade reason (aggregator precedence). Runs against the
	// same state dir via testkit.SpawnStandaloneCLI so the wire
	// contract is identical to what an operator would see.
	statusCtx, statusCancel := context.WithTimeout(runCtx, upgradeRoutingStatusPollTimeout)
	defer statusCancel()
	s, captureErr := untilProbesAnswer(t, statusCtx, func() (availability.Status, error) {
		st, ok := captureOneshotStatus(t, statusCtx, dir, baseEnv)
		if !ok {
			return st, fmt.Errorf("one-shot status capture failed")
		}
		return st, nil
	}, func(st availability.Status, err error) string {
		if err != nil {
			return ""
		}
		return statusesSign(map[string]availability.Status{testkit.StatusSurfaceCLI: st}, upgradeBlockMissing)
	})
	if captureErr != nil {
		t.Fatalf("one-shot CLI status capture failed\n--- subprocess output ---\n%s", buf.String())
	}
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("Query.State = %q; want %q", s.Query.State, availability.StateNotOperational)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("Ingest.State = %q; want %q", s.Ingest.State, availability.StateNotOperational)
	}
	if !strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q; want to contain %q", s.Query.Reason, availability.ReasonUpgradeInProgress)
	}
	if !strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q; want to contain %q", s.Ingest.Reason, availability.ReasonUpgradeInProgress)
	}
	if s.Upgrade == nil {
		t.Fatalf("Upgrade progress block absent; want non-nil for upgrade-mode entry")
	}
	if !s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = false; want true")
	}
	if s.Upgrade.Total != wantTotal {
		t.Errorf("Upgrade.Total = %d; want %d", s.Upgrade.Total, wantTotal)
	}
}

// TestUpgrade_StartupRouting_FirstRunInit pins first-run initialization: an empty DB (no
// recorded active model) is initialized from the config's model ID
// and serve reaches Operational — NOT an upgrade.
func TestUpgrade_StartupRouting_FirstRunInit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const modelID = testkit.UpgradeFakeModelIDAlpha

	testkit.WithConfigModel(t, dir, modelID)
	// Deliberately NOT calling WithActiveModelInDB — the DB has no
	// active model row (a fresh state dir).

	llmSrv := startFakeLlamaServer(t)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: upgradeRoutingReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + modelID,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}

	// Read again while a probe shows its timeout result, as in the Match
	// test.
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	s, err := cliStatusUntilProbesAnswer(t, ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot: %v", err)
	}
	// First-run init is NOT an upgrade. Observable signal:
	// Query.State = Operational, no upgrade reason on either path.
	// Ingest.State's tail-dependence is asserted only NOT to be
	// upgrade-related (same rationale as the Match test).
	if s.Query.State != availability.StateOperational {
		t.Errorf("Query.State = %q; want %q\nreason = %q",
			s.Query.State, availability.StateOperational, s.Query.Reason)
	}
	if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q contains upgrade-in-progress on first-run init; init must not enter upgrade mode",
			s.Query.Reason)
	}
	if strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q contains upgrade-in-progress on first-run init; init must not enter upgrade mode",
			s.Ingest.Reason)
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = true on first-run init path (init is NOT an upgrade)")
	}

	// Confirm the DB now records the config's model ID as active.
	store := testkit.OpenStateForInspection(t, dir)
	id, ok := testkit.ReadActiveModelIDFromDB(t, store)
	if !ok || id != modelID {
		t.Errorf("post-init active-model ID = (%q, %v); want (%q, true)", id, ok, modelID)
	}
}

// TestUpgrade_StartupRouting_ConfigRevertedMidUpgrade_CancelsAndServes
// is the regression: start an upgrade, set the config back to the
// old model, restart serve. Serve must come up healthy on the old
// (still active) model with no pending upgrade left. See the file
// comment, "Config reverted mid-upgrade".
func TestUpgrade_StartupRouting_ConfigRevertedMidUpgrade_CancelsAndServes(t *testing.T) {
	t.Parallel()
	const activeModel = testkit.UpgradeFakeModelIDAlpha
	const abandonedModel = testkit.UpgradeFakeModelIDBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, activeModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, activeModel, buildDurableProgressCorpus(resumeCorpusSize))
	wantTotal := seed.EmbeddingCount

	// Start the upgrade to abandonedModel and hard-stop it after its
	// first batch, leaving partial abandonedModel vectors behind.
	testkit.WithConfigModel(t, dir, abandonedModel)
	interruptUpgradeAfterFirstBatch(t, dir, abandonedModel, testkit.UpgradeFakeSeedBeta, wantTotal)
	insp := testkit.OpenStateForInspection(t, dir)
	if n := testkit.CountEmbeddingsByModel(t, insp.DB())[abandonedModel]; n == 0 {
		t.Fatalf("no %q vectors after the interrupted first batch; the revert would have no partial vectors to delete",
			abandonedModel)
	}

	// The operator reverts the config; serve restarts.
	testkit.WithConfigModel(t, dir, activeModel)
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: resumePhaseBudget,
		Env: []string{
			fake.EnvFakeModelID + "=" + activeModel,
			fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedAlpha),
		},
	})
	if err != nil {
		t.Fatalf("StartServe after the config revert: %v", err)
	}

	// No pending upgrade: the row is cleared, the active model never
	// changed, and only its vectors remain.
	if row := testkit.ReadUpgradeStateRow(t, insp.DB()); row.InProgress {
		t.Errorf("upgrade_state after the restart = %+v; want cleared", row)
	}
	if got, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || got != activeModel {
		t.Errorf("active model = (%q, %v); want (%q, true)", got, ok, activeModel)
	}
	counts := testkit.CountEmbeddingsByModel(t, insp.DB())
	if counts[activeModel] != wantTotal || len(counts) != 1 {
		t.Errorf("vector counts by model = %v; want only {%q: %d} (partial %q vectors deleted, active vectors intact)",
			counts, activeModel, wantTotal, abandonedModel)
	}

	// Healthy: serve answers status on both surfaces (MCP from the
	// resident process), query operational, no upgrade signal. Read
	// again while a probe shows its timeout result, as in the Match test.
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("status after the restart: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	for surface, s := range statuses {
		if s.Query.State != availability.StateOperational {
			t.Errorf("%s: Query.State = %q (reason %q); want %q",
				surface, s.Query.State, s.Query.Reason, availability.StateOperational)
		}
		if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) ||
			strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
			t.Errorf("%s: reasons (query %q, ingest %q) carry the upgrade signal; want none",
				surface, s.Query.Reason, s.Ingest.Reason)
		}
		if s.Upgrade != nil && s.Upgrade.InProgress {
			t.Errorf("%s: Upgrade = %+v; want no upgrade in progress", surface, *s.Upgrade)
		}
	}

	// The operator is told the upgrade was cancelled and which target
	// was abandoned.
	out := h.Output.String()
	if !strings.Contains(out, "cancelled pending upgrade") || !strings.Contains(out, strconv.Quote(abandonedModel)) {
		t.Errorf("serve output does not report the cancelled upgrade to %q", abandonedModel)
	}
	if t.Failed() {
		t.Logf("--- serve output ---\n%s", out)
	}
}

// TestUpgrade_StartupRouting_ConfigRevertedBeforeFirstBatch_NamesRecordedTarget
// is the regression on the cancel route: an upgrade whose entry
// recorded its target but whose re-embed wrote nothing yet (no target
// vectors to name it by), then the config set back to the active model.
// Serve's cancel line names the target from the upgrade-state row, not
// "target not recorded", and serve comes up on the active model with the
// row cleared and the active model's vectors intact.
func TestUpgrade_StartupRouting_ConfigRevertedBeforeFirstBatch_NamesRecordedTarget(t *testing.T) {
	t.Parallel()
	const activeModel = testkit.UpgradeFakeModelIDAlpha
	const abandonedModel = testkit.UpgradeFakeModelIDBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, activeModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, activeModel, testkit.DefaultUpgradeCorpusItems())
	total := seed.EmbeddingCount

	// The upgrade to abandonedModel has entered (its target recorded)
	// and committed no re-embed batch: no abandonedModel vectors.
	insp := testkit.OpenStateForInspection(t, dir)
	testkit.SeedUpgradeStateFor(t, insp.DB(), abandonedModel, 0, total)
	if n := testkit.CountEmbeddingsByModel(t, insp.DB())[abandonedModel]; n != 0 {
		t.Fatalf("%d %q vectors seeded; want none, so only the recorded target can name it", n, abandonedModel)
	}

	// The operator reverts the config; serve restarts.
	testkit.WithConfigModel(t, dir, activeModel)
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: resumePhaseBudget,
		Env: []string{
			fake.EnvFakeModelID + "=" + activeModel,
			fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedAlpha),
		},
	})
	if err != nil {
		t.Fatalf("StartServe after the config revert: %v", err)
	}

	out := h.Output.String()
	want := fmt.Sprintf("cancelled pending upgrade to %q (re-embedded 0 of %d; no partial vectors)", abandonedModel, total)
	if !strings.Contains(out, want) {
		t.Errorf("serve output lacks %q", want)
	}
	if strings.Contains(out, "target not recorded") {
		t.Errorf("serve output reports the target as not recorded; want the recorded %q named", abandonedModel)
	}
	if row := testkit.ReadUpgradeStateRow(t, insp.DB()); row != (availability.UpgradeStateRow{}) {
		t.Errorf("upgrade_state after the restart = %+v; want cleared", row)
	}
	if got, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || got != activeModel {
		t.Errorf("active model = (%q, %v); want (%q, true)", got, ok, activeModel)
	}
	if counts := testkit.CountEmbeddingsByModel(t, insp.DB()); counts[activeModel] != total || len(counts) != 1 {
		t.Errorf("vector counts by model = %v; want only {%q: %d}", counts, activeModel, total)
	}
	if t.Failed() {
		t.Logf("--- serve output ---\n%s", out)
	}
}

// TestUpgrade_NeverWedge_FailAfterProbeDuringUpgradeEntry asserts that a
// fault after successful probing during upgrade entry exits non-zero
// rather than idling NotOperational forever. The non-empty seeded corpus
// forces the re-embed pass to reach the injected fault.
func TestUpgrade_NeverWedge_FailAfterProbeDuringUpgradeEntry(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const configModelID = testkit.UpgradeFakeModelIDAlpha
	const activeModelID = testkit.UpgradeFakeModelIDBeta

	// Seed a non-empty corpus under the active model so the engine
	// has at least one Embed call to make — RECALL_FAKE_FAIL_AFTER_PROBE
	// surfaces only when Embed is called after Probe, which requires
	// a non-empty enumerator. An empty corpus would short-circuit
	// to the flip immediately and the never-wedge fault would never
	// fire.
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.SeedUpgradeCorpus(t, dir, ct, activeModelID, testkit.DefaultUpgradeCorpusItems())
	testkit.WithConfigModel(t, dir, configModelID)
	// SeedUpgradeCorpus set active=activeModelID already; keep the
	// explicit call for the grep-tellable "this is the pre-swap DB
	// active" contract.
	testkit.WithActiveModelInDB(t, dir, activeModelID)

	// Launch serve directly (not StartServe) so we can observe an
	// exit rather than a readiness deadline. The subprocess must
	// exit non-zero within the never-wedge budget; sitting in
	// NotOperational is the failure mode we're testing AGAINST.
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("EnsureRecallBinary: %v", err)
	}
	mcpPort, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("PickServePort: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), upgradeRoutingReadinessTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin,
		"--state-dir", dir,
		"serve",
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = append(serveEnv(),
		fake.EnvFakeModelID+"="+configModelID,
		fake.EnvFakeFailAfterProbe+"=1",
	)
	testkit.RequireSidecarEnv(t, cmd.Env)
	var buf safeBuffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall serve: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		code := exitCode(err)
		if code == 0 {
			t.Fatalf("exit code = 0; want non-zero (never-wedge: fault post-probe must exit)\n--- output ---\n%s",
				buf.String())
		}
	case <-time.After(upgradeRoutingReadinessTimeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("serve did not exit within %s — never-wedge violated (perpetual not_operational)\n--- output ---\n%s",
			upgradeRoutingReadinessTimeout, buf.String())
	}
}
