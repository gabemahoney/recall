package acceptance

// Whole served Topic phases: public status and operations, gate sharing,
// restart and supersession. Store and worker tests own individual selection,
// counting and retry rules. FailedRetrySuccess opts into short retry/checker
// timers and holds the incoming attempt until its failed-phase assertions finish.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

type topicUpgradeRun struct {
	d                *testkit.MatrixDeployment
	gate, log, calls string
	pause            *testkit.TopicEmbedPause
	values           []string
}

func tuModel(t *testing.T, d *testkit.MatrixDeployment, model string, seed uint64) {
	t.Helper()
	testkit.WithConfigModel(t, d.StateDir, model)
	d.SetEnv(t, fake.EnvFakeModelID+"="+model, fake.EnvFakeBasisSeed+"="+fmt.Sprintf("0x%016x", seed))
}

// The message flip is held until all message embeddings are durable. The
// phase can then be held by the existing fake after its first backlog batch,
// independent of how many message batches the fixture required.
func tuPrepare(t *testing.T, beforeUpgrade ...func(*testkit.MatrixDeployment)) *topicUpgradeRun {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	testkit.SeedUpgradeCorpus(t, d.StateDir, ct, testkit.UpgradeFakeModelIDAlpha, testkit.DefaultUpgradeCorpusItems())
	tuModel(t, d, testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeSeedAlpha)
	u := &topicUpgradeRun{d: d, gate: filepath.Join(t.TempDir(), upgrade.PauseBeforeFlipEnvVar), log: embedGateLogPath(t), calls: filepath.Join(t.TempDir(), fake.EnvFakeCallLogFile), values: testkit.TopicUpgradeServedValues()}
	tuNewGateLog(t, u)
	d.Start(t)
	r := d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyA, u.values...), kvBot(d))
	if r.Rejected() {
		t.Fatal(r.ErrorText)
	}
	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, prepare := range beforeUpgrade {
		prepare(d)
	}
	d.Stop(t)
	tuModel(t, d, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeSeedBeta)
	d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+u.gate, embedgate.EnvLog+"="+u.log, fake.EnvFakeCallLogFile+"="+u.calls)
	tuNewGateLog(t, u)
	d.Start(t)
	tuWaitFlip(t, u)
	return u
}

func tuNewGateLog(t *testing.T, u *topicUpgradeRun) {
	t.Helper()
	u.log = embedGateLogPath(t)
	path := u.log
	u.d.SetEnv(t, embedgate.EnvLog+"="+path)
	t.Cleanup(func() {
		rec, err := testkit.ReadGateLogFile(path)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			t.Error(err)
			return
		}
		testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
		testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	})
}

func tuWaitFlip(t *testing.T, u *topicUpgradeRun) {
	t.Helper()
	testkit.WaitTopicEmbeddingState(t, u.d.StateDir, "incoming model message upgrade", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseMessageUpgrade })
	insp := testkit.OpenStateForInspection(t, u.d.StateDir)
	testkit.WaitTopicCondition(t, "message upgrade settled at held flip", func() (bool, string) {
		s := testkit.ReadUpgradeStateRow(t, insp.DB())
		return s.InProgress && s.Done == s.Total, fmt.Sprintf("%+v", s)
	})
	if err := insp.Close(); err != nil {
		t.Fatal(err)
	}
}

func tuHoldPhase(t *testing.T, u *topicUpgradeRun) store.TopicEmbeddingState {
	t.Helper()
	u.d.Stop(t)
	u.pause = testkit.NewTopicEmbedPause(t)
	u.d.SetEnv(t, u.pause.Env...)
	tuNewGateLog(t, u)
	u.d.Start(t)
	if err := os.WriteFile(u.gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := testkit.WaitTopicEmbeddingState(t, u.d.StateDir, "Topic re-embed phase", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseReembed })
	u.pause.Wait(t)
	testkit.WaitTopicEmbeddingCounts(t, u.d.StateDir, "first backlog batch recorded before held second batch", func(s store.TopicAdminStatus) bool {
		return s.ReembedPhase != nil && s.ReembedPhase.ReEmbedded > 0 && s.ReembedPhase.Awaiting > 0
	})
	return s
}

func tuStatus(t *testing.T, u *topicUpgradeRun, phase bool) {
	t.Helper()
	for _, entry := range []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh, testkit.RosterUnknownPoster} {
		caller := u.d.Caller(entry)
		pair, err := statusUntilProbesAnswer(t, t.Context(), u.d.Serve, caller, func(s availability.Status) string {
			if entry.TopicExpectation(testkit.TopicStateEnforced).Outcome == testkit.TopicAdmin && s.Topics == nil {
				return "admin Topic block missing"
			}
			return ""
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := testkit.CheckStatusEquivalence(pair); err != nil {
			t.Fatal(err)
		}
		for surface, s := range pair {
			expected := entry.TopicExpectation(testkit.TopicStateEnforced)
			if expected.Outcome == testkit.TopicAdmin {
				if s.Topics == nil || s.Topics.Admin == nil || (s.Topics.Admin.ReembedPhase != nil) != phase {
					t.Fatalf("%s phase presence %+v", surface, s.Topics)
				}
				if phase {
					p := s.Topics.Admin.ReembedPhase
					if p.ReEmbedded+p.Awaiting+s.Topics.Admin.Failed != int64(len(u.values)) {
						t.Fatalf("%s partition %+v", surface, s.Topics.Admin)
					}
				}
				raw, err := json.Marshal(s)
				if err != nil {
					t.Fatal(err)
				}
				var block map[string]json.RawMessage
				// Decode just the Topic block: other status fields have different shapes.
				var root map[string]json.RawMessage
				if err := json.Unmarshal(raw, &root); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(root[testkit.StatusFieldTopics], &block); err != nil {
					t.Fatal(err)
				}
				keys := []string{}
				for k := range block {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				want := slices.Clone(testkit.TopicsStatusKeysAdmin)
				if phase {
					want = slices.Clone(testkit.TopicsStatusKeysAdminPhase)
				}
				slices.Sort(want)
				if !slices.Equal(keys, want) {
					t.Fatalf("%s Topic keys %v want %v", surface, keys, want)
				}
			} else if s.Topics != nil && s.Topics.Admin != nil {
				t.Fatalf("%s non-admin received phase figures", surface)
			}
			raw, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			for _, text := range append(slices.Clone(u.values), testkit.TopicSemanticKeyA, testkit.TopicSemanticKeyB) {
				if strings.Contains(string(raw), text) {
					t.Fatalf("%s status leaked Topic text", surface)
				}
			}
		}
	}
	out, err := cliStatusOutputUntilProbesAnswer(t, t.Context(), u.d.Serve, false, u.d.Admin())
	if err != nil {
		t.Fatal(err)
	}
	count := strings.Count(string(out), testkit.StatusTableTopicsReembedPhasePrefix)
	if phase {
		s := testkit.TopicEmbeddingCounts(t, u.d.StateDir)
		want := fmt.Sprintf(testkit.StatusTableTopicsReembedPhaseFormat, s.ReembedPhase.ReEmbedded, s.ReembedPhase.Awaiting)
		if count != 1 || !strings.Contains(string(out), want+"\n") {
			t.Fatalf("phase table: %s", out)
		}
	} else if count != 0 {
		t.Fatalf("phase line outside phase: %s", out)
	}
}

func tuFinish(t *testing.T, u *topicUpgradeRun) {
	t.Helper()
	u.pause.Release(t)
	testkit.WaitTopicEmbeddingState(t, u.d.StateDir, "phase ends after backlog drains", func(s store.TopicEmbeddingState) bool {
		counts := testkit.TopicEmbeddingCounts(t, u.d.StateDir)
		if counts.ReembedPhase != nil && counts.ReembedPhase.ReEmbedded+counts.ReembedPhase.Awaiting+counts.Failed != int64(len(u.values)) {
			t.Fatalf("draining phase partition %+v", counts)
		}
		return s.Phase == store.TopicPhaseSteady
	})
	if counts := testkit.TopicEmbeddingCounts(t, u.d.StateDir); counts.Pending != 0 || counts.Failed != 0 || counts.ReembedPhase != nil {
		t.Fatalf("steady counts %+v", counts)
	}
	tuAllSemantic(t, u)
}

func tuAllSemantic(t *testing.T, u *topicUpgradeRun) {
	t.Helper()
	r := teSearch(t, u.d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(testkit.TopicSemanticKeyA), Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic), K: testkit.TopicKArg(core.MaxK), MaxTotal: testkit.TopicMaxTotalArg(core.MaxK)}, kvBot(u.d))
	tsRequireHits(t, "all nonfailed backlog searchable", r, true, kvHits(testkit.TopicSemanticKeyA, u.values...))
	if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 {
		t.Fatalf("completed phase search %+v", r.Search)
	}
}

func tuOperations(t *testing.T, u *topicUpgradeRun) {
	t.Helper()
	script := testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true)
	pairs := make([]map[string]testkit.TopicResult, len(script))
	for _, surface := range pgSurfaces {
		for i, req := range script {
			r := u.d.TopicOn(t, t.Context(), surface, req, u.d.Admin())
			if r.Rejected() {
				t.Fatalf("%s %s: %s", surface, req.Op, r.ErrorText)
			}
			if pairs[i] == nil {
				pairs[i] = map[string]testkit.TopicResult{}
			}
			pairs[i][surface] = r
		}
	}
	for i, p := range pairs {
		if err := testkit.CheckTopicEquivalence(p); err != nil {
			t.Fatalf("%s: %v", script[i].Op, err)
		}
	}
}

func TestTopicsUpgrade_Lifecycle(t *testing.T) {
	t.Parallel()
	u := tuPrepare(t)
	tuStatus(t, u, false)
	tuHoldPhase(t, u)
	tuStatus(t, u, true)
	tuFinish(t, u)
	tuStatus(t, u, false)
}

// The fake holds a real message batch with durable work remaining. HTTP
// readiness alone is deliberately not the premise for inspecting upgrade state.
func TestTopicsUpgrade_DurableEntryWithWaitingWork(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	seed := testkit.SeedUpgradeCorpus(t, d.StateDir, ct, testkit.UpgradeFakeModelIDAlpha, buildDurableProgressCorpus(durableProgressCorpusSize))
	tuModel(t, d, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeSeedBeta)
	pause := testkit.NewTopicEmbedPause(t)
	d.SetEnv(t, pause.Env...)
	d.Start(t)
	testkit.WaitTopicMessageUpgrade(t, d.StateDir, testkit.UpgradeFakeModelIDBeta)
	pause.Wait(t)
	insp := testkit.OpenStateForInspection(t, d.StateDir)
	row := testkit.ReadUpgradeStateRow(t, insp.DB())
	if !row.InProgress || row.Done <= 0 || row.Done >= row.Total || row.Total < seed.EmbeddingCount || row.TargetModelID != testkit.UpgradeFakeModelIDBeta {
		t.Fatalf("fake upgrade did not enter with durable waiting work: %+v, seeded at least=%d", row, seed.EmbeddingCount)
	}
	pause.Release(t)
	testkit.WaitTopicEmbeddingState(t, d.StateDir, "completed fake upgrade", func(s store.TopicEmbeddingState) bool {
		return s.Phase == store.TopicPhaseSteady && s.CurrentModel == testkit.UpgradeFakeModelIDBeta
	})
	if final := testkit.ReadUpgradeStateRow(t, insp.DB()); final.InProgress {
		t.Fatalf("fake upgrade did not finish: %+v", final)
	}
}

func TestTopicsUpgrade_CallsAndCurrentModelSearch(t *testing.T) {
	t.Parallel()
	u := tuPrepare(t)
	// No incoming vector exists yet. Every old vector is excluded semantically,
	// while hybrid gets precisely the lexical leg's RRF score.
	req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(testkit.TopicSemanticKeyA), Text: testkit.TopicTextArg(testkit.TopicSemanticKeyA), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic), K: testkit.TopicKArg(core.MaxK), MaxTotal: testkit.TopicMaxTotalArg(core.MaxK)}
	sem := teSearch(t, u.d.Serve, req, kvBot(u.d))
	tsRequireHits(t, "old model excluded", sem, true, nil)
	if sem.Search.NotYetSearchable == nil || *sem.Search.NotYetSearchable != int64(len(u.values)) {
		t.Fatalf("old model visibility %+v", sem.Search)
	}
	req.Mode = testkit.TopicModeArg(core.TopicSearchModeLexical)
	lex := teSearch(t, u.d.Serve, req, kvBot(u.d))
	req.Mode = testkit.TopicModeArg(core.TopicSearchModeHybrid)
	hybrid := teSearch(t, u.d.Serve, req, kvBot(u.d))
	tsRequireHits(t, "old vectors lexical only", hybrid, true, kvHits(testkit.TopicSemanticKeyA, u.values...))
	for i, h := range hybrid.Search.Results {
		if h.Value != lex.Search.Results[i].Value || h.Score != 1/float64(testkit.TopicSemanticRRF+i+1) {
			t.Fatalf("old-model semantic contribution %+v", h)
		}
	}
	tuOperations(t, u)
	tuHoldPhase(t, u)
	tuOperations(t, u)
	tuFinish(t, u)
}

func TestTopicsUpgrade_RestartMidPhase(t *testing.T) {
	t.Parallel()
	u := tuPrepare(t)
	before := tuHoldPhase(t, u)
	counts := testkit.TopicEmbeddingCounts(t, u.d.StateDir)
	calls, err := os.ReadFile(u.calls)
	if err != nil {
		t.Fatal(err)
	}
	testkit.Kill(t, u.d.Serve)
	u.d.Serve = nil
	u.pause.Release(t)
	tuNewGateLog(t, u)
	u.d.Start(t)
	after := testkit.TopicEmbeddingSnapshot(t, u.d.StateDir)
	if after.PhaseNumber != before.PhaseNumber {
		t.Fatalf("restart phase %+v -> %+v", before, after)
	}
	resumed := testkit.WaitTopicReembedded(t, u.d.StateDir)
	if resumed.ReembedPhase.ReEmbedded < counts.ReembedPhase.ReEmbedded {
		t.Fatal("restart lost completed phase progress")
	}
	later, err := os.ReadFile(u.calls)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range u.values {
		if n := strings.Count(string(calls), value); n > 0 && strings.Count(string(later), value) != n {
			t.Fatalf("already re-embedded value repeated: %q", value)
		}
	}

	tuFinish(t, u)
}

func TestTopicsUpgrade_NewUpgradeMidPhase(t *testing.T) {
	t.Parallel()
	u := tuPrepare(t)
	before := tuHoldPhase(t, u)
	old := testkit.TopicEmbeddingCounts(t, u.d.StateDir)
	if old.ReembedPhase.ReEmbedded == 0 {
		t.Fatal("no B embeddings before supersession")
	}
	testkit.Kill(t, u.d.Serve)
	u.d.Serve = nil
	tuModel(t, u.d, testkit.UpgradeFakeModelIDGamma, testkit.UpgradeFakeSeedGamma)
	u.gate = filepath.Join(t.TempDir(), upgrade.PauseBeforeFlipEnvVar)
	u.d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+u.gate)
	u.pause.Release(t)
	tuNewGateLog(t, u)
	u.d.Start(t)
	tuWaitFlip(t, u)
	tuStatus(t, u, false)
	current := testkit.TopicEmbeddingSnapshot(t, u.d.StateDir)
	if current.CurrentModel != testkit.UpgradeFakeModelIDGamma || current.PhaseNumber <= before.PhaseNumber {
		t.Fatalf("superseding upgrade %+v", current)
	}
	// Stop at the held flip to use a fresh existing pause for gamma's first
	// incomplete batch. Its backlog includes all values B already completed.
	tuHoldPhase(t, u)
	counts := testkit.TopicEmbeddingCounts(t, u.d.StateDir)
	if counts.ReembedPhase.ReEmbedded+counts.ReembedPhase.Awaiting != int64(len(u.values)) {
		t.Fatalf("gamma backlog omitted B members %+v", counts)
	}
	tuFinish(t, u)
}

func TestTopicsUpgrade_Sharing(t *testing.T) {
	t.Parallel()
	u := tuPrepare(t)
	tuHoldPhase(t, u)
	// Enable the deployment's real JSONL producer while the backlog call is held.
	conn := testkit.ConnectorsSingleCycle(u.d.SourcePath, testkit.ConnectorsServeCycleInterval)
	conn.Write(t, u.d.StateDir)
	// Hot connector changes require a restart; the next call pauses behind the
	// first resumed backlog batch, with newly appended message work observable.
	testkit.AppendJSONLSource(t, u.d.SourcePath, testkit.JSONLScriptLateRootReply.Records...)
	testkit.Kill(t, u.d.Serve)
	u.d.Serve = nil
	u.pause.Release(t)
	tuNewGateLog(t, u)
	u.d.Start(t)
	for _, script := range []testkit.JSONLScript{testkit.TopicSeparationScriptNew, testkit.TopicSeparationScriptEditDelete} {
		u.d.AppendScript(t, t.Context(), script)
		r := u.d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyB, testkit.TopicAddValueFirst), kvBot(u.d))
		if r.Rejected() {
			t.Fatal(r.ErrorText)
		}
	}
	testkit.WaitTopicEmbedded(t, u.d.StateDir)
	waitEmbedGateLog(t, u.d.Serve, u.log, "message, foreground Topic and backlog batches", func(rec testkit.GateRecord) bool {
		msg, work, back := false, false, false
		for _, b := range rec.Batches {
			msg = msg || b.Kind == embedgate.KindMessage
			work = work || b.Kind == embedgate.KindTopicWork
			back = back || b.Kind == embedgate.KindBacklog
		}
		return msg && work && back && openGateStretches(rec) == 0
	})
	u.d.Stop(t)
	rec, err := testkit.ReadGateLogFile(u.log)
	if err != nil {
		t.Fatal(err)
	}
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	t.Logf("phase sharing gate: %s", embedGateLogSummary(rec))
}

func TestTopicsUpgrade_FailedRetrySuccess(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	release := filepath.Join(t.TempDir(), fake.EnvFakeInjectionReleaseFile)
	calls := filepath.Join(t.TempDir(), fake.EnvFakeCallLogFile)
	d.SetEnv(t, testkit.TopicRetryInitialEnv(testkit.TopicShortRetryInitial), testkit.TopicReembedCheckEnv(testkit.TopicShortReembedCheck))
	d.SetEnv(t, fake.EnvFakeRefuseMarker+"="+fake.EnvFakeRefuseMarker, fake.EnvFakeInjectionReleaseFile+"="+release, fake.EnvFakeCallLogFile+"="+calls)
	u := &topicUpgradeRun{d: d, calls: calls, values: []string{fake.EnvFakeRefuseMarker}}
	tuModel(t, d, testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeSeedAlpha)
	tuNewGateLog(t, u)
	d.Start(t)
	r := d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyA, fake.EnvFakeRefuseMarker), kvBot(d))
	if r.Rejected() {
		t.Fatal(r.ErrorText)
	}
	testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "failed before upgrade", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == testkit.TopicEmbedSingle })
	d.Stop(t)
	// Allow all message batches, then hold the first incoming-model Topic
	// attempt before its outcome. A repeated refusal would itself count as
	// the phase's required attempt, so refusal alone cannot hold this state.
	messageInputs := testkit.TopicUpgradeMessageCount(t, d.StateDir)
	if messageInputs == 0 {
		t.Fatal("retry fixture has no message upgrade work")
	}
	pause := testkit.NewTopicEmbedPause(t)
	d.SetEnv(t, pause.Env...)
	d.SetEnv(t, fmt.Sprintf("%s=%d", fake.EnvFakePauseAfterN, (messageInputs+upgrade.DefaultBatchSize-1)/upgrade.DefaultBatchSize))
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gate := filepath.Join(t.TempDir(), upgrade.PauseBeforeFlipEnvVar)
	d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+gate)
	tuModel(t, d, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeSeedBeta)
	u.gate = gate
	tuNewGateLog(t, u)
	d.Start(t)
	tuWaitFlip(t, u)
	data, err := os.ReadFile(calls)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if strings.Contains(string(data), fake.EnvFakeRefuseMarker) {
		t.Fatal("failed backlog attempted during message upgrade after refusal was released")
	}
	tuStatus(t, u, false)
	flipReleasedAt := time.Now()
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicEmbeddingState(t, d.StateDir, "failed value keeps Topic phase open", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseReembed })
	pause.Wait(t)
	counts := testkit.TopicEmbeddingCounts(t, d.StateDir)
	if counts.Pending != 0 || counts.Failed != int64(len(u.values)) || counts.ReembedPhase == nil || counts.ReembedPhase.Awaiting != 0 {
		t.Fatalf("failed phase counts %+v", counts)
	}
	tuStatus(t, u, true)
	pause.Release(t)
	deadline := time.Now().Add(testkit.TopicUpgradeFailedWait)
	for {
		counts = testkit.TopicEmbeddingCounts(t, d.StateDir)
		data, err = os.ReadFile(calls)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if strings.Contains(string(data), fake.EnvFakeRefuseMarker) {
			// The short checker can already have ended the phase. If still
			// present, require the exact successful partition; otherwise the
			// durable steady phase below confirms completion after the held attempt.
			if counts.Pending == 0 && counts.Failed == 0 && (counts.ReembedPhase == nil || counts.ReembedPhase.ReEmbedded == int64(len(u.values))) {
				break
			}
		} else if testkit.TopicEmbeddingSnapshot(t, d.StateDir).Phase != store.TopicPhaseReembed {
			t.Fatal("phase ended before failed member's incoming-model attempt")
		}
		if time.Now().After(deadline) {
			t.Fatalf("failed retry did not succeed: %+v", counts)
		}
		<-time.After(testkit.TopicUpgradePollInterval)
	}
	r = teSearch(t, d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(testkit.TopicSemanticKeyA), Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}, kvBot(d))
	tsRequireHits(t, "retried member searchable", r, true, kvHits(testkit.TopicSemanticKeyA, u.values...))
	if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 {
		t.Fatalf("retried member not searchable %+v", r.Search)
	}
	testkit.WaitTopicEmbeddingState(t, d.StateDir, "phase ends after failed retry succeeds", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseSteady })
	record, err := testkit.ReadGateLogFile(u.log)
	if err != nil {
		t.Fatal(err)
	}
	for _, batch := range record.Batches {
		// The fake pause precedes its call log. Check gate event ordering
		// too, so a prematurely attempted but held retry cannot hide there.
		if batch.Side == embedgate.SideTopic && batch.Reached.Before(flipReleasedAt) {
			t.Fatalf("Topic work reached the gate before the message flip was released: %+v", batch)
		}
	}
	tuStatus(t, u, false)
}

// Key changes remain available on both surfaces through the real message
// upgrade hold and observable Topic phase; incoming old-key vectors wait
// until flip, and the phase uses the backlog's current keys.
func TestTopicsUpgrade_KeyChangesBeforeAndAfterFlip(t *testing.T) {
	t.Parallel()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			u := tuPrepare(t, func(d *testkit.MatrixDeployment) {
				r := d.TopicOn(t, t.Context(), surface, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicSemanticKeyA, testkit.TopicKeyChangeAliases[0]), kvBot(d))
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
				testkit.WaitTopicAwaitingDrained(t, d.Serve, kvBot(d))
				r = d.TopicOn(t, t.Context(), surface, topicAddReq(testkit.TopicSemanticKeyB, testkit.TopicSemanticNeither), kvBot(d))
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
				testkit.WaitTopicEmbedded(t, d.StateDir)
			})
			d := u.d
			bot := kvBot(d)
			incoming, room := testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written
			call := func(req testkit.TopicRequest) {
				t.Helper()
				r := d.TopicOn(t, t.Context(), surface, req, bot)
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
			}
			for _, req := range []testkit.TopicRequest{
				testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicSemanticKeyA, testkit.TopicKeyChangeAliases[1]),
				testkit.TopicAliasReq(testkit.TopicOpAliasRemove, testkit.TopicSemanticKeyA, testkit.TopicKeyChangeAliases[0]),
				testkit.TopicMergeReq(testkit.TopicSemanticKeyA, testkit.TopicSemanticKeyB),
				topicAddReq(incoming, testkit.TopicSemanticMeaning),
			} {
				call(req)
			}
			testkit.WaitTopicEmbedded(t, d.StateDir)
			req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(incoming), Text: testkit.TopicTextArg(testkit.TopicSemanticMeaning), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}
			old := teSearch(t, d.Serve, req, bot)
			call(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, incoming, testkit.TopicKeyChangeAliases[2]))
			before := testkit.TopicEmbeddingCounts(t, d.StateDir)
			if before.AwaitingReembed != 1 {
				t.Fatalf("incoming key change not awaiting %+v", before)
			}
			// This one-input batch leaves room for key-change work, proving suspension
			// from observable searchability rather than merely an idle worker.
			call(topicAddReq(room, testkit.TopicAddValueThird))
			testkit.WaitTopicEmbedded(t, d.StateDir)
			after := testkit.TopicEmbeddingCounts(t, d.StateDir)
			if after.AwaitingReembed != before.AwaitingReembed {
				t.Fatalf("key-change work ran before flip %+v -> %+v", before, after)
			}
			latest := teSearch(t, d.Serve, req, bot)
			if !reflect.DeepEqual(old.Search, latest.Search) {
				t.Fatal("incoming awaiting vector changed before flip")
			}
			call(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicSemanticKeyA, testkit.TopicAliasWombat))
			// Hold a real backend batch after flip to keep the phase observable. The
			// first successful call drains incoming key changes; the next is backlog.
			d.Stop(t)
			u.pause = testkit.NewTopicEmbedPause(t)
			d.SetEnv(t, u.pause.Env...)
			tuNewGateLog(t, u)
			d.Start(t)
			tuWaitFlip(t, u)
			if err := os.WriteFile(u.gate, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			testkit.WaitTopicEmbeddingState(t, d.StateDir, "key-change test reaches Topic phase", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseReembed })
			u.pause.Wait(t)
			call(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicSemanticKeyA, testkit.TopicAliasPlatypus))
			call(testkit.TopicMergeReq(testkit.TopicSemanticKeyA, room))
			u.pause.Release(t)
			testkit.WaitTopicEmbeddingState(t, d.StateDir, "key-change phase ends", func(s store.TopicEmbeddingState) bool { return s.Phase == store.TopicPhaseSteady })
			testkit.WaitTopicEmbedded(t, d.StateDir)
			testkit.WaitTopicAwaitingDrained(t, d.Serve, bot)
			for _, tc := range []struct {
				keys, values []string
				query        string
			}{
				{[]string{testkit.TopicSemanticKeyA, testkit.TopicKeyChangeAliases[1], testkit.TopicSemanticKeyB, testkit.TopicAliasWombat, testkit.TopicAliasPlatypus, room}, append(append(slices.Clone(u.values), testkit.TopicSemanticNeither), testkit.TopicAddValueThird), testkit.TopicAliasPlatypus},
				{[]string{incoming, testkit.TopicKeyChangeAliases[2]}, []string{testkit.TopicSemanticMeaning}, testkit.TopicKeyChangeAliases[2]},
			} {
				a, b := testkit.TopicScoreTwin(t, d.Serve, d.Admin(), testkit.RosterBotFresh.Poster, tc.keys, tc.values, tc.query)
				if !reflect.DeepEqual(a, b) {
					t.Fatalf("post-flip current-key scores differ %v / %v", a, b)
				}
			}
		})
	}
}
