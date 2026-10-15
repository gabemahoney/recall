package acceptance

// Scope: durable model recording at startup, one-shot non-reconciliation,
// and every Topic operation under a full embedder outage and recovery,
// or a resident serve that resolved no embedder on first run and restart.
// Upgrade/resume/flip/cancel keep Topic calls available and rank only the
// current model, outside message upgrade accounting.
// The shared process launchers record and validate every Topic transaction.

import (
	"fmt"
	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/upgrade"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicsEmbedding_FirstRunRestartAndOneShotCLI(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("fresh state already has Topic model %q", model)
	}
	// Exercise a real write and read without serve. Neither may reconcile.
	ctx := topicStepCtx(t)
	bot := kvBot(d)
	key := testkit.TopicStoreKeys[0].Written
	result, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(key, testkit.TopicAddValueFirst), bot)
	if err != nil {
		t.Fatal(err)
	}
	requireCanonical(t, "one-shot add", result, core.TopicAddResult{Created: true, Outcomes: []string{core.TopicOutcomeAdded}})
	if _, err := testkit.RunCLITopic(ctx, d.CLI, testkit.TopicRequest{Op: testkit.TopicOpUsage}, bot); err != nil {
		t.Fatal(err)
	}
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("one-shot CLI recorded Topic model %q", model)
	}
	dir := t.TempDir()
	for _, name := range []string{"first run", "normal restart"} {
		srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		testkit.WaitTopicCondition(t, name+" records active Topic model", func() (bool, string) {
			model := testkit.TopicCurrentModel(t, dir)
			return model == fake.ModelID, model
		})
		// Compare with the routed service model, not only the fake's configured id.
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		active, ok := testkit.ReadActiveModelIDFromDB(t, s)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if !ok || testkit.TopicCurrentModel(t, dir) != active {
			t.Fatal("Topic model differs from routed active model")
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Every non-embedding operation runs a real mutation/read script on each
// surface. Reusing the emptied owner makes the up/down transcripts exact.
func TestTopicsEmbedding_AllOperationsDuringOutageAndRecovery(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	testkit.WithConfigModel(t, d.StateDir, tei.ModelID())
	testkit.WithActiveModelInDB(t, d.StateDir, tei.ModelID())
	d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
	d.Start(t)
	if testkit.TopicCurrentModel(t, d.StateDir) != tei.ModelID() {
		t.Fatal("serve did not record its resolved model")
	}
	var baseline []string
	run := func(label string, down bool) {
		t.Helper()
		tei.SetHealthy(!down)
		tei.SetEmbedOutage(down)
		var transcript []string
		for _, surface := range pgSurfaces {
			for i, req := range testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true) {
				t.Run(fmt.Sprintf("%s/%s/%02d_%s", label, surface, i, req.Op), func(t *testing.T) {
					r := d.TopicOn(t, topicStepCtx(t), surface, req, d.Admin())
					text, rejected, _, err := testkit.TopicCanonical(r)
					if err != nil || rejected {
						t.Fatalf("non-embedding operation refused: %v %s", err, r.ErrorText)
					}
					transcript = append(transcript, text)
				})
			}
		}
		if baseline == nil {
			baseline = transcript
		} else if !slices.Equal(transcript, baseline) {
			t.Fatal("embedder outage changed a non-embedding operation result")
		}
	}
	run("up", false)
	run("down", true)
	// A lexical match exists, proving hybrid cannot silently fall back.
	ctx := topicStepCtx(t)
	key := testkit.TopicSemanticKeyA
	r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(key, testkit.TopicSemanticQuery), kvBot(d))
	if r.Rejected() || r.Add == nil || !r.Add.Created {
		t.Fatal("outage add failed")
	}
	tg := matrixTopicTarget(d)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		tg.refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d), core.TopicTextEmbedderUnavailable)
	}
	tsRequireHits(t, "lexical survives", tsSearch(t, ctx, tg, tsLexical(testkit.TopicSemanticQuery), kvBot(d)), false, []testkit.TopicSearchHit{{DisplayKey: key, Value: testkit.TopicSemanticQuery}})
	tei.SetHealthy(true)
	tei.SetEmbedOutage(false)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		p := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d))
		if p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != 0 {
			t.Fatal("recovery did not drain pending values without restart")
		}
	}
}

// A one-shot-only state has never run startup reconciliation.
func TestTopicsEmbedding_OneShotWithoutModelNeverReconciles(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	ctx := topicStepCtx(t)
	for i, req := range testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true) {
		t.Run(fmt.Sprintf("%02d_%s", i, req.Op), func(t *testing.T) {
			r := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, req, d.Admin())
			if r.Rejected() {
				t.Fatalf("non-embedding operation refused: %s", r.ErrorText)
			}
		})
	}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		matrixTopicTarget(d).refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d), core.TopicTextEmbedderUnavailable)
	}
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("one-shot CLI reconciled Topic model %q", model)
	}
}

// A valid declared message model permits a degraded first-run start even
// when the fake tier cannot resolve. The real resident process serves every
// nonembedding operation, without reconciling a Topic model on either boot.
func TestTopicsEmbedding_ServeWithoutResolvedEmbedder(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	const declaredModel = testkit.UpgradeFakeModelIDAlpha
	testkit.WithConfigModel(t, d.StateDir, declaredModel)
	testkit.WithActiveModelInDB(t, d.StateDir, "")
	d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierFake, config.FakeConceptTablePathEnvVar+"=")

	checkModels := func() {
		t.Helper()
		s := testkit.OpenStateForInspection(t, d.StateDir)
		active, ok := testkit.ReadActiveModelIDFromDB(t, s)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if !ok || active != declaredModel {
			t.Fatalf("active message model = (%q, %v); want declared (%q, true)", active, ok, declaredModel)
		}
		if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
			t.Fatalf("serve without an embedder reconciled Topic model %q", model)
		}
	}
	d.Start(t)
	if !strings.Contains(d.Serve.Output.String(), "startup routing: first-run initialization") {
		t.Fatal("serve did not take first-run routing with the declared model")
	}
	checkModels()

	script := testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true)
	results := make([]map[string]testkit.TopicResult, len(script))
	for _, surface := range pgSurfaces {
		for i, req := range script {
			t.Run(fmt.Sprintf("%s/%02d_%s", surface, i, req.Op), func(t *testing.T) {
				r := d.TopicOn(t, topicStepCtx(t), surface, req, d.Admin())
				if _, rejected, _, err := testkit.TopicCanonical(r); err != nil || rejected {
					t.Fatalf("nonembedding operation refused: %v %s", err, r.ErrorText)
				}
				if results[i] == nil {
					results[i] = make(map[string]testkit.TopicResult)
				}
				results[i][surface] = r
			})
		}
	}
	for i, pair := range results {
		if err := testkit.CheckTopicEquivalence(pair); err != nil {
			t.Errorf("operation %s: %v", script[i].Op, err)
		}
	}
	// Keep a real lexical match through the restart: neither semantic mode
	// may answer it through a lexical fallback when resolution failed.
	ctx := topicStepCtx(t)
	key := testkit.TopicSemanticKeyA
	r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(key, testkit.TopicSemanticQuery), kvBot(d))
	if r.Rejected() || r.Add == nil || !r.Add.Created {
		t.Fatal("add without an embedder failed")
	}
	for _, boot := range []string{"first run", "normal restart"} {
		t.Run(boot, func(t *testing.T) {
			if boot == "normal restart" {
				d.Stop(t)
				d.Start(t)
				if !strings.Contains(d.Serve.Output.String(), "startup routing: normal") {
					t.Fatal("second boot did not preserve the active message model")
				}
			}
			checkModels()
			tg := matrixTopicTarget(d)
			ctx := topicStepCtx(t)
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				tg.refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d), core.TopicTextEmbedderUnavailable)
			}
			tsRequireHits(t, "lexical match without embedder", tsSearch(t, ctx, tg, tsLexical(testkit.TopicSemanticQuery), kvBot(d)), false,
				[]testkit.TopicSearchHit{{DisplayKey: key, Value: testkit.TopicSemanticQuery}})
			checkModels()
		})
	}
}

// The two routes share a three-value ranking fixture and one short operation
// script per surface; no caller or search-mode Cartesian product is needed.
func TestTopicsEmbedding_UpgradeResumeFlipAndCancel(t *testing.T) {
	t.Parallel()
	for _, cancelUpgrade := range []bool{false, true} {
		name := "resume and flip"
		if cancelUpgrade {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			ct, err := testkit.NewFakeConceptTable()
			if err != nil {
				t.Fatal(err)
			}
			testkit.SeedUpgradeCorpus(t, d.StateDir, ct, a, testkit.DefaultUpgradeCorpusItems())
			setModel := func(model string, seed uint64) {
				testkit.WithConfigModel(t, d.StateDir, model)
				d.SetEnv(t, fake.EnvFakeModelID+"="+model, fake.EnvFakeBasisSeed+"="+fmt.Sprintf("0x%016x", seed))
			}
			setModel(a, testkit.UpgradeFakeSeedAlpha)
			d.Start(t)
			steady := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
			if steady.Phase != store.TopicPhaseSteady || steady.CurrentModel != a {
				t.Fatalf("normal A start=%+v", steady)
			}
			d.Stop(t)
			total := testkit.TopicUpgradeMessageCount(t, d.StateDir)
			testkit.SeedTopicUpgradeRanking(t, d.StateDir, testkit.RosterBotFresh.Poster)
			gate := filepath.Join(t.TempDir(), "flip.gate")
			d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+gate)
			setModel(b, testkit.UpgradeFakeSeedBeta)
			d.Start(t)
			held := testkit.WaitTopicEmbeddingState(t, d.StateDir, "incoming Topic model", func(v store.TopicEmbeddingState) bool {
				return v.Phase == store.TopicPhaseMessageUpgrade && v.CurrentModel == b
			})
			if !slices.Equal(held.ModelList, []string{a}) || held.UpgradeStartNumber == nil || held.PhaseNumber != *held.UpgradeStartNumber {
				t.Fatalf("upgrade start=%+v", held)
			}
			insp := testkit.OpenStateForInspection(t, d.StateDir)
			testkit.WaitTopicCondition(t, "message corpus parked before flip", func() (bool, string) {
				row := testkit.ReadUpgradeStateRow(t, insp.DB())
				return row.InProgress && row.Total == total && row.Done == total, fmt.Sprintf("upgrade=%+v want total=%d", row, total)
			})
			wantProgress := availability.UpgradeProgress{InProgress: true, Done: total, Total: total}
			// A real serve's upgrade probe can time out and omit the block
			// even after the durable row is ready. Await the probe's answer
			// before judging the exact message-only progress and reasons.
			statuses, err := statusUntilProbesAnswer(t, topicStepCtx(t), d.Serve, d.Admin(), func(st availability.Status) string {
				if st.Upgrade == nil {
					return "no upgrade block"
				}
				return ""
			})
			if err != nil {
				t.Fatal(err)
			}
			for surface, st := range statuses {
				if st.Upgrade == nil || *st.Upgrade != wantProgress || st.Query.Reason != availability.FormatUpgradeReason(wantProgress) || st.Ingest.Reason != availability.FormatUpgradeReason(wantProgress) {
					t.Fatalf("%s message-only progress=%+v query=%q ingest=%q", surface, st.Upgrade, st.Query.Reason, st.Ingest.Reason)
				}
			}
			// Every operation runs against the same restored logical state on
			// each surface, so mutable results can be compared exactly.
			operations := func() {
				t.Helper()
				script := testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true)
				pairs := make([]map[string]testkit.TopicResult, len(script))
				for _, surface := range pgSurfaces {
					for i, req := range script {
						result := d.TopicOn(t, topicStepCtx(t), surface, req, d.Admin())
						if result.Rejected() {
							t.Fatalf("%s %s rejected: %s", surface, req.Op, result.ErrorText)
						}
						if pairs[i] == nil {
							pairs[i] = map[string]testkit.TopicResult{}
						}
						pairs[i][surface] = result
					}
				}
				for i, pair := range pairs {
					if err := testkit.CheckTopicEquivalence(pair); err != nil {
						t.Fatalf("%s: %v", script[i].Op, err)
					}
				}
			}
			search := func(mode string, want []testkit.TopicSearchHit, notYet int64) testkit.TopicResult {
				t.Helper()
				pair, err := testkit.RunTopic(topicStepCtx(t), d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), d.Caller(testkit.RosterBotFresh))
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckTopicEquivalence(pair); err != nil {
					t.Fatal(err)
				}
				result := pair[testkit.StatusSurfaceCLI]
				tsRequireHits(t, mode, result, false, want)
				if result.Search == nil || result.Search.NotYetSearchable == nil || *result.Search.NotYetSearchable != notYet {
					t.Fatalf("%s not yet searchable: %+v want %d", mode, result.Search, notYet)
				}
				return result
			}
			testkit.WaitTopicEmbedded(t, d.StateDir)
			incoming := []testkit.TopicSearchHit{{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticMeaning}, {DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticNeither}}
			oldLexical := testkit.TopicSearchHit{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticBoth}
			search(core.TopicSearchModeSemantic, incoming, testkit.TopicUpgradeNotYetSearchable-1)
			hybrid := search(core.TopicSearchModeHybrid, append(slices.Clone(incoming), oldLexical), testkit.TopicUpgradeNotYetSearchable-1)
			// The A-only row has just the lexical leg's first RRF rank.
			for _, hit := range hybrid.Search.Results {
				if hit.Value == oldLexical.Value && hit.Score != 1/float64(testkit.TopicSemanticRRF+1) {
					t.Fatalf("old-model value acquired a semantic rank: %+v", hit)
				}
			}
			operations()
			testkit.Kill(t, d.Serve)
			d.Serve = nil
			if cancelUpgrade {
				setModel(a, testkit.UpgradeFakeSeedAlpha)
			}
			d.Start(t)
			if cancelUpgrade {
				got := testkit.TopicEmbeddingSnapshot(t, d.StateDir)
				if got.Phase != store.TopicPhaseSteady || got.CurrentModel != a || got.StaleVectorModel != a || !slices.Equal(got.ModelList, []string{b}) || !reflect.DeepEqual(got.UpgradeStartNumber, held.UpgradeStartNumber) || got.PhaseNumber != held.PhaseNumber {
					t.Fatalf("cancel=%+v", got)
				}
				testkit.WaitTopicEmbedded(t, d.StateDir)
				search(core.TopicSearchModeSemantic, append(slices.Clone(incoming), oldLexical), 0)
				operations()
				if after := testkit.TopicEmbeddingSnapshot(t, d.StateDir); after.Phase != store.TopicPhaseSteady || after.PhaseNumber != got.PhaseNumber {
					t.Fatalf("cancel created a Topic phase: %+v", after)
				}
			} else {
				if got := testkit.TopicEmbeddingSnapshot(t, d.StateDir); !reflect.DeepEqual(got, held) {
					t.Fatalf("resume changed Topic state: got %+v want %+v", got, held)
				}
				if err := os.WriteFile(gate, nil, 0o600); err != nil {
					t.Fatal(err)
				}
				flipped := testkit.WaitTopicEmbeddingState(t, d.StateDir, "Topic phase after message flip", func(v store.TopicEmbeddingState) bool { return v.Phase == store.TopicPhaseReembed })
				if flipped.CurrentModel != b || flipped.PhaseNumber != *held.UpgradeStartNumber+1 {
					t.Fatalf("flip=%+v", flipped)
				}
				if active, ok := testkit.ReadActiveModelIDFromDB(t, insp); !ok || active != b {
					t.Fatalf("active after flip=(%q,%v)", active, ok)
				}
			}
			if err := insp.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
