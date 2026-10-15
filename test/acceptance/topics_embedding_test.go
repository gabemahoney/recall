package acceptance

// Scope: durable model recording at startup, one-shot non-reconciliation,
// and every Topic operation under a full embedder outage and recovery,
// or a resident serve that resolved no embedder on first run and restart.
// The shared process launchers record and validate every Topic transaction.

import (
	"fmt"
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
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		p := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d))
		if p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != 1 {
			t.Fatal("recovery did not answer pending page without restart")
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
