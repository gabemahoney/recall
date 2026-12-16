package acceptance

// Scope: durable model recording at startup, one-shot non-reconciliation,
// and every Topic operation under a full embedder outage and recovery,
// or a resident serve that resolved no embedder on first run and restart.
// Upgrade/resume/flip/cancel keep Topic calls available and rank only the
// current model, outside message upgrade accounting.
// The shared process launchers record and validate every Topic transaction.

import (
	"bytes"
	"context"
	"fmt"
	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/upgrade"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicsEmbedding_FirstRunRestartAndOneShotCLI(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	callLog := filepath.Join(t.TempDir(), fake.EnvFakeCallLogFile)
	d.SetEnv(t, fake.EnvFakeCallLogFile+"="+callLog)
	before, _ := os.ReadFile(callLog)
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("fresh state already has Topic model %q", model)
	}
	// Exercise a real write and read without serve. Neither may reconcile.
	ctx := t.Context()
	bot := kvBot(d)
	key := testkit.TopicStoreKeys[0].Written
	result, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(key, testkit.TopicAddValueFirst), bot)
	if err != nil {
		t.Fatal(err)
	}
	requireCanonical(t, "one-shot add", result, core.TopicAddResult{Outcomes: []string{core.TopicOutcomeStored}})
	if _, err := testkit.RunCLITopic(ctx, d.CLI, testkit.TopicRequest{Op: testkit.TopicOpUsage}, bot); err != nil {
		t.Fatal(err)
	}
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("one-shot CLI recorded Topic model %q", model)
	}
	after, err := os.ReadFile(callLog)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("one-shot CLI embedded a Topic value")
	}
	if counts := testkit.TopicEmbeddingCounts(t, d.StateDir); counts.Pending != testkit.TopicEmbedSingle || counts.Failed != 0 {
		t.Fatalf("standalone CLI counts=%+v", counts)
	}
	d.Start(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	result = teSearch(t, d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(testkit.TopicAddValueFirst), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}, bot)
	tsRequireHits(t, "standalone value drained after serve starts", result, true, kvHits(key, testkit.TopicAddValueFirst))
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

// Worker-produced rankings, including the concept table's semantic-only
// value, agree on both surfaces and for the same document under a new owner.
func TestTopicsEmbedding_DrainSearchAndOwnerScoreEquality(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	bot := kvBot(d)
	other := testkit.CallerUnknownPosterID
	for _, seed := range testkit.TopicSemanticSeeds() {
		req := topicAddReq(seed.Key, testkit.TopicItemStrings(seed.Values)...)
		adds := map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: d.TopicOn(t, t.Context(), testkit.StatusSurfaceCLI, req, bot)}
		req.Owner = testkit.TopicOwnerArg(other)
		adds[testkit.StatusSurfaceMCP] = d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, req, d.Admin())
		if err := testkit.CheckTopicEquivalence(adds); err != nil {
			t.Fatal(err)
		}
		for surface, result := range adds {
			if result.Rejected() {
				t.Fatalf("%s add: %s", surface, result.ErrorText)
			}
		}
	}
	testkit.WaitTopicEmbedded(t, d.StateDir)
	teStatusCounts(t, d, d.Admin(), true, 0, 0, 0)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		r := teSearch(t, d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), bot)
		if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 {
			t.Fatalf("drained search=%+v", r.Search)
		}
		tsRequireHits(t, mode, r, false, append(kvHits(testkit.TopicSemanticKeyA, testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth, testkit.TopicSemanticNeither), kvHits(testkit.TopicSemanticKeyB, testkit.TopicSemanticFirst, testkit.TopicSemanticSecond)...))
	}
	req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeSemantic))
	first := teSearch(t, d.Serve, req, bot)
	req.Owner = testkit.TopicOwnerArg(other)
	second := teSearch(t, d.Serve, req, d.Admin())
	if !reflect.DeepEqual(first.Search.Results, second.Search.Results) {
		t.Fatalf("same keys and values changed scores across owners: %+v / %+v", first.Search.Results, second.Search.Results)
	}
}

// The fake holds an actual embed call while both mutation surfaces return
// and lexical reads answer. Releasing that call makes all values semantic.
func TestTopicsEmbedding_AddReturnsWhileEmbeddingPaused(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	pause := testkit.NewTopicEmbedPause(t)
	d.SetEnv(t, pause.Env...)
	d.Start(t)
	bot := kvBot(d)
	key := testkit.TopicSemanticKeyA
	first := d.TopicOn(t, t.Context(), testkit.StatusSurfaceCLI, topicAddReq(key, testkit.TopicSemanticNeither), bot)
	if first.Rejected() {
		t.Fatal(first.ErrorText)
	}
	testkit.WaitTopicEmbedded(t, d.StateDir)
	adds := map[string]testkit.TopicResult{}
	for i, surface := range pgSurfaces {
		value := []string{testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth}[i]
		adds[surface] = d.TopicOn(t, t.Context(), surface, topicAddReq(key, value), bot)
		if i == 0 {
			pause.Wait(t)
		}
		lex := teSearch(t, d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(value), Mode: testkit.TopicModeArg(core.TopicSearchModeLexical)}, bot)
		tsRequireHits(t, "lexical while embedding held", lex, true, kvHits(key, value))
	}
	if err := testkit.CheckTopicEquivalence(adds); err != nil {
		t.Fatal(err)
	}
	pause.Release(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	r := teSearch(t, d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeSemantic)), bot)
	tsRequireHits(t, "semantic after release", r, false, kvHits(key, testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth, testkit.TopicSemanticNeither))
}

// A whole-input refusal reaches durable failure immediately; served tests
// never wait for the production retry minute (the worker tests own retries).
func TestTopicsEmbedding_RefusedValueStatusAndSearchability(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SetEnv(t, fake.EnvFakeRefuseMarker+"="+fake.EnvFakeRefuseMarker)
	d.Start(t)
	adds := map[string]testkit.TopicResult{}
	for i, surface := range pgSurfaces {
		adds[surface] = d.TopicOn(t, t.Context(), surface, topicAddReq(testkit.TopicAddKeys(len(pgSurfaces))[i], fake.EnvFakeRefuseMarker), kvBot(d))
	}
	if err := testkit.CheckTopicEquivalence(adds); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "refused values failed, never pending", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == int64(len(pgSurfaces)) })
	teStatusCounts(t, d, d.Admin(), true, 0, int64(len(pgSurfaces)), 0)
	teStatusCounts(t, d, kvBot(d), false, 0, 0, int64(len(pgSurfaces)))
	r := teSearch(t, d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeSemantic)), kvBot(d))
	if len(r.Search.Results) != 0 || r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != int64(len(pgSurfaces)) {
		t.Fatalf("failed values searchable or miscounted: %+v", r.Search)
	}
}

// On-start Catch-Up terminates after the real HTTP client isolates an
// off-stored oversized input; the refused value keeps its lexical result.
func TestTopicsEmbedding_HTTPOverLimitSplitsBeforeFailure(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetInputLimit(testkit.TopicWorkerInputLimit)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	testkit.WithActiveModelInDB(t, d.StateDir, tei.ModelID())
	d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
	key := testkit.TopicStoreKeys[0].Written
	values := []string{testkit.TopicAddValueFirst, testkit.TopicWorkerOverLimitLexicalValue, testkit.TopicAddValueSecond}
	teStoreWhileOff(t, d, tei.ModelID(), topicAddReq(key, values...))
	if calls := tei.EmbedRequests(); calls != 0 {
		t.Fatalf("off resident embedded stored values: %d requests", calls)
	}
	d.Start(t)
	testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "HTTP batch mates embedded and oversized input failed", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == testkit.TopicEmbedSingle })
	log := tei.EmbedRequestLog()
	// Model resolution verifies TEI's dimension with one ordinary input;
	// only subsequent requests belong to the queued Topic worker batch.
	if len(log) == 0 || log[0].Inputs != testkit.TopicEmbedSingle || log[0].Truncate != testkit.TEITruncateAbsent || log[0].Status != http.StatusOK {
		t.Fatalf("missing startup dimension probe: %+v", log)
	}
	log = log[1:]
	if len(log) != len(values)+1 || log[0].Inputs != len(values) || log[0].Status != http.StatusUnprocessableEntity {
		t.Fatalf("no refused mixed batch followed by singles: %+v", log)
	}
	refused := 0
	for i, call := range log {
		if call.Truncate != testkit.TEITruncateFalse {
			t.Fatalf("request %d permitted truncation: %+v", i, call)
		}
		if i > 0 && call.Inputs != testkit.TopicEmbedSingle {
			t.Fatalf("split request=%+v", call)
		}
		if i > 0 && call.Status == http.StatusUnprocessableEntity {
			refused++
		}
	}
	if refused != testkit.TopicEmbedSingle {
		t.Fatalf("split refused %d inputs, want only oversized one", refused)
	}
	r := teSingleSearchPage(t, teSearch(t, d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeSemantic)), kvBot(d)))
	tsRequireHits(t, "HTTP ordinary mates only", r, false, kvHits(key, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond))
	if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != testkit.TopicEmbedSingle {
		t.Fatalf("HTTP failed count=%+v", r.Search)
	}
	teStatusCounts(t, d, d.Admin(), true, 0, testkit.TopicEmbedSingle, 0)
	lexical := teSingleSearchPage(t, teSearch(t, d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(core.TopicSearchModeLexical)}, kvBot(d)))
	tsRequireHits(t, "oversized value remains lexical", lexical, true, kvHits(key, testkit.TopicWorkerOverLimitLexicalValue))
	hybrid := teSingleSearchPage(t, teSearch(t, d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeHybrid)), kvBot(d)))
	tsRequireHits(t, "hybrid combines semantic mates and lexical-only failed value", hybrid, false, kvHits(key, values...))
	if hybrid.Search.NotYetSearchable == nil || *hybrid.Search.NotYetSearchable != testkit.TopicEmbedSingle {
		t.Fatalf("hybrid hid its lexical-only failed value count: %+v", hybrid.Search)
	}
	teWaitCatchUpEnded(t, d)
}

// An off resident holds its start-time switch while the next-start config is
// on. One-shot CLI writes then store values without any resident embed worker.
func teStoreWhileOff(t *testing.T, d *testkit.MatrixDeployment, model string, req testkit.TopicRequest) {
	t.Helper()
	testkit.WithSemanticSearchConfig(t, d.StateDir, "off", model)
	d.Start(t)
	testkit.WithSemanticSearchConfig(t, d.StateDir, "on", model)
	r := d.TopicOn(t, t.Context(), testkit.StatusSurfaceCLI, req, kvBot(d))
	want := core.TopicAddResult{Outcomes: make([]string, len(req.Values))}
	for i := range want.Outcomes {
		want.Outcomes[i] = core.TopicOutcomeStored
	}
	requireCanonical(t, "stored during off resident", r, want)
	resident, err := testkit.RunMCPTopic(t.Context(), d.Serve, tsInMode(testkit.TopicSemanticQuery, nil), kvBot(d))
	if err != nil || !resident.Rejected() || resident.ErrorText != core.TopicTextSemanticSearchOff {
		t.Fatalf("resident did not remain off: %+v, %v", resident, err)
	}
	if counts := testkit.TopicEmbeddingCounts(t, d.StateDir); counts.Pending != int64(len(req.Values)) || counts.Failed != 0 {
		t.Fatalf("off-stored backlog = %+v; want %d pending", counts, len(req.Values))
	}
	d.Stop(t)
}

func teWaitCatchUpEnded(t *testing.T, d *testkit.MatrixDeployment) {
	t.Helper()
	testkit.WaitTopicCondition(t, "Catch-Up finishes after worker outcomes", func() (bool, string) {
		r := readScopedOnce(t, t.Context(), d, scopedCaller{caller: d.Admin()})
		if sign := statusesSign(r.statuses); sign != "" {
			return false, sign
		}
		for _, st := range r.statuses {
			if st.CatchUp != nil {
				return false, fmt.Sprintf("Catch-Up=%+v", st.CatchUp)
			}
		}
		if err := testkit.CheckStatusEquivalence(r.statuses); err != nil {
			t.Fatal(err)
		}
		teAssertCatchUpStatus(t, r, nil, false)
		return true, ""
	})
}

func teAssertCatchUpStatus(t *testing.T, r scopedRead, want *availability.CatchUpProgress, down bool) {
	t.Helper()
	keys := testkit.StatusTopLevelKeysAdminTopics
	if down {
		keys = testkit.StatusKeysWith(keys, testkit.StatusFieldQueryModesServed)
	}
	if want != nil {
		keys = testkit.StatusKeysWith(keys, testkit.StatusFieldCatchUp)
	}
	for surface, st := range r.statuses {
		assertJSONKeys(t, surface, r.raw[surface], "", keys)
		if want != nil {
			assertJSONKeys(t, surface, r.raw[surface], testkit.StatusFieldCatchUp, testkit.CatchUpProgressKeys)
		}
		if !reflect.DeepEqual(st.CatchUp, want) {
			t.Fatalf("%s Catch-Up=%+v; want %+v", surface, st.CatchUp, want)
		}
		query, ingest := availability.PathStatus{State: availability.StateOperational}, availability.PathStatus{State: availability.StateOperational}
		if down {
			query = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown}
			ingest = query
		}
		if st.Query != query || st.Ingest != ingest {
			t.Fatalf("%s paths: query=%+v ingest=%+v; want %+v / %+v", surface, st.Query, st.Ingest, query, ingest)
		}
	}
}

// teSearch always checks the complete response, including exact scores and
// not-yet-searchable counts, through the shared two-surface runners.
func teSearch(t *testing.T, srv *testkit.ServeHarness, req testkit.TopicRequest, caller testkit.SurfaceCaller) testkit.TopicResult {
	t.Helper()
	pair, err := testkit.RunTopic(t.Context(), srv, req, caller)
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckTopicEquivalence(pair); err != nil {
		t.Fatal(err)
	}
	r := pair[testkit.StatusSurfaceCLI]
	if r.Rejected() || r.Search == nil {
		t.Fatalf("search did not answer: %s", r.ErrorText)
	}
	return r
}

// teSingleSearchPage requires the small Catch-Up fixtures to be complete.
func teSingleSearchPage(t *testing.T, r testkit.TopicResult) testkit.TopicResult {
	t.Helper()
	if r.NextCursor() != "" {
		t.Fatal("small embedding fixture unexpectedly needs another search page")
	}
	return r
}

func teStatusCounts(t *testing.T, d *testkit.MatrixDeployment, caller testkit.SurfaceCaller, admin bool, pending, failed, notYet int64) {
	t.Helper()
	pair, err := statusUntilProbesAnswer(t, t.Context(), d.Serve, caller, func(st availability.Status) string {
		if st.Topics == nil {
			return "no Topic block"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckStatusEquivalence(pair); err != nil {
		t.Fatal(err)
	}
	for surface, status := range pair {
		if admin {
			a := status.Topics.Admin
			if a == nil || status.Topics.Owner != nil || a.Pending != pending || a.Failed != failed {
				t.Fatalf("%s admin Topic counts=%+v", surface, a)
			}
		} else if o := status.Topics.Owner; o == nil || status.Topics.Admin != nil || o.NotYetSearchable != notYet {
			t.Fatalf("%s owner Topic counts=%+v", surface, o)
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
	key := testkit.TopicSemanticKeyA
	teStoreWhileOff(t, d, tei.ModelID(), topicAddReq(key, testkit.TopicSemanticQuery))
	// An embed-only outage holds the durable backlog without changing health
	// status. Keep that same owner and value through both operation scripts.
	tei.SetEmbedOutage(true)
	d.Start(t)
	if testkit.TopicCurrentModel(t, d.StateDir) != tei.ModelID() {
		t.Fatal("serve did not record its resolved model")
	}
	var baseline []string
	run := func(label string, down bool) {
		t.Helper()
		tei.SetHealthy(!down)
		if down {
			tei.SetEmbedOutage(true)
		}
		var transcript []string
		for _, surface := range pgSurfaces {
			for i, req := range testkit.TopicLoggingSuccessScript(testkit.TopicSearchWordA, true) {
				t.Run(fmt.Sprintf("%s/%s/%02d_%s", label, surface, i, req.Op), func(t *testing.T) {
					r := d.TopicOn(t, t.Context(), surface, req, d.Admin())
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
	teStatusCounts(t, d, d.Admin(), true, testkit.TopicEmbedSingle, 0, 0)
	teAssertCatchUpStatus(t, readScoped(t, t.Context(), d, scopedCaller{caller: d.Admin()}),
		&availability.CatchUpProgress{InProgress: true, Total: testkit.TopicEmbedSingle}, false)
	run("down", true)
	teAssertCatchUpStatus(t, readScoped(t, t.Context(), d, scopedCaller{caller: d.Admin()}), nil, true)
	// A lexical match exists, proving hybrid cannot silently fall back.
	ctx := t.Context()
	if counts := testkit.TopicEmbeddingCounts(t, d.StateDir); counts.Pending != testkit.TopicEmbedSingle || counts.Failed != 0 {
		t.Fatalf("outage changed pending to failed: %+v", counts)
	}
	tg := matrixTopicTarget(d)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		tg.refusal(t, ctx, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d), core.TopicTextEmbedderUnavailable)
	}
	tsRequireHits(t, "lexical survives", teSingleSearchPage(t, tsSearch(t, ctx, tg, tsLexical(testkit.TopicSemanticQuery), kvBot(d))), false, []testkit.TopicSearchHit{{DisplayKey: key, Value: testkit.TopicSemanticQuery}})
	tei.SetHealthy(true)
	tei.SetEmbedOutage(false)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	if got := testkit.TopicVectorCount(t, d.StateDir, tei.ModelID()); got != testkit.TopicEmbedSingle {
		t.Fatalf("recovered worker vectors=%d; want %d", got, testkit.TopicEmbedSingle)
	}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		p := teSingleSearchPage(t, tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), kvBot(d)))
		tsRequireHits(t, mode+" recovers off-stored value", p, false, kvHits(key, testkit.TopicSemanticQuery))
		if p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != 0 {
			t.Fatal("recovery did not drain pending values without restart")
		}
	}
	teWaitCatchUpEnded(t, d)
}

// A one-shot-only state has never run startup reconciliation.
func TestTopicsEmbedding_OneShotWithoutModelNeverReconciles(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	ctx := t.Context()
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
				r := d.TopicOn(t, t.Context(), surface, req, d.Admin())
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
	ctx := t.Context()
	key := testkit.TopicSemanticKeyA
	r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(key, testkit.TopicSemanticQuery), kvBot(d))
	if r.Rejected() || r.Add == nil {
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
			ctx := t.Context()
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
			d.SetEnv(t, fake.EnvFakeRefuseMarker+"="+fake.EnvFakeRefuseMarker)
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			ct, err := testkit.NewFakeConceptTable()
			if err != nil {
				t.Fatal(err)
			}
			testkit.SeedUpgradeCorpus(t, d.StateDir, ct, a, buildDurableProgressCorpus(upgrade.DefaultBatchSize+testkit.TopicEmbedMixedBatch))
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
			// Old values are made by A's resident worker; a refusal creates
			// the failed backlog member without a production backoff wait.
			old := d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyA, testkit.TopicSemanticBoth, fake.EnvFakeRefuseMarker), kvBot(d))
			if old.Rejected() {
				t.Fatal(old.ErrorText)
			}
			testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "A embeds ordinary value and fails refused value", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == testkit.TopicEmbedSingle })
			d.Stop(t)
			total := testkit.TopicUpgradeMessageCount(t, d.StateDir)
			pending := d.TopicOn(t, t.Context(), testkit.StatusSurfaceCLI, topicAddReq(testkit.TopicSemanticKeyA, testkit.TopicSemanticNeither), kvBot(d))
			if pending.Rejected() {
				t.Fatal(pending.ErrorText)
			}
			gate := filepath.Join(t.TempDir(), "flip.gate")
			gateLog, callLog := embedGateLogPath(t), filepath.Join(t.TempDir(), fake.EnvFakeCallLogFile)
			pause := testkit.NewTopicEmbedPause(t)
			d.SetEnv(t, upgrade.PauseBeforeFlipEnvVar+"="+gate, embedgate.EnvLog+"="+gateLog, fake.EnvFakeCallLogFile+"="+callLog, fake.EnvFakeSlowMs+"="+fmt.Sprint(testkit.TopicServedEmbedDelay.Milliseconds()))
			d.SetEnv(t, pause.Env...)
			// Count the existing recorder's owner-selection observations. The
			// fake pause then lets a newly added value join the Topic stream
			// while message embedding is still in flight, without a new seam.
			txPath := ""
			for _, entry := range d.CLI.Env {
				if path, ok := strings.CutPrefix(entry, store.TopicTxLogEnvVar+"="); ok {
					txPath = path
				}
			}
			if txPath == "" {
				t.Fatal("deployment has no Topic transaction recorder")
			}
			selections := func() int {
				recs, err := testkit.ReadTopicTxLog(txPath)
				if err != nil {
					t.Fatal(err)
				}
				n := 0
				for _, rec := range recs {
					if rec.Kind == store.TopicTxWorkerSelection {
						n++
					}
				}
				return n
			}
			beforeSelections := selections()
			setModel(b, testkit.UpgradeFakeSeedBeta)
			d.Start(t)
			held := testkit.WaitTopicEmbeddingState(t, d.StateDir, "incoming Topic model", func(v store.TopicEmbeddingState) bool {
				return v.Phase == store.TopicPhaseMessageUpgrade && v.CurrentModel == b
			})
			if !slices.Equal(held.ModelList, []string{a}) || held.UpgradeStartNumber == nil || held.PhaseNumber != *held.UpgradeStartNumber {
				t.Fatalf("upgrade start=%+v", held)
			}
			pause.Wait(t)
			added := d.TopicOn(t, t.Context(), testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyA, testkit.TopicSemanticMeaning), kvBot(d))
			if added.Rejected() {
				t.Fatal(added.ErrorText)
			}
			testkit.WaitTopicCondition(t, "Topic worker ready alongside paused message upgrade", func() (bool, string) {
				rec, err := testkit.ReadGateLogFile(gateLog)
				if err != nil || len(rec.Batches) == 0 {
					return false, fmt.Sprint(err)
				}
				want := testkit.TopicEmbedSingle
				if rec.Batches[0].Kind == embedgate.KindTopicWork {
					want++
				}
				got := selections() - beforeSelections
				return got >= want, fmt.Sprintf("%d selections, need %d", got, want)
			})
			pause.Release(t)
			insp := testkit.OpenStateForInspection(t, d.StateDir)
			testkit.WaitTopicCondition(t, "message corpus parked before flip", func() (bool, string) {
				row := testkit.ReadUpgradeStateRow(t, insp.DB())
				return row.InProgress && row.Total == total && row.Done == total, fmt.Sprintf("upgrade=%+v want total=%d", row, total)
			})
			// The flip gate holds message progress, but Topic work keeps running.
			// Drain it before comparing status snapshots from separate calls.
			testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "B embeds new and pre-upgrade pending values only", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == testkit.TopicEmbedSingle })
			wantProgress := availability.UpgradeProgress{InProgress: true, Done: total, Total: total}
			// A real serve's upgrade probe can time out and omit the block
			// even after the durable row is ready. Await the probe's answer
			// before judging the exact message-only progress and reasons.
			statuses, err := statusUntilProbesAnswer(t, t.Context(), d.Serve, d.Admin(), func(st availability.Status) string {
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
						result := d.TopicOn(t, t.Context(), surface, req, d.Admin())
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
				pair, err := testkit.RunTopic(t.Context(), d.Serve, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), d.Caller(testkit.RosterBotFresh))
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
			_, rec := waitEmbedGateLog(t, d.Serve, gateLog, "Topic and upgrade batches finished before held flip", func(rec testkit.GateRecord) bool {
				message, topic := false, false
				for _, batch := range rec.Batches {
					message = message || batch.Kind == embedgate.KindMessage
					topic = topic || batch.Kind == embedgate.KindTopicWork
				}
				return message && topic && openGateStretches(rec) == 0
			})
			testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
			testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
			interleaved := false
			for _, topic := range rec.Batches {
				if topic.Kind != embedgate.KindTopicWork {
					continue
				}
				before, after := false, false
				for _, message := range rec.Batches {
					if message.Kind == embedgate.KindMessage {
						before = before || message.Seq < topic.Seq
						after = after || message.Seq > topic.Seq
					}
				}
				interleaved = interleaved || (before && after)
			}
			if !interleaved {
				t.Fatalf("Topic work never interleaved with message upgrade batches: %s", embedGateLogSummary(rec))
			}
			t.Logf("upgrade with Topic work gate log: %s", embedGateLogSummary(rec))
			calls, err := os.ReadFile(callLog)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(calls), fake.EnvFakeRefuseMarker) || strings.Contains(string(calls), testkit.TopicSemanticBoth) {
				t.Fatalf("incoming worker attempted old embedded/failed backlog: %q", calls)
			}
			// Querying Topic values cannot change message progress or its reason.
			teStatusCounts(t, d, d.Admin(), true, 0, testkit.TopicEmbedSingle, 0)
			incoming := []testkit.TopicSearchHit{{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticMeaning}, {DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticNeither}}
			oldLexical := testkit.TopicSearchHit{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticBoth}
			search(core.TopicSearchModeSemantic, incoming, testkit.TopicUpgradeNotYetSearchable)
			hybrid := search(core.TopicSearchModeHybrid, append(slices.Clone(incoming), oldLexical), testkit.TopicUpgradeNotYetSearchable)
			statuses, err = statusUntilProbesAnswer(t, t.Context(), d.Serve, d.Admin(), func(st availability.Status) string {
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
					t.Fatalf("%s Topic work changed message upgrade: %+v", surface, st)
				}
			}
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
				// Background passes may already have cleared the note/list by
				// listener readiness. Only A's note and B's obsolete model are
				// permitted while work remains; completion is required below.
				if got.Phase != store.TopicPhaseSteady || got.CurrentModel != a || (got.StaleVectorModel != "" && got.StaleVectorModel != a) || (len(got.ModelList) != 0 && !slices.Equal(got.ModelList, []string{b})) || !reflect.DeepEqual(got.UpgradeStartNumber, held.UpgradeStartNumber) || got.PhaseNumber != held.PhaseNumber {
					t.Fatalf("cancel=%+v", got)
				}
				testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "A resumes normal Topic work after cancel", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == testkit.TopicEmbedSingle })
				testkit.WaitTopicPassesDone(t, d.StateDir)
				if n := testkit.TopicVectorCount(t, d.StateDir, b); n != 0 {
					t.Fatalf("cancel left %d abandoned-model vectors", n)
				}
				if n := testkit.TopicMissingVectorCount(t, d.StateDir); n != 0 {
					t.Fatalf("cancel left %d missing-vector records", n)
				}
				search(core.TopicSearchModeSemantic, append(slices.Clone(incoming), oldLexical), testkit.TopicEmbedSingle)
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

// Serial: the real CLI latency bound and committed-compaction overlap need
// freedom from unrelated acceptance-test load. The embed call stays held
// throughout the read streams; row purge finishes first so FTS statistics are stable.
// t.Setenv shortens only in-process setup; hermetic children keep production spacing.
func TestTopicsEmbedding_CLIReadsDuringVectorReclaim(t *testing.T) {
	t.Setenv(store.TopicBatchSpacingEnvVar, fmt.Sprint(testkit.TopicSetupBatchSpacing.Milliseconds()))
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	hold := testkit.TopicCleanupHoldFile(t)
	pause := testkit.NewTopicEmbedPause(t)
	d.SetEnv(t, append(pause.Env, testkit.TopicCleanupHoldEnv(hold))...)
	tsRecordModel(t, d)
	owner := testkit.RosterBotFresh.Poster
	key := testkit.TopicStoreKeys[0].Written
	values := testkit.TopicSemanticBulkValues(testkit.TopicVectorSpaceCLIReadPopulation)
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: owner, Seeds: []testkit.TopicCoreSeed{{Key: key, Values: values}}})
	testkit.SeedTopicVectorsStateDir(t, d.StateDir, owner, testkit.TopicSemanticEmbedder(t), nil)
	bot := kvBot(d)
	run := func(surface string, req testkit.TopicRequest) testkit.TopicResult {
		ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
		defer cancel()
		return d.TopicOn(t, ctx, surface, req, bot)
	}
	var removed []string
	for i, value := range values {
		if testkit.TopicVectorSpaceRemoveIndex(i) {
			removed = append(removed, string(value))
		}
	}
	// Use the real CLI removal before serve starts, then drain only row work.
	for _, batch := range testkit.TopicValueBatches(testkit.TopicAddBytes(removed...)) {
		result := run(testkit.StatusSurfaceCLI, topicRemoveReq(key, testkit.TopicItemStrings(batch)...))
		if result.Rejected() || result.Remove == nil || len(result.Remove.Outcomes) != len(batch) {
			t.Fatalf("remove: %+v", result)
		}
		for _, outcome := range result.Remove.Outcomes {
			if outcome != core.TopicOutcomeNotStored {
				t.Fatalf("remove outcome=%q", outcome)
			}
		}
	}
	func() {
		s, err := store.Open(d.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		testkit.RecordTopicTx(t, s)
		ctx, cancel := context.WithTimeout(t.Context(), topicStepTimeout)
		defer cancel()
		for {
			work, found, err := s.FindTopicCleanup(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				break
			}
			if _, err := s.RunTopicCleanupBatch(ctx, work); err != nil {
				t.Fatal(err)
			}
		}
	}()
	d.Start(t)
	added := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
	for i, value := range added {
		result := run(testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicSemanticKeyB, value))
		requireAddResult(t, "prime then hold embedding", result, bulkAddWant(testkit.TopicEmbedSingle))
		if i == 0 {
			testkit.WaitTopicEmbedded(t, d.StateDir)
		}
	}
	pause.Wait(t)
	log := testkit.TopicTxLogPath(d.Env)
	if log == "" {
		t.Fatal("missing transaction log")
	}
	type answer struct {
		req          testkit.TopicRequest
		result       testkit.TopicResult
		began, ended time.Time
		err          error
	}
	requests := []testkit.TopicRequest{
		{Op: testkit.TopicOpList},
		{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(strings.Fields(testkit.TopicSemanticMeaning)[0]), Mode: testkit.TopicModeArg(core.TopicSearchModeLexical)},
	}
	// Fast CLI reads can fit wholly between spaced compactions. Start a
	// bounded stream of each operation before releasing reclaim, then judge
	// individual reads against the committed records after joining both streams.
	answers := make(chan []answer, len(requests))
	stop := make(chan struct{})
	ctx := t.Context()
	for _, req := range requests {
		go func() {
			var replies []answer
			defer func() { answers <- replies }()
			for {
				select {
				case <-stop:
					return
				default:
				}
				began := time.Now()
				result, err := testkit.RunCLITopic(ctx, d.CLI, req, bot)
				reply := answer{req: req, result: result, began: began, ended: time.Now(), err: err}
				replies = append(replies, reply)
				if err != nil || result.Rejected() || reply.ended.Sub(began) > testkit.TopicVectorSpaceCLIReadBound {
					return // The parent checks every result after joining.
				}
				records, err := testkit.ReadTopicTxLog(log)
				if err != nil {
					replies[len(replies)-1].err = fmt.Errorf("read compaction records: %w", err)
					return
				}
				for _, record := range records {
					if !record.Committed || record.Kind != store.TopicTxCompaction {
						continue
					}
					for _, candidate := range replies {
						if record.Ended.After(candidate.began) && record.Began.Before(candidate.ended) {
							return // Parent independently checks the committed overlap below.
						}
					}
				}
			}
		}()
	}
	var streams [][]answer
	func() {
		// Even a failed wait joins all CLI children before fixture teardown.
		// Stop admission first; let in-flight bounded reads finish normally.
		defer func() {
			close(stop)
			for range requests {
				streams = append(streams, <-answers)
			}
		}()
		testkit.ReleaseTopicCleanupHold(t, hold)
		testkit.WaitTopicCondition(t, "first vector compaction commits", func() (bool, string) {
			records, err := testkit.ReadTopicTxLog(log)
			if err != nil {
				return false, err.Error()
			}
			for _, record := range records {
				if record.Kind == store.TopicTxCompaction && record.Committed {
					return true, ""
				}
			}
			return false, fmt.Sprintf("%d transaction records", len(records))
		})
		testkit.WaitTopicCleanupDone(t, d.StateDir)
	}()
	records, err := testkit.ReadTopicTxLog(log)
	if err != nil {
		t.Fatal(err)
	}
	var replies []answer
	for _, stream := range streams {
		if len(stream) == 0 {
			t.Fatal("no CLI reads ran during the reclaim window")
		}
		var observed bool
		for _, reply := range stream {
			elapsed := reply.ended.Sub(reply.began)
			if reply.err != nil || reply.result.Rejected() {
				t.Fatalf("CLI %s: err=%v refusal=%q", reply.req.Op, reply.err, reply.result.ErrorText)
			}
			if elapsed > testkit.TopicVectorSpaceCLIReadBound {
				t.Errorf("CLI %s took %v, bound %v", reply.req.Op, elapsed, testkit.TopicVectorSpaceCLIReadBound)
			}
			if len(testkit.TopicPageItems(reply.result)) == 0 && len(testkit.TopicSearchHits(reply.result)) == 0 {
				t.Errorf("CLI %s returned no rows", reply.req.Op)
			}
			overlap := 0
			var maxHold time.Duration
			for _, record := range records {
				if record.Committed && record.Kind == store.TopicTxCompaction && record.Ended.After(reply.began) && record.Began.Before(reply.ended) {
					overlap++
					maxHold = max(maxHold, record.LockHold)
				}
			}
			if overlap > 0 && !observed {
				observed = true
				replies = append(replies, reply)
				t.Logf("CLI %s elapsed=%v overlapping_compactions=%d max_lock_hold=%v attempts=%d", reply.req.Op, elapsed, overlap, maxHold, len(stream))
			}
		}
		if !observed {
			t.Errorf("CLI %s had no committed compaction overlap in %d reads", stream[0].req.Op, len(stream))
		}
	}
	for _, reply := range replies {
		after := run(testkit.StatusSurfaceCLI, reply.req)
		beforeText, _, _, err := testkit.TopicCanonical(reply.result)
		if err != nil {
			t.Fatal(err)
		}
		afterText, _, _, err := testkit.TopicCanonical(after)
		if err != nil {
			t.Fatal(err)
		}
		if beforeText != afterText {
			t.Errorf("CLI %s full response changed after vector reclaim:\nbefore %s\nafter %s", reply.req.Op, beforeText, afterText)
		}
	}
	if err := testkit.CheckTopicChunkBound(testkit.TopicVectorPartitions(t, d.StateDir, owner)); err != nil {
		t.Fatal(err)
	}
	if counts := testkit.TopicEmbeddingCounts(t, d.StateDir); counts.Pending != testkit.TopicEmbedSingle || counts.Failed != 0 {
		t.Fatalf("embedding did not remain held: %+v", counts)
	}
	pause.Release(t)
	testkit.WaitTopicEmbedded(t, d.StateDir)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	testkit.CheckTopicConsistency(t, d.StateDir)
	if missing := testkit.TopicMissingVectorCount(t, d.StateDir); missing != 0 {
		t.Errorf("%d recorded vectors missing after reclaim", missing)
	}
	wantVectors := int64(len(values) - len(removed) + len(added))
	if vectors := testkit.TopicVectorCount(t, d.StateDir, testkit.TopicCurrentModel(t, d.StateDir)); vectors != wantVectors {
		t.Errorf("final vectors=%d, want %d", vectors, wantVectors)
	}
	records, err = testkit.ReadTopicTxLog(log)
	if err != nil {
		t.Fatal(err)
	}
	testkit.CheckTopicTxUntagged(t, records)
	var maxWorkerHold, maxCompactionHold time.Duration
	for _, record := range records {
		if record.Kind == store.TopicTxWorker {
			maxWorkerHold = max(maxWorkerHold, record.LockHold)
		}
		if record.Kind == store.TopicTxCompaction {
			maxCompactionHold = max(maxCompactionHold, record.LockHold)
		}
	}
	t.Logf("max worker hold=%v max compaction hold=%v", maxWorkerHold, maxCompactionHold)
}

// AM-10/11/13 and RS-4: each mutation surface reaches the same final keys,
// with no semantic gap and exact deterministic score twins after catch-up.
func TestTopicsEmbedding_KeyChangesCatchUpAndScoreTwins(t *testing.T) {
	t.Parallel()
	results := map[string]testkit.TopicResult{}
	mutations := make([]map[string]testkit.TopicResult, len(testkit.TopicKeyChangeAliases)+1)
	for i := range mutations {
		mutations[i] = map[string]testkit.TopicResult{}
	}
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
			bot := kvBot(d)
			key, from := testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written
			values := []string{testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth}
			for _, req := range []testkit.TopicRequest{topicAddReq(key, values...), topicAddReq(from, testkit.TopicSemanticNeither)} {
				r := d.TopicOn(t, t.Context(), surface, req, bot)
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
			}
			testkit.WaitTopicEmbedded(t, d.StateDir)
			for i, alias := range testkit.TopicKeyChangeAliases {
				r := d.TopicOn(t, t.Context(), surface, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, alias), bot)
				mutations[i][surface] = r
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
				testkit.WaitTopicAwaitingDrained(t, d.Serve, bot)
				a, b := testkit.TopicScoreTwin(t, d.Serve, d.Admin(), testkit.RosterBotFresh.Poster, append([]string{key}, testkit.TopicKeyChangeAliases[:slices.Index(testkit.TopicKeyChangeAliases, alias)+1]...), values, alias)
				if !reflect.DeepEqual(a, b) {
					t.Fatalf("alias scores differ: %v / %v", a, b)
				}
			}
			r := d.TopicOn(t, t.Context(), surface, testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, testkit.TopicKeyChangeAliases[0]), bot)
			mutations[len(mutations)-1][surface] = r
			if r.Rejected() {
				t.Fatal(r.ErrorText)
			}
			results[surface] = d.TopicOn(t, t.Context(), surface, testkit.TopicMergeReq(key, from), bot)
			if results[surface].Rejected() {
				t.Fatal(results[surface].ErrorText)
			}
			// Immediate reads retain every original vector, regardless of which
			// replacement batch has already committed between the two surface reads.
			req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(from), Text: testkit.TopicTextArg(from), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}
			pair, err := testkit.RunTopic(t.Context(), d.Serve, req, bot)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range pair {
				tsRequireHits(t, "merge has no semantic gap", r, true, kvHits(key, append(slices.Clone(values), testkit.TopicSemanticNeither)...))
				if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 {
					t.Fatalf("merge visibility %+v", r.Search)
				}
			}
			testkit.WaitTopicAwaitingDrained(t, d.Serve, bot)
			keys := append(append([]string{key}, testkit.TopicKeyChangeAliases[1:]...), from)
			values = append(values, testkit.TopicSemanticNeither)
			for _, query := range []string{key, from, testkit.TopicKeyChangeAliases[2]} {
				a, b := testkit.TopicScoreTwin(t, d.Serve, d.Admin(), testkit.RosterBotFresh.Poster, keys, values, query)
				if !reflect.DeepEqual(a, b) {
					t.Fatalf("merged score twins differ %v / %v", a, b)
				}
			}
		})
	}
	for _, pair := range mutations {
		if err := testkit.CheckTopicEquivalence(pair); err != nil {
			t.Fatal(err)
		}
	}
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Fatal(err)
	}
}

// A refused alias changes only failure status: the current vector stays
// searchable, with zero not-yet-searchable and no real retry wait.
func TestTopicsEmbedding_RefusedKeyChangeKeepsOldSearch(t *testing.T) {
	t.Parallel()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			d.SetEnv(t, fake.EnvFakeRefuseMarker+"="+fake.EnvFakeRefuseMarker)
			d.Start(t)
			bot := kvBot(d)
			key := testkit.TopicStoreKeys[0].Written
			value := testkit.TopicSemanticMeaning
			r := d.TopicOn(t, t.Context(), surface, topicAddReq(key, value), bot)
			if r.Rejected() {
				t.Fatal(r.ErrorText)
			}
			testkit.WaitTopicEmbedded(t, d.StateDir)
			req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(value), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic)}
			before := teSearch(t, d.Serve, req, bot)
			r = d.TopicOn(t, t.Context(), surface, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, testkit.TopicKeyChangeRefusedAlias), bot)
			if r.Rejected() {
				t.Fatal(r.ErrorText)
			}
			testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "refused key change failed with old vector", func(s store.TopicAdminStatus) bool { return s.Failed == 1 && s.Pending == 0 && s.AwaitingReembed == 0 })
			after := teSearch(t, d.Serve, req, bot)
			if !reflect.DeepEqual(before.Search, after.Search) {
				t.Fatalf("refusal changed old search %+v / %+v", before.Search, after.Search)
			}
			teStatusCounts(t, d, d.Admin(), true, 0, 1, 0)
			teStatusCounts(t, d, bot, false, 0, 0, 0)
		})
	}
}

// EA-10/SP-7: writes succeed during a full fake TEI outage; caller status
// scopes awaiting counts, then the same resident serve catches up automatically.
func TestTopicsEmbedding_KeyChangesDuringOutageRecover(t *testing.T) {
	t.Parallel()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			tei := testkit.StartFakeTEIServer(t)
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			testkit.WithConfigModel(t, d.StateDir, tei.ModelID())
			testkit.WithActiveModelInDB(t, d.StateDir, tei.ModelID())
			d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
			d.Start(t)
			bot := kvBot(d)
			keys := testkit.TopicAddKeys(testkit.TopicEmbedSmallPopulation)
			values := []string{testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth, testkit.TopicSemanticNeither, testkit.TopicAddValueFirst}
			for i, value := range values {
				r := d.TopicOn(t, t.Context(), surface, topicAddReq(keys[i], value), bot)
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
			}
			testkit.WaitTopicEmbedded(t, d.StateDir)
			tei.SetHealthy(false)
			tei.SetEmbedOutage(true)
			for _, req := range []testkit.TopicRequest{testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[0], testkit.TopicKeyChangeAliases[0]), testkit.TopicMergeReq(keys[0], keys[1]), testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[2], testkit.TopicKeyChangeAliases[1]), testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[3], testkit.TopicKeyChangeAliases[2])} {
				r := d.TopicOn(t, t.Context(), surface, req, bot)
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
			}
			for _, entry := range []testkit.CallerRosterEntry{testkit.RosterAdmin, testkit.RosterBotFresh, testkit.RosterGrantStale} {
				caller := d.Caller(entry)
				pair, err := statusUntilProbesAnswer(t, t.Context(), d.Serve, caller, func(s availability.Status) string {
					if s.Topics == nil {
						return "missing Topic block"
					}
					return ""
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckStatusEquivalence(pair); err != nil {
					t.Fatal(err)
				}
				if own := pair[testkit.StatusSurfaceCLI].Topics.Owner; own != nil {
					table, err := testkit.RunCLIStatusOutputCaller(t.Context(), d.Serve, false, caller)
					if err != nil {
						t.Fatal(err)
					}
					line := fmt.Sprintf(testkit.StatusTableTopicsOwnerFormat, own.TopicsUsed, own.ValuesUsed, own.BytesUsed, own.NotYetSearchable, own.AwaitingReembed)
					if countLines(string(table), line) != 1 {
						t.Fatal("owner awaiting table disagrees with JSON")
					}
				}
				for _, st := range pair {
					if entry.Name == testkit.RosterAdmin.Name {
						if st.Topics.Admin == nil || st.Topics.Admin.AwaitingReembed != int64(len(values)) {
							t.Fatalf("admin awaiting %+v", st.Topics)
						}
					} else {
						want := int64(0)
						if entry.Name == testkit.RosterBotFresh.Name {
							want = int64(len(values))
						}
						if st.Topics.Owner == nil || st.Topics.Owner.AwaitingReembed != want || st.Topics.Owner.NotYetSearchable != 0 {
							t.Fatalf("owner awaiting %+v", st.Topics)
						}
					}
				}
			}
			// Removed and deleted values cannot be resurrected by catch-up.
			for _, req := range []testkit.TopicRequest{topicRemoveReq(keys[2], values[2]), topicDeleteReq(keys[3])} {
				r := d.TopicOn(t, t.Context(), surface, req, bot)
				if r.Rejected() {
					t.Fatal(r.ErrorText)
				}
			}
			tei.SetHealthy(true)
			tei.SetEmbedOutage(false)
			testkit.WaitTopicAwaitingDrained(t, d.Serve, bot)
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid, core.TopicSearchModeLexical} {
				r := teSearch(t, d.Serve, testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(testkit.TopicSemanticQuery), Mode: testkit.TopicModeArg(mode)}, bot)
				for _, h := range r.Search.Results {
					if h.Value == values[2] || h.Value == values[3] {
						t.Fatal("removed/deleted value resurrected")
					}
				}
			}
			for _, key := range keys[2:4] {
				r := d.TopicOn(t, t.Context(), surface, kvGetReq(key), bot)
				if r.Get == nil || r.Get.Found {
					t.Fatal("removed/deleted Topic reappeared in get")
				}
			}
			list := d.TopicOn(t, t.Context(), surface, testkit.TopicRequest{Op: testkit.TopicOpList}, bot)
			if list.List == nil || len(list.List.Results) != 1 {
				t.Fatalf("deleted Topics in list %+v", list.List)
			}
			a, b := testkit.TopicScoreTwin(t, d.Serve, d.Admin(), testkit.RosterBotFresh.Poster, []string{keys[0], testkit.TopicKeyChangeAliases[0], keys[1]}, values[:2], testkit.TopicKeyChangeAliases[0])
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("outage recovery score twin %v / %v", a, b)
			}
		})
	}
}
