package main

// End-to-end CLI tests for `recall query <text>` in semantic mode
// (t3.o7w.cc.6t.k5). Drives Execute in-process against a testkit-loaded
// state directory with the fake backend wired through the harness seam
// — extends the E1/E2 conventions in query_e2e_test.go and
// query_lexical_e2e_test.go.
//
// Pins covered:
//   - Conceptual query with no --mode → exit 0, mode=semantic in JSON,
//     paraphrase target present in top-k per testkit constants, finite
//     scores;
//   - Explicit --mode semantic identical to the default;
//   - Table output agrees with JSON on item identity and order;
//   - Positive filter (--scope) composes with semantic;
//   - Negative filter (--source) → `[]`, exit 0;
//   - The fake-backend injection seam is pinned end-to-end: a config
//     that points at an UNREACHABLE TEI endpoint but selects the fake
//     tier still runs green (proves no hidden real-backend dependency).
//
// Suffix S keeps helpers clear of the E1 (B) and E2 (L) suffixes in the
// same package.

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// loadFakeDrainedForCLI loads the corpus with the fake embedder and
// drains the embed queue to completion so the SQLite embeddings table
// is populated before the CLI opens the store. The CLI opens its own
// *store.Store via QueryStateDir — it does NOT reuse the testkit
// Handle's Store — so the vectors must live in the on-disk DB for the
// semantic KNN to return matches. Every semantic CLI e2e case shares
// this posture; a change (e.g. partial drain) is a one-line edit here.
func loadFakeDrainedForCLI(t *testing.T) *testkit.Handle {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// primeFakeEmbedderEnvM configures the process environment so the CLI
// picks up the deterministic fake embedder rather than the default TEI
// client. Two knobs (Task 2 / t3.o7w.cc.6t.cj):
//
//   - config.EmbedderEnvVar (RECALL_EMBEDDER) → EmbedderTierFake
//     selects the deterministic backend.
//   - config.FakeConceptTablePathEnvVar (RECALL_FAKE_CONCEPT_TABLE) →
//     the JSON path testkit.WriteFakeConceptTableJSON writes for us.
//
// Consolidating the choice in this single helper means a future rename
// of either env-var is a one-line edit. Suffix M matches the
// mode-related tests since query_flags_test.go reaches for it too.
func primeFakeEmbedderEnvM(t *testing.T) {
	t.Helper()
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, testkit.WriteFakeConceptTableJSON(t))
}

// primeUnreachableTEIEndpointS points RECALL_TEI_ENDPOINT at an
// unroutable loopback port so that any accidental fall-through to the
// real TEI backend surfaces as a connect error rather than passing on a
// live TEI process happening to run on 127.0.0.1:8080. Combined with
// primeFakeEmbedderEnvM, this pins "fake tier plus unreachable TEI ==
// still green" — the k5 acceptance criterion for the injection seam.
func primeUnreachableTEIEndpointS(t *testing.T) {
	t.Helper()
	// Port 1 on loopback is a reserved port with no listener under any
	// normal system config; a real dial would fail immediately. If the
	// fake seam is honored, this env var is never consulted for a
	// query.
	t.Setenv(config.TEIEndpointEnvVar, "http://127.0.0.1:1")
}

// paraphraseTargetForS names the corpus item every conceptual query
// below must recall in its top-k. Kept near the helpers so a corpus
// re-slice (paraphrase moved out of scope) fails one place.
const paraphraseTargetForS = testkit.ItemInfraCostAlert

// TestQuerySemanticE2E_DefaultModeJSONReachesTarget pins the sharpest
// Epic acceptance: a conceptual paraphrase query with no --mode returns
// mode=semantic JSON envelopes and the designed paraphrase target lands
// in the top-k. Scores are finite (no NaN/Inf), ordered non-increasing.
func TestQuerySemanticE2E_DefaultModeJSONReachesTarget(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--json",
	)
	if code != 0 {
		t.Fatalf("default-mode semantic query: exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("stdout must be JSON array: %v (%q)", err, stdout)
	}
	if len(envs) == 0 {
		t.Fatalf("no envelopes returned; conceptual paraphrase must recall >=1 item")
	}

	// mode field: every envelope carries "semantic".
	for i, e := range envs {
		mode, ok := e["mode"].(string)
		if !ok || mode != "semantic" {
			t.Fatalf("envelope[%d].mode = %v (%T), want \"semantic\"", i, e["mode"], e["mode"])
		}
	}

	// Score: finite JSON number; non-increasing top-to-bottom.
	prev := math.MaxFloat64
	for i, e := range envs {
		s, ok := e["score"].(float64)
		if !ok {
			t.Fatalf("envelope[%d].score not a JSON number: %v (%T)", i, e["score"], e["score"])
		}
		if math.IsNaN(s) || math.IsInf(s, 0) {
			t.Fatalf("envelope[%d].score = %v (must be finite)", i, s)
		}
		if s > prev {
			t.Fatalf("scores must be non-increasing (higher-is-better ordering): envs[%d]=%v > envs[%d]=%v",
				i, s, i-1, prev)
		}
		prev = s
	}

	// The paraphrase target must appear in the returned top-k.
	wantID := h.Item(paraphraseTargetForS).ID
	found := false
	for _, e := range envs {
		if itemIDFromEnvelopeB(e) == wantID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("paraphrase target item_id=%d (%q) missing from top-%d semantic envelopes",
			wantID, paraphraseTargetForS, len(envs))
	}
}

// TestQuerySemanticE2E_ExplicitModeMatchesDefault pins the SR-5.1
// default: explicit --mode semantic returns an envelope stream
// identical (item identity + order) to the no-mode call. Compared on
// IDs rather than raw strings to survive irrelevant whitespace / float
// formatting drift that would render two runs textually different but
// semantically identical.
func TestQuerySemanticE2E_ExplicitModeMatchesDefault(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	codeD, defOut, defErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryDbCleanup,
		"--json",
	)
	if codeD != 0 {
		t.Fatalf("default run: exit %d. stderr=%q", codeD, defErr)
	}
	codeE, expOut, expErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryDbCleanup,
		"--mode", "semantic",
		"--json",
	)
	if codeE != 0 {
		t.Fatalf("explicit run: exit %d. stderr=%q", codeE, expErr)
	}

	var defEnvs, expEnvs []map[string]any
	if err := json.Unmarshal([]byte(defOut), &defEnvs); err != nil {
		t.Fatalf("default json: %v", err)
	}
	if err := json.Unmarshal([]byte(expOut), &expEnvs); err != nil {
		t.Fatalf("explicit json: %v", err)
	}
	if len(defEnvs) != len(expEnvs) {
		t.Fatalf("default len=%d != explicit len=%d", len(defEnvs), len(expEnvs))
	}
	defIDs := idsFromEnvsB(defEnvs)
	expIDs := idsFromEnvsB(expEnvs)
	for i := range defIDs {
		if defIDs[i] != expIDs[i] {
			t.Fatalf("id order divergence at %d: default=%d explicit=%d",
				i, defIDs[i], expIDs[i])
		}
	}
}

// TestQuerySemanticE2E_TableAgreesWithJSON pins that the human table
// default and --json emit the same items in the same order (SR-5.5: one
// shared result struct across both surfaces). Asserted on structure —
// each JSON item id appears in the table output at a monotonically-
// increasing offset.
func TestQuerySemanticE2E_TableAgreesWithJSON(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	codeJ, jsonOut, jsonErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCredRotation,
		"--mode", "semantic",
		"--json",
	)
	if codeJ != 0 {
		t.Fatalf("json run exit %d. stderr=%q", codeJ, jsonErr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	wantIDs := idsFromEnvsB(envs)
	if len(wantIDs) == 0 {
		t.Fatalf("json returned 0 envelopes; test setup expected paraphrase match")
	}

	codeT, tableOut, tableErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCredRotation,
		"--mode", "semantic",
	)
	if codeT != 0 {
		t.Fatalf("table run exit %d. stderr=%q", codeT, tableErr)
	}
	if !strings.Contains(tableOut, "SCORE") {
		t.Fatalf("semantic table missing SCORE column header:\n%s", tableOut)
	}

	lastPos := -1
	for i, wid := range wantIDs {
		needle := itemIDNeedleB(wid)
		pos := strings.Index(tableOut, needle)
		if pos < 0 {
			t.Fatalf("table missing item id %d (rank %d)\noutput:\n%s", wid, i, tableOut)
		}
		if pos <= lastPos {
			t.Fatalf("table order violation at rank %d for id %d (pos %d ≤ prev %d)\noutput:\n%s",
				i, wid, pos, lastPos, tableOut)
		}
		lastPos = pos
	}
}

// TestQuerySemanticE2E_PositiveScopeFilterComposes pins one positive
// filter composition end-to-end: a --scope narrows the semantic
// candidate pool. The paraphrase target lives in
// ChannelEngInfraEmberwatch; asking for that scope must yield the
// target and must NOT yield the out-of-scope member of the same
// paraphrase cluster.
func TestQuerySemanticE2E_PositiveScopeFilterComposes(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--mode", "semantic",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--json",
	)
	if code != 0 {
		t.Fatalf("semantic + scope: exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	if len(envs) == 0 {
		t.Fatalf("semantic + scope: 0 envelopes; paraphrase target lives in scope")
	}

	got := make(map[int64]struct{}, len(envs))
	for _, e := range envs {
		got[itemIDFromEnvelopeB(e)] = struct{}{}
	}
	// In-scope paraphrase target must appear.
	wantIn := h.Item(paraphraseTargetForS).ID
	if _, ok := got[wantIn]; !ok {
		t.Errorf("semantic + scope: expected in-scope target item_id %d (%q) missing",
			wantIn, paraphraseTargetForS)
	}
	// Out-of-scope member of the same paraphrase cluster must NOT
	// appear — that is what proves the filter composed rather than
	// being ignored.
	outID := h.Item(testkit.ItemLaunchBudgetShock).ID
	if _, present := got[outID]; present {
		t.Errorf("semantic + scope: out-of-scope member item_id %d (%q) must not appear",
			outID, testkit.ItemLaunchBudgetShock)
	}
}

// TestQuerySemanticE2E_NegativeFilterEmptyList pins the "negative
// filter → `[]`, exit 0" contract through the semantic CLI surface. A
// --source value no corpus item carries must yield an empty result set,
// never an error.
func TestQuerySemanticE2E_NegativeFilterEmptyList(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--mode", "semantic",
		"--source", "no-such-source-cli-s",
		"--json",
	)
	if code != 0 {
		t.Fatalf("negative filter must exit 0, got %d. stderr=%q", code, stderr)
	}
	if strings.TrimSpace(stdout) != "[]" {
		t.Fatalf("negative filter must emit `[]`, got %q", stdout)
	}
}

// TestQuerySemanticE2E_FakeSeamHonoredWithUnreachableTEI pins the k5
// injection-seam contract: with the fake tier selected via config, a
// config that ALSO points RECALL_TEI_ENDPOINT at an unreachable host
// runs green. If the CLI silently fell through to the TEI client, the
// dial would fail and the test would flip red. This proves the unit-
// tier CLI e2e suite has no hidden real-backend dependency.
func TestQuerySemanticE2E_FakeSeamHonoredWithUnreachableTEI(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	primeUnreachableTEIEndpointS(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--json",
	)
	if code != 0 {
		t.Fatalf("fake tier + unreachable TEI must exit 0; got %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("stdout must be JSON: %v (%q)", err, stdout)
	}
	if len(envs) == 0 {
		t.Fatalf("fake seam pin: 0 envelopes; expected semantic recall via fake backend")
	}
	// The mode discriminator must be "semantic" — a silent fallback to
	// browse would render mode="browse" while still returning results
	// and pass a lax length-only check.
	for i, e := range envs {
		if mode, _ := e["mode"].(string); mode != "semantic" {
			t.Fatalf("envelope[%d].mode = %q, want \"semantic\" (fake seam must dispatch semantic)",
				i, mode)
		}
	}
}
