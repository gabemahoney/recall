package main

// JSON envelope key/shape pinning (t3.o7w.ad.pz.up). Locks the SR-5.5
// envelope contract so a future refactor that renames / drops / adds a
// field breaks a test rather than silently drifts.
//
// Confirmed against internal/coretype/envelope.go:
//   Envelope: source, scope(omitempty), author(omitempty), text,
//             constituents, timestamp, score, mode, matched_constituents
//   Constituent: item_id, source_ref(omitempty)
//   Browse degeneracies: score==0, mode=="browse",
//                        matched_constituents == constituents.

import (
	"encoding/json"
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// fullEnvelopeKeysB is the exact set of top-level JSON keys expected on
// a browse envelope whose scope AND author are both non-empty (i.e. no
// omitempty elisions apply). Update this AND the source in lockstep.
var fullEnvelopeKeysB = []string{
	"source",
	"scope",
	"author",
	"text",
	"constituents",
	"timestamp",
	"score",
	"mode",
	"matched_constituents",
}

// TestJSONShape_FullEnvelopeKeys_B pins the top-level envelope key set
// for the case where every optional field is populated. All corpus
// items carry both scope and author, so any browse row satisfies the
// preconditions.
func TestJSONShape_FullEnvelopeKeys_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--k", "1",
		"--json",
	)
	if code != 0 {
		t.Fatalf("shape query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	env := envs[0]

	assertKeySetB(t, "envelope", env, fullEnvelopeKeysB)

	// Non-emptiness of the fields we deliberately picked to be present.
	if env["scope"] == "" {
		t.Fatalf("envelope.scope must be non-empty for full-shape assertion")
	}
	if env["author"] == "" {
		t.Fatalf("envelope.author must be non-empty for full-shape assertion")
	}
}

// TestJSONShape_ConstituentKeys_B pins the constituent element key set
// for a row that carries a source_ref (all corpus rows do). Also pins
// the browse degenerate: constituents has exactly one element.
func TestJSONShape_ConstituentKeys_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, _ := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--k", "1",
		"--json",
	)
	if code != 0 {
		t.Fatalf("shape query exit=%d", code)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 1 {
		t.Fatalf("want 1 env")
	}

	cs, ok := envs[0]["constituents"].([]any)
	if !ok {
		t.Fatalf("constituents must be a JSON array")
	}
	if len(cs) != 1 {
		t.Fatalf("browse degenerate: exactly 1 constituent, got %d", len(cs))
	}
	c0, ok := cs[0].(map[string]any)
	if !ok {
		t.Fatalf("constituent[0] must be a JSON object")
	}
	assertKeySetB(t, "constituent[0]", c0, []string{"item_id", "source_ref"})
}

// TestJSONShape_BrowseDegenerateValues_B pins the SR-5.5 degeneracies:
// score is 0, mode is "browse", matched_constituents == constituents.
func TestJSONShape_BrowseDegenerateValues_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, _ := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--k", "1",
		"--json",
	)
	if code != 0 {
		t.Fatalf("shape query exit=%d", code)
	}
	envs := unmarshalQueryPage(t, stdout)
	env := envs[0]

	if score, ok := env["score"].(float64); !ok || score != 0 {
		t.Fatalf("browse score must be JSON number 0, got %v (%T)", env["score"], env["score"])
	}
	if mode, ok := env["mode"].(string); !ok || mode != "browse" {
		t.Fatalf(`browse mode must be "browse", got %v (%T)`, env["mode"], env["mode"])
	}

	cs := env["constituents"]
	mcs := env["matched_constituents"]
	csJSON, _ := json.Marshal(cs)
	mcsJSON, _ := json.Marshal(mcs)
	if string(csJSON) != string(mcsJSON) {
		t.Fatalf("matched_constituents must equal constituents in browse mode\n"+
			"constituents:         %s\nmatched_constituents: %s", csJSON, mcsJSON)
	}
}

// TestJSONShape_EmptyListNeverNull_B pins that an empty result set
// serializes as `[]` not `null` (the shared-slice non-nil invariant on
// the query path is what makes this true; the test is the tripwire).
func TestJSONShape_EmptyListNeverNull_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, _ := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--filter", "no-such-key-for-shape-test=x",
		"--json",
	)
	if code != 0 {
		t.Fatalf("shape empty query exit=%d", code)
	}
	// E5 page shape: the results ARRAY (not the whole document) must
	// still serialize as `[]` on empty — the non-nil slice invariant
	// carries through. The final page also omits the cursor field
	// entirely (design pin).
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 0 {
		t.Fatalf("empty list must have zero results, got %d (%q)", len(envs), stdout)
	}
	if strings.Contains(stdout, "\"cursor\"") {
		t.Fatalf("empty envelope list must omit cursor field: %q", stdout)
	}
	if strings.Contains(stdout, "null") {
		t.Fatalf("empty envelope list must NOT contain `null`: %q", stdout)
	}
}

// TestJSONShape_LexicalTextQueryKeysAndValues_B extends the E1 envelope
// shape pinning for the text-query case (t3.o7w.co.d4.kq). Runs an
// exact-token lexical query and asserts the same top-level key set as
// the browse envelope (SR-5.5: one serialization source), with the
// text-query values populated: mode=="lexical" (as a JSON string) and
// score is a finite JSON number > 0. matched_constituents remains a
// JSON array of the same shape as browse. Constituent key set is
// re-checked so a future refactor that split lexical envelopes into a
// separate shape trips this test rather than silently drifts.
func TestJSONShape_LexicalTextQueryKeysAndValues_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenSolo,
		"--mode", "lexical",
		"--json",
	)
	if code != 0 {
		t.Fatalf("lexical shape query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 1 {
		t.Fatalf("lexical shape: got %d envelopes, want 1 (TokenSolo)", len(envs))
	}
	env := envs[0]

	assertKeySetB(t, "lexical envelope", env, fullEnvelopeKeysB)

	mode, ok := env["mode"].(string)
	if !ok || mode != "lexical" {
		t.Fatalf(`lexical mode must be JSON string "lexical", got %v (%T)`, env["mode"], env["mode"])
	}
	score, ok := env["score"].(float64)
	if !ok {
		t.Fatalf("lexical score must be a JSON number, got %v (%T)", env["score"], env["score"])
	}
	if score <= 0 {
		t.Fatalf("lexical score must be > 0 (higher-is-better, non-degenerate), got %v", score)
	}

	// Constituent shape reaffirmed for text queries: same keys as browse.
	cs, ok := env["constituents"].([]any)
	if !ok {
		t.Fatalf("constituents must be a JSON array")
	}
	if len(cs) != 1 {
		t.Fatalf("lexical envelope: constituents len = %d, want 1 (item-shaped)", len(cs))
	}
	c0, ok := cs[0].(map[string]any)
	if !ok {
		t.Fatalf("constituent[0] must be a JSON object")
	}
	assertKeySetB(t, "lexical constituent[0]", c0, []string{"item_id", "source_ref"})

	// matched_constituents remains a JSON array (SR-5.5; browse and
	// lexical both carry a single-element list at E2).
	mcs, ok := env["matched_constituents"].([]any)
	if !ok {
		t.Fatalf("matched_constituents must be a JSON array")
	}
	if len(mcs) != 1 {
		t.Fatalf("lexical envelope: matched_constituents len = %d, want 1", len(mcs))
	}
}

// TestJSONShape_SemanticTextQueryKeysAndValues_M extends the E1/E2
// envelope shape pinning with the E3 semantic mode value
// (t3.o7w.cc.6t.k5). Runs a conceptual paraphrase query through the
// CLI in semantic mode and asserts the same top-level key set as the
// browse / lexical envelope (SR-5.5: one serialization source), with
// mode=="semantic" (JSON string) and a finite JSON-number score.
// Constituent key set is re-checked so a future split of the semantic
// envelope into a distinct shape trips this test rather than silently
// drifts. matched_constituents remains a JSON array (singleton until
// E7 introduces multi-constituent envelopes).
func TestJSONShape_SemanticTextQueryKeysAndValues_M(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--mode", "semantic",
		"--k", "1",
		"--json",
	)
	if code != 0 {
		t.Fatalf("semantic shape query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 1 {
		t.Fatalf("semantic shape: got %d envelopes, want 1 (--k 1)", len(envs))
	}
	env := envs[0]

	assertKeySetB(t, "semantic envelope", env, fullEnvelopeKeysB)

	mode, ok := env["mode"].(string)
	if !ok || mode != "semantic" {
		t.Fatalf(`semantic mode must be JSON string "semantic", got %v (%T)`, env["mode"], env["mode"])
	}
	score, ok := env["score"].(float64)
	if !ok {
		t.Fatalf("semantic score must be a JSON number, got %v (%T)", env["score"], env["score"])
	}
	// Semantic scores are higher-is-better after the centralized
	// distance→similarity transform. The shape contract is finite
	// (no NaN/Inf); the strict positivity of top-k matches on a real
	// paraphrase query is pinned in the ranking suite
	// (query_semantic_e2e_test.go) rather than here, so this envelope
	// shape test doesn't false-positive on a marginal --k 1 pick.
	if math.IsNaN(score) || math.IsInf(score, 0) {
		t.Fatalf("semantic score must be finite (no NaN/Inf), got %v", score)
	}

	cs, ok := env["constituents"].([]any)
	if !ok {
		t.Fatalf("constituents must be a JSON array")
	}
	if len(cs) != 1 {
		t.Fatalf("semantic envelope: constituents len = %d, want 1 (item-shaped until E7)", len(cs))
	}
	c0, ok := cs[0].(map[string]any)
	if !ok {
		t.Fatalf("constituent[0] must be a JSON object")
	}
	assertKeySetB(t, "semantic constituent[0]", c0, []string{"item_id", "source_ref"})

	mcs, ok := env["matched_constituents"].([]any)
	if !ok {
		t.Fatalf("matched_constituents must be a JSON array")
	}
	if len(mcs) != 1 {
		t.Fatalf("semantic envelope: matched_constituents len = %d, want 1", len(mcs))
	}
}

// TestJSONShape_BrowseCarriesTotalMatching_B pins the b.b81 envelope
// addition: a browse `--json` response carries a top-level total_matching
// key whose value is a JSON number equal to the full matching population
// (here: the count of in-scope corpus items), independent of the page's
// --k. Pre-fix the field did not exist, so a caller could not see the
// magnitude of what the newest-k window truncated.
func TestJSONShape_BrowseCarriesTotalMatching_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	var want float64
	for _, it := range h.Items {
		if it.Scope == testkit.ChannelEngInfraEmberwatch {
			want++
		}
	}
	if want == 0 {
		t.Fatalf("test setup: expected >0 items in scope")
	}

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--k", "1",
		"--json",
	)
	if code != 0 {
		t.Fatalf("browse total query: exit %d. stderr=%q", code, stderr)
	}
	page := unmarshalPageDocB(t, stdout)
	got, ok := page["total_matching"]
	if !ok {
		t.Fatalf("browse JSON must carry total_matching key; page=%v", page)
	}
	num, ok := got.(float64)
	if !ok {
		t.Fatalf("total_matching must be a JSON number, got %v (%T)", got, got)
	}
	if num != want {
		t.Fatalf("total_matching = %v, want %v (in-scope corpus count)", num, want)
	}
}

// TestJSONShape_LexicalOmitsTotalMatching_B pins the omitempty side: a
// ranked-mode (lexical) `--json` response must NOT carry a total_matching
// key — ranking already spans the full filtered population, so there is no
// recency-truncation magnitude to signal, and the nil pointer + omitempty
// elides the field.
func TestJSONShape_LexicalOmitsTotalMatching_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenSolo,
		"--mode", "lexical",
		"--json",
	)
	if code != 0 {
		t.Fatalf("lexical query: exit %d. stderr=%q", code, stderr)
	}
	page := unmarshalPageDocB(t, stdout)
	if _, ok := page["total_matching"]; ok {
		t.Fatalf("ranked (lexical) JSON must omit total_matching (omitempty on nil pointer); page=%v", page)
	}
	// Guard against a whitespace/casing false-negative: the raw bytes
	// must not contain the key at all.
	if strings.Contains(stdout, "total_matching") {
		t.Fatalf("lexical JSON must not contain total_matching anywhere: %q", stdout)
	}
}

// unmarshalPageDocB decodes the full `query --json` document as a generic
// object so a test can assert on the PRESENCE or ABSENCE of top-level page
// keys (total_matching), which the results-only unmarshalQueryPage helper
// hides. Kept local to the JSON-shape file (its scope is envelope/page
// key pinning).
func unmarshalPageDocB(t *testing.T, stdout string) map[string]any {
	t.Helper()
	var page map[string]any
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	return page
}

// assertKeySetB asserts that obj's key set is exactly want, with no
// missing and no extra keys. Sorted diff for stable failure output.
func assertKeySetB(t *testing.T, label string, obj map[string]any, want []string) {
	t.Helper()
	gotKeys := make([]string, 0, len(obj))
	for k := range obj {
		gotKeys = append(gotKeys, k)
	}
	sort.Strings(gotKeys)

	wantSorted := append([]string(nil), want...)
	sort.Strings(wantSorted)

	wantSet := map[string]struct{}{}
	for _, k := range wantSorted {
		wantSet[k] = struct{}{}
	}
	gotSet := map[string]struct{}{}
	for _, k := range gotKeys {
		gotSet[k] = struct{}{}
	}

	var missing, extra []string
	for _, k := range wantSorted {
		if _, ok := gotSet[k]; !ok {
			missing = append(missing, k)
		}
	}
	for _, k := range gotKeys {
		if _, ok := wantSet[k]; !ok {
			extra = append(extra, k)
		}
	}
	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("%s key set mismatch\nwant: %v\ngot:  %v\nmissing: %v\nextra:   %v",
			label, wantSorted, gotKeys, missing, extra)
	}
}
