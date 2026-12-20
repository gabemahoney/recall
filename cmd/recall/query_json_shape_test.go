package main

// JSON envelope key/shape pinning. Locks the
// envelope contract so a future refactor that renames / drops / adds a
// field breaks a test rather than silently drifts.
//
// Confirmed against internal/coretype/envelope.go:
//   Envelope: source, scope(omitempty), author(omitempty),
//             posters(omitempty), text, constituents, timestamp, score,
//             mode, matched_constituents
//   Constituent: item_id, source_ref(omitempty), conversation_name/kind(omitempty)
//   HitPoster: poster_id, names_at_ingest, current_name (nullable)
//   Browse degeneracies: score==0, mode=="browse",
//                        matched_constituents == constituents.

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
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

// TestJSONShape_BrowseDegenerateValues_B pins the degeneracies:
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
	// page shape: the results ARRAY (not the whole document) must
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

// TestJSONShape_LexicalTextQueryKeysAndValues_B extends the envelope
// shape pinning for the text-query case. Runs an
// exact-token lexical query and asserts the same top-level key set as
// the browse envelope (one serialization source), with the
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

	// matched_constituents remains a JSON array (browse and
	// lexical both carry a single-element list here).
	mcs, ok := env["matched_constituents"].([]any)
	if !ok {
		t.Fatalf("matched_constituents must be a JSON array")
	}
	if len(mcs) != 1 {
		t.Fatalf("lexical envelope: matched_constituents len = %d, want 1", len(mcs))
	}
}

// TestJSONShape_SemanticTextQueryKeysAndValues_M extends the browse and lexical
// envelope shape pinning with the semantic mode value. Runs a conceptual
// paraphrase query through the
// CLI in semantic mode and asserts the same top-level key set as the
// browse / lexical envelope (one serialization source), with
// mode=="semantic" (JSON string) and a finite JSON-number score.
// Constituent key set is re-checked so a future split of the semantic
// envelope into a distinct shape trips this test rather than silently
// drifts. matched_constituents remains a JSON array (singleton until
// chunking introduces multi-constituent envelopes).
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
		t.Fatalf("semantic envelope: constituents len = %d, want 1 (this fixture has no multi-item chunks)", len(cs))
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

// TestJSONShape_BrowseCarriesTotalMatching_B pins the envelope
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

// # matched_posters shape
//
// `recall query --poster <value> --json` carries a top-level
// matched_posters list: each entry has exactly poster_id, matched_name and
// current_name, with the nullable two serialized as JSON null (present,
// never omitted); a value that matches nobody serializes the list as `[]`,
// never null; without --poster the key is absent from the raw bytes. The
// state directory is a connector deployment over the JSONL main
// fixture (testkit constants name its posters), with visibility disabled
// so the query is served without a caller declaration.

// matchedPosterEntryKeysB is the exact key set of one matched_posters
// entry.
var matchedPosterEntryKeysB = []string{"poster_id", "matched_name", "current_name"}

// loadPosterStateB prepares a connector deployment over the JSONL main
// fixture that `recall query` serves, and returns its state directory.
func loadPosterStateB(t *testing.T) string {
	t.Helper()
	isolateConnectorCLI(t)
	st := testkit.PrepareConnectorInstanceData(t)
	testkit.ConnectorsSingle(st.JSONLPath).Write(t, st.StateDir)
	testkit.VisibilityDisabled().Write(t, st.StateDir)
	return st.StateDir
}

// runQueryJSONB runs `recall --state-dir <dir> query <args...> --json`,
// requiring exit 0, and returns stdout.
func runQueryJSONB(t *testing.T, stateDir string, args ...string) string {
	t.Helper()
	full := append([]string{"--state-dir", stateDir, "query"}, args...)
	code, stdout, stderr := run(t, append(full, "--json")...)
	if code != 0 {
		t.Fatalf("recall %v: exit %d, stderr %q", full, code, stderr)
	}
	return stdout
}

// matchedPostersB returns the page's matched_posters as a JSON array,
// failing when the key is absent or not an array (null included).
func matchedPostersB(t *testing.T, stdout string) []any {
	t.Helper()
	page := unmarshalPageDocB(t, stdout)
	raw, ok := page["matched_posters"]
	if !ok {
		t.Fatalf("--poster JSON must carry matched_posters; page=%s", stdout)
	}
	list, ok := raw.([]any)
	if !ok {
		t.Fatalf("matched_posters must be a JSON array, got %v (%T); page=%s", raw, raw, stdout)
	}
	return list
}

// TestJSONShape_MatchedPostersEntryKeys_B pins the matched_posters entry
// shape: exactly poster_id, matched_name and current_name. A poster-ID
// match of a poster with no current name carries both nullable keys as
// JSON null (present, not omitted); a name match carries both as strings.
func TestJSONShape_MatchedPostersEntryKeys_B(t *testing.T) {
	stateDir := loadPosterStateB(t)

	authorOnly := testkit.JSONLPosterID(testkit.JSONLAuthorOnlyPoster)
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	str := func(s string) *string { return &s }
	cases := []struct {
		name        string
		value       string
		wantID      string
		wantMatched *string // nil: JSON null
		wantCurrent *string // nil: JSON null
	}{
		{name: "ID match, no current name: nulls present", value: authorOnly, wantID: authorOnly},
		{name: "name match with a current name", value: testkit.JSONLHumanAltName, wantID: human,
			wantMatched: str(testkit.JSONLHumanAltName), wantCurrent: str(testkit.JSONLHumanName)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout := runQueryJSONB(t, stateDir, "--poster", tc.value)
			list := matchedPostersB(t, stdout)
			if len(list) != 1 {
				t.Fatalf("matched_posters has %d entries, want 1: %s", len(list), stdout)
			}
			entry, ok := list[0].(map[string]any)
			if !ok {
				t.Fatalf("matched_posters[0] must be a JSON object, got %T", list[0])
			}
			assertKeySetB(t, "matched_posters[0]", entry, matchedPosterEntryKeysB)

			if got, ok := entry["poster_id"].(string); !ok || got != tc.wantID {
				t.Errorf("poster_id = %v (%T), want %q", entry["poster_id"], entry["poster_id"], tc.wantID)
			}
			assertNullableStringB(t, "matched_name", entry["matched_name"], tc.wantMatched)
			assertNullableStringB(t, "current_name", entry["current_name"], tc.wantCurrent)
		})
	}
}

// assertNullableStringB asserts a decoded JSON value is null (want nil)
// or the string *want. The key's presence is the key-set check's job.
func assertNullableStringB(t *testing.T, key string, got any, want *string) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s = %v (%T), want JSON null", key, got, got)
		}
		return
	}
	if s, ok := got.(string); !ok || s != *want {
		t.Errorf("%s = %v (%T), want %q", key, got, got, *want)
	}
}

// TestJSONShape_MatchedPostersEmptyOnNoMatch_B pins that a --poster value
// matching no poster yields an empty page whose matched_posters is the
// empty list `[]` — never null, never absent.
func TestJSONShape_MatchedPostersEmptyOnNoMatch_B(t *testing.T) {
	stateDir := loadPosterStateB(t)

	stdout := runQueryJSONB(t, stateDir, "--poster", testkit.CallerUnknownPosterID)
	if list := matchedPostersB(t, stdout); len(list) != 0 {
		t.Fatalf("no-match matched_posters has %d entries, want 0: %s", len(list), stdout)
	}
	if envs := unmarshalQueryPage(t, stdout); len(envs) != 0 {
		t.Fatalf("no-match page has %d results, want 0: %s", len(envs), stdout)
	}
	// The raw member, not just its decoded value: `[]` byte for byte.
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(stdout), &raw); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	if got := strings.Join(strings.Fields(string(raw["matched_posters"])), ""); got != "[]" {
		t.Fatalf("no-match matched_posters serialized as %q, want []: %q", raw["matched_posters"], stdout)
	}
	if strings.Contains(stdout, "null") {
		t.Fatalf("no-match JSON must not contain null: %q", stdout)
	}
}

// TestJSONShape_MatchedPostersAbsentWhenUnused_B pins without
// --poster the raw JSON bytes carry no matched_posters key, in a legacy
// deployment and in a connector deployment whose store holds posters.
func TestJSONShape_MatchedPostersAbsentWhenUnused_B(t *testing.T) {
	cases := []struct {
		name  string
		state func(t *testing.T) string
	}{
		{name: "legacy corpus", state: func(t *testing.T) string {
			isolate(t)
			return testkit.Load(t).StateDir
		}},
		{name: "connector deployment with posters", state: loadPosterStateB},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout := runQueryJSONB(t, tc.state(t), "--k", "1")
			if envs := unmarshalQueryPage(t, stdout); len(envs) != 1 {
				t.Fatalf("unfiltered browse: got %d results, want 1: %s", len(envs), stdout)
			}
			if strings.Contains(stdout, "matched_posters") {
				t.Fatalf("JSON without --poster must not contain matched_posters: %q", stdout)
			}
		})
	}
}

// # posters on hits shape
//
// Every result envelope whose constituents were posted by a known poster
// carries a `posters` list: each entry has exactly poster_id,
// names_at_ingest and current_name; names_at_ingest is always a JSON
// array (never null) and current_name is JSON null (present, never
// omitted) when the poster has no current name. The field is additive:
// a legacy-corpus envelope (free-form authors, no poster records) keeps
// exactly fullEnvelopeKeysB and its raw bytes carry no `posters` key.
// The connector state is loadPosterStateB's (the JSONL main
// fixture); every channel-one message is a singleton envelope in lexical
// mode, one per poster.

// hitPosterEntryKeysB is the exact key set of one posters entry.
var hitPosterEntryKeysB = []string{"poster_id", "names_at_ingest", "current_name"}

// connectorHitEnvelopeKeysB is the exact top-level key set of a
// connector-item singleton envelope: the full legacy set plus posters.
var connectorHitEnvelopeKeysB = append(append([]string(nil), fullEnvelopeKeysB...), "posters", "conversation_name", "conversation_kind")

// hitPostersB returns env's posters as a JSON array, failing when the
// key is absent or not an array (null included).
func hitPostersB(t *testing.T, label string, env map[string]any) []any {
	t.Helper()
	raw, ok := env["posters"]
	if !ok {
		t.Fatalf("%s: envelope must carry posters: %v", label, env)
	}
	list, ok := raw.([]any)
	if !ok {
		t.Fatalf("%s: posters must be a JSON array, got %v (%T)", label, raw, raw)
	}
	return list
}

// assertHitPosterEntryB asserts one posters entry's exact key set and
// value types: poster_id a string, names_at_ingest an array of strings
// (never null), current_name a string or null. Returns the decoded
// entry.
func assertHitPosterEntryB(t *testing.T, label string, raw any) map[string]any {
	t.Helper()
	entry, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("%s must be a JSON object, got %T", label, raw)
	}
	assertKeySetB(t, label, entry, hitPosterEntryKeysB)
	if _, ok := entry["poster_id"].(string); !ok {
		t.Errorf("%s.poster_id must be a JSON string, got %v (%T)", label, entry["poster_id"], entry["poster_id"])
	}
	names, ok := entry["names_at_ingest"].([]any)
	if !ok {
		t.Fatalf("%s.names_at_ingest must be a JSON array (never null), got %v (%T)",
			label, entry["names_at_ingest"], entry["names_at_ingest"])
	}
	for i, n := range names {
		if _, ok := n.(string); !ok {
			t.Errorf("%s.names_at_ingest[%d] must be a JSON string, got %v (%T)", label, i, n, n)
		}
	}
	switch entry["current_name"].(type) {
	case nil, string:
	default:
		t.Errorf("%s.current_name must be a JSON string or null, got %v (%T)",
			label, entry["current_name"], entry["current_name"])
	}
	return entry
}

// TestJSONShape_HitPostersEntryKeys_B pins the posters shape on every
// connector-item envelope of a lexical query: the envelope key set is
// the full set plus posters, each singleton carries one entry whose
// poster_id is the unchanged author field, and each entry has exactly
// the three keys with the documented types. Two envelopes pin values:
// the author-only poster (no current name) carries current_name as JSON
// null, and the human's alt-named message shows its name at ingest
// beside a different current name.
func TestJSONShape_HitPostersEntryKeys_B(t *testing.T) {
	stateDir := loadPosterStateB(t)

	stdout := runQueryJSONB(t, stateDir, testkit.JSONLTokenChannelOne, "--mode", "lexical")
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) == 0 {
		t.Fatalf("channel-one lexical query returned no results: %s", stdout)
	}

	str := func(s string) *string { return &s }
	want := map[string]struct {
		posterID string
		names    []string
		current  *string // nil: JSON null
	}{
		testkit.JSONLTextAuthorOnly: {
			posterID: testkit.JSONLPosterID(testkit.JSONLAuthorOnlyPoster),
			names:    []string{testkit.JSONLAuthorOnlyNameSeen},
		},
		testkit.JSONLTextHumanMention: {
			posterID: testkit.JSONLPosterID(testkit.JSONLHuman),
			names:    []string{testkit.JSONLHumanAltName},
			current:  str(testkit.JSONLHumanName),
		},
	}
	seen := map[string]bool{}

	for i, env := range envs {
		label := "envelope[" + strconv.Itoa(i) + "]"
		assertKeySetB(t, label, env, connectorHitEnvelopeKeysB)
		if env["conversation_name"] != testkit.JSONLChannelOneName || env["conversation_kind"] != "public_channel" {
			t.Fatalf("%s: conversation snapshot = %v/%v", label, env["conversation_name"], env["conversation_kind"])
		}
		for _, key := range []string{"constituents", "matched_constituents"} {
			entries, ok := env[key].([]any)
			if !ok || len(entries) != 1 {
				t.Fatalf("%s: %s must contain one constituent", label, key)
			}
			c, ok := entries[0].(map[string]any)
			if !ok {
				t.Fatal("constituent is not an object")
			}
			wantKeys := []string{"item_id", "conversation_name", "conversation_kind"}
			if _, present := c["source_ref"]; present {
				wantKeys = append(wantKeys, "source_ref")
			}
			assertKeySetB(t, label+"."+key, c, wantKeys)
			if c["conversation_name"] != env["conversation_name"] || c["conversation_kind"] != env["conversation_kind"] {
				t.Fatalf("%s: singleton snapshot differs in %s", label, key)
			}
		}
		list := hitPostersB(t, label, env)
		if len(list) != 1 {
			t.Fatalf("%s: singleton posters has %d entries, want 1: %v", label, len(list), env)
		}
		entry := assertHitPosterEntryB(t, label+".posters[0]", list[0])
		if author, _ := env["author"].(string); author == "" || entry["poster_id"] != author {
			t.Errorf("%s: posters[0].poster_id = %v, want the envelope author %v (author unchanged)",
				label, entry["poster_id"], env["author"])
		}

		text, _ := env["text"].(string)
		w, pinned := want[text]
		if !pinned {
			continue
		}
		seen[text] = true
		if entry["poster_id"] != w.posterID {
			t.Errorf("%s (%q): poster_id = %v, want %q", label, text, entry["poster_id"], w.posterID)
		}
		gotNames, _ := json.Marshal(entry["names_at_ingest"])
		wantNames, _ := json.Marshal(w.names)
		if string(gotNames) != string(wantNames) {
			t.Errorf("%s (%q): names_at_ingest = %s, want %s", label, text, gotNames, wantNames)
		}
		assertNullableStringB(t, "current_name", entry["current_name"], w.current)
	}
	for text := range want {
		if !seen[text] {
			t.Errorf("no envelope with text %q in the channel-one results: %s", text, stdout)
		}
	}
}

// TestJSONShape_HitPostersAuthorFilterUnchanged_B pins that --author
// still filters on the envelope author (a poster ID on connector items)
// and that posters rides alongside it: every result is by the filtered
// author, whose ID is also the single posters entry.
func TestJSONShape_HitPostersAuthorFilterUnchanged_B(t *testing.T) {
	stateDir := loadPosterStateB(t)
	human := testkit.JSONLPosterID(testkit.JSONLHuman)

	stdout := runQueryJSONB(t, stateDir, "--author", human)
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) == 0 {
		t.Fatalf("--author %s returned no results: %s", human, stdout)
	}
	for i, env := range envs {
		label := "envelope[" + strconv.Itoa(i) + "]"
		if env["author"] != human {
			t.Errorf("%s: author = %v, want %q", label, env["author"], human)
		}
		list := hitPostersB(t, label, env)
		if len(list) != 1 {
			t.Fatalf("%s: posters has %d entries, want 1: %v", label, len(list), env)
		}
		if entry := assertHitPosterEntryB(t, label+".posters[0]", list[0]); entry["poster_id"] != human {
			t.Errorf("%s: posters[0].poster_id = %v, want %q", label, entry["poster_id"], human)
		}
	}
}

// TestJSONShape_HitPostersAbsentOnLegacy_B pins additivity on the
// legacy corpus: in browse and lexical mode every envelope keeps exactly
// fullEnvelopeKeysB, and the raw JSON bytes carry no posters key.
func TestJSONShape_HitPostersAbsentOnLegacy_B(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "browse", args: []string{"--scope", testkit.ChannelEngInfraEmberwatch}},
		{name: "lexical", args: []string{testkit.TokenSolo, "--mode", "lexical"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stdout := runQueryJSONB(t, testkit.Load(t).StateDir, tc.args...)
			envs := unmarshalQueryPage(t, stdout)
			if len(envs) == 0 {
				t.Fatalf("legacy %s query returned no results: %s", tc.name, stdout)
			}
			for i, env := range envs {
				assertKeySetB(t, "legacy envelope["+strconv.Itoa(i)+"]", env, fullEnvelopeKeysB)
			}
			if strings.Contains(stdout, `"posters"`) {
				t.Fatalf("legacy JSON must not contain a posters key: %q", stdout)
			}
		})
	}
}
