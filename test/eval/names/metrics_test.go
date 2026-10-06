package names

// Tests: the SR-10.2 metric arithmetic (Evaluate), the SR-10.4 bar
// verdict (BarVerdict) and the results document's JSON shape
// (BuildResults, Marshal), over synthetic sets (synthset_test.go) and
// stub-arm candidate lists, so every expectation is hand-computed and
// independent of the matcher.
//
// Out of scope: the real phonetic+fuzzy arm and run-to-run determinism on
// the committed set (phonetic_offline_test.go), the embedding arm's list
// composition and threshold (embedding_test.go) and the eval command
// (cmd/name-eval).

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// metricRow is one expected metrics row: the integer totals and the
// three rates. A row with no queries expects nil rates.
type metricRow struct {
	queries, hits, wrong, cands   int
	hitRate, wrongRate, meanCands float64
}

// requireMetrics fails unless got matches want: equal totals, and rates
// equal to want's when there are queries, nil (never 0) when there are
// none.
func requireMetrics(t *testing.T, label string, got Metrics, want metricRow) {
	t.Helper()
	if got.Queries != want.queries || got.Top5Hits != want.hits ||
		got.WrongPersonCandidates != want.wrong || got.Candidates != want.cands {
		t.Errorf("%s totals: got queries %d hits %d wrong %d candidates %d, want %d %d %d %d", label,
			got.Queries, got.Top5Hits, got.WrongPersonCandidates, got.Candidates,
			want.queries, want.hits, want.wrong, want.cands)
	}
	for _, r := range []struct {
		name string
		got  *float64
		want float64
	}{
		{"top5_hit_rate", got.Top5HitRate, want.hitRate},
		{"wrong_person_rate", got.WrongPersonRate, want.wrongRate},
		{"mean_candidates_per_query", got.MeanCandidates, want.meanCands},
	} {
		switch {
		case want.queries == 0 && r.got != nil:
			t.Errorf("%s %s = %v, want nil for a group with no queries", label, r.name, *r.got)
		case want.queries > 0 && r.got == nil:
			t.Errorf("%s %s = nil, want %v", label, r.name, r.want)
		case want.queries > 0 && *r.got != r.want:
			t.Errorf("%s %s = %v, want %v", label, r.name, *r.got, r.want)
		}
	}
}

func TestEvaluate(t *testing.T) {
	// Query i labels poster i; any other index is a wrong poster. Rows
	// absent from rows expect no queries.
	cases := []struct {
		name    string
		counts  synthCounts
		ranked  map[int][]int
		rows    map[Category]metricRow
		overall metricRow
	}{
		{
			name:    "correct poster at rank 1 is a hit",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{0: {0}},
			rows:    map[Category]metricRow{SoundAlike: {1, 1, 0, 1, 1, 0, 1}},
			overall: metricRow{1, 1, 0, 1, 1, 0, 1},
		},
		{
			name:    "correct poster at rank 5 is a hit",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{0: {1, 2, 3, 4, 0}},
			rows:    map[Category]metricRow{SoundAlike: {1, 1, 4, 5, 1, 4, 5}},
			overall: metricRow{1, 1, 4, 5, 1, 4, 5},
		},
		{
			name:    "correct poster at rank 6 is a miss",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{0: {1, 2, 3, 4, 5, 0}},
			rows:    map[Category]metricRow{SoundAlike: {1, 0, 5, 6, 0, 5, 6}},
			overall: metricRow{1, 0, 5, 6, 0, 5, 6},
		},
		{
			name:    "correct poster absent is a miss and every candidate is wrong",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{0: {1, 2}},
			rows:    map[Category]metricRow{SoundAlike: {1, 0, 2, 2, 0, 2, 2}},
			overall: metricRow{1, 0, 2, 2, 0, 2, 2},
		},
		{
			name:    "empty candidate list is a miss with rates 0, not null",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{},
			rows:    map[Category]metricRow{SoundAlike: {1, 0, 0, 0, 0, 0, 0}},
			overall: metricRow{1, 0, 0, 0, 0, 0, 0},
		},
		{
			name:    "wrong candidates before and after the correct one all count",
			counts:  synthCounts{SoundAlike: 1},
			ranked:  map[int][]int{0: {1, 0, 2, 3}},
			rows:    map[Category]metricRow{SoundAlike: {1, 1, 3, 4, 1, 3, 4}},
			overall: metricRow{1, 1, 3, 4, 1, 3, 4},
		},
		{
			// Over candidates the rates would be 1/3 and 2/3.
			name:    "rates are means over queries, not over candidates",
			counts:  synthCounts{SoundAlike: 2},
			ranked:  map[int][]int{0: {0, 2, 3}},
			rows:    map[Category]metricRow{SoundAlike: {2, 1, 2, 3, 0.5, 1, 1.5}},
			overall: metricRow{2, 1, 2, 3, 0.5, 1, 1.5},
		},
		{
			// The mean of the two non-empty category rates would be a
			// hit rate of 0.5 and a wrong-person rate of 1/6.
			name:   "overall is over all queries, not a mean of category rates",
			counts: synthCounts{SoundAlike: 1, Transposition: 3},
			ranked: map[int][]int{0: {0}, 1: {5}},
			rows: map[Category]metricRow{
				SoundAlike:    {1, 1, 0, 1, 1, 0, 1},
				Transposition: {3, 0, 1, 1, 0, 1.0 / 3, 1.0 / 3},
			},
			overall: metricRow{4, 1, 1, 2, 0.25, 0.25, 0.5},
		},
		{
			name:   "zero-entry category reports 0 queries and nil rates, others unaffected",
			counts: synthCounts{SoundAlike: 1, Transposition: 1, PartialName: 1},
			ranked: map[int][]int{0: {0}, 1: {1, 0}, 2: {9}},
			rows: map[Category]metricRow{
				SoundAlike:    {1, 1, 0, 1, 1, 0, 1},
				Transposition: {1, 1, 1, 2, 1, 1, 2},
				PartialName:   {1, 0, 1, 1, 0, 1, 1},
			},
			overall: metricRow{3, 2, 2, 4, 2.0 / 3, 2.0 / 3, 4.0 / 3},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(tc.counts)
			got, err := Evaluate(s.Queries, s.stubArm(tc.ranked))
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if len(got.Categories) != len(Categories()) {
				t.Fatalf("got %d category rows, want one per category (%d)", len(got.Categories), len(Categories()))
			}
			for i, c := range Categories() {
				if got.Categories[i].Category != c {
					t.Errorf("row %d is %q, want %q (fixed category order)", i, got.Categories[i].Category, c)
				}
				requireMetrics(t, string(c), got.Categories[i].Metrics, tc.rows[c])
			}
			requireMetrics(t, "overall", got.Overall, tc.overall)
		})
	}
}

func TestEvaluateRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(qs []Query, lists CandidateLists)
	}{
		{"query with no list", func(qs []Query, lists CandidateLists) { delete(lists, qs[0].ID) }},
		{"poster listed twice", func(qs []Query, lists CandidateLists) { lists[qs[0].ID] = stubCandidates(1, 0, 1) }},
		{"label listed twice", func(qs []Query, lists CandidateLists) { lists[qs[0].ID] = stubCandidates(0, 0) }},
		{"query with no label", func(qs []Query, lists CandidateLists) { qs[0].Labels = nil }},
		{"query with two labels", func(qs []Query, lists CandidateLists) {
			qs[0].Labels = []string{synthPosterID(0), synthPosterID(1)}
		}},
		{"query of an unknown category", func(qs []Query, lists CandidateLists) { qs[0].Category = "synthetic-unknown" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(synthCounts{SoundAlike: 2, Nickname: 1})
			lists := s.stubArm(map[int][]int{0: {0}, 1: {1}, 2: {2}})
			tc.mutate(s.Queries, lists)
			got, err := Evaluate(s.Queries, lists)
			if !errors.Is(err, ErrMetrics) {
				t.Fatalf("Evaluate error = %v, want one wrapping ErrMetrics", err)
			}
			if !strings.Contains(err.Error(), s.Queries[0].ID) {
				t.Errorf("error %q does not name the offending query %q", err, s.Queries[0].ID)
			}
			if !reflect.DeepEqual(got, ArmMetrics{}) {
				t.Errorf("Evaluate returned metrics with its error: %+v", got)
			}
		})
	}
}

func TestBarVerdict(t *testing.T) {
	// m is an arm's overall row; BarVerdict reads only the totals.
	m := func(queries, hits, wrong int) Metrics {
		return Metrics{Queries: queries, Top5Hits: hits, WrongPersonCandidates: wrong}
	}
	cases := []struct {
		name                   string
		pf, emb                Metrics
		delta, wrongDelta      float64
		top5Met, wrongMet, met bool
	}{
		{
			name: "exactly +5.0 points with equal wrong-person rate is met",
			pf:   m(20, 10, 7), emb: m(20, 11, 7),
			delta: 5, wrongDelta: 0, top5Met: true, wrongMet: true, met: true,
		},
		{
			name: "exactly +5.0 points with a lower wrong-person rate is met",
			pf:   m(40, 10, 8), emb: m(40, 12, 6),
			delta: 5, wrongDelta: -0.05, top5Met: true, wrongMet: true, met: true,
		},
		{
			// 100*5 < 5*101.
			name: "just below +5.0 points is not met",
			pf:   m(101, 50, 9), emb: m(101, 55, 9),
			delta: 500.0 / 101, wrongDelta: 0, top5Met: false, wrongMet: true, met: false,
		},
		{
			name: "one more wrong-person candidate is not met despite a large gain",
			pf:   m(20, 0, 7), emb: m(20, 20, 8),
			delta: 100, wrongDelta: 0.05, top5Met: true, wrongMet: false, met: false,
		},
		{
			name: "a top-5 loss is not met",
			pf:   m(20, 11, 7), emb: m(20, 10, 7),
			delta: -5, wrongDelta: 0, top5Met: false, wrongMet: true, met: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BarVerdict(tc.pf, tc.emb)
			if err != nil {
				t.Fatalf("BarVerdict: %v", err)
			}
			want := Verdict{
				Rule: BarRule, Top5DeltaPoints: tc.delta, WrongPersonRateDelta: tc.wrongDelta,
				Top5Met: tc.top5Met, WrongPersonMet: tc.wrongMet, Met: tc.met,
			}
			if got != want {
				t.Errorf("BarVerdict:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func TestBarVerdictRejects(t *testing.T) {
	cases := []struct {
		name    string
		pf, emb Metrics
	}{
		{"different query counts", Metrics{Queries: 20}, Metrics{Queries: 19}},
		{"zero queries", Metrics{}, Metrics{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BarVerdict(tc.pf, tc.emb)
			if !errors.Is(err, ErrMetrics) {
				t.Fatalf("BarVerdict error = %v, want one wrapping ErrMetrics", err)
			}
			if got != (Verdict{}) {
				t.Errorf("BarVerdict returned a verdict with its error: %+v", got)
			}
		})
	}
}

// requireObject decodes raw as a JSON object and fails unless its keys
// are exactly keys: an unknown key and a missing key both fail. It
// returns the members for further checks.
func requireObject(t *testing.T, path string, raw json.RawMessage, keys ...string) map[string]json.RawMessage {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		t.Fatalf("%s: not a JSON object (%v): %s", path, err, raw)
	}
	got := make([]string, 0, len(obj))
	for k := range obj {
		got = append(got, k)
	}
	slices.Sort(got)
	want := slices.Sorted(slices.Values(keys))
	if !slices.Equal(got, want) {
		t.Fatalf("%s keys:\n got %v\nwant %v", path, got, want)
	}
	return obj
}

// requireArray decodes raw as a JSON array of n elements.
func requireArray(t *testing.T, path string, raw json.RawMessage, n int) []json.RawMessage {
	t.Helper()
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil || arr == nil {
		t.Fatalf("%s: not a JSON array (%v): %s", path, err, raw)
	}
	if len(arr) != n {
		t.Fatalf("%s: %d elements, want %d", path, len(arr), n)
	}
	return arr
}

// decodeStrict decodes raw into dst, failing on any unknown field.
func decodeStrict(t *testing.T, path string, raw json.RawMessage, dst any) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// The results document's keys at each level.
var (
	resultsKeys   = []string{"schema", "run", "set", "phonetic_fuzzy", "embedding", "verdict"}
	metricKeys    = []string{"queries", "top5_hit_rate", "wrong_person_rate", "mean_candidates_per_query", "top5_hits", "wrong_person_candidates", "candidates"}
	categoryKeys  = append([]string{"category"}, metricKeys...)
	candidateKeys = []string{"poster_id", "name", "score", "kind"}
)

// requireArmMetrics checks an arm's metrics object: the per-category
// rows in the fixed order and the overall row, every row with every
// metric key; the rows of empty categories carry 0 queries and JSON null
// rates.
func requireArmMetrics(t *testing.T, path string, raw json.RawMessage, extra []string, empty map[Category]bool) map[string]json.RawMessage {
	t.Helper()
	obj := requireObject(t, path, raw, append([]string{"categories", "overall"}, extra...)...)
	rows := requireArray(t, path+".categories", obj["categories"], len(Categories()))
	for i, c := range Categories() {
		rp := path + ".categories." + string(c)
		row := requireObject(t, rp, rows[i], categoryKeys...)
		if got := string(row["category"]); got != `"`+string(c)+`"` {
			t.Errorf("%s: category %s, want %q", rp, got, c)
		}
		for _, k := range []string{"top5_hit_rate", "wrong_person_rate", "mean_candidates_per_query"} {
			if isNull := string(row[k]) == "null"; isNull != empty[c] {
				t.Errorf("%s.%s = %s; null wanted only for a category with no queries", rp, k, row[k])
			}
		}
		if empty[c] {
			for _, k := range []string{"queries", "top5_hits", "wrong_person_candidates", "candidates"} {
				if string(row[k]) != "0" {
					t.Errorf("%s.%s = %s, want 0", rp, k, row[k])
				}
			}
		}
	}
	requireObject(t, path+".overall", obj["overall"], metricKeys...)
	return obj
}

// resultsFixture is a set with nickname empty and two arms' lists over
// it. Phonetic+fuzzy: query 0 hits at rank 1, query 1 has nothing,
// query 2 hits at rank 1, query 3 hits at rank 2 behind a wrong poster
// (3 hits, 1 wrong). The embedding arm appends query 1's correct poster
// (4 hits, 1 wrong): +25 points, wrong-person rate unchanged, bar met.
func resultsFixture(t *testing.T) (*Set, CandidateLists, *EmbeddingRun) {
	t.Helper()
	s := newSynthSet(synthCounts{SoundAlike: 2, Transposition: 1, PartialName: 1})
	ranked := map[int][]int{0: {0}, 2: {2}, 3: {9, 3}}
	pf := s.stubArm(ranked)
	emb := s.stubArm(ranked)
	q1 := s.Queries[1].ID
	emb[q1] = append(emb[q1], Candidate{PosterID: synthPosterID(1), Name: synthGiven(1), Score: 0.5, Kind: KindEmbedding})
	run := &EmbeddingRun{
		Embedder: EmbedderIdentity{ModelID: "synthetic-model", Dim: 3},
		Threshold: ThresholdRecord{
			Threshold: 0.5, Match: MatchHighestAtLeast, Method: "synthetic method", Queries: 4,
			CandidateThresholds: 6, TargetTotal: 5, TargetMean: 1.25, AchievedTotal: 6, AchievedMean: 1.5,
		},
		Lists: emb,
	}
	return s.mustLoad(t), pf, run
}

func TestResultsJSONShape(t *testing.T) {
	set, pf, emb := resultsFixture(t)
	runInfo := RunInfo{Commit: "synthetic-commit", Dirty: true, StartedAt: "2026-01-02T03:04:05Z"}
	const hash = "sha256:synthetic"
	emptyNickname := map[Category]bool{Nickname: true}

	cases := []struct {
		name     string
		emb      *EmbeddingRun
		perQuery bool
	}{
		{"phonetic+fuzzy only", nil, false},
		{"phonetic+fuzzy only, per query", nil, true},
		{"both arms", emb, false},
		{"both arms, per query", emb, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := BuildResults(ResultsInput{
				Set: set, ContentHash: hash, Run: runInfo,
				PhoneticFuzzy: pf, Embedding: tc.emb, PerQuery: tc.perQuery,
			})
			if err != nil {
				t.Fatalf("BuildResults: %v", err)
			}
			raw, err := r.Marshal()
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			keys := resultsKeys
			if tc.perQuery {
				keys = append(slices.Clone(keys), "per_query")
			}
			doc := requireObject(t, "results", raw, keys...)

			if string(doc["schema"]) != "1" {
				t.Errorf("schema = %s, want 1", doc["schema"])
			}
			var gotRun RunInfo
			requireObject(t, "run", doc["run"], "commit", "dirty", "started_at")
			decodeStrict(t, "run", doc["run"], &gotRun)
			if gotRun != runInfo {
				t.Errorf("run = %+v, want %+v", gotRun, runInfo)
			}

			// Counts and shortfall: nickname has none, so its shortfall
			// is the whole per-category target.
			setObj := requireObject(t, "set", doc["set"], "content_hash", "counts")
			if string(setObj["content_hash"]) != `"`+hash+`"` {
				t.Errorf("set.content_hash = %s, want %q", setObj["content_hash"], hash)
			}
			counts := requireObject(t, "set.counts", setObj["counts"], "categories", "overall", "overall_target", "overall_shortfall")
			for i, row := range requireArray(t, "set.counts.categories", counts["categories"], len(Categories())) {
				requireObject(t, "set.counts.categories."+string(Categories()[i]), row, "category", "count", "target", "shortfall")
			}
			var gotCounts Summary
			decodeStrict(t, "set.counts", setObj["counts"], &gotCounts)
			nn := gotCounts.Categories[2]
			if nn.Category != Nickname || nn.Count != 0 || nn.Shortfall != TargetPerCategory ||
				gotCounts.Overall != 4 || gotCounts.OverallShortfall != TargetOverall-4 {
				t.Errorf("set.counts = %+v, want nickname 0 (shortfall %d) and 4 overall (shortfall %d)",
					gotCounts, TargetPerCategory, TargetOverall-4)
			}

			requireArmMetrics(t, "phonetic_fuzzy", doc["phonetic_fuzzy"], nil, emptyNickname)

			if tc.emb == nil {
				for _, k := range []string{"embedding", "verdict"} {
					if string(doc[k]) != "null" {
						t.Errorf("%s = %s, want null when the embedding arm did not run", k, doc[k])
					}
				}
			} else {
				e := requireArmMetrics(t, "embedding", doc["embedding"], []string{"variant", "embedder", "threshold"}, emptyNickname)
				if string(e["variant"]) != mustJSON(t, VariantDefault) {
					t.Errorf("embedding.variant = %s, want VariantDefault", e["variant"])
				}
				var gotID EmbedderIdentity
				requireObject(t, "embedding.embedder", e["embedder"], "model_id", "dim")
				decodeStrict(t, "embedding.embedder", e["embedder"], &gotID)
				if gotID != tc.emb.Embedder {
					t.Errorf("embedding.embedder = %+v, want %+v", gotID, tc.emb.Embedder)
				}
				var gotRec ThresholdRecord
				requireObject(t, "embedding.threshold", e["threshold"], "threshold", "match", "method", "queries",
					"candidate_thresholds", "target_total", "target_mean_per_query", "achieved_total", "achieved_mean_per_query")
				decodeStrict(t, "embedding.threshold", e["threshold"], &gotRec)
				if gotRec != tc.emb.Threshold {
					t.Errorf("embedding.threshold = %+v, want %+v", gotRec, tc.emb.Threshold)
				}

				var gotV Verdict
				requireObject(t, "verdict", doc["verdict"], "rule", "top5_delta_points", "wrong_person_rate_delta",
					"top5_met", "wrong_person_met", "met")
				decodeStrict(t, "verdict", doc["verdict"], &gotV)
				wantV := Verdict{Rule: BarRule, Top5DeltaPoints: 25, Top5Met: true, WrongPersonMet: true, Met: true}
				if gotV != wantV {
					t.Errorf("verdict = %+v, want %+v", gotV, wantV)
				}
			}

			if tc.perQuery {
				requirePerQuery(t, set, pf, doc["per_query"], tc.emb != nil)
			}
		})
	}
}

// requirePerQuery checks the per-query section of resultsFixture's
// document: one entry per query in set order, the phonetic+fuzzy list
// as given, and embedding_appended null without the embedding arm,
// otherwise only query 1's appended poster ([] elsewhere).
func requirePerQuery(t *testing.T, set *Set, pf CandidateLists, raw json.RawMessage, embRan bool) {
	t.Helper()
	entries := requireArray(t, "per_query", raw, len(set.Queries))
	for i, q := range set.Queries {
		path := "per_query." + q.ID
		e := requireObject(t, path, entries[i], "id", "category", "text", "label", "phonetic_fuzzy", "embedding_appended")
		var gotID, gotLabel string
		decodeStrict(t, path+".id", e["id"], &gotID)
		decodeStrict(t, path+".label", e["label"], &gotLabel)
		if gotID != q.ID || gotLabel != q.Label() {
			t.Errorf("%s: id %q label %q, want %q %q", path, gotID, gotLabel, q.ID, q.Label())
		}
		for k, c := range requireArray(t, path+".phonetic_fuzzy", e["phonetic_fuzzy"], len(pf[q.ID])) {
			requireObject(t, path+".phonetic_fuzzy", c, candidateKeys...)
			var cand Candidate
			decodeStrict(t, path+".phonetic_fuzzy", c, &cand)
			if cand != pf[q.ID][k] {
				t.Errorf("%s.phonetic_fuzzy[%d] = %+v, want %+v", path, k, cand, pf[q.ID][k])
			}
		}
		switch app := string(e["embedding_appended"]); {
		case !embRan:
			if app != "null" {
				t.Errorf("%s.embedding_appended = %s, want null when the embedding arm did not run", path, app)
			}
		case i == 1:
			got := requireArray(t, path+".embedding_appended", e["embedding_appended"], 1)
			requireObject(t, path+".embedding_appended", got[0], candidateKeys...)
			var cand Candidate
			decodeStrict(t, path+".embedding_appended", got[0], &cand)
			if cand.PosterID != synthPosterID(1) || cand.Kind != KindEmbedding {
				t.Errorf("%s.embedding_appended = %+v, want poster %q of kind %q", path, cand, synthPosterID(1), KindEmbedding)
			}
		default:
			if app != "[]" {
				t.Errorf("%s.embedding_appended = %s, want [] when nothing was appended", path, app)
			}
		}
	}
}

// mustJSON returns v's JSON encoding without HTML escaping, as Marshal
// writes it.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		t.Fatalf("encode %v: %v", v, err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func TestBuildResultsAborts(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(set *Set, pf CandidateLists, emb *EmbeddingRun) *EmbeddingRun
	}{
		{"phonetic+fuzzy list missing", func(set *Set, pf CandidateLists, emb *EmbeddingRun) *EmbeddingRun {
			delete(pf, set.Queries[0].ID)
			return nil
		}},
		{"embedding list missing", func(set *Set, pf CandidateLists, emb *EmbeddingRun) *EmbeddingRun {
			delete(emb.Lists, set.Queries[0].ID)
			return emb
		}},
		{"embedding list repeats a poster", func(set *Set, pf CandidateLists, emb *EmbeddingRun) *EmbeddingRun {
			emb.Lists[set.Queries[0].ID] = stubCandidates(0, 0)
			return emb
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			set, pf, emb := resultsFixture(t)
			emb = tc.mutate(set, pf, emb)
			r, err := BuildResults(ResultsInput{Set: set, PhoneticFuzzy: pf, Embedding: emb, PerQuery: true})
			if !errors.Is(err, ErrMetrics) {
				t.Fatalf("BuildResults error = %v, want one wrapping ErrMetrics", err)
			}
			if r != nil {
				t.Errorf("BuildResults returned a partial document with its error")
			}
		})
	}
}
