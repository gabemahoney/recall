package names

// Tests: the embedding arm's default variant (SR-10.3, PRD Q17) as unit
// behaviour: the label-free threshold rule (CalibrateThreshold), the list
// composition (ComposeEmbeddingLists) and the whole arm (RunEmbeddingArm)
// over an in-process fake embedder that maps each text to a fixed
// vector. Similarities are either injected directly or come from small
// hand-picked vectors whose cosines are exact. No embedder, sidecar or
// network is used and nothing is written.
//
// Out of scope: the metrics and the results document's shape
// (metrics_test.go) and the eval command against a fake TEI server
// (cmd/name-eval).

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// The threshold rule's only inputs are the similarities and the
// phonetic+fuzzy counts: no label can reach it.
var _ func(Similarities, []int) (ThresholdRecord, error) = CalibrateThreshold

// synthSims returns injected similarities: query i is
// synthQueryID(SoundAlike, i), column j is poster synthPosterID(posters[j])
// and values[i][j] its similarity, with best name synthBestName(i,
// posters[j]).
func synthSims(posters []int, values [][]float64) Similarities {
	s := Similarities{PosterIDs: make([]string, len(posters)), Values: values}
	for j, k := range posters {
		s.PosterIDs[j] = synthPosterID(k)
	}
	for i := range values {
		s.QueryIDs = append(s.QueryIDs, synthQueryID(SoundAlike, i))
		row := make([]string, len(posters))
		for j, k := range posters {
			row[j] = synthBestName(i, k)
		}
		s.BestName = append(s.BestName, row)
	}
	return s
}

// synthBestName is the injected best name of poster k for query i.
func synthBestName(i, k int) string { return fmt.Sprintf("best-q%d-p%d", i, k) }

// indexes returns 0..n-1.
func indexes(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func TestCalibrateThreshold(t *testing.T) {
	cases := []struct {
		name      string
		values    [][]float64
		pfCounts  []int
		threshold float64
		match     string
		levels    int // distinct observed similarities
		achieved  int
	}{
		{
			// Totals at or above each level: 0.9→1, 0.8→2, 0.5→4, 0.2→5,
			// 0.1→6. A strict "more than the target" rule would pick 0.5.
			name:      "exact match of the phonetic+fuzzy total is chosen",
			values:    [][]float64{{0.9, 0.5, 0.1}, {0.8, 0.5, 0.2}},
			pfCounts:  []int{1, 1},
			threshold: 0.8, match: MatchExact, levels: 5, achieved: 2,
		},
		{
			// Totals: 0.9→1, 0.8→2, 0.4→6, 0.1→8; target 3. The nearest
			// total is 2 (at 0.8, below the target) and the lowest
			// qualifying level is 0.1.
			name:      "no exact match chooses the highest threshold at least the target",
			values:    [][]float64{{0.9, 0.4, 0.4, 0.1}, {0.8, 0.4, 0.4, 0.1}},
			pfCounts:  []int{2, 1},
			threshold: 0.4, match: MatchHighestAtLeast, levels: 4, achieved: 6,
		},
		{
			// The candidates are the observed similarities, so even the
			// highest admits a pair; there is no "above every pair"
			// threshold giving exactly 0.
			name:      "phonetic+fuzzy average 0 chooses the highest observed similarity",
			values:    [][]float64{{0.9, 0.5}, {0.8, 0.5}},
			pfCounts:  []int{0, 0},
			threshold: 0.9, match: MatchHighestAtLeast, levels: 3, achieved: 1,
		},
		{
			name:      "all similarities equal below the pair count is highest-at-least",
			values:    [][]float64{{0.5, 0.5}, {0.5, 0.5}},
			pfCounts:  []int{1, 1},
			threshold: 0.5, match: MatchHighestAtLeast, levels: 1, achieved: 4,
		},
		{
			name:      "all similarities equal at the pair count is exact",
			values:    [][]float64{{0.5, 0.5}, {0.5, 0.5}},
			pfCounts:  []int{2, 2},
			threshold: 0.5, match: MatchExact, levels: 1, achieved: 4,
		},
		{
			name:      "all similarities 0 (zero vectors) give threshold 0",
			values:    [][]float64{{0, 0, 0}, {0, 0, 0}},
			pfCounts:  []int{1, 0},
			threshold: 0, match: MatchHighestAtLeast, levels: 1, achieved: 6,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nq := len(tc.values)
			target := 0
			for _, c := range tc.pfCounts {
				target += c
			}
			got, err := CalibrateThreshold(synthSims(indexes(len(tc.values[0])), tc.values), tc.pfCounts)
			if err != nil {
				t.Fatalf("CalibrateThreshold: %v", err)
			}
			if !strings.Contains(got.Method, "before de-duplication") || !strings.Contains(got.Method, "label-free") {
				t.Errorf("Method %q does not record the label-free, before-de-duplication rule", got.Method)
			}
			if !strings.Contains(got.Method, "no instruction or prompt prefix") {
				t.Errorf("Method %q does not record the raw, prefix-free embedding protocol", got.Method)
			}
			got.Method = ""
			want := ThresholdRecord{
				Threshold: tc.threshold, Match: tc.match, Queries: nq, CandidateThresholds: tc.levels,
				TargetTotal: target, TargetMean: float64(target) / float64(nq),
				AchievedTotal: tc.achieved, AchievedMean: float64(tc.achieved) / float64(nq),
			}
			if got != want {
				t.Errorf("CalibrateThreshold:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func TestCalibrateThresholdRejects(t *testing.T) {
	two := [][]float64{{0.9, 0.5}, {0.8, 0.5}}
	cases := []struct {
		name     string
		sims     Similarities
		pfCounts []int
		want     error
	}{
		{"fewer counts than queries", synthSims(indexes(2), two), []int{1}, ErrEmbedding},
		{"a negative count", synthSims(indexes(2), two), []int{2, -1}, ErrEmbedding},
		{"a short similarity row", synthSims(indexes(2), [][]float64{{0.9, 0.5}, {0.8}}), []int{1, 1}, ErrEmbedding},
		{"a NaN similarity", synthSims(indexes(2), [][]float64{{0.9, math.NaN()}, {0.8, 0.5}}), []int{1, 1}, ErrEmbedding},
		{"a target above every pair", synthSims(indexes(2), two), []int{3, 2}, ErrNoThreshold},
		{"no queries", synthSims(indexes(2), nil), []int{}, ErrNoThreshold},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CalibrateThreshold(tc.sims, tc.pfCounts)
			if !errors.Is(err, tc.want) {
				t.Fatalf("CalibrateThreshold error = %v, want one wrapping %v", err, tc.want)
			}
			if got != (ThresholdRecord{}) {
				t.Errorf("CalibrateThreshold returned a record with its error: %+v", got)
			}
		})
	}
}

func TestComposeEmbeddingLists(t *testing.T) {
	// Columns run in descending poster ID order, so neither a stable sort
	// nor column order can stand in for the poster-ID tie-break.
	posters := []int{4, 3, 2, 1, 0}
	values := [][]float64{
		// Query 0 by poster 4..0: p3 0.9 and p0 0.2 are in its list;
		// p1 and p2 tie at 0.6; p4 0.3.
		{0.3, 0.9, 0.6, 0.6, 0.2},
		// Query 1 (empty list): p4 0.9; p3, p2, p0 tie at 0.5; p1 0.1.
		{0.9, 0.5, 0.5, 0.1, 0.5},
	}
	sims := synthSims(posters, values)
	q0, q1 := sims.QueryIDs[0], sims.QueryIDs[1]
	emb := func(q, k int, score float64) Candidate {
		return Candidate{PosterID: synthPosterID(k), Name: synthBestName(q, k), Score: score, Kind: KindEmbedding}
	}
	// Query 0's list is kept in its own order (p0 before p3, against
	// both similarity and the candidates' own scores), and p3 is not
	// appended again.
	pfList := func() []Candidate {
		l := stubCandidates(3, 0)
		slices.Reverse(l)
		return l
	}
	pf := CandidateLists{q0: pfList(), q1: stubCandidates()}

	cases := []struct {
		name      string
		threshold float64
		want      CandidateLists
	}{
		{
			name:      "list unchanged, then neighbours by similarity descending, ties by poster ID, threshold included",
			threshold: 0.3,
			want: CandidateLists{
				q0: append(pfList(), emb(0, 1, 0.6), emb(0, 2, 0.6), emb(0, 4, 0.3)),
				q1: {emb(1, 4, 0.9), emb(1, 0, 0.5), emb(1, 2, 0.5), emb(1, 3, 0.5)},
			},
		},
		{
			name:      "neighbours below the threshold are excluded",
			threshold: 0.6,
			want: CandidateLists{
				q0: append(pfList(), emb(0, 1, 0.6), emb(0, 2, 0.6)),
				q1: {emb(1, 4, 0.9)},
			},
		},
		{
			name:      "a threshold above every similarity appends nothing",
			threshold: 0.95,
			want:      CandidateLists{q0: pfList(), q1: {}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ComposeEmbeddingLists(sims, pf, tc.threshold)
			if err != nil {
				t.Fatalf("ComposeEmbeddingLists: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got lists for %d queries, want %d", len(got), len(tc.want))
			}
			for q, want := range tc.want {
				if !reflect.DeepEqual(got[q], want) && (len(got[q]) != 0 || len(want) != 0) {
					t.Errorf("query %s:\n got %+v\nwant %+v", q, got[q], want)
				}
			}
			if !reflect.DeepEqual(pf, CandidateLists{q0: pfList(), q1: stubCandidates()}) {
				t.Errorf("ComposeEmbeddingLists changed its phonetic+fuzzy input: %+v", pf)
			}
		})
	}
}

func TestComposeEmbeddingListsRejects(t *testing.T) {
	sims := synthSims(indexes(2), [][]float64{{0.9, 0.5}, {0.8, 0.5}})
	short := synthSims(indexes(2), [][]float64{{0.9, 0.5}, {0.8}})
	full := CandidateLists{sims.QueryIDs[0]: nil, sims.QueryIDs[1]: nil}
	cases := []struct {
		name string
		sims Similarities
		pf   CandidateLists
	}{
		{"a query with no phonetic+fuzzy list", sims, CandidateLists{sims.QueryIDs[0]: nil}},
		{"a short similarity row", short, full},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ComposeEmbeddingLists(tc.sims, tc.pf, 0.5)
			if !errors.Is(err, ErrEmbedding) {
				t.Fatalf("ComposeEmbeddingLists error = %v, want one wrapping ErrEmbedding", err)
			}
			if got != nil {
				t.Errorf("ComposeEmbeddingLists returned lists with its error: %+v", got)
			}
		})
	}
}

// errFakeEmbed is the error fakeEmbedder returns on its failing call.
var errFakeEmbed = errors.New("fake embedder failure")

// fakeEmbedder is an in-process Embedder: it returns vecs[text] for each
// text, fails on an unknown text or a batch larger than EmbedBatchSize,
// returns errFakeEmbed on call failCall (1-based; 0 never) and passes
// each call's output through alter when set.
type fakeEmbedder struct {
	vecs     map[string][]float32
	failCall int
	alter    func(call int, out [][]float32) [][]float32
	calls    int
}

func (f *fakeEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	f.calls++
	if len(texts) > EmbedBatchSize {
		return nil, fmt.Errorf("fake embedder: batch of %d texts exceeds %d", len(texts), EmbedBatchSize)
	}
	if f.calls == f.failCall {
		return nil, errFakeEmbed
	}
	out := make([][]float32, len(texts))
	for i, text := range texts {
		v, ok := f.vecs[text]
		if !ok {
			return nil, fmt.Errorf("fake embedder: no vector for %q", text)
		}
		out[i] = append([]float32(nil), v...)
	}
	if f.alter != nil {
		out = f.alter(f.calls, out)
	}
	return out, nil
}

// synthVectors maps the texts of s to vectors: poster k's name to
// posters[k] and query i's text to queries[i], or every text to def when
// it has no entry.
func synthVectors(s *synthSet, posters, queries map[int][]float32, def []float32) map[string][]float32 {
	out := map[string][]float32{}
	for k, p := range s.Posters {
		v, ok := posters[k]
		if !ok {
			v = def
		}
		out[p.Names[0].Text()] = v
	}
	for i, q := range s.Queries {
		v, ok := queries[i]
		if !ok {
			v = def
		}
		out[q.Text] = v
	}
	return out
}

// Hand-picked unit and diagonal vectors: cos(x, x) = cos(y, y) = 1,
// cos(x, y) = 0, cos(x, d) = cos(y, d) = 1/√2, all computed identically.
var (
	vecX = []float32{1, 0}
	vecY = []float32{0, 1}
	vecD = []float32{1, 1}
	vec0 = []float32{0, 0}
)

// armFixture is two sound-alike queries over posters 0, 1 and the
// distractor 2: query 0 is x and poster 0 is x, query 1 is y and poster
// 1 is y, and the distractor is d. Each query's phonetic+fuzzy list holds
// its own similarity-1 poster, so the target is 2.
//
// Counted before de-duplication the totals are 1→2, 1/√2→4, 0→6, so the
// threshold is 1 (exact) and nothing is appended. Counted after
// de-duplication they would be 1→0, 1/√2→2, so the threshold would be
// 1/√2 and the distractor would be appended to both lists.
func armFixture() (*synthSet, CandidateLists, *fakeEmbedder) {
	s := newSynthSet(synthCounts{SoundAlike: 2})
	pf := s.stubArm(map[int][]int{0: {0}, 1: {1}})
	emb := &fakeEmbedder{vecs: synthVectors(s,
		map[int][]float32{0: vecX, 1: vecY, 2: vecD},
		map[int][]float32{0: vecX, 1: vecY}, nil)}
	return s, pf, emb
}

// synthIdentity is the embedder identity the arm tests pass in.
var synthIdentity = EmbedderIdentity{ModelID: "synthetic-model"}

func TestRunEmbeddingArmCountsBeforeDeduplication(t *testing.T) {
	s, pf, emb := armFixture()
	set := s.mustLoad(t)
	run, err := RunEmbeddingArm(context.Background(), set, pf, emb, synthIdentity)
	if err != nil {
		t.Fatalf("RunEmbeddingArm: %v", err)
	}
	rec := run.Threshold
	if rec.Threshold != 1 || rec.Match != MatchExact || rec.TargetTotal != 2 || rec.AchievedTotal != 2 ||
		rec.CandidateThresholds != 3 || rec.Queries != 2 {
		t.Errorf("threshold record = %+v, want threshold 1, exact, target 2, achieved 2 over 3 levels and 2 queries", rec)
	}
	if !reflect.DeepEqual(run.Lists, pf) {
		t.Errorf("lists = %+v, want the phonetic+fuzzy lists unchanged (nothing at or above 1 is new)", run.Lists)
	}
	if want := (EmbedderIdentity{ModelID: synthIdentity.ModelID, Dim: 2}); run.Embedder != want {
		t.Errorf("embedder = %+v, want %+v (the dimension used)", run.Embedder, want)
	}

	// The record reaches the arm's results unchanged.
	r, err := BuildResults(ResultsInput{Set: set, PhoneticFuzzy: pf, Embedding: run})
	if err != nil {
		t.Fatalf("BuildResults: %v", err)
	}
	if r.Embedding == nil || r.Embedding.Threshold != rec || r.Embedding.Embedder != run.Embedder ||
		r.Embedding.Variant != VariantDefault {
		t.Errorf("results embedding = %+v, want the run's threshold record and embedder under the default variant", r.Embedding)
	}
}

func TestRunEmbeddingArmIgnoresLabels(t *testing.T) {
	s, pf, emb := armFixture()
	before, err := RunEmbeddingArm(context.Background(), s.mustLoad(t), pf, emb, synthIdentity)
	if err != nil {
		t.Fatalf("RunEmbeddingArm: %v", err)
	}
	// Relabel every query: query 0 to poster 1, query 1 to the
	// distractor. A rule that counted only wrong-poster neighbours, or
	// skipped the label, would now count differently.
	s.Queries[0].Labels = []string{synthPosterID(1)}
	s.Queries[1].Labels = []string{synthPosterID(2)}
	after, err := RunEmbeddingArm(context.Background(), s.mustLoad(t), pf, emb, synthIdentity)
	if err != nil {
		t.Fatalf("RunEmbeddingArm after relabelling: %v", err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Errorf("relabelling changed the arm:\nbefore %+v\n after %+v", before, after)
	}
}

func TestRunEmbeddingArmZeroVectors(t *testing.T) {
	// Zero vectors give similarity 0 for every pair: one level, and the
	// target 1 is below the 6 pairs, so threshold 0 admits every poster
	// not already listed, all tied and so in poster ID order.
	s := newSynthSet(synthCounts{SoundAlike: 2})
	pf := s.stubArm(map[int][]int{0: {1}})
	emb := &fakeEmbedder{vecs: synthVectors(s, nil, nil, vec0)}
	run, err := RunEmbeddingArm(context.Background(), s.mustLoad(t), pf, emb, synthIdentity)
	if err != nil {
		t.Fatalf("RunEmbeddingArm: %v", err)
	}
	rec := run.Threshold
	if rec.Threshold != 0 || math.Signbit(rec.Threshold) || rec.Match != MatchHighestAtLeast ||
		rec.CandidateThresholds != 1 || rec.TargetTotal != 1 || rec.AchievedTotal != 6 {
		t.Errorf("threshold record = %+v, want threshold +0, highest-at-least, 1 level, target 1, achieved 6", rec)
	}
	name := func(k int) string { return s.Posters[k].Names[0].Text() }
	zero := func(k int) Candidate {
		return Candidate{PosterID: synthPosterID(k), Name: name(k), Score: 0, Kind: KindEmbedding}
	}
	want := CandidateLists{
		s.Queries[0].ID: append(stubCandidates(1), zero(0), zero(2)),
		s.Queries[1].ID: {zero(0), zero(1), zero(2)},
	}
	if !reflect.DeepEqual(run.Lists, want) {
		t.Errorf("lists:\n got %+v\nwant %+v", run.Lists, want)
	}
}

func TestRunEmbeddingArmAborts(t *testing.T) {
	// 16 queries: 17 poster names and 16 query texts, so the embedder is
	// called twice (32 texts, then 1).
	nan := float32(math.NaN())
	onSecond := func(f func(out [][]float32) [][]float32) func(int, [][]float32) [][]float32 {
		return func(call int, out [][]float32) [][]float32 {
			if call == 2 {
				return f(out)
			}
			return out
		}
	}
	// Every case but the last fails inside EmbedSimilarities, which
	// must itself return the error and no similarities.
	cases := []struct {
		name   string
		id     EmbedderIdentity
		set    func(emb *fakeEmbedder, pf CandidateLists, s *synthSet)
		wantIs error
	}{
		{"the embedder fails on the second batch", synthIdentity,
			func(emb *fakeEmbedder, _ CandidateLists, _ *synthSet) { emb.failCall = 2 }, errFakeEmbed},
		{"the embedder returns too few vectors", synthIdentity,
			func(emb *fakeEmbedder, _ CandidateLists, _ *synthSet) {
				emb.alter = onSecond(func(out [][]float32) [][]float32 { return out[:0] })
			}, ErrEmbedding},
		{"a vector's dimension differs from the probed one", EmbedderIdentity{ModelID: "synthetic-model", Dim: 3},
			func(*fakeEmbedder, CandidateLists, *synthSet) {}, ErrEmbedding},
		{"a later vector's dimension differs from the first", synthIdentity,
			func(emb *fakeEmbedder, _ CandidateLists, _ *synthSet) {
				emb.alter = onSecond(func(out [][]float32) [][]float32 { out[0] = []float32{1, 0, 0}; return out })
			}, ErrEmbedding},
		{"a vector is empty", synthIdentity,
			func(emb *fakeEmbedder, _ CandidateLists, _ *synthSet) {
				emb.alter = onSecond(func(out [][]float32) [][]float32 { out[0] = []float32{}; return out })
			}, ErrEmbedding},
		{"a vector has a NaN component", synthIdentity,
			func(emb *fakeEmbedder, _ CandidateLists, _ *synthSet) {
				emb.alter = onSecond(func(out [][]float32) [][]float32 { out[0] = []float32{nan, 1}; return out })
			}, ErrEmbedding},
		{"a query has no phonetic+fuzzy list", synthIdentity,
			func(_ *fakeEmbedder, pf CandidateLists, s *synthSet) { delete(pf, s.Queries[15].ID) }, ErrEmbedding},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSynthSet(synthCounts{SoundAlike: 16})
			pf := s.stubArm(map[int][]int{0: {0}})
			emb := &fakeEmbedder{vecs: synthVectors(s, nil, nil, vecX)}
			tc.set(emb, pf, s)
			set := s.mustLoad(t)
			run, err := RunEmbeddingArm(context.Background(), set, pf, emb, tc.id)
			if !errors.Is(err, tc.wantIs) {
				t.Fatalf("RunEmbeddingArm error = %v, want one wrapping %v", err, tc.wantIs)
			}
			if run != nil {
				t.Errorf("RunEmbeddingArm returned a partial run with its error: %+v", run)
			}
			if len(pf) < len(set.Queries) {
				return
			}
			emb.calls = 0
			sims, dim, err := EmbedSimilarities(context.Background(), set, emb, tc.id.Dim)
			if !errors.Is(err, tc.wantIs) {
				t.Fatalf("EmbedSimilarities error = %v, want one wrapping %v", err, tc.wantIs)
			}
			if sims.Values != nil || sims.QueryIDs != nil || dim != 0 {
				t.Errorf("EmbedSimilarities returned similarities (dim %d) with its error", dim)
			}
		})
	}
}
