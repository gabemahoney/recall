package names

// The embedding arm, default variant (SR-10.3, PRD Q17): the
// phonetic+fuzzy list first, unchanged, then the embedding-only
// neighbours appended by descending similarity. Its similarity threshold
// is fixed by CalibrateThreshold, which sees no label.
//
// Names and queries are embedded in memory through the Embedder and
// nothing else: no recall state directory, store or embeddings table is
// opened or written (SR-10.4).

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
)

// EmbedBatchSize is the most texts sent in one Embed call. Batches are
// sent one after another, never concurrently, to keep the load on a
// shared embedder modest.
const EmbedBatchSize = 32

// VariantDefault names the default variant's list composition.
const VariantDefault = "default: the phonetic+fuzzy list unchanged, then the embedding-only neighbours " +
	"(posters not in that list) at or above the threshold, by similarity descending, poster ID breaking ties (PRD Q17)"

// Embedder embeds texts, returning one vector per input in input order.
// *tei.Client satisfies it; tests use fakes.
type Embedder interface {
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// EmbedderIdentity is the embedder's reported model and the vector
// dimension the arm used.
type EmbedderIdentity struct {
	ModelID string `json:"model_id"`
	Dim     int    `json:"dim"`
}

// ErrEmbedding is wrapped by every embedding-arm error that is not the
// embedder's own.
var ErrEmbedding = errors.New("name-eval embedding arm")

// ErrNoThreshold is returned by CalibrateThreshold when no observed
// similarity qualifies.
var ErrNoThreshold = errors.New("no qualifying embedding threshold")

// Similarities holds every query–poster similarity. It carries no
// label. Values[i][j] is the similarity of query QueryIDs[i] to poster
// PosterIDs[j]: the cosine of the query's vector with its best name's
// vector, BestName[i][j] (the first such name in the poster's name
// order on a tie), or 0 when either vector has zero norm.
type Similarities struct {
	QueryIDs  []string
	PosterIDs []string
	Values    [][]float64
	BestName  [][]string
}

// EmbedSimilarities embeds every poster name (Name.Text, posters and
// names in file order) and then every query (its raw text, in file
// order) through emb, in sequential batches of at most EmbedBatchSize,
// and returns the similarities and the vector dimension. When wantDim is
// positive every vector must have that dimension; otherwise all must
// share the first one's. An embedder error, a wrong vector count, an
// empty, mis-sized or non-finite vector aborts with an error and no
// result.
func EmbedSimilarities(ctx context.Context, s *Set, emb Embedder, wantDim int) (Similarities, int, error) {
	var texts []string
	for _, p := range s.Posters {
		for _, n := range p.Names {
			texts = append(texts, n.Text())
		}
	}
	nameCount := len(texts)
	for _, q := range s.Queries {
		texts = append(texts, q.Text)
	}

	vecs := make([][]float64, 0, len(texts))
	dim := wantDim
	for start := 0; start < len(texts); start += EmbedBatchSize {
		end := min(start+EmbedBatchSize, len(texts))
		got, err := emb.Embed(ctx, texts[start:end])
		if err != nil {
			return Similarities{}, 0, fmt.Errorf("embedding texts %d–%d of %d: %w", start+1, end, len(texts), err)
		}
		if len(got) != end-start {
			return Similarities{}, 0, fmt.Errorf("%w: embedder returned %d vectors for %d texts", ErrEmbedding, len(got), end-start)
		}
		for k, v := range got {
			if dim <= 0 {
				dim = len(v)
			}
			if len(v) == 0 || len(v) != dim {
				return Similarities{}, 0, fmt.Errorf("%w: text %d: vector has dimension %d, want %d", ErrEmbedding, start+k+1, len(v), dim)
			}
			f := make([]float64, len(v))
			for d, x := range v {
				if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
					return Similarities{}, 0, fmt.Errorf("%w: text %d: vector has a non-finite component", ErrEmbedding, start+k+1)
				}
				f[d] = float64(x)
			}
			vecs = append(vecs, f)
		}
	}
	if dim <= 0 {
		return Similarities{}, 0, fmt.Errorf("%w: nothing to embed", ErrEmbedding)
	}

	norms := make([]float64, len(vecs))
	for i, v := range vecs {
		norms[i] = math.Sqrt(dot(v, v))
	}
	sims := Similarities{
		QueryIDs:  make([]string, len(s.Queries)),
		PosterIDs: make([]string, len(s.Posters)),
		Values:    make([][]float64, len(s.Queries)),
		BestName:  make([][]string, len(s.Queries)),
	}
	for j, p := range s.Posters {
		sims.PosterIDs[j] = p.ID
	}
	for i, q := range s.Queries {
		sims.QueryIDs[i] = q.ID
		qi := nameCount + i
		row := make([]float64, len(s.Posters))
		best := make([]string, len(s.Posters))
		k := 0 // index of the poster's first name among the name vectors
		for j, p := range s.Posters {
			for ni, n := range p.Names {
				c := cosine(vecs[qi], norms[qi], vecs[k+ni], norms[k+ni])
				if ni == 0 || c > row[j] {
					row[j], best[j] = c, n.Text()
				}
			}
			k += len(p.Names)
		}
		sims.Values[i], sims.BestName[i] = row, best
	}
	return sims, dim, nil
}

func dot(a, b []float64) float64 {
	var s float64
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}

// cosine is the cosine similarity of a and b given their norms; 0 when
// either norm is zero.
func cosine(a []float64, na float64, b []float64, nb float64) float64 {
	if na == 0 || nb == 0 {
		return 0
	}
	c := dot(a, b) / (na * nb)
	if c == 0 {
		return 0 // never -0, which would print as "-0"
	}
	return c
}

// Threshold match outcomes.
const (
	MatchExact          = "exact"
	MatchHighestAtLeast = "highest-at-least"
)

// ThresholdRecord records the embedding threshold and how it was fixed.
type ThresholdRecord struct {
	Threshold float64 `json:"threshold"`
	// Match is MatchExact when the neighbour total equals the target,
	// MatchHighestAtLeast otherwise.
	Match  string `json:"match"`
	Method string `json:"method"`
	// Queries is the number of queries the averages are over.
	Queries int `json:"queries"`
	// CandidateThresholds is the number of distinct observed
	// similarities considered.
	CandidateThresholds int `json:"candidate_thresholds"`
	// TargetTotal is the phonetic+fuzzy candidate total; TargetMean is
	// it per query.
	TargetTotal int     `json:"target_total"`
	TargetMean  float64 `json:"target_mean_per_query"`
	// AchievedTotal is the number of query–poster pairs at or above the
	// threshold, counted before de-duplication; AchievedMean is it per
	// query.
	AchievedTotal int     `json:"achieved_total"`
	AchievedMean  float64 `json:"achieved_mean_per_query"`
}

// CalibrateThreshold fixes the embedding threshold without labels: its
// only inputs are the similarities and the phonetic+fuzzy candidate
// count of each query (pfCounts[i] for sims.QueryIDs[i]).
//
// The candidate thresholds are the distinct observed similarity values.
// A query's neighbours at threshold t are the posters with similarity at
// least t, counted before de-duplication: posters already in the
// phonetic+fuzzy list count. The chosen threshold is the highest
// candidate whose neighbour total over all queries is at least the
// phonetic+fuzzy total, compared on integer totals, so it is the exact
// match when one exists. The lowest observed value admits every
// query–poster pair, so a qualifying candidate exists whenever the
// target does not exceed the number of pairs; when none qualifies the
// error wraps ErrNoThreshold.
func CalibrateThreshold(sims Similarities, pfCounts []int) (ThresholdRecord, error) {
	nq := len(sims.QueryIDs)
	if len(pfCounts) != nq || len(sims.Values) != nq {
		return ThresholdRecord{}, fmt.Errorf("%w: %d queries, %d similarity rows, %d phonetic+fuzzy counts",
			ErrEmbedding, nq, len(sims.Values), len(pfCounts))
	}
	target := 0
	for i, c := range pfCounts {
		if c < 0 {
			return ThresholdRecord{}, fmt.Errorf("%w: query %q: negative phonetic+fuzzy count %d", ErrEmbedding, sims.QueryIDs[i], c)
		}
		target += c
	}
	var all []float64
	for i, row := range sims.Values {
		if len(row) != len(sims.PosterIDs) {
			return ThresholdRecord{}, fmt.Errorf("%w: query %q: %d similarities for %d posters",
				ErrEmbedding, sims.QueryIDs[i], len(row), len(sims.PosterIDs))
		}
		for _, v := range row {
			if math.IsNaN(v) {
				return ThresholdRecord{}, fmt.Errorf("%w: query %q: NaN similarity", ErrEmbedding, sims.QueryIDs[i])
			}
			all = append(all, v)
		}
	}
	sort.Sort(sort.Reverse(sort.Float64Slice(all)))

	// The distinct values from the highest, each with its neighbour
	// total: the number of values at or above it, which grows as the
	// value falls. The first that reaches the target is the highest.
	type level struct {
		value     float64
		atOrAbove int
	}
	var levels []level
	for i := 0; i < len(all); {
		j := i
		for j < len(all) && all[j] == all[i] {
			j++
		}
		levels = append(levels, level{all[i], j})
		i = j
	}
	for _, l := range levels {
		if l.atOrAbove < target {
			continue
		}
		match := MatchHighestAtLeast
		if l.atOrAbove == target {
			match = MatchExact
		}
		return ThresholdRecord{
			Threshold:           l.value,
			Match:               match,
			Method:              thresholdMethod(len(levels), nq, target, l.atOrAbove, match),
			Queries:             nq,
			CandidateThresholds: len(levels),
			TargetTotal:         target,
			TargetMean:          float64(target) / float64(nq),
			AchievedTotal:       l.atOrAbove,
			AchievedMean:        float64(l.atOrAbove) / float64(nq),
		}, nil
	}
	return ThresholdRecord{}, fmt.Errorf("%w: %d observed similarities over %d queries, phonetic+fuzzy total %d",
		ErrNoThreshold, len(all), nq, target)
}

func thresholdMethod(candidates, queries, target, achieved int, match string) string {
	how := "an exact match"
	if match != MatchExact {
		how = "no candidate matched exactly, so the highest whose total is at least the target"
	}
	return fmt.Sprintf("label-free, fixed before any metric from the query-poster similarities and the phonetic+fuzzy "+
		"candidate counts only. A poster's similarity to a query is the cosine of the query's vector with its best "+
		"name's vector (0 when either vector has zero norm). Candidate thresholds: the %d distinct observed "+
		"similarities. Neighbours: the posters at or above the threshold, counted before de-duplication (posters "+
		"already in the phonetic+fuzzy list count). Chosen: the highest candidate whose neighbour total over %d "+
		"queries (%d) is at least the phonetic+fuzzy total (%d), compared on integer totals: %s. Embedding: raw "+
		"text, with no instruction or prompt prefix on either side, sent the way recall's own embedder client "+
		"(tei.Client, which name-eval uses) sends its queries and chunks; every poster name in its full display form "+
		"(its parts joined by one space) and every query as written, neither case-folded, through the same Embed "+
		"call, in sequential batches of at most %d texts.",
		candidates, queries, achieved, target, how, EmbedBatchSize)
}

// ComposeEmbeddingLists builds the default variant's lists: for each
// query of sims, its phonetic+fuzzy list unchanged, then every poster
// not already in that list whose similarity is at least threshold, by
// similarity descending and poster ID ascending, as KindEmbedding
// candidates scored by their similarity. Every query of sims must have a
// phonetic+fuzzy list.
func ComposeEmbeddingLists(sims Similarities, pf CandidateLists, threshold float64) (CandidateLists, error) {
	if len(sims.Values) != len(sims.QueryIDs) {
		return nil, fmt.Errorf("%w: %d queries, %d similarity rows", ErrEmbedding, len(sims.QueryIDs), len(sims.Values))
	}
	out := make(CandidateLists, len(sims.QueryIDs))
	for i, qid := range sims.QueryIDs {
		base, ok := pf[qid]
		if !ok {
			return nil, fmt.Errorf("%w: query %q has no phonetic+fuzzy list", ErrEmbedding, qid)
		}
		row := sims.Values[i]
		if len(row) != len(sims.PosterIDs) {
			return nil, fmt.Errorf("%w: query %q: %d similarities for %d posters", ErrEmbedding, qid, len(row), len(sims.PosterIDs))
		}
		listed := make(map[string]bool, len(base))
		for _, c := range base {
			listed[c.PosterID] = true
		}
		list := append(make([]Candidate, 0, len(base)), base...)
		var extra []Candidate
		for j, pid := range sims.PosterIDs {
			if row[j] >= threshold && !listed[pid] {
				listed[pid] = true
				name := ""
				if i < len(sims.BestName) && j < len(sims.BestName[i]) {
					name = sims.BestName[i][j]
				}
				extra = append(extra, Candidate{PosterID: pid, Name: name, Score: row[j], Kind: KindEmbedding})
			}
		}
		sort.Slice(extra, func(a, b int) bool {
			if extra[a].Score != extra[b].Score {
				return extra[a].Score > extra[b].Score
			}
			return extra[a].PosterID < extra[b].PosterID
		})
		out[qid] = append(list, extra...)
	}
	return out, nil
}

// EmbeddingRun is the embedding arm's output.
type EmbeddingRun struct {
	Embedder  EmbedderIdentity
	Threshold ThresholdRecord
	// Lists is the combined lists (ComposeEmbeddingLists).
	Lists CandidateLists
}

// RunEmbeddingArm runs the default variant over the set: it embeds
// (EmbedSimilarities, checking every vector against id.Dim when it is
// positive), fixes the threshold (CalibrateThreshold, from the
// similarities and the lengths of the phonetic+fuzzy lists) and
// composes the lists (ComposeEmbeddingLists). id is the embedder's
// identity as probed; the returned identity carries the dimension used.
// Any error aborts the arm with no result.
func RunEmbeddingArm(ctx context.Context, s *Set, pf CandidateLists, emb Embedder, id EmbedderIdentity) (*EmbeddingRun, error) {
	counts := make([]int, len(s.Queries))
	for i, q := range s.Queries {
		list, ok := pf[q.ID]
		if !ok {
			return nil, fmt.Errorf("%w: query %q has no phonetic+fuzzy list", ErrEmbedding, q.ID)
		}
		counts[i] = len(list)
	}
	sims, dim, err := EmbedSimilarities(ctx, s, emb, id.Dim)
	if err != nil {
		return nil, err
	}
	rec, err := CalibrateThreshold(sims, counts)
	if err != nil {
		return nil, err
	}
	lists, err := ComposeEmbeddingLists(sims, pf, rec.Threshold)
	if err != nil {
		return nil, err
	}
	id.Dim = dim
	return &EmbeddingRun{Embedder: id, Threshold: rec, Lists: lists}, nil
}
