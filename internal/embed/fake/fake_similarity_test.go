// Tests: designed-similarity property (t3.o7w.cc.v8.vj part 2).
//
// This file's whole reason for existing: prove that the fake
// embedder's cosine similarity is a designed function of concept
// overlap, and prove it against every paraphrase pair testkit
// exports — not against a hand-picked subset that goes stale when a
// new cluster is added.
//
// Test lives in package fake_test (external test) so it can import
// testkit without introducing a cycle — testkit imports internal/embed/fake.
package fake_test

import (
	"context"
	"math"
	"testing"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

// similarityMargin bounds the smallest strictly-positive gap we
// insist on between paraphrase similarity and unrelated similarity.
// The margin exists so a distractor happening to share a common
// English word with a cluster member does not fail the assertion by
// numerical accident. Concept-basis unit vectors give cluster
// members a cosine of at least ~1/√k against the query for a k-way
// activation (typically k∈{1,2,3}), whereas distractors sit at the
// hash-tail magnitude which is orders of magnitude smaller. A
// 0.05 margin is well inside that gap and comfortably above float32
// jitter.
const similarityMargin = 0.05

// newFakeEmbedder builds the fake with testkit's canonical concept
// table. Any error here is a testkit-config bug and should fail the
// suite loudly.
func newFakeEmbedder(tb testing.TB) *fake.Embedder {
	tb.Helper()
	tbl, err := testkit.NewFakeConceptTable()
	if err != nil {
		tb.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	e, err := fake.New(tbl)
	if err != nil {
		tb.Fatalf("fake.New: %v", err)
	}
	return e
}

// TestSimilarity_ParaphrasePairsBeatDistractors is the central
// assertion. For every cluster testkit exports, and for every
// (member, distractor) pair, cosine(query, member) must exceed
// cosine(query, distractor) by at least similarityMargin.
//
// New paraphrase clusters added to testkit.AllParaphraseClusters
// are automatically covered because iteration is over that slice —
// no test file edit required.
func TestSimilarity_ParaphrasePairsBeatDistractors(t *testing.T) {
	if len(testkit.AllParaphraseClusters) == 0 {
		t.Fatal("testkit.AllParaphraseClusters is empty — nothing to assert")
	}
	if len(testkit.DistractorIDs) == 0 {
		t.Fatal("testkit.DistractorIDs is empty — nothing to compare against")
	}

	h := testkit.Load(t)
	defer h.Close()
	e := newFakeEmbedder(t)
	ctx := context.Background()

	for _, cluster := range testkit.AllParaphraseClusters {
		cluster := cluster
		t.Run(cluster.Name, func(t *testing.T) {
			queryVec, err := e.EmbedOne(ctx, cluster.Query)
			if err != nil {
				t.Fatalf("EmbedOne(query %q): %v", cluster.Query, err)
			}
			// Precompute the distractor similarities once per
			// cluster — same query, same distractor list.
			distractorSims := make([]struct {
				ID  string
				Sim float64
			}, 0, len(testkit.DistractorIDs))
			for _, dID := range testkit.DistractorIDs {
				dText := h.Item(dID).Text
				if dText == "" {
					t.Fatalf("distractor %q has empty text", dID)
				}
				dv, err := e.EmbedOne(ctx, dText)
				if err != nil {
					t.Fatalf("EmbedOne(distractor %q): %v", dID, err)
				}
				distractorSims = append(distractorSims, struct {
					ID  string
					Sim float64
				}{dID, cosine(queryVec, dv)})
			}

			for _, memberID := range cluster.IDs {
				text := h.Item(memberID).Text
				if text == "" {
					t.Fatalf("member %q has empty text", memberID)
				}
				mv, err := e.EmbedOne(ctx, text)
				if err != nil {
					t.Fatalf("EmbedOne(member %q): %v", memberID, err)
				}
				memberSim := cosine(queryVec, mv)
				for _, d := range distractorSims {
					if memberSim-d.Sim < similarityMargin {
						t.Errorf(
							"cluster %q: cos(query, member=%s)=%.4f "+
								"NOT > cos(query, distractor=%s)=%.4f by margin %.4f",
							cluster.Name, memberID, memberSim,
							d.ID, d.Sim, similarityMargin,
						)
					}
				}
			}
		})
	}
}

// TestSimilarity_ParaphraseBeatsCrossClusterMember cross-checks that
// a member of cluster A is NOT closer to the query of cluster B than
// A's own members are. This catches a broken concept table that
// accidentally makes every concept collapse to the same axis.
func TestSimilarity_ParaphraseBeatsCrossClusterMember(t *testing.T) {
	if len(testkit.AllParaphraseClusters) < 2 {
		t.Skip("need at least two clusters for cross-cluster check")
	}
	h := testkit.Load(t)
	defer h.Close()
	e := newFakeEmbedder(t)
	ctx := context.Background()

	for _, cluster := range testkit.AllParaphraseClusters {
		cluster := cluster
		t.Run(cluster.Name, func(t *testing.T) {
			qv, err := e.EmbedOne(ctx, cluster.Query)
			if err != nil {
				t.Fatalf("EmbedOne(query): %v", err)
			}
			// Weakest own-cluster similarity.
			var minOwn = math.Inf(1)
			for _, id := range cluster.IDs {
				v, err := e.EmbedOne(ctx, h.Item(id).Text)
				if err != nil {
					t.Fatalf("EmbedOne(own %s): %v", id, err)
				}
				sim := cosine(qv, v)
				if sim < minOwn {
					minOwn = sim
				}
			}
			// Strongest other-cluster member similarity.
			var maxOther = math.Inf(-1)
			for _, other := range testkit.AllParaphraseClusters {
				if other.Name == cluster.Name {
					continue
				}
				for _, id := range other.IDs {
					v, err := e.EmbedOne(ctx, h.Item(id).Text)
					if err != nil {
						t.Fatalf("EmbedOne(other %s): %v", id, err)
					}
					sim := cosine(qv, v)
					if sim > maxOther {
						maxOther = sim
					}
				}
			}
			if minOwn-maxOther < similarityMargin {
				t.Errorf("cluster %q: weakest own sim %.4f NOT > strongest other-cluster sim %.4f by %.4f",
					cluster.Name, minOwn, maxOther, similarityMargin)
			}
		})
	}
}

// TestSimilarity_IncidentGradientOrdered pins the deliberate
// three-step similarity gradient defined for the incident-review
// concept query. Documented in testkit/constants.go:
//
//	GradientIncidentOrder[0]  — closest paraphrase
//	GradientIncidentOrder[1]  — mid similarity
//	GradientIncidentOrder[N-1] — weakest
//
// The gradient is a load-bearing fixture for ranker tests; if the
// fake ever breaks the strict ordering, this file catches it in one
// place.
func TestSimilarity_IncidentGradientOrdered(t *testing.T) {
	if len(testkit.GradientIncidentOrder) < 2 {
		t.Skip("gradient too short to be ordered")
	}
	h := testkit.Load(t)
	defer h.Close()
	e := newFakeEmbedder(t)
	ctx := context.Background()

	qv, err := e.EmbedOne(ctx, testkit.ConceptQueryIncidentReview)
	if err != nil {
		t.Fatalf("EmbedOne(query): %v", err)
	}
	sims := make([]float64, len(testkit.GradientIncidentOrder))
	for i, id := range testkit.GradientIncidentOrder {
		text := h.Item(id).Text
		if text == "" {
			t.Fatalf("gradient item %q missing text", id)
		}
		v, err := e.EmbedOne(ctx, text)
		if err != nil {
			t.Fatalf("EmbedOne(%s): %v", id, err)
		}
		sims[i] = cosine(qv, v)
	}
	for i := 1; i < len(sims); i++ {
		if sims[i-1] <= sims[i] {
			t.Errorf("gradient not strictly descending: sim[%s]=%.4f <= sim[%s]=%.4f",
				testkit.GradientIncidentOrder[i-1], sims[i-1],
				testkit.GradientIncidentOrder[i], sims[i])
		}
	}
}

// cosine returns the cosine similarity of a and b. Assumes both are
// non-zero (the fake guarantees this). Uses float64 accumulation for
// numerical stability at Dim=1024.
func cosine(a, b []float32) float64 {
	if len(a) != len(b) {
		return math.NaN()
	}
	var dot, na, nb float64
	for i := range a {
		fa := float64(a[i])
		fb := float64(b[i])
		dot += fa * fb
		na += fa * fa
		nb += fb * fb
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / math.Sqrt(na*nb)
}
