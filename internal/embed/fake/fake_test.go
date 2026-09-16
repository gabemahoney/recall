// Tests: deterministic fake embedder (t3.o7w.cc.v8.vj part 1).
//
// These tests pin the fake's CONTRACT — not its internals — so a
// future redesign that preserves the contract does not require test
// changes, and a redesign that BREAKS the contract fails loudly here
// rather than downstream in ranking suites. Every semantic-ranking
// test in E3–E6 leans on the properties this file asserts.
package fake

import (
	"context"
	"math"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// smallConceptTable builds a tiny fixed ConceptTable used by tests
// in this file. The specific concept set does not matter — the tests
// assert properties (determinism, dimension, finiteness) that hold
// for any well-formed table. Kept small so a table validation error
// surfaces here rather than dragging in the whole testkit table.
func smallConceptTable(t *testing.T) *ConceptTable {
	t.Helper()
	tbl, err := NewConceptTable(map[string][]string{
		"animal":    {"dog", "cat", "bird"},
		"vehicle":   {"car", "truck", "plane"},
		"structure": {"house", "bridge", "tower"},
	})
	if err != nil {
		t.Fatalf("NewConceptTable: %v", err)
	}
	return tbl
}

// TestEmbedder_ImplementsCoreInterface is a compile-time-flavored
// runtime assertion. The var _ line in fake.go already guarantees
// this at build time; keeping it in the test file makes the
// interface pin visible to anyone reading the test surface.
func TestEmbedder_ImplementsCoreInterface(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var _ core.Embedder = e
}

// TestEmbedOne_DeterministicAcrossCalls verifies successive calls on
// the same instance yield bit-identical vectors. No wall-clock, no
// map iteration order, no allocation-address dependence.
func TestEmbedOne_DeterministicAcrossCalls(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	const text = "the quick brown dog jumps"
	first, err := e.EmbedOne(ctx, text)
	if err != nil {
		t.Fatalf("EmbedOne(1): %v", err)
	}
	for i := 0; i < 25; i++ {
		got, err := e.EmbedOne(ctx, text)
		if err != nil {
			t.Fatalf("EmbedOne(%d): %v", i, err)
		}
		assertBitIdentical(t, first, got)
	}
}

// TestEmbedOne_DeterministicAcrossFreshInstances is the second
// determinism assertion: a fresh instance built from an
// equivalently-constructed concept table produces the same vector
// for the same input. Together with the across-calls test, this
// rules out per-instance state (a hidden counter, an
// allocation-address-derived seed, etc.).
func TestEmbedOne_DeterministicAcrossFreshInstances(t *testing.T) {
	ctx := context.Background()
	texts := []string{
		"a dog barks near the bridge",
		"the plane and the tower",
		"nothing here about known concepts today",
	}
	a, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New(a): %v", err)
	}
	b, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New(b): %v", err)
	}
	for _, txt := range texts {
		va, err := a.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("a.EmbedOne(%q): %v", txt, err)
		}
		vb, err := b.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("b.EmbedOne(%q): %v", txt, err)
		}
		assertBitIdentical(t, va, vb)
	}
}

// TestEmbed_MatchesEmbedOne verifies the batch path yields byte-
// identical rows to the query hot-path shape. That's how downstream
// code assumes a batched ingest and a single-query embed compare
// equal for the same text.
func TestEmbed_MatchesEmbedOne(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	texts := []string{"a cat on a bridge", "trucks and towers", "unknown text"}
	batch, err := e.Embed(ctx, texts)
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(batch) != len(texts) {
		t.Fatalf("Embed returned %d rows, want %d", len(batch), len(texts))
	}
	for i, txt := range texts {
		single, err := e.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		assertBitIdentical(t, single, batch[i])
	}
}

// TestEmbed_PreservesOrder verifies the batch path returns rows in
// the same order the inputs were given. A subtle reordering (e.g.
// alphabetical sort inside the fake) would silently break rankers.
func TestEmbed_PreservesOrder(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	texts := []string{"first dog", "second car", "third house"}
	forward, err := e.Embed(ctx, texts)
	if err != nil {
		t.Fatalf("Embed(forward): %v", err)
	}
	// Reversed input → reversed output.
	rev := make([]string, len(texts))
	for i, s := range texts {
		rev[len(texts)-1-i] = s
	}
	backward, err := e.Embed(ctx, rev)
	if err != nil {
		t.Fatalf("Embed(reversed): %v", err)
	}
	for i := range texts {
		assertBitIdentical(t, forward[i], backward[len(texts)-1-i])
	}
}

// TestEmbedOne_DimensionMatchesStoreConstant is the acceptance-
// criterion pin: the fake's dimension is asserted against the
// single source of truth (store.EmbeddingDim), NOT a duplicated
// 1024 literal. If the vec0 schema's dimension ever changes, the
// fake must follow — and this test forces the check to happen in
// one place.
func TestEmbedOne_DimensionMatchesStoreConstant(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	v, err := e.EmbedOne(context.Background(), "any text")
	if err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	if len(v) != store.EmbeddingDim {
		t.Fatalf("dim = %d, want store.EmbeddingDim = %d",
			len(v), store.EmbeddingDim)
	}
}

// TestProbe_ReportsDimensionFromStoreConstant likewise pins the
// probed dimension to the shared constant. Fake.Probe never errors
// (there is no backend), so the assertion is straightforward.
func TestProbe_ReportsDimensionFromStoreConstant(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, err := e.Probe(context.Background())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if got.Dim != store.EmbeddingDim {
		t.Fatalf("Probe.Dim = %d, want %d", got.Dim, store.EmbeddingDim)
	}
	if got.ModelID == "" {
		t.Fatal("Probe.ModelID = \"\", want a stable fake identity")
	}
	// A specific stable identity: unit-tier tests exercise the
	// active-model-ID plumbing under this exact string.
	if got.ModelID != ModelID {
		t.Fatalf("Probe.ModelID = %q, want %q", got.ModelID, ModelID)
	}
}

// TestEmbedOne_Finite asserts every output element is a finite
// float (no NaN, no ±Inf). A single NaN would corrupt a vec0 index
// silently — this is the smoke alarm.
func TestEmbedOne_Finite(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	texts := []string{
		"",  // empty text — only hash component
		" ", // whitespace — no tokens
		"dog",
		"dog cat bird car truck plane house bridge tower",
		"totally unrelated wording without a single concept keyword",
		"Mixed CASE and Punct-uation! and: symbols?",
	}
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		for i, x := range v {
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				t.Fatalf("EmbedOne(%q)[%d] = %v (not finite)", txt, i, x)
			}
		}
	}
}

// TestEmbedOne_NonZero asserts no input embeds to the zero vector.
// The design guarantees this via the hash component; a regression
// (e.g. dropping the hash tail for "unknown" texts) would cause
// texts with no concept matches to collapse to zero and break
// cosine similarity.
func TestEmbedOne_NonZero(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// "empty concept" texts are the interesting case — no basis
	// vector contributes, so only the hash tail keeps them from
	// being zero.
	texts := []string{
		"",
		"nothing here",
		"words that match no concept in the table today",
		"aaaaaaaa",
	}
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		if isZero(v) {
			t.Fatalf("EmbedOne(%q) = zero vector; hash component missing?", txt)
		}
	}
}

// TestEmbedOne_DistinctInputsDistinctVectors asserts different
// inputs produce different vectors — even when they share the same
// concept activation set (the hash tail is the tiebreaker).
func TestEmbedOne_DistinctInputsDistinctVectors(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// Deliberately construct several pairs:
	//   - one concept vs. another concept
	//   - same concept set, different surface text (tie broken by hash)
	//   - no concepts, different surface text (hash-only)
	pairs := [][2]string{
		{"dog", "car"},
		{"dog barks", "dog runs"}, // same concept "animal", different text
		{"random alpha", "random beta"},
		{"", "a"},
	}
	for _, p := range pairs {
		a, err := e.EmbedOne(context.Background(), p[0])
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", p[0], err)
		}
		b, err := e.EmbedOne(context.Background(), p[1])
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", p[1], err)
		}
		if bitIdentical(a, b) {
			t.Fatalf("EmbedOne(%q) == EmbedOne(%q); distinct inputs must yield distinct vectors",
				p[0], p[1])
		}
	}
}

// TestEmbedOne_Normalized verifies the output is L2-normalised
// (norm ≈ 1). Downstream cosine similarity depends on this — the
// vec0 store also stores unit vectors — and a regression that
// dropped the final normalise call would go unnoticed until a
// ranker suite produced surprising numbers.
func TestEmbedOne_Normalized(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	texts := []string{"dog", "no concepts here", "bridge car house"}
	const eps = 1e-5
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		var sum float64
		for _, x := range v {
			sum += float64(x) * float64(x)
		}
		if math.Abs(math.Sqrt(sum)-1.0) > eps {
			t.Errorf("EmbedOne(%q) norm = %v, want ≈ 1", txt, math.Sqrt(sum))
		}
	}
}

// TestEmbed_EmptyBatchIsProgrammerError verifies the fake's batch
// path validates its input consistently with the TEI client — an
// empty batch is a programmer error, not a backend error.
func TestEmbed_EmptyBatchIsProgrammerError(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := e.Embed(context.Background(), nil); err == nil {
		t.Fatal("Embed(nil) returned nil error")
	}
}

// TestEmbedOne_NoNetwork asserts nothing about the fake talks to
// the network. There is no backend to speak to, so the strongest
// version of this test is a compile-time property: the fake
// package must not import net/http, net, or net/url. Because we
// cannot easily reflect on imports from a Go test file, we
// approximate by asserting successful calls with the default
// PATH/HTTP_PROXY environment perturbed. Anything that tries to
// reach the network under this configuration will surface as a
// dial failure, but the fake succeeds — so no dial was attempted.
//
// (The one-line grep-audit lives in the package documentation:
// nothing outside internal/embed/tei may speak HTTP for embeddings.)
func TestEmbedOne_NoNetwork(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := e.EmbedOne(context.Background(), "text"); err != nil {
		t.Fatalf("EmbedOne under blocked proxy env: %v — network path suspected", err)
	}
	if _, err := e.Probe(context.Background()); err != nil {
		t.Fatalf("Probe under blocked proxy env: %v — network path suspected", err)
	}
}

// TestNew_NilTable and TestNew_EmptyTable pin the constructor's
// input validation. Errors here are programmer errors, not
// backend errors.
func TestNew_NilTable(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("New(nil) returned nil error")
	}
}

func TestNew_EmptyTable(t *testing.T) {
	// NewConceptTable rejects an empty map, so we reach into the
	// zero value directly.
	if _, err := New(&ConceptTable{}); err == nil {
		t.Fatal("New(empty) returned nil error")
	}
}

// --- helpers ---

// bitIdentical reports whether a and b agree bit-for-bit.
func bitIdentical(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			return false
		}
	}
	return true
}

// assertBitIdentical fails t if a and b differ.
func assertBitIdentical(t *testing.T, a, b []float32) {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("vectors differ in length: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			t.Fatalf("vectors differ at index %d: %v vs %v (bits %#x vs %#x)",
				i, a[i], b[i], math.Float32bits(a[i]), math.Float32bits(b[i]))
		}
	}
}

// isZero reports whether every element of v is exactly 0.
func isZero(v []float32) bool {
	for _, x := range v {
		if x != 0 {
			return false
		}
	}
	return true
}
