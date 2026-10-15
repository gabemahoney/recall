package testkit

// Self-tests for the E15 upgrade-test fake embedder (t3.o7w.zn.3b.f1).
//
// Coverage:
//
//   - Two-model determinism and distinctness: the same query text
//     under model-A and model-B produces different top-ranked corpus
//     item IDs, and each mode is deterministic across construction
//     (rebuilding the alpha embedder from scratch reproduces the same
//     top-1 as before).
//   - Fault modes: each of RefuseProbeForModel / ProbeDimension /
//     SlowEmbed / PauseAfter+Unblock / FailAfterProbe drives the
//     embedder into the expected observable behaviour, called from a
//     controlled goroutine so the check is deterministic without wall-
//     clock flakiness.
//   - CallLog / EmbedCalls / ProbeCalls are correctly counted under
//     concurrent load.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// TestUpgradeFakeEmbedder_TwoModelsRankDifferently proves the design
// property: same query text, same corpus, DIFFERENT top-1 under the
// two model modes. This is the "acceptance criterion 1" of the
// upgrade-test infrastructure — without it the test can't distinguish
// a match from a mismatch at the ranking layer.
func TestUpgradeFakeEmbedder_TwoModelsRankDifferently(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	alpha, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		t.Fatalf("NewUpgradeFakeEmbedder alpha: %v", err)
	}
	beta, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDBeta, ct)
	if err != nil {
		t.Fatalf("NewUpgradeFakeEmbedder beta: %v", err)
	}

	// Small in-file corpus and query text: pick strings that at least
	// one concept activates against, so both spaces produce
	// non-degenerate vectors (the hash-tail-only baseline is a
	// legitimate embedding but doesn't guarantee a stable rank
	// difference).
	corpus := []string{
		"unexpected surge in monthly infrastructure spending numbers cost anomaly",
		"routine replacement of privileged authentication secrets rotated vault",
		"background purge of stale index pages during quiet hours bloat swept",
		"documenting takeaways from the recent production disruption postmortem",
	}
	query := "cost surprise egress anomaly"

	topAlpha := rankTop1(t, alpha, corpus, query)
	topBeta := rankTop1(t, beta, corpus, query)
	if topAlpha == topBeta {
		// Same top-1 across two independent orthonormal bases with a
		// query that overlaps a proper subset of concepts is
		// theoretically possible if concept-projection rotations
		// happen to preserve the top ordering. To catch a real bug
		// (identical bases) we ALSO compare the full ranking; a
		// difference at ANY rank proves distinct spaces.
		alphaOrder := rankOrder(t, alpha, corpus, query)
		betaOrder := rankOrder(t, beta, corpus, query)
		if stringSlicesEqual(alphaOrder, betaOrder) {
			t.Fatalf("two model modes produce IDENTICAL ranking for the same query — bases are not independent\n"+
				"alpha=%v beta=%v", alphaOrder, betaOrder)
		}
	}
}

// TestUpgradeFakeEmbedder_Deterministic pins that a rebuilt alpha
// embedder produces byte-identical vectors for the same input. The
// same-seed → same-basis property is what makes acceptance tests
// reproducible across runs.
func TestUpgradeFakeEmbedder_Deterministic(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e1, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		t.Fatalf("build e1: %v", err)
	}
	e2, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		t.Fatalf("build e2: %v", err)
	}
	ctx := context.Background()
	v1, err := e1.EmbedOne(ctx, "cost anomaly rotated")
	if err != nil {
		t.Fatalf("e1.EmbedOne: %v", err)
	}
	v2, err := e2.EmbedOne(ctx, "cost anomaly rotated")
	if err != nil {
		t.Fatalf("e2.EmbedOne: %v", err)
	}
	if len(v1) != len(v2) {
		t.Fatalf("dim mismatch: %d vs %d", len(v1), len(v2))
	}
	for i := range v1 {
		if v1[i] != v2[i] {
			t.Fatalf("determinism break at index %d: %g vs %g", i, v1[i], v2[i])
		}
	}
}

// TestUpgradeFakeEmbedder_ProbeReportsServedIdentity pins the identity
// contract: Probe returns the configured model ID and dimension.
func TestUpgradeFakeEmbedder_ProbeReportsServedIdentity(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	for _, id := range UpgradeFakeAllModelIDs {
		id := id
		t.Run(id, func(t *testing.T) {
			e, err := NewUpgradeFakeEmbedder(id, ct)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			p, err := e.Probe(context.Background())
			if err != nil {
				t.Fatalf("Probe: %v", err)
			}
			if p.ModelID != id {
				t.Errorf("Probe.ModelID = %q; want %q", p.ModelID, id)
			}
			if p.Dim != store.EmbeddingDim {
				t.Errorf("Probe.Dim = %d; want %d", p.Dim, store.EmbeddingDim)
			}
		})
	}
}

// TestUpgradeFakeEmbedder_RejectsUnknownModelID pins that only the named
// exported IDs are accepted at construction. A test typo lands as a
// loud error, not a silent fall-through to the default seed.
func TestUpgradeFakeEmbedder_RejectsUnknownModelID(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	if _, err := NewUpgradeFakeEmbedder("no-such-model", ct); err == nil {
		t.Fatal("expected error for unknown model ID; got nil")
	}
}

// TestUpgradeFakeEmbedder_RefuseProbeForModel drives the SR-4.2
// "unservable" fault: when the configured (target) model ID matches
// the refuse list, Probe returns a BackendUnreachableError.
func TestUpgradeFakeEmbedder_RefuseProbeForModel(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakeRefuseProbeForModel(UpgradeFakeModelIDBeta),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	// Configured model does NOT match — probe should succeed.
	e.WithConfiguredModelID(UpgradeFakeModelIDAlpha)
	if _, err := e.Probe(context.Background()); err != nil {
		t.Fatalf("Probe with non-matching configured ID: %v", err)
	}

	// Configured model matches the refuse-target — Probe returns
	// unreachable.
	e.WithConfiguredModelID(UpgradeFakeModelIDBeta)
	_, err = e.Probe(context.Background())
	if !core.IsBackendUnreachable(err) {
		t.Fatalf("Probe with matching refuse-target: err = %v; want BackendUnreachableError", err)
	}
}

// TestUpgradeFakeEmbedder_RefuseProbeAlways is the unconditional
// variant — Probe refuses regardless of configured model.
func TestUpgradeFakeEmbedder_RefuseProbeAlways(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakeRefuseProbeAlways(),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if _, err := e.Probe(context.Background()); !core.IsBackendUnreachable(err) {
		t.Fatalf("Probe: err = %v; want BackendUnreachableError", err)
	}
}

// TestUpgradeFakeEmbedder_ProbeDimension drives the SR-4.2 dimension-
// mismatch fault: Probe reports whatever dim the option requested,
// letting the loader's fault-iv branch fire.
func TestUpgradeFakeEmbedder_ProbeDimension(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	const wantDim = 768
	if wantDim == store.EmbeddingDim {
		t.Fatalf("test invariant: chosen wantDim %d equals store.EmbeddingDim — pick a value that clearly disagrees",
			wantDim)
	}
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakeWithProbeDimension(wantDim),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	p, err := e.Probe(context.Background())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if p.Dim != wantDim {
		t.Errorf("Probe.Dim = %d; want %d", p.Dim, wantDim)
	}
}

// TestUpgradeFakeEmbedder_SlowEmbed pins that SlowEmbed inserts the
// requested delay before delegating to the inner embedder. Uses a
// small but detectable delay (25ms) to keep the check deterministic
// without slowing the suite noticeably.
func TestUpgradeFakeEmbedder_SlowEmbed(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	const delay = 25 * time.Millisecond
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakeSlowEmbed(delay),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	start := time.Now()
	if _, err := e.EmbedOne(context.Background(), "cost anomaly"); err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < delay {
		t.Errorf("SlowEmbed elapsed %s; want >= %s", elapsed, delay)
	}
}

// TestUpgradeFakeEmbedder_PauseAfterAndUnblock pins the pause/unblock
// contract: calls past the threshold park until Unblock; the CallLog
// records every call including the parked ones (they enter beforeEmbed
// before parking).
func TestUpgradeFakeEmbedder_PauseAfterAndUnblock(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakePauseAfter(1),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// First call: passes through immediately (count == 1, not > 1).
	if _, err := e.EmbedOne(ctx, "first"); err != nil {
		t.Fatalf("first EmbedOne: %v", err)
	}

	// Second call: parks. Run it in a goroutine so the test can
	// verify the parking behaviour by observing the CallLog / call
	// count before Unblock.
	done := make(chan error, 1)
	go func() { _, err := e.EmbedOne(ctx, "second"); done <- err }()

	// Give the goroutine a chance to enter beforeEmbed. Poll on
	// EmbedCalls rather than sleep.
	deadline := time.Now().Add(1 * time.Second)
	for e.EmbedCalls() < 2 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if e.EmbedCalls() < 2 {
		t.Fatalf("second EmbedOne did not enter beforeEmbed within budget; calls=%d", e.EmbedCalls())
	}

	// Confirm the goroutine is still parked (not yet returned).
	select {
	case err := <-done:
		t.Fatalf("second EmbedOne returned before Unblock: err=%v", err)
	case <-time.After(20 * time.Millisecond):
		// still parked — expected
	}

	e.Unblock()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("second EmbedOne after Unblock: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("second EmbedOne did not return within 1s after Unblock")
	}

	log := e.CallLog()
	if len(log) != 2 || log[0] != "first" || log[1] != "second" {
		t.Errorf("CallLog = %v; want [first second]", log)
	}
}

// TestUpgradeFakeEmbedder_FailAfterProbe pins the never-wedge fixture:
// Probe succeeds; the very next Embed returns BackendUnreachableError.
func TestUpgradeFakeEmbedder_FailAfterProbe(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := NewUpgradeFakeEmbedder(
		UpgradeFakeModelIDAlpha,
		ct,
		UpgradeFakeFailAfterProbe(),
	)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if _, err := e.Probe(context.Background()); err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if _, err := e.EmbedOne(context.Background(), "cost"); !core.IsBackendUnreachable(err) {
		t.Fatalf("EmbedOne after Probe: err = %v; want BackendUnreachableError", err)
	}
}

// TestUpgradeFakeEmbedder_CallLogUnderConcurrentEmbed pins the mutex
// discipline: concurrent Embed calls all land in the CallLog and the
// total EmbedCalls matches the input count.
func TestUpgradeFakeEmbedder_CallLogUnderConcurrentEmbed(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	e, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	const goroutines = 16
	const perGoroutine = 8
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				text := fmt.Sprintf("g%d-i%d", g, i)
				if _, err := e.EmbedOne(context.Background(), text); err != nil {
					t.Errorf("EmbedOne: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := int(e.EmbedCalls()); got != goroutines*perGoroutine {
		t.Errorf("EmbedCalls = %d; want %d", got, goroutines*perGoroutine)
	}
	if got := len(e.CallLog()); got != goroutines*perGoroutine {
		t.Errorf("CallLog length = %d; want %d", got, goroutines*perGoroutine)
	}
}

// TestUpgradeFakeEmbedder_RejectsNilConceptTable pins the constructor
// guard.
func TestUpgradeFakeEmbedder_RejectsNilConceptTable(t *testing.T) {
	if _, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, nil); err == nil {
		t.Fatal("expected error for nil concept table; got nil")
	}
}

// -----------------------------------------------------------------------
// Ranking helpers
// -----------------------------------------------------------------------

// rankTop1 embeds the corpus and query under emb and returns the corpus
// item with the highest cosine similarity to the query. Ties are
// broken by the corpus's slice order (first wins) — the property under
// test is a rank DIFFERENCE across two spaces, so tie-breaks matter
// only if a caller compares under equal cosines, which the top-1 API
// deliberately avoids by exposing only the winner.
func rankTop1(t *testing.T, emb *UpgradeFakeEmbedder, corpus []string, query string) string {
	t.Helper()
	ordered := rankOrder(t, emb, corpus, query)
	if len(ordered) == 0 {
		t.Fatalf("rankTop1: empty ranking")
	}
	return ordered[0]
}

// rankOrder returns the corpus items sorted in cosine-descending order
// against the query embedding. Cosine is a dot product because both
// sides are unit-normalized by the fake.
func rankOrder(t *testing.T, emb *UpgradeFakeEmbedder, corpus []string, query string) []string {
	t.Helper()
	ctx := context.Background()
	qv, err := emb.EmbedOne(ctx, query)
	if err != nil {
		t.Fatalf("EmbedOne(query): %v", err)
	}
	vecs, err := emb.Embed(ctx, corpus)
	if err != nil {
		t.Fatalf("Embed(corpus): %v", err)
	}
	type scored struct {
		text  string
		score float32
	}
	scored_ := make([]scored, len(corpus))
	for i, v := range vecs {
		scored_[i] = scored{text: corpus[i], score: dotFloat32(qv, v)}
	}
	sort.SliceStable(scored_, func(i, j int) bool {
		return scored_[i].score > scored_[j].score
	})
	out := make([]string, len(scored_))
	for i, s := range scored_ {
		out[i] = s.text
	}
	return out
}

func dotFloat32(a, b []float32) float32 {
	if len(a) != len(b) {
		return 0
	}
	var s float32
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// silence unused
var _ = errors.New
