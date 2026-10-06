package acceptance

// SR-10.4 recency-entry runner gate (E16 t3.o7w.yr.sc.g1). Runs every
// shipped entry under testkit/testdata/queries/recency/ through the
// shared testkit runner and asserts all pass. Companion to
// queries_recency_test.go (which owns the reflect.DeepEqual no-op
// pins via a bespoke fixture) — this file drives the queries-file
// tier so the strengthened per-leg exact-order pin authored on
// recency/on_off_delta.jsonl is executed at the release-validation
// gate the same way pagination and chunking entries are.
//
// The runner internally dispatches recency_delta / recency_noop
// entries through the biased-vs-unbiased paired walk (see
// testkit.runRecencyEntry) with the SR-5.3 decay stage armed via
// core.QueryPage's HalfLifeDays plumbing — so a schema regression
// that let the decay stage fire when it shouldn't (or fail to fire
// when it should) surfaces here as a per-entry failure.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestAcceptance_AllRecencyQueriesPass drives every entry under
// testkit/testdata/queries/recency/ through the runner. Semantic
// entries under this category (the time_range_noop pin) need a
// full-drained fake embedder handle; lexical entries share the same
// handle without cost.
func TestAcceptance_AllRecencyQueriesPass(t *testing.T) {
	t.Parallel()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	entries := testkit.LoadQueriesInCategory(t, h, "recency")
	if len(entries) == 0 {
		t.Fatalf("no recency entries loaded — either the fixture directory regressed or category-name drift")
	}

	ctx := context.Background()
	for _, e := range entries {
		e := e
		t.Run(e.Name, func(t *testing.T) {
			res := testkit.RunEntry(ctx, h, e)
			if !res.Passed {
				t.Errorf("%s", res.FailureMessage)
			}
		})
	}
}
