package acceptance

// Scope of this file: the E3 twin of queries_lexical_test.go. It
// dynamically enumerates every shipped semantic entry under
// testkit/testdata/queries/semantic/, runs each through the shared
// testkit runner against a corpus loaded with the fake embedder and
// a fully-drained embed queue, and asserts all pass — including the
// default-mode entry (mode omitted → core.Query.resolveMode maps
// text+Unspecified to semantic). Coverage guards enforce ≥1 positive-
// filter entry, ≥1 expected-empty entry, and ≥1 default-mode (mode
// omitted, text present) entry so a fixture drop that regressed any
// of the three flavors would trip here rather than silently deflate
// the E3 gate.
//
// The suite deliberately uses testkit.EmbedderFake + DrainFull only —
// the unit tier runs with no TEI process and no GPU. The env-gated
// real-TEI smoke test lives elsewhere (internal/embed/tei) and stays
// out of this file.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// loadSemanticHandle builds the Handle every semantic acceptance
// subtest shares: fake embedder wired from testkit's canonical concept
// table + Options.Drain=DrainFull so the vec0 index carries every
// corpus item's vector before the first query fires. Extracted as a
// helper because every semantic-acceptance test needs exactly this
// shape and a copy/paste would drift.
func loadSemanticHandle(t *testing.T) *testkit.Handle {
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

// TestAcceptance_AllSemanticQueriesPass is the E3 release-gate form of
// the "semantic entries pass" criterion. It runs every shipped entry
// under testkit/testdata/queries/semantic/ as a t.Run subtest so a
// single failure names the exact entry and its file:line origin
// without masking the rest.
func TestAcceptance_AllSemanticQueriesPass(t *testing.T) {
	t.Parallel()
	h := loadSemanticHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "semantic")
	if len(entries) == 0 {
		t.Fatalf("no semantic entries loaded — either the fixture directory regressed or category-name drift")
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

// TestAcceptance_SemanticCoverage_PositiveFilter enforces the E3
// criterion that at least one shipped semantic entry drives its query
// with a non-empty filter (proving the pre-filter composes with
// semantic ranking). Enumerating shipped entries dynamically means a
// later consolidation that dropped every filtered entry would trip
// here rather than silently reducing coverage.
func TestAcceptance_SemanticCoverage_PositiveFilter(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t) // filter-shape audit needs no embedder
	entries := testkit.LoadQueriesInCategory(t, h, "semantic")
	for _, e := range entries {
		if entryFilterIsNonEmpty(e) {
			return
		}
	}
	t.Fatalf("no shipped semantic entry carries a positive filter — E3 acceptance requires ≥1")
}

// TestAcceptance_SemanticCoverage_ExpectedEmpty enforces the E3
// criterion that at least one shipped semantic entry expects an empty
// result. The runner treats ordering=empty as a real pass (empty in →
// empty out), not a vacuous skip; this guard makes the invariant
// explicit so a removal is caught.
func TestAcceptance_SemanticCoverage_ExpectedEmpty(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "semantic")
	for _, e := range entries {
		if e.Expected.Ordering == testkit.OrderingEmpty {
			return
		}
	}
	t.Fatalf("no shipped semantic entry uses ordering=empty — E3 acceptance requires ≥1")
}

// TestAcceptance_SemanticCoverage_DefaultMode enforces the sentinel-
// removal pin: at least one shipped semantic entry MUST omit the mode
// field entirely so the default-mode resolution (text + Unspecified →
// semantic) is exercised end-to-end by the acceptance runner. If the
// sentinel ever comes back or the default flips to a different mode,
// TestAcceptance_AllSemanticQueriesPass will fail on that entry — and
// this guard makes sure such an entry is actually present to be run.
func TestAcceptance_SemanticCoverage_DefaultMode(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "semantic")
	for _, e := range entries {
		if e.Mode == coretype.RetrievalModeUnspecified {
			return
		}
	}
	t.Fatalf("no shipped semantic entry omits mode (Unspecified) — E3 acceptance requires ≥1 to lock the default-mode sentinel-removal")
}

// TestAcceptance_SemanticExpectedEmptyIsRealPass complements the
// coverage guard above by asserting the runner treats every shipped
// ordering=empty semantic entry as a real pass under the fake tier —
// not a skip and not a mystery failure. The all-entries-pass suite
// already covers this implicitly per entry; this test surfaces the
// contract as its own named subtest so a future runner-behavior
// regression (e.g. flipping to "no envelopes = fail") is caught with
// a diagnostic that names the empty-case contract by name.
func TestAcceptance_SemanticExpectedEmptyIsRealPass(t *testing.T) {
	t.Parallel()
	h := loadSemanticHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "semantic")
	ctx := context.Background()
	ran := 0
	for _, e := range entries {
		if e.Expected.Ordering != testkit.OrderingEmpty {
			continue
		}
		ran++
		res := testkit.RunEntry(ctx, h, e)
		if !res.Passed {
			t.Errorf("expected-empty entry %q must PASS on empty result: %s",
				e.Name, res.FailureMessage)
		}
		if len(res.Envelopes) != 0 {
			t.Errorf("expected-empty entry %q returned %d envelope(s) — the runner masked a real result as pass",
				e.Name, len(res.Envelopes))
		}
	}
	if ran == 0 {
		t.Fatalf("no ordering=empty semantic entry ran — coverage guard should have caught this earlier")
	}
}
