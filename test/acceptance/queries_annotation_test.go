package acceptance

// Scope of this file: the E9 twin of queries_lexical_test.go and
// queries_semantic_test.go. It dynamically enumerates every shipped
// annotation entry under testkit/testdata/queries/annotation/, runs
// each through the shared testkit runner against a corpus loaded with
// the fake embedder and a fully-drained embed queue (the shipped set
// includes a semantic+tag entry that needs both), and asserts all
// pass. Coverage guards make the release-gate posture explicit: at
// least one setup-annotations-carrying entry, at least one expected-
// empty entry (the negative, evaluated as a real pass not a vacuous
// skip), and at least one empty-value key-exists entry so a fixture
// drop that regressed any of the three flavors trips here rather than
// silently deflating the E9 gate.
//
// The suite uses testkit.EmbedderFake + DrainFull only — the unit
// tier runs with no TEI process. Setup routes through the REAL
// core.Annotate op inside the runner (see testkit/queryrunner.go), so
// a semantic+tag entry's tag is written before the semantic query
// executes.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// loadAnnotationHandle mirrors loadSemanticHandle in
// queries_semantic_test.go — the annotation category ships a semantic
// entry that needs a fake embedder + a fully-drained queue. Building a
// single handle per test keeps the setup writes from one entry from
// leaking into another's assertions (setup steps are idempotent per
// core.AttachAnnotations, but a per-entry fresh handle would double
// the wall-clock and the shared handle already matches how a real
// operator drives the release gate).
func loadAnnotationHandle(t *testing.T) *testkit.Handle {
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

// TestAcceptance_AllAnnotationQueriesPass is the E9 release-gate form
// of the "annotation entries pass" criterion. Runs every shipped entry
// under testkit/testdata/queries/annotation/ as its own t.Run subtest
// so a single failure names the exact entry and its file:line origin.
func TestAcceptance_AllAnnotationQueriesPass(t *testing.T) {
	t.Parallel()
	h := loadAnnotationHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
	if len(entries) == 0 {
		t.Fatalf("no annotation entries loaded — either the fixture directory regressed or category-name drift")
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

// TestAcceptance_AnnotationCoverage_SetupStepPresent enforces the E9
// criterion that at least one shipped entry carries a setup_annotations
// block. Without at least one such entry the acceptance suite would
// silently degrade into "browse pair-filter smoke test", masking a
// regression that dropped the setup-write dimension entirely.
func TestAcceptance_AnnotationCoverage_SetupStepPresent(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
	for _, e := range entries {
		if len(e.SetupAnnotations) > 0 {
			return
		}
	}
	t.Fatalf("no shipped annotation entry carries a setup_annotations block — E9 acceptance requires ≥1")
}

// TestAcceptance_AnnotationCoverage_ExpectedEmpty enforces the E9
// criterion that at least one shipped annotation entry expects an
// empty result (the PRD's "value no item carries → empty" branch).
// Paired with the runner's ordering=empty semantics — empty in →
// empty out is a real pass, not a skip.
func TestAcceptance_AnnotationCoverage_ExpectedEmpty(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
	for _, e := range entries {
		if e.Expected.Ordering == testkit.OrderingEmpty {
			return
		}
	}
	t.Fatalf("no shipped annotation entry uses ordering=empty — E9 acceptance requires ≥1")
}

// TestAcceptance_AnnotationCoverage_EmptyValueKeyExists enforces the
// SR-1.6 marker-reachability pin: at least one shipped entry drives a
// filter whose pair value is the empty string (the "key exists" marker
// form). A drop of this entry would leave the empty-value branch
// unexercised by the release gate.
func TestAcceptance_AnnotationCoverage_EmptyValueKeyExists(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
	for _, e := range entries {
		for _, p := range e.FilterSpec.Pairs {
			if p.Value == "" {
				return
			}
		}
	}
	t.Fatalf("no shipped annotation entry filters on a pair with empty value — E9 marker-reachability requires ≥1")
}

// TestAcceptance_AnnotationExpectedEmptyIsRealPass complements the
// coverage guard by asserting the runner treats every shipped
// ordering=empty annotation entry as a real pass — not a skip, not a
// mystery failure. Mirrors the semantic-test's identical guard so a
// runner-behavior regression is caught with a diagnostic that names
// the empty-case contract by name.
func TestAcceptance_AnnotationExpectedEmptyIsRealPass(t *testing.T) {
	t.Parallel()
	h := loadAnnotationHandle(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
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
		t.Fatalf("no ordering=empty annotation entry ran — coverage guard should have caught this earlier")
	}
}

// TestAcceptance_AnnotationKeyParityBranchExercised enforces the E9
// parity acceptance: at least one shipped annotation entry must
// exercise the SR-1.6 provenance-independence proof — a single filter
// pair whose expected set includes items from BOTH ingest-time
// metadata AND setup-annotated post-hoc rows. Without such an entry
// the runner's shared pair-evaluation path is not covered end-to-end.
func TestAcceptance_AnnotationKeyParityBranchExercised(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "annotation")
	for _, e := range entries {
		if len(e.SetupAnnotations) == 0 || len(e.Expected.Items) < 2 {
			continue
		}
		// Parity entry authors setup on one item and expects >=2 items
		// back — the second necessarily comes from ingest-time metadata.
		setupTargets := map[string]struct{}{}
		for _, s := range e.SetupAnnotations {
			setupTargets[s.Item] = struct{}{}
		}
		for _, want := range e.Expected.Items {
			if _, isSetupTarget := setupTargets[want]; !isSetupTarget {
				// This entry expects at least one item that setup
				// never annotated — it must be the ingest-time
				// provenance branch, so parity is exercised.
				return
			}
		}
	}
	t.Fatalf("no shipped annotation entry exercises the parity branch (setup + ingest-time metadata under one filter) — E9 acceptance requires ≥1")
}
