// Package acceptance holds the top-level SR-10.3 acceptance suite.
//
// Placement rationale: SR-10.3 wants the release-gate acceptance form
// to live outside the packages that ship the runner and fixtures so
// it exercises the same external surface a downstream user would.
// Every fixture, constant, and runner is reached through testkit's
// exported API; this package holds no corpus knowledge of its own
// (SR-10.1 forbids it, and the lint enforces it).
//
// Scope of this file: dynamically enumerate every shipped lexical
// entry under testkit/testdata/queries/lexical/, run each through
// the shared runner against a freshly-loaded corpus, and assert all
// pass. The suite also verifies the shipped set contains at least
// one positive-filter entry and at least one expected-empty entry
// per the E2 acceptance criteria — a fixture drop that regressed
// either flavor would silently deflate this gate otherwise.
package acceptance

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestAcceptance_AllLexicalQueriesPass is the E2 release-gate form of
// the "lexical entries pass" criterion. It runs every entry, per-entry
// as a t.Run subtest, so a single failure names the exact entry and
// its file:line origin without masking the rest.
func TestAcceptance_AllLexicalQueriesPass(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "lexical")
	if len(entries) == 0 {
		t.Fatalf("no lexical entries loaded — either the embed layer regressed or category-name drift")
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

// TestAcceptance_LexicalCoverage_PositiveFilter enforces the E2
// criterion that at least one shipped lexical entry drives its query
// with a non-empty filter (proving the pre-filter / positive-filter
// path). Enumerating shipped entries dynamically means a later
// consolidation that dropped every filtered entry would trip here
// rather than silently reducing coverage.
func TestAcceptance_LexicalCoverage_PositiveFilter(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "lexical")
	for _, e := range entries {
		if entryFilterIsNonEmpty(e) {
			return
		}
	}
	t.Fatalf("no shipped lexical entry carries a positive filter — E2 acceptance requires ≥1")
}

// TestAcceptance_LexicalCoverage_ExpectedEmpty enforces the E2
// criterion that at least one shipped lexical entry expects an empty
// result (the "negative case" / "token absent" flavor). Two shipped
// today (negative-filter + token-absent) — this guard makes the
// invariant explicit so a removal is caught.
func TestAcceptance_LexicalCoverage_ExpectedEmpty(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t)
	entries := testkit.LoadQueriesInCategory(t, h, "lexical")
	for _, e := range entries {
		if e.Expected.Ordering == testkit.OrderingEmpty {
			return
		}
	}
	t.Fatalf("no shipped lexical entry uses ordering=empty — E2 acceptance requires ≥1")
}

// entryFilterIsNonEmpty returns true when the entry carries at least
// one non-zero filter dimension. Cheaper than reflect and clearer at
// the call site.
func entryFilterIsNonEmpty(e testkit.QueryEntry) bool {
	f := e.FilterSpec
	if f.Source != "" || f.Scope != "" || f.Author != "" {
		return true
	}
	if !f.After.IsZero() || !f.Before.IsZero() {
		return true
	}
	if len(f.Pairs) > 0 {
		return true
	}
	return false
}
