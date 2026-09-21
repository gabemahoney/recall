package main

// b.rgh CLI table-trailer tests. The human table renderer (renderTable in
// render.go) must print a TRUTHFUL terminal marker: when a chain stopped
// because the delivery budget (max_total) was exhausted while matching
// items remain, it prints the "delivery budget ... more matching results
// exist" line instead of the old "--- (no more results)" marker that lied.
// Genuine completion still prints "--- (no more results)".
//
// Driven end-to-end through Execute (no --json) against a testkit state
// dir carrying the opt-in 110-item bulk channel, so the trailer is
// exercised on the real render path. renderTable is package-main and not
// callable directly from a test; the CLI e2e seam is how the existing
// table tests (query_lexical_e2e_test.go) exercise it, so this follows
// suit. Suffix BT keeps helper names distinct in this package.
//
// The exact trailer strings are asserted as substrings; they are the
// human-surface contract an operator reads, so pinning them guards the
// truthful-vs-lying distinction the fix introduced.

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// cursorFromJSONBT extracts the cursor from a --json page response,
// returning "" when the field is absent (terminal page). Fails loudly on
// unparsable output so a shape drift surfaces as a test error, not a
// silent empty cursor.
func cursorFromJSONBT(t *testing.T, stdout string) string {
	t.Helper()
	var page struct {
		Cursor *string `json:"cursor,omitempty"`
	}
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("cursorFromJSONBT: parse %q: %v", stdout, err)
	}
	if page.Cursor == nil {
		return ""
	}
	return *page.Cursor
}

// budgetReachedMarkerBT is the substring the budget-exhaustion trailer
// must contain (render.go). Kept partial so tabwriter/wrapping tweaks
// don't break the assertion — the load-bearing phrase is what matters.
const budgetReachedMarkerBT = "delivery budget"

// noMoreMarkerBT is the genuine-completion terminal marker.
const noMoreMarkerBT = "(no more results)"

// loadBulkCLIBT loads the corpus with the opt-in bulk channel into a
// state dir the CLI can reach via --state-dir.
func loadBulkCLIBT(t *testing.T) *testkit.Handle {
	t.Helper()
	return testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})
}

// TestQueryBudgetTrailer_ExhaustionPrintsTruthfulLine pins that a browse
// query whose matching population (110 bulk items) exceeds --max-total
// prints the truthful budget-reached trailer and NOT the "(no more
// results)" completion marker. This is the CLI half of the b.rgh
// truthful-truncation fix: pre-fix the table printed "--- (no more
// results)" here, actively asserting completion that was false.
func TestQueryBudgetTrailer_ExhaustionPrintsTruthfulLine(t *testing.T) {
	isolate(t)
	h := loadBulkCLIBT(t)

	// --max-total 20 << 110-item bulk population: budget exhausts first.
	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--k", "20",
		"--max-total", "20",
	)
	if code != 0 {
		t.Fatalf("budget-exhaustion query: exit %d. stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, budgetReachedMarkerBT) {
		t.Fatalf("budget-exhausted table must print the truthful %q trailer; got:\n%s", budgetReachedMarkerBT, stdout)
	}
	if strings.Contains(stdout, noMoreMarkerBT) {
		t.Fatalf("budget-exhausted table must NOT print the lying %q completion marker; got:\n%s", noMoreMarkerBT, stdout)
	}
}

// TestQueryBudgetTrailer_CompletionPrintsNoMoreResults pins the other
// side: a chain that genuinely completes (max_total generous enough to
// deliver the whole bulk population) prints the "(no more results)" marker
// on its TERMINAL page and NOT the budget-reached line. The terminal page
// is reached by walking the cursor chain — a browse page is capped at
// MaxK (50) rows, below the 110-item population, so the whole population
// never fits one page; genuine completion is a property of the chain's
// end, not a single call.
func TestQueryBudgetTrailer_CompletionPrintsNoMoreResults(t *testing.T) {
	isolate(t)
	h := loadBulkCLIBT(t)

	// Walk the chain via --json to find the cursor that PRODUCES the
	// terminal page (i.e. the page whose own response carries no cursor).
	// A generous max_total means the chain ends on corpus exhaustion, not
	// budget. terminalCursor is the last non-empty cursor seen.
	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--k", "50",
		"--max-total", "500",
		"--json",
	)
	if code != 0 {
		t.Fatalf("completion page 1: exit %d. stderr=%q", code, stderr)
	}
	cursor := cursorFromJSONBT(t, stdout)
	if cursor == "" {
		t.Fatalf("setup: population (%d) must exceed one MaxK page so a chain exists", testkit.BulkNoiseItemCount)
	}
	terminalCursor := ""
	for pages := 0; ; pages++ {
		cj, jout, jerr := run(t,
			"--state-dir", h.StateDir,
			"query",
			"--cursor", cursor,
			"--json",
		)
		if cj != 0 {
			t.Fatalf("completion json page: exit %d. stderr=%q", cj, jerr)
		}
		next := cursorFromJSONBT(t, jout)
		if next == "" {
			terminalCursor = cursor // this cursor produced the terminal page
			break
		}
		cursor = next
		if pages > testkit.BulkNoiseItemCount+10 {
			t.Fatalf("walk did not terminate")
		}
	}

	// Render the terminal page as a TABLE and assert the trailer.
	ct, tableOut, terr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", terminalCursor,
	)
	if ct != 0 {
		t.Fatalf("completion terminal table page: exit %d. stderr=%q", ct, terr)
	}

	if !strings.Contains(tableOut, noMoreMarkerBT) {
		t.Fatalf("genuine-completion terminal table must print %q; got:\n%s", noMoreMarkerBT, tableOut)
	}
	if strings.Contains(tableOut, budgetReachedMarkerBT) {
		t.Fatalf("genuine-completion terminal table must NOT print the %q trailer; got:\n%s", budgetReachedMarkerBT, tableOut)
	}
}
