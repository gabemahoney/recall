package harness

// Report shape: per-category rollups, the rollup print lines, and legacy
// report decoding (bee b.55k, Task 1.3).
//
// Scope:
//   - Report.CategoryRollup as produced by RunAll: one entry per category,
//     every GradeOrder key present, counts matching that category's rows;
//     Report.Rollup still equals the all-results rollup and the per-grade
//     sum over categories; category_rollup / current_rank / stale_rank
//     serialize as documented (present when set, omitted otherwise).
//   - PrintReport: the `rollup:` line is pinned byte-for-byte in its
//     pre-b.55k format (no other test pins it), followed by exactly one
//     `rollup[<category>]:` line per category, sorted, bytes pinned; a
//     nil/empty CategoryRollup prints no per-category lines.
//   - A tracked legacy report (read in place, never written) decodes with
//     an empty CategoryRollup and zero ranks, and prints no per-category
//     lines.
//
// RunAll is driven through the real BatchSeam + stubBatchInvoker and the
// fake recall binary from force_max_total_test.go (every query receives
// the same fabricated page), so mixed grades across three categories —
// including current_decision rows and a batch-planner-failure F — come
// from the production grading path without live Claude or a corpus.
// What deliberately lives ELSEWHERE: GradeCurrentDecision's rule branches
// (grade_test.go), runner-level envelope ranking over chunk envelopes and
// the -force-max-total head (current_decision_run_test.go), and the
// legacy item_set re-grade (golden_regrade_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// rrTestPageSize is the number of single-constituent envelopes on the
// fabricated page every query receives; envelope i (0-based) carries
// ts[i], so ts[i] has envelope rank i+1.
const rrTestPageSize = 8

// rrTestAbsentTS is a ts no envelope on the page carries.
const rrTestAbsentTS = "1600000000.000000"

// rrTestRow is one query of the fixture run and its expected outcome.
type rrTestRow struct {
	q           Query
	entry       BatchOutputEntry
	wantGrade   string
	wantCurrent int // expected CurrentRank (0 = omitted)
	wantStale   int // expected StaleRank (0 = omitted)
}

// rrTestRows builds the fixture: three categories listed in NON-sorted
// order (zeta, alpha, mid) so the sorted print order is a real assertion,
// with A/B/C/F spread across item_set, content_check and current_decision.
func rrTestRows(ts []string) []rrTestRow {
	inv := "recall query deploy --mode lexical"
	row := func(id, cat string, exp Expected, grade string, cur, stale int) rrTestRow {
		return rrTestRow{
			q:           Query{ID: id, Category: cat, Question: "q " + id, Expected: exp},
			entry:       designatedEntry(id, inv),
			wantGrade:   grade,
			wantCurrent: cur,
			wantStale:   stale,
		}
	}
	rows := []rrTestRow{
		// zeta-sets (item_set, default tolerance, 8 delivered).
		row("z-exact", "zeta-sets", Expected{Kind: "item_set", ItemIDs: ts}, "A", 0, 0),
		row("z-near", "zeta-sets", Expected{Kind: "item_set", ItemIDs: ts[:7]}, "B", 0, 0), // 1 extra
		row("z-far", "zeta-sets", Expected{Kind: "item_set", ItemIDs: ts[:1]}, "C", 0, 0),  // 7 extras, recall 100%
		row("z-wrong", "zeta-sets", Expected{Kind: "item_set", ItemIDs: []string{rrTestAbsentTS}}, "F", 0, 0),
		// alpha-content (content_check over the page text "deploy rollback").
		row("a-all", "alpha-content", Expected{Kind: "content_check", MustContain: []string{"deploy"}}, "A", 0, 0),
		row("a-none", "alpha-content", Expected{Kind: "content_check", MustContain: []string{"absentterm"}}, "F", 0, 0),
		// mid-current (current_decision; ranks are 1-based envelope ranks).
		row("m-current-only", "mid-current", Expected{Kind: "current_decision", ItemIDs: ts[0:1]}, "A", 1, 0),
		row("m-stale-below", "mid-current", Expected{Kind: "current_decision", ItemIDs: ts[1:2], StaleItemIDs: ts[4:5]}, "B", 2, 5),
		row("m-stale-above", "mid-current", Expected{Kind: "current_decision", ItemIDs: ts[5:6], StaleItemIDs: ts[2:3]}, "C", 6, 3),
		row("m-stale-only", "mid-current", Expected{Kind: "current_decision", ItemIDs: []string{rrTestAbsentTS}, StaleItemIDs: ts[3:4]}, "F", 0, 4),
	}
	// Batch-planner failure (no designated invocation) on a current_decision
	// query whose labels WOULD rank if it had run: F with no ranks.
	fail := row("m-batch-fail", "mid-current", Expected{Kind: "current_decision", ItemIDs: ts[0:1], StaleItemIDs: ts[1:2]}, "F", 0, 0)
	fail.entry = noDesignationEntry("m-batch-fail")
	return append(rows, fail)
}

// rrTestWantCategoryRollup is the expected CategoryRollup for rrTestRows.
var rrTestWantCategoryRollup = map[string]map[string]int{
	"alpha-content": {"A": 1, "B": 0, "C": 0, "D": 0, "F": 1},
	"mid-current":   {"A": 1, "B": 1, "C": 1, "D": 0, "F": 2},
	"zeta-sets":     {"A": 1, "B": 1, "C": 1, "D": 0, "F": 1},
}

// rrTestWantRollup is the expected all-results Rollup for rrTestRows.
var rrTestWantRollup = map[string]int{"A": 3, "B": 2, "C": 2, "D": 0, "F": 4}

// rrTestWantPrintTail is the exact tail PrintReport must emit for the
// fixture run. Its first line is the `rollup:` line in the pre-b.55k
// format ("\nrollup:" then "  <G>=<n>" per GradeOrder grade, then "\n");
// the per-category lines follow, sorted, same two-space spacing.
const rrTestWantPrintTail = "\nrollup:  A=3  B=2  C=2  D=0  F=4\n" +
	"rollup[alpha-content]:  A=1  B=0  C=0  D=0  F=1\n" +
	"rollup[mid-current]:  A=1  B=1  C=1  D=0  F=2\n" +
	"rollup[zeta-sets]:  A=1  B=1  C=1  D=0  F=1\n"

// rrTestRun drives RunAll over the fixture and returns the report plus the
// rows it was built from.
func rrTestRun(t *testing.T) (*Report, []rrTestRow) {
	t.Helper()
	m := testManifest()
	bin := buildFakeRecall(t)
	pageJSON, byPermalink, ts := fakePage(t, rrTestPageSize, "deploy rollback")
	pagePath := writePageFile(t, pageJSON)

	rows := rrTestRows(ts)
	var queries []Query
	var entries []BatchOutputEntry
	for _, r := range rows {
		queries = append(queries, r.q)
		entries = append(entries, r.entry)
	}
	r := forceRunner(t, m, bin, pagePath, byPermalink, entries, 0)
	rep, err := r.RunAll(context.Background(), queries, testWriter{t})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if len(rep.Results) != len(rows) {
		t.Fatalf("RunAll returned %d results, want %d", len(rep.Results), len(rows))
	}
	return rep, rows
}

// TestReportRollup_RunAllCategoryRollup: every fixture row grades as
// designed (so the counts below are about the rollup, not the graders),
// CategoryRollup matches per category with all five grade keys, and
// Report.Rollup equals both the all-results rollup and the per-grade sum
// over categories.
func TestReportRollup_RunAllCategoryRollup(t *testing.T) {
	rep, rows := rrTestRun(t)

	for _, row := range rows {
		res := resultByID(t, rep, row.q.ID)
		if res.Grade != row.wantGrade {
			t.Errorf("%s: grade = %s (%s), want %s", row.q.ID, res.Grade, res.Reasoning, row.wantGrade)
		}
		if res.CurrentRank != row.wantCurrent || res.StaleRank != row.wantStale {
			t.Errorf("%s: ranks current=%d stale=%d, want current=%d stale=%d (%s)",
				row.q.ID, res.CurrentRank, res.StaleRank, row.wantCurrent, row.wantStale, res.Reasoning)
		}
	}
	// The batch-failure row must be a real SR-6 failure, not a graded miss.
	if fail := resultByID(t, rep, "m-batch-fail"); !strings.HasPrefix(fail.Reasoning, "batch planner:") || fail.Error == "" {
		t.Errorf("m-batch-fail: want a batch-planner failure F with an error; got reasoning %q error %q",
			fail.Reasoning, fail.Error)
	}

	if !reflect.DeepEqual(rep.CategoryRollup, rrTestWantCategoryRollup) {
		t.Errorf("CategoryRollup = %v, want %v", rep.CategoryRollup, rrTestWantCategoryRollup)
	}
	for cat, counts := range rep.CategoryRollup {
		if len(counts) != len(GradeOrder) {
			t.Errorf("CategoryRollup[%s] has %d keys, want all %d GradeOrder grades: %v",
				cat, len(counts), len(GradeOrder), counts)
		}
		for _, g := range GradeOrder {
			if _, ok := counts[g]; !ok {
				t.Errorf("CategoryRollup[%s] missing grade key %q", cat, g)
			}
		}
	}

	var grades []string
	for _, res := range rep.Results {
		grades = append(grades, res.Grade)
	}
	if !reflect.DeepEqual(rep.Rollup, Rollup(grades)) {
		t.Errorf("Rollup = %v, want the all-results rollup %v", rep.Rollup, Rollup(grades))
	}
	if !reflect.DeepEqual(rep.Rollup, rrTestWantRollup) {
		t.Errorf("Rollup = %v, want %v", rep.Rollup, rrTestWantRollup)
	}
	for _, g := range GradeOrder {
		sum := 0
		for _, counts := range rep.CategoryRollup {
			sum += counts[g]
		}
		if sum != rep.Rollup[g] {
			t.Errorf("grade %s: sum over categories = %d, Rollup = %d", g, sum, rep.Rollup[g])
		}
	}
}

// TestReportRollup_JSONShape: the marshalled report carries
// category_rollup equal to the struct value, and current_rank /
// stale_rank appear only where set (omitempty), never on item_set,
// content_check or batch-failure rows.
func TestReportRollup_JSONShape(t *testing.T) {
	rep, rows := rrTestRun(t)

	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	var decoded struct {
		CategoryRollup map[string]map[string]int `json:"category_rollup"`
		Results        []map[string]json.RawMessage
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if !bytes.Contains(raw, []byte(`"category_rollup":`)) {
		t.Fatalf("marshalled report has no category_rollup key: %s", raw)
	}
	if !reflect.DeepEqual(decoded.CategoryRollup, rrTestWantCategoryRollup) {
		t.Errorf("JSON category_rollup = %v, want %v", decoded.CategoryRollup, rrTestWantCategoryRollup)
	}

	byID := map[string]map[string]json.RawMessage{}
	for _, r := range decoded.Results {
		var id string
		if err := json.Unmarshal(r["query_id"], &id); err != nil {
			t.Fatalf("decode query_id: %v", err)
		}
		byID[id] = r
	}
	for _, row := range rows {
		fields, ok := byID[row.q.ID]
		if !ok {
			t.Fatalf("no JSON result for %s", row.q.ID)
		}
		for _, f := range []struct {
			key  string
			want int
		}{{"current_rank", row.wantCurrent}, {"stale_rank", row.wantStale}} {
			v, present := fields[f.key]
			if f.want == 0 {
				if present {
					t.Errorf("%s: %s = %s present, want omitted", row.q.ID, f.key, v)
				}
				continue
			}
			if string(v) != rrTestJSONInt(f.want) {
				t.Errorf("%s: %s = %s, want %d", row.q.ID, f.key, v, f.want)
			}
		}
	}
}

// rrTestJSONInt renders n the way encoding/json does.
func rrTestJSONInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

// TestReportRollup_PrintReport: PrintReport ends with the `rollup:` line
// in its pre-b.55k format followed by one `rollup[<category>]:` line per
// category in sorted order — the whole tail pinned byte-for-byte — and
// each appears exactly once.
func TestReportRollup_PrintReport(t *testing.T) {
	rep, _ := rrTestRun(t)

	var buf bytes.Buffer
	PrintReport(&buf, rep)
	out := buf.String()

	if !strings.HasSuffix(out, rrTestWantPrintTail) {
		t.Errorf("PrintReport tail mismatch.\nwant suffix:\n%q\ngot output:\n%q", rrTestWantPrintTail, out)
	}
	if n := strings.Count(out, "\nrollup:"); n != 1 {
		t.Errorf("rollup: line appears %d times, want 1:\n%s", n, out)
	}
	for cat := range rrTestWantCategoryRollup {
		if n := strings.Count(out, "rollup["+cat+"]:"); n != 1 {
			t.Errorf("rollup[%s]: line appears %d times, want 1:\n%s", cat, n, out)
		}
	}
	if n := strings.Count(out, "rollup["); n != len(rrTestWantCategoryRollup) {
		t.Errorf("%d rollup[...] lines, want %d:\n%s", n, len(rrTestWantCategoryRollup), out)
	}
}

// TestReportRollup_NoCategoryLines: a report without category rollups
// (nil, as categoryRollup returns for no results, or an empty map)
// prints the `rollup:` line in the pre-b.55k format and nothing after it,
// and a Report with no CategoryRollup omits category_rollup from JSON.
func TestReportRollup_NoCategoryLines(t *testing.T) {
	if got := categoryRollup(nil); got != nil {
		t.Errorf("categoryRollup(nil) = %v, want nil", got)
	}
	for _, tc := range []struct {
		name   string
		catRup map[string]map[string]int
	}{
		{"nil", nil},
		{"empty", map[string]map[string]int{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep := &Report{Rollup: Rollup(nil), CategoryRollup: tc.catRup}
			var buf bytes.Buffer
			PrintReport(&buf, rep)
			out := buf.String()
			const want = "\nrollup:  A=0  B=0  C=0  D=0  F=0\n"
			if !strings.HasSuffix(out, want) {
				t.Errorf("PrintReport tail: want suffix %q, got %q", want, out)
			}
			if strings.Contains(out, "rollup[") {
				t.Errorf("per-category line printed for %s CategoryRollup:\n%s", tc.name, out)
			}
			raw, err := json.Marshal(rep)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if bytes.Contains(raw, []byte("category_rollup")) {
				t.Errorf("%s CategoryRollup: JSON must omit category_rollup: %s", tc.name, raw)
			}
		})
	}
}

// TestReportRollup_LegacyReportDecode: a tracked pre-b.55k report (read
// in place via the golden test's strict decoder, never written) decodes
// into the extended Report with no CategoryRollup and zero ranks, and
// prints its `rollup:` line in the unchanged format with no per-category
// lines after it.
func TestReportRollup_LegacyReportDecode(t *testing.T) {
	rep := decodeGoldenReport(t, filepath.Join(goldenResultsDir, "b.h7s-groom-run1.json"))

	if len(rep.Results) == 0 {
		t.Fatal("legacy report decoded with no results")
	}
	if len(rep.CategoryRollup) != 0 {
		t.Errorf("legacy CategoryRollup = %v, want empty", rep.CategoryRollup)
	}
	for _, res := range rep.Results {
		if res.CurrentRank != 0 || res.StaleRank != 0 {
			t.Errorf("legacy row %s: ranks current=%d stale=%d, want 0/0",
				res.QueryID, res.CurrentRank, res.StaleRank)
		}
	}

	var buf bytes.Buffer
	PrintReport(&buf, &rep)
	out := buf.String()
	var want strings.Builder
	want.WriteString("\nrollup:")
	for _, g := range GradeOrder {
		want.WriteString("  " + g + "=" + rrTestJSONInt(rep.Rollup[g]))
	}
	want.WriteString("\n")
	if !strings.HasSuffix(out, want.String()) {
		t.Errorf("legacy PrintReport tail: want suffix %q, got %q", want.String(), out)
	}
	if strings.Contains(out, "rollup[") {
		t.Errorf("legacy report printed per-category lines:\n%s", out)
	}
}
