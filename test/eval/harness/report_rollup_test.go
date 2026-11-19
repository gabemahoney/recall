package harness

// Report shape: planner protocol slips, per-category rollups and print lines.
//
// Scope:
//   - Report.CategoryRollup as produced by RunAll: exactly the expected
//     per-category counts with every GradeOrder key present; Report.Rollup
//     exactly the expected all-results rollup; category_rollup /
//     current_rank / stale_rank / full_constituents serialize as documented
//     (present when set, omitted otherwise).
//   - PrintReport: the `rollup:` line is pinned byte-for-byte in its
//     legacy format (no other test pins it), followed by exactly one
//     `rollup[<category>]:` line per category, sorted, bytes pinned; a
//     nil/empty CategoryRollup prints no per-category lines. RunAll and
//     PrintReport append the full grade only on executed decision rows;
//     the suffix is absent on other kinds and failures.
//
// RunAll is driven through the real BatchSeam + stubBatchInvoker and the
// fake recall binary from force_max_total_test.go (every query receives
// the same fabricated page), so mixed grades across three categories —
// including current_decision rows and planner/execution failures — come
// from the production grading path without live Claude or a corpus.
// What deliberately lives ELSEWHERE: GradeCurrentDecision's rule branches
// (grade_test.go), runner-level envelope ranking over chunk envelopes and
// the -force-max-total head, plus RunAll/PrintReport grade-gap lines
// (current_decision_run_test.go), and the
// legacy item_set re-grade and strict decode of tracked legacy reports
// (golden_regrade_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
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
	wantFull    bool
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
			wantFull:    exp.Kind == "current_decision",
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
	fail.wantFull = false
	// A valid plan with an unknown scope reaches Executor.Args and fails
	// execution before grading, despite labels that would otherwise rank.
	execFail := row("m-exec-fail", "mid-current", fail.q.Expected, "F", 0, 0)
	execFail.entry = designatedEntry("m-exec-fail", inv+" --scope no-such-channel")
	execFail.wantFull = false
	return append(rows, fail, execFail)
}

// rrTestWantCategoryRollup is the expected CategoryRollup for rrTestRows.
var rrTestWantCategoryRollup = map[string]map[string]int{
	"alpha-content": {"A": 1, "B": 0, "C": 0, "D": 0, "F": 1},
	"mid-current":   {"A": 1, "B": 1, "C": 1, "D": 0, "F": 3},
	"zeta-sets":     {"A": 1, "B": 1, "C": 1, "D": 0, "F": 1},
}

// rrTestWantRollup is the expected all-results Rollup for rrTestRows.
var rrTestWantRollup = map[string]int{"A": 3, "B": 2, "C": 2, "D": 0, "F": 5}

// rrTestWantPrintTail is the exact tail PrintReport must emit for the
// fixture run. Its first line is the `rollup:` line in the legacy
// format ("\nrollup:" then "  <G>=<n>" per GradeOrder grade, then "\n");
// the per-category lines follow, sorted, same two-space spacing.
const rrTestWantPrintTail = "\nrollup:  A=3  B=2  C=2  D=0  F=5\n" +
	"rollup[alpha-content]:  A=1  B=0  C=0  D=0  F=1\n" +
	"rollup[mid-current]:  A=1  B=1  C=1  D=0  F=3\n" +
	"rollup[zeta-sets]:  A=1  B=1  C=1  D=0  F=1\n"

// rrTestRun drives RunAll over the fixture and returns the report plus the
// rows it was built from and the run log.
func rrTestRun(t *testing.T) (*Report, []rrTestRow, string) {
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
	var log bytes.Buffer
	rep, err := r.RunAll(context.Background(), queries, &log)
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if len(rep.Results) != len(rows) {
		t.Fatalf("RunAll returned %d results, want %d", len(rep.Results), len(rows))
	}
	return rep, rows, log.String()
}

// TestReportRollup_RunAll drives RunAll over the fixture once and checks
// the resulting report in subtests.
func TestReportRollup_RunAll(t *testing.T) {
	rep, rows, log := rrTestRun(t)

	// CategoryRollup: every fixture row grades as designed (so the counts
	// are about the rollup, not the graders), and CategoryRollup (all five
	// grade keys per category) and Report.Rollup match exactly.
	t.Run("CategoryRollup", func(t *testing.T) {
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
		// The batch-failure row must be a real failure, not a graded miss.
		if fail := resultByID(t, rep, "m-batch-fail"); !strings.HasPrefix(fail.Reasoning, "batch planner:") || fail.Error == "" {
			t.Errorf("m-batch-fail: want a batch-planner failure F with an error; got reasoning %q error %q",
				fail.Reasoning, fail.Error)
		}
		if fail := resultByID(t, rep, "m-exec-fail"); fail.Reasoning != "query execution error" || !strings.Contains(fail.Error, "unknown channel") {
			t.Errorf("m-exec-fail: want an execution failure F with an unknown-channel error; got reasoning %q error %q",
				fail.Reasoning, fail.Error)
		}
		if !reflect.DeepEqual(rep.CategoryRollup, rrTestWantCategoryRollup) {
			t.Errorf("CategoryRollup = %v, want %v", rep.CategoryRollup, rrTestWantCategoryRollup)
		}
		if !reflect.DeepEqual(rep.Rollup, rrTestWantRollup) {
			t.Errorf("Rollup = %v, want %v", rep.Rollup, rrTestWantRollup)
		}
	})

	// JSONShape: the marshalled report carries category_rollup equal to the
	// expected value, and current_rank / stale_rank appear only where set
	// (omitempty), never on item_set, content_check or failure rows. The full
	// grade follows the same rules, with its own nested rank omission.
	t.Run("JSONShape", func(t *testing.T) {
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
			res := resultByID(t, rep, row.q.ID)
			fullJSON, present := fields["full_constituents"]
			if !row.wantFull {
				if res.FullConstituents != nil || present {
					t.Errorf("%s: FullConstituents = %+v, JSON = %s; want nil and omitted", row.q.ID, res.FullConstituents, fullJSON)
				}
			} else {
				if res.Error != "" {
					t.Errorf("%s: unexpected error: %s", row.q.ID, res.Error)
				}
				// Singleton envelopes give identical selections; compare the
				// exact nested JSON fields, including rank omission.
				wantFields := map[string]json.RawMessage{}
				for _, key := range []string{"grade", "score", "reasoning", "current_rank", "stale_rank"} {
					if value, ok := fields[key]; ok {
						wantFields[key] = value
					}
				}
				var fullFields map[string]json.RawMessage
				if err := json.Unmarshal(fullJSON, &fullFields); err != nil {
					t.Fatalf("%s: decode full_constituents: %v", row.q.ID, err)
				}
				if !reflect.DeepEqual(fullFields, wantFields) {
					t.Errorf("%s: full_constituents = %s, want fields %v", row.q.ID, fullJSON, wantFields)
				}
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
	})

	// Pin row lines on both surfaces, including absence of the suffix on
	// other kinds and both failures. The chunk-selection gap is covered by
	// TestCurrentDecisionRun_RanksAndGrades; these singleton grades agree.
	t.Run("GradeLines", func(t *testing.T) {
		var printed bytes.Buffer
		PrintReport(&printed, rep)
		var want []string
		for _, row := range rows {
			res := resultByID(t, rep, row.q.ID)
			line := fmt.Sprintf("  [%s] %-28s %s", row.wantGrade, row.q.ID, res.Reasoning)
			if row.wantFull {
				line += fmt.Sprintf(" | full: [%s] %s", row.wantGrade, res.Reasoning)
			}
			want = append(want, line)
		}
		sort.Strings(want)
		for name, output := range map[string]string{"RunAll": log, "PrintReport": printed.String()} {
			var got []string
			for _, line := range strings.Split(output, "\n") {
				if strings.HasPrefix(line, "  [") {
					got = append(got, line)
				}
			}
			sort.Strings(got)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s grade lines = %q, want %q", name, got, want)
			}
		}
	})

	// PrintReport: the output ends with the `rollup:` line in its legacy
	// format followed by one `rollup[<category>]:` line per category in
	// sorted order — the whole tail pinned byte-for-byte — and each appears
	// exactly once.
	t.Run("PrintReport", func(t *testing.T) {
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
	})
}

// rrTestJSONInt renders n the way encoding/json does.
func rrTestJSONInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

// Both zero and nonzero counts are visible in saved JSON and before grades.
func TestReportRollup_PlannerProtocolSlips(t *testing.T) {
	for _, slips := range []int{0, 2} {
		t.Run(fmt.Sprint(slips), func(t *testing.T) {
			rep := &Report{
				PlannerBackend: "stub", Transport: "cli", PlannerProtocolSlips: slips,
				Results: []QueryResult{{QueryID: "q1", Category: "content", Grade: "A", Reasoning: "matched"}},
			}
			raw, err := json.Marshal(rep)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			if got := string(fields["planner_protocol_slips"]); got != fmt.Sprint(slips) {
				t.Errorf("JSON planner_protocol_slips = %q, want %d (always present)", got, slips)
			}

			var printed bytes.Buffer
			PrintReport(&printed, rep)
			wantPrefix := fmt.Sprintf("\n=== recall eval — 1 queries, planner=stub, transport=cli ===\nplanner protocol slips: %d\ncorpus: 0 ingested messages (0 DM messages excluded by the slack mapper)\n\ncontent:\n  [A] %-28s matched\n", slips, "q1")
			if !strings.HasPrefix(printed.String(), wantPrefix) {
				t.Errorf("PrintReport = %q, want prefix %q", printed.String(), wantPrefix)
			}
		})
	}
}

// TestReportRollup_NoCategoryLines: a report without category rollups
// (nil, as categoryRollup returns for no results, or an empty map)
// prints the `rollup:` line in the legacy format and nothing after it,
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
