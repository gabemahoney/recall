package harness

// Repeated runs must acquire fresh plans, retain each report, and summarize
// grade COUNTS (including zeroes) without presenting partial runs as success.
// The real BatchSeam and graders use the existing stub and fake recall page.
// Persisted and printed summaries include overall and per-category counts
// and each fresh planner invocation's protocol slips, including zeroes.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRunRepeated_FreshPlansAndGradeCounts(t *testing.T) {
	for _, depth := range []int{0, 101, 250} {
		for _, repeats := range []int{1, 3} {
			t.Run(fmt.Sprintf("depth=%d/repeats=%d", depth, repeats), func(t *testing.T) {
				page, byPermalink, _ := fakePage(t, 1, "deploy")
				pagePath := writePageFile(t, page)
				r := forceRunner(t, testManifest(), buildFakeRecall(t), pagePath, byPermalink, nil, depth)
				preserveRepeatedBatchPaths(t, r)
				queries := []Query{
					{ID: "q1", Category: "content", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
					{ID: "q2", Category: "content", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
					{ID: "q3", Category: "other", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
				}
				stub := r.Batch.Invoker.(*stubBatchInvoker)
				wantSlips := []int{1, 0, 2}
				stub.BeforeInvoke = func(s *stubBatchInvoker) {
					s.RunReport = PlannerRunReport{ProtocolSlips: wantSlips[s.Invocations-1]}
					text := "deploy"
					if s.Invocations == 2 {
						text = "unrelated"
					}
					page, _, _ := fakePage(t, 1, text)
					if err := os.WriteFile(pagePath, page, 0o644); err != nil {
						t.Fatal(err)
					}
					inv := fmt.Sprintf("recall query plan%d --mode lexical", s.Invocations)
					s.Entries = []BatchOutputEntry{designatedEntry("q1", inv), designatedEntry("q2", inv), designatedEntry("q3", inv)}
					if s.Invocations == 3 {
						s.Entries[1] = noDesignationEntry("q2")
					}
				}

				agg, err := r.RunRepeated(context.Background(), queries, repeats, io.Discard)
				if err != nil {
					t.Fatal(err)
				}
				if agg == nil {
					t.Fatal("nil repeated report")
				}
				if stub.Invocations != repeats || agg.Repeats != repeats || len(agg.Reports) != repeats {
					t.Fatalf("calls=%d repeats=%d reports=%d; want %d each", stub.Invocations, agg.Repeats, len(agg.Reports), repeats)
				}
				head := 0
				if depth > 0 {
					head = forcedGradeHead
				}
				if agg.ForcedMaxTotal != depth || agg.GradedHead != head {
					t.Errorf("aggregate conditions = %d/%d, want %d/%d", agg.ForcedMaxTotal, agg.GradedHead, depth, head)
				}
				wantA := []int{3, 0, 2}
				for i, rep := range agg.Reports {
					if rep == nil {
						t.Fatalf("report %d missing", i+1)
					}
					if rep.PlannerProtocolSlips != wantSlips[i] {
						t.Errorf("report %d: planner protocol slips = %d, want %d", i+1, rep.PlannerProtocolSlips, wantSlips[i])
					}
					wantRollup := map[string]int{"A": wantA[i], "B": 0, "C": 0, "D": 0, "F": 3 - wantA[i]}
					if !reflect.DeepEqual(rep.Rollup, wantRollup) || len(rep.Results) != len(queries) {
						t.Errorf("report %d: rollup=%v results=%d, want %v and %d", i+1, rep.Rollup, len(rep.Results), wantRollup, len(queries))
					}
					if rep.ForcedMaxTotal != depth || rep.GradedHead != head {
						t.Errorf("report %d lost depth/head metadata: %d/%d", i+1, rep.ForcedMaxTotal, rep.GradedHead)
					}
					res := resultByID(t, rep, "q1")
					wantInvocation := fmt.Sprintf("recall query plan%d --mode lexical", i+1)
					if res.RawInvocation != wantInvocation || res.Plan.Text != fmt.Sprintf("plan%d", i+1) || res.Plan.MaxTotal != depth {
						t.Errorf("report %d did not retain its fresh plan: %+v", i+1, res)
					}
					if depth > 0 && !argvHasFlag(res.Argv, "--max-total", fmt.Sprint(depth)) {
						t.Errorf("report %d did not execute forced depth: %v", i+1, res.Argv)
					}
				}
				if repeats == 3 {
					res := resultByID(t, agg.Reports[2], "q2")
					if res.Grade != "F" || res.Error == "" || !strings.HasPrefix(res.Reasoning, "batch planner:") {
						t.Errorf("per-query planner failure must remain a reported F: %+v", res)
					}
				}

				// Pin the persisted statistics and retained reports, not a numeric
				// conversion of letter grades. A counts [3,0,2] and F [0,3,1]
				// have fractional means and sample variance 7/3.
				path := filepath.Join(t.TempDir(), "results", "repeated.json")
				if err := WriteRepeatedReport(agg, path); err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var saved struct {
					Repeats             int                                   `json:"repeats"`
					Reports             []*Report                             `json:"reports"`
					ForcedMaxTotal      int                                   `json:"forced_max_total"`
					GradedHead          int                                   `json:"graded_head"`
					CategoryGradeCounts map[string]map[string]GradeCountStats `json:"category_grade_counts"`
					GradeCounts         map[string]struct {
						Mean         float64 `json:"mean"`
						Min          int     `json:"min"`
						Max          int     `json:"max"`
						SampleStdDev float64 `json:"sample_stddev"`
					} `json:"grade_counts"`
				}
				if err := json.Unmarshal(data, &saved); err != nil {
					t.Fatal(err)
				}
				if saved.Repeats != repeats || saved.ForcedMaxTotal != depth || saved.GradedHead != head || !reflect.DeepEqual(saved.Reports, agg.Reports) {
					t.Errorf("JSON lost reports or conditions: %s", data)
				}
				if len(saved.GradeCounts) != len(GradeOrder) {
					t.Fatalf("grade_counts = %v; want all %v", saved.GradeCounts, GradeOrder)
				}
				for _, grade := range GradeOrder {
					mean, min, max, sd := 0.0, 0, 0, 0.0
					if repeats == 1 && grade == "A" {
						mean, min, max = 3, 3, 3
					} else if repeats == 3 && (grade == "A" || grade == "F") {
						mean, min, max, sd = 5.0/3, 0, 3, math.Sqrt(7.0/3)
						if grade == "F" {
							mean = 4.0 / 3
						}
					}
					got, ok := saved.GradeCounts[grade]
					if !ok || math.Abs(got.Mean-mean) > 1e-12 || got.Min != min || got.Max != max || math.Abs(got.SampleStdDev-sd) > 1e-12 {
						t.Errorf("%s counts = %+v (present=%t), want mean=%g min=%d max=%d sample_stddev=%g", grade, got, ok, mean, min, max, sd)
					}
				}
				wantCategories := map[string]map[string]GradeCountStats{
					"content": {"A": {Mean: 2, Min: 2, Max: 2}, "B": {}, "C": {}, "D": {}, "F": {}},
					"other":   {"A": {Mean: 1, Min: 1, Max: 1}, "B": {}, "C": {}, "D": {}, "F": {}},
				}
				if repeats == 3 {
					// content A/F: [2,0,1]/[0,2,1]; other A/F: [1,0,1]/[0,1,0].
					wantCategories["content"]["A"] = GradeCountStats{Mean: 1, Min: 0, Max: 2, SampleStdDev: 1}
					wantCategories["content"]["F"] = wantCategories["content"]["A"]
					wantCategories["other"]["A"] = GradeCountStats{Mean: 2.0 / 3, Min: 0, Max: 1, SampleStdDev: math.Sqrt(1.0 / 3)}
					wantCategories["other"]["F"] = GradeCountStats{Mean: 1.0 / 3, Min: 0, Max: 1, SampleStdDev: math.Sqrt(1.0 / 3)}
				}
				if !reflect.DeepEqual(saved.CategoryGradeCounts, agg.CategoryGradeCounts) || len(saved.CategoryGradeCounts) != len(wantCategories) {
					t.Fatalf("persisted categories = %v; in-memory = %v; want %v", saved.CategoryGradeCounts, agg.CategoryGradeCounts, wantCategories)
				}
				for category, grades := range wantCategories {
					if len(saved.CategoryGradeCounts[category]) != len(grades) {
						t.Errorf("category %s must include every grade: %v", category, saved.CategoryGradeCounts[category])
					}
					for grade, want := range grades {
						got, ok := saved.CategoryGradeCounts[category][grade]
						if !ok || math.Abs(got.Mean-want.Mean) > 1e-12 || got.Min != want.Min || got.Max != want.Max || math.Abs(got.SampleStdDev-want.SampleStdDev) > 1e-12 {
							t.Errorf("%s/%s counts = %+v (present=%t), want %+v", category, grade, got, ok, want)
						}
					}
				}
				if repeats == 3 {
					var printed strings.Builder
					PrintRepeatedReport(&printed, agg)
					want := "\n=== recall eval — 3 repeats ===\nplanner protocol slips by run: [1 0 2]\n"
					if depth > 0 {
						want += fmt.Sprintf("forced_max_total=%d, graded_head=100\n", depth)
					}
					want += `grade counts across runs (sample_stddev uses N-1; zero for one run):
all queries:
  A: mean=1.67 min=0 max=3 sample_stddev=1.53
  B: mean=0.00 min=0 max=0 sample_stddev=0.00
  C: mean=0.00 min=0 max=0 sample_stddev=0.00
  D: mean=0.00 min=0 max=0 sample_stddev=0.00
  F: mean=1.33 min=0 max=3 sample_stddev=1.53
content:
  A: mean=1.00 min=0 max=2 sample_stddev=1.00
  B: mean=0.00 min=0 max=0 sample_stddev=0.00
  C: mean=0.00 min=0 max=0 sample_stddev=0.00
  D: mean=0.00 min=0 max=0 sample_stddev=0.00
  F: mean=1.00 min=0 max=2 sample_stddev=1.00
other:
  A: mean=0.67 min=0 max=1 sample_stddev=0.58
  B: mean=0.00 min=0 max=0 sample_stddev=0.00
  C: mean=0.00 min=0 max=0 sample_stddev=0.00
  D: mean=0.00 min=0 max=0 sample_stddev=0.00
  F: mean=0.33 min=0 max=1 sample_stddev=0.58
`
					if printed.String() != want {
						t.Errorf("printed report:\n%s\nwant:\n%s", printed.String(), want)
					}
				}
			})
		}
	}
}

func TestRunRepeated_AbortDoesNotReturnPartialAggregate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fail     func(*stubBatchInvoker)
		sentinel error
	}{
		{"missing-second-output", func(s *stubBatchInvoker) { s.SkipOutput = true }, ErrBatchOutputMissing},
		{"invoker-failed", func(s *stubBatchInvoker) { s.InvokeErr = errors.New("planner failed") }, ErrBatchInvokerFailed},
		{"malformed-output", func(s *stubBatchInvoker) { s.RawOutput = []byte("invalid JSON") }, ErrBatchOutputUnparseable},
		{"canceled", func(s *stubBatchInvoker) { s.BlockUntilCancel = true }, ErrBatchInvokerFailed},
		{"force-conflict", func(s *stubBatchInvoker) {
			s.Entries = []BatchOutputEntry{designatedEntry("q1", "recall query deploy --mode lexical --max-total 500")}
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, byPermalink, _ := fakePage(t, 1, "deploy")
			entries := []BatchOutputEntry{designatedEntry("q1", "recall query deploy --mode lexical")}
			r := forceRunner(t, testManifest(), buildFakeRecall(t), writePageFile(t, page), byPermalink, entries, 101)
			preserveRepeatedBatchPaths(t, r)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stub := r.Batch.Invoker.(*stubBatchInvoker)
			stub.BeforeInvoke = func(s *stubBatchInvoker) {
				s.RunReport = PlannerRunReport{ProtocolSlips: 1}
				if s.Invocations == 2 {
					// The first call wrote a valid output. In particular, a
					// successful no-write second call must not reuse that plan.
					tc.fail(s)
					if tc.name == "canceled" {
						cancel()
					}
				}
			}
			queries := []Query{{ID: "q1", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}}}
			agg, err := r.RunRepeated(ctx, queries, 3, io.Discard)
			if err == nil || agg != nil {
				t.Fatalf("repeat 2 failed: aggregate=%+v error=%v, want nil report and error", agg, err)
			}
			if stub.Invocations != 2 {
				t.Errorf("planner called %d times; want abort at repeat 2", stub.Invocations)
			}
			if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
				t.Errorf("error = %v, want %v", err, tc.sentinel)
			}
			if tc.sentinel == nil && (!strings.Contains(err.Error(), "q1") || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "101")) {
				t.Errorf("force-conflict details lost: %v", err)
			}
		})
	}
}

// Seed caller-owned files, then check both their contents and the absence of
// leftover repeat directories on success, abort, or cancellation.
func preserveRepeatedBatchPaths(t *testing.T, r *Runner) {
	t.Helper()
	input, output := r.InputPath, r.OutputPath
	for _, path := range []string{input, output} {
		if err := os.WriteFile(path, []byte("caller-owned "+filepath.Base(path)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if r.InputPath != input || r.OutputPath != output {
			t.Errorf("caller paths changed: %q/%q, want %q/%q", r.InputPath, r.OutputPath, input, output)
		}
		for _, path := range []string{input, output} {
			data, err := os.ReadFile(path)
			if err != nil || string(data) != "caller-owned "+filepath.Base(path) {
				t.Errorf("caller file %s changed: %q, %v", path, data, err)
			}
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
				t.Errorf("batch files left behind in %s: %v, %v", filepath.Dir(path), entries, err)
			}
		}
	})
}

func TestRunRepeated_RejectsNonPositiveBeforePlanning(t *testing.T) {
	for _, n := range []int{0, -1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			// No dependencies: invalid repeat counts must be rejected before
			// any acquisition, state access, or execution can take place.
			r := &Runner{}
			agg, err := r.RunRepeated(context.Background(), nil, n, io.Discard)
			if err == nil || agg != nil || !strings.Contains(err.Error(), "repeats") || !strings.Contains(err.Error(), ">= 1") {
				t.Errorf("repeats=%d: aggregate=%+v error=%v; want validation error and nil aggregate", n, agg, err)
			}
		})
	}
}

func TestRunRepeated_CanceledBeforePlanning(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	// Valid paths but no planner or executor: cancellation must stop before
	// either dependency is used or a batch directory is left behind.
	r := &Runner{InputPath: filepath.Join(t.TempDir(), "in.json"), OutputPath: filepath.Join(t.TempDir(), "out.json")}
	preserveRepeatedBatchPaths(t, r)
	agg, err := r.RunRepeated(ctx, nil, 3, io.Discard)
	if agg != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("aggregate=%+v error=%v; want nil aggregate and context.Canceled", agg, err)
	}
}

type progressWriterFunc func([]byte) (int, error)

func (f progressWriterFunc) Write(p []byte) (int, error) { return f(p) }

func TestRunRepeated_CanceledDuringFinalExecution(t *testing.T) {
	page, byPermalink, _ := fakePage(t, 1, "deploy")
	entries := []BatchOutputEntry{
		designatedEntry("q1", "recall query deploy --mode lexical"),
		designatedEntry("q2", "recall query deploy --mode lexical"),
	}
	r := forceRunner(t, testManifest(), buildFakeRecall(t), writePageFile(t, page), byPermalink, entries, 101)
	preserveRepeatedBatchPaths(t, r)
	queries := []Query{
		{ID: "q1", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
		{ID: "q2", Expected: Expected{Kind: "content_check", MustContain: []string{"deploy"}}},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stub := r.Batch.Invoker.(*stubBatchInvoker)
	canceled := false
	log := progressWriterFunc(func(p []byte) (int, error) {
		// RunAll writes a grade only after execution, synchronously before
		// starting the next query. Cancel after q1 succeeds in the last run.
		if stub.Invocations == 3 && strings.HasPrefix(string(p), "  [A] q1 ") {
			canceled = true
			cancel()
		}
		return len(p), nil
	})
	agg, err := r.RunRepeated(ctx, queries, 3, log)
	if !canceled || stub.Invocations != 3 {
		t.Fatalf("did not cancel between final-run queries: canceled=%t planner calls=%d", canceled, stub.Invocations)
	}
	if agg != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("aggregate=%+v error=%v; want nil aggregate and context.Canceled", agg, err)
	}
}
