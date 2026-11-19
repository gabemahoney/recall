package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
)

// GradeCountStats describes the count of one letter grade across runs. The
// sample standard deviation uses N-1; for a single run it is defined as zero.
// Letter grades themselves are never converted into numeric scores.
type GradeCountStats struct {
	Mean         float64 `json:"mean"`
	Min          int     `json:"min"`
	Max          int     `json:"max"`
	SampleStdDev float64 `json:"sample_stddev"`
}

// RepeatedReport retains every complete run, in execution order, and summarizes
// grade counts across those runs, including zero counts for absent grades.
type RepeatedReport struct {
	Repeats             int                                   `json:"repeats"`
	Reports             []*Report                             `json:"reports"`
	GradeCounts         map[string]GradeCountStats            `json:"grade_counts"`
	CategoryGradeCounts map[string]map[string]GradeCountStats `json:"category_grade_counts,omitempty"`
	ForcedMaxTotal      int                                   `json:"forced_max_total,omitempty"`
	GradedHead          int                                   `json:"graded_head,omitempty"`
}

// RunRepeated calls RunAll with fresh planning for each repeat. Corpus, state,
// executor and planner configuration are shared; plans and batch files are not.
// Each repeat owns a fresh temporary directory beneath InputPath's directory,
// which the caller must create. InputPath and OutputPath themselves are untouched.
// Any whole-run or cleanup failure returns an error, never a partial aggregate.
func (r *Runner) RunRepeated(ctx context.Context, queries []Query, repeats int, log io.Writer) (*RepeatedReport, error) {
	if repeats < 1 {
		return nil, fmt.Errorf("harness: repeats must be >= 1 (got %d)", repeats)
	}
	if !filepath.IsAbs(r.InputPath) {
		return nil, fmt.Errorf("harness: repeated batch input path must be absolute")
	}
	rep := &RepeatedReport{Repeats: repeats}
	for i := 0; i < repeats; i++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("harness: repeat %d/%d: %w", i+1, repeats, err)
		}
		fmt.Fprintf(log, "\nrepeat %d/%d\n", i+1, repeats)
		run, err := r.runRepeat(ctx, queries, log)
		// RunAll records canceled query executions as F rows, not run errors.
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
		if err != nil {
			return nil, fmt.Errorf("harness: repeat %d/%d: %w", i+1, repeats, err)
		}
		rep.Reports = append(rep.Reports, run)
	}
	rep.ForcedMaxTotal = rep.Reports[0].ForcedMaxTotal
	rep.GradedHead = rep.Reports[0].GradedHead
	rollups := make([]map[string]int, repeats)
	for i, run := range rep.Reports {
		rollups[i] = run.Rollup
	}
	rep.GradeCounts = summarizeGradeCounts(rollups)
	for _, run := range rep.Reports {
		for category := range run.CategoryRollup {
			if _, ok := rep.CategoryGradeCounts[category]; ok {
				continue
			}
			if rep.CategoryGradeCounts == nil {
				rep.CategoryGradeCounts = make(map[string]map[string]GradeCountStats)
			}
			for i, sample := range rep.Reports {
				rollups[i] = sample.CategoryRollup[category]
			}
			rep.CategoryGradeCounts[category] = summarizeGradeCounts(rollups)
		}
	}
	return rep, nil
}

func (r *Runner) runRepeat(ctx context.Context, queries []Query, log io.Writer) (rep *Report, err error) {
	dir, err := os.MkdirTemp(filepath.Dir(r.InputPath), "repeat-")
	if err != nil {
		return nil, fmt.Errorf("create batch directory: %w", err)
	}
	defer func() {
		if cleanupErr := os.RemoveAll(dir); cleanupErr != nil {
			rep = nil
			err = errors.Join(err, fmt.Errorf("clean batch directory: %w", cleanupErr))
		}
	}()
	// Copy the runner so its caller-owned paths remain usable after success or
	// failure. A never-used output path prevents stale planner output reuse.
	run := *r
	run.InputPath = filepath.Join(dir, "input.json")
	run.OutputPath = filepath.Join(dir, "output.json")
	return run.RunAll(ctx, queries, log)
}

func summarizeGradeCounts(rollups []map[string]int) map[string]GradeCountStats {
	stats := make(map[string]GradeCountStats, len(GradeOrder))
	for _, grade := range GradeOrder {
		s := GradeCountStats{Min: rollups[0][grade], Max: rollups[0][grade]}
		for _, rollup := range rollups {
			count := rollup[grade]
			s.Mean += float64(count) / float64(len(rollups))
			s.Min = min(s.Min, count)
			s.Max = max(s.Max, count)
		}
		if len(rollups) > 1 {
			var squares float64
			for _, rollup := range rollups {
				delta := float64(rollup[grade]) - s.Mean
				squares += delta * delta
			}
			s.SampleStdDev = math.Sqrt(squares / float64(len(rollups)-1))
		}
		stats[grade] = s
	}
	return stats
}

// WriteRepeatedReport writes the aggregate and all its individual reports.
func WriteRepeatedReport(rep *RepeatedReport, path string) error {
	return writeReport(rep, path)
}

// PrintRepeatedReport renders mean and spread of grade counts across runs.
func PrintRepeatedReport(w io.Writer, rep *RepeatedReport) {
	fmt.Fprintf(w, "\n=== recall eval — %d repeats ===\n", rep.Repeats)
	slips := make([]int, len(rep.Reports))
	for i, run := range rep.Reports {
		slips[i] = run.PlannerProtocolSlips
	}
	fmt.Fprintf(w, "planner protocol slips by run: %v\n", slips)
	if rep.ForcedMaxTotal > 0 {
		fmt.Fprintf(w, "forced_max_total=%d, graded_head=%d\n", rep.ForcedMaxTotal, rep.GradedHead)
	}
	fmt.Fprintln(w, "grade counts across runs (sample_stddev uses N-1; zero for one run):")
	printGradeCountStats(w, "all queries", rep.GradeCounts)
	for _, category := range sortedKeys(rep.CategoryGradeCounts) {
		printGradeCountStats(w, category, rep.CategoryGradeCounts[category])
	}
}

func printGradeCountStats(w io.Writer, label string, stats map[string]GradeCountStats) {
	fmt.Fprintf(w, "%s:\n", label)
	for _, grade := range GradeOrder {
		s := stats[grade]
		fmt.Fprintf(w, "  %s: mean=%.2f min=%d max=%d sample_stddev=%.2f\n", grade, s.Mean, s.Min, s.Max, s.SampleStdDev)
	}
}
