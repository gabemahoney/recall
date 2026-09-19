package harness

// Runner: plan → execute → grade, per query, plus the report shapes.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// QueryResult is one row of the run report.
type QueryResult struct {
	QueryID  string `json:"query_id"`
	Category string `json:"category"`
	Question string `json:"question"`
	Plan     Plan   `json:"plan"`
	// RawInvocation is the verbatim `recall query ...` command string as
	// the skill authored it (pre-resolution: IDs or names as written)
	// — SR-9 additive field. Populated for EVERY designated question,
	// including those grading F on parse-error or unmapped-flag.
	// Coexists with the post-resolution Argv below.
	RawInvocation string   `json:"raw_invocation,omitempty"`
	Argv          []string `json:"argv,omitempty"`
	// ReturnedItemIDs are corpus ts values recovered from the result
	// envelopes' constituent source_refs (deduped, result order).
	ReturnedItemIDs []string    `json:"returned_item_ids"`
	Expected        Expected    `json:"expected"`
	Grade           string      `json:"grade"`
	Score           float64     `json:"score"`
	Reasoning       string      `json:"reasoning"`
	Error           string      `json:"error,omitempty"`
	Envelopes       int         `json:"envelopes"`
	Elapsed         json.Number `json:"elapsed_seconds"`
}

// Report is the JSON written to results/last-run.json.
type Report struct {
	RanAt          time.Time      `json:"ran_at"`
	PlannerBackend string         `json:"planner_backend"`
	Transport      string         `json:"transport"`
	StateDir       string         `json:"state_dir"`
	CorpusMessages int            `json:"corpus_messages"`
	SkippedDM      int            `json:"skipped_dm"`
	Results        []QueryResult  `json:"results"`
	Rollup         map[string]int `json:"rollup"`
}

// Runner wires the pieces together. The Planner field of the previous
// per-question loop is replaced by the batch seam (SR-3.2): RunAll
// acquires every plan up front via Batch.Acquire, then the per-query
// loop only executes and grades the ID-matched outcome.
type Runner struct {
	Manifest *corpusfmt.Manifest
	State    *State
	Batch    *BatchSeam
	Exec     *Executor
	// InputPath / OutputPath are the pre-chosen absolute, whitespace-
	// free paths for the single batch invocation's input and output
	// files. The caller (cmd/eval/main.go) owns creating and cleaning
	// them; the runner only reads/writes at these locations.
	InputPath  string
	OutputPath string
}

// RunAll acquires all plans in one batch seam call, then executes and
// grades each ID-matched outcome. SR-6 per-question failures grade F
// with the seam's distinguishable error string and the run continues.
// SR-7 whole-batch aborts return an error and no report — the caller
// surfaces the abort instead of producing a uniform-F report.
func (r *Runner) RunAll(ctx context.Context, queries []Query, log io.Writer) (*Report, error) {
	outcomes, err := r.Batch.Acquire(ctx, queries, r.Manifest, r.InputPath, r.OutputPath)
	if err != nil {
		return nil, err
	}
	rep := &Report{
		RanAt:          time.Now().UTC(),
		PlannerBackend: r.Batch.PlannerName(),
		Transport:      "cli",
		StateDir:       r.State.StateDir,
		CorpusMessages: r.State.Ingested,
		SkippedDM:      r.State.SkippedDM,
	}
	// Index outcomes by ID. Acquire guarantees one entry per input
	// query in queries order, but ID lookup keeps the runner
	// output-order-independent.
	byID := make(map[string]BatchOutcome, len(outcomes))
	for _, o := range outcomes {
		byID[o.QueryID] = o
	}
	for _, q := range queries {
		start := time.Now()
		res := r.runOne(ctx, q, byID[q.ID])
		res.Elapsed = json.Number(fmt.Sprintf("%.2f", time.Since(start).Seconds()))
		rep.Results = append(rep.Results, res)
		fmt.Fprintf(log, "  [%s] %-28s %s\n", res.Grade, q.ID, res.Reasoning)
	}
	var grades []string
	for _, res := range rep.Results {
		grades = append(grades, res.Grade)
	}
	rep.Rollup = Rollup(grades)
	return rep, nil
}

// runOne consumes the seam outcome for one question. A per-question
// failure (BatchOutcome.OK == false) grades F with the outcome's
// distinguishable error string; a successful outcome executes and
// grades the ID-matched plan exactly as before.
func (r *Runner) runOne(ctx context.Context, q Query, outcome BatchOutcome) QueryResult {
	res := QueryResult{
		QueryID:  q.ID,
		Category: q.Category,
		Question: q.Question,
		Expected: q.Expected,
	}
	// raw_invocation is recorded whenever the seam preserved one — this
	// covers OK plans AND parse-error/unmapped-flag F rows (SR-9).
	res.RawInvocation = outcome.RawInvocation
	if !outcome.OK {
		res.Grade, res.Error = "F", outcome.Err
		res.Reasoning = "batch planner: " + string(outcome.FailClass)
		return res
	}
	res.Plan = outcome.Plan

	envs, argv, err := r.Exec.Run(ctx, outcome.Plan)
	res.Argv = argv
	if err != nil {
		res.Grade, res.Error = "F", err.Error()
		res.Reasoning = "query execution error"
		return res
	}
	res.Envelopes = len(envs)
	res.ReturnedItemIDs = r.itemIDsOf(envs)

	switch q.Expected.Kind {
	case "item_set":
		g := GradeItemSet(q.Expected.ItemIDs, res.ReturnedItemIDs, q.Expected.Tolerance)
		res.Grade, res.Score, res.Reasoning = g.Grade, g.Score, g.Reasoning
	case "content_check":
		g := GradeContentCheck(q.Expected.MustContain, q.Expected.ShouldContain,
			r.haystackOf(envs), q.Expected.GradeThresholds)
		res.Grade, res.Score, res.Reasoning = g.Grade, g.Score, g.Reasoning
	}
	return res
}

// itemIDsOf recovers corpus ts values from envelope constituents via
// the permalink lookup, deduped in result order.
//
// For chunk envelopes (b.dog): prefer MatchedConstituents when non-empty
// so that item_set graders see only the precision-filtered subset of
// constituents (FTS chunk hits report only token-matching items; KNN
// chunk hits report all constituents). Singleton envelopes and legacy
// paths always have an empty MatchedConstituents, so the fallback to
// Constituents keeps backward compatibility.
func (r *Runner) itemIDsOf(envs []Envelope) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, e := range envs {
		// Choose the constituent list: prefer MatchedConstituents
		// (set by chunk legs) when non-empty, else fall back to the
		// full Constituents list (singleton / legacy path).
		constits := e.Constituents
		if len(e.MatchedConstituents) > 0 {
			// Re-alias as the same underlying type via a conversion
			// loop so we don't need a shared struct definition.
			type cons = struct {
				ItemID    int64  `json:"item_id"`
				SourceRef string `json:"source_ref"`
			}
			constits = make([]cons, len(e.MatchedConstituents))
			for i, mc := range e.MatchedConstituents {
				constits[i] = mc
			}
		}
		for _, c := range constits {
			ts, ok := r.State.ByPermalink[c.SourceRef]
			if !ok {
				continue
			}
			if _, dup := seen[ts]; dup {
				continue
			}
			seen[ts] = struct{}{}
			out = append(out, ts)
		}
	}
	return out
}

// haystackOf renders envelopes into one searchable blob for
// content_check grading: message text plus resolved user and channel
// names (the labels reference "alice", not "U01ALICE").
func (r *Runner) haystackOf(envs []Envelope) string {
	var b strings.Builder
	for _, e := range envs {
		if ch := r.channelName(e.Scope); ch != "" {
			b.WriteString("#" + ch + " ")
		}
		if u := r.userName(e.Author); u != "" {
			b.WriteString(u + ": ")
		}
		b.WriteString(e.Text)
		b.WriteByte('\n')
	}
	return b.String()
}

func (r *Runner) channelName(id string) string {
	for _, c := range r.Manifest.Channels {
		if c.ID == id {
			return c.Name
		}
	}
	return ""
}

func (r *Runner) userName(id string) string {
	for _, u := range r.Manifest.Users {
		if u.ID == id {
			return u.Name
		}
	}
	return ""
}

// WriteReport writes the JSON report, creating the directory if
// needed.
func WriteReport(rep *Report, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("harness: mkdir results: %w", err)
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return fmt.Errorf("harness: marshal report: %w", err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		return fmt.Errorf("harness: write report: %w", err)
	}
	return nil
}

// PrintReport renders the human-readable grade matrix.
func PrintReport(w io.Writer, rep *Report) {
	fmt.Fprintf(w, "\n=== recall eval — %d queries, planner=%s, transport=%s ===\n",
		len(rep.Results), rep.PlannerBackend, rep.Transport)
	fmt.Fprintf(w, "corpus: %d ingested messages (%d DM messages excluded by the slack mapper)\n\n",
		rep.CorpusMessages, rep.SkippedDM)

	byCat := map[string][]QueryResult{}
	for _, res := range rep.Results {
		byCat[res.Category] = append(byCat[res.Category], res)
	}
	for _, cat := range sortedKeys(byCat) {
		fmt.Fprintf(w, "%s:\n", cat)
		for _, res := range byCat[cat] {
			fmt.Fprintf(w, "  [%s] %-28s %s\n", res.Grade, res.QueryID, res.Reasoning)
			if res.Error != "" {
				fmt.Fprintf(w, "        error: %.200s\n", res.Error)
			}
		}
	}
	fmt.Fprintf(w, "\nrollup:")
	for _, g := range GradeOrder {
		fmt.Fprintf(w, "  %s=%d", g, rep.Rollup[g])
	}
	fmt.Fprintln(w)
}

// SortResults orders results by category then id (stable report).
func SortResults(rs []QueryResult) {
	sort.Slice(rs, func(i, j int) bool {
		if rs[i].Category != rs[j].Category {
			return rs[i].Category < rs[j].Category
		}
		return rs[i].QueryID < rs[j].QueryID
	})
}
