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

	"github.com/gabemahoney/recall/internal/core"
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
	// — additive field. Populated for EVERY designated question,
	// including those grading F on parse-error.
	// Coexists with the post-resolution Argv below.
	RawInvocation string   `json:"raw_invocation,omitempty"`
	Argv          []string `json:"argv,omitempty"`
	// ReturnedItemIDs are corpus ts values recovered from every delivered
	// envelope (not just the graded head), using the matchedFirst selection
	// (deduped, result order).
	ReturnedItemIDs []string    `json:"returned_item_ids"`
	Expected        Expected    `json:"expected"`
	Grade           string      `json:"grade"`
	Score           float64     `json:"score"`
	Reasoning       string      `json:"reasoning"`
	Error           string      `json:"error,omitempty"`
	Envelopes       int         `json:"envelopes"`
	Elapsed         json.Number `json:"elapsed_seconds"`

	// CurrentRank / StaleRank are set only for current_decision rows: the
	// 1-based ENVELOPE rank (over the graded envelopes, i.e. the
	// forcedGradeHead head under -force-max-total) of the best-ranked
	// CURRENT (Expected.ItemIDs) / STALE (Expected.StaleItemIDs) item, from
	// the same MinEnvelopeRank the grade uses. 0/omitted means not surfaced
	// (RankNotDelivered) or not applicable (other kinds, or an F from a
	// batch-planner / execution failure). Lets an F be split into
	// stale-only (StaleRank > 0) versus a miss.
	CurrentRank int `json:"current_rank,omitempty"`
	StaleRank   int `json:"stale_rank,omitempty"`

	// FullConstituents is set only on current_decision rows that executed:
	// the same GradeCurrentDecision/MinEnvelopeRank grading over the same
	// graded envelopes. It reads each envelope's full Constituents (the whole
	// chunk the reader sees). Grade/Score/Reasoning/CurrentRank/StaleRank use
	// matchedFirst (MatchedConstituents when non-empty, else Constituents). Those
	// primary fields stay comparable with earlier reports; this records
	// the gap. Nil for other kinds and for batch-planner / execution-error
	// F rows.
	FullConstituents *ConstituentGrade `json:"full_constituents,omitempty"`
}

// ConstituentGrade is a current_decision grade over an alternative
// per-envelope constituent selection.
type ConstituentGrade struct {
	Grade       string  `json:"grade"`
	Score       float64 `json:"score"`
	Reasoning   string  `json:"reasoning"`
	CurrentRank int     `json:"current_rank,omitempty"`
	StaleRank   int     `json:"stale_rank,omitempty"`
}

// Report is the JSON written to results/last-run.json.
type Report struct {
	RanAt          time.Time `json:"ran_at"`
	PlannerBackend string    `json:"planner_backend"`
	// PlannerProtocolSlips counts recovered original calls, including zero.
	PlannerProtocolSlips int           `json:"planner_protocol_slips"`
	Transport            string        `json:"transport"`
	StateDir             string        `json:"state_dir"`
	CorpusMessages       int           `json:"corpus_messages"`
	SkippedDM            int           `json:"skipped_dm"`
	Results              []QueryResult `json:"results"`

	// ForcedMaxTotal records the operator's -force-max-total override
	// (Runner.ForceMaxTotal) when active, so a sweep artifact states its
	// own conditions rather than looking like an ordinary planner-driven
	// run. 0/omitted means no override was in effect. When set, EVERY
	// QueryResult.Plan.MaxTotal and QueryResult.Argv in this report reflect
	// this value (the planner's original per-query choice, if any, is not
	// separately preserved — the whole-run planner-conflict abort in RunAll
	// guarantees the planner never silently disagreed with it, so nothing
	// is lost by not recording it).
	ForcedMaxTotal int `json:"forced_max_total,omitempty"`
	// GradedHead records the fixed head size the grader consumed when the
	// override was active (forcedGradeHead). 0/omitted means the grader
	// consumed every delivered envelope (no override). See runOne for why
	// grading a fixed head is required under force.
	GradedHead int `json:"graded_head,omitempty"`

	Rollup map[string]int `json:"rollup"`

	// CategoryRollup is Rollup applied per QueryResult.Category (category ->
	// grade -> count, every GradeOrder grade present). Additive: Rollup keeps
	// its meaning (all graded queries in the run). Compare historical
	// 20-query rollups only with the subtotal of the pre-existing categories
	// here, never with the all-queries Rollup. Omitted when there are no
	// results (and absent from reports written before it existed).
	CategoryRollup map[string]map[string]int `json:"category_rollup,omitempty"`
}

// Runner wires the pieces together. The Planner field of the previous
// per-question loop is replaced by the batch seam: RunAll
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
	// RunRepeated instead creates and cleans fresh files in a temporary
	// subdirectory of InputPath's directory for each repeat.
	InputPath  string
	OutputPath string

	// ForceMaxTotal, when >= 1, pins the recall --max-total delivery
	// budget onto EVERY invocation in the run, overriding the eval-planner's
	// per-query Plan.MaxTotal. 0 means off (matching the Plan.MaxTotal
	// absent sentinel). It exists so an operator can run the graded depth
	// sweep, which the
	// planner-chosen budget makes impossible.
	//
	// Semantics are DELIBERATELY mechanical: this forces the delivery budget
	// (--max-total), NOT a "depth". Currently, budget and depth are the same
	// knob (retrieval depth is maxTotal+1 envelopes, saturating at math.MaxInt
	// — see internal/core/pagination_engine.go QueryPage "retrievalLimit :=
	// maxTotal" and the guarded "retrievalLimit++" after it, and
	// internal/core/item_legs.go foldItemHits), so forcing the budget is
	// currently the ONLY way to reach a given depth. If depth
	// and budget are separable, a depth override gets its OWN flag (e.g.
	// -force-depth); this
	// field's meaning ("every invocation runs with exactly this --max-total")
	// stays stable across that change and is never re-interpreted as depth.
	//
	// Validation (value >= 1 when provided; negatives rejected; 0 == off)
	// lives at the flag boundary in cmd/eval/main.go, mirroring the
	// Plan.MaxTotal sentinel convention.
	ForceMaxTotal int
}

// forcedGradeHead is the fixed number of leading result envelopes the grader
// consumes when Runner.ForceMaxTotal is active. It is pinned to recall's
// core.DefaultMaxTotal (internal/core/pagination.go: `const DefaultMaxTotal =
// 100`, the default delivery budget) so each deep sweep point is graded
// as the best pre-change emulation of a POST-change run at floor=forced,
// budget=100: the delivered head over a depth-(forced+1) ranked pool. Deriving
// it from the exported constant (rather than a literal) makes drift impossible
// if the product default ever changes.
//
// Rationale for truncating: GradeItemSet penalizes extras (symmetric-
// difference grading, see grade.go), so grading every delivered envelope at
// a deep forced budget (e.g. 500) would collapse grades at every deep sweep point
// regardless of ranking quality — the depth deltas the sweep exists to measure
// would be swamped by the extras penalty. Grading a fixed core.DefaultMaxTotal-
// envelope head holds the graded window constant across sweep points so the
// deltas are attributable to ranking depth, not to how many results were
// delivered.
//
// In practice the recall CLI's `query` command delivers only a single page of
// min(--k, --max-total) envelopes (default --k is core.DefaultK, see
// internal/core/query.go) and the harness reads exactly that one page, so this
// head cap rarely binds; it is the correct upper bound for the case where the
// planner authored a large --k.
const forcedGradeHead = core.DefaultMaxTotal

// RunAll acquires all plans in one batch seam call, then executes and
// grades each ID-matched outcome. per-question failures grade F
// with the seam's distinguishable error string and the run continues.
// whole-batch aborts return an error and no report — the caller
// surfaces the abort instead of producing a uniform-F report.
func (r *Runner) RunAll(ctx context.Context, queries []Query, log io.Writer) (*Report, error) {
	outcomes, planner, err := r.Batch.Acquire(ctx, queries, r.Manifest, r.InputPath, r.OutputPath)
	if err != nil {
		return nil, err
	}

	// Apply the -force-max-total override AFTER acquisition, BEFORE any
	// execution. When active, mutate every OK outcome's Plan.MaxTotal so both
	// QueryResult.Plan and the rendered Argv reflect what actually ran. First,
	// though, fail loudly on any planner conflict: if the planner authored a
	// non-zero Plan.MaxTotal that DIFFERS from the forced value, abort the
	// WHOLE run (error, no report) naming every conflicting query
	// ID and both values. A silent override would make a sweep artifact look
	// valid while the planner was fighting the forced value, and a per-query F
	// would pollute rollups differently at each sweep point, making the depth
	// deltas uninterpretable. A planner value EQUAL to the forced value is not
	// a conflict; a planner omission (0) lets the force apply cleanly.
	if r.ForceMaxTotal >= 1 {
		var conflicts []string
		for _, o := range outcomes {
			if !o.OK {
				continue
			}
			// A cursor-bearing plan is its OWN conflict, distinct from a
			// value mismatch. If we let the force apply, exec.go renders
			// --max-total onto an argv that already carries --cursor, and
			// cmd/recall/query.go rejects that combination (--max-total is
			// on cursorConflictFlags there — cmd/recall/query.go:48), so the
			// query grades F. That per-query F is exactly the rollup
			// pollution the whole-run abort exists to prevent, so treat a
			// non-empty Plan.Cursor as an abort-worthy conflict up front.
			if o.Plan.Cursor != "" {
				conflicts = append(conflicts,
					fmt.Sprintf("%s (cursor set; --cursor is exclusive with --max-total, forced=%d)", o.QueryID, r.ForceMaxTotal))
				continue
			}
			if o.Plan.MaxTotal != 0 && o.Plan.MaxTotal != r.ForceMaxTotal {
				conflicts = append(conflicts,
					fmt.Sprintf("%s (planner=%d, forced=%d)", o.QueryID, o.Plan.MaxTotal, r.ForceMaxTotal))
			}
		}
		if len(conflicts) > 0 {
			return nil, fmt.Errorf("harness: -force-max-total=%d conflicts with planner-chosen plans on %d quer%s: %s",
				r.ForceMaxTotal, len(conflicts), plural(len(conflicts)), strings.Join(conflicts, "; "))
		}
		for i := range outcomes {
			if outcomes[i].OK {
				outcomes[i].Plan.MaxTotal = r.ForceMaxTotal
			}
		}
	}

	rep := &Report{
		RanAt:                time.Now().UTC(),
		PlannerBackend:       r.Batch.PlannerName(),
		PlannerProtocolSlips: planner.ProtocolSlips,
		Transport:            "cli",
		StateDir:             r.State.StateDir,
		CorpusMessages:       r.State.Ingested,
		SkippedDM:            r.State.SkippedDM,
	}
	// Record the run's own conditions so a sweep artifact is self-describing.
	if r.ForceMaxTotal >= 1 {
		rep.ForcedMaxTotal = r.ForceMaxTotal
		rep.GradedHead = forcedGradeHead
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
		fmt.Fprint(log, gradeLine(res))
	}
	var grades []string
	for _, res := range rep.Results {
		grades = append(grades, res.Grade)
	}
	rep.Rollup = Rollup(grades)
	rep.CategoryRollup = categoryRollup(rep.Results)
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
	// covers OK plans AND parse-error F rows.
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
	// Envelopes records the total delivered count (kept for latency/behavior
	// visibility at each sweep point), independent of any grading-head
	// truncation below. ReturnedItemIDs likewise reads every delivered
	// envelope (not just the graded head), using the matchedFirst selection;
	// grading operates on a possibly-truncated head (see below).
	res.Envelopes = len(envs)
	res.ReturnedItemIDs = r.itemIDsOf(envs)

	// Under -force-max-total, grade only a fixed forcedGradeHead-envelope head
	// (all query kinds and both current_decision selections) so each sweep
	// point is graded over a constant-size window — see the forcedGradeHead
	// doc. Envelopes/ReturnedItemIDs above still cover every delivered
	// envelope; only the grader's view is truncated. Without the override,
	// grade every delivered envelope.
	gradeEnvs := envs
	if r.ForceMaxTotal >= 1 && len(gradeEnvs) > forcedGradeHead {
		gradeEnvs = gradeEnvs[:forcedGradeHead]
	}

	switch q.Expected.Kind {
	case "item_set":
		g := GradeItemSet(q.Expected.ItemIDs, r.itemIDsOf(gradeEnvs), q.Expected.Tolerance)
		res.Grade, res.Score, res.Reasoning = g.Grade, g.Score, g.Reasoning
	case "content_check":
		g := GradeContentCheck(q.Expected.MustContain, q.Expected.ShouldContain,
			r.haystackOf(gradeEnvs), q.Expected.GradeThresholds)
		res.Grade, res.Score, res.Reasoning = g.Grade, g.Score, g.Reasoning
	case "current_decision":
		// current_decision grades the same gradeEnvs head, ranked by envelope,
		// both ways: the primary fields over the matched selection, and
		// FullConstituents over every envelope's full Constituents.
		matched := currentDecisionGrade(q.Expected, r.envelopeItemIDsPerEnvelope(gradeEnvs, matchedFirst))
		res.Grade, res.Score, res.Reasoning = matched.Grade, matched.Score, matched.Reasoning
		res.CurrentRank, res.StaleRank = matched.CurrentRank, matched.StaleRank
		full := currentDecisionGrade(q.Expected, r.envelopeItemIDsPerEnvelope(gradeEnvs, fullConstituents))
		res.FullConstituents = &full
	}
	return res
}

// currentDecisionGrade grades a current_decision expectation over one
// per-envelope ts selection, with the ranks the grade was taken from.
func currentDecisionGrade(exp Expected, envTs [][]string) ConstituentGrade {
	g := GradeCurrentDecision(exp.ItemIDs, exp.StaleItemIDs, envTs)
	return ConstituentGrade{
		Grade:       g.Grade,
		Score:       g.Score,
		Reasoning:   g.Reasoning,
		CurrentRank: MinEnvelopeRank(exp.ItemIDs, envTs),
		StaleRank:   MinEnvelopeRank(exp.StaleItemIDs, envTs),
	}
}

// plural returns "y" for n==1 and "ies" otherwise — a tiny helper for the
// conflict-abort message's "quer{y,ies}" grammar.
func plural(n int) string {
	if n == 1 {
		return "y"
	}
	return "ies"
}

// itemIDsOf recovers corpus ts values from envelope constituents via
// the permalink lookup, deduped in result order. Per-envelope constituent
// selection lives in envelopeItemIDs.
//
// For chunk envelopes it reads the matchedFirst selection, so that item_set
// graders see the retrieval-selected constituents (see grade.go). Current
// singleton envelopes carry identical Constituents and MatchedConstituents
// lists. The empty-MatchedConstituents fallback supports legacy envelopes.
func (r *Runner) itemIDsOf(envs []Envelope) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, e := range envs {
		for _, ts := range r.envelopeItemIDs(e, matchedFirst) {
			if _, dup := seen[ts]; dup {
				continue
			}
			seen[ts] = struct{}{}
			out = append(out, ts)
		}
	}
	return out
}

// constituentSelection picks which of an envelope's constituents
// envelopeItemIDs reads.
type constituentSelection int

const (
	// matchedFirst reads MatchedConstituents when non-empty, else the full
	// Constituents list for legacy envelopes. Current singleton envelopes
	// carry identical lists.
	// returned_item_ids, item_set and the primary current_decision grade
	// use it.
	matchedFirst constituentSelection = iota
	// fullConstituents always reads the full Constituents list, the whole
	// chunk the reader sees. QueryResult.FullConstituents uses it.
	fullConstituents
)

// envelopeItemIDs is the single per-envelope constituent selection shared
// by itemIDsOf and envelopeItemIDsPerEnvelope, so current_decision ranks
// and returned_item_ids can never disagree under the same selection. It
// returns one envelope's corpus ts values in constituent order, NOT deduped
// (itemIDsOf dedupes across the whole result list):
//   - read the constituents sel picks (see constituentSelection);
//   - map each constituent's permalink (source_ref) to its corpus ts via
//     State.ByPermalink;
//   - skip permalinks the corpus index doesn't know.
func (r *Runner) envelopeItemIDs(e Envelope, sel constituentSelection) []string {
	constits := e.Constituents
	if sel == matchedFirst && len(e.MatchedConstituents) > 0 {
		// Constituents and MatchedConstituents share an identical
		// anonymous element type, so the slices are directly assignable.
		constits = e.MatchedConstituents
	}
	var out []string
	for _, c := range constits {
		ts, ok := r.State.ByPermalink[c.SourceRef]
		if !ok {
			continue
		}
		out = append(out, ts)
	}
	return out
}

// envelopeItemIDsPerEnvelope returns one entry per envelope, in delivery
// order, holding that envelope's corpus ts values under sel
// (envelopeItemIDs). An envelope that resolves to nothing still gets an
// (empty) entry so that positions count ENVELOPES: entry i-1 is envelope
// rank i, the shape MinEnvelopeRank and GradeCurrentDecision consume.
// len(result) == len(envs) always.
func (r *Runner) envelopeItemIDsPerEnvelope(envs []Envelope, sel constituentSelection) [][]string {
	out := make([][]string, len(envs))
	for i, e := range envs {
		out[i] = r.envelopeItemIDs(e, sel)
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
	return writeReport(rep, path)
}

func writeReport(rep any, path string) error {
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
	fmt.Fprintf(w, "planner protocol slips: %d\n", rep.PlannerProtocolSlips)
	fmt.Fprintf(w, "corpus: %d ingested messages (%d DM messages excluded by the slack mapper)\n\n",
		rep.CorpusMessages, rep.SkippedDM)

	byCat := map[string][]QueryResult{}
	for _, res := range rep.Results {
		byCat[res.Category] = append(byCat[res.Category], res)
	}
	for _, cat := range sortedKeys(byCat) {
		fmt.Fprintf(w, "%s:\n", cat)
		for _, res := range byCat[cat] {
			fmt.Fprint(w, gradeLine(res))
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
	// One line per category, sorted, same spacing as the rollup: line so
	// the lines grep alike. None when CategoryRollup is empty/nil.
	for _, cat := range sortedKeys(rep.CategoryRollup) {
		fmt.Fprintf(w, "rollup[%s]:", cat)
		for _, g := range GradeOrder {
			fmt.Fprintf(w, "  %s=%d", g, rep.CategoryRollup[cat][g])
		}
		fmt.Fprintln(w)
	}
}

// gradeLine is one result's row in the RunAll log and PrintReport: grade,
// id and reasoning, plus "| full: [<grade>] <reasoning>" when the row has a
// FullConstituents grade, so a run shows both selections side by side.
func gradeLine(res QueryResult) string {
	line := fmt.Sprintf("  [%s] %-28s %s", res.Grade, res.QueryID, res.Reasoning)
	if fc := res.FullConstituents; fc != nil {
		line += fmt.Sprintf(" | full: [%s] %s", fc.Grade, fc.Reasoning)
	}
	return line + "\n"
}

// categoryRollup applies Rollup per result category. It returns nil when
// there are no results, so the report's category_rollup is omitted.
func categoryRollup(results []QueryResult) map[string]map[string]int {
	if len(results) == 0 {
		return nil
	}
	byCat := map[string][]string{}
	for _, res := range results {
		byCat[res.Category] = append(byCat[res.Category], res.Grade)
	}
	out := make(map[string]map[string]int, len(byCat))
	for cat, grades := range byCat {
		out[cat] = Rollup(grades)
	}
	return out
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
