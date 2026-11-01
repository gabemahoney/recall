// eval runs the recall retrieval evaluation: load the Slack-shaped
// corpus into a fresh state directory, hand each natural-language
// query to the eval-planner skill (driven by the batch seam), execute
// the planned `recall query` via the CLI, grade the results against
// the hand-labeled expectations, and emit a grade matrix (stdout) plus
// results/last-run.json.
//
// Usage (from the repo root):
//
//	go run ./test/eval/cmd/eval [-root test/eval]
//	                            [-state-dir DIR] [-query id] [-out FILE]
//	                            [-force-max-total N] [-repeats N]
//
// -repeats N (default 1) acquires fresh plans for each run. For N > 1, stdout
// summarizes grade-count means and spread, and -out contains an aggregate with
// every individual report. N = 1 preserves the single-run output and report.
//
// -force-max-total N pins the recall --max-total delivery budget onto EVERY
// invocation in the run, overriding the eval-planner's per-query choice. It
// lets an operator run a graded depth sweep; without it the planner sets
// --max-total, so no depth sweep is possible. The override forces the delivery
// budget MECHANICALLY — it is NOT a "depth" knob (retrieval depth is
// maxTotal+1 envelopes [saturating at math.MaxInt; see core.QueryPage and
// core.foldItemHits], so forcing the budget is currently the only way to reach
// a depth; a separate depth override would need its own flag). If the planner
// also set
// a DIFFERENT --max-total on any query, the whole run aborts with an error
// naming the conflicts (no silent override). When active, the grader consumes
// only a fixed 100-envelope head (see harness.forcedGradeHead) and the report
// records forced_max_total / graded_head so the artifact is self-describing.
//
// Planning (documented in test/eval/README.md): a single `claude -p`
// invocation per run drives the repo-local eval-planner skill for the
// whole batch; the planned queries are captured from the skill's
// output file and fed through the unchanged execute/grade pipeline.
// The signed-in Enterprise Claude login is the sole credential path.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
	"github.com/gabemahoney/recall/test/eval/harness"
)

// repoRoot walks up from start looking for go.mod. It's used to
// anchor the batch input/output temp files under the repo root per
// the permission-model amendment.
func repoRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not locate go.mod above %s", start)
		}
		dir = parent
	}
}

// assertPathSafe rejects a path that is not absolute or that contains
// whitespace, naming the cause. The batch input/output paths are derived
// from the repo root and threaded into the eval-planner prompt, which the
// skill parses by whitespace-splitting; a stray space or a relative path
// would fail obscurely downstream. Mirrors the eval_live smoke's
// assertPathSafe for the production run path.
func assertPathSafe(label, p string) error {
	if !filepath.IsAbs(p) {
		return fmt.Errorf("%s %q is not absolute (batch paths must be absolute)", label, p)
	}
	if strings.ContainsAny(p, " \t\n\r") {
		return fmt.Errorf("%s %q contains whitespace (batch paths must be whitespace-free; the eval-planner prompt is whitespace-split)", label, p)
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "eval:", err)
		os.Exit(1)
	}
}

func run() error {
	root := flag.String("root", "test/eval", "eval suite root directory")
	stateDir := flag.String("state-dir", "", "recall state directory (default: a fresh temp dir, removed on exit)")
	only := flag.String("query", "", "run only the query with this id")
	out := flag.String("out", "", "report path (default <root>/results/last-run.json)")
	repeats := flag.Int("repeats", 1, "number of fresh planner runs (>=1; multiple runs report grade-count mean and spread)")
	// -force-max-total pins recall --max-total onto every invocation (0 = off,
	// matching the Plan.MaxTotal absent sentinel). Validated below: value >= 1
	// when provided; 0 is off; negatives are rejected — mirroring Plan.MaxTotal,
	// where an explicit 0 is unrepresentable and negatives are illegal. See the
	// package doc comment and harness.Runner.ForceMaxTotal for semantics.
	forceMaxTotal := flag.Int("force-max-total", 0, "pin recall --max-total onto every invocation for a depth sweep (>=1; 0 = off; overrides the planner's per-query choice, aborts on planner conflict)")
	flag.Parse()

	if *repeats < 1 {
		return fmt.Errorf("-repeats: must be >= 1 (got %d)", *repeats)
	}
	if *forceMaxTotal < 0 {
		return fmt.Errorf("-force-max-total: must be >= 1 (got %d); use 0 or omit to disable", *forceMaxTotal)
	}

	ctx := context.Background()

	m, err := corpusfmt.LoadManifest(filepath.Join(*root, "corpus", "manifest.yaml"))
	if err != nil {
		return err
	}
	records, err := corpusfmt.ReadCorpus(filepath.Join(*root, "corpus", "corpus.jsonl"))
	if err != nil {
		return err
	}
	queries, err := harness.LoadQueries(filepath.Join(*root, "queries", "queries.yaml"))
	if err != nil {
		return err
	}
	if *only != "" {
		var filtered []harness.Query
		for _, q := range queries {
			if q.ID == *only {
				filtered = append(filtered, q)
			}
		}
		if len(filtered) == 0 {
			return fmt.Errorf("no query with id %q", *only)
		}
		queries = filtered
	}

	dir := *stateDir
	if dir == "" {
		tmp, err := os.MkdirTemp("", "recall-eval-state-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		dir = tmp
	}
	conceptsPath, err := filepath.Abs(filepath.Join(*root, "concepts", "concepts.json"))
	if err != nil {
		return err
	}

	fmt.Printf("loading corpus (%d records) into %s ...\n", len(records), dir)
	state, err := harness.BuildState(ctx, records, conceptsPath, dir)
	if err != nil {
		return err
	}
	fmt.Printf("ingested %d messages (skipped: %d DM, %d subtype), embedded %d rows\n",
		state.Ingested, state.SkippedDM, state.SkippedSubtype, state.EmbeddedRows)

	binDir, err := os.MkdirTemp("", "recall-eval-bin-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(binDir)
	bin, err := harness.BuildRecallBinary(ctx, binDir)
	if err != nil {
		return err
	}

	exec := &harness.Executor{
		BinPath:      bin,
		StateDir:     dir,
		ConceptsPath: conceptsPath,
		ResolveChannel: func(name string) (string, bool) {
			c, ok := m.ChannelByKey(name)
			return c.ID, ok
		},
		ResolveAuthor: func(name string) (string, bool) {
			u, ok := m.UserByKey(name)
			return u.ID, ok
		},
	}

	// Batch input/output temp files must live UNDER the repo root
	// (permission-model amendment): the claude-CLI
	// invoker will only be allowed to Read/Write in-cwd.
	// Absolute, whitespace-free paths in a git-ignored temp dir,
	// cleaned up after the run.
	rr, err := repoRoot(*root)
	if err != nil {
		return err
	}
	// The eval-planner skill parses its prompt by whitespace-splitting
	// the input=/output= tokens (see .claude/skills/eval-planner), so a
	// repo path containing a space would tokenize into extra fields and
	// fail obscurely inside the model. The permission model also pins
	// absolute paths. Validate loudly here with a named cause — this
	// mirrors live_smoke_test.go's assertPathSafe intent for the
	// production path.
	if err := assertPathSafe("repo root", rr); err != nil {
		return err
	}
	batchParent := filepath.Join(rr, "test", "eval", ".batch-tmp")
	if err := os.MkdirAll(batchParent, 0o755); err != nil {
		return fmt.Errorf("mkdir batch temp parent: %w", err)
	}
	batchTmp, err := os.MkdirTemp(batchParent, "run-")
	if err != nil {
		return fmt.Errorf("mkdir batch temp: %w", err)
	}
	defer os.RemoveAll(batchTmp)
	inputPath := filepath.Join(batchTmp, "input.json")
	outputPath := filepath.Join(batchTmp, "output.json")

	// Materialize the PATH-shadowing `recall` wrapper
	// so bare `recall` in the eval-planner skill's Bash calls resolves
	// to the wrapper, which pins state to the eval's state dir and
	// forces fake-tier env. The wrapper dir must NOT collide with the
	// dir holding the real binary — MaterializeWrapper hard-fails on
	// that. Use a separate temp dir.
	wrapperDir, err := os.MkdirTemp("", "recall-eval-wrapper-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(wrapperDir)
	_, pathEnv, err := harness.MaterializeWrapper(harness.WrapperSpec{
		BinPath:      bin,
		EvalStateDir: dir,
		ConceptsPath: conceptsPath,
		Dir:          wrapperDir,
	})
	if err != nil {
		return err
	}

	// Real headless claude-CLI invoker. It runs `claude -p` on the
	// repo-local eval-planner skill for the whole batch under the
	// pinned permission model (see harness/invoker.go). No fallback:
	// launch or nonzero-exit failures abort the run.
	invoker, err := harness.NewClaudeInvoker(pathEnv)
	if err != nil {
		return err
	}

	seam := &harness.BatchSeam{
		Invoker:      invoker,
		StateDir:     dir,
		ConceptsPath: conceptsPath,
		Log:          os.Stdout,
	}
	fmt.Printf("planner: %s\n", seam.PlannerName())

	runner := &harness.Runner{
		Manifest:      m,
		State:         state,
		Batch:         seam,
		Exec:          exec,
		InputPath:     inputPath,
		OutputPath:    outputPath,
		ForceMaxTotal: *forceMaxTotal,
	}
	outPath := *out
	if outPath == "" {
		outPath = filepath.Join(*root, "results", "last-run.json")
	}
	if *repeats == 1 {
		fmt.Printf("running %d queries ...\n", len(queries))
		rep, err := runner.RunAll(ctx, queries, os.Stdout)
		if err != nil {
			return err
		}
		harness.SortResults(rep.Results)
		harness.PrintReport(os.Stdout, rep)
		if err := harness.WriteReport(rep, outPath); err != nil {
			return err
		}
	} else {
		fmt.Printf("running %d queries, %d repeats ...\n", len(queries), *repeats)
		rep, err := runner.RunRepeated(ctx, queries, *repeats, os.Stdout)
		if err != nil {
			return err
		}
		for _, run := range rep.Reports {
			harness.SortResults(run.Results)
		}
		harness.PrintRepeatedReport(os.Stdout, rep)
		if err := harness.WriteRepeatedReport(rep, outPath); err != nil {
			return err
		}
	}
	fmt.Printf("report written to %s\n", outPath)
	return nil
}
