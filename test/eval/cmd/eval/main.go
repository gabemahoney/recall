// eval runs the recall retrieval evaluation: load the Slack-shaped
// corpus into a fresh state directory, hand each natural-language
// query to an LLM planner, execute the planned `recall query` via the
// CLI, grade the results against the hand-labeled expectations, and
// emit a grade matrix (stdout) plus results/last-run.json.
//
// Usage (from the repo root):
//
//	go run ./test/eval/cmd/eval [-root test/eval] [-planner auto|anthropic|llama]
//	                            [-state-dir DIR] [-query id] [-out FILE]
//
// Planner backend selection (documented in test/eval/README.md):
// ANTHROPIC_API_KEY set → Anthropic Messages API; otherwise the local
// llama-server named by RECALL_LLM_ENDPOINT (default loopback :8081).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
	"github.com/gabemahoney/recall/test/eval/harness"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "eval:", err)
		os.Exit(1)
	}
}

func run() error {
	root := flag.String("root", "test/eval", "eval suite root directory")
	plannerKind := flag.String("planner", "auto", "planner backend: auto, anthropic, llama")
	stateDir := flag.String("state-dir", "", "recall state directory (default: a fresh temp dir, removed on exit)")
	only := flag.String("query", "", "run only the query with this id")
	out := flag.String("out", "", "report path (default <root>/results/last-run.json)")
	flag.Parse()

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

	planner, err := harness.NewPlanner(*plannerKind, m)
	if err != nil {
		return err
	}
	fmt.Printf("planner: %s\n", planner.Name())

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

	runner := &harness.Runner{Manifest: m, State: state, Planner: planner, Exec: exec}
	fmt.Printf("running %d queries ...\n", len(queries))
	rep := runner.RunAll(ctx, queries, os.Stdout)

	harness.SortResults(rep.Results)
	harness.PrintReport(os.Stdout, rep)

	outPath := *out
	if outPath == "" {
		outPath = filepath.Join(*root, "results", "last-run.json")
	}
	if err := harness.WriteReport(rep, outPath); err != nil {
		return err
	}
	fmt.Printf("report written to %s\n", outPath)
	return nil
}
