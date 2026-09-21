// loadstate builds a persistent eval-corpus state directory and exits.
//
// It runs the same corpus load the eval harness performs (ingest
// corpus.jsonl through the production Slack mapping, drain the embed
// and chunk queues with the fake embedder) but into a caller-named
// state dir that OUTLIVES the process, so ad-hoc `recall query`
// experiments can be run against the standard eval fixture without
// invoking the planner-driven eval:
//
//	go run ./test/eval/cmd/loadstate -state-dir /tmp/recall-probe
//	RECALL_EMBEDDER=fake \
//	RECALL_FAKE_CONCEPT_TABLE=$PWD/test/eval/concepts/concepts.json \
//	  recall query --state-dir /tmp/recall-probe ...
//
// Written for the b.rgh/b.h7s retrieval-depth research (2026-09-20);
// kept because "stand up the eval corpus for hand queries" recurs.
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
	root := flag.String("root", "test/eval", "eval root directory")
	stateDir := flag.String("state-dir", "", "state directory to build (required; created if absent)")
	flag.Parse()

	if err := run(*root, *stateDir); err != nil {
		fmt.Fprintln(os.Stderr, "loadstate:", err)
		os.Exit(1)
	}
}

func run(root, stateDir string) error {
	if stateDir == "" {
		return fmt.Errorf("-state-dir is required")
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return err
	}
	records, err := corpusfmt.ReadCorpus(filepath.Join(root, "corpus", "corpus.jsonl"))
	if err != nil {
		return err
	}
	conceptsPath, err := filepath.Abs(filepath.Join(root, "concepts", "concepts.json"))
	if err != nil {
		return err
	}
	fmt.Printf("loading corpus (%d records) into %s ...\n", len(records), stateDir)
	state, err := harness.BuildState(context.Background(), records, conceptsPath, stateDir)
	if err != nil {
		return err
	}
	fmt.Printf("ingested %d messages (skipped: %d DM, %d subtype), embedded %d rows\n",
		state.Ingested, state.SkippedDM, state.SkippedSubtype, state.EmbeddedRows)
	fmt.Printf("concepts table: %s\n", conceptsPath)
	return nil
}
