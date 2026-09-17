// gencorpus regenerates test/eval/corpus/corpus.jsonl and index.json
// from the storyline YAMLs. Deterministic: unchanged sources reproduce
// the outputs byte-for-byte (the property the hand-labeled queries
// depend on).
//
// Usage (from the repo root):
//
//	go run ./test/eval/cmd/gencorpus [-root test/eval]
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gabemahoney/recall/test/eval/gen"
)

func main() {
	root := flag.String("root", "test/eval", "eval suite root directory")
	flag.Parse()

	recs, idx, err := gen.Generate(
		filepath.Join(*root, "corpus", "manifest.yaml"),
		filepath.Join(*root, "corpus", "src"),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := gen.WriteOutputs(recs, idx,
		filepath.Join(*root, "corpus", "corpus.jsonl"),
		filepath.Join(*root, "corpus", "index.json"),
	); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d records, %d index refs\n", len(recs), len(idx))
}
