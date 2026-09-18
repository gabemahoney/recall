package testkit

// Untagged unit tests for release_discovery.go's pure-walk helpers.
// Runs under an ordinary `go test ./testkit/...` invocation — no
// release backend required.

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestListQueryFilesFS_SyntheticFS(t *testing.T) {
	fsys := fstest.MapFS{
		"queries/COVERAGE.md":               &fstest.MapFile{Data: []byte("# doc")},
		"queries/lexical/one.jsonl":         &fstest.MapFile{Data: []byte("{}\n")},
		"queries/lexical/two.jsonl":         &fstest.MapFile{Data: []byte("{}\n")},
		"queries/semantic/a.jsonl":          &fstest.MapFile{Data: []byte("{}\n")},
		"queries/semantic/README.txt":       &fstest.MapFile{Data: []byte("skip")},
		"queries/nested/deeper/deep.jsonl":  &fstest.MapFile{Data: []byte("{}\n")},
		"queries/failure_matrix/a.jsonl":    &fstest.MapFile{Data: []byte("{}\n")},
	}
	got, err := ListQueryFilesFS(fsys, "queries")
	if err != nil {
		t.Fatalf("ListQueryFilesFS: %v", err)
	}
	want := []string{
		"queries/failure_matrix/a.jsonl",
		"queries/lexical/one.jsonl",
		"queries/lexical/two.jsonl",
		"queries/nested/deeper/deep.jsonl",
		"queries/semantic/a.jsonl",
	}
	if len(got) != len(want) {
		t.Fatalf("count mismatch\n  got:  %v\n  want: %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("index %d: got %q want %q", i, got[i], want[i])
		}
	}
}

func TestListEmbeddedQueryFiles_NonEmptyAndAllCategories(t *testing.T) {
	got, err := ListEmbeddedQueryFiles()
	if err != nil {
		t.Fatalf("ListEmbeddedQueryFiles: %v", err)
	}
	if len(got) == 0 {
		t.Fatalf("embedded discovery returned zero files — either the //go:embed regressed or the testdata tree is empty")
	}
	// Every path is under the pinned embed root and .jsonl.
	for _, p := range got {
		if !strings.HasPrefix(p, QueryFilesEmbedRoot+"/") {
			t.Errorf("path %q missing embed root prefix %q", p, QueryFilesEmbedRoot+"/")
		}
		if !strings.HasSuffix(p, ".jsonl") {
			t.Errorf("path %q not a .jsonl", p)
		}
		if strings.Contains(p, "COVERAGE.md") {
			t.Errorf("COVERAGE.md leaked into discovery: %q", p)
		}
	}
	// Every SR-10.4 category directory that ships an entry must be
	// represented — a fixture drop that killed a category should fail
	// this test before the release suite silently under-covers.
	wantCategories := []string{
		"annotation", "browse", "chunking", "contract", "failure_matrix",
		"hybrid", "lexical", "pagination", "recency", "semantic",
	}
	seen := map[string]bool{}
	for _, p := range got {
		rel := strings.TrimPrefix(p, QueryFilesEmbedRoot+"/")
		if i := strings.Index(rel, "/"); i > 0 {
			seen[rel[:i]] = true
		}
	}
	for _, c := range wantCategories {
		if !seen[c] {
			t.Errorf("category %q missing from embedded discovery", c)
		}
	}
}
