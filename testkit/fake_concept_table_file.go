package testkit

// CLI-tier bridge that hands the canonical fake concept table to
// cmd/recall via the RECALL_FAKE_CONCEPT_TABLE JSON file (SR-10.2
// unit-tier CLI seam, t3.o7w.cc.6t.k5).
//
// # Why a JSON file, not an in-process factory?
//
// cmd/recall must not import testkit (production import-graph
// hygiene: the CLI ships without corpus, concepts, or test scaffolding
// linked in). The clean cross-boundary handoff is a JSON file: this
// helper writes testkit's canonical concept table to a temp path
// registered with tb.Cleanup, then the test sets
// RECALL_FAKE_CONCEPT_TABLE to that path and cmd/recall's
// resolveEmbedder loads it via fake.LoadConceptTable.
//
// Usage in a CLI e2e test:
//
//	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
//	t.Setenv(config.FakeConceptTablePathEnvVar,
//	    testkit.WriteFakeConceptTableJSON(t))
//	// then run the CLI; it will construct the fake with THIS table.

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/internal/embed/fake"
)

// FakeConceptTableFilename is the base name used inside the temp dir
// so operator-visible log lines identify the file as testkit's.
const FakeConceptTableFilename = "testkit-fake-concept-table.json"

// WriteFakeConceptTableJSON builds testkit's canonical concept table,
// serialises it to a JSON file under tb.TempDir(), and returns the
// absolute path. Fatals via tb on any error — corrupt concept-table
// setup would mask the failure being tested for.
//
// The written file is compatible with fake.LoadConceptTable byte-for-
// byte and describes the same concept space the corpus paraphrase
// constants are designed against, so k5's "conceptual query recalls
// paraphrase target" holds when cmd/recall hydrates from this file.
func WriteFakeConceptTableJSON(tb testing.TB) string {
	tb.Helper()
	tbl, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatalf("testkit.WriteFakeConceptTableJSON: build concept table: %v", err)
	}
	blob, err := fake.MarshalConceptTableJSON(tbl)
	if err != nil {
		tb.Fatalf("testkit.WriteFakeConceptTableJSON: marshal: %v", err)
	}
	path := filepath.Join(tb.TempDir(), FakeConceptTableFilename)
	if err := os.WriteFile(path, blob, 0o600); err != nil {
		tb.Fatalf("testkit.WriteFakeConceptTableJSON: write %q: %v", path, err)
	}
	return path
}
