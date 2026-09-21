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
	"fmt"
	"os"
	"path/filepath"
	"sync"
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

// Process-wide fake concept table cache. Written once per `go test`
// invocation into a STABLE, reused directory (StableBuildDir) rather than
// a fresh os.MkdirTemp tree per test process. The old code minted a random
// dir per invocation and never removed it, assuming "$TMPDIR is reaped by
// the OS" — false on the shared VM this repo is developed on (b.r1z; 560
// leaked dirs — tiny at 8 KB each, but the clearest proof the leak pattern
// propagates by copy-paste). A single reused location is self-limiting at
// one directory. Same discipline as EnsureRecallBinary.
//
// The stable dir is shared across every worktree and parallel `go test`
// process (all bots run as user `horde`). The old plain os.WriteFile
// truncated the shared JSON in place, so a parallel reader could observe an
// empty or partial file inside the truncate-write window. Two guards, same
// as EnsureRecallBinary: EnsureStableArtifact holds LOCK_SH for the life of
// this process (blocking any concurrent rebuilder's LOCK_EX until we exit),
// and WriteFileAtomic writes to a temp name + os.Rename so a reader sees
// either the old or the new file, never a truncated one.
var (
	sharedFakeConceptTableOnce sync.Once
	sharedFakeConceptTablePath string
	sharedFakeConceptTableErr  error
)

// EnsureFakeConceptTablePath lazily materialises testkit's canonical
// concept table to a temp file that survives for the whole `go test`
// invocation and returns its absolute path. Errors are returned to the
// caller (not fatalled) so it's usable from callers without a
// testing.TB — sanitisedServeEnv() being the primary consumer.
//
// The default-priming purpose (E14 t2.o7w.kh.33 rework — fake-tier
// probes need a table to load): serve subprocesses started via
// StartServe or the acceptance test/serve_lifecycle_test.go harness
// inherit RECALL_EMBEDDER=fake plus RECALL_FAKE_CONCEPT_TABLE=<this
// path>, so the tier-aware availability probe reports the embedder
// healthy by default. A test that wants a different tier can still
// override via ServeOptions.Env.
func EnsureFakeConceptTablePath() (string, error) {
	sharedFakeConceptTableOnce.Do(func() {
		tbl, err := NewFakeConceptTable()
		if err != nil {
			sharedFakeConceptTableErr = fmt.Errorf("build concept table: %w", err)
			return
		}
		blob, err := fake.MarshalConceptTableJSON(tbl)
		if err != nil {
			sharedFakeConceptTableErr = fmt.Errorf("marshal concept table: %w", err)
			return
		}
		dir, err := StableBuildDir("fake-concept-table")
		if err != nil {
			sharedFakeConceptTableErr = err
			return
		}
		sharedFakeConceptTablePath = filepath.Join(dir, FakeConceptTableFilename)
		sharedFakeConceptTableErr = EnsureStableArtifact(dir, func(string) error {
			if err := WriteFileAtomic(sharedFakeConceptTablePath, blob, 0o600); err != nil {
				return fmt.Errorf("write %q: %w", sharedFakeConceptTablePath, err)
			}
			return nil
		})
	})
	if sharedFakeConceptTableErr != nil {
		return "", sharedFakeConceptTableErr
	}
	return sharedFakeConceptTablePath, nil
}
