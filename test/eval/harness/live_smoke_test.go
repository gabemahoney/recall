//go:build eval_live

package harness

// Live end-to-end smoke test for the batch seam + real `claude -p`
// invoker (SRD SR-13.5). Gated behind //go:build eval_live so untagged
// `go test ./...` never dials Claude. Reachable only via the dedicated
// make target; requires a logged-in Enterprise Claude host and MUST
// succeed with no ANTHROPIC_API_KEY / ANTHROPIC_BASE_URL /
// ANTHROPIC_MODEL set.
//
// This is the ONE live test — hermetic seam/correlation/failure classes
// live in batch_test.go; hermetic invoker command-shape assertions live
// in invoker_test.go (created concurrently). This file adds no
// coverage those files already own.
//
// Artifacts (batch input, batch output, state dir) are logged after the
// run and NOT deleted, so the Epic-t1.ou8.y2 acceptance criterion ("the
// user can inspect the transcript/output to confirm --help discovery")
// is satisfiable by hand off the retained JSON.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

func TestLiveClaudeSmoke(t *testing.T) {
	ctx := context.Background()

	// 1) Load the labeled query set — the FULL queries.yaml, no
	// per-question filtering. The seam's whole-batch timeout governs.
	queries, err := LoadQueries("../queries/queries.yaml")
	if err != nil {
		t.Fatalf("LoadQueries: %v", err)
	}
	if len(queries) == 0 {
		t.Fatal("queries.yaml loaded zero queries")
	}

	// 2) Build state + corpus (identical helper chain to e2e_test.go).
	m, err := corpusfmt.LoadManifest("../corpus/manifest.yaml")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	recs, err := corpusfmt.ReadCorpus("../corpus/corpus.jsonl")
	if err != nil {
		t.Fatalf("ReadCorpus: %v", err)
	}
	conceptsPath, err := absPath(t, "../concepts/concepts.json")
	if err != nil {
		t.Fatalf("absPath concepts: %v", err)
	}

	state, err := BuildState(ctx, recs, conceptsPath, t.TempDir())
	if err != nil {
		t.Fatalf("BuildState: %v", err)
	}

	binDir := t.TempDir()
	bin, err := BuildRecallBinary(ctx, binDir)
	if err != nil {
		t.Fatalf("BuildRecallBinary: %v", err)
	}

	// 3) Materialize the PATH-shadowing wrapper into its OWN dedicated
	// temp dir (distinct from the built-binary dir — MaterializeWrapper
	// otherwise refuses on a collision).
	wrapperDir := t.TempDir()
	wrapperPath, pathEnv, err := MaterializeWrapper(WrapperSpec{
		BinPath:      bin,
		EvalStateDir: state.StateDir,
		ConceptsPath: conceptsPath,
		Dir:          wrapperDir,
	})
	if err != nil {
		t.Fatalf("MaterializeWrapper: %v", err)
	}
	t.Logf("wrapper: %s", wrapperPath)

	// 4) Construct the REAL ClaudeInvoker on the wrapper-first PATH.
	invoker, err := NewClaudeInvoker(pathEnv)
	if err != nil {
		t.Fatalf("NewClaudeInvoker: %v", err)
	}

	// 5) Batch input/output paths MUST be absolute, whitespace-free,
	// and UNDER THE REPO ROOT (Epic t1.ou8.y2 amended permission model:
	// in-cwd Write is auto-accepted under --permission-mode acceptEdits;
	// out-of-cwd Write remains DENIED). test/eval/.batch-tmp/ is
	// git-ignored (see repo .gitignore). We create it under the module
	// root discovered at build time; we do NOT delete the input/output
	// files after the run — artifact retention is part of the SR-13.5
	// acceptance criterion.
	root, err := findModuleRoot()
	if err != nil {
		t.Fatalf("findModuleRoot: %v", err)
	}
	batchDir := filepath.Join(root, "test", "eval", ".batch-tmp")
	if err := os.MkdirAll(batchDir, 0o755); err != nil {
		t.Fatalf("mkdir batch-tmp: %v", err)
	}
	// Unique file names per run so successive live smokes don't
	// clobber each other's retained artifacts. testName() sanitizes
	// t.Name() so it survives filesystem constraints, and the pid
	// disambiguates concurrent runs.
	stem := fmt.Sprintf("live-%s-%d", sanitizeForFilename(t.Name()), os.Getpid())
	inputPath := filepath.Join(batchDir, stem+"-input.json")
	outputPath := filepath.Join(batchDir, stem+"-output.json")
	assertPathSafe(t, "InputPath", inputPath)
	assertPathSafe(t, "OutputPath", outputPath)

	// 6) Wire the real seam. Leave Timeout at its default
	// (DefaultBatchTimeout) so exactly one timeout layer governs the
	// run (SR-11.1). Do NOT add any second timeout layer here.
	seam := &BatchSeam{
		Invoker:      invoker,
		StateDir:     state.StateDir,
		ConceptsPath: conceptsPath,
		Log:          testWriter{t},
	}

	exec := &Executor{
		BinPath:      bin,
		StateDir:     state.StateDir,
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

	runner := &Runner{
		Manifest:   m,
		State:      state,
		Batch:      seam,
		Exec:       exec,
		InputPath:  inputPath,
		OutputPath: outputPath,
	}

	rep, err := runner.RunAll(ctx, queries, testWriter{t})

	// Log artifact locations regardless of pass/fail so the operator
	// can inspect the transcript/output by hand.
	t.Logf("live smoke artifacts (retained; NOT deleted):")
	t.Logf("  batch input : %s", inputPath)
	t.Logf("  batch output: %s", outputPath)
	t.Logf("  state dir   : %s", state.StateDir)

	if err != nil {
		// Name the zero-designation sentinel explicitly so a
		// misconfigured permission-set / skill / wrapper failure surfaces
		// as the actionable signal, not a generic "run failed".
		if errors.Is(err, ErrBatchZeroDesignations) {
			t.Fatalf("RunAll aborted with ErrBatchZeroDesignations "+
				"(skill produced ZERO designated invocations across all query ids — "+
				"check permission model, skill wiring, and wrapper PATH): %v", err)
		}
		t.Fatalf("RunAll: %v", err)
	}

	// 7) Report-header assertions.
	if rep.PlannerBackend != invoker.Name() {
		t.Errorf("Report.PlannerBackend = %q, want %q",
			rep.PlannerBackend, invoker.Name())
	}
	if rep.Transport != "cli" {
		t.Errorf("Report.Transport = %q, want %q", rep.Transport, "cli")
	}

	// 8) Every input question ID appears graded exactly once. Per-
	// question F is allowed (grade quality couples to model behavior);
	// coverage is not negotiable.
	seen := make(map[string]int, len(queries))
	for _, res := range rep.Results {
		seen[res.QueryID]++
	}
	for _, q := range queries {
		switch seen[q.ID] {
		case 0:
			t.Errorf("query %q missing from results", q.ID)
		case 1:
			// expected — exactly once
		default:
			t.Errorf("query %q appeared %d times in results; want exactly 1",
				q.ID, seen[q.ID])
		}
	}

	// 9) RawInvocation must be non-empty for every result that carries
	// a designation. In seam terms: every row EXCEPT the SR-6
	// per-question failure classes whose failure precedes designation
	// (missing-entry, no-designation, duplicate-designation). Parse-
	// error and unmapped-flag rows still carry RawInvocation. We
	// approximate this by checking that any row whose grade is
	// non-F, OR whose error prefix indicates parse-error / unmapped-
	// flag, has a non-empty RawInvocation.
	// Also: track grades for the liveness assertion below.
	nonF := 0
	var gradeLines []string
	for _, res := range rep.Results {
		gradeLines = append(gradeLines, fmt.Sprintf("  [%s] %-28s err=%q raw=%q",
			res.Grade, res.QueryID, res.Error, res.RawInvocation))
		if res.Grade != "F" {
			nonF++
			if res.RawInvocation == "" {
				t.Errorf("query %s graded %s but RawInvocation is empty",
					res.QueryID, res.Grade)
			}
			continue
		}
		// F-graded row: only the pre-designation failure classes are
		// permitted to have empty RawInvocation.
		if res.RawInvocation != "" {
			continue
		}
		// Empty RawInvocation on an F row — check the error prefix:
		// it must be one of the SR-6 pre-designation classes.
		preDesignation := strings.HasPrefix(res.Error, errPrefixMissingEntry) ||
			strings.HasPrefix(res.Error, errPrefixNoDesignation) ||
			strings.HasPrefix(res.Error, errPrefixDuplicateDesignation)
		if !preDesignation {
			t.Errorf("query %s: F row with empty RawInvocation "+
				"but error is not a pre-designation class: %q",
				res.QueryID, res.Error)
		}
	}

	// 10) Liveness floor: AT LEAST ONE non-F grade. Higher floors
	// would couple this test to model quality; a lone non-F grade
	// proves the whole path (skill discovers `recall --help`, plans
	// something reasonable for at least one question, wrapper routes,
	// exec grades) worked end-to-end.
	if nonF == 0 {
		t.Errorf("liveness floor: zero non-F grades across %d queries — "+
			"the end-to-end path produced no successful designation. "+
			"Grade matrix:\n%s",
			len(rep.Results), strings.Join(gradeLines, "\n"))
	}
}

// sanitizeForFilename replaces filesystem-unsafe characters (notably
// '/' produced by subtests) with underscores.
func sanitizeForFilename(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// assertPathSafe fails the test if p is not absolute or contains
// whitespace — the amended permission model + SR-2.2 both require this.
func assertPathSafe(t *testing.T, label, p string) {
	t.Helper()
	if !filepath.IsAbs(p) {
		t.Fatalf("%s %q not absolute", label, p)
	}
	if strings.ContainsAny(p, " \t\n\r") {
		t.Fatalf("%s %q contains whitespace", label, p)
	}
}
