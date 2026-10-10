package main

// Temp state dir cleanup (bee b.xnf). Scope: when run() mints its own state
// dir (no -state-dir), that dir must be removed on EVERY return path, not
// only on success. $TMPDIR is not reaped on this host, so an early error
// return used to leak one recall-score-probe-* dir per failed invocation.
//
// Hermetic: $TMPDIR points at an empty t.TempDir(), the real eval corpus
// loads from -root ../.. (a bogus root would fail BEFORE the MkdirTemp under
// test), and RECALL_TEI_ENDPOINT is an ftp:// URL that ResolveTEIEndpoint
// rejects after MkdirTemp but before any network access. What deliberately
// lives elsewhere: the success path needs a real TEI embedder and is not
// unit-tested; run it by hand per the usage doc in main.go.

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// withArgs installs args as os.Args and a fresh flag.CommandLine for the
// duration of fn, restoring both afterward. run() registers flags on the
// process-global flag.CommandLine, so each invocation needs a clean set to
// avoid "flag redefined" panics across tests. Same pattern as
// cmd/eval/force_flag_test.go.
func withArgs(t *testing.T, args []string, fn func()) {
	t.Helper()
	origArgs := os.Args
	origFlags := flag.CommandLine
	t.Cleanup(func() {
		os.Args = origArgs
		flag.CommandLine = origFlags
	})
	os.Args = append([]string{"score-probe"}, args...)
	flag.CommandLine = flag.NewFlagSet("score-probe", flag.ContinueOnError)
	fn()
}

// captureStdout runs fn with os.Stdout redirected to a file and returns what
// fn printed. The file lives in t.TempDir(), which is safe even after a
// $TMPDIR swap: every t.TempDir() call is a sibling under one per-test parent
// created by the FIRST call, so it never lands inside a redirected scratch.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatalf("create stdout capture: %v", err)
	}
	defer f.Close()
	orig := os.Stdout
	t.Cleanup(func() { os.Stdout = orig }) // restore even if fn panics
	os.Stdout = f
	fn()
	os.Stdout = orig
	out, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatalf("read stdout capture: %v", err)
	}
	return string(out)
}

// TestRun_EarlyErrorRemovesTempStateDir is the b.xnf fails-before/
// passes-after guard for score-probe: before the fix, removal ran only at
// the end of the success path, so the TEI-endpoint error return left
// scratch/recall-score-probe-<random>/ behind.
func TestRun_EarlyErrorRemovesTempStateDir(t *testing.T) {
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	if got := os.TempDir(); got != scratch {
		t.Fatalf("os.TempDir() = %q after $TMPDIR redirect, want %q (the empty-scratch assertion below would be vacuous)", got, scratch)
	}
	t.Setenv(config.TEIEndpointEnvVar, "ftp://x")

	var runErr error
	stdout := captureStdout(t, func() {
		withArgs(t, []string{"-root", "../.."}, func() { runErr = run() })
	})

	// The failure must be the injected endpoint, which run() resolves only
	// AFTER creating its state dir. Any earlier failure (e.g. corpus load)
	// would make the empty-scratch check below vacuous.
	if runErr == nil {
		t.Fatalf("run() succeeded with %s=ftp://x; want a TEI endpoint error", config.TEIEndpointEnvVar)
	}
	if msg := runErr.Error(); !strings.Contains(msg, "TEI endpoint") || !strings.Contains(msg, "ftp://x") {
		t.Fatalf("run() error %q, want the TEI endpoint rejection of ftp://x", msg)
	}
	if !strings.Contains(stdout, filepath.Join(scratch, "recall-score-probe-")) {
		t.Fatalf("run() never announced a state dir under %q (stdout %q); the temp dir under test was not created", scratch, stdout)
	}

	entries, err := os.ReadDir(scratch)
	if err != nil {
		t.Fatalf("read redirected temp dir %q: %v", scratch, err)
	}
	if len(entries) > 0 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("run() left %v in os.TempDir() %q after an error return (b.xnf leak regression: nothing reaps $TMPDIR on this host)", names, scratch)
	}
}
