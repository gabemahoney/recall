package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// isolate scrubs environment so Execute doesn't inherit a real state dir and
// pins HOME to a temp dir so any accidental default resolution stays hermetic.
func isolate(t *testing.T) {
	t.Helper()
	t.Setenv(config.StateDirEnvVar, "")
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("HOME", t.TempDir())
}

func run(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Execute(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestExecute_NoArgsShowsUsage_NoStateDirTouched(t *testing.T) {
	isolate(t)
	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	code, stdout, stderr := run(t)
	if code != 0 {
		t.Fatalf("no-args exit: got %d, want 0. stderr=%q", code, stderr)
	}
	combined := stdout + stderr
	if !strings.Contains(combined, "Usage:") {
		t.Fatalf("no-args output should include Usage:, got %q", combined)
	}
	// Must not create the default state directory when only printing help.
	if _, err := os.Stat(filepath.Join(xdg, config.DefaultStateDirName)); err == nil {
		t.Fatalf("no-args must not create state dir under XDG_DATA_HOME")
	}
}

func TestExecute_HelpFlagShowsUsage_NoStateDirTouched(t *testing.T) {
	isolate(t)
	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	code, stdout, stderr := run(t, "--help")
	if code != 0 {
		t.Fatalf("--help exit: got %d, want 0. stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout+stderr, "Usage:") {
		t.Fatalf("--help output should contain Usage:")
	}
	if _, err := os.Stat(filepath.Join(xdg, config.DefaultStateDirName)); err == nil {
		t.Fatalf("--help must not create state dir")
	}
}

func TestExecute_UnknownSubcommand_NonZeroExitAndUsage(t *testing.T) {
	isolate(t)

	code, _, stderr := run(t, "this-command-does-not-exist")
	if code == 0 {
		t.Fatalf("unknown subcommand should exit non-zero, got 0. stderr=%q", stderr)
	}
	if !strings.Contains(stderr, "Usage:") {
		t.Fatalf("unknown subcommand should print usage on stderr, got %q", stderr)
	}
}

func TestExecute_QueryUsesResolvedStateDir_Plumbing(t *testing.T) {
	// Verify the resolved state-dir path is what the query command actually
	// receives at its strongest available seam: query resolves via
	// internal/config, so a valid flag path must materialize on disk and
	// config.DBPath(resolved) must point inside it. Since query is a stub
	// that errors after resolution, seeing the state dir exist proves the
	// resolver ran with the flag value.
	isolate(t)

	stateDir := filepath.Join(t.TempDir(), "explicit-state")
	code, _, stderr := run(t, "--state-dir", stateDir, "query", "hello")

	// The stub returns "not implemented yet" -> exit 1, message on stderr.
	if code == 0 {
		t.Fatalf("query stub should error, got exit 0")
	}
	if !strings.Contains(stderr, "not implemented") {
		t.Fatalf("expected stub error on stderr, got %q", stderr)
	}

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("state dir was not created via query path: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("resolved state dir %q not a directory", stateDir)
	}

	// The store layer, when it lands, will call config.DBPath on the
	// resolved dir. Assert that contract holds for the path query resolved.
	absState, _ := filepath.Abs(stateDir)
	db := config.DBPath(absState)
	if filepath.Dir(db) != absState {
		t.Fatalf("DBPath(%q)=%q not rooted in state dir", absState, db)
	}
	if filepath.Base(db) != config.DBFileName {
		t.Fatalf("DBPath basename: got %q want %q", filepath.Base(db), config.DBFileName)
	}
}

func TestExecute_QueryUsesEnvStateDir(t *testing.T) {
	isolate(t)
	envDir := filepath.Join(t.TempDir(), "env-state")
	t.Setenv(config.StateDirEnvVar, envDir)

	code, _, stderr := run(t, "query")
	if code == 0 {
		t.Fatalf("query stub should error, got 0. stderr=%q", stderr)
	}
	if _, err := os.Stat(envDir); err != nil {
		t.Fatalf("env-provided state dir was not created: %v", err)
	}
}

func TestExecute_QuerySurfacesStateDirError(t *testing.T) {
	isolate(t)

	// Point flag at a regular file so ResolveStateDir returns an error;
	// Execute must return non-zero and write the error to stderr.
	bad := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(bad, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	code, _, stderr := run(t, "--state-dir", bad, "query")
	if code == 0 {
		t.Fatalf("expected non-zero exit for invalid state dir")
	}
	if !strings.Contains(stderr, "state directory") {
		t.Fatalf("stderr should describe the state-dir error, got %q", stderr)
	}
}

func TestExecute_QueryAcceptsRepeatableTagAndSet(t *testing.T) {
	// Guards the flag surface promised by the ticket: --tag and --set are
	// repeatable. If a future refactor drops StringArray, parsing fails and
	// this test catches it before feature work piles on.
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "s")

	code, _, stderr := run(t,
		"--state-dir", stateDir,
		"query",
		"--tag", "a", "--tag", "b",
		"--set", "x", "--set", "y",
		"term",
	)
	// Stub still errors "not implemented", but parsing must succeed first.
	if !strings.Contains(stderr, "not implemented") {
		t.Fatalf("expected stub error (post-parse), got %q (code=%d)", stderr, code)
	}
}
