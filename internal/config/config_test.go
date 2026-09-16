package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// clearStateEnv scrubs env vars that influence ResolveStateDir so each test
// starts from a known base regardless of the caller's environment.
func clearStateEnv(t *testing.T) {
	t.Helper()
	t.Setenv(StateDirEnvVar, "")
	t.Setenv("XDG_DATA_HOME", "")
	// HOME is consulted only when XDG_DATA_HOME is empty; pin it to a temp
	// dir so DefaultStateDir() never resolves to the developer's real home.
	t.Setenv("HOME", t.TempDir())
}

func TestResolveStateDir_FlagWinsOverEnvAndDefault(t *testing.T) {
	clearStateEnv(t)

	flagDir := filepath.Join(t.TempDir(), "flag-dir")
	envDir := filepath.Join(t.TempDir(), "env-dir")
	xdg := t.TempDir()

	t.Setenv(StateDirEnvVar, envDir)
	t.Setenv("XDG_DATA_HOME", xdg)

	got, err := ResolveStateDir(flagDir)
	if err != nil {
		t.Fatalf("ResolveStateDir: %v", err)
	}
	wantAbs, _ := filepath.Abs(flagDir)
	if got != wantAbs {
		t.Fatalf("flag precedence: got %q, want %q", got, wantAbs)
	}
	if _, err := os.Stat(envDir); err == nil {
		t.Fatalf("env dir %q should not have been created when flag is set", envDir)
	}
	if _, err := os.Stat(filepath.Join(xdg, DefaultStateDirName)); err == nil {
		t.Fatalf("default dir under xdg should not have been created when flag is set")
	}
}

func TestResolveStateDir_EnvWinsOverDefault(t *testing.T) {
	clearStateEnv(t)

	envDir := filepath.Join(t.TempDir(), "env-dir")
	xdg := t.TempDir()

	t.Setenv(StateDirEnvVar, envDir)
	t.Setenv("XDG_DATA_HOME", xdg)

	got, err := ResolveStateDir("")
	if err != nil {
		t.Fatalf("ResolveStateDir: %v", err)
	}
	wantAbs, _ := filepath.Abs(envDir)
	if got != wantAbs {
		t.Fatalf("env precedence: got %q, want %q", got, wantAbs)
	}
	if _, err := os.Stat(filepath.Join(xdg, DefaultStateDirName)); err == nil {
		t.Fatalf("default dir under xdg should not have been created when env is set")
	}
}

func TestResolveStateDir_DefaultUsesXDGDataHome(t *testing.T) {
	clearStateEnv(t)

	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	got, err := ResolveStateDir("")
	if err != nil {
		t.Fatalf("ResolveStateDir: %v", err)
	}
	wantAbs, _ := filepath.Abs(filepath.Join(xdg, DefaultStateDirName))
	if got != wantAbs {
		t.Fatalf("default precedence: got %q, want %q", got, wantAbs)
	}
	info, err := os.Stat(got)
	if err != nil {
		t.Fatalf("default dir was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("default path %q is not a directory", got)
	}
}

func TestResolveStateDir_CreatesNonexistentDir(t *testing.T) {
	clearStateEnv(t)

	target := filepath.Join(t.TempDir(), "nested", "recall-state")
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("precondition: %q should not exist yet", target)
	}

	got, err := ResolveStateDir(target)
	if err != nil {
		t.Fatalf("ResolveStateDir: %v", err)
	}
	info, err := os.Stat(got)
	if err != nil {
		t.Fatalf("state dir was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("path %q is not a directory", got)
	}
}

func TestResolveStateDir_RejectsNonDirectory(t *testing.T) {
	clearStateEnv(t)

	filePath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed file: %v", err)
	}

	_, err := ResolveStateDir(filePath)
	if err == nil {
		t.Fatalf("expected error when state dir path is a regular file")
	}
	if !strings.Contains(err.Error(), "not a directory") {
		t.Fatalf("error should mention non-directory, got: %v", err)
	}
	if !strings.Contains(err.Error(), "--state-dir flag") {
		t.Fatalf("error should mention source label, got: %v", err)
	}
}

func TestResolveStateDir_RejectsUnwritable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix perm bits")
	}
	if os.Geteuid() == 0 {
		t.Skip("root bypasses perm checks")
	}
	clearStateEnv(t)

	parent := t.TempDir()
	unwritable := filepath.Join(parent, "ro")
	if err := os.Mkdir(unwritable, 0o500); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	// Ensure cleanup can succeed even after the test.
	t.Cleanup(func() { _ = os.Chmod(unwritable, 0o700) })

	_, err := ResolveStateDir(unwritable)
	if err == nil {
		t.Fatalf("expected error for unwritable state dir")
	}
	if !strings.Contains(err.Error(), "not writable") {
		t.Fatalf("error should mention writability, got: %v", err)
	}
}

func TestResolveStateDir_SourceLabelInEnvError(t *testing.T) {
	clearStateEnv(t)

	filePath := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	t.Setenv(StateDirEnvVar, filePath)

	_, err := ResolveStateDir("")
	if err == nil {
		t.Fatalf("expected error")
	}
	if !strings.Contains(err.Error(), StateDirEnvVar) {
		t.Fatalf("error should mention env var name, got: %v", err)
	}
}

func TestDBPath_JoinsDBFileName(t *testing.T) {
	dir := t.TempDir()
	got := DBPath(dir)
	want := filepath.Join(dir, DBFileName)
	if got != want {
		t.Fatalf("DBPath: got %q, want %q", got, want)
	}
	if DBFileName == "" {
		t.Fatalf("DBFileName must not be empty")
	}
}

func TestDefaultStateDir_HonorsXDG(t *testing.T) {
	clearStateEnv(t)
	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	got, err := DefaultStateDir()
	if err != nil {
		t.Fatalf("DefaultStateDir: %v", err)
	}
	want := filepath.Join(xdg, DefaultStateDirName)
	if got != want {
		t.Fatalf("default: got %q, want %q", got, want)
	}
	// DefaultStateDir must not touch the filesystem.
	if _, err := os.Stat(got); err == nil {
		t.Fatalf("DefaultStateDir should not create %q", got)
	}
}
