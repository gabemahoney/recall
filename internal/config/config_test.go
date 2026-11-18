package config

// State-directory resolution, precedence and filesystem error boundaries.

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

func TestResolveReadStateDir_UnexpectedDatabaseErrorIsNotFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix directory-open error")
	}
	clearStateEnv(t)
	dir := t.TempDir()
	if err := os.Mkdir(DBPath(dir), 0o700); err != nil {
		t.Fatal(err)
	}
	got, readOnly, err := ResolveReadStateDir(dir)
	if got != "" || readOnly || !errors.Is(err, syscall.EISDIR) {
		t.Fatalf("ResolveReadStateDir=(%q, %v, %v); want no path, no fallback, wrapped EISDIR", got, readOnly, err)
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil || len(entries) != 1 || entries[0].Name() != DBFileName || !entries[0].IsDir() {
		t.Fatalf("unexpected state-directory changes: entries=%v err=%v", entries, readErr)
	}
}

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

// TestStateDirPath_SamePrecedenceTouchesNothing: StateDirPath picks the
// directory by ResolveStateDir's precedence (flag, RECALL_STATE_DIR,
// XDG default) and returns it absolute, but creates nothing and probes
// nothing: a missing directory stays missing and a regular file at the
// path is returned, not refused.
func TestStateDirPath_SamePrecedenceTouchesNothing(t *testing.T) {
	cases := []struct {
		name string
		// flag and env are the inputs, and want the expected path, under
		// the case's own temp root and XDG_DATA_HOME.
		flag, env func(root string) string
		want      func(root, xdg string) string
	}{
		{
			name: "flag wins, relative made absolute",
			flag: func(string) string { return filepath.Join("flag-rel", "state") },
			env:  func(root string) string { return filepath.Join(root, "env") },
			want: func(string, string) string { abs, _ := filepath.Abs(filepath.Join("flag-rel", "state")); return abs },
		},
		{
			name: "env wins over the default",
			flag: func(string) string { return "" },
			env:  func(root string) string { return filepath.Join(root, "env") },
			want: func(root, _ string) string { return filepath.Join(root, "env") },
		},
		{
			name: "XDG default",
			flag: func(string) string { return "" },
			env:  func(string) string { return "" },
			want: func(_, xdg string) string { return filepath.Join(xdg, DefaultStateDirName) },
		},
		{
			name: "a regular file is not probed",
			flag: func(root string) string { return filepath.Join(root, "not-a-dir") },
			env:  func(string) string { return "" },
			want: func(root, _ string) string { return filepath.Join(root, "not-a-dir") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearStateEnv(t)
			root, xdg := t.TempDir(), t.TempDir()
			notADir := filepath.Join(root, "not-a-dir")
			if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
				t.Fatalf("seed file: %v", err)
			}
			t.Setenv("XDG_DATA_HOME", xdg)
			t.Setenv(StateDirEnvVar, tc.env(root))

			got, err := StateDirPath(tc.flag(root))
			if err != nil {
				t.Fatalf("StateDirPath: %v", err)
			}
			if want := tc.want(root, xdg); got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
			if got == notADir {
				return
			}
			if _, err := os.Lstat(got); !os.IsNotExist(err) {
				t.Fatalf("StateDirPath touched %q (Lstat err %v), want it left absent", got, err)
			}
		})
	}
}
