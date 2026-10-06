package main

// The package-wide default-state-directory pin.
//
// Every test in this package runs the CLI in process, and a few re-exec
// the test binary. The CLI resolves the state directory as --state-dir,
// else RECALL_STATE_DIR, else $XDG_DATA_HOME/recall, else
// $HOME/.local/share/recall (config.ResolveStateDir). A rejection that
// fires before cobra parses --state-dir (an unknown command) records its
// invocation-log row in the state directory the ENVIRONMENT resolves, so
// under the developer's inherited env it would land in their real
// ~/.local/share/recall/recall.db. isolate() pins HOME to a temp dir for
// the tests that call it; TestMain pins the rest of the package: it
// clears RECALL_STATE_DIR and points XDG_DATA_HOME at a fresh,
// package-owned temp dir before any test runs, so even a test that never
// calls isolate (and every re-exec'd child, which inherits this env)
// resolves the default inside that dir. t.Setenv in a test still
// overrides it and restores this pin afterwards.

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

func TestMain(m *testing.M) {
	dataHome, err := os.MkdirTemp("", "cmdrecall-datahome-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cmd/recall TestMain: create data home: %v\n", err)
		os.Exit(1)
	}
	if err := pinDefaultStateDir(dataHome); err != nil {
		_ = os.RemoveAll(dataHome)
		fmt.Fprintf(os.Stderr, "cmd/recall TestMain: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dataHome)
	os.Exit(code)
}

// pinDefaultStateDir clears RECALL_STATE_DIR and sets XDG_DATA_HOME to
// dataHome, so config.DefaultStateDir resolves to dataHome/recall.
func pinDefaultStateDir(dataHome string) error {
	if err := os.Unsetenv(config.StateDirEnvVar); err != nil {
		return fmt.Errorf("unset %s: %w", config.StateDirEnvVar, err)
	}
	if err := os.Setenv("XDG_DATA_HOME", dataHome); err != nil {
		return fmt.Errorf("set XDG_DATA_HOME: %w", err)
	}
	return nil
}

// TestPackageEnv_DefaultStateDirIsTestOwned: under TestMain's pin, with
// no test override, the default state directory resolves inside the
// package-owned temp dir, never below the developer's home.
func TestPackageEnv_DefaultStateDirIsTestOwned(t *testing.T) {
	if v, ok := os.LookupEnv(config.StateDirEnvVar); ok {
		t.Fatalf("%s = %q in the test process, want unset", config.StateDirEnvVar, v)
	}
	got, err := config.DefaultStateDir()
	if err != nil {
		t.Fatalf("DefaultStateDir: %v", err)
	}
	dataHome := os.Getenv("XDG_DATA_HOME")
	if dataHome == "" || !strings.HasPrefix(filepath.Base(dataHome), "cmdrecall-datahome-") {
		t.Fatalf("XDG_DATA_HOME = %q, want TestMain's package-owned temp dir", dataHome)
	}
	if want := filepath.Join(dataHome, config.DefaultStateDirName); got != want {
		t.Fatalf("DefaultStateDir = %q, want %q", got, want)
	}
}
