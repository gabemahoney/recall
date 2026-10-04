package testkit

// Test-owned production paths for the drain tooling's refusal tests
// (test/perf/backlog, test/perf/drainrun).
//
// The backlog generator and the drain driver refuse any state directory
// that overlaps recall's production state directory and any MCP port
// the production serve may use. They learn both from the environment
// (HOME, XDG_DATA_HOME, RECALL_STATE_DIR) and from the supervisor config
// (XDG_CONFIG_HOME). PinProductionPaths points every one of those at a
// test-owned directory, so a test exercises the real lookup without
// ever reading the operator's ~/.config or ~/.local/share.

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// ProductionPaths are the test-owned directories PinProductionPaths
// set. Every one exists except DefaultStateDir, which is only a path.
type ProductionPaths struct {
	// Home is $HOME.
	Home string
	// DataHome is $XDG_DATA_HOME.
	DataHome string
	// ConfigHome is $XDG_CONFIG_HOME. It holds no supervisor config;
	// a test that wants one writes it with WriteSupervisorConfig and
	// calls the fixture's Setenv.
	ConfigHome string
	// DefaultStateDir is config.DefaultStateDir under these settings:
	// the production state directory every lookup includes.
	DefaultStateDir string
}

// PinProductionPaths sets HOME, XDG_DATA_HOME and XDG_CONFIG_HOME to
// fresh test-owned directories and clears RECALL_STATE_DIR for the rest
// of the test (t.Setenv: not for parallel tests).
func PinProductionPaths(t *testing.T) ProductionPaths {
	t.Helper()
	root := t.TempDir()
	p := ProductionPaths{
		Home:       filepath.Join(root, "home"),
		DataHome:   filepath.Join(root, "data-home"),
		ConfigHome: filepath.Join(root, "config-home"),
	}
	for _, d := range []string{p.Home, p.DataHome, p.ConfigHome} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("testkit.PinProductionPaths: create %s: %v", d, err)
		}
	}
	t.Setenv("HOME", p.Home)
	t.Setenv("XDG_DATA_HOME", p.DataHome)
	t.Setenv(config.ConfigHomeEnvVar, p.ConfigHome)
	t.Setenv(config.StateDirEnvVar, "")
	dir, err := config.DefaultStateDir()
	if err != nil {
		t.Fatalf("testkit.PinProductionPaths: resolve the default state directory: %v", err)
	}
	p.DefaultStateDir = dir
	return p
}
