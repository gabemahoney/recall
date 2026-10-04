package config

// Supervisor locations other than supervisor.yaml (SR-16.2, SR-16.4).
//
// # Durable supervisor state
//
// SupervisorStatePath is the one place the supervisor's durable state file
// (heartbeat and per-child state) is spelled below a state directory. The
// supervisor writes it; status and the supervisor's own crash recovery read
// it. Its schema lives in internal/supervise.
//
// # Control directory
//
// SupervisorControlDir is the one place the supervisor's control directory
// is resolved: the single-instance lock, the control record, the
// explicit-stop marker and restart requests live there (layout in
// internal/supervise). It is resolved from the XDG base-directory variable
// XDG_STATE_HOME alone, never from supervisor.yaml, so `recall supervise
// stop` works when that file is missing or invalid, and a shell script can
// compute the same path:
//
//	${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
//
// No recall-specific environment variable and no config key moves it.
// Tests isolate it by pointing XDG_STATE_HOME at a test-owned directory,
// the same way they isolate supervisor.yaml through XDG_CONFIG_HOME.

import (
	"fmt"
	"os"
	"path/filepath"
)

// StateHomeEnvVar is the XDG variable naming the user's state home.
const StateHomeEnvVar = "XDG_STATE_HOME"

// SupervisorStateDirName is the subdirectory of a recall state directory
// that holds the supervisor's durable state.
const SupervisorStateDirName = "supervisor"

// SupervisorStateFileName is the supervisor's durable state file name
// inside SupervisorStateDirName.
const SupervisorStateFileName = "state.json"

// SupervisorControlDirName is the supervisor's subdirectory inside
// recall's directory in the state home.
const SupervisorControlDirName = "supervisor"

// SupervisorStatePath returns the supervisor's durable state file inside
// the state directory stateDir:
// stateDir/supervisor/state.json. Pure: no environment, no filesystem.
func SupervisorStatePath(stateDir string) string {
	return filepath.Join(stateDir, SupervisorStateDirName, SupervisorStateFileName)
}

// SupervisorControlDir returns the supervisor's control directory:
// $XDG_STATE_HOME/recall/supervisor, or ~/.local/state/recall/supervisor
// when XDG_STATE_HOME is unset or empty. It never reads supervisor.yaml
// and never touches the filesystem.
func SupervisorControlDir() (string, error) {
	home, err := stateHome()
	if err != nil {
		return "", fmt.Errorf("resolve supervisor control directory: %w", err)
	}
	return SupervisorControlDirIn(home), nil
}

// SupervisorControlDirIn returns the control directory below the state
// home stateHome: stateHome/recall/supervisor. It is the one spelling of
// the path below the state home; SupervisorControlDir resolves the state
// home and calls it. Pure: no environment, no filesystem.
func SupervisorControlDirIn(stateHome string) string {
	return filepath.Join(stateHome, ConfigDirName, SupervisorControlDirName)
}

// stateHome returns the user's XDG state home: $XDG_STATE_HOME, or
// ~/.local/state when XDG_STATE_HOME is unset or empty.
func stateHome() (string, error) {
	if xdg := os.Getenv(StateHomeEnvVar); xdg != "" {
		return xdg, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "state"), nil
}
