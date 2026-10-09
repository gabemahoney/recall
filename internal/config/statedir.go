// Package config resolves operator-configurable settings for the recall
// service. The state directory (SR-1.1) is the single home for all
// persistent state.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// StateDirEnvVar is the environment variable consulted after the flag.
const StateDirEnvVar = "RECALL_STATE_DIR"

// DefaultStateDirName is appended to the user's data directory when neither
// the flag nor the env var is set.
const DefaultStateDirName = "recall"

// DBFileName is the single SQLite database file that lives inside the state
// directory (SR-1.1).
const DBFileName = "recall.db"

// stateDirPerm is the mode used when creating a new state directory.
const stateDirPerm os.FileMode = 0o755

// DefaultStateDir returns the documented default state directory, honoring
// XDG_DATA_HOME when set, else $HOME/.local/share/recall. It never touches
// the filesystem.
func DefaultStateDir() (string, error) {
	if xdg := os.Getenv("XDG_DATA_HOME"); xdg != "" {
		return filepath.Join(xdg, DefaultStateDirName), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve default state dir: %w", err)
	}
	return filepath.Join(home, ".local", "share", DefaultStateDirName), nil
}

// ResolveStateDir returns the absolute path to the state directory, applying
// the precedence: flag > RECALL_STATE_DIR env var > documented default.
//
// flagVal "" means no flag, so the env var or the default applies; internal
// callers with no flag pass "". A CLI flag given with an empty value is not
// "no flag": cmd/recall refuses it before calling here (statedirflag.go),
// where cobra knows the flag was given.
//
// The directory is created if it does not exist. If the path exists but is
// not a directory, or is not writable, a clear error is returned. Callers
// map that error to a non-zero exit code.
func ResolveStateDir(flagVal string) (string, error) {
	raw, source := pickStateDir(flagVal)
	if raw == "" {
		return "", fmt.Errorf("state directory: no value from %s and no default resolvable", source)
	}

	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("state directory %q (from %s): %w", raw, source, err)
	}

	if err := ensureStateDir(abs, source); err != nil {
		return "", err
	}
	return abs, nil
}

// StateDirPath applies the same precedence as ResolveStateDir (flag >
// RECALL_STATE_DIR > documented default, flagVal "" meaning no flag) and
// returns the absolute path, but never touches the filesystem: nothing is
// created or probed. It is for callers that must write nothing, such as
// the secrets-exposure check.
func StateDirPath(flagVal string) (string, error) {
	raw, source := pickStateDir(flagVal)
	if raw == "" {
		return "", fmt.Errorf("state directory: no value from %s and no default resolvable", source)
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("state directory %q (from %s): %w", raw, source, err)
	}
	return abs, nil
}

// pickStateDir implements the precedence rule and returns the chosen raw
// value along with a human-readable source label used in error messages.
func pickStateDir(flagVal string) (raw, source string) {
	if flagVal != "" {
		return flagVal, "--state-dir flag"
	}
	if env := os.Getenv(StateDirEnvVar); env != "" {
		return env, StateDirEnvVar + " env var"
	}
	def, err := DefaultStateDir()
	if err != nil {
		return "", "default"
	}
	return def, "default"
}

// ensureStateDir creates the directory if missing and validates that the
// resulting path is a writable directory.
func ensureStateDir(abs, source string) error {
	info, err := os.Stat(abs)
	switch {
	case err == nil:
		if !info.IsDir() {
			return fmt.Errorf("state directory %q (from %s) exists but is not a directory", abs, source)
		}
	case errors.Is(err, os.ErrNotExist):
		if mkErr := os.MkdirAll(abs, stateDirPerm); mkErr != nil {
			return fmt.Errorf("state directory %q (from %s): create: %w", abs, source, mkErr)
		}
	default:
		return fmt.Errorf("state directory %q (from %s): stat: %w", abs, source, err)
	}

	if err := checkWritable(abs); err != nil {
		return fmt.Errorf("state directory %q (from %s) is not writable: %w", abs, source, err)
	}
	return nil
}

// checkWritable verifies the directory accepts new files by creating and
// removing a temporary probe file. This is more reliable than inspecting
// mode bits alone.
func checkWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".recall-write-probe-*")
	if err != nil {
		return err
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return nil
}

// DBPath is the ONE function that maps a resolved state directory to the
// SQLite database file path. All future store code must call this helper;
// no second path-resolution site is permitted.
func DBPath(stateDir string) string {
	return filepath.Join(stateDir, DBFileName)
}
