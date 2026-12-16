package testkit

// Test-owned systemctl isolation shared by supervisor subprocesses and
// in-process CLI tests. Tests that need a manager install a stand-in ahead
// of this unavailable default; no stop test reaches the host's manager.

import (
	"os"
	"path/filepath"
	"testing"
)

// UnavailableSystemdPath shadows systemctl with an unavailable-manager stub.
func UnavailableSystemdPath(tb testing.TB, basePath string) string {
	tb.Helper()
	dir := tb.TempDir()
	if err := WriteExecutable(filepath.Join(dir, "systemctl"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		tb.Fatal(err)
	}
	return dir + string(os.PathListSeparator) + basePath
}
