package main

// Tests: the hidden install helper `recall install visibility-config
// --state-dir <dir>` (installvisibility.go; SR-16.1), driven in process
// through Execute under isolate(). State directories come from the
// install fixture's states (testkit.SeedInstallStateDir) and
// visibility.yaml files from the testkit Visibility* builders.
//
// Covered:
//   - a visibility.yaml already present (the empty file, an invalid
//     file, an operator-edited file in a latched connector deployment, a
//     dangling symlink) is never touched: exit 0, the "kept" line, and
//     the state directory snapshot-equal in full, the database's -wal
//     and -shm companions included (the database is not even opened);
//   - absent, and not a connector deployment (no state directory, a
//     pre-latch database): exit 0, the "created" line, the state
//     directory created when missing with recall's usual permissions,
//     an empty regular file that loads as every default through
//     config.ReadVisibilityConfig, and nothing else added (no database;
//     an existing one byte-identical);
//   - absent, and a connector deployment (an instance, the latch set) or
//     a state that cannot be established (an invalid connectors.yaml, an
//     unreadable database): exit 0, the fixed warning on stderr, no file
//     and the state directory unchanged;
//   - an I/O failure (the state directory cannot be created, or is a
//     regular file): exit 1 and nothing written;
//   - rejected invocations (no or an empty --state-dir, an unknown flag,
//     an extra argument, an unknown install step) create no state
//     directory and no database, at --state-dir or at the
//     environment's state directory; the same rejection of another
//     command does create the database, so the check is not vacuous.
//
// Not here: the verdict of each state (internal/core
// installvisibility_test.go), the refusal of --principal and
// --principal-env (principal_flags_test.go), the root usage block the
// hidden group leaves unchanged (rejection_byte_identity_test.go), and
// the `make install` wiring (test/acceptance/install_test.go).

import (
	"bufio"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// Stable parts of the helper's lines (installvisibility.go).
const (
	ivKeptPrefix     = "install: kept the existing "
	ivCreatedPrefix  = "install: created "
	ivWarningPrefix  = "install: warning: "
	ivWarningNotMade = " not created: "
	ivWarningRefused = "non-admin reads stay refused"
	ivIOErrorPrefix  = "recall: " + installVisibilityCmdPath + ": "
)

// runInstallVisibilityIV runs the helper against stateDir in process.
func runInstallVisibilityIV(t *testing.T, stateDir string) (int, string, string) {
	t.Helper()
	return run(t, "--state-dir", stateDir, installGroupCmdName, installVisibilityCmdName)
}

// stateDirIV is a fresh, not yet existing state directory path.
func stateDirIV(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "state")
}

// processUmaskIV reads the process umask without changing it.
func processUmaskIV(t *testing.T) os.FileMode {
	t.Helper()
	f, err := os.Open("/proc/self/status")
	if err != nil {
		t.Fatalf("read umask: %v", err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "Umask:"); ok {
			m, err := strconv.ParseUint(strings.TrimSpace(v), 8, 32)
			if err != nil {
				t.Fatalf("parse umask %q: %v", v, err)
			}
			return os.FileMode(m)
		}
	}
	t.Fatalf("no Umask line in /proc/self/status")
	return 0
}

func TestInstallVisibility_PresentFileNeverTouched(t *testing.T) {
	cases := []struct {
		name  string
		seeds []testkit.InstallStateDirSeed
		// place puts visibility.yaml in place; nil when a seed does.
		place func(t *testing.T, dir string)
	}{
		{"empty file", []testkit.InstallStateDirSeed{testkit.InstallSeedEmpty}, func(t *testing.T, dir string) {
			testkit.VisibilityEmpty().Write(t, dir)
		}},
		{"invalid file", []testkit.InstallStateDirSeed{testkit.InstallSeedEmpty}, func(t *testing.T, dir string) {
			testkit.VisibilityInvalidUnparsable().Write(t, dir)
		}},
		{"operator-edited file in a latched connector deployment", []testkit.InstallStateDirSeed{
			testkit.InstallSeedVisibilityEdited, testkit.InstallSeedConnectorsInstance, testkit.InstallSeedDatabaseLatchSet}, nil},
		{"dangling symlink", []testkit.InstallStateDirSeed{testkit.InstallSeedEmpty}, func(t *testing.T, dir string) {
			if err := os.Symlink(filepath.Join(t.TempDir(), "absent-visibility.yaml"), config.VisibilityConfigPath(dir)); err != nil {
				t.Fatalf("symlink: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			dir := stateDirIV(t)
			testkit.SeedInstallStateDir(t, dir, tc.seeds...)
			if tc.place != nil {
				tc.place(t, dir)
			}
			target, _ := os.Readlink(config.VisibilityConfigPath(dir))
			before := testkit.SnapshotDir(t, dir)

			code, stdout, stderr := runInstallVisibilityIV(t, dir)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q; want 0 and nothing", code, stderr)
			}
			if want := ivKeptPrefix + config.VisibilityConfigPath(dir); !strings.Contains(stdout, want) {
				t.Errorf("stdout %q lacks %q", stdout, want)
			}
			if diffs := before.Diff(testkit.SnapshotDir(t, dir)); len(diffs) > 0 {
				t.Errorf("the helper changed the state directory:\n  %s", strings.Join(diffs, "\n  "))
			}
			if target != "" {
				assertAbsent(t, "symlink target", target)
			}
		})
	}
}

func TestInstallVisibility_AbsentAndNotConnectorDeploymentWritesEmptyFile(t *testing.T) {
	cases := []struct {
		name  string
		seeds []testkit.InstallStateDirSeed
	}{
		{"no state directory", []testkit.InstallStateDirSeed{testkit.InstallSeedAbsent}},
		{"pre-latch database", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabasePreLatch}},
	}
	umask := processUmaskIV(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			dir := stateDirIV(t)
			testkit.SeedInstallStateDir(t, dir, tc.seeds...)
			before := testkit.SnapshotInstallStateDir(t, dir)
			path := config.VisibilityConfigPath(dir)

			code, stdout, stderr := runInstallVisibilityIV(t, dir)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q; want 0 and nothing", code, stderr)
			}
			if want := ivCreatedPrefix + path; !strings.Contains(stdout, want) {
				t.Errorf("stdout %q lacks %q", stdout, want)
			}

			// Exactly the file was added (and the directory, when missing).
			want := []string{"added: " + filepath.Base(path)}
			if !before.Exists {
				want = append([]string{dir + ": exists false -> true"}, want...)
			}
			if got := before.Diff(testkit.SnapshotInstallStateDir(t, dir)); !reflect.DeepEqual(got, want) {
				t.Errorf("state directory changes = %q, want %q", got, want)
			}
			if !before.Exists {
				info, err := os.Stat(dir)
				if err != nil || info.Mode().Perm() != 0o755&^umask {
					t.Errorf("created state directory: mode %v (err %v), want %v", info.Mode(), err, 0o755&^umask)
				}
			}
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatalf("visibility.yaml: %v", err)
			}
			if !info.Mode().IsRegular() || info.Size() != 0 || info.Mode().Perm() != 0o644&^umask {
				t.Errorf("visibility.yaml: mode %v, %d bytes; want an empty regular file with %v", info.Mode(), info.Size(), 0o644&^umask)
			}

			cfg, err := config.ReadVisibilityConfig(dir)
			if err != nil {
				t.Fatalf("ReadVisibilityConfig: %v", err)
			}
			if !cfg.Present || !cfg.Enforce || len(cfg.Grants) != 0 || len(cfg.Denies) != 0 ||
				len(cfg.HumanCallers) != 0 || cfg.MembershipMaxAge != config.DefaultMembershipMaxAge {
				t.Errorf("written file loads as %+v, want present with every default", cfg)
			}
		})
	}
}

func TestInstallVisibility_AbsentInConnectorDeploymentWarns(t *testing.T) {
	cases := []struct {
		name  string
		seeds []testkit.InstallStateDirSeed
	}{
		{"connector deployment: an instance", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsInstance}},
		{"connector deployment: the latch set", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseLatchSet}},
		{"cannot establish: invalid connectors.yaml", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsInvalid}},
		{"cannot establish: unreadable database", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseUnreadable}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			dir := stateDirIV(t)
			testkit.SeedInstallStateDir(t, dir, tc.seeds...)
			before := testkit.SnapshotInstallStateDir(t, dir)
			path := config.VisibilityConfigPath(dir)

			code, stdout, stderr := runInstallVisibilityIV(t, dir)
			if code != 0 || stdout != "" {
				t.Fatalf("exit %d, stdout %q; want 0 and nothing", code, stdout)
			}
			for _, want := range []string{ivWarningPrefix + path + ivWarningNotMade, ivWarningRefused} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr %q lacks %q", stderr, want)
				}
			}
			if diffs := before.Diff(testkit.SnapshotInstallStateDir(t, dir)); len(diffs) > 0 {
				t.Errorf("the helper changed the state directory:\n  %s", strings.Join(diffs, "\n  "))
			}
		})
	}
}

func TestInstallVisibility_IOFailureExitsNonZeroWritingNothing(t *testing.T) {
	cases := []struct {
		name string
		// stateDir returns the state directory and the directory whose
		// snapshot must not change.
		stateDir func(t *testing.T) (dir, watched string)
	}{
		{"state directory cannot be created", func(t *testing.T) (string, string) {
			parent := filepath.Join(t.TempDir(), "read-only")
			if err := os.Mkdir(parent, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })
			return filepath.Join(parent, "state"), parent
		}},
		{"state directory is a regular file", func(t *testing.T) (string, string) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "state")
			if err := os.WriteFile(dir, []byte("not a directory\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			return dir, parent
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			dir, watched := tc.stateDir(t)
			before := testkit.SnapshotDir(t, watched)

			code, stdout, stderr := runInstallVisibilityIV(t, dir)
			if code != 1 || stdout != "" || !strings.HasPrefix(stderr, ivIOErrorPrefix) {
				t.Fatalf("exit %d, stdout %q, stderr %q; want 1, nothing and a %q line", code, stdout, stderr, ivIOErrorPrefix)
			}
			if diffs := before.Diff(testkit.SnapshotDir(t, watched)); len(diffs) > 0 {
				t.Errorf("a failed run wrote:\n  %s", strings.Join(diffs, "\n  "))
			}
		})
	}
}

func TestInstallVisibility_RejectionsCreateNoDatabase(t *testing.T) {
	cases := []struct {
		name string
		// args is the invocation; stateDir stands for the --state-dir
		// path.
		args       func(stateDir string) []string
		wantStderr string
		// wantRecorded is the control: another command's rejection
		// opens, so creates, the database at --state-dir.
		wantRecorded bool
	}{
		{"no --state-dir", func(string) []string {
			return []string{installGroupCmdName, installVisibilityCmdName}
		}, errInstallVisibilityStateDir.Error(), false},
		{"empty --state-dir", func(string) []string {
			return []string{"--state-dir=", installGroupCmdName, installVisibilityCmdName}
		}, errInstallVisibilityStateDir.Error(), false},
		{"unknown flag", func(dir string) []string {
			return []string{"--state-dir", dir, installGroupCmdName, installVisibilityCmdName, "--no-such-flag"}
		}, "unknown flag", false},
		{"extra argument", func(dir string) []string {
			return []string{"--state-dir", dir, installGroupCmdName, installVisibilityCmdName, "extra"}
		}, "unknown command", false},
		{"unknown install step", func(dir string) []string {
			return []string{"--state-dir", dir, installGroupCmdName, "no-such-step"}
		}, "unknown command", false},
		{"control: the same rejection of query", func(dir string) []string {
			return []string{"--state-dir", dir, "query", "--no-such-flag"}
		}, "unknown flag", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			flagDir := stateDirIV(t)
			envDir := stateDirIV(t)
			t.Setenv(config.StateDirEnvVar, envDir)

			code, stdout, stderr := run(t, tc.args(flagDir)...)
			if code == 0 || !strings.Contains(stderr, tc.wantStderr) {
				t.Fatalf("exit %d, stderr %q; want non-zero and %q", code, stderr, tc.wantStderr)
			}
			if strings.Contains(stdout+stderr, ivCreatedPrefix) {
				t.Errorf("a rejected invocation wrote visibility.yaml:\n%s%s", stdout, stderr)
			}
			if tc.wantRecorded {
				if _, err := os.Stat(config.DBPath(flagDir)); err != nil {
					t.Fatalf("control: no database at --state-dir after a recorded rejection (%v); the check would be vacuous", err)
				}
				return
			}
			assertAbsent(t, "--state-dir state directory", flagDir)
			assertAbsent(t, "environment state directory", envDir)
		})
	}
}
