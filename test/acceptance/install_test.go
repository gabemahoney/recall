package acceptance

// Tests: `make install` success paths, atomic replacement and build-failure
// cleanup (SR-16.1, Epic 2 Acceptance Criterion 1).
//
// Every test runs the repo's real Makefile against a throwaway checkout
// from testkit.NewInstallFixture, with a test-owned HOME, TMPDIR and
// install, autostart and state directories; nothing here can reach the
// real ~/.local/bin, autostart or state directory. Covered:
//
//   - Proceeding checkout states (clean, HEAD on another branch or
//     detached at main's commit, untracked-only, gitignored-only): the
//     stamp's revision is main's commit, vcs.modified is true only for
//     untracked files, and the dirty warning appears exactly then.
//   - The default install location under HOME.
//   - Atomic replacement and reinstall over a running binary.
//   - A build failure after the gate leaves the prior binary and no temp
//     file.
//   - Restarts nothing, no build scratch: after every install the
//     checkout, TMPDIR, HOME and the autostart and state directories are
//     snapshot-equal to before (testkit.InstallUntouched).
//
// Refusals (off-main HEAD, tracked changes, a relative or in-checkout
// install directory) are covered in install_refusal_test.go, not here.

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// installDirtyWarning is the stable part of the Makefile's warning for a
// checkout with untracked files.
const installDirtyWarning = "untracked files present"

// TestInstallProceedingStates: each checkout state the gate accepts installs
// a binary stamped with main's commit, marked modified only for untracked
// files, with the dirty warning printed exactly when it is so marked.
func TestInstallProceedingStates(t *testing.T) {
	cases := []struct {
		state        testkit.InstallState
		wantModified bool
	}{
		{testkit.InstallClean, false},
		{testkit.InstallOtherBranchMainCommit, false},
		{testkit.InstallDetachedMainCommit, false},
		{testkit.InstallUntrackedOnly, true},
		{testkit.InstallGitignoredOnly, false},
	}
	for _, tc := range cases {
		t.Run(tc.state.String(), func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t, tc.state)
			before := fx.SnapshotUntouched(t)

			res := fx.RunInstall(t)
			if res.ExitCode != 0 {
				t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
			}
			if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
				t.Errorf("install changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
			}
			if bin := testkit.SnapshotDir(t, fx.BinDir); len(bin.Entries) != 1 {
				t.Errorf("install dir holds %v, want only %s", bin.Entries, testkit.InstallBinaryName)
			}

			info := fx.ReadBuildInfo(t, fx.InstallPath())
			if want := fx.MainCommit(t); info.Revision != want {
				t.Errorf("vcs.revision = %s, want main %s", info.Revision, want)
			}
			if info.Modified != tc.wantModified {
				t.Errorf("vcs.modified = %t, want %t", info.Modified, tc.wantModified)
			}
			if warned := strings.Contains(res.Stderr, installDirtyWarning); warned != tc.wantModified {
				t.Errorf("dirty warning printed = %t, want %t\nstderr:\n%s", warned, tc.wantModified, res.Stderr)
			}
		})
	}
}

// TestInstallDefaultLocation: with no directory overrides the binary lands
// in HOME/.local/bin, and nothing else under HOME (the default autostart
// and state directories included) is created.
func TestInstallDefaultLocation(t *testing.T) {
	fx := testkit.NewInstallFixture(t)
	before := fx.SnapshotUntouched(t)

	res := fx.RunInstallDefaultDirs(t)
	if res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	want := []string{
		"HOME: added: .local",
		"HOME: added: .local/bin",
		"HOME: added: .local/bin/" + testkit.InstallBinaryName,
	}
	if got := before.Diff(fx.SnapshotUntouched(t)); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("changes = %q, want only the default install path %q", got, want)
	}
	if snap := testkit.SnapshotDir(t, fx.BinDir); snap.Exists {
		t.Errorf("override install dir %s was created by a default-dirs install", fx.BinDir)
	}
	info := fx.ReadBuildInfo(t, filepath.Join(fx.DefaultBinDir(), testkit.InstallBinaryName))
	if wantRev := fx.MainCommit(t); info.Revision != wantRev {
		t.Errorf("vcs.revision = %s, want main %s", info.Revision, wantRev)
	}
}

// TestInstallAtomicReplacementAndReinstall: install replaces a running
// binary by rename, not by writing in place. An in-place write of a
// running executable fails (ETXTBSY), so success here already rules it
// out; the test also checks the new inode, the old content kept intact
// behind a hard link, the old process still alive, and a second install
// (reinstall) doing the same again.
func TestInstallAtomicReplacementAndReinstall(t *testing.T) {
	fx := testkit.NewInstallFixture(t)
	oldContent := fx.PlaceOldBinary(t, fx.BinDir)
	target := fx.InstallPath()
	keep := filepath.Join(t.TempDir(), "old-binary-link")
	if err := os.Link(target, keep); err != nil {
		t.Fatalf("hard-link old binary: %v", err)
	}
	inode := testkit.SnapshotDir(t, fx.BinDir).Entries[testkit.InstallBinaryName].Inode

	// The old binary is a copy of `sleep` (see PlaceOldBinary): run it from
	// the install path so it is executing while the install replaces it.
	proc := exec.Command(target, "600")
	if err := proc.Start(); err != nil {
		t.Fatalf("start old binary: %v", err)
	}
	exited := make(chan struct{})
	go func() {
		_ = proc.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = proc.Process.Kill()
		<-exited
	})

	for _, run := range []string{"install over the running old binary", "reinstall"} {
		before := fx.SnapshotUntouched(t)
		res := fx.RunInstall(t)
		if res.ExitCode != 0 {
			t.Fatalf("%s: make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", run, res.ExitCode, res.Stdout, res.Stderr)
		}
		if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
			t.Errorf("%s: install changed directories it must not touch:\n  %s", run, strings.Join(diffs, "\n  "))
		}
		bin := testkit.SnapshotDir(t, fx.BinDir)
		if len(bin.Entries) != 1 {
			t.Errorf("%s: install dir holds %v, want only %s", run, bin.Entries, testkit.InstallBinaryName)
		}
		newInode := bin.Entries[testkit.InstallBinaryName].Inode
		if newInode == inode {
			t.Errorf("%s: install path kept inode %d; want a new file renamed into place", run, inode)
		}
		inode = newInode
		info := fx.ReadBuildInfo(t, target)
		if want := fx.MainCommit(t); info.Revision != want || info.Modified {
			t.Errorf("%s: build info = %+v, want revision %s, not modified", run, info, want)
		}
		kept, err := os.ReadFile(keep)
		if err != nil {
			t.Fatalf("%s: read hard-linked old binary: %v", run, err)
		}
		if !bytes.Equal(kept, oldContent) {
			t.Errorf("%s: hard-linked old binary content changed", run)
		}
		select {
		case <-exited:
			t.Fatalf("%s: the running old binary exited during the install (state %v)", run, proc.ProcessState)
		default:
		}
	}
}

// TestInstallBuildFailureKeepsPriorBinary: when main's commit passes the
// gate but fails to compile, install exits non-zero, the prior binary is
// unchanged (same content and inode) and no temp file is left in the
// install directory.
func TestInstallBuildFailureKeepsPriorBinary(t *testing.T) {
	fx := testkit.NewInstallFixture(t, testkit.InstallMainFailsToBuild)
	fx.PlaceOldBinary(t, fx.BinDir)
	binBefore := testkit.SnapshotDir(t, fx.BinDir)
	before := fx.SnapshotUntouched(t)

	res := fx.RunInstall(t)
	if res.ExitCode == 0 {
		t.Fatalf("make install exit 0 on a commit that does not compile\nstdout:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stderr, "go build failed") {
		t.Errorf("stderr does not report the build failure:\n%s", res.Stderr)
	}
	if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
		t.Errorf("install dir changed after a failed build:\n  %s", strings.Join(diffs, "\n  "))
	}
	if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
		t.Errorf("install changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
	}
}
