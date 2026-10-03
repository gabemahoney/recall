package acceptance

// Tests: `make install` refusals (SR-16.1, Epic 2 Acceptance Criterion 1).
//
// The install gate refuses when HEAD is not main's commit (another branch
// or detached at a different commit, or no local main at all), when
// tracked files have staged or unstaged changes, and when the install
// directory is relative or inside the checkout, and it changes nothing on
// disk. Each
// checkout-state case runs against a throwaway checkout from
// testkit.NewInstallFixture twice: once with a known prior binary at the
// install path and once with no install directory at all. Every run must
// leave the install directory, the checkout (.git/index included: the
// gate's `git status` takes no optional locks), TMPDIR, HOME and the
// autostart and state directories snapshot-equal to before
// (testkit.SnapshotRefusalUntouched). An empty TMPDIR and no "building"
// line on stdout show the refusal happened before any compile.
//
// Success paths, atomic replacement and build-failure cleanup are covered
// in install_test.go, not here.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestInstallRefusals: every checkout state the gate must reject.
func TestInstallRefusals(t *testing.T) {
	const (
		offMain = "is not main"
		noMain  = "main does not resolve"
		tracked = "tracked files have staged or unstaged changes"
	)
	cases := []struct {
		name   string
		states []testkit.InstallState
		// wantReason is the stable substring naming the refusal class.
		wantReason string
	}{
		{"staged tracked modification", []testkit.InstallState{testkit.InstallStagedModification}, tracked},
		{"unstaged tracked modification", []testkit.InstallState{testkit.InstallUnstagedModification}, tracked},
		{"newly added staged file", []testkit.InstallState{testkit.InstallStagedAddition}, tracked},
		{"deleted tracked file", []testkit.InstallState{testkit.InstallDeletedTracked}, tracked},
		{"staged and unstaged changes with an untracked file", []testkit.InstallState{
			testkit.InstallStagedModification, testkit.InstallUnstagedModification, testkit.InstallUntrackedOnly}, tracked},
		{"HEAD on another branch at a different commit", []testkit.InstallState{testkit.InstallOtherBranchDifferentCommit}, offMain},
		{"HEAD detached at a different commit", []testkit.InstallState{testkit.InstallDetachedDifferentCommit}, offMain},
		{"no main branch", []testkit.InstallState{testkit.InstallNoMainBranch}, noMain},
	}
	for _, tc := range cases {
		for _, prior := range []bool{true, false} {
			variant := "no install dir"
			if prior {
				variant = "prior binary"
			}
			t.Run(tc.name+"/"+variant, func(t *testing.T) {
				t.Parallel()
				fx := testkit.NewInstallFixture(t, tc.states...)
				if prior {
					fx.PlaceOldBinary(t, fx.BinDir)
				}
				binBefore := testkit.SnapshotDir(t, fx.BinDir)
				before := fx.SnapshotRefusalUntouched(t)

				res := fx.RunInstall(t)
				assertInstallRefused(t, res, tc.wantReason)
				if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
					t.Errorf("refusal changed the install dir:\n  %s", strings.Join(diffs, "\n  "))
				}
				if diffs := before.Diff(fx.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
					t.Errorf("refusal changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
				}
			})
		}
	}
}

// TestInstallRefusesBadInstallDir: on an otherwise clean checkout at main,
// an install directory that is relative or resolves inside the checkout
// refuses before anything is created. Without the inside-the-checkout guard
// the temp file would land in the checkout as an untracked file, so the
// build would be stamped modified.
func TestInstallRefusesBadInstallDir(t *testing.T) {
	const (
		insideCheckout = "install directory is inside the checkout"
		notAbsolute    = "install directory is not an absolute path"
	)
	cases := []struct {
		name string
		// binDir returns the install directory to use for fx.
		binDir     func(t *testing.T, fx *testkit.InstallFixture) string
		wantReason string
	}{
		{"new directory below the checkout root", func(t *testing.T, fx *testkit.InstallFixture) string {
			return filepath.Join(fx.Root, "bin")
		}, insideCheckout},
		{"the checkout root itself", func(t *testing.T, fx *testkit.InstallFixture) string {
			return fx.Root
		}, insideCheckout},
		{"path outside the checkout through a symlink into it", func(t *testing.T, fx *testkit.InstallFixture) string {
			link := filepath.Join(t.TempDir(), "link-to-checkout")
			if err := os.Symlink(fx.Root, link); err != nil {
				t.Fatalf("symlink: %v", err)
			}
			return filepath.Join(link, "bin")
		}, insideCheckout},
		{"relative path", func(t *testing.T, fx *testkit.InstallFixture) string {
			return "bin"
		}, notAbsolute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t)
			fx.BinDir = tc.binDir(t, fx)
			// A relative BinDir resolves against the checkout, where make runs.
			binPath := fx.BinDir
			if !filepath.IsAbs(binPath) {
				binPath = filepath.Join(fx.Root, binPath)
			}
			binBefore := testkit.SnapshotDir(t, binPath)
			before := fx.SnapshotRefusalUntouched(t)

			res := fx.RunInstall(t)
			assertInstallRefused(t, res, tc.wantReason)
			if diffs := binBefore.Diff(testkit.SnapshotDir(t, binPath)); len(diffs) > 0 {
				t.Errorf("refusal changed the install dir:\n  %s", strings.Join(diffs, "\n  "))
			}
			if diffs := before.Diff(fx.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
				t.Errorf("refusal changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
			}
		})
	}
}

// assertInstallRefused checks that res is a gate refusal naming wantReason
// that stopped before the build step.
func assertInstallRefused(t *testing.T, res testkit.InstallResult, wantReason string) {
	t.Helper()
	if res.ExitCode == 0 {
		t.Fatalf("make install exit 0, want a refusal\nstdout:\n%s\nstderr:\n%s", res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stderr, "install: refused:") || !strings.Contains(res.Stderr, wantReason) {
		t.Errorf("stderr does not name the refusal %q:\n%s", wantReason, res.Stderr)
	}
	if strings.Contains(res.Stdout, "building") {
		t.Errorf("refusal reached the build step:\n%s", res.Stdout)
	}
}
