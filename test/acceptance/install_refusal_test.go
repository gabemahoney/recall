package acceptance

// Tests: `make install` refusals (binary and supervisor assets).
//
// Post-build stamp rejection also preserves prior binaries and supervisor
// assets when build info is missing or its revision/modified fields disagree.
// Those cases allow Git's build-time index refresh, unlike gate refusals.
//
// The install gate refuses when HEAD's commit is neither local main's nor
// one an annotated vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N tag points
// at (another branch or detached at a different commit, or no local main
// at all; with HEAD carrying only a lightweight tag, an annotated tag
// with an invalid name or one whose ref and recorded names differ, a
// release tag of a tag, or with the release tag on main rather than
// HEAD), when tracked files have
// staged or unstaged changes (at a release tag too), when the install
// directory is relative or inside the checkout, when the autostart
// directory or supervisor config location is relative or inside the
// checkout, when the state directory is relative or an overridden helper
// binary for the visibility.yaml step is relative or not an executable
// file, when the install directory cannot be quoted in the autostart
// entry's Exec line, and when a deploy asset is missing from the
// checkout, and it changes nothing on disk. Each checkout-state case runs
// against a throwaway checkout from testkit.NewInstallFixture three
// times: with a known prior binary at the install path, with no install
// directory at all, and after a successful install (so the loop script,
// start command, autostart entry and supervisor.yaml exist and must stay
// untouched). Every run must leave the install directory, the checkout
// (.git/index included: the gate's `git status` takes no optional locks),
// TMPDIR, HOME, the state directory and the autostart directory and
// config home in full snapshot-equal to before
// (testkit.SnapshotRefusalUntouched). An empty TMPDIR and no "building"
// line on stdout show the refusal happened before any compile. A refusal
// runs no part of the visibility.yaml step: with the step's helper
// pointed at the real recall, a fresh state directory is still absent
// afterwards.
//
// Success paths, atomic replacement, build-failure cleanup and the
// supervisor assets a successful install writes are covered in
// install_test.go, not here.

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestInstallLinkedTrackedDirtyRefusal checks the linked index and shared
// Git metadata as well as the working tree and prior install.
func TestInstallLinkedTrackedDirtyRefusal(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	fx.UseLinkedWorktree(t)
	fx.Apply(t, testkit.InstallDetachedMainCommit, testkit.InstallStagedModification, testkit.InstallUnstagedModification)
	fx.PlaceOldBinary(t, fx.BinDir)
	before := fx.SnapshotRefusalUntouched(t)
	binBefore := testkit.SnapshotDir(t, fx.BinDir)

	res := fx.RunInstall(t)
	assertInstallRefused(t, res, "tracked files have staged or unstaged changes")
	if diffs := before.Diff(fx.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
		t.Errorf("linked refusal changed protected files:\n%s", strings.Join(diffs, "\n"))
	}
	if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
		t.Errorf("linked refusal changed prior install:\n%s", strings.Join(diffs, "\n"))
	}
}

// TestInstallGo126LocalPolicy uses synthetic version answers: no Go 1.27
// executable is selected. The probe blocks delegation unless make forces local.
func TestInstallGo126LocalPolicy(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"go1.26.99", "go1.25.9", "go1.27.0", "go1.26rc1"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t)
			fx.UseLinkedWorktree(t)
			fx.PlaceOldBinary(t, fx.BinDir)
			log := fx.ProbeGoToolchain(t, version)
			before := fx.SnapshotRefusalUntouched(t)
			binBefore := testkit.SnapshotDir(t, fx.BinDir)

			res := fx.RunInstall(t)
			calls := strings.Split(strings.TrimSpace(string(installMustRead(t, log))), "\n")
			if calls[0] != "local env GOVERSION" {
				t.Fatalf("version probe = %q, want local env GOVERSION", calls[0])
			}
			if version == "go1.26.99" {
				if res.ExitCode != 0 {
					t.Fatalf("Go 1.26 patch refused: %d\n%s\n%s", res.ExitCode, res.Stdout, res.Stderr)
				}
				if len(calls) != 3 || !strings.HasPrefix(calls[1], "local build ") || !strings.HasPrefix(calls[2], "local version -m ") {
					t.Errorf("Go calls = %q, want local version probe, build and stamp readback", calls)
				}
				info := fx.ReadBuildInfo(t, fx.InstallPath())
				if info.Revision != fx.MainCommit(t) || info.Modified {
					t.Errorf("installed build info = %+v, want main revision, unmodified", info)
				}
				return
			}
			if res.ExitCode == 0 {
				t.Fatalf("unsupported version %s installed successfully", version)
			}
			installRequireLine(t, res.Stderr, "install: aborted: Go 1.26.x is required (found "+version+"); nothing replaced")
			if len(calls) != 1 {
				t.Errorf("Go calls after refused version: %q", calls)
			}
			if diffs := before.Diff(fx.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
				t.Errorf("toolchain refusal changed protected files:\n%s", strings.Join(diffs, "\n"))
			}
			if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
				t.Errorf("toolchain refusal changed prior install:\n%s", strings.Join(diffs, "\n"))
			}
		})
	}
}

// TestInstallRefusals: every checkout state the gate must reject. The tag
// cases put a stale local main behind a detached HEAD, so only
// a qualifying release tag at HEAD could let the install through.
func TestInstallRefusals(t *testing.T) {
	t.Parallel()
	const (
		offMain = "is not main"
		noMain  = "main does not resolve"
		tracked = "tracked files have staged or unstaged changes"
	)
	detached := []testkit.InstallState{testkit.InstallDetachedDifferentCommit}
	release := testkit.InstallTag{Name: testkit.InstallReleaseTag, Annotated: true}
	lightweight := testkit.InstallTag{Name: testkit.InstallReleaseTag}
	annotated := func(name, ref string) testkit.InstallTag {
		return testkit.InstallTag{Name: name, Annotated: true, Ref: ref}
	}
	cases := []struct {
		name   string
		states []testkit.InstallState
		// wantReason is the stable substring naming the refusal class.
		wantReason string
		// tags are created after states (InstallFixture.Tag).
		tags []testkit.InstallTag
	}{
		{"staged tracked modification", []testkit.InstallState{testkit.InstallStagedModification}, tracked, nil},
		{"unstaged tracked modification", []testkit.InstallState{testkit.InstallUnstagedModification}, tracked, nil},
		{"newly added staged file", []testkit.InstallState{testkit.InstallStagedAddition}, tracked, nil},
		{"deleted tracked file", []testkit.InstallState{testkit.InstallDeletedTracked}, tracked, nil},
		{"staged and unstaged changes with an untracked file", []testkit.InstallState{
			testkit.InstallStagedModification, testkit.InstallUnstagedModification, testkit.InstallUntrackedOnly}, tracked, nil},
		{"HEAD on another branch at a different commit", []testkit.InstallState{testkit.InstallOtherBranchDifferentCommit}, offMain, nil},
		{"HEAD detached at a different commit", detached, offMain, nil},
		{"no main branch", []testkit.InstallState{testkit.InstallNoMainBranch}, noMain, nil},
		{"HEAD detached past main at a lightweight release-named tag", detached, offMain, []testkit.InstallTag{lightweight}},
		{"HEAD detached past main at a lightweight rc tag", detached, offMain, []testkit.InstallTag{{Name: testkit.InstallRCTag}}},
		{"HEAD detached past main at annotated tags that are not release tags", detached, offMain, []testkit.InstallTag{
			annotated("v0.1", ""), annotated("release-0.1.3", ""), annotated("v00.1.1", ""), annotated("v0.1.1-rc1", ""),
			annotated("v0.1.1-rc.0", ""), annotated("v0.1.1-rc.01", ""), annotated("v0.1.1-beta.1", ""),
			annotated("v0.1.1+build", ""), annotated("v0.1.1-rc.1+build", ""),
			// The ref and the name the tag object records must both be
			// the release name.
			annotated("release-0.1.2", "v0.1.2"), annotated("v0.1.3", "release-0.1.3-ref"),
			annotated("candidate", testkit.InstallRCTag), annotated("v0.1.2-rc.1", "candidate-ref"),
		}},
		{"HEAD detached past an annotated release tag on main", detached, offMain, []testkit.InstallTag{
			{Name: testkit.InstallReleaseTag, Annotated: true, Target: "main"}}},
		{"HEAD detached past an annotated rc tag on main", detached, offMain, []testkit.InstallTag{
			{Name: testkit.InstallRCTag, Annotated: true, Target: "main"}}},
		// The release tag peels to HEAD's commit only through the inner
		// tag, which does not qualify on its own.
		{"HEAD detached past main at an annotated release tag of a tag", detached, offMain, []testkit.InstallTag{
			annotated("inner", ""), {Name: testkit.InstallReleaseTag, Annotated: true, Target: "refs/tags/inner", AsIs: true}}},
		{"HEAD detached past main at an annotated rc tag of a tag", detached, offMain, []testkit.InstallTag{
			annotated("inner", ""), {Name: testkit.InstallRCTag, Annotated: true, Target: "refs/tags/inner", AsIs: true}}},
		{"unstaged tracked modification at an annotated release tag", []testkit.InstallState{
			testkit.InstallDetachedDifferentCommit, testkit.InstallUnstagedModification}, tracked, []testkit.InstallTag{release}},
		{"unstaged tracked modification at an annotated rc tag", []testkit.InstallState{
			testkit.InstallDetachedDifferentCommit, testkit.InstallUnstagedModification}, tracked,
			[]testkit.InstallTag{{Name: testkit.InstallRCTag, Annotated: true}}},
		{"no main branch, HEAD at a lightweight release-named tag", []testkit.InstallState{testkit.InstallNoMainBranch}, noMain, []testkit.InstallTag{lightweight}},
	}
	const (
		priorBinary = "prior binary"
		noInstall   = "no install dir"
		priorAssets = "prior supervisor assets"
	)
	for _, tc := range cases {
		for _, variant := range []string{priorBinary, noInstall, priorAssets} {
			t.Run(tc.name+"/"+variant, func(t *testing.T) {
				t.Parallel()
				var fx *testkit.InstallFixture
				switch variant {
				case priorBinary:
					fx = testkit.NewInstallFixture(t, tc.states...)
					fx.PlaceOldBinary(t, fx.BinDir)
				case noInstall:
					fx = testkit.NewInstallFixture(t, tc.states...)
				case priorAssets:
					// Install from the clean checkout first, then move it
					// into the refused state.
					fx = testkit.NewInstallFixture(t)
					if res := fx.RunInstall(t); res.ExitCode != 0 {
						t.Fatalf("prior make install exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
					}
					fx.Apply(t, tc.states...)
				}
				fx.Tag(t, tc.tags...)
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

// TestInstallRefusalRunsNoVisibilityStep: a refused install (HEAD off
// main) with the visibility step's helper pointed at the testkit-built
// recall leaves the fresh state directory absent and every fixture
// directory untouched: no part of the step ran.
func TestInstallRefusalRunsNoVisibilityStep(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t, testkit.InstallOtherBranchDifferentCommit)
	fx.UseRecallHelper(t)
	before := fx.SnapshotRefusalUntouched(t)

	res := fx.RunInstall(t)
	assertInstallRefused(t, res, "is not main")
	if diffs := before.Diff(fx.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
		t.Errorf("refusal changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
	}
	if snap := testkit.SnapshotDir(t, fx.StateDir); snap.Exists {
		t.Errorf("refusal created the state directory %s", fx.StateDir)
	}
}

// TestInstallRefusesBadInstallDir: on an otherwise clean checkout at main,
// an install directory that is relative or resolves inside the checkout
// refuses before anything is created. Without the inside-the-checkout guard
// the temp file would land in the checkout as an untracked file, so the
// build would be stamped modified.
func TestInstallRefusesBadInstallDir(t *testing.T) {
	t.Parallel()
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

// TestInstallRefusesBadSupervisorAssetLocations: on an otherwise clean
// checkout at main, an autostart directory or supervisor config location
// (XDG_CONFIG_HOME) that is relative or resolves inside the checkout, a
// a user-unit or enablement directory symlink into the checkout, a
// relative state directory, a visibility-step helper binary that is
// relative or not an executable file (a plain file, a directory), an
// install directory holding a character the autostart entry's quoted
// Exec line cannot carry (a newline, ", `, $, \ or %), and a checkout
// missing a deploy asset each refuse before anything is created.
//
// The install directories are taken literally, never as make or shell
// syntax: the ", `, $ and newline cases carry a payload that would create
// a sentinel file if make expanded it ($(shell ...)) or the shell ran it
// (`...`, $(...), a closed quote, a new command line), and the sentinel
// must never appear. The autostart-dir payload cases pair the payload
// with a missing deploy asset, so the gate reads the path, resolves it
// and checks it against the checkout before refusing.
func TestInstallRefusesBadSupervisorAssetLocations(t *testing.T) {
	t.Parallel()
	const unquotable = "install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, \", `, $, \\ or %): "
	missingAsset := "deploy asset missing from the checkout: deploy/" + testkit.InstallMissingDeployAsset
	// badBinDir returns an install directory named name beside fx's.
	badBinDir := func(fx *testkit.InstallFixture, name string) string {
		return filepath.Dir(fx.BinDir) + "/" + name
	}
	unitSymlink := func(relative string) func(*testing.T, *testkit.InstallFixture, string) {
		return func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			t.Helper()
			link := filepath.Join(fx.ConfigHome, "systemd", "user", relative)
			if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(fx.Root, link); err != nil {
				t.Fatal(err)
			}
		}
	}
	cases := []struct {
		name   string
		states []testkit.InstallState
		// adjust points one of fx's locations somewhere bad; sentinel is
		// an absolute path that must not exist after the run.
		adjust func(t *testing.T, fx *testkit.InstallFixture, sentinel string)
		// wantReason is the refusal's stable text; with wantBinDirEcho the
		// whole refusal line, wantReason then the literal install
		// directory, must appear.
		wantReason     string
		wantBinDirEcho bool
	}{
		{name: "relative autostart dir", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.AutostartDir = "autostart"
		}, wantReason: "autostart directory is not an absolute path"},
		{name: "autostart dir below the checkout root", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.AutostartDir = filepath.Join(fx.Root, "autostart")
		}, wantReason: "autostart directory is inside the checkout"},
		{name: "relative XDG_CONFIG_HOME", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.ConfigHome = "config-home"
		}, wantReason: "supervisor config path is not an absolute path"},
		{name: "XDG_CONFIG_HOME below the checkout root", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.ConfigHome = filepath.Join(fx.Root, "config-home")
		}, wantReason: "supervisor config is inside the checkout"},
		{name: "user unit directory symlink into checkout", adjust: unitSymlink("."),
			wantReason: "user unit directory is inside the checkout"},
		{name: "enablement directory symlink into checkout", adjust: unitSymlink("default.target.wants"),
			wantReason: "user unit directory is inside the checkout"},
		{name: "relative state dir", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.StateDir = "state"
		}, wantReason: "state directory is not an absolute path"},
		{name: "relative helper binary", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.HelperBin = testkit.InstallBinaryName
		}, wantReason: "helper binary is not an absolute path"},
		{name: "helper binary that is not executable", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.HelperBin = filepath.Join(t.TempDir(), testkit.InstallBinaryName)
			if err := os.WriteFile(fx.HelperBin, []byte("not a program\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, wantReason: "helper binary is not an executable file"},
		{name: "helper binary that is a directory", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.HelperBin = t.TempDir()
		}, wantReason: "helper binary is not an executable file"},
		{name: "install dir holding a percent sign", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.BinDir = badBinDir(fx, "bin%dir")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a backslash", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.BinDir = badBinDir(fx, `bin\dir`)
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a double quote", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.BinDir = badBinDir(fx, `bin"dir`)
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir closing its quote to run a command", adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
			fx.BinDir = badBinDir(fx, `bin"; touch `+sentinel+`; echo "`)
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a backtick command", adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
			fx.BinDir = badBinDir(fx, "bin`touch "+sentinel+"`")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a dollar sign", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.BinDir = badBinDir(fx, "bin$dir")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a make shell call", adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
			fx.BinDir = badBinDir(fx, "bin$(shell touch "+sentinel+")")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a shell command substitution", adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
			fx.BinDir = badBinDir(fx, "bin$$(touch "+sentinel+")")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a newline", adjust: func(t *testing.T, fx *testkit.InstallFixture, _ string) {
			fx.BinDir = badBinDir(fx, "bin\ndir")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "install dir holding a newline then a command", adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
			fx.BinDir = badBinDir(fx, "bin\ntouch "+sentinel+"\n")
		}, wantReason: unquotable, wantBinDirEcho: true},
		{name: "autostart dir holding a backtick command", states: []testkit.InstallState{testkit.InstallDeployAssetMissing},
			adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
				fx.AutostartDir = filepath.Dir(fx.AutostartDir) + "/autostart`touch " + sentinel + "`"
			}, wantReason: missingAsset},
		{name: "autostart dir holding a make shell call", states: []testkit.InstallState{testkit.InstallDeployAssetMissing},
			adjust: func(t *testing.T, fx *testkit.InstallFixture, sentinel string) {
				fx.AutostartDir = filepath.Dir(fx.AutostartDir) + "/autostart$(shell touch " + sentinel + ")$(touch " + sentinel + ")"
			}, wantReason: missingAsset},
		{name: "deploy asset missing", states: []testkit.InstallState{testkit.InstallDeployAssetMissing},
			adjust:     func(t *testing.T, fx *testkit.InstallFixture, _ string) {},
			wantReason: missingAsset},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t, tc.states...)
			sentinel := filepath.Join(t.TempDir(), "PWNED")
			// Snapshot the fixture's own directories (in full), whatever
			// tc points the run at; relative locations resolve against
			// the checkout, which the snapshot covers. The parent of the
			// install, autostart and state directories and the config
			// home is snapshotted too, so no bad location beside them
			// (or any directory a payload names) may be created.
			owned := *fx
			// Establish test-owned symlinks before measuring install effects.
			tc.adjust(t, fx, sentinel)
			binBefore := testkit.SnapshotDir(t, owned.BinDir)
			dirsBefore := testkit.SnapshotDir(t, filepath.Dir(owned.BinDir))
			before := owned.SnapshotRefusalUntouched(t)

			res := fx.RunInstall(t)
			assertInstallRefused(t, res, tc.wantReason)
			if line := "install: refused: " + tc.wantReason + fx.BinDir + "\n"; tc.wantBinDirEcho && !strings.Contains(res.Stderr, line) {
				t.Errorf("stderr lacks the refusal naming the literal install directory, %q:\n%s", line, res.Stderr)
			}
			if _, err := os.Lstat(sentinel); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("sentinel %s exists (err %v): make or the shell ran the payload", sentinel, err)
			}
			if diffs := binBefore.Diff(testkit.SnapshotDir(t, owned.BinDir)); len(diffs) > 0 {
				t.Errorf("refusal changed the install dir:\n  %s", strings.Join(diffs, "\n  "))
			}
			if fx.BinDir != owned.BinDir {
				if snap := testkit.SnapshotDir(t, fx.BinDir); snap.Exists {
					t.Errorf("refusal created the install dir %s", fx.BinDir)
				}
			}
			if diffs := dirsBefore.Diff(testkit.SnapshotDir(t, filepath.Dir(owned.BinDir))); len(diffs) > 0 {
				t.Errorf("refusal changed the fixture's directories:\n  %s", strings.Join(diffs, "\n  "))
			}
			if diffs := before.Diff(owned.SnapshotRefusalUntouched(t)); len(diffs) > 0 {
				t.Errorf("refusal changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
			}
		})
	}
}

// TestInstallRejectsBadBuildInfo keeps revision and dirty-state verification
// mandatory even when a build succeeds. Only stamp read-back is faulted;
// the initial install and both builds use real Go.
func TestInstallRejectsBadBuildInfo(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{"missing stamp", "wrong revision", "wrong modified"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t)
			if res := fx.RunInstall(t); res.ExitCode != 0 {
				t.Fatalf("initial make install exit %d\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
			}
			info, reason := "", "stamp vcs.revision=<missing>"
			switch fault {
			case "wrong revision":
				info = "\tbuild\tvcs.revision=" + strings.Repeat("0", 40) + "\n\tbuild\tvcs.modified=false\n"
				reason = "stamp vcs.revision=" + strings.Repeat("0", 40)
			case "wrong modified":
				info = "\tbuild\tvcs.revision=" + fx.MainCommit(t) + "\n\tbuild\tvcs.modified=true\n"
				reason = "stamp vcs.modified=true"
			}
			fx.OverrideBuildInfo(t, info)
			binBefore := testkit.SnapshotDir(t, fx.BinDir)
			before := fx.SnapshotUntouched(t)
			// A build may refresh Git's index; all installed assets must
			// nevertheless retain their bytes and inodes, with no scratch.
			before.Autostart = testkit.SnapshotDir(t, fx.AutostartDir)
			before.ConfigHome = testkit.SnapshotDir(t, fx.ConfigHome)

			res := fx.RunInstall(t)
			if res.ExitCode == 0 || !strings.Contains(res.Stderr, "install: aborted: "+reason) || !strings.Contains(res.Stderr, "nothing replaced") {
				t.Fatalf("make install must abort for %s; exit %d\nstdout:\n%s\nstderr:\n%s", fault, res.ExitCode, res.Stdout, res.Stderr)
			}
			if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
				t.Errorf("stamp rejection changed installed binaries:\n  %s", strings.Join(diffs, "\n  "))
			}
			after := fx.SnapshotUntouched(t)
			after.Autostart = testkit.SnapshotDir(t, fx.AutostartDir)
			after.ConfigHome = testkit.SnapshotDir(t, fx.ConfigHome)
			if diffs := before.Diff(after); len(diffs) > 0 {
				t.Errorf("stamp rejection changed fixture directories:\n  %s", strings.Join(diffs, "\n  "))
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
