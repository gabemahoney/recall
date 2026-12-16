package acceptance

// Tests: `make install` success paths, atomic replacement and build-failure
// cleanup, and the supervisor
// assets install adds.
//
// Every test runs the repo's real Makefile against a throwaway checkout
// from testkit.NewInstallFixture, with a test-owned HOME, TMPDIR, config
// home (XDG_CONFIG_HOME) and install, autostart and state directories;
// nothing here can reach the real ~/.local/bin, ~/.config/autostart,
// ~/.config/recall or state directory. Covered:
//
//   - Proceeding checkout states: HEAD at main's commit (clean, on another
//     branch or detached, untracked-only, gitignored-only, main's commit
//     also carrying a release tag) and HEAD at the commit an annotated
//     vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N tag points at, with local
//     main older or absent. Main takes precedence over tags, then final
//     tags over rc tags. The gate line names main or the tag, the stamp's
//     revision is that commit, vcs.modified is true only for untracked
//     files, and the dirty warning appears exactly then.
//     Linked worktrees at main and a newer release tag use real Go too,
//     including untracked-dirty and ignored-clean states at main.
//   - The default install location under HOME (binary, scripts, autostart
//     entry and supervisor.yaml).
//   - Atomic replacement and reinstall over a running binary.
//   - A build failure after the gate leaves the prior binary, writes no
//     supervisor asset and leaves no temp file.
//   - Restarts nothing, no build scratch: after every install the
//     checkout, TMPDIR, HOME, the state directory, and every file in the
//     autostart directory and config home other than the ones install
//     owns are snapshot-equal to before (testkit.InstallUntouched).
//   - The systemd user unit and its relative enablement link, including
//     byte-equal rendering and atomic reinstall; install never starts it.
//   - Supervisor assets: the respawn loop and start command beside the
//     binary and the autostart entry, each the checkout's bytes, with no
//     temp file left; the autostart entry well formed, its Exec running
//     the installed start command (run here through testkit's
//     RespawnLoopKit: it starts the installed loop); supervisor.yaml
//     created byte-equal to the template when absent and kept, untouched,
//     when present (an operator-edited file from the config builder, or
//     a dangling symlink); the loop script replaced by rename while a
//     loop runs the installed script, which keeps its PID, lock and old
//     script and still relaunches its supervisor, with nothing started,
//     stopped or restarted by the install.
//   - Values taken literally: an autostart directory named with make and
//     shell syntax is installed into as-is; `make help` prints the install
//     directory overrides, the helper binary, HOME/XDG_*/RECALL_STATE_DIR
//     defaults and the release and eval-live values as given; and
//     release-validate-probe, release-validate-run and eval-live-run use
//     their values as given. None runs a payload in a value (a sentinel
//     file never appears).
//   - The visibility.yaml step, with the step's helper binary
//     pointed at the testkit-built recall (InstallFixture.UseRecallHelper):
//     a fresh state directory gets exactly an empty visibility.yaml, kept
//     (content and inode) by a reinstall; a connector deployment with the
//     file missing still has no file, nor anything else new, after an
//     install that prints the warning and finishes; a failing step aborts
//     the install naming what was already replaced. Only the Makefile's
//     wiring is proven here: every state's verdict and the helper's
//     actions are unit-tested (internal/core and cmd/recall
//     installvisibility_test.go). The other cases here run the step with
//     the installed stand-in, which does nothing.
//
// Refusals (HEAD at neither main's commit nor a release tag's, tracked
// changes, a relative or in-checkout install, autostart or config
// location, a relative state directory, a bad helper binary, an
// unquotable install directory, a missing deploy asset), including that a
// refusal leaves previously installed supervisor assets untouched and
// runs no visibility step, are covered in install_refusal_test.go, not
// here. The loop's own behaviour is covered in
// internal/supervise/respawnloop_test.go.

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// installDirtyWarning is the stable part of the Makefile's warning for a
// checkout with untracked files.
const installDirtyWarning = "untracked files present"

// TestInstallProceedingStates: each checkout state the gate accepts installs
// a binary stamped with the accepted commit (main's, or the release tag's),
// names that commit in the gate line, marks the build modified only for
// untracked files, and prints the dirty warning exactly when it is so
// marked.
//
// The release-tag cases are the upgrade path: on a host whose
// local main is older than the release (or absent), HEAD detached at the
// annotated tag installs that tag's commit.
func TestInstallProceedingStates(t *testing.T) {
	t.Parallel()
	release := testkit.InstallTag{Name: testkit.InstallReleaseTag, Annotated: true}
	rc := testkit.InstallTag{Name: testkit.InstallRCTag, Annotated: true}
	cases := []struct {
		name   string
		states []testkit.InstallState
		// tags are created after states (InstallFixture.Tag).
		tags []testkit.InstallTag
		// wantTag is the release tag the gate accepts HEAD's commit as;
		// empty means main.
		wantTag      string
		wantModified bool
		linked       bool
		linkedStates []testkit.InstallState
	}{
		{name: testkit.InstallClean.String()},
		{name: "clean linked worktree at main", linked: true},
		{name: "linked worktree with untracked files", linked: true,
			linkedStates: []testkit.InstallState{testkit.InstallUntrackedOnly}, wantModified: true},
		{name: "linked worktree with ignored files", linked: true,
			linkedStates: []testkit.InstallState{testkit.InstallGitignoredOnly}},
		{name: "clean linked worktree at a newer annotated release tag",
			states:  []testkit.InstallState{testkit.InstallDetachedDifferentCommit},
			tags:    []testkit.InstallTag{release},
			wantTag: testkit.InstallReleaseTag, linked: true},
		{name: testkit.InstallOtherBranchMainCommit.String(), states: []testkit.InstallState{testkit.InstallOtherBranchMainCommit}},
		{name: testkit.InstallDetachedMainCommit.String(), states: []testkit.InstallState{testkit.InstallDetachedMainCommit}},
		{name: testkit.InstallUntrackedOnly.String(), states: []testkit.InstallState{testkit.InstallUntrackedOnly}, wantModified: true},
		{name: testkit.InstallGitignoredOnly.String(), states: []testkit.InstallState{testkit.InstallGitignoredOnly}},
		{name: "main's commit also carrying annotated final and rc tags", tags: []testkit.InstallTag{release, rc}},
		{name: "stale main, HEAD at an annotated rc tag",
			states: []testkit.InstallState{testkit.InstallDetachedDifferentCommit},
			tags:   []testkit.InstallTag{rc}, wantTag: testkit.InstallRCTag},
		{name: "no main branch, HEAD at an annotated rc tag",
			states: []testkit.InstallState{testkit.InstallNoMainBranch},
			tags:   []testkit.InstallTag{rc}, wantTag: testkit.InstallRCTag},
		{name: "stale main, HEAD at annotated final and rc tags",
			states: []testkit.InstallState{testkit.InstallDetachedDifferentCommit},
			tags:   []testkit.InstallTag{rc, release}, wantTag: testkit.InstallReleaseTag},
		// The reported state: stale main still at the older release.
		{name: "stale main, HEAD detached at a newer annotated release tag",
			states:  []testkit.InstallState{testkit.InstallDetachedDifferentCommit},
			tags:    []testkit.InstallTag{{Name: "v0.1.0", Annotated: true, Target: "main"}, release},
			wantTag: testkit.InstallReleaseTag},
		{name: "no main branch, HEAD at an annotated release tag",
			states: []testkit.InstallState{testkit.InstallNoMainBranch},
			tags:   []testkit.InstallTag{{Name: "v0.10.0", Annotated: true}}, wantTag: "v0.10.0"},
		{name: "stale main, HEAD at an annotated release tag beside tags that do not qualify",
			states: []testkit.InstallState{testkit.InstallDetachedDifferentCommit},
			// Both sort before the release tag in refname order.
			tags:    []testkit.InstallTag{{Name: "v0.1", Annotated: true}, {Name: "v0.1.0"}, release},
			wantTag: testkit.InstallReleaseTag},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t, tc.states...)
			fx.Tag(t, tc.tags...)
			if tc.linked {
				fx.UseLinkedWorktree(t)
				if len(tc.linkedStates) > 0 {
					fx.Apply(t, append([]testkit.InstallState{testkit.InstallDetachedMainCommit}, tc.linkedStates...)...)
				}
			}
			accepted, wantRev := "main", ""
			if tc.wantTag == "" {
				wantRev = fx.MainCommit(t)
			} else {
				accepted, wantRev = "tag "+tc.wantTag, fx.TagCommit(t, tc.wantTag)
			}
			before := fx.SnapshotUntouched(t)

			res := fx.RunInstall(t)
			if res.ExitCode != 0 {
				t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
			}
			if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
				t.Errorf("install changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
			}
			assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile))
			installRequireLine(t, res.Stdout, "install: checkout at "+accepted+" "+wantRev+" (modified="+strconv.FormatBool(tc.wantModified)+")")

			info := fx.ReadBuildInfo(t, fx.InstallPath())
			if info.Revision != wantRev {
				t.Errorf("vcs.revision = %s, want %s %s", info.Revision, accepted, wantRev)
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

// TestInstallDefaultLocation: with no directory overrides and no
// XDG_CONFIG_HOME the binary and both scripts land in HOME/.local/bin, the
// autostart entry in HOME/.config/autostart and supervisor.yaml in
// HOME/.config/recall, and nothing else under HOME (the default state
// directory included) is created.
func TestInstallDefaultLocation(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	before := fx.SnapshotUntouched(t)
	overrides := []string{fx.AutostartDir, fx.ConfigHome}
	var overridesBefore []testkit.DirSnapshot
	for _, d := range overrides {
		overridesBefore = append(overridesBefore, testkit.SnapshotDir(t, d))
	}

	res := fx.RunInstallDefaultDirs(t)
	if res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	want := []string{
		"HOME: added: .config/autostart",
		"HOME: added: .config/autostart/" + deploy.AutostartEntryFile,
		"HOME: added: .config/recall",
		"HOME: added: .config/recall/" + deploy.SupervisorConfigTemplateFile,
		"HOME: added: .config/systemd",
		"HOME: added: .config/systemd/user",
		"HOME: added: .config/systemd/user/default.target.wants",
		"HOME: added: .config/systemd/user/default.target.wants/" + deploy.ServiceUnitFile,
		"HOME: added: .config/systemd/user/" + deploy.ServiceUnitFile,
		"HOME: added: .local",
		"HOME: added: .local/bin",
		"HOME: added: .local/bin/" + testkit.InstallBinaryName,
		"HOME: added: .local/bin/" + deploy.RespawnLoopFile,
		"HOME: added: .local/bin/" + deploy.StartCommandFile,
	}
	if got := before.Diff(fx.SnapshotUntouched(t)); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("changes = %q, want only the default install paths %q", got, want)
	}
	if snap := testkit.SnapshotDir(t, fx.BinDir); snap.Exists {
		t.Errorf("override install dir %s was created by a default-dirs install", fx.BinDir)
	}
	for i, d := range overrides {
		if diffs := overridesBefore[i].Diff(testkit.SnapshotDir(t, d)); len(diffs) > 0 {
			t.Errorf("default-dirs install changed the override dir %s:\n  %s", d, strings.Join(diffs, "\n  "))
		}
	}
	assertSupervisorAssets(t, fx, fx.DefaultBinDir(), fx.DefaultAutostartDir(), fx.DefaultConfigPath(), fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile))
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
	t.Parallel()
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
		assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile))
		bin := testkit.SnapshotDir(t, fx.BinDir)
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

// TestInstallBuildFailureKeepsPriorBinary: when source copying or compilation
// fails in an accepted checkout, install exits non-zero, the prior binary is
// unchanged (same content and inode), no supervisor asset is written and
// no temp file is left: the autostart directory is unchanged in full,
// and the config home differs only by the empty recall/ and user-unit
// directories install creates before building.
func TestInstallBuildFailureKeepsPriorBinary(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		linked      bool
		copyFailure bool
	}{
		{name: "primary compile failure"},
		{name: "linked compile failure", linked: true},
		{name: "linked copy failure", linked: true, copyFailure: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t, testkit.InstallMainFailsToBuild)
			if tc.linked {
				fx.UseLinkedWorktree(t)
			}
			wantFailure := "install: aborted: go build failed; nothing replaced"
			if tc.copyFailure {
				fx.FailSourceCopy(t)
				wantFailure = "install: aborted: cannot prepare temporary source directory; nothing replaced"
			}
			fx.PlaceOldBinary(t, fx.BinDir)
			binBefore := testkit.SnapshotDir(t, fx.BinDir)
			before := fx.SnapshotUntouched(t)
			autostartBefore := testkit.SnapshotDir(t, fx.AutostartDir)
			configBefore := testkit.SnapshotDir(t, fx.ConfigHome)

			res := fx.RunInstall(t)
			if res.ExitCode == 0 {
				t.Fatalf("make install exit 0 with an injected failure\nstdout:\n%s", res.Stdout)
			}
			installRequireLine(t, res.Stderr, wantFailure)
			if tc.copyFailure {
				installRequireLine(t, res.Stderr, "install fixture: injected copy failure")
			}
			if diffs := binBefore.Diff(testkit.SnapshotDir(t, fx.BinDir)); len(diffs) > 0 {
				t.Errorf("install dir changed after a failed build:\n  %s", strings.Join(diffs, "\n  "))
			}
			if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
				t.Errorf("install changed directories it must not touch:\n  %s", strings.Join(diffs, "\n  "))
			}
			if diffs := autostartBefore.Diff(testkit.SnapshotDir(t, fx.AutostartDir)); len(diffs) > 0 {
				t.Errorf("autostart dir changed after a failed build:\n  %s", strings.Join(diffs, "\n  "))
			}
			wantConfig := []string{"added: " + filepath.Base(filepath.Dir(fx.ConfigPath())), "added: systemd", "added: systemd/user", "added: systemd/user/default.target.wants"}
			if diffs := configBefore.Diff(testkit.SnapshotDir(t, fx.ConfigHome)); strings.Join(diffs, "\n") != strings.Join(wantConfig, "\n") {
				t.Errorf("config home changes after a failed build = %q, want only the empty asset directories %q", diffs, wantConfig)
			}
		})
	}
}

// installLoopTiming is the scaled respawn-loop timing the running-loop
// case uses (production: 2 s initial delay, 2 min cap, 1 s poll).
var installLoopTiming = testkit.RespawnLoopTiming{
	InitialDelay: 200 * time.Millisecond,
	MaxDelay:     800 * time.Millisecond,
	ResetAfter:   time.Minute,
	Poll:         50 * time.Millisecond,
}

// Wall-clock bounds for the cases that run a respawn loop.
const (
	// installLoopEventBound and installServeBound are backstops on a wait
	// for one loop log event or exit and for serve's state, far beyond
	// what any takes on a loaded host.
	installLoopEventBound = time.Minute
	installServeBound     = time.Minute
	// installLoopRelaunchSlack is added to the backoff the loop logged
	// with a supervisor's exit before calling the relaunch late (a loaded
	// host's scheduling of the backoff wait and the launch).
	installLoopRelaunchSlack = 10 * time.Second
)

// installTempMarker is in the name of every temp file install writes
// (`.<name>.install.XXXXXXXXXX`).
const installTempMarker = ".install."

// assertSupervisorAssets checks what a successful install leaves: binDir
// holds exactly the binary, the loop script and the start command (both
// the checkout's bytes, mode 0755); the autostart directory holds recall's
// entry, the checkout's template with binDir substituted (mode 0644), and
// no temp file; configPath holds wantConfig and its directory nothing
// else.
func assertSupervisorAssets(t *testing.T, fx *testkit.InstallFixture, binDir, autostartDir, configPath string, wantConfig []byte) {
	t.Helper()
	wantBin := []string{testkit.InstallBinaryName, deploy.RespawnLoopFile, deploy.StartCommandFile}
	if got := installDirNames(t, binDir); strings.Join(got, " ") != strings.Join(sortedCopy(wantBin), " ") {
		t.Errorf("install dir %s holds %v, want exactly %v", binDir, got, sortedCopy(wantBin))
	}
	for _, a := range []struct {
		path string
		want []byte
		perm os.FileMode
	}{
		{testkit.InstalledLoopPath(binDir), fx.DeployAsset(t, deploy.RespawnLoopFile), 0o755},
		{testkit.InstalledStartPath(binDir), fx.DeployAsset(t, deploy.StartCommandFile), 0o755},
		{testkit.InstalledAutostartEntryPath(autostartDir), fx.ExpectedAutostartEntry(t, binDir), 0o644},
	} {
		installRequireFile(t, a.path, a.want, a.perm)
	}
	for _, name := range installDirNames(t, autostartDir) {
		if strings.Contains(name, installTempMarker) {
			t.Errorf("temp file %s left in the autostart dir", name)
		}
	}
	got, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read supervisor config: %v", err)
	}
	if !bytes.Equal(got, wantConfig) {
		t.Errorf("supervisor config %s differs from the expected bytes", configPath)
	}
	if names := installDirNames(t, filepath.Dir(configPath)); len(names) != 1 || names[0] != filepath.Base(configPath) {
		t.Errorf("config dir %s holds %v, want only %s", filepath.Dir(configPath), names, filepath.Base(configPath))
	}
}

// installRequireFile fails unless path is a regular file holding want
// with permissions perm.
func installRequireFile(t *testing.T, path string, want []byte, perm os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Errorf("installed file: %v", err)
		return
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != perm {
		t.Errorf("%s has mode %v, want a regular file with %v", path, info.Mode(), perm)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s holds %d bytes that differ from the expected %d", path, len(got), len(want))
	}
}

// installDirNames lists dir's entry names, sorted.
func installDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// installInode returns path's inode.
func installInode(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Sys().(*syscall.Stat_t).Ino
}

// installRequireLine fails unless out holds want as a whole line.
func installRequireLine(t *testing.T, out, want string) {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if line == want {
			return
		}
	}
	t.Errorf("install output lacks the line %q:\n%s", want, out)
}

// desktopKeyRe is a desktop-entry key, optionally localised (Name[de]).
var desktopKeyRe = regexp.MustCompile(`^[A-Za-z0-9-]+(\[[^\]]+\])?$`)

// parseDesktopEntry checks entry is a well-formed desktop entry file
// holding one [Desktop Entry] group (comments and blank lines aside,
// every line a Key=Value, no key repeated, ending in a newline) and
// returns its keys.
func parseDesktopEntry(t *testing.T, entry []byte) map[string]string {
	t.Helper()
	text := string(entry)
	if !strings.HasSuffix(text, "\n") {
		t.Errorf("autostart entry does not end in a newline")
	}
	keys := map[string]string{}
	group := false
	for i, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "["):
			if group || line != "[Desktop Entry]" {
				t.Errorf("autostart entry line %d: group header %q; want one [Desktop Entry] group", i+1, line)
			}
			group = true
		default:
			k, v, ok := strings.Cut(line, "=")
			if !group || !ok || !desktopKeyRe.MatchString(k) {
				t.Errorf("autostart entry line %d is not a Key=Value in [Desktop Entry]: %q", i+1, line)
				continue
			}
			if _, dup := keys[k]; dup {
				t.Errorf("autostart entry repeats key %s", k)
			}
			keys[k] = v
		}
	}
	return keys
}

// TestInstallSupervisorAssets: a fresh install puts the respawn loop and
// start command beside the binary, recall's well-formed autostart entry
// into the autostart dir and supervisor.yaml, byte-equal to the template,
// into the config home, and prints what it did and that it restarted
// nothing; a reinstall replaces the scripts and the entry by rename with
// the same bytes and keeps supervisor.yaml as it is.
func TestInstallSupervisorAssets(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	template := fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile)
	if !bytes.Equal(template, deploy.SupervisorConfigTemplate()) {
		t.Fatalf("fixture's deploy/%s differs from the tracked template", deploy.SupervisorConfigTemplateFile)
	}
	loopPath := testkit.InstalledLoopPath(fx.BinDir)
	startPath := testkit.InstalledStartPath(fx.BinDir)
	entryPath := testkit.InstalledAutostartEntryPath(fx.AutostartDir)
	unitPath := filepath.Join(fx.ConfigHome, "systemd", "user", deploy.ServiceUnitFile)
	linkPath := filepath.Join(filepath.Dir(unitPath), "default.target.wants", deploy.ServiceUnitFile)
	checkUnit := func() {
		t.Helper()
		want := bytes.ReplaceAll(deploy.ServiceUnitTemplate(), []byte(deploy.AutostartBinDirPlaceholder), []byte(fx.BinDir))
		installRequireFile(t, unitPath, want, 0o644)
		if target, err := os.Readlink(linkPath); err != nil || target != "../"+deploy.ServiceUnitFile {
			t.Fatalf("user unit enablement target %q, error %v", target, err)
		}
	}
	// Replace an older hand-written unit and an existing enablement link;
	// keep foreign units and drop-ins covered by the untouched snapshot.
	if err := os.MkdirAll(filepath.Dir(linkPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unitPath, []byte("[Service]\nExitType=cgroup\nRestart=on-failure\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../previous.service", linkPath); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(filepath.Dir(unitPath), "other.service")
	if err := os.WriteFile(foreign, []byte("[Unit]\nDescription=another program\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(fx.ConfigPath()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("supervisor config exists before the first install (err %v)", err)
	}

	before := fx.SnapshotUntouched(t)
	res := fx.RunInstall(t)
	if res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
		t.Errorf("install changed files it must not touch:\n  %s", strings.Join(diffs, "\n  "))
	}
	assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), template)
	checkUnit()
	if info, err := os.Lstat(fx.ConfigPath()); err != nil || info.Mode().Perm() != 0o644 {
		t.Errorf("created supervisor config mode %v (err %v), want 0644", info.Mode(), err)
	}
	for _, want := range []string{
		"install: installed " + loopPath,
		"install: installed " + startPath,
		"install: installed " + entryPath,
		"install: created " + fx.ConfigPath() + " from deploy/" + deploy.SupervisorConfigTemplateFile,
		"install: restarted nothing; to run the new version: " + fx.InstallPath() + " supervise stop && " + startPath,
	} {
		installRequireLine(t, res.Stdout, want)
	}

	entry, err := os.ReadFile(entryPath)
	if err != nil {
		t.Fatalf("read autostart entry: %v", err)
	}
	keys := parseDesktopEntry(t, entry)
	for k, want := range map[string]string{
		"Type": "Application",
		"Exec": `"` + startPath + `"`,
	} {
		if keys[k] != want {
			t.Errorf("autostart entry %s=%q, want %q", k, keys[k], want)
		}
	}
	if keys["Name"] == "" {
		t.Errorf("autostart entry has no Name")
	}
	if bytes.Contains(entry, []byte(deploy.AutostartBinDirPlaceholder)) {
		t.Errorf("autostart entry still holds the placeholder %s", deploy.AutostartBinDirPlaceholder)
	}

	// Reinstall: scripts and entry replaced by rename (new inodes, same
	// bytes); the config kept as it is.
	inodes := map[string]uint64{}
	for _, p := range []string{loopPath, startPath, entryPath, unitPath, fx.ConfigPath()} {
		inodes[p] = installInode(t, p)
	}
	before = fx.SnapshotUntouched(t)
	res = fx.RunInstall(t)
	if res.ExitCode != 0 {
		t.Fatalf("reinstall exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
		t.Errorf("reinstall changed files it must not touch:\n  %s", strings.Join(diffs, "\n  "))
	}
	assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), template)
	checkUnit()
	for _, p := range []string{loopPath, startPath, entryPath, unitPath} {
		if installInode(t, p) == inodes[p] {
			t.Errorf("reinstall kept %s's inode; want a new file renamed into place", p)
		}
	}
	if installInode(t, fx.ConfigPath()) != inodes[fx.ConfigPath()] {
		t.Errorf("reinstall replaced the existing supervisor config")
	}
	installRequireLine(t, res.Stdout, "install: kept the existing "+fx.ConfigPath()+" (never overwritten)")
}

// TestInstallAutostartEntryRunsStartCommand: the installed autostart
// entry's Exec is the installed start command, and running it starts the
// installed respawn loop, which runs the installed binary as `recall
// supervise run` (here the fixture's stand-in, which exits at once, so
// the loop backs off). The loop runs against test-owned HOME and XDG
// directories and is stopped through its stop marker.
func TestInstallAutostartEntryRunsStartCommand(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	res := fx.RunInstall(t)
	if res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	entry, err := os.ReadFile(testkit.InstalledAutostartEntryPath(fx.AutostartDir))
	if err != nil {
		t.Fatalf("read autostart entry: %v", err)
	}
	execLine := parseDesktopEntry(t, entry)["Exec"]
	command, err := strconv.Unquote(execLine)
	if err != nil || strings.ContainsAny(command, " \t") {
		t.Fatalf("autostart Exec %q is not one quoted command path (err %v)", execLine, err)
	}
	if command != testkit.InstalledStartPath(fx.BinDir) {
		t.Fatalf("autostart Exec runs %s, want the installed start command %s", command, testkit.InstalledStartPath(fx.BinDir))
	}

	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	started := k.RunStartCommandAt(command)
	if started.ExitCode != 0 || started.Loop == nil {
		t.Fatalf("autostart Exec exited %d, loop %v\nstdout: %s\nstderr: %s", started.ExitCode, started.Loop, started.Stdout, started.Stderr)
	}
	if started.Loop.Script != testkit.InstalledLoopPath(fx.BinDir) {
		t.Errorf("started loop runs %s, want the installed loop %s", started.Loop.Script, testkit.InstalledLoopPath(fx.BinDir))
	}
	startLine := k.WaitStarted(started.Loop, installLoopEventBound)
	if want := "runs " + fx.InstallPath() + " supervise run;"; !strings.Contains(startLine, want) {
		t.Errorf("loop start line %q does not run the installed binary (%q)", startLine, want)
	}
	k.WaitSupervisorLaunch(0, installLoopEventBound)
	k.WaitLog("exited with status 0", installLoopEventBound)

	if err := supervise.SetStopMarker(k.ControlDir, time.Now()); err != nil {
		t.Fatalf("set stop marker: %v", err)
	}
	started.Loop.WaitGone(t, installLoopEventBound)
	k.WaitLog("loop exiting", installLoopEventBound)
}

// TestInstallKeepsExistingSupervisorConfig: an existing supervisor.yaml
// is never overwritten: an operator-edited file (from the config
// builder) and a dangling symlink at the config path are byte-identical
// (content, inode, mode, target) after an install and a reinstall, and
// nothing is created at the symlink's target.
func TestInstallKeepsExistingSupervisorConfig(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// place puts the existing config in place and returns the
		// config home to install with.
		place func(t *testing.T, fx *testkit.InstallFixture) string
	}{
		{"operator-edited file", func(t *testing.T, fx *testkit.InstallFixture) string {
			cfg := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantFull)
			if bytes.Equal(installMustRead(t, cfg.Path), deploy.SupervisorConfigTemplate()) {
				t.Fatalf("builder config equals the template; the case would prove nothing")
			}
			return cfg.ConfigHome
		}},
		{"dangling symlink", func(t *testing.T, fx *testkit.InstallFixture) string {
			path := fx.ConfigPath()
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(t.TempDir(), "absent-supervisor.yaml"), path); err != nil {
				t.Fatal(err)
			}
			return fx.ConfigHome
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t)
			fx.UseConfigHome(t, tc.place(t, fx))
			configDir := filepath.Dir(fx.ConfigPath())
			want := testkit.SnapshotDir(t, configDir)
			target, _ := os.Readlink(fx.ConfigPath())

			for _, run := range []string{"install", "reinstall"} {
				res := fx.RunInstall(t)
				if res.ExitCode != 0 {
					t.Fatalf("%s: make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", run, res.ExitCode, res.Stdout, res.Stderr)
				}
				if diffs := want.Diff(testkit.SnapshotDir(t, configDir)); len(diffs) > 0 {
					t.Errorf("%s changed the existing supervisor config:\n  %s", run, strings.Join(diffs, "\n  "))
				}
				installRequireLine(t, res.Stdout, "install: kept the existing "+fx.ConfigPath()+" (never overwritten)")
				if target != "" {
					if _, err := os.Lstat(target); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("%s created the dangling symlink's target %s (err %v)", run, target, err)
					}
				}
			}
		})
	}
}

func installMustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

// TestInstallReplacesLoopScriptUnderRunningLoop: a respawn loop runs the
// installed loop script (with the supervisor hook binary and the fake
// serve, all test-owned). A reinstall with changed script content puts a
// new inode with the new content in place, leaves no temp file, and
// starts, stops and restarts nothing: the loop keeps its PID, its lock
// and the old script it started with, the supervisor and serve keep
// their PIDs, nothing new is launched and no stop marker appears. The
// loop still relaunches its supervisor afterwards, which adopts the same
// serve.
func TestInstallReplacesLoopScriptUnderRunningLoop(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	if res := fx.RunInstall(t); res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	loopPath := testkit.InstalledLoopPath(fx.BinDir)
	oldContent := installMustRead(t, loopPath)
	oldInode := installInode(t, loopPath)
	keep := filepath.Join(t.TempDir(), "old-loop-link")
	if err := os.Link(loopPath, keep); err != nil {
		t.Fatalf("hard-link the installed loop script: %v", err)
	}

	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	loop := k.StartLoopScript(loopPath, installLoopTiming)
	k.WaitStarted(loop, installLoopEventBound)
	sup := k.WaitSupervisorLaunch(0, installLoopEventBound)
	serve := h.WaitServeRunning(installServeBound)
	if held, err := testkit.ProcessHoldsFile(loop.PID, keep); err != nil || !held {
		t.Fatalf("loop pid %d does not hold the installed script open (held %t, err %v)", loop.PID, held, err)
	}

	newContent := append(append([]byte(nil), oldContent...), []byte("# install fixture: changed loop script\n")...)
	fx.CommitDeployAsset(t, deploy.RespawnLoopFile, newContent)
	lockInode := installInode(t, k.LockPath)
	loopLines := strings.Count(k.Log(), "recall respawn loop: ")
	launches := len(k.SupervisorLaunches())
	records := len(h.FakeRecords())

	res := fx.RunInstall(t)
	if res.ExitCode != 0 {
		t.Fatalf("reinstall exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}

	// The script was replaced by rename.
	installRequireFile(t, loopPath, newContent, 0o755)
	if installInode(t, loopPath) == oldInode {
		t.Errorf("installed loop script kept inode %d; want a new file renamed into place", oldInode)
	}
	if !bytes.Equal(installMustRead(t, keep), oldContent) {
		t.Errorf("the old loop script's content changed in place")
	}
	assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile))

	// The loop is undisturbed: same PID, lock and old script.
	if !loop.Alive() {
		t.Fatalf("loop pid %d is gone after the install\noutput: %s", loop.PID, loop.Output())
	}
	if held, err := testkit.ProcessHoldsFile(loop.PID, k.LockPath); err != nil || !held || !k.LockHeld() {
		t.Errorf("loop pid %d holds the lock %t (err %v), lock held %t; want both", loop.PID, held, err, k.LockHeld())
	}
	if installInode(t, k.LockPath) != lockInode {
		t.Errorf("loop lock file replaced during the install")
	}
	if held, err := testkit.ProcessHoldsFile(loop.PID, keep); err != nil || !held {
		t.Errorf("loop pid %d no longer holds its original script (held %t, err %v)", loop.PID, held, err)
	}
	if held, err := testkit.ProcessHoldsFile(loop.PID, loopPath); err != nil || held {
		t.Errorf("loop pid %d holds the new script %t (err %v); it must keep the one it started with", loop.PID, held, err)
	}

	// Install started, stopped and restarted nothing.
	if !k.SupervisorAlive(sup) || !testkit.ProcessMatches(serve.PID, serve.StartIdentity) {
		t.Errorf("supervisor %d alive %t, serve %d alive %t after the install; want both untouched",
			sup, k.SupervisorAlive(sup), serve.PID, testkit.ProcessMatches(serve.PID, serve.StartIdentity))
	}
	if n := strings.Count(k.Log(), "recall respawn loop: "); n != loopLines {
		t.Errorf("loop logged %d lines during the install; want none\nloop log:\n%s", n-loopLines, k.Log())
	}
	if n := len(k.SupervisorLaunches()); n != launches {
		t.Errorf("%d supervisor launches during the install; want none", n-launches)
	}
	if n := len(h.FakeRecords()); n != records {
		t.Errorf("%d serve launches during the install; want none", n-records)
	}
	if sigs := h.FakeSignals(serve.PID); len(sigs) != 0 {
		t.Errorf("serve received %v during the install", sigs)
	}
	if set, err := supervise.StopMarkerSet(k.ControlDir); err != nil || set {
		t.Errorf("stop marker set = %t (err %v) after the install; install must never touch it", set, err)
	}

	// The loop still relaunches its supervisor, once the backoff it logs
	// with the exit has passed, and the new one adopts serve.
	k.KillSupervisor(sup)
	exit := k.WaitSupervisorExit(sup, installLoopEventBound)
	if exit.Backoff != installLoopTiming.InitialDelay {
		t.Errorf("loop logged backoff %s after the kill, want the initial delay %s", exit.Backoff, installLoopTiming.InitialDelay)
	}
	relaunched := k.WaitSupervisorRelaunch(exit, installLoopRelaunchSlack)
	if n := len(k.SupervisorLaunches()); n != launches+1 {
		t.Errorf("%d supervisor launches after the kill; want 1", n-launches)
	}
	h.WaitState("serve adopted by the relaunched supervisor", installServeBound, func(st supervise.State) bool {
		cs := st.Children[supervise.ChildServe]
		return st.Heartbeat.SupervisorPID == relaunched && cs.PID == serve.PID && cs.Adopted && cs.State == supervise.ChildRunning
	})
	if live := h.LiveFakes(); len(live) != 1 || live[0].PID != serve.PID {
		t.Errorf("live serve fakes = %v; want exactly pid %d", live, serve.PID)
	}
}

// TestInstallTakesAutostartDirLiterally: an autostart directory whose
// name holds make and shell syntax (`...`, $(shell ...), $(...)) is a
// literal path: install succeeds, writes recall's entry into exactly that
// directory and prints it, and nothing in the name is run (the sentinel
// file the payloads would create never appears).
func TestInstallTakesAutostartDirLiterally(t *testing.T) {
	t.Parallel()
	fx := testkit.NewInstallFixture(t)
	sentinel := filepath.Join(t.TempDir(), "PWNED")
	fixtureAutostart := fx.AutostartDir
	fixtureBefore := testkit.SnapshotDir(t, fixtureAutostart)
	fx.AutostartDir = filepath.Dir(fixtureAutostart) + "/autostart`touch " + sentinel + "`$(shell touch " + sentinel + ")$(touch " + sentinel + ")"

	res := fx.RunInstall(t)
	if res.ExitCode != 0 {
		t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if _, err := os.Lstat(sentinel); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("sentinel %s exists (err %v): make or the shell ran the autostart dir's payload", sentinel, err)
	}
	entryPath := testkit.InstalledAutostartEntryPath(fx.AutostartDir)
	assertSupervisorAssets(t, fx, fx.BinDir, fx.AutostartDir, fx.ConfigPath(), fx.DeployAsset(t, deploy.SupervisorConfigTemplateFile))
	if names := installDirNames(t, fx.AutostartDir); len(names) != 1 || names[0] != deploy.AutostartEntryFile {
		t.Errorf("autostart dir %q holds %v, want only %s", fx.AutostartDir, names, deploy.AutostartEntryFile)
	}
	installRequireLine(t, res.Stdout, "install: installed "+entryPath)
	if diffs := fixtureBefore.Diff(testkit.SnapshotDir(t, fixtureAutostart)); len(diffs) > 0 {
		t.Errorf("install changed the fixture's own autostart dir:\n  %s", strings.Join(diffs, "\n  "))
	}
}

// TestMakeTakesValuesLiterally: values holding make and shell syntax,
// given on make's command line or in its environment, reach the help,
// release-validate and eval-live recipes exactly as given: help prints
// them, the probe prints and dials them, the run targets pass them to go,
// and no payload in them runs (the sentinel file never appears). HOME,
// XDG_* and RECALL_STATE_DIR are among them, so make must not expand them
// either when it exports them to a recipe. A stand-in go on PATH prints
// the arguments and sidecar endpoints it gets instead of running a test;
// a stand-in curl prints its arguments and answers only TEI's /info, so
// the probe reaches llama-server's /health and fails there.
func TestMakeTakesValuesLiterally(t *testing.T) {
	t.Parallel()
	const now = "                               (now: "
	installDirs := map[string]string{
		"RECALL_INSTALL_BIN_DIR":       "/install/bin",
		"RECALL_INSTALL_AUTOSTART_DIR": "/install/autostart",
		"RECALL_INSTALL_STATE_DIR":     "/install/state",
		"RECALL_INSTALL_HELPER_BIN":    "/install/helper",
	}
	helpVars := map[string]string{
		"RECALL_TEI_ENDPOINT":    "http://127.0.0.1:9080/",
		"RECALL_LLM_ENDPOINT":    "http://127.0.0.1:9081/",
		"RELEASE_PROBE_TIMEOUT":  "7",
		"RELEASE_TEST_TIMEOUT":   "3h",
		"EVAL_LIVE_TEST_TIMEOUT": "5m",
	}
	helpWant := func(v map[string]string) []string {
		return []string{
			"  RECALL_TEI_ENDPOINT   default " + v["RECALL_TEI_ENDPOINT"],
			"  RECALL_LLM_ENDPOINT   default " + v["RECALL_LLM_ENDPOINT"],
			"  RELEASE_PROBE_TIMEOUT default " + v["RELEASE_PROBE_TIMEOUT"] + " (seconds)",
			"  RELEASE_TEST_TIMEOUT  default " + v["RELEASE_TEST_TIMEOUT"] + " (go test -timeout)",
			"  EVAL_LIVE_TEST_TIMEOUT default " + v["EVAL_LIVE_TEST_TIMEOUT"] + " (go test -timeout for eval-live)",
		}
	}
	homeDirs := map[string]string{
		"HOME":             "/home-dir",
		"XDG_CONFIG_HOME":  "/config-home",
		"XDG_DATA_HOME":    "/data-home",
		"RECALL_STATE_DIR": "/state-dir",
	}
	homeWant := func(v map[string]string) []string {
		return []string{
			now + v["HOME"] + "/.local/bin)",
			now + v["XDG_CONFIG_HOME"] + "/autostart)",
			now + v["XDG_CONFIG_HOME"] + "/recall/supervisor.yaml)",
			now + v["RECALL_STATE_DIR"] + ")",
		}
	}
	cases := []struct {
		name   string
		target string
		// vars are the values given, each before the payload appended to it.
		vars  map[string]string
		inEnv bool
		want  func(v map[string]string) []string
		// wantFail: the target exits non-zero (the probe finds no sidecar).
		wantFail bool
	}{
		{name: "help, install directories on the command line", target: "help", vars: installDirs,
			want: func(v map[string]string) []string {
				return []string{
					now + v["RECALL_INSTALL_BIN_DIR"] + ")",
					now + v["RECALL_INSTALL_AUTOSTART_DIR"] + ")",
					now + v["RECALL_INSTALL_STATE_DIR"] + ")",
					now + v["RECALL_INSTALL_HELPER_BIN"] + ")",
				}
			}},
		{name: "help, release and eval-live values on the command line", target: "help", vars: helpVars, want: helpWant},
		{name: "help, release and eval-live values in the environment", target: "help", vars: helpVars, inEnv: true, want: helpWant},
		{name: "help, HOME, XDG_* and RECALL_STATE_DIR on the command line", target: "help", vars: homeDirs, want: homeWant},
		{name: "help, HOME, XDG_* and RECALL_STATE_DIR in the environment", target: "help", vars: homeDirs, inEnv: true, want: homeWant},
		{name: "release-validate-probe, TEI reachable and llama-server not", target: "release-validate-probe",
			vars: map[string]string{
				"RECALL_TEI_ENDPOINT":   "http://127.0.0.1:9080/",
				"RECALL_LLM_ENDPOINT":   "http://127.0.0.1:9081/",
				"RELEASE_PROBE_TIMEOUT": "5",
			},
			want: func(v map[string]string) []string {
				curlArgs := "curl args: [--silent] [--show-error] [--fail] [--max-time] [" + v["RELEASE_PROBE_TIMEOUT"] + "] ["
				return []string{
					"release-validate: probing sidecars (fail-fast, ~" + v["RELEASE_PROBE_TIMEOUT"] + "s per backend)...",
					"  TEI       " + v["RECALL_TEI_ENDPOINT"] + "/info",
					curlArgs + v["RECALL_TEI_ENDPOINT"] + "/info]",
					"  llama     " + v["RECALL_LLM_ENDPOINT"] + "/health",
					curlArgs + v["RECALL_LLM_ENDPOINT"] + "/health]",
					"release-validate: llama-server backend unreachable at " + v["RECALL_LLM_ENDPOINT"] + " — start the llama-server sidecar (or override RECALL_LLM_ENDPOINT) and retry",
				}
			}, wantFail: true},
		{name: "release-validate-run", target: "release-validate-run",
			vars: map[string]string{
				"RECALL_TEI_ENDPOINT":          "http://127.0.0.1:9080/",
				"RECALL_LLM_ENDPOINT":          "http://127.0.0.1:9081/",
				"RECALL_RELEASE_DRAIN_TIMEOUT": "1h",
				"RELEASE_TEST_TIMEOUT":         "3h",
				"RELEASE_TEST_PKG":             "./pkg/",
			},
			want: func(v map[string]string) []string {
				return []string{
					"release-validate: running release-tagged acceptance suite (timeout " + v["RELEASE_TEST_TIMEOUT"] + ")...",
					"go args: [test] [-tags] [release] [-timeout] [" + v["RELEASE_TEST_TIMEOUT"] + "] [-v] [" + v["RELEASE_TEST_PKG"] + "]",
					"go env RECALL_TEI_ENDPOINT=[" + v["RECALL_TEI_ENDPOINT"] + "]",
					"go env RECALL_LLM_ENDPOINT=[" + v["RECALL_LLM_ENDPOINT"] + "]",
					"go env RECALL_RELEASE_DRAIN_TIMEOUT=[" + v["RECALL_RELEASE_DRAIN_TIMEOUT"] + "]",
				}
			}},
		{name: "eval-live-run", target: "eval-live-run",
			vars: map[string]string{"EVAL_LIVE_TEST_TIMEOUT": "5m", "EVAL_LIVE_TEST_PKG": "./pkg/"},
			want: func(v map[string]string) []string {
				return []string{
					"eval-live: running eval_live-tagged smoke (timeout " + v["EVAL_LIVE_TEST_TIMEOUT"] + "; ANTHROPIC_API_KEY/BASE_URL/MODEL unset)...",
					"go args: [test] [-tags] [eval_live] [-count=1] [-timeout] [" + v["EVAL_LIVE_TEST_TIMEOUT"] + "] [-v] [" + v["EVAL_LIVE_TEST_PKG"] + "]",
				}
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fx := testkit.NewInstallFixture(t)
			sentinel := filepath.Join(t.TempDir(), "PWNED")
			payload := "`touch " + sentinel + "`$(shell touch " + sentinel + ")$(touch " + sentinel + ")\"'%\\"
			stubs := t.TempDir()
			goScript := "#!/bin/sh\nprintf 'go args:'\nprintf ' [%s]' \"$@\"\nprintf '\\n'\n" +
				"printf 'go env %s=[%s]\\n' RECALL_TEI_ENDPOINT \"$RECALL_TEI_ENDPOINT\" RECALL_LLM_ENDPOINT \"$RECALL_LLM_ENDPOINT\" RECALL_RELEASE_DRAIN_TIMEOUT \"$RECALL_RELEASE_DRAIN_TIMEOUT\"\n"
			// The probe sends curl's stdout to /dev/null, so this one prints to stderr.
			curlScript := "#!/bin/sh\n{ printf 'curl args:'; printf ' [%s]' \"$@\"; printf '\\n'; } >&2\n" +
				"for a; do last=$a; done\ncase $last in */info) exit 0 ;; esac\nexit 22\n"
			for name, script := range map[string]string{"go": goScript, "curl": curlScript} {
				if err := testkit.WriteExecutable(filepath.Join(stubs, name), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"--no-print-directory", "-C", fx.Root, tc.target}
			env := []string{"PATH=" + stubs + ":" + os.Getenv("PATH"), "HOME=" + fx.Home, "TMPDIR=" + fx.TmpDir, "LC_ALL=C"}
			values := map[string]string{}
			for name, v := range tc.vars {
				values[name] = v + payload
				if tc.inEnv {
					env = append(env, name+"="+values[name])
				} else {
					args = append(args, name+"="+values[name])
				}
			}
			cmd := exec.Command("make", args...)
			cmd.Dir = fx.Root
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if failed := err != nil; failed != tc.wantFail {
				t.Errorf("make %s failed = %t (%v), want %t", tc.target, failed, err, tc.wantFail)
			}
			for _, line := range tc.want(values) {
				installRequireLine(t, string(out), line)
			}
			if _, err := os.Lstat(sentinel); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("sentinel %s exists (err %v): make %s ran a value's payload", sentinel, err, tc.target)
			}
		})
	}
}

// Stable parts of the visibility step's lines (the helper's own lines and
// the Makefile's abort line).
const (
	installVisibilityCreated = "install: created "
	installVisibilityKept    = "install: kept the existing "
	installVisibilityWarning = "install: warning: "
	installVisibilityNotMade = " not created: "
	installVisibilityRefused = "non-admin reads stay refused"
	installVisibilityAborted = "install: aborted: visibility.yaml step failed; already replaced: "
	// installVisibilityHelperError starts the helper's own I/O error line.
	installVisibilityHelperError = "recall: install visibility-config: "
	installRestartedNothing      = "install: restarted nothing"
	installVisibilityFileName    = "visibility.yaml"
)

// TestInstallVisibilityConfig: `make install` runs the visibility step
// with the helper binary against its state directory. A fresh state
// directory gets exactly an empty visibility.yaml, which a reinstall keeps
// (content and inode); in a connector deployment the missing file stays
// missing, nothing else in the state directory changes, and the install
// prints the warning and still finishes; a step that fails aborts the
// install, naming what was already replaced.
func TestInstallVisibilityConfig(t *testing.T) {
	t.Run("fresh state directory, then a reinstall", func(t *testing.T) {
		t.Parallel()
		fx := testkit.NewInstallFixture(t)
		fx.UseRecallHelper(t)
		path := filepath.Join(fx.StateDir, installVisibilityFileName)

		before := fx.SnapshotUntouched(t)
		res := fx.RunInstall(t)
		if res.ExitCode != 0 {
			t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		want := []string{
			"state dir: " + fx.StateDir + ": exists false -> true",
			"state dir: added: " + installVisibilityFileName,
		}
		if got := before.Diff(fx.SnapshotUntouched(t)); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("changes = %q, want only the empty visibility.yaml in a new state dir %q", got, want)
		}
		if !strings.Contains(res.Stdout, installVisibilityCreated+path) {
			t.Errorf("stdout lacks %q:\n%s", installVisibilityCreated+path, res.Stdout)
		}
		if content := installMustRead(t, path); len(content) != 0 {
			t.Errorf("%s holds %d bytes, want an empty file", path, len(content))
		}

		before = fx.SnapshotUntouched(t)
		res = fx.RunInstall(t)
		if res.ExitCode != 0 {
			t.Fatalf("reinstall exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
			t.Errorf("reinstall changed the state dir or files it must not touch:\n  %s", strings.Join(diffs, "\n  "))
		}
		if !strings.Contains(res.Stdout, installVisibilityKept+path) {
			t.Errorf("reinstall stdout lacks %q:\n%s", installVisibilityKept+path, res.Stdout)
		}
	})

	t.Run("connector deployment with the file missing", func(t *testing.T) {
		t.Parallel()
		fx := testkit.NewInstallFixture(t)
		fx.UseRecallHelper(t)
		fx.SeedStateDir(t, testkit.InstallSeedConnectorsInstance)
		path := filepath.Join(fx.StateDir, installVisibilityFileName)

		before := fx.SnapshotUntouched(t)
		res := fx.RunInstall(t)
		if res.ExitCode != 0 {
			t.Fatalf("make install exit %d, want 0\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
			t.Errorf("install changed the state dir or files it must not touch:\n  %s", strings.Join(diffs, "\n  "))
		}
		for _, want := range []string{installVisibilityWarning + path + installVisibilityNotMade, installVisibilityRefused} {
			if !strings.Contains(res.Stderr, want) {
				t.Errorf("stderr lacks %q:\n%s", want, res.Stderr)
			}
		}
		if !strings.Contains(res.Stdout, installRestartedNothing) {
			t.Errorf("install did not finish after the warning:\n%s", res.Stdout)
		}
	})

	t.Run("a failing step aborts the install", func(t *testing.T) {
		t.Parallel()
		fx := testkit.NewInstallFixture(t)
		fx.UseRecallHelper(t)
		// A regular file where the state directory belongs: the helper
		// cannot look for visibility.yaml in it, an I/O failure.
		if err := os.MkdirAll(filepath.Dir(fx.StateDir), 0o755); err != nil {
			t.Fatal(err)
		}
		notADir := []byte("not a directory\n")
		if err := os.WriteFile(fx.StateDir, notADir, 0o600); err != nil {
			t.Fatal(err)
		}

		before := fx.SnapshotUntouched(t)
		res := fx.RunInstall(t)
		if res.ExitCode == 0 {
			t.Fatalf("make install exit 0 after a failing visibility step\nstdout:\n%s\nstderr:\n%s", res.Stdout, res.Stderr)
		}
		for _, want := range []string{installVisibilityHelperError, installVisibilityAborted + fx.InstallPath()} {
			if !strings.Contains(res.Stderr, want) {
				t.Errorf("stderr lacks the helper's error and the abort naming the replaced binary, %q:\n%s", want, res.Stderr)
			}
		}
		if strings.Contains(res.Stdout, installRestartedNothing) {
			t.Errorf("install went on after the failing step:\n%s", res.Stdout)
		}
		if diffs := before.Diff(fx.SnapshotUntouched(t)); len(diffs) > 0 {
			t.Errorf("install changed the state dir or files it must not touch:\n  %s", strings.Join(diffs, "\n  "))
		}
		if got := installMustRead(t, fx.StateDir); !bytes.Equal(got, notADir) {
			t.Errorf("the file at the state dir path changed")
		}
	})
}
