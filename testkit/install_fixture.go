package testkit

// Install fixture: a throwaway git checkout in a chosen state and
// a hermetic way to run the repo's real `make install` against it.
//
// Scope. This file owns the shared helpers the install acceptance tests
// (test/acceptance/install_test.go, install_refusal_test.go) use:
//
//   - InstallFixture / NewInstallFixture: a test-owned checkout holding the
//     repo's real Makefile and supervisor deploy assets (deploy/: the
//     respawn loop, the start command, the autostart entry template and
//     the supervisor.yaml template; each copied from the module root at
//     run time, never a copy kept in source) and a minimal,
//     dependency-free stand-in main package at ./cmd/recall, committed on
//     `main` with a placeholder identity. One call produces each
//     InstallState.
//   - RunInstall / RunInstallDefaultDirs: run `make install` with an
//     environment built from scratch (see installEnv) and return the exit
//     status, stdout and stderr.
//   - Supervisor assets: the installed paths (InstalledLoopPath and its
//     siblings), the checkout's asset bytes (DeployAsset), the autostart
//     entry install must write for a bin directory
//     (ExpectedAutostartEntry), and CommitDeployAsset to change an asset
//     on main between installs.
//   - ReadBuildInfo: the documented read-back (`go version -m`), parsed
//     into vcs.revision and vcs.modified.
//   - SnapshotDir / DirSnapshot.Diff: a recursive listing with content
//     hashes and file inodes, used to prove "nothing changed" and "nothing
//     left behind". SnapshotUntouched bundles the snapshots of every
//     fixture directory an install must not write (checkout, TMPDIR, HOME,
//     autostart and state directories and the config home, the last two
//     less the paths install owns there); SnapshotRefusalUntouched is the
//     stricter variant for refused runs (.git/index and the install-owned
//     paths included).
//   - PlaceOldBinary: a known prior executable at the install path.
//   - Release tags: InstallFixture.Tag creates InstallTag
//     values, annotated or lightweight, at HEAD or another revision, and
//     an annotated one optionally stored under a ref name other than the
//     name its tag object records, or tagging another tag object as is (a
//     tag of a tag). InstallReleaseTag and InstallRCTag are accepted names;
//     TagCommit resolves a tag to its commit.
//   - The visibility step: InstallStateDirSeed values put a
//     state directory into one state each (SeedInstallStateDir, or
//     InstallFixture.SeedStateDir for the fixture's StateDir): absent,
//     empty, connectors.yaml with no instance, with an instance (enabled
//     or disabled) or invalid, a database at the latest schema with the
//     latch unset or set, one whose schema predates the latch (version 8,
//     or 237ea59's version 6, each built by applying the store's own
//     migration files up to that version, never a committed binary
//     database), a corrupt or unreadable database, instance data with no
//     connectors.yaml, and an operator-edited visibility.yaml.
//     SnapshotInstallStateDir is the "state directory unchanged" snapshot
//     around a classification. UseRecallHelper points the visibility
//     step's helper binary (RECALL_INSTALL_HELPER_BIN) at the
//     testkit-built recall; without it the step runs the installed
//     stand-in, which does nothing.
//
// Later work extends this fixture rather than adding a parallel one. Add
// new InstallState and InstallStateDirSeed values and helpers here.
//
// Why a stand-in main package and not recall's sources: the Makefile's
// mechanics are what is under test. Building the full sources in every
// fixture would recompile recall's packages into the shared Go build cache
// (which is never swept) on a disk-constrained host. The stand-in compiles
// against the standard library only, offline.
//
// Hermeticity:
//
//   - Every directory lives under t.TempDir() (no `recall-` name prefix):
//     the checkout, HOME, TMPDIR, the config home and the install,
//     autostart and state directories. HOME is always test-owned, so even
//     RunInstallDefaultDirs can never resolve the real ~/.local/bin,
//     autostart, config or state directory; RunInstall also points
//     XDG_CONFIG_HOME at the test-owned config home, where install creates
//     supervisor.yaml.
//   - Fixture git calls go through GitRunner; the install runner's
//     environment goes through HermeticGitEnv, so the Makefile's git calls
//     and `go build`'s own VCS-stamping git calls read no global or system
//     config and run no hooks.
//   - GOCACHE, GOMODCACHE and GOPATH are pinned to the values `go env`
//     reports for the test process (before HOME is swapped in the child),
//     so builds reuse the existing caches and never create a fresh one
//     under the throwaway HOME. The proxy is off, the toolchain local, the
//     workspace off, and GOFLAGS empty.
//   - A missing git, make, go or sleep fails the test; nothing here skips.
//   - nvidia-smi: the binary install builds is the stand-in main package,
//     which does nothing, so an installed loop or autostart entry that
//     runs it never reaches a device listing. A test that runs a real
//     supervisor under an installed loop script passes the harness's hook
//     binary (RespawnLoopKit.StartLoopScript), whose device listing is
//     the linked-in nvidia-smi stand-in (supervisor_fakes.go).

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// InstallBinaryName is the file name `make install` writes in the install
// directory.
const InstallBinaryName = "recall"

// Fixture checkout layout. The tracked text files each carry one role so
// working-tree states can be combined without touching the same path.
const (
	installFixtureStagedFile    = "tracked-staged.txt"
	installFixtureUnstagedFile  = "tracked-unstaged.txt"
	installFixtureDeletedFile   = "tracked-deleted.txt"
	installFixtureAddedFile     = "added.txt"
	installFixtureUntrackedFile = "untracked.txt"
	installFixtureIgnoredFile   = "scratch.ignored"
	installFixtureBranchFile    = "branch-only.txt"
	installFixtureOtherBranch   = "install-fixture-other"
	installFixtureRenamedMain   = "install-fixture-trunk"
	installFixtureMainGo        = "cmd/recall/main.go"
	installFixtureGitIndex      = ".git/index"
	installFixtureDeployDir     = "deploy"

	// InstallFixtureForeignAutostartEntry and InstallFixtureForeignConfig
	// are another program's files the fixture places in the autostart
	// directory and the config home: install must leave them
	// byte-identical.
	InstallFixtureForeignAutostartEntry = "another-program.desktop"
	InstallFixtureForeignConfig         = "another-program/settings.conf"
	installFixtureForeignAutostart      = "[Desktop Entry]\nType=Application\nName=another program\nExec=another-program\n"
	installFixtureForeignConfigContent  = "another program's setting\n"

	installFixtureGoMod = "module example.invalid/installfixture\n\ngo 1.22\n"
	installFixtureMain  = "// Stand-in for recall's main package (install fixture).\npackage main\n\nfunc main() {}\n"
	// installFixtureBroken fails to type-check: the undefined call is a
	// compile error, so `go build` fails after the gate passes.
	installFixtureBroken = "// Stand-in that does not compile (install fixture).\npackage main\n\nfunc main() { undefinedInstallFixtureSymbol() }\n"
	installFixtureIgnore = "*.ignored\n"

	installRunTimeout = 5 * time.Minute
)

// InstallState is one checkout state an InstallFixture can be put in.
type InstallState int

const (
	// InstallClean: HEAD on main, no changes.
	InstallClean InstallState = iota
	// InstallStagedModification: a tracked file modified and staged.
	InstallStagedModification
	// InstallUnstagedModification: a tracked file modified, not staged.
	InstallUnstagedModification
	// InstallStagedAddition: a new file added to the index.
	InstallStagedAddition
	// InstallDeletedTracked: a tracked file deleted from the work tree.
	InstallDeletedTracked
	// InstallUntrackedOnly: one untracked, non-ignored file.
	InstallUntrackedOnly
	// InstallGitignoredOnly: one file matched by the committed .gitignore.
	InstallGitignoredOnly
	// InstallOtherBranchDifferentCommit: HEAD on another branch whose
	// commit is not main's.
	InstallOtherBranchDifferentCommit
	// InstallDetachedDifferentCommit: HEAD detached at a commit that is
	// not main's.
	InstallDetachedDifferentCommit
	// InstallOtherBranchMainCommit: HEAD on another branch at main's
	// commit.
	InstallOtherBranchMainCommit
	// InstallDetachedMainCommit: HEAD detached at main's commit.
	InstallDetachedMainCommit
	// InstallNoMainBranch: the main branch renamed away; no local main.
	InstallNoMainBranch
	// InstallMainFailsToBuild: main (and HEAD) at a new, clean commit whose
	// main package does not compile.
	InstallMainFailsToBuild
	// InstallDeployAssetMissing: main (and HEAD) at a new, clean commit
	// that deletes deploy/recall-supervise-start (InstallMissingDeployAsset).
	InstallDeployAssetMissing
)

// InstallMissingDeployAsset is the deploy asset InstallDeployAssetMissing
// deletes.
const InstallMissingDeployAsset = deploy.StartCommandFile

// installDeployAssets are the deploy/ files the fixture copies from the
// module root and commits, each with its mode.
var installDeployAssets = []struct {
	name string
	perm os.FileMode
}{
	{deploy.RespawnLoopFile, 0o755},
	{deploy.StartCommandFile, 0o755},
	{deploy.AutostartEntryFile, 0o644},
	{deploy.SupervisorConfigTemplateFile, 0o644},
	{deploy.ServiceUnitFile, 0o644},
}

var installStateNames = map[InstallState]string{
	InstallClean:                      "clean",
	InstallStagedModification:         "staged tracked modification",
	InstallUnstagedModification:       "unstaged tracked modification",
	InstallStagedAddition:             "newly added staged file",
	InstallDeletedTracked:             "deleted tracked file",
	InstallUntrackedOnly:              "untracked file only",
	InstallGitignoredOnly:             "gitignored file only",
	InstallOtherBranchDifferentCommit: "HEAD on another branch at a different commit",
	InstallDetachedDifferentCommit:    "HEAD detached at a different commit",
	InstallOtherBranchMainCommit:      "HEAD on another branch at main's commit",
	InstallDetachedMainCommit:         "HEAD detached at main's commit",
	InstallNoMainBranch:               "no main branch",
	InstallMainFailsToBuild:           "main's commit fails to build",
	InstallDeployAssetMissing:         "deploy asset missing",
}

// String names the state for subtest and failure messages.
func (s InstallState) String() string {
	if n, ok := installStateNames[s]; ok {
		return n
	}
	return fmt.Sprintf("InstallState(%d)", int(s))
}

// InstallFixture is a test-owned checkout plus the test-owned directories
// `make install` is pointed at. All paths are absolute and removed by
// t.TempDir's cleanup.
type InstallFixture struct {
	// Root is the checkout `make install` runs in.
	Root string
	// Home and TmpDir are the HOME and TMPDIR given to the install run.
	// TmpDir starts empty; Home holds only Go's telemetry mode file, set to
	// off.
	Home   string
	TmpDir string
	// BinDir, AutostartDir and StateDir are the directory overrides
	// RunInstall passes. BinDir and StateDir do not exist until something
	// creates them; AutostartDir exists holding only another program's
	// entry (InstallFixtureForeignAutostartEntry).
	BinDir       string
	AutostartDir string
	StateDir     string
	// ConfigHome is the XDG_CONFIG_HOME RunInstall passes; install
	// creates supervisor.yaml under it. It exists holding only another
	// program's file (InstallFixtureForeignConfig) and Go's telemetry
	// mode file (off). UseConfigHome points it at another test-owned
	// config home; a refusal case may set it to a bad value directly.
	ConfigHome string
	// HelperBin is the RECALL_INSTALL_HELPER_BIN both runners pass when
	// non-empty. Empty passes none, so the visibility step runs the
	// Makefile's default, the binary just installed: here the stand-in,
	// which does nothing. UseRecallHelper sets it to the testkit-built
	// recall; a refusal case may set it to a bad value directly.
	HelperBin string
	// Private subprocess overrides for fault injection and toolchain probes.
	toolShimDir  string
	goToolchain  string
	gitCommonDir string
}

// UseLinkedWorktree moves the fixture to a clean detached linked worktree
// at its current HEAD. The primary checkout and all Git metadata remain
// under the fixture's temporary directory.
func (f *InstallFixture) UseLinkedWorktree(t testing.TB) {
	t.Helper()
	root := filepath.Join(filepath.Dir(f.Root), "linked-checkout")
	f.git(t, "worktree", "add", "--quiet", "--detach", root, "HEAD")
	f.Root = root
	f.gitCommonDir = strings.TrimSpace(f.git(t, "rev-parse", "--path-format=absolute", "--git-common-dir"))
	info, err := os.Lstat(filepath.Join(root, ".git"))
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("install fixture: linked checkout must have a .git file: %v", err)
	}
	if status := f.git(t, "status", "--porcelain=v1", "--untracked-files=all"); status != "" {
		t.Fatalf("install fixture: linked checkout is dirty: %s", status)
	}
}

// OverrideBuildInfo replaces only make's `go version -m` output. Builds
// still use real Go; the shim is private to this fixture's subprocesses.
func (f *InstallFixture) OverrideBuildInfo(t testing.TB, output string) {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" +
		"if [ \"$1\" = version ] && [ \"$2\" = -m ]; then\n" +
		"  printf '%s' " + shellQuote(output) + "\n  exit 0\nfi\n" +
		"exec " + shellQuote(goBin) + " \"$@\"\n"
	f.overrideInstallTool(t, "go", script)
}

func (f *InstallFixture) overrideInstallTool(t testing.TB, name, script string) {
	t.Helper()
	if f.toolShimDir == "" {
		f.toolShimDir = t.TempDir()
	}
	if err := WriteExecutable(filepath.Join(f.toolShimDir, name), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
}

// ProbeGoToolchain reports a synthetic GOVERSION and logs every Go call.
// It supplies GOTOOLCHAIN=auto; the shim refuses non-local selections before
// reaching real Go, even when testing a removed or broken installer guard.
func (f *InstallFixture) ProbeGoToolchain(t testing.TB, version string) string {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(t.TempDir(), "go-calls")
	f.goToolchain = "auto"
	f.overrideInstallTool(t, "go", "#!/bin/sh\n"+
		"printf '%s %s\\n' \"$GOTOOLCHAIN\" \"$*\" >> "+shellQuote(log)+"\n"+
		"[ \"$GOTOOLCHAIN\" = local ] || exit 97\n"+
		"if [ \"$1\" = env ] && [ \"$2\" = GOVERSION ]; then\n"+
		"  printf '%s\\n' "+shellQuote(version)+"\n  exit 0\nfi\n"+
		"exec "+shellQuote(goBin)+" \"$@\"\n")
	return log
}

// FailSourceCopy injects a copy failure after real cp has populated its
// destination, exercising cleanup of both the source copy and binary temp.
func (f *InstallFixture) FailSourceCopy(t testing.TB) {
	t.Helper()
	cpBin, err := exec.LookPath("cp")
	if err != nil {
		t.Fatal(err)
	}
	f.overrideInstallTool(t, "cp", "#!/bin/sh\n"+
		shellQuote(cpBin)+" \"$@\" || exit $?\n"+
		"echo 'install fixture: injected copy failure' >&2\nexit 98\n")
}

// UseRecallHelper sets HelperBin to the recall binary testkit builds
// (EnsureRecallBinary), so the install's visibility step runs the real
// `recall install visibility-config` against the fixture's state
// directory.
func (f *InstallFixture) UseRecallHelper(tb testing.TB) {
	tb.Helper()
	bin, err := EnsureRecallBinary()
	if err != nil {
		tb.Fatalf("install fixture: build recall for the visibility step: %v", err)
	}
	f.HelperBin = bin
}

// SeedStateDir puts StateDir into the given states (SeedInstallStateDir).
func (f *InstallFixture) SeedStateDir(tb testing.TB, seeds ...InstallStateDirSeed) {
	tb.Helper()
	SeedInstallStateDir(tb, f.StateDir, seeds...)
}

// turnOffGoTelemetry writes the file `go telemetry off` writes under
// configHome (Go's os.UserConfigDir). Otherwise every go command the
// install runs would create counter files under configHome/go, and the
// directory could not be snapshot-compared.
func turnOffGoTelemetry(t testing.TB, configHome string) {
	t.Helper()
	telemetry := filepath.Join(configHome, "go", "telemetry")
	if err := os.MkdirAll(telemetry, 0o755); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(telemetry, "mode"), []byte("off"), 0o644); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
}

// UseConfigHome points ConfigHome (RunInstall's XDG_CONFIG_HOME) at
// another test-owned directory, such as a WriteSupervisorConfig fixture's
// config home, and turns Go telemetry off there.
func (f *InstallFixture) UseConfigHome(t testing.TB, dir string) {
	t.Helper()
	turnOffGoTelemetry(t, dir)
	f.ConfigHome = dir
}

// NewInstallFixture creates a clean fixture checkout committed on main,
// then applies states (see Apply). With no states the checkout is clean.
func NewInstallFixture(t testing.TB, states ...InstallState) *InstallFixture {
	t.Helper()
	for _, tool := range []string{"git", "make", "go", "sleep"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("install fixture needs %s on PATH: %v", tool, err)
		}
	}
	makefile, err := installRepoMakefile()
	if err != nil {
		t.Fatalf("install fixture: %v", err)
	}

	base := t.TempDir()
	f := &InstallFixture{
		Root:         filepath.Join(base, "checkout"),
		Home:         filepath.Join(base, "home"),
		TmpDir:       filepath.Join(base, "tmp"),
		BinDir:       filepath.Join(base, "dirs", "bin"),
		AutostartDir: filepath.Join(base, "dirs", "autostart"),
		StateDir:     filepath.Join(base, "dirs", "state"),
		ConfigHome:   filepath.Join(base, "dirs", "config-home"),
	}
	for _, d := range []string{f.Root, f.Home, f.TmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("install fixture: %v", err)
		}
	}
	for path, content := range map[string]string{
		filepath.Join(f.AutostartDir, InstallFixtureForeignAutostartEntry): installFixtureForeignAutostart,
		filepath.Join(f.ConfigHome, InstallFixtureForeignConfig):           installFixtureForeignConfigContent,
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("install fixture: %v", err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("install fixture: %v", err)
		}
	}
	// Turn Go telemetry off for the throwaway HOME's default config home
	// and for ConfigHome (RunInstall's XDG_CONFIG_HOME, which Go then
	// reads instead).
	turnOffGoTelemetry(t, filepath.Join(f.Home, ".config"))
	turnOffGoTelemetry(t, f.ConfigHome)

	files := map[string]string{
		"Makefile":                 makefile,
		"go.mod":                   installFixtureGoMod,
		installFixtureMainGo:       installFixtureMain,
		".gitignore":               installFixtureIgnore,
		installFixtureStagedFile:   "staged role\n",
		installFixtureUnstagedFile: "unstaged role\n",
		installFixtureDeletedFile:  "deleted role\n",
	}
	for name, content := range files {
		f.writeFile(t, name, content)
	}
	for _, a := range installDeployAssets {
		content, err := installRepoFile(filepath.Join(installFixtureDeployDir, a.name))
		if err != nil {
			t.Fatalf("install fixture: %v", err)
		}
		f.writeFileMode(t, filepath.Join(installFixtureDeployDir, a.name), content, a.perm)
	}
	f.git(t, "init", "--quiet", "--initial-branch=main")
	f.git(t, "add", "--all")
	f.commit(t, "install fixture: initial commit")
	f.Apply(t, states...)
	return f
}

// Apply puts the checkout into every given state. HEAD-moving states
// (other branch, detached, no main) are mutually exclusive; working-tree
// states (staged, unstaged, added, deleted, untracked, gitignored) combine
// with each other and with one HEAD-moving state. Apply then checks
// `git status --porcelain` and HEAD against what the states promise and
// fails the test on any mismatch, so a state is never silently wrong.
func (f *InstallFixture) Apply(t testing.TB, states ...InstallState) {
	t.Helper()
	has := map[InstallState]bool{}
	for _, s := range states {
		if _, ok := installStateNames[s]; !ok {
			t.Fatalf("install fixture: unknown state %v", s)
		}
		has[s] = true
	}
	headMoving := 0
	for _, s := range []InstallState{InstallOtherBranchDifferentCommit, InstallDetachedDifferentCommit,
		InstallOtherBranchMainCommit, InstallDetachedMainCommit, InstallNoMainBranch} {
		if has[s] {
			headMoving++
		}
	}
	if headMoving > 1 {
		t.Fatalf("install fixture: at most one HEAD-moving state may be applied, got %v", states)
	}

	// Commits first (they need a clean index), then HEAD, then the work tree.
	if has[InstallMainFailsToBuild] {
		f.writeFile(t, installFixtureMainGo, installFixtureBroken)
		f.git(t, "add", "--", installFixtureMainGo)
		f.commit(t, "install fixture: main package that does not compile")
	}
	if has[InstallDeployAssetMissing] {
		f.git(t, "rm", "--quiet", "--", filepath.Join(installFixtureDeployDir, InstallMissingDeployAsset))
		f.commit(t, "install fixture: delete a deploy asset")
	}
	main := f.MainCommit(t)
	wantDetached := false
	wantBranch := "refs/heads/main"
	switch {
	case has[InstallOtherBranchDifferentCommit]:
		f.git(t, "checkout", "--quiet", "-b", installFixtureOtherBranch)
		f.commitNewFile(t)
		wantBranch = "refs/heads/" + installFixtureOtherBranch
	case has[InstallDetachedDifferentCommit]:
		f.git(t, "checkout", "--quiet", "--detach")
		f.commitNewFile(t)
		wantDetached = true
	case has[InstallOtherBranchMainCommit]:
		f.git(t, "checkout", "--quiet", "-b", installFixtureOtherBranch)
		wantBranch = "refs/heads/" + installFixtureOtherBranch
	case has[InstallDetachedMainCommit]:
		f.git(t, "checkout", "--quiet", "--detach", "main")
		wantDetached = true
	case has[InstallNoMainBranch]:
		f.git(t, "branch", "-m", "main", installFixtureRenamedMain)
		wantBranch = "refs/heads/" + installFixtureRenamedMain
	}

	var wantStatus []string
	if has[InstallStagedModification] {
		f.writeFile(t, installFixtureStagedFile, "staged role, changed\n")
		f.git(t, "add", "--", installFixtureStagedFile)
		wantStatus = append(wantStatus, "M  "+installFixtureStagedFile)
	}
	if has[InstallUnstagedModification] {
		f.writeFile(t, installFixtureUnstagedFile, "unstaged role, changed\n")
		wantStatus = append(wantStatus, " M "+installFixtureUnstagedFile)
	}
	if has[InstallStagedAddition] {
		f.writeFile(t, installFixtureAddedFile, "added role\n")
		f.git(t, "add", "--", installFixtureAddedFile)
		wantStatus = append(wantStatus, "A  "+installFixtureAddedFile)
	}
	if has[InstallDeletedTracked] {
		if err := os.Remove(filepath.Join(f.Root, installFixtureDeletedFile)); err != nil {
			t.Fatalf("install fixture: %v", err)
		}
		wantStatus = append(wantStatus, " D "+installFixtureDeletedFile)
	}
	if has[InstallUntrackedOnly] {
		f.writeFile(t, installFixtureUntrackedFile, "untracked role\n")
		wantStatus = append(wantStatus, "?? "+installFixtureUntrackedFile)
	}
	if has[InstallGitignoredOnly] {
		f.writeFile(t, installFixtureIgnoredFile, "ignored role\n")
		f.git(t, "check-ignore", "--quiet", "--", installFixtureIgnoredFile)
	}

	// Verify the promised state.
	var gotStatus []string
	for _, line := range strings.Split(f.git(t, "status", "--porcelain=v1", "--untracked-files=normal"), "\n") {
		if line != "" {
			gotStatus = append(gotStatus, line)
		}
	}
	sort.Strings(gotStatus)
	sort.Strings(wantStatus)
	if strings.Join(gotStatus, "\n") != strings.Join(wantStatus, "\n") {
		t.Fatalf("install fixture: states %v: git status --porcelain = %q, want %q", states, gotStatus, wantStatus)
	}
	head := strings.TrimSpace(f.git(t, "rev-parse", "--verify", "HEAD^{commit}"))
	switch {
	case has[InstallOtherBranchDifferentCommit] || has[InstallDetachedDifferentCommit]:
		if head == main {
			t.Fatalf("install fixture: states %v: HEAD is main's commit %s", states, main)
		}
	case has[InstallNoMainBranch]:
		if out, err := (GitRunner{}).Run(f.Root, "rev-parse", "--verify", "--quiet", "refs/heads/main"); err == nil {
			t.Fatalf("install fixture: states %v: main still resolves to %s", states, strings.TrimSpace(string(out)))
		}
	default:
		if head != main {
			t.Fatalf("install fixture: states %v: HEAD %s is not main %s", states, head, main)
		}
	}
	symref, err := (GitRunner{}).Run(f.Root, "symbolic-ref", "--quiet", "HEAD")
	if wantDetached {
		if err == nil {
			t.Fatalf("install fixture: states %v: HEAD is %s, want detached", states, strings.TrimSpace(string(symref)))
		}
	} else if got := strings.TrimSpace(string(symref)); err != nil || got != wantBranch {
		t.Fatalf("install fixture: states %v: HEAD symbolic ref = %q (%v), want %q", states, got, err, wantBranch)
	}
}

// MainCommit returns the commit the local main branch resolves to now
// (`git rev-parse main`). It fails the test when main does not exist.
func (f *InstallFixture) MainCommit(t testing.TB) string {
	t.Helper()
	return strings.TrimSpace(f.git(t, "rev-parse", "--verify", "refs/heads/main^{commit}"))
}

// InstallReleaseTag is a release tag name `make install` accepts when an
// annotated tag of that name points at HEAD's commit: strictly
// vMAJOR.MINOR.PATCH.
const InstallReleaseTag = "v0.1.1"

// InstallRCTag sorts before InstallReleaseTag to exercise final-tag precedence.
const InstallRCTag = "v0.1.0-rc.1"

// InstallTag is one tag InstallFixture.Tag creates.
type InstallTag struct {
	// Name is the tag's name: the name an annotated tag's object records
	// and, unless Ref is set, the ref refs/tags/<Name>.
	Name string
	// Annotated creates a tag object (`git tag --annotate`); false creates
	// a lightweight tag, a ref straight to the commit.
	Annotated bool
	// Ref, when set, stores an annotated tag under refs/tags/<Ref> instead
	// of refs/tags/<Name>, so the ref's name and the name the tag object
	// records differ.
	Ref string
	// Target is the revision tagged; empty means HEAD. It is peeled to the
	// commit it resolves to unless AsIs is set.
	Target string
	// AsIs tags Target's own object instead of its commit, so an annotated
	// tag whose Target names another tag (e.g. "refs/tags/inner") is a tag
	// of that tag object: its header says type tag, and only peeling
	// through both reaches the commit. It applies to an annotated tag only.
	AsIs bool
}

// Tag creates each tag and checks it: its ref resolves to the target's
// commit, through a tag object whose header records the tagged object
// (the target's commit, or with AsIs the target's own object), that
// object's type and Name for an annotated tag, and directly for a
// lightweight one. Tagging writes only under .git, so it leaves every
// InstallState Apply verified true; apply tags after the states.
func (f *InstallFixture) Tag(t testing.TB, tags ...InstallTag) {
	t.Helper()
	for _, tag := range tags {
		if (tag.Ref != "" || tag.AsIs) && !tag.Annotated {
			t.Fatalf("install fixture: tag %+v: Ref and AsIs apply to an annotated tag only", tag)
		}
		target := tag.Target
		if target == "" {
			target = "HEAD"
		}
		commit := strings.TrimSpace(f.git(t, "rev-parse", "--verify", target+"^{commit}"))
		object := commit
		if tag.AsIs {
			object = strings.TrimSpace(f.git(t, "rev-parse", "--verify", target))
		}
		objectType := strings.TrimSpace(f.git(t, "cat-file", "-t", object))
		ref := "refs/tags/" + tag.Name
		wantType := "commit"
		if tag.Annotated {
			wantType = "tag"
			f.git(t,
				"-c", "user.name=Install Fixture",
				"-c", "user.email=install-fixture@example.invalid",
				"-c", "tag.gpgSign=false",
				"-c", "advice.nestedTag=false",
				"tag", "--annotate", "--message", "install fixture: "+tag.Name, tag.Name, object)
		} else {
			f.git(t, "tag", tag.Name, commit)
		}
		if tag.Ref != "" {
			tagObject := strings.TrimSpace(f.git(t, "rev-parse", "--verify", ref))
			f.git(t, "update-ref", "refs/tags/"+tag.Ref, tagObject)
			f.git(t, "update-ref", "-d", ref)
			ref = "refs/tags/" + tag.Ref
		}
		gotType := strings.TrimSpace(f.git(t, "cat-file", "-t", ref))
		gotCommit := strings.TrimSpace(f.git(t, "rev-parse", "--verify", ref+"^{commit}"))
		if gotType != wantType || gotCommit != commit {
			t.Fatalf("install fixture: tag %+v: %s is a %s at %s, want a %s at %s", tag, ref, gotType, gotCommit, wantType, commit)
		}
		if !tag.Annotated {
			continue
		}
		header := "object " + object + "\ntype " + objectType + "\ntag " + tag.Name + "\n"
		if got := f.git(t, "cat-file", "tag", ref); !strings.HasPrefix(got, header) {
			t.Fatalf("install fixture: tag %+v: the tag object at %s is\n%s\nwant it to begin\n%s", tag, ref, got, header)
		}
	}
}

// TagCommit returns the commit refs/tags/<name> resolves to. It fails the
// test when the tag does not exist.
func (f *InstallFixture) TagCommit(t testing.TB, name string) string {
	t.Helper()
	return strings.TrimSpace(f.git(t, "rev-parse", "--verify", "refs/tags/"+name+"^{commit}"))
}

// InstallPath is the binary path RunInstall targets.
func (f *InstallFixture) InstallPath() string {
	return filepath.Join(f.BinDir, InstallBinaryName)
}

// DefaultBinDir, DefaultAutostartDir, DefaultConfigPath and
// DefaultStateDir are where the Makefile's defaults resolve under the
// fixture's HOME (RunInstallDefaultDirs sets no XDG_* or RECALL_STATE_DIR
// variable).
func (f *InstallFixture) DefaultBinDir() string {
	return filepath.Join(f.Home, ".local", "bin")
}

// DefaultAutostartDir: see DefaultBinDir.
func (f *InstallFixture) DefaultAutostartDir() string {
	return filepath.Join(f.Home, ".config", "autostart")
}

// DefaultStateDir: see DefaultBinDir.
func (f *InstallFixture) DefaultStateDir() string {
	return filepath.Join(f.Home, ".local", "share", "recall")
}

// DefaultConfigPath: see DefaultBinDir.
func (f *InstallFixture) DefaultConfigPath() string {
	return config.SupervisorConfigPathIn(filepath.Join(f.Home, ".config"))
}

// InstalledLoopPath and InstalledStartPath are where install puts the
// respawn loop and the start command in binDir.
func InstalledLoopPath(binDir string) string {
	return filepath.Join(binDir, deploy.RespawnLoopFile)
}

// InstalledStartPath: see InstalledLoopPath.
func InstalledStartPath(binDir string) string {
	return filepath.Join(binDir, deploy.StartCommandFile)
}

// InstalledAutostartEntryPath is where install puts recall's autostart
// entry in autostartDir.
func InstalledAutostartEntryPath(autostartDir string) string {
	return filepath.Join(autostartDir, deploy.AutostartEntryFile)
}

// ConfigPath is supervisor.yaml under ConfigHome, where RunInstall
// creates it.
func (f *InstallFixture) ConfigPath() string {
	return config.SupervisorConfigPathIn(f.ConfigHome)
}

// DeployAsset returns the bytes of deploy/<name> in the checkout's work
// tree: what install copies.
func (f *InstallFixture) DeployAsset(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(f.Root, installFixtureDeployDir, name))
	if err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	return b
}

// ExpectedAutostartEntry returns the autostart entry install must write
// for binDir: the checkout's template with every
// deploy.AutostartBinDirPlaceholder replaced by binDir.
func (f *InstallFixture) ExpectedAutostartEntry(t testing.TB, binDir string) []byte {
	t.Helper()
	return bytes.ReplaceAll(f.DeployAsset(t, deploy.AutostartEntryFile), []byte(deploy.AutostartBinDirPlaceholder), []byte(binDir))
}

// CommitDeployAsset replaces deploy/<name> with content and commits it on
// the current branch (HEAD must be on main for install to accept it).
func (f *InstallFixture) CommitDeployAsset(t testing.TB, name string, content []byte) {
	t.Helper()
	rel := filepath.Join(installFixtureDeployDir, name)
	perm := os.FileMode(0o644)
	if info, err := os.Stat(filepath.Join(f.Root, rel)); err == nil {
		perm = info.Mode().Perm()
	}
	f.writeFileMode(t, rel, string(content), perm)
	f.git(t, "add", "--", rel)
	f.commit(t, "install fixture: change "+rel)
}

// SnapshotCheckout snapshots the fixture checkout. It skips .git/index
// only: `go build`'s VCS stamping runs a plain `git status`, which may
// rewrite the index to refresh cached stat data. That is git bookkeeping,
// not build scratch; every other path, .git included, must be unchanged.
func (f *InstallFixture) SnapshotCheckout(t testing.TB) DirSnapshot {
	t.Helper()
	return SnapshotDir(t, f.Root, installFixtureGitIndex)
}

// InstallUntouched snapshots every fixture directory `make install` must
// leave as it was in the override mode (RunInstall): the checkout (see
// SnapshotCheckout), linked worktree Git metadata, TMPDIR, HOME, the state
// directory, and the autostart directory and config home less the paths
// install owns there (recall's
// autostart entry; the config home's recall/ directory holding
// supervisor.yaml), so every other file in them must stay byte-identical.
// The install directory is not included.
type InstallUntouched struct {
	Checkout, TmpDir, Home, Autostart, ConfigHome, State, GitMetadata DirSnapshot
}

// SnapshotUntouched takes an InstallUntouched snapshot.
func (f *InstallFixture) SnapshotUntouched(t testing.TB) InstallUntouched {
	t.Helper()
	u := InstallUntouched{
		Checkout:   f.SnapshotCheckout(t),
		TmpDir:     SnapshotDir(t, f.TmpDir),
		Home:       SnapshotDir(t, f.Home),
		Autostart:  SnapshotDir(t, f.AutostartDir, deploy.AutostartEntryFile),
		ConfigHome: SnapshotDir(t, f.ConfigHome, config.ConfigDirName, "systemd/user/"+deploy.ServiceUnitFile, "systemd/user/default.target.wants/"+deploy.ServiceUnitFile),
		State:      SnapshotDir(t, f.StateDir),
	}
	// These directory entries may be created by install. Keep every foreign
	// file and subtree under them in the snapshot.
	for _, dir := range []string{"systemd", "systemd/user", "systemd/user/default.target.wants"} {
		if entry, ok := u.ConfigHome.Entries[dir]; ok && entry.Mode.IsDir() {
			delete(u.ConfigHome.Entries, dir)
		}
	}
	if f.gitCommonDir != "" {
		// Includes the linked worktree index and the primary checkout's
		// metadata: installs must never refresh either through the copy.
		u.GitMetadata = SnapshotDir(t, f.gitCommonDir)
	}
	return u
}

// SnapshotRefusalUntouched is SnapshotUntouched for runs the gate refuses:
// every directory is snapshotted in full, the checkout's .git/index and
// the install-owned paths in the autostart directory and config home
// included. A refusal runs no `go build`, and the gate's only `git
// status` runs with --no-optional-locks, so not even git's index refresh
// may write there.
func (f *InstallFixture) SnapshotRefusalUntouched(t testing.TB) InstallUntouched {
	t.Helper()
	u := f.SnapshotUntouched(t)
	u.Checkout = SnapshotDir(t, f.Root)
	u.Autostart = SnapshotDir(t, f.AutostartDir)
	u.ConfigHome = SnapshotDir(t, f.ConfigHome)
	return u
}

// Diff lists every difference from u to after, each line prefixed with the
// directory's role. Empty means nothing changed.
func (u InstallUntouched) Diff(after InstallUntouched) []string {
	var diffs []string
	for _, d := range []struct {
		role          string
		before, after DirSnapshot
	}{
		{"checkout", u.Checkout, after.Checkout},
		{"Git metadata", u.GitMetadata, after.GitMetadata},
		{"TMPDIR", u.TmpDir, after.TmpDir},
		{"HOME", u.Home, after.Home},
		{"autostart dir", u.Autostart, after.Autostart},
		{"config home", u.ConfigHome, after.ConfigHome},
		{"state dir", u.State, after.State},
	} {
		for _, line := range d.before.Diff(d.after) {
			diffs = append(diffs, d.role+": "+line)
		}
	}
	return diffs
}

// PlaceOldBinary writes a known prior executable at dir/recall (creating
// dir) and returns its bytes. The content is a copy of the system `sleep`
// executable: a real ELF binary, so running it maps the file and an
// in-place write over it fails with ETXTBSY, and `<path> <seconds>` keeps a
// process running across an install. It carries no Go build info. It is
// written with WriteExecutable, so the caller can run it at once.
func (f *InstallFixture) PlaceOldBinary(t testing.TB, dir string) []byte {
	t.Helper()
	sleepBin, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	content, err := os.ReadFile(sleepBin)
	if err != nil {
		t.Fatalf("install fixture: read %s: %v", sleepBin, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	if err := WriteExecutable(filepath.Join(dir, InstallBinaryName), content, 0o755); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	return content
}

// ---------------------------------------------------------------------
// State-directory states for the visibility step
// ---------------------------------------------------------------------

// InstallStateDirSeed is one state of a state directory as `make
// install`'s visibility step finds it. Each comes from one
// SeedInstallStateDir call; states from different groups combine (see
// SeedInstallStateDir).
type InstallStateDirSeed int

const (
	// InstallSeedAbsent: the state directory does not exist. It
	// combines with no other state.
	InstallSeedAbsent InstallStateDirSeed = iota
	// InstallSeedEmpty: the state directory exists and holds nothing:
	// no database and no config file.
	InstallSeedEmpty

	// connectors.yaml group (no database unless a database state is
	// added).

	// InstallSeedConnectorsNoInstance: a valid connectors.yaml with no
	// instance (ConnectorsEmpty).
	InstallSeedConnectorsNoInstance
	// InstallSeedConnectorsInstance: one enabled instance
	// (ConnectorsSingle).
	InstallSeedConnectorsInstance
	// InstallSeedConnectorsDisabledInstance: one disabled instance
	// (ConnectorsSingleDisabled).
	InstallSeedConnectorsDisabledInstance
	// InstallSeedConnectorsInvalid: a connectors.yaml that does not
	// parse (ConnectorsInvalidUnparsable).
	InstallSeedConnectorsInvalid

	// Database group (no connectors.yaml unless a connectors state is
	// added).

	// InstallSeedDatabaseLatchUnset: a database at the latest schema
	// with the enforcement latch unset.
	InstallSeedDatabaseLatchUnset
	// InstallSeedDatabaseLatchSet: a database at the latest schema with
	// the latch set: an instance was configured once and its
	// connectors.yaml entry has since gone.
	InstallSeedDatabaseLatchSet
	// InstallSeedDatabasePreLatch: a database whose schema predates the
	// latch (InstallSeedPreLatchVersion: migrations through 008).
	InstallSeedDatabasePreLatch
	// InstallSeedDatabase237ea59: a database at commit 237ea59's schema
	// (InstallSeed237ea59Version: migrations through 006), before the
	// connector tables and the latch.
	InstallSeedDatabase237ea59
	// InstallSeedDatabaseCorrupt: a database file that is not SQLite.
	InstallSeedDatabaseCorrupt
	// InstallSeedDatabaseUnreadable: a database at the latest schema
	// whose file the test process cannot read (mode 000).
	InstallSeedDatabaseUnreadable
	// InstallSeedInstanceDataNoConnectors: a database holding connector
	// instance data and no connectors.yaml (PrepareConnectorInstanceData's
	// state, a config error); it takes the connectors.yaml group's place
	// too.
	InstallSeedInstanceDataNoConnectors

	// visibility.yaml group.

	// InstallSeedVisibilityEdited: an operator-edited visibility.yaml
	// (InstallSeedEditedVisibility), never the empty file install
	// writes.
	InstallSeedVisibilityEdited
)

// The schema versions of the pre-latch database states.
const (
	// InstallSeedPreLatchVersion is the last schema version before the
	// latch (009_enforcement_latch).
	InstallSeedPreLatchVersion = 8
	// InstallSeed237ea59Version is the schema version of commit
	// 237ea59, before the posters (007) and connector (008) tables.
	InstallSeed237ea59Version = 6
)

var installStateDirSeedNames = map[InstallStateDirSeed]string{
	InstallSeedAbsent:                     "absent state directory",
	InstallSeedEmpty:                      "empty state directory",
	InstallSeedConnectorsNoInstance:       "connectors.yaml with no instance",
	InstallSeedConnectorsInstance:         "connectors.yaml with an instance",
	InstallSeedConnectorsDisabledInstance: "connectors.yaml with a disabled instance",
	InstallSeedConnectorsInvalid:          "invalid connectors.yaml",
	InstallSeedDatabaseLatchUnset:         "database with the latch unset",
	InstallSeedDatabaseLatchSet:           "database with the latch set",
	InstallSeedDatabasePreLatch:           "pre-latch database",
	InstallSeedDatabase237ea59:            "237ea59 database",
	InstallSeedDatabaseCorrupt:            "corrupt database",
	InstallSeedDatabaseUnreadable:         "unreadable database",
	InstallSeedInstanceDataNoConnectors:   "instance data with no connectors.yaml",
	InstallSeedVisibilityEdited:           "operator-edited visibility.yaml",
}

// String names the state for subtest and failure messages.
func (s InstallStateDirSeed) String() string {
	if n, ok := installStateDirSeedNames[s]; ok {
		return n
	}
	return fmt.Sprintf("InstallStateDirSeed(%d)", int(s))
}

// installSeedGroup is the group a state belongs to: at most one state
// per group is applied.
func installSeedGroup(s InstallStateDirSeed) string {
	switch s {
	case InstallSeedConnectorsNoInstance, InstallSeedConnectorsInstance,
		InstallSeedConnectorsDisabledInstance, InstallSeedConnectorsInvalid:
		return "connectors.yaml"
	case InstallSeedDatabaseLatchUnset, InstallSeedDatabaseLatchSet, InstallSeedDatabasePreLatch,
		InstallSeedDatabase237ea59, InstallSeedDatabaseCorrupt, InstallSeedDatabaseUnreadable:
		return "database"
	case InstallSeedVisibilityEdited:
		return "visibility.yaml"
	default:
		return s.String()
	}
}

// InstallSeedEditedVisibility is the operator-edited visibility.yaml
// InstallSeedVisibilityEdited writes: a grant and a human caller from
// the JSONL fixture's constants.
func InstallSeedEditedVisibility() VisibilityFixture {
	return VisibilityPresent("operator-edited", VisibilitySpec{
		Grants:       []VisibilityEntry{VisibilityGrant(JSONLBotOne, JSONLChannelTwo)},
		HumanCallers: []string{JSONLPosterID(JSONLHuman)},
	})
}

// installSeedCorruptDatabase is the corrupt database's content: one
// page-sized block that is not an SQLite header.
var installSeedCorruptDatabase = func() []byte {
	b := make([]byte, 4096)
	copy(b, "install fixture: this file is not a database")
	return b
}()

// SeedInstallStateDir puts stateDir (absolute; created unless
// InstallSeedAbsent) into the given states, failing tb on any error. At
// most one state of each group applies: connectors.yaml (no instance,
// an instance, a disabled instance, invalid), database (latch unset,
// latch set, pre-latch, 237ea59, corrupt, unreadable) and
// visibility.yaml (edited). InstallSeedInstanceDataNoConnectors takes
// both the connectors.yaml and the database group; InstallSeedAbsent
// and InstallSeedEmpty combine with nothing. A state that cannot be
// produced (an unreadable file the test process can still read, as
// root) fails tb rather than seeding something else.
func SeedInstallStateDir(tb testing.TB, stateDir string, seeds ...InstallStateDirSeed) {
	tb.Helper()
	if !filepath.IsAbs(stateDir) {
		tb.Fatalf("install fixture: state directory %q is not absolute", stateDir)
	}
	groups := map[string]InstallStateDirSeed{}
	for _, s := range seeds {
		if _, ok := installStateDirSeedNames[s]; !ok {
			tb.Fatalf("install fixture: unknown state-directory state %v", s)
		}
		gs := []string{installSeedGroup(s)}
		if s == InstallSeedInstanceDataNoConnectors {
			gs = []string{"connectors.yaml", "database"}
		}
		for _, g := range gs {
			if prev, dup := groups[g]; dup {
				tb.Fatalf("install fixture: states %v and %v both set %s", prev, s, g)
			}
			groups[g] = s
		}
	}
	for _, alone := range []InstallStateDirSeed{InstallSeedAbsent, InstallSeedEmpty} {
		if _, ok := groups[alone.String()]; ok && len(seeds) > 1 {
			tb.Fatalf("install fixture: %v combines with no other state, got %v", alone, seeds)
		}
	}

	if _, ok := groups[InstallSeedAbsent.String()]; ok {
		if err := os.RemoveAll(stateDir); err != nil {
			tb.Fatalf("install fixture: %v", err)
		}
		return
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		tb.Fatalf("install fixture: %v", err)
	}
	// The database first: the instance-data state loads a corpus, which
	// writes files of its own, and connectors.yaml goes on top.
	if s, ok := groups["database"]; ok {
		seedInstallDatabase(tb, stateDir, s)
	}
	if s, ok := groups["connectors.yaml"]; ok && s != InstallSeedInstanceDataNoConnectors {
		source := filepath.Join(tb.TempDir(), "source.jsonl")
		f := map[InstallStateDirSeed]ConnectorsFixture{
			InstallSeedConnectorsNoInstance:       ConnectorsEmpty(),
			InstallSeedConnectorsInstance:         ConnectorsSingle(source),
			InstallSeedConnectorsDisabledInstance: ConnectorsSingleDisabled(source),
			InstallSeedConnectorsInvalid:          ConnectorsInvalidUnparsable(),
		}[s]
		f.Write(tb, stateDir)
	}
	if _, ok := groups["visibility.yaml"]; ok {
		InstallSeedEditedVisibility().Write(tb, stateDir)
	}
}

// seedInstallDatabase creates stateDir's database in state s (a
// database-group state).
func seedInstallDatabase(tb testing.TB, stateDir string, s InstallStateDirSeed) {
	tb.Helper()
	switch s {
	case InstallSeedDatabaseLatchUnset, InstallSeedDatabaseLatchSet, InstallSeedDatabaseUnreadable:
		st, err := store.Open(stateDir)
		if err != nil {
			tb.Fatalf("install fixture: store.Open: %v", err)
		}
		if s == InstallSeedDatabaseLatchSet {
			if _, err := st.SetEnforcementLatch(context.Background()); err != nil {
				_ = st.Close()
				tb.Fatalf("install fixture: SetEnforcementLatch: %v", err)
			}
		}
		if err := st.Close(); err != nil {
			tb.Fatalf("install fixture: close store: %v", err)
		}
		if s == InstallSeedDatabaseUnreadable {
			path := config.DBPath(stateDir)
			if err := os.Chmod(path, 0); err != nil {
				tb.Fatalf("install fixture: %v", err)
			}
			if fh, err := os.Open(path); err == nil {
				_ = fh.Close()
				tb.Fatalf("install fixture: %s is still readable at mode 000 (running as root?)", path)
			}
		}
	case InstallSeedDatabasePreLatch:
		seedInstallDatabaseAtVersion(tb, stateDir, InstallSeedPreLatchVersion)
	case InstallSeedDatabase237ea59:
		seedInstallDatabaseAtVersion(tb, stateDir, InstallSeed237ea59Version)
	case InstallSeedDatabaseCorrupt:
		if err := os.WriteFile(config.DBPath(stateDir), installSeedCorruptDatabase, 0o600); err != nil {
			tb.Fatalf("install fixture: %v", err)
		}
	case InstallSeedInstanceDataNoConnectors:
		h := Load(tb, Options{StateDir: stateDir, JSONL: &JSONLOptions{Instance: ConnectorsInstanceWork}})
		if err := h.Close(); err != nil {
			tb.Fatalf("install fixture: close store: %v", err)
		}
		ConnectorsAbsent().Write(tb, stateDir)
	default:
		tb.Fatalf("install fixture: %v is not a database state", s)
	}
}

// installMigrationsDir is the store's migration directory, relative to
// the module root.
const installMigrationsDir = "internal/store/migrations"

// seedInstallDatabaseAtVersion creates stateDir's database at schema
// version: the store's own migration files, read from the module root
// at run time, applied in order through version, each in one
// transaction that also sets user_version, as store.Migrate applies
// them. The connection takes store.Open's busy-timeout, journal and
// foreign-key pragmas. It fails tb unless the result is exactly at version and a
// later migration exists (the state is older than the latest schema).
func seedInstallDatabaseAtVersion(tb testing.TB, stateDir string, version int) {
	tb.Helper()
	root, err := moduleRootFromRuntime()
	if err != nil {
		tb.Fatalf("install fixture: %v", err)
	}
	dir := filepath.Join(root, filepath.FromSlash(installMigrationsDir))
	entries, err := os.ReadDir(dir)
	if err != nil {
		tb.Fatalf("install fixture: %v", err)
	}
	type migration struct {
		version int
		path    string
	}
	var ms []migration
	for _, e := range entries {
		prefix, _, ok := strings.Cut(e.Name(), "_")
		if e.IsDir() || !ok || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		v, err := strconv.Atoi(prefix)
		if err != nil {
			tb.Fatalf("install fixture: migration %s: %v", e.Name(), err)
		}
		ms = append(ms, migration{v, filepath.Join(dir, e.Name())})
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].version < ms[j].version })
	if len(ms) == 0 || ms[len(ms)-1].version <= version {
		tb.Fatalf("install fixture: no migration after version %d in %s", version, dir)
	}

	// busy_timeout first, as in store.Open: the pragmas after it read
	// the database, and without it they fail at once on a lock another
	// connection holds.
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", store.BusyTimeout.Milliseconds()))
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	db, err := sql.Open(store.DriverName, "file:"+config.DBPath(stateDir)+"?"+q.Encode())
	if err != nil {
		tb.Fatalf("install fixture: open database: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	applied := 0
	for _, m := range ms {
		if m.version > version {
			break
		}
		body, err := os.ReadFile(m.path)
		if err != nil {
			tb.Fatalf("install fixture: %v", err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			tb.Fatalf("install fixture: begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, string(body)); err != nil {
			_ = tx.Rollback()
			tb.Fatalf("install fixture: migration %s: %v", filepath.Base(m.path), err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", m.version)); err != nil {
			_ = tx.Rollback()
			tb.Fatalf("install fixture: set user_version: %v", err)
		}
		if err := tx.Commit(); err != nil {
			tb.Fatalf("install fixture: commit migration %s: %v", filepath.Base(m.path), err)
		}
		applied = m.version
	}
	if applied != version {
		tb.Fatalf("install fixture: migrations reach version %d, want %d", applied, version)
	}
	if err := db.Close(); err != nil {
		tb.Fatalf("install fixture: close database: %v", err)
	}
}

// installDBName and installDBCompanions are the database file's name and
// SQLite's -wal and -shm companions beside it.
const installDBName = config.DBFileName

var installDBCompanions = []string{installDBName + "-wal", installDBName + "-shm"}

// SnapshotInstallStateDir snapshots a state directory to prove a
// read-only classification left it unchanged. It is SnapshotDir with two
// adjustments:
//
//   - While the database file exists, its -wal and -shm companions are
//     left out: a read-only open creates them empty beside a database
//     that lacks them (internal/store/readonly.go). With no database
//     they are listed, so neither a database nor a companion may appear
//     where none was.
//   - A database file the test process cannot read is recorded by mode,
//     inode, size and modification time instead of its content hash.
func SnapshotInstallStateDir(tb testing.TB, stateDir string) DirSnapshot {
	tb.Helper()
	dbPath := filepath.Join(stateDir, installDBName)
	info, err := os.Lstat(dbPath)
	if errors.Is(err, fs.ErrNotExist) {
		return SnapshotDir(tb, stateDir)
	}
	if err != nil {
		tb.Fatalf("snapshot %s: %v", dbPath, err)
	}
	snap := SnapshotDir(tb, stateDir, append([]string{installDBName}, installDBCompanions...)...)
	e := SnapshotEntry{Mode: info.Mode()}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		e.Inode = st.Ino
	}
	if content, err := os.ReadFile(dbPath); err == nil {
		sum := sha256.Sum256(content)
		e.SHA256 = hex.EncodeToString(sum[:])
	} else if errors.Is(err, fs.ErrPermission) {
		e.SHA256 = fmt.Sprintf("unreadable: %d bytes, modified %s", info.Size(), info.ModTime().Format(time.RFC3339Nano))
	} else {
		tb.Fatalf("snapshot %s: %v", dbPath, err)
	}
	snap.Entries[installDBName] = e
	return snap
}

// InstallResult is one `make install` run.
type InstallResult struct {
	// ExitCode is make's exit status (2 when the recipe fails).
	ExitCode int
	Stdout   string
	Stderr   string
}

// RunInstall runs `make install` in the checkout with BinDir, AutostartDir
// and StateDir passed as the directory overrides and XDG_CONFIG_HOME set
// to ConfigHome.
func (f *InstallFixture) RunInstall(t testing.TB) InstallResult {
	t.Helper()
	return f.runInstall(t, true)
}

// RunInstallDefaultDirs runs `make install` with no directory overrides
// and no XDG_CONFIG_HOME, so the Makefile's defaults (supervisor.yaml's
// location included) resolve under the fixture's HOME.
func (f *InstallFixture) RunInstallDefaultDirs(t testing.TB) InstallResult {
	t.Helper()
	return f.runInstall(t, false)
}

func (f *InstallFixture) runInstall(t testing.TB, overrideDirs bool) InstallResult {
	t.Helper()
	makeBin, err := exec.LookPath("make")
	if err != nil {
		t.Fatalf("install fixture: make not on PATH: %v", err)
	}
	args := []string{"--no-print-directory", "-C", f.Root, "install"}
	if overrideDirs {
		args = append(args,
			"RECALL_INSTALL_BIN_DIR="+f.BinDir,
			"RECALL_INSTALL_AUTOSTART_DIR="+f.AutostartDir,
			"RECALL_INSTALL_STATE_DIR="+f.StateDir,
		)
	}
	ctx, cancel := context.WithTimeout(context.Background(), installRunTimeout)
	defer cancel()
	if f.HelperBin != "" {
		args = append(args, "RECALL_INSTALL_HELPER_BIN="+f.HelperBin)
	}
	cmd := exec.CommandContext(ctx, makeBin, args...)
	cmd.Dir = f.Root
	cmd.Env = f.installEnv(t)
	if overrideDirs {
		cmd.Env = append(cmd.Env, config.ConfigHomeEnvVar+"="+f.ConfigHome)
	}
	if f.HelperBin != "" {
		// The helper is a recall process, so it gets the config
		// isolation pins: RECALL_SECRETS_FILE empty, HOME and the
		// config home test-owned. XDG_DATA_HOME stays unset, because it
		// would move the Makefile's default state directory; HOME is
		// test-owned anyway. It gets the closed sidecar pins too, checked
		// like every testkit launcher's recall child (CheckSidecarEnv):
		// make passes its environment on to the helper.
		cmd.Env = append(cmd.Env, config.SecretsFileEnvVar+"=")
		cmd.Env = append(cmd.Env, ClosedSidecarEnv()...)
		RequireSidecarEnv(t, cmd.Env)
	}
	// Own process group, so a timeout kills make and every child it spawned.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	res := InstallResult{Stdout: stdout.String(), Stderr: stderr.String()}
	var exitErr *exec.ExitError
	switch {
	case ctx.Err() != nil:
		t.Fatalf("make install timed out after %s\nstdout:\n%s\nstderr:\n%s", installRunTimeout, res.Stdout, res.Stderr)
	case err == nil:
	case errors.As(err, &exitErr):
		res.ExitCode = exitErr.ExitCode()
	default:
		t.Fatalf("make install did not run: %v", err)
	}
	return res
}

// installEnv builds the install run's environment from scratch: PATH, the
// test-owned HOME and TMPDIR, pinned Go caches, Go isolation settings and
// the hermetic git settings. Nothing else is inherited: no XDG_* or
// RECALL_STATE_DIR (so defaults resolve under HOME; RunInstall adds only
// its test-owned XDG_CONFIG_HOME), no MAKEFLAGS or other make variables,
// no GOFLAGS, no GIT_*.
func (f *InstallFixture) installEnv(t testing.TB) []string {
	t.Helper()
	path := os.Getenv("PATH")
	if path == "" {
		t.Fatalf("install fixture: PATH is empty")
	}
	if f.toolShimDir != "" {
		path = f.toolShimDir + string(os.PathListSeparator) + path
	}
	toolchain := f.goToolchain
	if toolchain == "" {
		toolchain = "local"
	}
	caches := goCachePins(t)
	return HermeticGitEnv([]string{
		"PATH=" + path,
		"HOME=" + f.Home,
		"TMPDIR=" + f.TmpDir,
		recallCompileCacheEnv(),
		"LC_ALL=C",
		"GOCACHE=" + caches.gocache,
		"GOMODCACHE=" + caches.gomodcache,
		"GOPATH=" + caches.gopath,
		"GOENV=off",
		"GOFLAGS=",
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOTOOLCHAIN=" + toolchain,
		"GOWORK=off",
	})
}

type goCacheValues struct{ gocache, gomodcache, gopath string }

var (
	goCachePinOnce sync.Once
	goCachePinVal  goCacheValues
	goCachePinErr  error
)

// goCachePins returns GOCACHE, GOMODCACHE and GOPATH as `go env` reports
// them for the test process, resolved once per process. Each must be an
// absolute path (GOCACHE=off is refused): the install run must reuse the
// existing caches, never create one under the throwaway HOME.
func goCachePins(t testing.TB) goCacheValues {
	t.Helper()
	goCachePinOnce.Do(func() {
		out, err := exec.Command("go", "env", "GOCACHE", "GOMODCACHE", "GOPATH").Output()
		if err != nil {
			goCachePinErr = fmt.Errorf("go env: %w", err)
			return
		}
		lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
		if len(lines) != 3 {
			goCachePinErr = fmt.Errorf("go env printed %d lines, want 3: %q", len(lines), out)
			return
		}
		for i, name := range []string{"GOCACHE", "GOMODCACHE", "GOPATH"} {
			if !filepath.IsAbs(lines[i]) {
				goCachePinErr = fmt.Errorf("go env %s = %q, want an absolute path", name, lines[i])
				return
			}
		}
		goCachePinVal = goCacheValues{gocache: lines[0], gomodcache: lines[1], gopath: lines[2]}
	})
	if goCachePinErr != nil {
		t.Fatalf("install fixture: pinning Go caches: %v", goCachePinErr)
	}
	return goCachePinVal
}

// InstallBuildInfo is the VCS stamp read back from an installed binary.
type InstallBuildInfo struct {
	Revision string
	Modified bool
}

// ReadBuildInfo runs the documented read-back command, `go version -m
// <path>`, and returns vcs.revision and vcs.modified. A failed command or a
// missing or malformed field fails the test.
func (f *InstallFixture) ReadBuildInfo(t testing.TB, path string) InstallBuildInfo {
	t.Helper()
	cmd := exec.Command("go", "version", "-m", path)
	cmd.Env = append(f.installEnv(t), "GOTOOLCHAIN=local")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go version -m %s: %v\n%s", path, err, out)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		parts := strings.Fields(line)
		if len(parts) >= 2 && parts[0] == "build" {
			if k, v, ok := strings.Cut(parts[1], "="); ok {
				fields[k] = v
			}
		}
	}
	rev, ok := fields["vcs.revision"]
	if !ok || rev == "" {
		t.Fatalf("go version -m %s: no vcs.revision\n%s", path, out)
	}
	mod, ok := fields["vcs.modified"]
	if !ok || (mod != "true" && mod != "false") {
		t.Fatalf("go version -m %s: vcs.modified missing or not a bool\n%s", path, out)
	}
	return InstallBuildInfo{Revision: rev, Modified: mod == "true"}
}

// SnapshotEntry is one path in a DirSnapshot.
type SnapshotEntry struct {
	// Mode is the full file mode (type bits and permissions).
	Mode fs.FileMode
	// SHA256 is the content hash of a regular file; empty otherwise.
	SHA256 string
	// Inode is a regular file's inode number; zero otherwise.
	Inode uint64
	// Target is a symlink's target; empty otherwise.
	Target string
}

// DirSnapshot is a recursive listing of a directory tree.
type DirSnapshot struct {
	// Root is the directory snapshotted.
	Root string
	// Exists is false when Root did not exist.
	Exists bool
	// Entries maps slash-separated paths relative to Root to their entry.
	Entries map[string]SnapshotEntry
}

// SnapshotDir records every path under root (not following symlinks)
// with its mode, and for regular files a SHA-256 of the content and the
// inode. A missing root yields an Exists=false snapshot. skip lists
// slash-separated relative paths left out (a skipped directory is left out
// with everything under it).
func SnapshotDir(t testing.TB, root string, skip ...string) DirSnapshot {
	t.Helper()
	snap := DirSnapshot{Root: root, Entries: map[string]SnapshotEntry{}}
	if _, err := os.Lstat(root); errors.Is(err, fs.ErrNotExist) {
		return snap
	} else if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	snap.Exists = true
	skipped := map[string]bool{}
	for _, s := range skip {
		skipped[s] = true
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if skipped[rel] {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := SnapshotEntry{Mode: info.Mode()}
		switch {
		case info.Mode().IsRegular():
			content, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(content)
			e.SHA256 = hex.EncodeToString(sum[:])
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				e.Inode = st.Ino
			}
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			e.Target = target
		}
		snap.Entries[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return snap
}

// Diff lists every difference from s to after, one line per path, sorted:
// existence of the root, added and removed paths, and changed mode,
// content, inode or symlink target. Empty means the two are equal.
func (s DirSnapshot) Diff(after DirSnapshot) []string {
	var diffs []string
	if s.Exists != after.Exists {
		diffs = append(diffs, fmt.Sprintf("%s: exists %t -> %t", s.Root, s.Exists, after.Exists))
	}
	for p, b := range s.Entries {
		a, ok := after.Entries[p]
		switch {
		case !ok:
			diffs = append(diffs, "removed: "+p)
		case a.Mode != b.Mode:
			diffs = append(diffs, fmt.Sprintf("mode changed: %s %v -> %v", p, b.Mode, a.Mode))
		case a.SHA256 != b.SHA256:
			diffs = append(diffs, "content changed: "+p)
		case a.Inode != b.Inode:
			diffs = append(diffs, fmt.Sprintf("inode changed: %s %d -> %d", p, b.Inode, a.Inode))
		case a.Target != b.Target:
			diffs = append(diffs, fmt.Sprintf("symlink target changed: %s %q -> %q", p, b.Target, a.Target))
		}
	}
	for p := range after.Entries {
		if _, ok := s.Entries[p]; !ok {
			diffs = append(diffs, "added: "+p)
		}
	}
	sort.Strings(diffs)
	return diffs
}

func (f *InstallFixture) writeFile(t testing.TB, rel, content string) {
	t.Helper()
	f.writeFileMode(t, rel, content, 0o644)
}

// writeFileMode writes rel in the checkout with mode perm (applied even
// when the file exists, so git records the mode).
func (f *InstallFixture) writeFileMode(t testing.TB, rel, content string, perm os.FileMode) {
	t.Helper()
	p := filepath.Join(f.Root, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	if err := os.WriteFile(p, []byte(content), perm); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	if err := os.Chmod(p, perm); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
}

// git runs a hermetic git command in the checkout and returns stdout.
func (f *InstallFixture) git(t testing.TB, args ...string) string {
	t.Helper()
	out, err := GitRunner{}.Run(f.Root, args...)
	if err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	return string(out)
}

// commit commits the index with the fixture's placeholder identity.
func (f *InstallFixture) commit(t testing.TB, msg string) {
	t.Helper()
	f.git(t,
		"-c", "user.name=Install Fixture",
		"-c", "user.email=install-fixture@example.invalid",
		"-c", "commit.gpgsign=false",
		"-c", "core.hooksPath="+os.DevNull,
		"commit", "--quiet", "-m", msg)
}

// commitNewFile commits one new file, moving HEAD off main's commit.
func (f *InstallFixture) commitNewFile(t testing.TB) {
	t.Helper()
	f.writeFile(t, installFixtureBranchFile, "branch role\n")
	f.git(t, "add", "--", installFixtureBranchFile)
	f.commit(t, "install fixture: commit off main")
}

// installRepoMakefile reads the repository's real Makefile from the module
// root. The read happens in-process, so the Go test cache re-runs install
// tests whenever the Makefile changes.
func installRepoMakefile() (string, error) {
	return installRepoFile("Makefile")
}

// installRepoFile reads rel (slash-separated) from the module root, in
// process for the same test-cache reason as installRepoMakefile.
func installRepoFile(rel string) (string, error) {
	root, err := moduleRootFromRuntime()
	if err != nil {
		return "", err
	}
	b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		return "", fmt.Errorf("read repo %s: %w", rel, err)
	}
	return string(b), nil
}
