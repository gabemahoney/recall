package testkit

// Install fixture (SR-18.4): a throwaway git checkout in a chosen state and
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
//
// Later work extends this fixture rather than adding a parallel one: the
// visibility Epic adds state-directory and connector-deployment states.
// Add new InstallState values and helpers here.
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
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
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
// SnapshotCheckout), TMPDIR, HOME, the state directory, and the autostart
// directory and config home less the paths install owns there (recall's
// autostart entry; the config home's recall/ directory holding
// supervisor.yaml), so every other file in them must stay byte-identical.
// The install directory is not included.
type InstallUntouched struct {
	Checkout, TmpDir, Home, Autostart, ConfigHome, State DirSnapshot
}

// SnapshotUntouched takes an InstallUntouched snapshot.
func (f *InstallFixture) SnapshotUntouched(t testing.TB) InstallUntouched {
	t.Helper()
	return InstallUntouched{
		Checkout:   f.SnapshotCheckout(t),
		TmpDir:     SnapshotDir(t, f.TmpDir),
		Home:       SnapshotDir(t, f.Home),
		Autostart:  SnapshotDir(t, f.AutostartDir, deploy.AutostartEntryFile),
		ConfigHome: SnapshotDir(t, f.ConfigHome, config.ConfigDirName),
		State:      SnapshotDir(t, f.StateDir),
	}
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
// process running across an install. It carries no Go build info.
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
	if err := os.WriteFile(filepath.Join(dir, InstallBinaryName), content, 0o755); err != nil {
		t.Fatalf("install fixture: %v", err)
	}
	return content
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
	cmd := exec.CommandContext(ctx, makeBin, args...)
	cmd.Dir = f.Root
	cmd.Env = f.installEnv(t)
	if overrideDirs {
		cmd.Env = append(cmd.Env, config.ConfigHomeEnvVar+"="+f.ConfigHome)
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
	caches := goCachePins(t)
	return HermeticGitEnv([]string{
		"PATH=" + path,
		"HOME=" + f.Home,
		"TMPDIR=" + f.TmpDir,
		"LC_ALL=C",
		"GOCACHE=" + caches.gocache,
		"GOMODCACHE=" + caches.gomodcache,
		"GOPATH=" + caches.gopath,
		"GOENV=off",
		"GOFLAGS=",
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOTOOLCHAIN=local",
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
	cmd.Env = f.installEnv(t)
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
