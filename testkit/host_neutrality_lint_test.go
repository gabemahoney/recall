package testkit

// Tests: host-neutrality guard for tracked content and commit messages.
//
// recall must stay host agnostic: no tracked file and no commit message may
// name the bot host that runs it, its repository, its environment variables,
// its state layout or its key-derivation helpers. Written as prose, that rule
// erodes one convenient shortcut at a time. This file enforces it on every
// untagged `go test ./...`.
//
// Design:
//
//   - One scanner, scanHostNeutrality, works on any repository root: the
//     real repository here, and throwaway repositories in the
//     self-sensitivity tests. It applies one case-insensitive pattern to
//     the full content of every tracked file (binary files included) and to
//     the full message of every commit reachable from HEAD. Each hit is
//     reported with its file and line, or its commit and message line,
//     sorted for a stable failure message.
//   - The pattern is assembled at run time from fragments
//     (hostNeutralFragments), so this file never contains a forbidden
//     string in any form a case-insensitive search would match, and the
//     guard can run over its own source. hostNeutralFragments is the only
//     form of the list in tracked files. The list is a floor: entries may
//     be added, never removed or narrowed; the scanner refuses to run with fewer
//     than hostNeutralPatternFloor distinct entries.
//   - There is no exclusion, allowlist, pathspec filter or skip path, and
//     there never will be. A chance match (inside a hash, or in go.sum) is
//     fixed by rewording or regenerating the content, or by choosing
//     another module version.
//   - Never vacuous: the scanner returns a distinct, actionable error when
//     git is unavailable, when the root is not inside a git work tree, or
//     when the tracked-file list is empty. Callers fail on it; nothing in
//     this file skips.
//   - Every git call goes through GitRunner (gitrunner.go), so global and
//     system config, hooks and identity rules cannot change what git lists
//     or prints.
//   - Tracked files are enumerated NUL-delimited and read in-process. A
//     tracked path missing from the work tree (a pending deletion) is
//     skipped, exactly as `git grep` skips it. A tracked symlink is scanned
//     as its target text, which is what git stores for it. A submodule is
//     an error: its content is not visible to this scan, and silently
//     passing it would be an exclusion.
//   - The scanner reads the working-tree content of tracked paths, as
//     `git grep` does by default, not the index: content staged and then
//     reverted in the work tree is not seen. CI scans a clean checkout or
//     clone, where the two are the same.
//
// Test-cache correctness. Go's test cache replays a PASS unless an
// input the test observed has changed. It re-checks only what the test
// itself touched through package os, and (verified in the Go 1.26 source,
// cmd/go/internal/test computeTestInputsID) it re-checks opened and stat-ed
// files only when they lie inside the module root, comparing size and mtime.
// Reads done by a git subprocess are invisible to it. The three changes that
// must invalidate a cached pass are covered as follows:
//
//   - Content edits: every tracked file is read in-process from the work
//     tree, which is the module root, so an edit invalidates in every
//     checkout layout.
//   - Tracked-set changes (git add, git rm) and new commits: the scanner
//     reads in-process the git state these rewrite, located through
//     `git rev-parse --git-path` rather than an assumed .git directory:
//     the index, HEAD, the branch ref HEAD points to, and packed-refs. In a
//     normal clone (the main checkout, a scratch clone) the git dir is
//     inside the module root, so these reads alone invalidate.
//   - In a linked worktree the per-worktree index and HEAD and the shared
//     refs live outside the module root, so those reads are not
//     re-checked. The enforcement test closes that gap through the one
//     cache input that has no module-root filter: a working-directory
//     change. computeTestInputsID records the stat (including mtime) of
//     every directory the test chdirs into, wherever it is. Git rewrites
//     the index, HEAD and loose refs by renaming a lock file into place,
//     which updates the containing directory's mtime, so the enforcement
//     test chdirs into each of those directories (pinGitStateInTestCache)
//     and then back. A git add, git rm or commit in any layout therefore
//     changes a recorded directory stat and invalidates the cached pass.
//     Limit: this relies on cmd/go's undocumented chdir handling (verified
//     for Go 1.26). If a future toolchain filters chdir records by module
//     root, linked worktrees fall back to content-edit invalidation only;
//     `go test -count=1` always re-runs, and every change runs the suite with
//     -count=1.
//
// Self-sensitivity and never-vacuous proof. The guard proves it can
// fail without adding a violation to this repository: every such case runs
// in a throwaway repository (newHostNeutralRepo: git init in a t.TempDir()
// outside this work tree, removed by the test's cleanup, every git call
// through GitRunner, commits under a placeholder identity with hooks off).
//
//   - hostNeutralFixtures generates each forbidden string, in mixed case,
//     from its own fragments (hostNeutralFixturePieces), split at different
//     points from hostNeutralFragments. The generator never reads the
//     scanner's list, so dropping or narrowing a scanner entry makes the
//     matching case fail instead of vanishing with it. It also yields the
//     prefixed environment-variable form of the first entry.
//   - TestHostNeutralitySelfSensitivity stages (never commits) one generated
//     file per string and asserts the exact path, line and matched text.
//     It also covers a binary file with NUL bytes, a tracked symlink
//     target, a scan started from a subdirectory, a forbidden commit
//     message below HEAD (reported by commit hash and message line), a
//     linked worktree (its staged file and the commit message both found;
//     the main worktree, with its own index, sees only the commit), and a
//     clean repository with a commit and a tracked file, where an
//     untracked forbidden file is not reported.
//   - TestHostNeutralityScanRefusesVacuousPass checks that each precondition
//     (git unavailable, a plain directory, a root inside the git dir, an
//     empty commit with nothing tracked, a tracked submodule) yields an
//     error with a stable, actionable substring, never a pass.
//   - TestHostNeutralityGitIsolation points global, system and XDG config,
//     HOME, and every redirecting or identity-setting GIT_* variable at
//     hostile test-owned settings (failing hooks, a hook template, mandatory
//     signing with a missing signer, a foreign identity, a decoy git dir
//     and index) and shows the throwaway commit and the scan are
//     unaffected.
//
// Every top-level test in this file has a name containing HostNeutral, so
// `go test -run HostNeutral ./testkit/` runs all of them.

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode"
)

// hostNeutralFragments holds each forbidden string split into fragments; the
// scanner joins every entry back into one string at run time. Splitting
// keeps every forbidden string out of this source file. Add entries freely;
// never remove or narrow one (the list is a floor).
var hostNeutralFragments = [][]string{
	{"cs", "cb"},
	{"claude-sl", "ack-chan", "nel-bots"},
	{"CLAUDE_MAN", "AGED_CHAN", "NEL"},
	{"persona-", "identity"},
	{"persona", "Key"},
	{"channels", "/slack"},
	{"last-", "applied"},
	{"SLACK_ST", "ATE_DIR"},
	{"SLACK_BOT", "_USER_ID"},
	{"persona", "SpawnEnv"},
	{"persona-", "connections"},
	{"claude-", "infhub"},
	{"agent-", "director"},
	{"/tmp/", "claude-"},
	{"dg", "xc"},
}

// hostNeutralPatternFloor is the minimum number of distinct forbidden strings
// the list must retain. The list may grow past it, never fall below it.
const hostNeutralPatternFloor = 15

// Precondition errors. Each names its condition with a stable substring so
// callers and tests can tell them apart; none may be treated as a pass.
// Git being unavailable is reported by wrapping ErrGitUnavailable.
var (
	errHostNeutralNotWorkTree = errors.New("not inside a git work tree: the host-neutrality scan needs a git checkout of the repository")
	errHostNeutralNoTracked   = errors.New("no tracked files: git lists nothing to scan, so a pass would be vacuous")
)

// hostNeutralFixHint is appended to every failure listing offenders.
const hostNeutralFixHint = "Fix: reword or regenerate the offending content so it names no bot host " +
	"(use placeholder IDs such as work, work:U0EXAMPLE01, C0EXAMPLE01); " +
	"amend an offending commit message before it reaches main; " +
	"for a chance match in go.sum or a hash, choose another module version or regenerate. " +
	"There is no exclusion list."

// hostNeutralityOffender is one match. A file offender has Path and Line; a
// commit offender has Commit, Line (within the message) and Text.
type hostNeutralityOffender struct {
	Path   string // repository-relative path of the tracked file; empty for a commit
	Commit string // full hash of the commit; empty for a file
	Line   int    // 1-based content line; 0 for a match in the tracked path itself
	Text   string // the matching commit message line; empty for a file
	Match  string // the text the pattern matched
}

func (o hostNeutralityOffender) String() string {
	if o.Commit != "" {
		return fmt.Sprintf("commit %s message line %d: %q (matched %q)", o.Commit, o.Line, o.Text, o.Match)
	}
	if o.Line == 0 {
		return fmt.Sprintf("%s (path): matched %q", o.Path, o.Match)
	}
	return fmt.Sprintf("%s:%d: matched %q", o.Path, o.Line, o.Match)
}

// hostNeutralityScan is the result of one scan.
type hostNeutralityScan struct {
	Offenders    []hostNeutralityOffender
	TrackedFiles int // tracked entries listed by git
	Commits      int // commits reachable from HEAD (0 when HEAD is unborn)
	// GitStateDirs are the absolute directories holding the index, HEAD,
	// HEAD's branch ref and packed-refs (each the nearest existing
	// directory), for pinGitStateInTestCache.
	GitStateDirs []string
}

// hostNeutralPattern assembles the case-insensitive alternation of every
// forbidden string.
func hostNeutralPattern() (*regexp.Regexp, error) {
	seen := map[string]bool{}
	alts := make([]string, 0, len(hostNeutralFragments))
	for _, frags := range hostNeutralFragments {
		s := strings.Join(frags, "")
		if s == "" || seen[strings.ToLower(s)] {
			continue
		}
		seen[strings.ToLower(s)] = true
		alts = append(alts, regexp.QuoteMeta(s))
	}
	if len(alts) < hostNeutralPatternFloor {
		return nil, fmt.Errorf("forbidden-pattern list has %d distinct entries, below the floor of %d: the list may grow, never shrink",
			len(alts), hostNeutralPatternFloor)
	}
	return regexp.Compile("(?i)" + strings.Join(alts, "|"))
}

// scanHostNeutrality runs the host check on the git work tree containing
// root, using g for every git call. It returns offenders sorted (files by
// path and line, then commits by hash and line), or a precondition error:
// one wrapping ErrGitUnavailable, errHostNeutralNotWorkTree or
// errHostNeutralNoTracked. It never fails or skips the test itself.
func scanHostNeutrality(g GitRunner, root string) (hostNeutralityScan, error) {
	re, err := hostNeutralPattern()
	if err != nil {
		return hostNeutralityScan{}, err
	}
	return scanHostNeutralRepository(g, root, func(path string, content []byte, regular bool) ([]hostNeutralityOffender, error) {
		return hostNeutralContentMatches(path, content, re), nil
	}, re)
}

// hostNeutralFileCheck receives tracked content and whether it is a regular
// file. Symlink targets are plain text even when the link's name ends in .go.
type hostNeutralFileCheck func(path string, content []byte, regular bool) ([]hostNeutralityOffender, error)

// scanHostNeutralRepository shares tracked-file enumeration and cache inputs
// between the guards. A nil history pattern leaves commit messages alone.
func scanHostNeutralRepository(g GitRunner, root string, check hostNeutralFileCheck, history *regexp.Regexp) (hostNeutralityScan, error) {
	var scan hostNeutralityScan

	// --no-optional-locks keeps these read-only calls from refreshing the
	// index, which would change the very state the test cache watches.
	git := func(dir string, args ...string) ([]byte, error) {
		return g.Run(dir, append([]string{"--no-optional-locks", "--no-replace-objects"}, args...)...)
	}

	out, err := git(root, "rev-parse", "--is-inside-work-tree", "--show-cdup")
	if err != nil {
		if errors.Is(err, ErrGitUnavailable) {
			return scan, err
		}
		return scan, fmt.Errorf("%w (root %s): %v", errHostNeutralNotWorkTree, root, err)
	}
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if lines[0] != "true" {
		return scan, fmt.Errorf("%w (root %s: git reports %q)", errHostNeutralNotWorkTree, root, lines[0])
	}
	// Scan from the top of the work tree, keeping the caller's path form
	// so the test cache sees in-module paths.
	top := root
	if len(lines) > 1 && lines[1] != "" {
		top = filepath.Clean(filepath.Join(root, lines[1]))
	}

	if scan.GitStateDirs, err = readGitState(git, top); err != nil {
		return scan, err
	}

	fileOffenders, n, err := scanTrackedFiles(git, top, check)
	if err != nil {
		return scan, err
	}
	scan.TrackedFiles = n
	if n == 0 {
		return scan, fmt.Errorf("%w (work tree %s): stage or commit the repository's files", errHostNeutralNoTracked, top)
	}

	var commitOffenders []hostNeutralityOffender
	if history != nil {
		commitOffenders, scan.Commits, err = scanCommitMessages(git, top, history)
		if err != nil {
			return scan, err
		}
	}

	sort.SliceStable(fileOffenders, func(i, j int) bool {
		a, b := fileOffenders[i], fileOffenders[j]
		if a.Path != b.Path {
			return a.Path < b.Path
		}
		return a.Line < b.Line
	})
	sort.Slice(commitOffenders, func(i, j int) bool {
		a, b := commitOffenders[i], commitOffenders[j]
		if a.Commit != b.Commit {
			return a.Commit < b.Commit
		}
		return a.Line < b.Line
	})
	scan.Offenders = append(fileOffenders, commitOffenders...)
	return scan, nil
}

// scanTrackedFiles scans the full working-tree content of every tracked
// entry and returns its offenders and the number of entries listed.
func scanTrackedFiles(git func(string, ...string) ([]byte, error), top string, check hostNeutralFileCheck) ([]hostNeutralityOffender, int, error) {
	// --stage gives each entry's mode; -z keeps paths unquoted and raw.
	out, err := git(top, "ls-files", "-z", "--stage")
	if err != nil {
		return nil, 0, fmt.Errorf("listing tracked files in %s: %w", top, err)
	}
	var offenders []hostNeutralityOffender
	listed := map[string]bool{} // an unmerged path is listed once per stage
	for _, rec := range strings.Split(string(out), "\x00") {
		if rec == "" {
			continue
		}
		meta, path, ok := strings.Cut(rec, "\t")
		if !ok {
			return nil, 0, fmt.Errorf("unexpected ls-files record %q in %s", rec, top)
		}
		if listed[path] {
			continue
		}
		listed[path] = true
		mode, _, _ := strings.Cut(meta, " ")
		abs := filepath.Join(top, filepath.FromSlash(path))

		var content []byte
		switch mode {
		case "160000":
			return nil, 0, fmt.Errorf("tracked submodule %s in %s: the host-neutrality scan cannot see its content; vendor it or remove it", path, top)
		case "120000":
			// git stores a symlink as its target text; scan that. The
			// Lstat makes the go test cache record the link itself
			// (Readlink alone is not logged), so re-pointing it
			// invalidates a cached pass.
			if _, err := os.Lstat(abs); errors.Is(err, fs.ErrNotExist) {
				continue // pending deletion: skipped, as git grep does
			} else if err != nil {
				return nil, 0, fmt.Errorf("reading tracked symlink %s: %w", path, err)
			}
			target, err := os.Readlink(abs)
			if errors.Is(err, fs.ErrNotExist) {
				continue // removed between the two calls
			}
			if err != nil {
				return nil, 0, fmt.Errorf("reading tracked symlink %s: %w", path, err)
			}
			content = []byte(target)
		default:
			content, err = os.ReadFile(abs)
			if errors.Is(err, fs.ErrNotExist) {
				continue // pending deletion: skipped, as git grep does
			}
			if err != nil {
				return nil, 0, fmt.Errorf("reading tracked file %s: %w", path, err)
			}
		}
		hits, err := check(path, content, mode != "120000")
		if err != nil {
			return nil, 0, err
		}
		offenders = append(offenders, hits...)
	}
	return offenders, len(listed), nil
}

// hostNeutralContentMatches reports the first match on each physical line.
func hostNeutralContentMatches(path string, content []byte, re *regexp.Regexp) []hostNeutralityOffender {
	if !re.Match(content) {
		return nil
	}
	var offenders []hostNeutralityOffender
	for i, line := range bytes.Split(content, []byte("\n")) {
		if m := hostNeutralMatch(line, re); m != nil {
			offenders = append(offenders, hostNeutralityOffender{Path: path, Line: i + 1, Match: string(m)})
		}
	}
	return offenders
}

// hostNeutralMatch reports the captured reference, when present, without a
// component-boundary prefix. Patterns without captures report the whole match.
func hostNeutralMatch(content []byte, re *regexp.Regexp) []byte {
	matches := re.FindSubmatch(content)
	if matches == nil {
		return nil
	}
	for _, match := range matches[1:] {
		if match != nil {
			return match
		}
	}
	return matches[0]
}

// scanCommitMessages scans the full message of every commit reachable from
// HEAD and returns its offenders and the number of commits. An unborn HEAD
// (no commits yet) yields zero commits, not an error.
func scanCommitMessages(git func(string, ...string) ([]byte, error), top string, re *regexp.Regexp) ([]hostNeutralityOffender, int, error) {
	if _, err := git(top, "rev-parse", "-q", "--verify", "HEAD^{commit}"); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("resolving HEAD in %s: %w", top, err)
	}
	out, err := git(top, "-c", "log.showSignature=false", "log", "-z", "--format=%H%n%B", "HEAD")
	if err != nil {
		return nil, 0, fmt.Errorf("listing commit messages in %s: %w", top, err)
	}
	var offenders []hostNeutralityOffender
	commits := 0
	for _, rec := range strings.Split(string(out), "\x00") {
		if rec == "" {
			continue
		}
		commits++
		hash, msg, _ := strings.Cut(rec, "\n")
		for i, line := range strings.Split(msg, "\n") {
			if m := re.FindString(line); m != "" {
				offenders = append(offenders, hostNeutralityOffender{Commit: hash, Line: i + 1, Text: line, Match: m})
			}
		}
	}
	return offenders, commits, nil
}

// readGitState reads in-process the git state that git add, git rm and a
// commit rewrite (index, HEAD, HEAD's branch ref, packed-refs), located
// through git, and returns the absolute directories holding them. The reads
// register those files with the test cache when they lie inside the module
// root; the directories feed pinGitStateInTestCache for when they do not.
func readGitState(git func(string, ...string) ([]byte, error), top string) ([]string, error) {
	names := []string{"index", "HEAD", "packed-refs"}
	if ref, err := git(top, "symbolic-ref", "-q", "HEAD"); err == nil {
		names = append(names, strings.TrimSpace(string(ref)))
	} else {
		// Exit 1 means a detached HEAD: HEAD itself is the ref to watch.
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return nil, fmt.Errorf("resolving HEAD's ref in %s: %w", top, err)
		}
	}
	args := []string{"rev-parse"}
	for _, n := range names {
		args = append(args, "--git-path", n)
	}
	out, err := git(top, args...)
	if err != nil {
		return nil, fmt.Errorf("locating git state in %s: %w", top, err)
	}
	paths := splitNonEmptyLines(string(out))
	if len(paths) != len(names) {
		return nil, fmt.Errorf("locating git state in %s: asked for %d paths, git printed %d", top, len(names), len(paths))
	}
	dirSet := map[string]bool{}
	for _, p := range paths {
		if !filepath.IsAbs(p) {
			p = filepath.Join(top, p)
		}
		// The content is not needed; the read is what the test cache
		// records. A missing file (no packed-refs, a ref only packed) is
		// normal.
		if _, err := os.ReadFile(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("reading git state %s: %w", p, err)
		}
		// A missing directory (a ref namespace not yet created) is
		// watched through its nearest existing ancestor, which changes
		// when git creates it.
		dir := filepath.Dir(p)
		for {
			if info, err := os.Stat(dir); err == nil && info.IsDir() {
				break
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
		dirSet[dir] = true
	}
	dirs := make([]string, 0, len(dirSet))
	for d := range dirSet {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	return dirs, nil
}

// pinGitStateInTestCache makes the go test cache record the stat of each
// directory in dirs, by changing into each one and then back to the
// original working directory (see the file comment). The final change back
// is made through os.Chdir so the go command's view of the working
// directory ends where the process really is. t.Chdir guards against use
// from a parallel test, where a process-wide directory change is unsafe.
func pinGitStateInTestCache(t *testing.T, dirs []string) {
	t.Helper()
	orig, err := os.Getwd()
	if err != nil {
		t.Fatalf("reading the working directory: %v", err)
	}
	for _, d := range dirs {
		t.Chdir(d)
	}
	t.Chdir(orig)
}

// TestHostNeutralityRepoWide fails if any tracked
// file or any commit message reachable from HEAD in this repository matches
// a forbidden host-specific pattern, naming every file and line and every
// commit. It also fails if the scan cannot run (git missing, no work tree,
// nothing tracked). If it fails: reword or regenerate the named content,
// amend a named commit message before it reaches main, or choose another
// module version for a chance match in go.sum. Never add an exclusion.
// New files are covered once staged.
func TestHostNeutralityRepoWide(t *testing.T) {
	root := moduleRoot(t)
	scan, err := scanHostNeutrality(GitRunner{}, root)
	if err != nil {
		t.Fatalf("host-neutrality scan of %s could not run: %v", root, err)
	}
	pinGitStateInTestCache(t, scan.GitStateDirs)
	t.Logf("scanned %d tracked files and %d commit messages", scan.TrackedFiles, scan.Commits)
	if len(scan.Offenders) == 0 {
		return
	}
	lines := make([]string, len(scan.Offenders))
	for i, o := range scan.Offenders {
		lines[i] = o.String()
	}
	t.Fatalf("host-neutrality violation: %d host-specific match(es) in tracked files or commit messages:\n  %s\n%s",
		len(lines), strings.Join(lines, "\n  "), hostNeutralFixHint)
}

// Placeholder commit identity for throwaway repositories.
const (
	hostNeutralAuthorName  = "Example Author"
	hostNeutralAuthorEmail = "author@example.invalid"
)

// hostNeutralClean is tracked content that matches no forbidden string.
var hostNeutralClean = []byte("neutral content\n")

// hostNeutralRepo is a throwaway git repository in a t.TempDir(), outside
// this repository's work tree and removed by the test's cleanup. Every git
// call goes through GitRunner.
type hostNeutralRepo struct {
	t   *testing.T
	dir string
}

// newHostNeutralRepo runs git init in a fresh t.TempDir().
func newHostNeutralRepo(t *testing.T) *hostNeutralRepo {
	t.Helper()
	r := &hostNeutralRepo{t: t, dir: t.TempDir()}
	r.git("init", "-q")
	return r
}

// git runs git in the repository and returns its trimmed stdout, failing
// the test on any error.
func (r *hostNeutralRepo) git(args ...string) string {
	r.t.Helper()
	out, err := RunGit(r.dir, args...)
	if err != nil {
		r.t.Fatalf("throwaway repo: %v", err)
	}
	return strings.TrimSpace(string(out))
}

// write creates rel (slash-separated) in the work tree without tracking it.
func (r *hostNeutralRepo) write(rel string, content []byte) {
	r.t.Helper()
	abs := filepath.Join(r.dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		r.t.Fatalf("throwaway repo: %v", err)
	}
	if err := os.WriteFile(abs, content, 0o644); err != nil {
		r.t.Fatalf("throwaway repo: %v", err)
	}
}

// stage writes rel and tracks it through git add only (it is not committed).
func (r *hostNeutralRepo) stage(rel string, content []byte) {
	r.t.Helper()
	r.write(rel, content)
	r.git("add", "--", rel)
}

// commit commits the index with msg under the placeholder identity, with
// hooks disabled, and returns the new commit's hash. flags (for example
// --allow-empty) go before the message.
func (r *hostNeutralRepo) commit(msg string, flags ...string) string {
	r.t.Helper()
	args := []string{
		"-c", "user.name=" + hostNeutralAuthorName,
		"-c", "user.email=" + hostNeutralAuthorEmail,
		"-c", "core.hooksPath=" + os.DevNull,
		"commit", "-q",
	}
	args = append(append(args, flags...), "-m", msg)
	r.git(args...)
	return r.git("rev-parse", "HEAD")
}

// hostNeutralFixture is one generated forbidden string.
type hostNeutralFixture struct {
	label string // neutral subtest label, never the string itself
	text  string // the mixed-case string to plant
	match string // the part of text the scanner must report as matched
}

// hostNeutralFixturePieces spells each forbidden string (ticket order) with
// split points that differ from hostNeutralFragments, so the generator is
// independent of the scanner's list.
var hostNeutralFixturePieces = [][]string{
	{"c", "sc", "b"},
	{"clau", "de-slac", "k-channel-b", "ots"},
	{"CLA", "UDE_MANAG", "ED_CHANN", "EL"},
	{"perso", "na-iden", "tity"},
	{"per", "sonaK", "ey"},
	{"chann", "els/sl", "ack"},
	{"la", "st-appl", "ied"},
	{"SLA", "CK_STA", "TE_DIR"},
	{"SL", "ACK_BOT_U", "SER_ID"},
	{"pers", "onaSpa", "wnEnv"},
	{"perso", "na-conn", "ections"},
	{"clau", "de-inf", "hub"},
	{"ag", "ent-dir", "ector"},
	{"/tm", "p/clau", "de-"},
	{"d", "gx", "c"},
}

// hostNeutralMixCase alternates the case of letters, upper first, so every
// planted string is mixed case whatever its case in the list.
func hostNeutralMixCase(s string) string {
	var b strings.Builder
	upper := true
	for _, r := range s {
		if unicode.IsLetter(r) {
			if upper {
				r = unicode.ToUpper(r)
			} else {
				r = unicode.ToLower(r)
			}
			upper = !upper
		}
		b.WriteRune(r)
	}
	return b.String()
}

// hostNeutralFixtures returns the 15 forbidden strings followed by the
// prefixed environment-variable form of the first, each in mixed case. It
// fails the test unless the 15 are distinct case-insensitively.
func hostNeutralFixtures(t *testing.T) []hostNeutralFixture {
	t.Helper()
	const want = 15
	seen := map[string]bool{}
	var fx []hostNeutralFixture
	for i, pieces := range hostNeutralFixturePieces {
		s := hostNeutralMixCase(strings.Join(pieces, ""))
		if s == strings.ToLower(s) || s == strings.ToUpper(s) {
			t.Fatalf("forbidden-fixture generator: entry %d is not mixed case: %q", i+1, s)
		}
		seen[strings.ToLower(s)] = true
		fx = append(fx, hostNeutralFixture{label: fmt.Sprintf("pattern-%02d", i+1), text: s, match: s})
	}
	if len(fx) != want || len(seen) != want {
		t.Fatalf("forbidden-fixture generator: %d strings, %d distinct case-insensitively; want %d of each",
			len(fx), len(seen), want)
	}
	// The environment-variable form: the first string, an underscore and a
	// word. Only the leading first string is forbidden.
	head := strings.Join(hostNeutralFixturePieces[0], "")
	env := hostNeutralMixCase(head + "_PERSONA")
	if seen[strings.ToLower(env)] || !strings.EqualFold(env[:len(head)], head) {
		t.Fatalf("forbidden-fixture generator: bad environment-variable form %q", env)
	}
	return append(fx, hostNeutralFixture{label: "env-var-form", text: env, match: env[:len(head)]})
}

// hostNeutralPlant returns five neutral lines with text embedded in the
// given 1-based line.
func hostNeutralPlant(text string, line int) []byte {
	lines := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	lines[line-1] = "value = " + text + ";"
	return []byte(strings.Join(lines, "\n") + "\n")
}

// requireHostNeutralOffenders fails the test unless the scan ran without
// error and reported exactly want, in order.
func requireHostNeutralOffenders(t *testing.T, scan hostNeutralityScan, err error, want ...hostNeutralityOffender) {
	t.Helper()
	if err != nil {
		t.Fatalf("scan could not run: %v", err)
	}
	if !slices.Equal(scan.Offenders, want) {
		show := func(offs []hostNeutralityOffender) string {
			s := make([]string, len(offs))
			for i, o := range offs {
				s[i] = o.String()
			}
			return "[" + strings.Join(s, "; ") + "]"
		}
		t.Fatalf("offenders:\n  got  %s\n  want %s", show(scan.Offenders), show(want))
	}
}

// TestHostNeutralitySelfSensitivity proves in throwaway repositories that
// the scanner reports each forbidden string with its exact location, in
// every covered form and place, and nothing outside the tracked set.
func TestHostNeutralitySelfSensitivity(t *testing.T) {
	fx := hostNeutralFixtures(t)

	type fileCase struct {
		name     string
		path     string // repository-relative, slash-separated
		content  []byte // file content, or the link target when symlink is set
		symlink  bool
		binary   bool   // git must classify the staged file as binary
		scanFrom string // subdirectory to scan from; "" scans from the top
		line     int
		match    string
	}
	var cases []fileCase
	for i, f := range fx {
		line := 1 + i%5
		cases = append(cases, fileCase{
			name: f.label, path: fmt.Sprintf("sub dir/case-%02d.txt", i+1),
			content: hostNeutralPlant(f.text, line), line: line, match: f.match,
		})
	}
	cases = append(cases,
		fileCase{
			name: "binary-file", path: "blob.bin", binary: true,
			content: []byte("\x00\x01\x02\xff\xfe\n\x00\x00head\x00" + fx[7].text + "\x00\x7f\n\x00tail"),
			line:    2, match: fx[7].match,
		},
		fileCase{
			name: "symlink-target", path: "links/pointer", symlink: true,
			content: []byte("../targets/" + fx[3].text), line: 1, match: fx[3].match,
		},
		fileCase{
			name: "scan-from-subdirectory", path: "other/deep.txt", scanFrom: "nested/inner",
			content: hostNeutralPlant(fx[11].text, 2), line: 2, match: fx[11].match,
		},
	)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			repo := newHostNeutralRepo(t)
			if c.symlink {
				abs := filepath.Join(repo.dir, filepath.FromSlash(c.path))
				if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(string(c.content), abs); err != nil {
					t.Fatal(err)
				}
				repo.git("add", "--", c.path)
			} else {
				repo.stage(c.path, c.content)
			}
			if c.binary {
				if got := repo.git("diff", "--cached", "--numstat", "--", c.path); !strings.HasPrefix(got, "-\t-\t") {
					t.Fatalf("premise: git does not treat %s as binary (numstat %q)", c.path, got)
				}
			}
			root := repo.dir
			if c.scanFrom != "" {
				root = filepath.Join(repo.dir, filepath.FromSlash(c.scanFrom))
				if err := os.MkdirAll(root, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			scan, err := scanHostNeutrality(GitRunner{}, root)
			requireHostNeutralOffenders(t, scan, err, hostNeutralityOffender{Path: c.path, Line: c.line, Match: c.match})
		})
	}

	t.Run("commit-message", func(t *testing.T) {
		for _, f := range []hostNeutralFixture{fx[4], fx[13], fx[14]} {
			t.Run(f.label, func(t *testing.T) {
				repo := newHostNeutralRepo(t)
				repo.stage("readme.txt", hostNeutralClean)
				body := "Mentions " + f.text + " in the body."
				hash := repo.commit("Neutral subject\n\nNeutral body line.\n" + body)
				repo.commit("Neutral follow-up", "--allow-empty") // the hit is below HEAD
				scan, err := scanHostNeutrality(GitRunner{}, repo.dir)
				requireHostNeutralOffenders(t, scan, err,
					hostNeutralityOffender{Commit: hash, Line: 4, Text: body, Match: f.match})
				if scan.Commits != 2 {
					t.Errorf("scanned %d commits, want 2", scan.Commits)
				}
			})
		}
	})

	t.Run("linked-worktree", func(t *testing.T) {
		main := newHostNeutralRepo(t)
		main.stage("base.txt", hostNeutralClean)
		subject := "Subject " + fx[12].text
		hash := main.commit(subject)
		linked := &hostNeutralRepo{t: t, dir: filepath.Join(t.TempDir(), "linked")}
		main.git("worktree", "add", "-q", "-b", "side", linked.dir)
		if info, err := os.Lstat(filepath.Join(linked.dir, ".git")); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("premise: linked worktree .git is not a file (%v)", err)
		}
		linked.stage("staged.txt", hostNeutralPlant(fx[5].text, 3))
		commitHit := hostNeutralityOffender{Commit: hash, Line: 1, Text: subject, Match: fx[12].match}

		scan, err := scanHostNeutrality(GitRunner{}, linked.dir)
		requireHostNeutralOffenders(t, scan, err,
			hostNeutralityOffender{Path: "staged.txt", Line: 3, Match: fx[5].match}, commitHit)

		// The main worktree has its own index: it sees the shared commit,
		// not the file staged in the linked worktree.
		scan, err = scanHostNeutrality(GitRunner{}, main.dir)
		requireHostNeutralOffenders(t, scan, err, commitHit)
	})

	t.Run("clean-repo", func(t *testing.T) {
		repo := newHostNeutralRepo(t)
		repo.stage("readme.txt", hostNeutralClean)
		repo.commit("Neutral commit")
		repo.write("notes/untracked.txt", hostNeutralPlant(fx[9].text, 1))
		if got := repo.git("status", "--porcelain", "--untracked-files=all"); got != "?? notes/untracked.txt" {
			t.Fatalf("premise: want only the untracked file in git status, got %q", got)
		}
		scan, err := scanHostNeutrality(GitRunner{}, repo.dir)
		requireHostNeutralOffenders(t, scan, err)
		if scan.TrackedFiles != 1 || scan.Commits != 1 {
			t.Errorf("scanned %d tracked files and %d commits, want 1 and 1", scan.TrackedFiles, scan.Commits)
		}
	})
}

// TestHostNeutralityScanRefusesVacuousPass checks that every condition under
// which the scan cannot see the tracked set is an actionable error, never a
// pass with no offenders.
func TestHostNeutralityScanRefusesVacuousPass(t *testing.T) {
	committed := func(t *testing.T) (*hostNeutralRepo, string) {
		repo := newHostNeutralRepo(t)
		repo.stage("readme.txt", hostNeutralClean)
		return repo, repo.commit("Neutral commit")
	}
	cases := []struct {
		name     string
		setup    func(t *testing.T) (GitRunner, string) // runner and root to scan
		sentinel error                                  // nil when the condition has none
		substr   string                                 // stable, actionable part of the message
	}{
		{
			name: "git-unavailable",
			setup: func(t *testing.T) (GitRunner, string) {
				repo, _ := committed(t)
				return GitRunner{Bin: filepath.Join(t.TempDir(), "no-git-here")}, repo.dir
			},
			sentinel: ErrGitUnavailable, substr: "git executable not found",
		},
		{
			name: "plain-directory",
			setup: func(t *testing.T) (GitRunner, string) {
				dir := t.TempDir()
				if _, err := RunGit(dir, "rev-parse", "--git-dir"); err == nil {
					t.Fatalf("premise: temp dir %s lies inside a git repository; point TMPDIR outside any checkout", dir)
				}
				return GitRunner{}, dir
			},
			sentinel: errHostNeutralNotWorkTree, substr: "not inside a git work tree",
		},
		{
			name: "inside-git-dir",
			setup: func(t *testing.T) (GitRunner, string) {
				repo, _ := committed(t)
				return GitRunner{}, filepath.Join(repo.dir, ".git")
			},
			sentinel: errHostNeutralNotWorkTree, substr: "not inside a git work tree",
		},
		{
			name: "empty-commit-no-tracked-files",
			setup: func(t *testing.T) (GitRunner, string) {
				repo := newHostNeutralRepo(t)
				repo.commit("Empty commit", "--allow-empty")
				return GitRunner{}, repo.dir
			},
			sentinel: errHostNeutralNoTracked, substr: "no tracked files",
		},
		{
			name: "tracked-submodule",
			setup: func(t *testing.T) (GitRunner, string) {
				repo, hash := committed(t)
				repo.git("update-index", "--add", "--cacheinfo", "160000,"+hash+",vendored")
				return GitRunner{}, repo.dir
			},
			substr: "submodule",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g, root := c.setup(t)
			scan, err := scanHostNeutrality(g, root)
			if err == nil {
				t.Fatalf("scan of %s passed (%d offenders, %d tracked files, %d commits); want an error containing %q",
					root, len(scan.Offenders), scan.TrackedFiles, scan.Commits, c.substr)
			}
			if c.sentinel != nil && !errors.Is(err, c.sentinel) {
				t.Errorf("error does not wrap %q: %v", c.sentinel, err)
			}
			if !strings.Contains(err.Error(), c.substr) {
				t.Errorf("error lacks %q: %v", c.substr, err)
			}
		})
	}
}

// TestHostNeutralityGitIsolation shows that hostile global, system and
// environment git settings cannot refuse or alter a throwaway commit or
// change what the scanner sees. It uses t.Setenv, so it
// is never parallel.
func TestHostNeutralityGitIsolation(t *testing.T) {
	hostile := t.TempDir()
	write := func(path string, content []byte, perm os.FileMode) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, content, perm); err != nil {
			t.Fatal(err)
		}
	}
	hooks := filepath.Join(hostile, "hooks")
	template := filepath.Join(hostile, "template")
	failing := []byte("#!/bin/sh\necho hostile hook ran >&2\nexit 1\n")
	for _, dir := range []string{hooks, filepath.Join(template, "hooks")} {
		for _, name := range []string{"pre-commit", "prepare-commit-msg", "commit-msg", "post-commit", "reference-transaction", "post-checkout"} {
			write(filepath.Join(dir, name), failing, 0o755)
		}
	}
	config := []byte(fmt.Sprintf("[core]\n\thooksPath = %s\n[init]\n\ttemplateDir = %s\n"+
		"[commit]\n\tgpgSign = true\n[gpg]\n\tprogram = %s\n"+
		"[user]\n\tname = Hostile Global\n\temail = hostile@example.invalid\n\tuseConfigOnly = true\n"+
		"[log]\n\tshowSignature = true\n",
		hooks, template, filepath.Join(hostile, "no-such-signer")))
	home := filepath.Join(hostile, "home")
	xdg := filepath.Join(hostile, "xdg")
	for _, p := range []string{
		filepath.Join(hostile, "global.gitconfig"),
		filepath.Join(hostile, "system.gitconfig"),
		filepath.Join(home, ".gitconfig"),
		filepath.Join(xdg, "git", "config"),
	} {
		write(p, config, 0o644)
	}
	for k, v := range map[string]string{
		"HOME":                  home,
		"XDG_CONFIG_HOME":       xdg,
		"GIT_CONFIG_GLOBAL":     filepath.Join(hostile, "global.gitconfig"),
		"GIT_CONFIG_SYSTEM":     filepath.Join(hostile, "system.gitconfig"),
		"GIT_CONFIG_NOSYSTEM":   "0",
		"GIT_CONFIG_COUNT":      "1",
		"GIT_CONFIG_KEY_0":      "core.hooksPath",
		"GIT_CONFIG_VALUE_0":    hooks,
		"GIT_CONFIG_PARAMETERS": "'commit.gpgsign'='true'",
		"GIT_DIR":               filepath.Join(hostile, "decoy.git"),
		"GIT_WORK_TREE":         hostile,
		"GIT_INDEX_FILE":        filepath.Join(hostile, "decoy-index"),
		"GIT_AUTHOR_NAME":       "Hostile Env",
		"GIT_AUTHOR_EMAIL":      "env@example.invalid",
		"GIT_COMMITTER_NAME":    "Hostile Env",
		"GIT_COMMITTER_EMAIL":   "env@example.invalid",
		"EMAIL":                 "env@example.invalid",
	} {
		t.Setenv(k, v)
	}

	repo := newHostNeutralRepo(t)
	if _, err := os.Stat(filepath.Join(repo.dir, ".git", "hooks", "pre-commit")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("git init used the hostile hook template (stat: %v)", err)
	}
	repo.stage("tracked.txt", hostNeutralClean)
	hash := repo.commit("Isolated commit")
	identity := hostNeutralAuthorName + " <" + hostNeutralAuthorEmail + ">"
	if got := repo.git("log", "-1", "--format=%an <%ae>%n%cn <%ce>"); got != identity+"\n"+identity {
		t.Errorf("commit identity = %q, want author and committer %q", got, identity)
	}
	if raw := repo.git("cat-file", "commit", hash); strings.Contains(raw, "gpgsig") {
		t.Errorf("commit was signed under hostile config:\n%s", raw)
	}

	f := hostNeutralFixtures(t)[6]
	repo.stage("planted.txt", hostNeutralPlant(f.text, 2))
	scan, err := scanHostNeutrality(GitRunner{}, repo.dir)
	requireHostNeutralOffenders(t, scan, err, hostNeutralityOffender{Path: "planted.txt", Line: 2, Match: f.match})
	if scan.TrackedFiles != 2 || scan.Commits != 1 {
		t.Errorf("scanned %d tracked files and %d commits, want 2 and 1", scan.TrackedFiles, scan.Commits)
	}
}
