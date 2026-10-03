package testkit

// Hermetic git runner (SR-18.2).
//
// Every git call a test makes, against the real repository or a throwaway
// one, must behave the same on every machine. Developer machines carry
// global git config, global hooks and identity enforcement that can refuse
// a commit, rewrite its message, change log output or redirect the call to
// another repository. GitRunner removes all of that from the child process:
//
//   - System config is ignored (GIT_CONFIG_NOSYSTEM=1) and so are system
//     attributes (GIT_ATTR_NOSYSTEM=1).
//   - Global config is ignored (GIT_CONFIG_GLOBAL=/dev/null; needs git
//     2.32 or newer). That also drops any globally configured identity,
//     hooks path, include, or alias.
//   - Hooks are disabled: core.hooksPath=/dev/null is injected as
//     command-scope config through GIT_CONFIG_COUNT, which outranks every
//     config file, the repository's own included.
//   - Every inherited GIT_* variable is dropped, so nothing can redirect
//     the call (git dir, work tree, index file, object store, common dir),
//     inject config, or supply an author or committer identity. EMAIL, the
//     last identity fallback git reads from the environment, is dropped too.
//   - Prompts are disabled (GIT_TERMINAL_PROMPT=0) so a call can never
//     hang waiting on a terminal.
//
// The settings travel in the child's environment, not in argv, so a caller
// that runs git indirectly (for example a build that stamps VCS info) can
// apply the same isolation with HermeticGitEnv.
//
// Per-call config is passed as ordinary leading git options, for example
// Run(dir, "-c", "user.name=Example", "-c", "user.email=a@example.invalid",
// "-c", "core.hooksPath=/dev/null", "commit", "-m", msg). Command-line -c
// values outrank the environment-injected ones.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// ErrGitUnavailable is wrapped by every error GitRunner returns when the git
// executable cannot be found. Callers test for it with errors.Is; tests must
// treat it as a failure, never as a reason to skip.
var ErrGitUnavailable = errors.New("git executable not found")

// GitRunner runs git with global and system config, hooks, identity
// settings and redirecting environment variables neutralised. The zero
// value runs "git" from PATH.
type GitRunner struct {
	// Bin is the git executable: a bare name resolved on PATH, or a path.
	// Empty means "git". Setting it to a name that does not resolve makes
	// git unavailable for this runner only, without touching the process
	// environment or any other test.
	Bin string
}

// RunGit runs git through the zero-value GitRunner. See GitRunner.Run.
func RunGit(dir string, args ...string) ([]byte, error) {
	return GitRunner{}.Run(dir, args...)
}

// Run runs git with args in dir and returns its stdout unmodified, so
// NUL-delimited output (-z) stays intact. Stdin is empty. If git cannot be
// found the error wraps ErrGitUnavailable. If git runs and fails, the error
// wraps the *exec.ExitError and carries git's stderr; stdout gathered so far
// is still returned.
func (g GitRunner) Run(dir string, args ...string) ([]byte, error) {
	bin := g.Bin
	if bin == "" {
		bin = "git"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		return nil, fmt.Errorf("%w: resolving %q: %v; install git or put it on PATH", ErrGitUnavailable, bin, err)
	}
	cmd := exec.Command(path, args...)
	cmd.Dir = dir
	cmd.Env = HermeticGitEnv(os.Environ())
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.Bytes(), fmt.Errorf("git %s (in %s): %w: %s",
			strings.Join(args, " "), dir, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// HermeticGitEnv returns base (typically os.Environ()) with every GIT_*
// variable and EMAIL removed and the hermetic git settings appended. The
// result is what GitRunner gives its child; assign it to the Env of any
// other subprocess that runs git indirectly to isolate it the same way.
func HermeticGitEnv(base []string) []string {
	env := make([]string, 0, len(base)+8)
	for _, kv := range base {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "GIT_") || name == "EMAIL" {
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=core.hooksPath",
		"GIT_CONFIG_VALUE_0="+os.DevNull,
	)
}
