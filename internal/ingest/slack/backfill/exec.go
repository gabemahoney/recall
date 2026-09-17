// Package backfill is the Slack backfill implementation: a subprocess
// driver for the slackdump exporter plus a tolerant walker of the archive
// slackdump writes. It sits alongside internal/ingest/slack (the tail /
// mapping scaffold) so both paths share MapNewMessage and Config seams.
//
// # AGPL containment
//
// slackdump is AGPL-licensed. Recall's boundary with it is PURE PROCESS
// EXEC: this package builds argument vectors, spawns the binary, and
// parses the files it drops on disk. No slackdump Go package is ever
// imported by recall — go.mod and every import in this tree are auditable
// with `grep slackdump`; the only matches should be strings (binary name,
// error messages, this comment). Linking slackdump would put recall on
// the wrong side of the AGPL boundary, which is why the seam is a
// subprocess rather than a library call.
//
// # Runner seam
//
// Runner is an interface so unit tests can fake the export without
// requiring a real slackdump binary on the test host. The production
// implementation is ExecRunner; tests hand the coordinator a
// FakeRunner (or any struct that implements Runner) whose Export writes
// canned JSON into a temp directory.
package backfill

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// DefaultBinaryName is the executable name looked up on PATH when the
// caller does not supply an absolute path. Kept as a constant so a
// future rename (or an alternate wrapper script) is a one-line change.
const DefaultBinaryName = "slackdump"

// StagingDirName is the subdirectory beneath the state directory that
// holds per-channel export trees. Isolating exports under a fixed name
// gives operators a single path to clean up after a bad run and keeps
// the state directory's top level readable.
const StagingDirName = "slack-backfill"

// ChannelExport describes the on-disk location of a completed export for
// one channel. Root is a directory containing the slackdump export tree
// (whatever shape slackdump emits — the parser is deliberately tolerant
// so a format change does not break the driver).
type ChannelExport struct {
	// ChannelID echoes the input so a caller iterating channels can pair
	// the result with the request without threading state.
	ChannelID string
	// Root is the absolute path to the per-channel staging directory.
	// Callers pass it to WalkExport (parser.go). The runner OWNS this
	// directory: it clears any prior contents before spawning slackdump
	// so a crashed prior run does not leak stale files into the parse.
	Root string
}

// Runner is the subprocess seam. Export runs one slackdump invocation
// scoped to a single channel and returns the staging directory the
// caller should hand to the parser.
//
// Implementations MUST:
//   - Return a structured ExecError on non-zero exit that carries the
//     stderr bytes verbatim.
//   - Fail cleanly (not panic) when the configured binary is missing.
//   - Scope every export to its own directory so a partial failure on
//     channel A does not corrupt a previously-successful export of B.
type Runner interface {
	Export(ctx context.Context, channelID string) (ChannelExport, error)
}

// ExecRunner is the production Runner. It shells out to slackdump per
// channel and writes the export into a per-channel staging area under
// the state directory.
//
// Zero-value ExecRunner is not usable; construct with NewExecRunner so
// the state directory and binary resolution happen once at wiring time
// rather than once per Export call.
type ExecRunner struct {
	// binary is the resolved path to the slackdump executable. Resolved
	// at construction so a missing binary surfaces at wiring rather than
	// at the first channel export (which could be minutes into a
	// long-running coordinator loop).
	binary string
	// stagingRoot is the parent of every per-channel export directory.
	// Always <stateDir>/slack-backfill.
	stagingRoot string
	// token is the Slack bot token slackdump authenticates with. Passed
	// via SLACK_TOKEN in the child environment so it never appears on
	// the process's command line (visible to any user who can read
	// /proc/<pid>/cmdline). Empty means "inherit whatever the parent
	// environment provides" — useful for a dev harness that has its own
	// slackdump config; production wiring always sets it.
	token string
	// extraArgs lets the wiring add slackdump flags (e.g. workspace
	// selectors) without a struct-shape change per option. Applied
	// BEFORE the channel-scoped positional args so slackdump's own flag
	// parser sees them.
	extraArgs []string
}

// ExecRunnerConfig is the wiring-time input to NewExecRunner.
type ExecRunnerConfig struct {
	// BinaryPath, when non-empty, is used as-is (no PATH lookup). When
	// empty, os/exec.LookPath("slackdump") resolves the executable. The
	// path-first / PATH-fallback order gives operators an escape hatch
	// (install slackdump anywhere, name the path in config) without
	// requiring one for the common case.
	BinaryPath string
	// StateDir is the recall state directory. The per-channel staging
	// area is created under <StateDir>/slack-backfill. Required.
	StateDir string
	// Token is the Slack bot token passed to slackdump via env var
	// (SLACK_TOKEN). Optional — see ExecRunner.token.
	Token string
	// ExtraArgs are appended before the channel positional arg (see
	// ExecRunner.extraArgs). Optional.
	ExtraArgs []string
}

// NewExecRunner resolves the binary path (with PATH fallback), ensures
// the staging root exists, and returns a Runner ready to Export. A
// missing binary produces a clear error: this is one of the two "clear
// error" acceptance criteria for the AGPL-boundary driver (the other is
// stderr-including error on non-zero exit).
func NewExecRunner(cfg ExecRunnerConfig) (*ExecRunner, error) {
	if strings.TrimSpace(cfg.StateDir) == "" {
		return nil, errors.New("backfill.NewExecRunner: StateDir is required")
	}
	binary := strings.TrimSpace(cfg.BinaryPath)
	if binary == "" {
		p, err := exec.LookPath(DefaultBinaryName)
		if err != nil {
			return nil, fmt.Errorf("backfill.NewExecRunner: %s not found on PATH (set BinaryPath to override): %w",
				DefaultBinaryName, err)
		}
		binary = p
	} else {
		// A configured absolute path must exist and be executable; we
		// stat rather than blindly trust so the misconfiguration
		// surfaces once at wiring rather than repeatedly per channel.
		if _, err := os.Stat(binary); err != nil {
			return nil, fmt.Errorf("backfill.NewExecRunner: BinaryPath %q: %w", binary, err)
		}
	}
	stagingRoot := filepath.Join(cfg.StateDir, StagingDirName)
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		return nil, fmt.Errorf("backfill.NewExecRunner: create staging root %q: %w", stagingRoot, err)
	}
	return &ExecRunner{
		binary:      binary,
		stagingRoot: stagingRoot,
		token:       cfg.Token,
		extraArgs:   append([]string(nil), cfg.ExtraArgs...),
	}, nil
}

// ExecError is the structured non-zero-exit failure. It carries the
// stderr bytes verbatim so an operator can diagnose the run without
// having to re-invoke slackdump interactively. Wrapping the underlying
// exec error preserves errors.Is/As on *exec.ExitError.
type ExecError struct {
	// Binary is the resolved path that was invoked.
	Binary string
	// Args is the full argument vector (excluding the binary itself).
	Args []string
	// ExitCode is the child's exit status. Zero when the process did
	// not exit cleanly at all (signal, spawn failure) — check Err.
	ExitCode int
	// Stderr is the captured stderr output. May contain multiple lines
	// separated by newlines. Not truncated: a large-but-honest stderr
	// is more useful for diagnosis than an eliding one.
	Stderr string
	// Err is the underlying error from os/exec.
	Err error
}

// Error formats a single-line summary suitable for a log line. The full
// stderr is included but joined into one line so callers writing to a
// structured logger get the whole context without needing to reach into
// the struct fields. Callers that want the raw stderr can type-assert.
func (e *ExecError) Error() string {
	stderr := strings.TrimSpace(e.Stderr)
	if stderr == "" {
		stderr = "(no stderr)"
	}
	return fmt.Sprintf("slackdump exec failed (binary=%s exit=%d): %s | stderr: %s",
		e.Binary, e.ExitCode, e.Err, stderr)
}

// Unwrap exposes the underlying os/exec error so errors.Is(err,
// context.Canceled) or an *exec.ExitError type-assertion still works
// through the wrapper.
func (e *ExecError) Unwrap() error { return e.Err }

// Export exports one channel. The staging directory is recreated fresh
// on every call so a prior crashed run cannot leak files into the new
// export. On non-zero exit the caller gets a *ExecError with the full
// stderr text; on a missing/rejected binary the caller gets a plain
// error whose message names the binary.
func (r *ExecRunner) Export(ctx context.Context, channelID string) (ChannelExport, error) {
	if r == nil {
		return ChannelExport{}, errors.New("backfill.ExecRunner.Export: nil runner")
	}
	if strings.TrimSpace(channelID) == "" {
		return ChannelExport{}, errors.New("backfill.ExecRunner.Export: channelID is required")
	}
	// Per-channel staging. Recreate the directory on every call: leaving
	// stale files behind would let the tolerant parser silently pick up
	// content from a prior partial run. The staging is scoped per
	// channel, so removing channel A's directory does not touch channel
	// B — a failed A leaves prior successful B state untouched.
	channelDir := filepath.Join(r.stagingRoot, sanitizeChannelID(channelID))
	if err := os.RemoveAll(channelDir); err != nil {
		return ChannelExport{}, fmt.Errorf("backfill.ExecRunner.Export: reset staging %q: %w", channelDir, err)
	}
	if err := os.MkdirAll(channelDir, 0o755); err != nil {
		return ChannelExport{}, fmt.Errorf("backfill.ExecRunner.Export: create staging %q: %w", channelDir, err)
	}

	args := buildExportArgs(r.extraArgs, channelDir, channelID)
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, r.binary, args...)
	cmd.Dir = channelDir
	cmd.Stderr = &stderr
	// Discard stdout: slackdump's user-facing progress output is
	// irrelevant to recall; the meaningful output is the file tree it
	// writes into channelDir.
	cmd.Stdout = nil
	// Inherit the parent environment so operator-configured
	// SLACK_* variables (workspace URL, cookie for enterprise, etc.)
	// reach slackdump without recall having to enumerate them. Overlay
	// SLACK_TOKEN when the wiring provided one.
	cmd.Env = os.Environ()
	if r.token != "" {
		cmd.Env = append(cmd.Env, "SLACK_TOKEN="+r.token)
	}

	if err := cmd.Run(); err != nil {
		exitCode := -1
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			exitCode = ee.ExitCode()
		}
		return ChannelExport{}, &ExecError{
			Binary:   r.binary,
			Args:     args,
			ExitCode: exitCode,
			Stderr:   stderr.String(),
			Err:      err,
		}
	}
	return ChannelExport{ChannelID: channelID, Root: channelDir}, nil
}

// StagingRoot exposes the parent of every per-channel export directory.
// Coordinator wiring uses it for operator-facing log lines and for the
// crash-recovery invariant test (a leftover staging dir from a prior
// run is expected and safe).
func (r *ExecRunner) StagingRoot() string {
	if r == nil {
		return ""
	}
	return r.stagingRoot
}

// buildExportArgs assembles the argument vector for one channel export.
// Kept as a pure function so tests can assert the shape without spawning
// a process. The slackdump `export` subcommand takes an output-directory
// flag and one-or-more channel selectors; we pass exactly one channel
// per invocation because the coordinator's mark-per-channel discipline
// requires per-channel exit signal.
func buildExportArgs(extra []string, outDir, channelID string) []string {
	// -o <dir>: output directory. slackdump's export subcommand accepts
	// this as the destination for the archive tree.
	args := []string{"export", "-o", outDir}
	args = append(args, extra...)
	args = append(args, channelID)
	return args
}

// sanitizeChannelID keeps the staging path a valid filename regardless
// of what a caller passes as a channel ID. Slack channel IDs are
// alphanumeric today (Cxxxxxxxx / Gxxxxxxxx), but the coordinator's
// listing seam may hand us anything, and a path-traversing "../" would
// let a bogus ID escape the staging root. Replace anything outside a
// conservative allow-list with '_'.
func sanitizeChannelID(id string) string {
	var b strings.Builder
	b.Grow(len(id))
	for _, r := range id {
		switch {
		case r >= 'A' && r <= 'Z',
			r >= 'a' && r <= 'z',
			r >= '0' && r <= '9',
			r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "_"
	}
	return b.String()
}
