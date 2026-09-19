package harness

// Real headless `claude -p` invoker implementing the Epic t1.ou8.1a
// BatchInvoker seam. Runs the repo-local eval-planner skill over the
// entire batch through the Epic t1.ou8.6v PATH-shadowing wrapper.
//
// Amended permission model (probed on CLI 2.1.187 — binding; see Epic
// t1.ou8.y2 body's "Amended permission model"):
//
//   claude -p "/eval-planner input=<abs> output=<abs>" \
//       --permission-mode acceptEdits \
//       --setting-sources project \
//       --allowedTools "Bash(recall:*)"
//
// with:
//   - cwd = repo root (module root, via findModuleRoot in exec.go);
//   - PATH prefixed by the wrapper dir so bare `recall` resolves to the
//     wrapper (the only pre-authorized spelling in the allow rule);
//   - the batch INPUT and OUTPUT temp files live UNDER the repo root
//     (in-cwd) — the harness places them there (see cmd/eval/main.go).
//
// Rationale (probed, all under CLI 2.1.187) for the exact flag choice:
//
//   - `--allowedTools "Bash(recall:*)"` uses the BARE command name
//     `recall`, never an absolute path. The allow rule matches the
//     LITERAL command text the agent typed into Bash: the wrapper is
//     resolved via PATH at exec time, but the rule sees the pre-resolve
//     string. Substituting the wrapper's absolute path would make the
//     rule miss.
//
//   - `--permission-mode acceptEdits` is required because the skill
//     must READ the input file and WRITE the output file. Under the
//     default permission mode with only `Bash(recall:*)` granted the
//     input is unreadable and the output is unwritable — the run still
//     exits 0 (see doc note on exit 0 below), but no output file is
//     produced, which the seam then classifies as ErrBatchOutputMissing.
//
//   - Because acceptEdits automatically accepts in-cwd Write attempts,
//     the harness places both temp files UNDER the repo root; that is
//     why cmd/eval materializes them under test/eval/.batch-tmp/. Out-
//     of-cwd Write remains DENIED under acceptEdits, which is the
//     protective posture we want.
//
//   - We deliberately do NOT grant bare `Read` / `Write`: that would
//     permit arbitrary-path file I/O against SR-8.1's spirit. In-cwd
//     Read needs no grant. In-cwd Write is auto-accepted by
//     acceptEdits. Path-scoped `Write(//abs)` was probed and returns
//     DENIED on 2.1.187, so path-scoping is not an option.
//
//   - Bash-grant scoping is unchanged under acceptEdits: with
//     `Bash(recall:*)` alone the wrapper-resolved `recall` invocations
//     are allowed while unrelated commands (e.g. `ls /`) are DENIED.
//
//   - `--setting-sources project` scopes the invocation to repo-local
//     settings only, so no user- or machine-level `.claude/settings*`
//     leak in and change the effective permission set.
//
// Exit-status semantics (probed): `claude -p` can exit 0 even when the
// permission set denied every meaningful tool call — the CLI just runs
// the model and emits a text answer that says it could not do the
// work. The zero-designation abort (ErrBatchZeroDesignations) or the
// output-missing abort (ErrBatchOutputMissing) are the misconfiguration
// signals; exit 0 by itself is NOT. Nonzero exits are still surfaced as
// invoker errors.
//
// Timeout ownership: the batch seam owns the SR-11.1 deadline via the
// ctx it hands to Invoke. This invoker MUST NOT add a second timeout
// layer. It honors ctx cancellation through exec.CommandContext.
//
// Env: the invoker copies the process env and prefixes PATH with the
// wrapper dir (via the pathEnv value returned by MaterializeWrapper).
// It NEVER reads ANTHROPIC_API_KEY / ANTHROPIC_BASE_URL /
// ANTHROPIC_MODEL. The signed-in Enterprise Claude login is the sole
// credential path (SR-2.3).

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// ClaudeInvoker is the production BatchInvoker: it runs `claude -p` on
// the repo-local eval-planner skill for the entire batch under the
// Epic t1.ou8.y2 pinned permission model.
//
// Construct with NewClaudeInvoker. All fields are set at construction;
// Invoke has no side-configurable state.
type ClaudeInvoker struct {
	// claudeBin is the command name/path used to launch the CLI. In
	// production this is the bare string "claude" (resolved through the
	// invoker's PATH); tests may override to a stub. It is NOT one of
	// the flag-choice pins — it is just the argv[0] token.
	claudeBin string
	// repoRoot is the absolute path to the repo root (cwd for the
	// spawned process). Discovered via findModuleRoot in exec.go.
	repoRoot string
	// pathEnv is the PATH value the CLI process sees. Callers pass the
	// value MaterializeWrapper returned, i.e. wrapperDir first followed
	// by the inherited PATH. See wrapper.go.
	pathEnv string
}

// NewClaudeInvoker constructs a ClaudeInvoker for the given wrapper-
// first PATH. The cwd is discovered from the current working directory
// (walking up to go.mod, mirroring BuildRecallBinary's precedent).
//
// pathEnv must be the value returned by MaterializeWrapper: wrapper
// dir first, then the inherited PATH. Empty pathEnv is rejected —
// without the wrapper on PATH the bare `recall` allow-rule would
// resolve to the user's real binary, defeating SR-8 isolation.
func NewClaudeInvoker(pathEnv string) (*ClaudeInvoker, error) {
	if strings.TrimSpace(pathEnv) == "" {
		return nil, fmt.Errorf("harness: NewClaudeInvoker: pathEnv is empty (wrapper dir must be first)")
	}
	root, err := findModuleRoot()
	if err != nil {
		return nil, fmt.Errorf("harness: NewClaudeInvoker: %w", err)
	}
	return &ClaudeInvoker{
		claudeBin: "claude",
		repoRoot:  root,
		pathEnv:   pathEnv,
	}, nil
}

// Name identifies this backend for Report.PlannerBackend.
func (c *ClaudeInvoker) Name() string { return "eval-planner" }

// InvokerCommand is the fully-constructed shape of the process the
// invoker will spawn, exposed BEFORE start so hermetic tests can
// assert on it without actually launching claude.
//
// The zero value is not meaningful; it is only produced by
// BuildCommand.
type InvokerCommand struct {
	// Path is the argv[0] path the OS will exec. For a bare command
	// name it is the same as Argv[0]; PATH resolution happens at
	// spawn time.
	Path string
	// Argv is the full argument vector INCLUDING argv[0]. Tests assert
	// on this to confirm the pinned flag list is present and in the
	// pinned order.
	Argv []string
	// Dir is the cwd the process will run in. Must equal the repo root
	// (in-cwd input/output permission model).
	Dir string
	// Env is the environment the process will see. Tests assert that
	// PATH is present and wrapper-dir-first, and that no ANTHROPIC_*
	// variable is present unless the outer process env already
	// contained it (this invoker never introduces one).
	Env []string
}

// BuildCommand is the construction seam for the hermetic invoker test.
// It returns exactly the InvokerCommand that Invoke would spawn for
// the given input/output paths, without spawning anything.
//
// The Test Writer builds against this signature: given a ClaudeInvoker
// and a (inputPath, outputPath) pair, BuildCommand must return the
// Path, Argv, Dir, and Env that would be handed to exec.CommandContext.
func (c *ClaudeInvoker) BuildCommand(inputPath, outputPath string) InvokerCommand {
	// Pinned argv (see file header rationale). The prompt argument is
	// a SINGLE Bash-quoted token containing the slash-command and the
	// two whitespace-delimited key=value arguments; the CLI hands the
	// text after the slash-command to the skill as $ARGUMENTS.
	prompt := fmt.Sprintf("/eval-planner input=%s output=%s", inputPath, outputPath)
	argv := []string{
		c.claudeBin,
		"-p", prompt,
		"--permission-mode", "acceptEdits",
		"--setting-sources", "project",
		"--allowedTools", "Bash(recall:*)",
	}

	// Env: inherit process env, then overwrite PATH with the wrapper-
	// first value. We iterate os.Environ() once, filter out any
	// existing PATH entry, and append our PATH last so a duplicate
	// key can never leave the wrong value winning (exec passes the
	// slice verbatim; last-write-wins in most libc getenv semantics
	// but portability calls for a single entry).
	//
	// We deliberately do NOT read or set ANTHROPIC_API_KEY /
	// ANTHROPIC_BASE_URL / ANTHROPIC_MODEL. Whatever the outer process
	// env has for those is passed through unchanged (typically unset
	// on the smoke host — see Epic body SR-2.3).
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if key == "PATH" {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "PATH="+c.pathEnv)

	return InvokerCommand{
		Path: c.claudeBin,
		Argv: argv,
		Dir:  c.repoRoot,
		Env:  env,
	}
}

// Invoke runs `claude -p` for the eval-planner skill once, honoring
// ctx cancellation. Launch failures and nonzero exits are returned as
// errors (surfaced by the batch seam as ErrBatchInvokerFailed). A
// clean exit with a missing or bad output file is NOT this method's
// concern — the batch seam classifies that via SR-7
// (ErrBatchOutputMissing / ErrBatchOutputUnparseable /
// ErrBatchZeroDesignations). See file header on exit 0 semantics.
func (c *ClaudeInvoker) Invoke(ctx context.Context, inputPath, outputPath string) error {
	spec := c.BuildCommand(inputPath, outputPath)

	// exec.CommandContext honors ctx cancellation (kill on Done). We
	// deliberately do NOT wrap ctx in a second WithTimeout here — the
	// SR-11.1 deadline is applied by the batch seam.
	cmd := exec.CommandContext(ctx, spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	// Pass stdout/stderr through so the operator can see the CLI's
	// transcript in real time during the live smoke run. The output
	// file is the only structured contract; stdio is human-facing.
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("harness: claude -p eval-planner: %w", err)
	}
	return nil
}
