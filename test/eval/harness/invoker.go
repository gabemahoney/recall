package harness

// Real headless `claude -p` invoker implementing the
// BatchInvoker seam. Runs the repo-local eval-planner skill over the
// entire batch through the PATH-shadowing wrapper.
//
// Amended permission model (probed on CLI 2.1.187 — binding), plus the model pin and
// stream-json guard (probed on CLI 2.1.280):
//
//   claude -p "/eval-planner input=<abs> output=<abs>" \
//       --permission-mode acceptEdits \
//       --setting-sources project \
//       --allowedTools "Bash(recall:*)" \
//       --disallowedTools "Bash(head:*)" \
//       --append-system-prompt "<bare-recall command policy>" \
//       --model claude-sonnet-5 \
//       --output-format stream-json \
//       --verbose
//
// with:
//   - cwd = repo root (module root, via findModuleRoot in exec.go);
//   - PATH prefixed by the wrapper dir so bare `recall` resolves to the
//     wrapper (the only pre-authorized spelling in the allow rule);
//   - the batch INPUT and OUTPUT temp files live UNDER the repo root
//     (in-cwd) — the harness places them there (see cmd/eval/main.go).
//
// Rationale for the exact flag choice (permission probes: CLI 2.1.187):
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
//     permit arbitrary-path file I/O outside the intended workspace scope. In-cwd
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
//   - `--disallowedTools "Bash(head:*)"` denies the observed truncation
//     pipeline (probed on CLI 2.1.309), but not arbitrary compound recall
//     commands. The transcript guard rejects unrecovered violations; a
//     single head -c pipeline can recover through a successful plain query.
//
//   - `--append-system-prompt` reinforces the command policy because skill
//     instructions alone still produced pipelines. Appending preserves the
//     CLI's native system prompt; the transcript guard remains authoritative.
//
//   - `--model` pins the planner model (PlannerModel). Without it the
//     model is whatever the CLI defaults to for the signed-in account:
//     `--setting-sources project` drops any user-level `model` setting,
//     `make eval-live` unsets ANTHROPIC_MODEL, and the skill declares no
//     `model:`. On CLI 2.1.280 that default resolved to
//     `claude-sonnet-5-5[1m]`, a model missing from the CLI's own model
//     table (it logs `[claude-code:unrecognized_model]`), and it can
//     change between runs, hosts and CLI releases without notice, so
//     live grades were not comparable. See PlannerModel for the choice.
//
//   - `--output-format stream-json --verbose` makes stdout a JSON event
//     stream the invoker parses after the run (see invoker_guard.go):
//     the init event names the model the CLI resolved, and the
//     permission_denied events and the result event's
//     permission_denials name every tool call the permission model
//     refused. The invoker prints the planner's closing text answer to
//     stdout, as the default text output did.
//
// Exit-status semantics (probed): `claude -p` can exit 0 even when the
// permission set denied every meaningful tool call — the CLI just runs
// the model and emits a text answer that says it could not do the
// work. Exit 0 by itself is NOT a success signal. Nonzero exits are
// surfaced as invoker errors, annotated with the result event's
// subtype, errors and result text when the CLI wrote one (CLI 2.1.280
// reports login, entitlement and execution failures in its errors
// field; see plannerRunError). After a clean exit the invoker runs the
// planner guard (CheckPlannerTranscript): a run whose model is not the
// pinned one, whose model the CLI does not recognize, that ended in
// error, or has unrecovered tool denials or Bash violations is returned
// as an error wrapping ErrPlannerDegraded, which the seam surfaces as
// ErrBatchInvokerFailed. A degraded planner can still write a valid
// output file (every exploration call was denied, the
// planner guessed all 26 designations, and eval-live passed), so the
// seam's output-missing and zero-designation aborts alone do not catch
// it.
//
// Timeout ownership: the batch seam owns the deadline via the
// ctx it hands to Invoke. This invoker MUST NOT add a second timeout
// layer. It honors ctx cancellation through exec.CommandContext. (Its
// cmd.WaitDelay only bounds how long Wait drains the captured stdout
// and stderr pipes after the CLI has exited or been killed; it never
// limits the run itself. A drain overrun after the CLI exited 0 counts
// as a clean exit; see pipeDrainOverrun.)
//
// Env: the invoker copies the process env and prefixes PATH with the
// wrapper dir (via the pathEnv value returned by MaterializeWrapper).
// It NEVER reads the Anthropic API key / base URL / model env vars.
// The signed-in Enterprise Claude login is the sole credential path.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// PlannerModel is the Claude model the eval planner runs on, passed as
// `--model` so the planner never depends on the CLI's account default
// (see the file header).
//
// Why this ID: the eval has always planned on a Sonnet (the deleted
// Anthropic planner backend defaulted to claude-sonnet-4-6, and the
// unpinned CLI default this pin replaces was also a Sonnet), and
// claude-sonnet-5 is the newest Sonnet ID that CLI 2.1.280 recognizes.
// It is not the newest Sonnet: the unpinned default,
// claude-sonnet-5-5[1m], is newer and the API served it (as
// claude-sonnet-5-5), but CLI 2.1.280 logs
// `[claude-code:unrecognized_model]` for it, which the planner guard
// fails. Re-check this pin whenever the CLI is upgraded. Changing it
// changes live grades: record a fresh eval-live baseline when you do.
const PlannerModel = "claude-sonnet-5"

// plannerPipeDrain is cmd.WaitDelay for the planner process: how long
// Wait keeps draining the captured stdout/stderr pipes after the CLI
// exits or ctx kills it, in case a leftover child still holds them
// open. It is not a run timeout (the seam owns that).
const plannerPipeDrain = 30 * time.Second

// ClaudeInvoker is the production BatchInvoker: it runs `claude -p` on
// the repo-local eval-planner skill for the entire batch under the
// pinned permission model.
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
	// pipeDrain is cmd.WaitDelay for the planner process.
	// NewClaudeInvoker sets plannerPipeDrain; tests may shorten it to
	// exercise a drain overrun without waiting 30s.
	pipeDrain time.Duration
}

// NewClaudeInvoker constructs a ClaudeInvoker for the given wrapper-
// first PATH. The cwd is discovered from the current working directory
// (walking up to go.mod, mirroring BuildRecallBinary's precedent).
//
// pathEnv must be the value returned by MaterializeWrapper: wrapper
// dir first, then the inherited PATH. Empty pathEnv is rejected —
// without the wrapper on PATH the bare `recall` allow-rule would
// resolve to the user's real binary, defeating isolation.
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
		pipeDrain: plannerPipeDrain,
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
	// PATH is present and wrapper-dir-first. This invoker never
	// introduces an Anthropic API env variable; the process env is
	// passed through otherwise unmodified.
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
		"--disallowedTools", "Bash(head:*)",
		"--append-system-prompt", "Use exactly one bare recall command per Bash tool call. Run additional recall commands in separate tool calls. Never pipe, redirect, or use compound shell commands or output processing. Limit fresh query results with --k instead.",
		"--model", PlannerModel,
		"--output-format", "stream-json",
		"--verbose",
	}

	// Env: inherit process env, then overwrite PATH with the wrapper-
	// first value. We iterate os.Environ() once, filter out any
	// existing PATH entry, and append our PATH last so a duplicate
	// key can never leave the wrong value winning (exec passes the
	// slice verbatim; last-write-wins in most libc getenv semantics
	// but portability calls for a single entry).
	//
	// We deliberately do NOT read or set the Anthropic API key, base
	// URL, or model env vars. Whatever the outer process env has for
	// those is passed through unchanged (typically unset on the smoke
	// host). The model comes from the --model
	// flag above, which the CLI ranks above an inherited model env var.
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
// ctx cancellation and returning recovered-call metadata on success.
// Launch failures and nonzero exits (annotated with
// the CLI's own account of the failure by plannerRunError) and a
// degraded planner run (CheckPlannerTranscript; error wraps
// ErrPlannerDegraded) are returned as errors, surfaced by the batch
// seam as ErrBatchInvokerFailed. A CLI that exited 0 but left its
// pipes held open past the drain delay counts as a clean exit
// (pipeDrainOverrun) and goes to the guard. A clean, healthy run with
// a missing or bad output file is NOT this method's concern — the
// batch seam classifies that as (ErrBatchOutputMissing /
// ErrBatchOutputUnparseable / ErrBatchZeroDesignations). See file
// header on exit 0 semantics.
func (c *ClaudeInvoker) Invoke(ctx context.Context, inputPath, outputPath string) (PlannerRunReport, error) {
	spec := c.BuildCommand(inputPath, outputPath)

	// exec.CommandContext honors ctx cancellation (kill on Done). We
	// deliberately do NOT wrap ctx in a second WithTimeout here — the
	// deadline is applied by the batch seam.
	cmd := exec.CommandContext(ctx, spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	// Stdout is the stream-json event stream: capture it for the guard
	// and print the planner's closing answer afterwards. Stderr still
	// reaches the operator in real time, and is captured too because
	// the CLI writes its unrecognized-model marker there.
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = io.MultiWriter(os.Stderr, &stderr)
	cmd.WaitDelay = c.pipeDrain

	runErr := cmd.Run()
	// A process the CLI started can outlive it and hold the inherited
	// pipes open, so Wait gives up draining them after WaitDelay with
	// exec.ErrWaitDelay even though the CLI exited 0. The CLI finished
	// on its own, so that is a clean exit and the guard decides. (A CLI
	// that ctx killed did not exit 0, and the seam classifies a fired
	// deadline as ErrBatchTimeout whatever Invoke returns.)
	if pipeDrainOverrun(runErr, cmd.ProcessState != nil && cmd.ProcessState.Success()) {
		fmt.Fprintf(os.Stderr,
			"eval-planner: warning: the claude CLI exited 0, but a process it left running still held its output open %s later; ignoring any later output and checking what was captured\n",
			cmd.WaitDelay)
		runErr = nil
	}
	tr := ParsePlannerTranscript(stdout.Bytes(), stderr.Bytes())
	if tr.Result != "" {
		fmt.Fprintln(os.Stdout, tr.Result)
	}
	if runErr != nil {
		return PlannerRunReport{}, fmt.Errorf("harness: claude -p eval-planner: %w", plannerRunError(runErr, tr))
	}
	if err := CheckPlannerTranscript(tr, PlannerModel); err != nil {
		return PlannerRunReport{}, fmt.Errorf("harness: claude -p eval-planner: %w", err)
	}
	report := PlannerRunReport{ProtocolSlips: len(tr.ProtocolSlips)}
	fmt.Fprintf(os.Stdout, "eval-planner: model %s, CLI session %s, protocol slips: %d (recovered by successful plain queries)\n",
		tr.InitModels[0], tr.SessionID, report.ProtocolSlips)
	return report, nil
}
