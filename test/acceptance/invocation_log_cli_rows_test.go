package acceptance

// CLI invocation-log ROW-CONTENT acceptance over the real recall binary
// (SRD t1.pss.22 SR-8.1 first bullet + user AC; Bee b.d9w Epic t1.d9w.i8,
// Task t2.d9w.i8.jx, subtask t3.d9w.i8.jx.12). The funnel write in
// cmd/recall/main.go (Execute → recordCLIRejection) is the sole CLI write
// site; this file is its positive-coverage witness: each rejection shape,
// run through the REAL binary as a subprocess with the invocation log forced
// ON, produces EXACTLY ONE correctly-populated invocation_log row, and a
// successful command produces ZERO.
//
// # Scope (and what this file is deliberately NOT)
//
// This file asserts ROW CONTENT: for each rejection shape it reads the
// invocation_log through testkit.ReadInvocationLogStateDir and asserts the
// surface (core.SurfaceCLI), the rejection class (core.RejectionCLIParse /
// core.RejectionCLIValidation), the raw_input (a JSON string array equal to
// the verbatim post-binary argv), the error_text (the exact message printed
// after the "recall: " prefix), and that tool_name is SQL NULL for every CLI
// row.
//
// It does NOT pin the operator-visible stderr BYTES — the exact "recall: <err>"
// text, the usage-block augmentation split, and the exit code are the property
// of the sibling mechanism-pin file cmd/recall/rejection_byte_identity_test.go
// (t3.d9w.4i.1q.qv). That file drives Execute in-process and asserts byte-exact
// stderr/stdout/exit; this file drives the real binary and asserts the row the
// write site persisted. The two do not duplicate: byte-identity there, row
// content here. The error_text assertions below DERIVE the expected text from
// this run's own captured stderr (first line after the prefix, usage block
// excluded) rather than re-pinning the message string, so a message wording
// change is a byte-identity concern for the sibling, not a break here.
//
// # Shared raw-exec invocation helper
//
// runRecallCLI (below, package-level, documented as SHARED) is the raw-exec
// scaffolding the three sibling CLI subtasks reuse: it runs the real recall
// binary once with a given env and argv and captures the exit code plus the
// FULL stdout and stderr. The zero-rows and byte-identity CLI siblings written
// next build on it rather than re-rolling an exec.Command. It layers on the
// serve_lifecycle_test.go scaffolding (requireRecallBin, prepareStateDir,
// exitCode) and the fake-tier serveEnv() base; each call appends
// config.QueryLogEnvVar=config.QueryLogOn LAST so the os/exec KEY=VALUE
// last-wins rule forces the invocation log ON regardless of the developer
// shell's posture (mirrors query_log_off_switch_test.go's last-wins env note).

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// recallCLIResult is the captured outcome of one raw-exec recall run: the
// process exit code and the FULL stdout and stderr streams. Shared with the
// sibling CLI files so their assertions read the same shape.
type recallCLIResult struct {
	exitCode int
	stdout   string
	stderr   string
}

// runRecallCLI is the SHARED raw-exec invocation helper for the CLI
// invocation-log subtasks. It runs the real recall binary once against
// stateDir with the given post-binary argv (the args as an operator would type
// after `recall`), and returns the exit code plus the complete stdout and
// stderr.
//
// The child env is the fake-tier serveEnv() base (so a browse query resolves
// its embedder against the self-contained fake tier and never dials a real
// backend), with config.QueryLogEnvVar=config.QueryLogOn appended LAST: os/exec
// applies KEY=VALUE last-wins, so the invocation log is forced ON no matter
// what RECALL_QUERY_LOG the developer's shell carries. argv is passed verbatim
// after the binary path, so a caller's assertion on the recorded raw_input can
// compare against exactly the slice it handed in. Extra env KEY=VALUE strings
// (e.g. a per-case posture) may be appended and likewise win last.
//
// config.StateDirEnvVar is ALSO pinned to stateDir. Most shapes carry the
// --state-dir flag the funnel reads, but an UNKNOWN COMMAND fails in cobra's
// Find BEFORE the root's persistent --state-dir flag is parsed, so at the
// funnel that flag value is empty and the write resolves the state dir from the
// environment instead. Pinning RECALL_STATE_DIR to the same directory keeps
// the row hermetic to this run's state dir on BOTH resolution paths — the
// flag path and the env fallback resolve identically.
func runRecallCLI(t *testing.T, stateDir string, argv []string, extraEnv ...string) recallCLIResult {
	t.Helper()
	args := append([]string{"--state-dir", stateDir}, argv...)
	cmd := exec.Command(requireRecallBin(t), args...)
	env := append(serveEnv(),
		config.StateDirEnvVar+"="+stateDir,
		config.QueryLogEnvVar+"="+config.QueryLogOn,
	)
	cmd.Env = append(env, extraEnv...)
	var stdout, stderr safeBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return recallCLIResult{
		exitCode: exitCode(err),
		stdout:   stdout.String(),
		stderr:   stderr.String(),
	}
}

// recallErrPrefix is the fixed prefix Execute prints before a rejection's
// error text ("recall: " via fmt.Fprintln(stderr, "recall:", err)). The
// recorded error_text is the message AFTER this prefix (SR-1.1), so the
// expected value is derived by stripping it from the captured stderr's first
// line. Named (not inlined) so the derivation reads clearly and a prefix change
// has one edit site; not a corpus literal, so SR-10.1 does not apply.
const recallErrPrefix = "recall: "

// errorTextFromStderr derives the expected invocation_log error_text from a
// run's captured stderr, per SR-1.1: the message printed after the "recall: "
// prefix, which is exactly the FIRST LINE minus the prefix and minus the
// trailing newline. The usage block cobra appends after an unknown-command
// rejection lands on LATER lines, so taking only the first line excludes it;
// the naive "whole stderr minus prefix" would over-include that block. Fatals
// if stderr does not open with the prefix — every rejection this file exercises
// prints the "recall: <err>" line, so a missing prefix is a harness failure,
// not a silent skip.
func errorTextFromStderr(t *testing.T, stderr string) string {
	t.Helper()
	if !strings.HasPrefix(stderr, recallErrPrefix) {
		t.Fatalf("captured stderr does not open with %q; got:\n%s", recallErrPrefix, stderr)
	}
	firstLine := stderr
	if i := strings.IndexByte(stderr, '\n'); i >= 0 {
		firstLine = stderr[:i]
	}
	return strings.TrimPrefix(firstLine, recallErrPrefix)
}

// expectedRawInputCLI is the JSON array the funnel stamps as raw_input for a
// CLI run: json.Marshal of the VERBATIM post-binary argv (the same slice the
// funnel sees as os.Args[1:], which includes the leading --state-dir pair this
// helper prepends). Building the expectation from the same slice the call ran
// keeps the byte-equality honest if a case's argv changes. Mirrors
// expectedRawInput in mcp_invocation_log_test.go.
func expectedRawInputCLI(t *testing.T, stateDir string, argv []string) string {
	t.Helper()
	full := append([]string{"--state-dir", stateDir}, argv...)
	b, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("marshal argv: %v", err)
	}
	return string(b)
}

// assertOneCLIRow reads the invocation_log for a single-row expectation and
// asserts the full CLI row shape: surface cli, the given class, tool_name SQL
// NULL, raw_input == the verbatim argv JSON array, and error_text == the
// message derived from this run's stderr. Shared by the table-driven cases and
// the user-AC test.
func assertOneCLIRow(t *testing.T, stateDir string, argv []string, res recallCLIResult, wantClass core.RejectionClass) {
	t.Helper()
	ctx := context.Background()

	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("invocation_log has %d row(s), want exactly 1 for one rejection\n--- stderr ---\n%s",
			len(rows), res.stderr)
	}
	row := rows[0]

	if row.Surface != core.SurfaceCLI {
		t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceCLI)
	}
	if row.RejectionClass != wantClass {
		t.Errorf("row rejection_class = %q, want %q", row.RejectionClass, wantClass)
	}
	// CLI rows carry no tool: tool_name is SQL NULL, never an empty string.
	if row.ToolName.Valid {
		t.Errorf("row tool_name = %#v, want SQL NULL (CLI rows carry no tool)", row.ToolName)
	}
	if want := expectedRawInputCLI(t, stateDir, argv); row.RawInput != want {
		t.Errorf("row raw_input not verbatim-equal to the post-binary argv\n--- got  ---\n%s\n--- want ---\n%s",
			row.RawInput, want)
	}
	if want := errorTextFromStderr(t, res.stderr); row.ErrorText != want {
		t.Errorf("row error_text does not equal the message printed after the %q prefix\n--- error_text ---\n%q\n--- stderr-derived ---\n%q",
			recallErrPrefix, row.ErrorText, want)
	}
}

// TestInvocationLogCLI_ParseShapesEachWriteOneRow is the SR-8.1 cli_parse
// row-content witness. Each of the five parse-phase rejection shapes runs
// against its OWN fresh state dir (one prepareStateDir per case), so the
// "exactly one row" claim reads the whole table without cumulative bookkeeping.
// Every row is asserted for surface cli, class cli_parse, NULL tool_name,
// verbatim raw_input, and stderr-derived error_text. Each run also exits
// non-zero with non-empty stderr — a parse rejection is never silent.
func TestInvocationLogCLI_ParseShapesEachWriteOneRow(t *testing.T) {
	cases := []struct {
		name string
		argv []string
	}{
		{
			// Unknown command: rejected in cobra's Find before any run phase.
			// A usage block follows the "recall:" line on later lines, so the
			// error_text derivation (first line only) must exclude it.
			name: "unknown_command",
			argv: []string{"this-command-does-not-exist"},
		},
		{
			// Unknown flag: pflag ParseFlags failure via the flag-error hook.
			name: "unknown_flag",
			argv: []string{"query", "--nope"},
		},
		{
			// Missing flag value: --k given with no argument.
			name: "missing_flag_value",
			argv: []string{"query", "--k"},
		},
		{
			// Invalid flag value: non-integer --k (IntVar strconv failure).
			name: "invalid_int_flag_value",
			argv: []string{"query", "--k", "abc"},
		},
		{
			// Positional-arg rejection: query is MaximumNArgs(1); a third
			// positional trips the Args validator before the run phase.
			name: "positional_arg_rejection",
			argv: []string{"query", "extra1", "extra2"},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			stateDir := prepareStateDir(t)
			res := runRecallCLI(t, stateDir, tc.argv)
			if res.exitCode == 0 {
				t.Fatalf("exit code = 0; want non-zero for a parse rejection\n--- stderr ---\n%s", res.stderr)
			}
			if res.stderr == "" {
				t.Fatalf("stderr empty; a parse rejection must print the recall: line")
			}
			assertOneCLIRow(t, stateDir, tc.argv, res, core.RejectionCLIParse)
		})
	}
}

// TestInvocationLogCLI_ConflictWritesValidationRow pins the cli_validation
// shape: --cursor supplied alongside a fresh-query flag (--source) trips the
// SR-5.4 cursor-exclusivity check, which reaches the run phase (marker set) and
// is stamped core.RejectionCLIValidation at its raise site. The row carries the
// validation class rather than cli_parse; all other fields follow the shared
// CLI-row shape. The --cursor/--source token values name nothing in the corpus
// fixture, so the SR-10.1 no-literals lint does not apply.
func TestInvocationLogCLI_ConflictWritesValidationRow(t *testing.T) {
	stateDir := prepareStateDir(t)
	argv := []string{"query", "--cursor", "not-a-real-cursor", "--source", "somewhere"}
	res := runRecallCLI(t, stateDir, argv)
	if res.exitCode == 0 {
		t.Fatalf("exit code = 0; want non-zero for a validation rejection\n--- stderr ---\n%s", res.stderr)
	}
	assertOneCLIRow(t, stateDir, argv, res, core.RejectionCLIValidation)
}

// TestInvocationLogCLI_SuccessWritesZeroRows is the SR-8.1 zero-row witness: a
// successful command records nothing. A bare browse query over the loaded
// testkit corpus (fake embedder tier, primed by serveEnv()) against the
// ChannelSecTriageRing scope returns items and exits zero, so the funnel's
// SR-2.2 default-deny (no class ⇒ no row) leaves the invocation_log empty. This
// proves the write site fires ONLY on a classified rejection, never on a clean
// run.
func TestInvocationLogCLI_SuccessWritesZeroRows(t *testing.T) {
	ctx := context.Background()
	stateDir := prepareStateDir(t)

	argv := []string{"query", "--mode", "browse",
		"--source", testkit.SourceSlackfake,
		"--scope", testkit.ChannelSecTriageRing,
	}
	res := runRecallCLI(t, stateDir, argv)
	if res.exitCode != 0 {
		t.Fatalf("browse query exit code = %d, want 0 (clean run)\n--- stderr ---\n%s\n--- stdout ---\n%s",
			res.exitCode, res.stderr, res.stdout)
	}

	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("invocation_log has %d row(s), want 0; a successful command records nothing", len(rows))
	}
}

// TestInvocationLogCLI_UserACQueryKBanana pins the user acceptance criterion
// verbatim: argv exactly `query --k banana` writes ONE cli_parse row (the
// non-integer --k value is a pflag IntVar parse failure), and the run exits
// non-zero with non-empty stderr. Kept as its own test (not folded into the
// parse table) so the user-facing AC is a named, self-contained witness.
func TestInvocationLogCLI_UserACQueryKBanana(t *testing.T) {
	stateDir := prepareStateDir(t)
	argv := []string{"query", "--k", "banana"}
	res := runRecallCLI(t, stateDir, argv)

	if res.exitCode == 0 {
		t.Fatalf("exit code = 0; want non-zero for `query --k banana`\n--- stderr ---\n%s", res.stderr)
	}
	if res.stderr == "" {
		t.Fatalf("stderr empty; `query --k banana` must print the recall: line")
	}
	assertOneCLIRow(t, stateDir, argv, res, core.RejectionCLIParse)
}
