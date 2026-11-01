package acceptance

// CLI invocation-log ROW-CONTENT acceptance over the real recall binary
// The funnel write in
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
// the verbatim post-binary argv, with the two exceptions below: --principal
// values are redacted, and argv stops at an unknown command name), the
// error_text (the exact message printed after the "recall: " prefix), and
// that tool_name is SQL NULL for every CLI row.
//
// It does NOT pin the operator-visible stderr BYTES — the exact "recall: <err>"
// text, the usage-block augmentation split, and the exit code are the property
// of the sibling mechanism-pin file cmd/recall/rejection_byte_identity_test.go
// That file drives Execute in-process and asserts byte-exact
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
//
// # Caller declaration redaction
//
// TestInvocationLogCLI_PrincipalValuesRedacted covers the first exception to
// the verbatim raw_input: every --principal value, in both the bare
// (`--principal V`) and `--principal=V` forms, is recorded as
// core.CallerPlaceholder, while --principal-env variable names are kept.
// Rows exist only for rejections, so each case is a rejected invocation
// that also declares a caller: parse and validation rejections, the flag
// before and after the subcommand, alone and repeated, after `--`, a
// trailing bare --principal, the both-flags rejection (exactly one
// cli_validation row), the serve and supervise refusals, and the
// mcp-stdio bridge's refusal of an unsendable declaration (its row only;
// its streams belong to mcp_stdio_test.go). Every declared value, and the
// value of every variable --principal-env names, is generated at run time
// and asserted absent from raw_input and error_text. The flags' own
// acceptance and rejection texts are pinned in cmd/recall, not here.
//
// # Unknown names
//
// The other exception to the verbatim raw_input: a rejection naming an
// unknown command records argv only up to and including that name, as the
// parser read it, so nothing typed after the name (a key, a value, a
// --principal or --state-dir flag) reaches the row. Tokens before the name
// are kept, --principal values redacted as above. Every case here whose
// argv names an unknown command expects that cut argv
// (argvThroughUnknownName); the row still lands in the --state-dir
// directory, even one named after the cut. These rejections are all root
// unknown commands with no flag error, so error_text is still the printed
// message. TestInvocationLogCLI_UnknownNameDemo is the unknown-command demo witness:
// a mistyped Topic group followed by a key and a value records only the
// name, and with an owner placeholder declared first, the placeholder and
// the name. The full case matrix (groups, flag errors and the fixed
// error_text form, the no-row paths) is unit-tested in
// cmd/recall/rejection_unknown_name_test.go.
//
// # Topic rejections
//
// A rejection of a `recall topic` command is recorded by the Topic keep-rule:
// recall's own names (the command path, defined flags) are kept and every
// other token, --state-dir's value included, is core.CallerPlaceholder.
// TestInvocationLogCLI_TopicRejectionRows runs an undefined flag after the
// owner, and an unknown subcommand with an argument (its row stops at the
// placeholder), with run-time tokens asserted absent from the row;
// TestInvocationLogCLI_TopicRefusalsWriteNoRow runs the identity refusal, the
// admin-required refusal and the malformed-owner refusal, which are outcomes
// of a parsed command and leave no row. The topic_missing_flag_value case of
// the parse table above is the keep-rule's third shape.
//
// # Where the row lands
//
// TestInvocationLogCLI_RowOnlyInFlagStateDir pins the row's state dir: a
// rejected command carrying --state-dir X records its row in X and in no
// fallback (RECALL_STATE_DIR, the default), including the shapes cobra
// rejects before it parses the flag (an unknown command, a flag error ahead
// of --state-dir), and a --state-dir with no usable value (empty, or a path
// no directory can be created at) records nothing anywhere. Text that only
// looks like --state-dir in a fully parsed command line (another flag's
// value, a positional after `--`) is not the flag: that row goes to the
// environment's state dir, never X. Its children run under a
// hermetic temp HOME and XDG tree (hermeticCLIEnvIn), never the developer's.
// The choice itself, case by case, is unit-tested in
// cmd/recall/rejection_state_dir_test.go.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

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
// The --state-dir flag is the run's ONLY state-dir source: serveEnv() strips
// RECALL_STATE_DIR and pins the default under the read-only
// testkit.HarnessDataHome(), so a row the funnel wrote anywhere but the flag's
// directory (an unknown command, which cobra rejects before it parses the
// flag, included) is lost, and the one-row assertions fail.
func runRecallCLI(t *testing.T, stateDir string, argv []string, extraEnv ...string) recallCLIResult {
	t.Helper()
	env := append(serveEnv(), config.QueryLogEnvVar+"="+config.QueryLogOn)
	return runRecallArgv(t, append(env, extraEnv...), append([]string{"--state-dir", stateDir}, argv...))
}

// runRecallArgv runs the real recall binary once with exactly env and args,
// and captures the exit code plus the full stdout and stderr. runRecallCLI
// builds on it; a case that must place --state-dir itself (or omit it) calls
// it directly. An env that leaves a sidecar endpoint unset, empty or on a
// production sidecar port fails the test before the child starts
// (testkit.RequireSidecarEnv). Each child has a fresh SurfaceCallTimeout
// bound, also canceled by t.Context(); expiry is a fatal harness failure.
func runRecallArgv(t *testing.T, env, args []string) recallCLIResult {
	t.Helper()
	return runRecallArgvWithBinary(t, requireRecallBin(t), env, args, testkit.SurfaceCallTimeout)
}

// runRecallArgvWithBinary permits a controlled child and a shorter bound in
// the deadline regression without changing the real callers' argv or env.
func runRecallArgvWithBinary(t testing.TB, bin string, env, args []string, bound time.Duration) recallCLIResult {
	t.Helper()
	testkit.RequireSidecarEnv(t, env)
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	// A descendant can keep stdout/stderr open after the child exits or is
	// killed. Give pipe draining its own finite allowance as well.
	cmd.WaitDelay = bound
	cmd.Env = env
	var stdout, stderr safeBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	// A killed child is a harness failure, never an ordinary CLI refusal.
	// Only fixed error classes are safe here: argv, env and output can carry
	// secrets that callers need to inspect in their original, unredacted form.
	if ctx.Err() != nil {
		t.Fatalf("runRecallArgv: CLI child did not complete: %v", ctx.Err())
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		t.Fatalf("runRecallArgv: CLI output pipes did not close within their bound")
	}
	return recallCLIResult{
		exitCode: exitCode(err),
		stdout:   stdout.String(),
		stderr:   stderr.String(),
	}
}

type recallArgvFatal string

// Embedding the real TB retains its context and cleanup; only the expected
// harness failure is intercepted, so it can be checked without failing t.
type recallArgvReporter struct{ testing.TB }

func (recallArgvReporter) Fatalf(format string, args ...any) {
	panic(recallArgvFatal(fmt.Sprintf(format, args...)))
}

// Serial: exercises a deliberately hung child and intercepts its fatal report.
// This boundary regression is explicitly required by the deadline bug.
func TestRunRecallArgv_PerInvocationDeadline(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	secret := testkit.NewAdminSecret(t)
	args := []string{"-test.run=^TestRunRecallArgv_Child$", "--", "", "two words", "--principal-env", "RECALL_ARGV_VALUE", "a=b", "\n"}
	env := append(serveEnv(), "RECALL_ARGV_CHILD=1", "RECALL_ARGV_VALUE=overridden", "RECALL_ARGV_VALUE="+secret.Reveal())
	release := filepath.Join(t.TempDir(), "release")
	ready := filepath.Join(t.TempDir(), "ready")
	hungEnv := append(slices.Clone(env), "RECALL_ARGV_RELEASE="+release, "RECALL_ARGV_READY="+ready)
	const bound = 10 * time.Second
	done := make(chan string, 1)
	go func() {
		var diagnostic string
		defer func() {
			if p := recover(); p != nil {
				if fatal, ok := p.(recallArgvFatal); ok {
					diagnostic = string(fatal)
				} else {
					panic(p)
				}
			}
			done <- diagnostic
		}()
		runRecallArgvWithBinary(recallArgvReporter{t}, bin, hungEnv, args, bound)
	}()
	// The independent guard releases the fixture even before the fix exists;
	// it joins the call, so a failing-before run leaves no child behind.
	var diagnostic string
	select {
	case diagnostic = <-done:
	case <-time.After(bound + time.Minute):
		t.Error("hung CLI call did not return within its per-invocation bound plus watchdog slack")
		if err := os.WriteFile(release, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		select {
		case diagnostic = <-done:
		case <-time.After(time.Minute):
			t.Fatal("controlled child did not exit after release")
		}
	}
	if _, err := os.Stat(ready); err != nil {
		t.Fatal("controlled child did not reach its blocking point")
	}
	testkit.AssertNoSecrets(t, "CLI timeout diagnostic", []byte(diagnostic), secret)
	if !strings.Contains(diagnostic, context.DeadlineExceeded.Error()) {
		t.Error("hung CLI call did not report a deadline harness failure")
	}
	if t.Context().Err() != nil {
		t.Fatal("hung call canceled its caller context")
	}

	// A successful call after expiry gets a fresh, generous allowance. Its
	// output includes the exact argv and last-wins environment value, unredacted.
	want, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{0, 7} {
		callEnv := append(slices.Clone(env), fmt.Sprintf("RECALL_ARGV_EXIT=%d", code))
		got := runRecallArgvWithBinary(t, bin, callEnv, args, time.Minute)
		if got.exitCode != code || got.stdout != string(want)+"\x00\n" || got.stderr != secret.Reveal()+"\x00\n" {
			t.Errorf("CLI exit %d: exact argv, last-wins env, raw output or exit code changed (values omitted)", code)
		}
	}
	t.Log("after the hung call, success and ordinary refusal retained fresh allowances and exact raw results")
}

// Serial: subprocess fixture selected by its private environment switch.
func TestRunRecallArgv_Child(t *testing.T) {
	if os.Getenv("RECALL_ARGV_CHILD") != "1" {
		return
	}
	argv, err := json.Marshal(os.Args[1:])
	if err != nil {
		os.Exit(90)
	}
	fmt.Fprint(os.Stdout, string(argv)+"\x00\n")
	fmt.Fprint(os.Stderr, os.Getenv("RECALL_ARGV_VALUE")+"\x00\n")
	if release := os.Getenv("RECALL_ARGV_RELEASE"); release != "" {
		if err := os.WriteFile(os.Getenv("RECALL_ARGV_READY"), nil, 0o600); err != nil {
			os.Exit(91)
		}
		// No natural exit: only the helper's deadline or the test guard can
		// end this child. Poll the guard's release signal, never sleep a budget.
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			if _, err := os.Stat(release); err == nil {
				break
			}
		}
	}
	if os.Getenv("RECALL_ARGV_EXIT") == "7" {
		os.Exit(7)
	}
	os.Exit(0)
}

// recallErrPrefix is the fixed prefix Execute prints before a rejection's
// error text ("recall: " via fmt.Fprintln(stderr, "recall:", err)). The
// recorded error_text is the message AFTER this prefix, so the
// expected value is derived by stripping it from the captured stderr's first
// line. Named (not inlined) so the derivation reads clearly and a prefix change
// has one edit site; not a corpus literal, so the corpus-literal lint does not apply.
const recallErrPrefix = "recall: "

// errorTextFromStderr derives the expected invocation_log error_text from a
// run's captured stderr, per the message printed after the "recall: "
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

// expectedRawInputCLIRedacted is expectedRawInputCLI with every declared
// --principal value replaced by core.CallerPlaceholder: a token equal to a
// declared value (the bare form's value) becomes the placeholder, and
// `--principal=<declared>` becomes `--principal=<placeholder>`. Every other
// token, --principal-env names included, stays verbatim. The expectation is
// built from the values the case declared, not by re-running the redaction
// rule, so a case whose value is missed or over-redacted fails.
func expectedRawInputCLIRedacted(t *testing.T, stateDir string, argv []string, declared ...string) string {
	t.Helper()
	redacted := make([]string, len(argv))
	for i, tok := range argv {
		redacted[i] = tok
		for _, v := range declared {
			switch tok {
			case v:
				redacted[i] = core.CallerPlaceholder
			case "--principal=" + v:
				redacted[i] = "--principal=" + core.CallerPlaceholder
			}
		}
	}
	return expectedRawInputCLI(t, stateDir, redacted)
}

// cliUnknownCommand is the unknown root command the rejection tables use.
// It is no recall command and lies far from every command name, so cobra
// prints no suggestion and the printed message is one line. Shared with
// invocation_log_cli_byte_identity_test.go.
const cliUnknownCommand = "this-command-does-not-exist"

// argvThroughUnknownName is a case's own argv cut after its first token
// equal to name, the unknown command: the argv a row records
// before redaction. Callers pass the result to expectedRawInputCLI or
// expectedRawInputCLIRedacted, or marshal it themselves. It fatals if argv
// does not hold name, so a case whose argv changes cannot pass with an
// uncut expectation.
func argvThroughUnknownName(t *testing.T, argv []string, name string) []string {
	t.Helper()
	i := slices.Index(argv, name)
	if i < 0 {
		t.Fatalf("argv %q does not hold the unknown name %q", argv, name)
	}
	return slices.Clone(argv[:i+1])
}

// assertOneCLIRow reads the invocation_log for a single-row expectation and
// asserts the full CLI row shape: surface cli, the given class, tool_name SQL
// NULL, raw_input == the verbatim argv JSON array, and error_text == the
// message derived from this run's stderr. Shared by the parse-shape and
// conflict cases (the user AC rides the parse table as the invalid_int_flag_value_user_ac row).
func assertOneCLIRow(t *testing.T, stateDir string, argv []string, res recallCLIResult, wantClass core.RejectionClass) {
	t.Helper()
	assertOneCLIRowRaw(t, stateDir, expectedRawInputCLI(t, stateDir, argv), res, wantClass)
}

// assertOneCLIRowRaw is assertOneCLIRow against an explicit expected
// raw_input (the redaction cases pass expectedRawInputCLIRedacted). It
// returns the row so a caller can make further assertions on it.
func assertOneCLIRowRaw(t *testing.T, stateDir, wantRaw string, res recallCLIResult, wantClass core.RejectionClass) testkit.InvocationLogEntry {
	t.Helper()
	return assertOneCLIRowText(t, stateDir, wantRaw, errorTextFromStderr(t, res.stderr), res, wantClass)
}

// errorTextWithHintFromStderr is errorTextFromStderr for an unknown command
// that cobra answers with a suggestion: the message printed after the
// "recall: " prefix runs on through the "Did you mean" lines, up to the
// usage block, which starts after a blank line.
func errorTextWithHintFromStderr(t *testing.T, stderr string) string {
	t.Helper()
	rest, ok := strings.CutPrefix(stderr, recallErrPrefix)
	if !ok {
		t.Fatalf("captured stderr does not open with %q; got:\n%s", recallErrPrefix, stderr)
	}
	msg, _, ok := strings.Cut(rest, "\nUsage:\n")
	if !ok {
		t.Fatalf("captured stderr holds no usage block after the message; got:\n%s", stderr)
	}
	return msg
}

// assertOneCLIRowText is assertOneCLIRowRaw against an explicit expected
// error_text as well.
func assertOneCLIRowText(t *testing.T, stateDir, wantRaw, wantText string, res recallCLIResult, wantClass core.RejectionClass) testkit.InvocationLogEntry {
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
	if row.RawInput != wantRaw {
		t.Errorf("row raw_input not equal to the expected post-binary argv\n--- got  ---\n%s\n--- want ---\n%s",
			row.RawInput, wantRaw)
	}
	if row.ErrorText != wantText {
		t.Errorf("row error_text does not equal the message printed after the %q prefix\n--- error_text ---\n%q\n--- stderr-derived ---\n%q",
			recallErrPrefix, row.ErrorText, wantText)
	}
	return row
}

// TestInvocationLogCLI_ParseShapesEachWriteOneRow is the cli_parse
// row-content witness. Each of the five parse-phase rejection shapes runs
// against its OWN fresh state dir (one prepareStateDir per case), so the
// "exactly one row" claim reads the whole table without cumulative bookkeeping.
// Every row is asserted for surface cli, class cli_parse, NULL tool_name,
// verbatim raw_input (cut after the name for the unknown command), and
// stderr-derived error_text. Each run also exits non-zero with non-empty
// stderr — a parse rejection is never silent.
func TestInvocationLogCLI_ParseShapesEachWriteOneRow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		argv []string
		// unknown is the unknown command argv names, if any: the row
		// records argv only through it.
		unknown string
		// topic marks a Topic command: its keep-rule keeps recall's own
		// names and replaces every value, --state-dir's included.
		topic bool
	}{
		{
			// Unknown command: rejected in cobra's Find before any run phase.
			// A usage block follows the "recall:" line on later lines, so the
			// error_text derivation (first line only) must exclude it. The
			// argument texts after the name are not recorded.
			name:    "unknown_command",
			argv:    []string{cliUnknownCommand, testkit.UnknownNameKeyArg, testkit.UnknownNameValueArg},
			unknown: cliUnknownCommand,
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
			// This row IS the user acceptance criterion witness verbatim —
			// argv `query --k banana` — so the AC lives as a named table case
			// rather than a standalone duplicate test.
			name: "invalid_int_flag_value_user_ac",
			argv: []string{"query", "--k", "banana"},
		},
		{
			// Positional-arg rejection: query is MaximumNArgs(1); a third
			// positional trips the Args validator before the run phase.
			name: "positional_arg_rejection",
			argv: []string{"query", "extra1", "extra2"},
		},
		{
			// Topic missing flag value: the Topic keep-rule keeps recall's own
			// names, which are all this argv holds, so it is recorded whole.
			name:  "topic_missing_flag_value",
			argv:  append(testkit.TopicCommand(testkit.TopicOpUsage), testkit.TopicFlag(testkit.TopicParamOwner)),
			topic: true,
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
			recorded := tc.argv
			if tc.unknown != "" {
				recorded = argvThroughUnknownName(t, tc.argv, tc.unknown)
			}
			if tc.topic {
				want, err := json.Marshal(append([]string{"--state-dir", core.CallerPlaceholder}, recorded...))
				if err != nil {
					t.Fatalf("marshal argv: %v", err)
				}
				assertOneCLIRowRaw(t, stateDir, string(want), res, core.RejectionCLIParse)
				return
			}
			assertOneCLIRow(t, stateDir, recorded, res, core.RejectionCLIParse)
		})
	}
}

// TestInvocationLogCLI_ConflictWritesValidationRow pins the cli_validation
// shape: --cursor supplied alongside a fresh-query flag (--source) trips the
// cursor-exclusivity check, which reaches the run phase (marker set) and
// is stamped core.RejectionCLIValidation at its raise site. The row carries the
// validation class rather than cli_parse; all other fields follow the shared
// CLI-row shape. The --cursor/--source token values name nothing in the corpus
// fixture, so the no-literals lint does not apply.
func TestInvocationLogCLI_ConflictWritesValidationRow(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	argv := []string{"query", "--cursor", "not-a-real-cursor", "--source", "somewhere"}
	res := runRecallCLI(t, stateDir, argv)
	if res.exitCode == 0 {
		t.Fatalf("exit code = 0; want non-zero for a validation rejection\n--- stderr ---\n%s", res.stderr)
	}
	assertOneCLIRow(t, stateDir, argv, res, core.RejectionCLIValidation)
}

// TestInvocationLogCLI_SuccessWritesZeroRows is the zero-row witness: a
// successful command records nothing. A bare browse query over the loaded
// testkit corpus (fake embedder tier, primed by serveEnv()) against the
// ChannelSecTriageRing scope returns items and exits zero, so the funnel's
// default-deny (no class ⇒ no row) leaves the invocation_log empty. This
// proves the write site fires ONLY on a classified rejection, never on a clean
// run.
func TestInvocationLogCLI_SuccessWritesZeroRows(t *testing.T) {
	t.Parallel()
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

// rowPlace is where TestInvocationLogCLI_RowOnlyInFlagStateDir expects a
// case's one invocation_log row.
type rowPlace int

const (
	// rowInFlagDir: exactly one row, in the directory --state-dir names.
	rowInFlagDir rowPlace = iota
	// rowNowhere: --state-dir has no usable value, so no row is written.
	rowNowhere
	// rowInFallback: the invocation sets no --state-dir (argv has none, or
	// only text the full parse took as something else); its row goes to the
	// environment's state dir, inside the hermetic root, and X is never
	// created.
	rowInFallback
)

// TestInvocationLogCLI_RowOnlyInFlagStateDir is the witness: a
// rejected command that carries --state-dir X writes its row in X and
// nowhere else, in the bare and the `=` form, even where cobra rejects the
// command before it parses the flag (an unknown command on either side of
// the flag, a flag error ahead of it). A --state-dir with no usable value
// (trailing with nothing after it, `--state-dir=`, an empty argument, the
// missing value being the rejection itself, or a path no directory can be
// created at) writes no row anywhere rather than fall back. A command line
// cobra parses to the end, where the --state-dir text is another flag's
// value or a positional after `--`, has no --state-dir: its row goes to the
// fallback and X is never created.
//
// A row naming the unknown command records argv only through it:
// where --state-dir X follows the name, the row holds the name alone, yet
// it is still in X.
//
// Every case runs under two environment legs: RECALL_STATE_DIR unset, so the
// default resolves under the pinned XDG_DATA_HOME, and RECALL_STATE_DIR set
// to a separate directory. HOME, the XDG homes and that directory all sit in
// one fresh root (hermeticCLIEnvIn), and nothing may appear under it unless
// the row belongs in the fallback: a row written to either fallback would
// create a state dir and recall.db there. X is a fresh path outside the
// root, which a run with --state-dir X itself creates. The control case runs
// without --state-dir and shows that a fallback write does land under the
// root, so the empty root is a real check.
func TestInvocationLogCLI_RowOnlyInFlagStateDir(t *testing.T) {
	t.Parallel()
	const unknown = cliUnknownCommand
	const parse, validation = core.RejectionCLIParse, core.RejectionCLIValidation
	// fileParent is a regular file, so no state dir can be created under it.
	fileParent := filepath.Join(t.TempDir(), "state-parent-is-a-file")
	if err := os.WriteFile(fileParent, []byte("x"), 0o600); err != nil {
		t.Fatalf("create file-parent %q: %v", fileParent, err)
	}
	cases := []struct {
		name string
		// argv builds the post-binary argv around X, a fresh path; a case
		// with no usable --state-dir value ignores it.
		argv func(x string) []string
		want rowPlace
		// class is the rejection's class, asserted on the row it writes.
		class core.RejectionClass
	}{
		{"unknown_command_then_bare_flag", func(x string) []string { return []string{unknown, "--state-dir", x} }, rowInFlagDir, parse},
		{"unknown_command_then_equals_flag", func(x string) []string { return []string{unknown, "--state-dir=" + x} }, rowInFlagDir, parse},
		{"bare_flag_then_unknown_command", func(x string) []string { return []string{"--state-dir", x, unknown} }, rowInFlagDir, parse},
		{"equals_flag_then_unknown_command", func(x string) []string { return []string{"--state-dir=" + x, unknown} }, rowInFlagDir, parse},
		{"unknown_flag_before_bare_flag", func(x string) []string { return []string{"query", "--nope", "--state-dir", x} }, rowInFlagDir, parse},
		{"invalid_flag_value_before_equals_flag", func(x string) []string { return []string{"query", "--k", "banana", "--state-dir=" + x} }, rowInFlagDir, parse},
		{"trailing_bare_flag_without_value", func(string) []string { return []string{unknown, "--state-dir"} }, rowNowhere, parse},
		{"equals_flag_with_empty_value", func(string) []string { return []string{unknown, "--state-dir="} }, rowNowhere, parse},
		{"bare_flag_with_empty_argument", func(string) []string { return []string{unknown, "--state-dir", ""} }, rowNowhere, parse},
		{"missing_value_is_the_rejection", func(string) []string { return []string{"query", "--state-dir"} }, rowNowhere, parse},
		{"empty_equals_flag_before_unknown_flag", func(string) []string { return []string{"query", "--state-dir=", "--nope"} }, rowNowhere, parse},
		{"uncreatable_flag_dir_before_parse", func(string) []string { return []string{unknown, "--state-dir", filepath.Join(fileParent, "sub")} }, rowNowhere, parse},
		{"control_no_flag", func(string) []string { return []string{unknown} }, rowInFallback, parse},
		{"text_in_another_flags_value", func(x string) []string { return []string{"query", "--intent", "--state-dir=" + x, "--k", "0", "hello"} }, rowInFallback, validation},
		{"text_after_double_dash", func(x string) []string { return []string{"query", "--", "--state-dir", x} }, rowInFallback, parse},
	}
	legs := []struct {
		name   string
		envDir bool
	}{
		{"state_dir_env_unset", false},
		{"state_dir_env_set", true},
	}
	for _, leg := range legs {
		for _, tc := range cases {
			t.Run(leg.name+"/"+tc.name, func(t *testing.T) {
				root := t.TempDir()
				env := append(hermeticCLIEnvIn(root), config.QueryLogEnvVar+"="+config.QueryLogOn)
				if !leg.envDir {
					// Last wins, and an empty RECALL_STATE_DIR resolves as unset.
					env = append(env, config.StateDirEnvVar+"=")
				}
				x := filepath.Join(t.TempDir(), "flag-state")
				argv := tc.argv(x)
				res := runRecallArgv(t, env, argv)
				if res.exitCode == 0 {
					t.Fatalf("exit code = 0; want non-zero for a rejection\n--- stderr ---\n%s", res.stderr)
				}
				// The only unknown name in this table is the unknown root
				// command: a row naming it records argv through it.
				recorded := argv
				if slices.Contains(argv, unknown) {
					recorded = argvThroughUnknownName(t, argv, unknown)
				}
				raw, err := json.Marshal(recorded)
				if err != nil {
					t.Fatalf("marshal argv: %v", err)
				}
				written := slices.Sorted(maps.Keys(testkit.SnapshotDir(t, root).Entries))
				switch tc.want {
				case rowInFlagDir:
					if len(written) != 0 {
						t.Errorf("a rejection with --state-dir wrote outside it, under the hermetic HOME/XDG/RECALL_STATE_DIR root:\n%s",
							strings.Join(written, "\n"))
					}
					assertOneCLIRowRaw(t, x, string(raw), res, tc.class)
				case rowNowhere:
					errorTextFromStderr(t, res.stderr) // the rejection was still reported
					if len(written) != 0 {
						t.Errorf("a --state-dir without a usable value wrote a fallback, under the hermetic HOME/XDG/RECALL_STATE_DIR root:\n%s",
							strings.Join(written, "\n"))
					}
				case rowInFallback:
					if _, err := os.Stat(x); err == nil {
						t.Errorf("%s exists, but the invocation set no --state-dir; argv text that is not the flag picked the state dir", x)
					}
					var dbs []string
					for _, p := range written {
						if filepath.Base(p) == config.DBFileName {
							dbs = append(dbs, p)
						}
					}
					if len(dbs) != 1 {
						t.Fatalf("no --state-dir: found %d %s under the root, want 1; written:\n%s",
							len(dbs), config.DBFileName, strings.Join(written, "\n"))
					}
					assertOneCLIRowRaw(t, filepath.Dir(filepath.Join(root, dbs[0])), string(raw), res, tc.class)
				}
			})
		}
	}
}

// callerDecl is one case's run-time generated caller declarations: two
// --principal values, a --principal-env variable name, and the value that
// variable holds in the child env. secrets are the random parts of all
// three values; none may appear in the row.
type callerDecl struct {
	p1, p2   string
	envName  string
	envValue string
	secrets  []string
}

// redactionTestToken returns a run-time generated lowercase hex token. Declared
// values are never constants (they stand in for poster IDs and the admin
// secret).
func redactionTestToken(t *testing.T) string {
	t.Helper()
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return hex.EncodeToString(b)
}

// newCallerDecl generates a case's declarations. unsendable makes p1 and
// envValue values the mcp-stdio bridge refuses to send as a header
// (leading whitespace, a control byte), so the bridge rejects at start and
// never dials.
func newCallerDecl(t *testing.T, unsendable bool) callerDecl {
	t.Helper()
	r1, r2, r3 := redactionTestToken(t), redactionTestToken(t), redactionTestToken(t)
	d := callerDecl{
		p1:       "caller-" + r1,
		p2:       "caller-" + r2,
		envName:  "RECALL_TEST_CALLER_" + strings.ToUpper(redactionTestToken(t)),
		envValue: "caller-" + r3,
		secrets:  []string{r1, r2, r3},
	}
	if unsendable {
		d.p1 = " " + d.p1
		d.envValue += "\n"
	}
	return d
}

// TestInvocationLogCLI_PrincipalValuesRedacted is the witness:
// each rejected invocation that declares a caller writes exactly one row
// of the expected class whose raw_input is the argv with every --principal
// value (both forms, every position) replaced by core.CallerPlaceholder and
// every --principal-env name kept, and no declared value (nor the value of
// the named variable) appears in raw_input or error_text. Each case runs
// against its own fresh state dir, with the named variable set in the
// child env. A case naming the unknown command expects argv only through
// the name, redacted the same way.
func TestInvocationLogCLI_PrincipalValuesRedacted(t *testing.T) {
	t.Parallel()
	const cursorToken = "not-a-real-cursor"
	cases := []struct {
		name       string
		argv       func(d callerDecl) []string
		class      core.RejectionClass
		unsendable bool
		// unknown is the unknown command argv names, if any: the row
		// records argv only through it.
		unknown string
	}{
		// Parse rejections.
		{
			name:    "bare_before_subcommand_unknown_command",
			argv:    func(d callerDecl) []string { return []string{"--principal", d.p1, cliUnknownCommand} },
			class:   core.RejectionCLIParse,
			unknown: cliUnknownCommand,
		},
		{
			// The declaration after the name is not recorded at all.
			name:    "equals_after_unknown_command",
			argv:    func(d callerDecl) []string { return []string{cliUnknownCommand, "--principal=" + d.p1} },
			class:   core.RejectionCLIParse,
			unknown: cliUnknownCommand,
		},
		{
			name:  "bare_after_subcommand_unknown_flag",
			argv:  func(d callerDecl) []string { return []string{"query", "--principal", d.p1, "--nope"} },
			class: core.RejectionCLIParse,
		},
		{
			name:  "equals_after_subcommand_invalid_int_flag_value",
			argv:  func(d callerDecl) []string { return []string{"query", "--principal=" + d.p1, "--k", "banana"} },
			class: core.RejectionCLIParse,
		},
		{
			name: "repeated_both_forms_before_and_after_subcommand",
			argv: func(d callerDecl) []string {
				return []string{"--principal", d.p1, "query", "--principal=" + d.p2, "--principal", d.p2, "--nope"}
			},
			class: core.RejectionCLIParse,
		},
		{
			// Tokens after `--` are positionals to the parser, yet a
			// --principal value there is still redacted.
			name: "bare_after_double_dash_positional_rejection",
			argv: func(d callerDecl) []string {
				return []string{"query", "--principal", d.p1, "--", "--principal", d.p2, "extra"}
			},
			class: core.RejectionCLIParse,
		},
		{
			// A trailing bare --principal has no value: it is kept, and the
			// earlier equals-form value is still redacted.
			name:  "trailing_bare_principal_kept",
			argv:  func(d callerDecl) []string { return []string{"query", "--principal=" + d.p1, "--principal"} },
			class: core.RejectionCLIParse,
		},
		{
			name:  "env_name_kept_parse",
			argv:  func(d callerDecl) []string { return []string{"--principal-env", d.envName, "query", "--nope"} },
			class: core.RejectionCLIParse,
		},
		// Validation rejections.
		{
			name: "bare_after_subcommand_cursor_conflict",
			argv: func(d callerDecl) []string {
				return []string{"query", "--principal", d.p1, "--cursor", cursorToken, "--source", "somewhere"}
			},
			class: core.RejectionCLIValidation,
		},
		{
			name: "repeated_equals_before_and_after_subcommand_cursor_conflict",
			argv: func(d callerDecl) []string {
				return []string{"--principal=" + d.p1, "query", "--cursor", cursorToken, "--source", "somewhere", "--principal=" + d.p2}
			},
			class: core.RejectionCLIValidation,
		},
		{
			name: "env_name_kept_validation",
			argv: func(d callerDecl) []string {
				return []string{"query", "--principal-env", d.envName, "--cursor", cursorToken, "--source", "somewhere"}
			},
			class: core.RejectionCLIValidation,
		},
		{
			name: "both_flags_bare",
			argv: func(d callerDecl) []string {
				return []string{"query", "--principal", d.p1, "--principal-env", d.envName}
			},
			class: core.RejectionCLIValidation,
		},
		{
			name: "both_flags_equals_before_subcommand",
			argv: func(d callerDecl) []string {
				return []string{"--principal-env", d.envName, "--principal=" + d.p1, "annotate"}
			},
			class: core.RejectionCLIValidation,
		},
		{
			name:  "serve_refuses_bare",
			argv:  func(d callerDecl) []string { return []string{"serve", "--principal", d.p1} },
			class: core.RejectionCLIValidation,
		},
		{
			name:  "supervise_group_refuses_equals",
			argv:  func(d callerDecl) []string { return []string{"supervise", "--principal=" + d.p1} },
			class: core.RejectionCLIValidation,
		},
		{
			name:  "supervise_subcommand_refuses_bare_before",
			argv:  func(d callerDecl) []string { return []string{"--principal", d.p1, "supervise", "stop"} },
			class: core.RejectionCLIValidation,
		},
		{
			name:  "supervise_subcommand_refuses_env_name_kept",
			argv:  func(d callerDecl) []string { return []string{"supervise", "stop", "--principal-env", d.envName} },
			class: core.RejectionCLIValidation,
		},
		{
			// The bridge refuses a value it cannot send as a header before
			// dialling; only its row is asserted here.
			name:       "mcp_stdio_refuses_unsendable_bare",
			argv:       func(d callerDecl) []string { return []string{"mcp-stdio", "--principal", d.p1} },
			class:      core.RejectionCLIValidation,
			unsendable: true,
		},
		{
			name:       "mcp_stdio_refuses_unsendable_env_name_kept",
			argv:       func(d callerDecl) []string { return []string{"mcp-stdio", "--principal-env", d.envName} },
			class:      core.RejectionCLIValidation,
			unsendable: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			d := newCallerDecl(t, tc.unsendable)
			argv := tc.argv(d)
			stateDir := prepareStateDir(t)
			res := runRecallCLI(t, stateDir, argv, d.envName+"="+d.envValue)
			if res.exitCode == 0 {
				t.Fatalf("exit code = 0; want non-zero for a rejection\n--- stderr ---\n%s", res.stderr)
			}
			recorded := argv
			if tc.unknown != "" {
				recorded = argvThroughUnknownName(t, argv, tc.unknown)
			}
			wantRaw := expectedRawInputCLIRedacted(t, stateDir, recorded, d.p1, d.p2)
			row := assertOneCLIRowRaw(t, stateDir, wantRaw, res, tc.class)
			for _, s := range d.secrets {
				if strings.Contains(row.RawInput, s) {
					t.Errorf("raw_input contains a declared value:\n%s", row.RawInput)
				}
				if strings.Contains(row.ErrorText, s) {
					t.Errorf("error_text contains a declared value:\n%s", row.ErrorText)
				}
			}
		})
	}
}

// TestInvocationLogCLI_UnknownNameDemo is the unknown-command demo witness
// over the real binary. A mistyped Topic group followed by a
// subcommand, a key and a value writes exactly one cli_parse row whose
// raw_input ends at the mistyped name. With an owner placeholder declared
// first through --principal, the row holds --principal,
// core.CallerPlaceholder and the name, and nothing after it. error_text is
// the printed unknown-command message with cobra's suggestion of the Topic
// group (assertOneCLIRowText), and neither
// column holds an argument text or the owner value. Each case runs against
// its own fresh state dir.
func TestInvocationLogCLI_UnknownNameDemo(t *testing.T) {
	t.Parallel()
	group := testkit.UnknownNameMistypedGroup
	typed := []string{group, "add", testkit.UnknownNameKeyArg, testkit.UnknownNameValueArg}
	cases := []struct {
		name string
		argv []string
		// want is the recorded argv after the harness's --state-dir pair.
		want []string
	}{
		{
			name: "mistyped_group_with_key_and_value",
			argv: typed,
			want: []string{group},
		},
		{
			name: "owner_declared_first",
			argv: append([]string{"--principal", testkit.ContractPosterID}, typed...),
			want: []string{"--principal", core.CallerPlaceholder, group},
		},
	}
	absent := append(slices.Clone(testkit.AllUnknownNameArgLiterals), testkit.ContractPosterID)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := prepareStateDir(t)
			res := runRecallCLI(t, stateDir, tc.argv)
			if res.exitCode == 0 {
				t.Fatalf("exit code = 0; want non-zero for an unknown command\n--- stderr ---\n%s", res.stderr)
			}
			// The group exists, so cobra suggests it for the mistyped name.
			row := assertOneCLIRowText(t, stateDir, expectedRawInputCLI(t, stateDir, tc.want),
				errorTextWithHintFromStderr(t, res.stderr), res, core.RejectionCLIParse)
			for _, s := range absent {
				if strings.Contains(row.RawInput, s) {
					t.Errorf("raw_input holds %q, typed after the unknown name or declared as the owner:\n%s", s, row.RawInput)
				}
				if strings.Contains(row.ErrorText, s) {
					t.Errorf("error_text holds %q, typed after the unknown name or declared as the owner:\n%s", s, row.ErrorText)
				}
			}
		})
	}
}

// topicCLIRowRaw is the raw_input a Topic rejection records for kept, the
// argv after the harness's --state-dir pair: the pair itself, its value
// replaced like every Topic value, then kept as the Topic keep-rule left it.
func topicCLIRowRaw(t *testing.T, kept ...string) string {
	t.Helper()
	b, err := json.Marshal(append([]string{"--state-dir", core.CallerPlaceholder}, kept...))
	if err != nil {
		t.Fatalf("marshal argv: %v", err)
	}
	return string(b)
}

// TestInvocationLogCLI_TopicRejectionRows (demo
// item 2) over the real binary: a Topic parse rejection writes one
// cli_parse row of recall's own names and placeholders, whatever the
// operator typed. An undefined flag and the owner given before it, and an
// unrecognised subcommand with an argument after it, are each recorded with
// every typed text replaced; the subcommand's row stops at its placeholder.
// Flag, subcommand and argument texts are generated at run time and asserted
// absent from the row. Each case has its own state dir.
func TestInvocationLogCLI_TopicRejectionRows(t *testing.T) {
	t.Parallel()
	ph := core.CallerPlaceholder
	owner, flag, sub, arg := topicRuntimeValue(t, ""), topicRuntimeValue(t, "f"), topicRuntimeValue(t, "s"), topicRuntimeValue(t, "a")
	usage := testkit.TopicCommand(testkit.TopicOpUsage)
	ownerFlag := testkit.TopicFlag(testkit.TopicParamOwner)
	cases := []struct {
		name string
		argv []string
		kept []string
	}{
		{
			name: "undefined flag after the owner",
			argv: append(slices.Clone(usage), ownerFlag, owner, "--"+flag),
			kept: append(slices.Clone(usage), ownerFlag, ph, ph),
		},
		{
			name: "unknown subcommand and an argument",
			argv: append(testkit.TopicGroupCommand(), sub, arg),
			kept: []string{testkit.TopicGroupCommand()[0], ph},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := prepareStateDir(t)
			res := runRecallCLI(t, stateDir, tc.argv)
			if res.exitCode == 0 {
				t.Fatalf("exit code = 0; want non-zero\n--- stderr ---\n%s", res.stderr)
			}
			row := assertOneCLIRowRaw(t, stateDir, topicCLIRowRaw(t, tc.kept...), res, core.RejectionCLIParse)
			for _, s := range []string{owner, flag, sub, arg, stateDir} {
				if strings.Contains(row.RawInput, s) || strings.Contains(row.ErrorText, s) {
					t.Errorf("a row column holds %q, typed by the operator:\n%s\n%s", s, row.RawInput, row.ErrorText)
				}
			}
		})
	}
}

// TestInvocationLogCLI_TopicRefusalsWriteNoRow: a Topic refusal is a
// parsed command's outcome, not a rejection, so with the log on
// an undeclared caller, a bot naming an owner and an admin naming a
// malformed owner each get their refusal on both surfaces and leave the
// invocation log empty.
func TestInvocationLogCLI_TopicRefusalsWriteNoRow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{QueryLog: true})
	for _, c := range []struct {
		name   string
		caller testkit.SurfaceCaller
		req    testkit.TopicRequest
		want   string
	}{
		{"undeclared caller", testkit.SurfaceCaller{}, topicUsageReq(), core.RefusalAcceptedCallerIdentityRequired},
		{"bot naming an owner", d.Caller(testkit.RosterBotFresh), topicOwnerReq(testkit.TopicUsageBotTwo.Owner), core.RefusalAdminCallerRequired},
		{"admin naming a malformed owner", d.Admin(), topicOwnerReq(testkit.CallerMalformedPosterID), core.TopicTextOwnerMalformed},
	} {
		t.Run(c.name, func(t *testing.T) {
			for surface, r := range d.Topic(t, ctx, c.req, c.caller) {
				if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != c.want {
					t.Errorf("%s: %q, rejected %v, err %v; want the refusal %q", surface, text, rejected, err, c.want)
				}
			}
			rows, err := testkit.ReadInvocationLogStateDir(topicStepCtx(t), d.StateDir)
			if err != nil {
				t.Fatalf("ReadInvocationLogStateDir: %v", err)
			}
			if len(rows) != 0 {
				t.Errorf("invocation_log has %d row(s) after a refusal; want none: %+v", len(rows), rows)
			}
		})
	}
	// Control: a parse rejection lands a row in this state directory, so the
	// empty reads above are not a missing table.
	runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpUsage), "--"+topicRuntimeValue(t, "f")))
	rows, err := testkit.ReadInvocationLogStateDir(topicStepCtx(t), d.StateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 1 {
		t.Errorf("control: invocation_log has %d row(s) after one parse rejection; want 1", len(rows))
	}
}
