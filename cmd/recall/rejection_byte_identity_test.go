package main

// Byte-identity pins across the heuristic replacement.
//
// This file guards the transition that replaces the isUsageError prose
// heuristic with the typed rejectionError stamp: the mechanism must change
// ZERO stderr bytes and NO exit codes. Every case below pins the CURRENT
// pre-change behavior of Execute byte-exactly — FULL-STRING equality (never
// Contains), exit code exactly 1, and stdout asserted empty where it is empty
// today — so any future drift in the operator-visible "recall: <err>" line, in
// the usage-block augmentation split, or in the exit code fails loudly.
//
// The load-bearing case is the positional-Args rejection (query extra1 extra2):
// unknown-command and positional-Args rejections are mechanically
// indistinguishable to the classifier (both marker-unset, unstamped), yet only
// unknown-command gets a usage block appended today. Pinning that NO usage
// block appears on the Args rejection guards the usageAugmentPrefix
// discriminator that preserves the byte-exact split.
//
// Where a message embeds a nondeterministic path (the invalid --state-dir
// case), the deterministic prefix/suffix bytes around the substituted path are
// pinned rather than the whole string.
//
// Two unknown-name shapes pin that cutting the recorded row after
// the name changes no printed byte: an unknown root command followed by
// argument tokens prints exactly what a lone unknown name prints, and an
// unknown subcommand plus a flag error under a non-runnable group prints
// pflag's own line, never the fixed `unknown command` form the row records
// (rejection_unknown_name_test.go pins the row).
// Read-only capture adds only the newly required invocation-log diagnostic.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// An unwritable invocation log adds one diagnostic without changing refusal bytes.
func TestRejectionByteIdentity_ReadOnlyCapture(t *testing.T) {
	for _, capture := range []string{"on", "off"} {
		t.Run(capture, func(t *testing.T) {
			testkit.SkipIfRoot(t)
			isolate(t)
			if capture == "off" {
				t.Setenv(config.QueryLogEnvVar, "off")
			}
			dir := t.TempDir() // A usable DB is unnecessary to diagnose the drop.
			testkit.DenyStateWrites(t, dir)
			before := testkit.SnapshotDir(t, dir)
			code, out, diag := run(t, "--state-dir", dir, "query", "--nope")
			refusal := "recall: unknown flag: --nope\n"
			dropped := "recall invocation-log: insert failed for surface cli class cli_parse: state directory is read-only\n"
			if code != 1 || out != "" {
				t.Errorf("rejected call: exit=%d stdout=%q; want exit=1 stdout empty", code, out)
			}
			// The diagnostic is a side channel; the refusal itself retains
			// its bytes. Its position relative to the refusal is unspecified.
			if capture == "on" {
				if strings.Count(diag, dropped) != 1 {
					t.Errorf("dropped-row diagnostics=%d; want exactly one; stderr=%q", strings.Count(diag, dropped), diag)
				}
				diag = strings.Replace(diag, dropped, "", 1)
			}
			if diag != refusal {
				t.Errorf("refusal stderr=%q; want %q", diag, refusal)
			}
			if diff := before.Diff(testkit.SnapshotDir(t, dir)); len(diff) != 0 {
				t.Errorf("rejected call changed state: %v", diff)
			}
		})
	}
}

// rootUsageBlock is the exact usage text cobra renders for the root command,
// appended to stderr after the "recall: <err>" line ONLY for unknown-command
// rejections (usageAugmentPrefix). Pinned verbatim so a change to the command
// tree, flag set, or usage template is caught as a byte-identity regression.
// The global --principal / --principal-env flags, the
// `conversation` command group (whose name widens the command
// column), the `topic` group and annotate's admin-only note are the extended --help
// contract permits. The `ingest` group (`ingest slack forget`) was removed
// with the legacy Slack tail.
const rootUsageBlock = "Usage:\n" +
	"  recall [command]\n" +
	"\n" +
	"Available Commands:\n" +
	"  annotate     Attach tags and key/value entries to an item (admin only in a connector deployment)\n" +
	"  completion   Generate the autocompletion script for the specified shell\n" +
	"  conversation Read conversation membership, within the caller's visible conversations\n" +
	"  fetch        Read full stored message text by item ID\n" +
	"  help         Help about any command\n" +
	"  mcp-stdio    Bridge a stdio MCP client to a recall serve MCP surface\n" +
	"  poster       List and read poster records\n" +
	"  query        Browse or search items in the recall index\n" +
	"  secrets      Operator checks on recall's secrets file (CLI-only)\n" +
	"  serve        Run the recall service as a resident process\n" +
	"  status       Report the query and ingest path availability\n" +
	"  supervise    Keep recall serve and its sidecars running under recall's supervisor (CLI-only)\n" +
	"  topic        Read and keep a bot's private Topics\n" +
	"\n" +
	"Flags:\n" +
	"      --principal string       declare the caller's poster ID (<instance>:<native-id>); exclusive with --principal-env\n" +
	"      --principal-env string   declare the caller by naming an environment variable that holds its poster ID or the admin secret; exclusive with --principal\n" +
	"      --state-dir string       path to the recall state directory (overrides RECALL_STATE_DIR)\n" +
	"\n" +
	"Use \"recall [command] --help\" for more information about a command.\n"

// posterUsageBlock is the exact usage text cobra renders for the poster
// group. On a flag error under the group, cobra itself prints it to stdout,
// followed by a blank line (its Println).
const posterUsageBlock = "Usage:\n" +
	"  recall poster [command]\n" +
	"\n" +
	"Available Commands:\n" +
	"  conversations List the conversations a poster is in, within the caller's visible conversations\n" +
	"  get           Show one poster's record, including its name history\n" +
	"  list          List poster records, sorted by poster ID\n" +
	"  lookup        Look up posters by name, ranked by match score\n" +
	"\n" +
	"Flags:\n" +
	"  -h, --help   help for poster\n" +
	"\n" +
	"Global Flags:\n" +
	"      --principal string       declare the caller's poster ID (<instance>:<native-id>); exclusive with --principal-env\n" +
	"      --principal-env string   declare the caller by naming an environment variable that holds its poster ID or the admin secret; exclusive with --principal\n" +
	"      --state-dir string       path to the recall state directory (overrides RECALL_STATE_DIR)\n" +
	"\n" +
	"Use \"recall poster [command] --help\" for more information about a command.\n"

// TestRejectionByteIdentity_ParseAndValidation pins the exact stderr, the
// exact stdout (empty unless wantStdout says otherwise), and exit code 1 for
// every parse-phase and validation-phase rejection whose message is fully
// deterministic. Table-driven: each case's wantStderr is the COMPLETE
// stderr, compared with full-string equality.
func TestRejectionByteIdentity_ParseAndValidation(t *testing.T) {
	cases := []struct {
		name       string
		args       []string
		wantStderr string
		// wantStdout is the complete stdout; "" means stdout is empty.
		wantStdout string
	}{
		{
			// Unknown command: the "recall:" line is FOLLOWED by the root usage
			// block. This is the only rejection family that gets a usage block
			// appended (usageAugmentPrefix matches "unknown command").
			name:       "unknown_command_appends_root_usage",
			args:       []string{"this-command-does-not-exist"},
			wantStderr: "recall: unknown command \"this-command-does-not-exist\" for \"recall\"\n" + rootUsageBlock,
		},
		{
			// Unknown command followed by positionals, a flag, `--` and more
			// tokens: the row records the name only, yet stderr is
			// byte-identical to the lone name's above.
			name:       "unknown_command_with_trailing_tokens_prints_as_lone_name",
			args:       []string{"this-command-does-not-exist", "stray-one", "--stray-flag", "--", "stray-two"},
			wantStderr: "recall: unknown command \"this-command-does-not-exist\" for \"recall\"\n" + rootUsageBlock,
		},
		{
			// Unknown subcommand plus an argument plus a flag error under the
			// non-runnable poster group: stderr is pflag's line alone, never
			// the fixed `unknown command "nosuchsub" for "recall poster"`
			// form the row records; the usage is cobra's own, on stdout.
			name:       "group_unknown_subcommand_flag_error_prints_pflag_line",
			args:       []string{"poster", "nosuchsub", "stray-one", "--no-such-flag"},
			wantStderr: "recall: unknown flag: --no-such-flag\n",
			wantStdout: posterUsageBlock + "\n",
		},
		{
			// Positional-Args rejection (query is MaximumNArgs(1)). LOAD-BEARING:
			// mechanically indistinguishable from an unknown command (marker
			// unset, unstamped) yet gets NO usage block. Pin that the stderr is
			// exactly the "recall:" line with nothing appended.
			name:       "positional_args_rejection_no_usage_block",
			args:       []string{"query", "extra1", "extra2"},
			wantStderr: "recall: accepts at most 1 arg(s), received 2\n",
		},
		{
			// Unknown flag (pflag ParseFlags failure via the flag-error hook).
			// pflag carries its own diagnostic; usageAugmentPrefix does not
			// match, so no root usage block is appended.
			name:       "unknown_flag_no_usage_block",
			args:       []string{"query", "--nope"},
			wantStderr: "recall: unknown flag: --nope\n",
		},
		{
			name:       "missing_flag_value_no_usage_block",
			args:       []string{"query", "--k"},
			wantStderr: "recall: flag needs an argument: --k\n",
		},
		{
			// Invalid int value for --k (IntVar): pflag's strconv diagnostic.
			name:       "invalid_int_flag_value_no_usage_block",
			args:       []string{"query", "--k", "abc"},
			wantStderr: "recall: invalid argument \"abc\" for \"--k\" flag: strconv.ParseInt: parsing \"abc\": invalid syntax\n",
		},
		{
			// Invalid float value for --half-life-days (Float64Var).
			name:       "invalid_float_flag_value_no_usage_block",
			args:       []string{"query", "--half-life-days", "x"},
			wantStderr: "recall: invalid argument \"x\" for \"--half-life-days\" flag: strconv.ParseFloat: parsing \"x\": invalid syntax\n",
		},
		{
			// Run-phase validation error: --k 0 fails the >= 1 inline check
			// stamped cli_validation. Reaches the run phase (marker set) yet the
			// operator-visible bytes are the same "recall: <err>" line with no
			// usage block.
			name:       "validation_k_below_minimum_no_usage_block",
			args:       []string{"query", "--k", "0"},
			wantStderr: "recall: --k: must be >= 1 (got 0)\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			// A deterministic state dir keeps the run-phase validation case
			// (--k 0) from touching any real or default state directory before
			// it rejects.
			stateDir := filepath.Join(t.TempDir(), "s")
			args := append([]string{"--state-dir", stateDir}, tc.args...)

			code, stdout, stderr := run(t, args...)

			if code != 1 {
				t.Fatalf("exit code: got %d, want 1", code)
			}
			if stdout != tc.wantStdout {
				t.Fatalf("stdout byte-identity drift:\n got %q\nwant %q", stdout, tc.wantStdout)
			}
			if stderr != tc.wantStderr {
				t.Fatalf("stderr byte-identity drift:\n got %q\nwant %q", stderr, tc.wantStderr)
			}
		})
	}
}

// TestRejectionByteIdentity_ExecutionStateDirError pins the unwrapped
// execution-path rejection whose message embeds a nondeterministic path. The
// path is substituted at runtime, so this case pins the deterministic
// prefix/suffix bytes around it rather than the whole string, plus empty
// stdout and exit code 1.
func TestRejectionByteIdentity_ExecutionStateDirError(t *testing.T) {
	isolate(t)

	// Point --state-dir at a regular file so ResolveStateDir rejects it as
	// "exists but is not a directory". This is an unwrapped execution-path
	// error (no cli_validation stamp): the byte-identity contract still holds.
	bad := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(bad, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed regular file: %v", err)
	}

	code, stdout, stderr := run(t, "--state-dir", bad, "query")

	if code != 1 {
		t.Fatalf("exit code: got %d, want 1", code)
	}
	if stdout != "" {
		t.Fatalf("stdout: got %q, want empty", stdout)
	}

	// The path is nondeterministic (t.TempDir); pin the exact bytes on either
	// side of the substituted path with full-string equality on each half.
	wantPrefix := "recall: state directory \""
	wantSuffix := "\" (from --state-dir flag) exists but is not a directory\n"
	if !strings.HasPrefix(stderr, wantPrefix) {
		t.Fatalf("stderr prefix drift:\n got %q\nwant prefix %q", stderr, wantPrefix)
	}
	if !strings.HasSuffix(stderr, wantSuffix) {
		t.Fatalf("stderr suffix drift:\n got %q\nwant suffix %q", stderr, wantSuffix)
	}
	// The substituted middle must be exactly the path we passed — assert the
	// full string equals prefix+path+suffix so no stray bytes hide between.
	want := wantPrefix + bad + wantSuffix
	if stderr != want {
		t.Fatalf("stderr byte-identity drift:\n got %q\nwant %q", stderr, want)
	}
}
