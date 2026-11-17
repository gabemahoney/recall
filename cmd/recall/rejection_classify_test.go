package main

// Rejection classification-table pin. This file exercises the package-internal
// `execute` seam (main.go) — the entry point that runs the REAL ExecuteC path
// and returns the exit code PLUS the classification outcome — and asserts the
// three-way rule end to end at the funnel:
//
//   - cli_parse for pflag ParseFlags failures (unknown flag, missing flag
//     value, invalid int value) AND for the unset-marker shapes (unknown
//     command, positional-Args rejection);
//   - cli_parse, too, for every unknown-name shape whose recorded row
//      cuts after the name: an unknown root command followed by
//     positionals and flags, or after the root flags (--state-dir and
//     --principal, bare and `=`, and --principal-env); an unknown
//     subcommand under `topic`, `secrets` and `supervise` followed by more
//     tokens; and an unknown subcommand with arguments and a flag error under a
//     non-runnable group (`poster`). The cut changes only the row, so
//     these rows pin that the class, the exit code and the bytes printed
//     stay as they were;
//   - cli_validation for run-phase, pre-core input-validation rejections
//     stamped inside query.go, annotate.go, poster.go, membership.go and fetch.go;
//   - NO classification (present==false) for an unstamped run-phase error
//     (environment resolution failing on a state-dir that is a regular file,
//     unwrapped), for the poster and membership core results
//     (an unknown poster ID, a cursor another operation issued, a lookup
//     name empty after normalization), and for every exit-0 path.
//
// Every class assertion compares against internal/core typed constants
// (core.RejectionCLIParse / core.RejectionCLIValidation), NEVER a string
// literal or error prose. For each error row the test asserts exit
// code 1 and that requesting the classification through `execute` produces
// byte-identical stdout/stderr to the exit-code-only `Execute` wrapper on the
// same argv (classification must never perturb output).
//
// NOT in scope (owned elsewhere — do not duplicate here):
//   - what an unknown-name rejection's row records (the cut argv and the
//     error text), and the unknown-name shapes that write no row
//     (rejection_unknown_name_test.go);
//   - the cobra parse-shape probes (parse_shape_probe_test.go), which pin the
//     empirical cobra ordering the marker rule depends on;
//   - the root PersistentPreRun guard (persistentprerun_guard_test.go), which
//     forbids any non-root PersistentPreRun.

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// runExecute drives the package-internal `execute` seam in-process, returning
// the exit code, captured stdout/stderr, and the classification. It is
// the classification-aware sibling of main_test.go's run helper (which routes
// through the exit-code-only Execute wrapper).
func runExecute(t *testing.T, args ...string) (int, string, string, classification) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code, cls := execute(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String(), cls
}

// classifyStateDirToken stands, in a classification row's argv, for a
// state directory the row's subtest owns; the loop replaces it (alone or
// after `--state-dir=`) before running the row.
const classifyStateDirToken = "<state-dir>"

// TestExecute_ClassificationTable pins the full classification table at
// the execute funnel: each error row names its expected class via a core
// constant, and the no-class rows assert present==false.
func TestExecute_ClassificationTable(t *testing.T) {
	tooManyFetchIDs := []string{"fetch"}
	for range core.MaxFetchIDs + 1 {
		tooManyFetchIDs = append(tooManyFetchIDs, "1")
	}
	tests := []struct {
		name string
		args []string
		// want is the expected class; wantPresent gates whether a class is
		// expected at all (present==false rows leave want at its zero value).
		want        core.RejectionClass
		wantPresent bool
	}{
		// Fetch's type checks belong to cli_parse; exposed core validation
		// belongs to cli_validation, including a negative ID after --.
		{
			name: "cli_parse/fetch_noninteger", args: []string{"fetch", "word"},
			want: core.RejectionCLIParse, wantPresent: true,
		},
		{
			name: "cli_parse/fetch_int64_overflow", args: []string{"fetch", "9223372036854775808"},
			want: core.RejectionCLIParse, wantPresent: true,
		},
		{
			name: "cli_parse/fetch_bare_negative", args: []string{"fetch", "-1"},
			want: core.RejectionCLIParse, wantPresent: true,
		},
		{
			name: "cli_parse/fetch_query_flag", args: []string{"fetch", "1", "--k", "1"},
			want: core.RejectionCLIParse, wantPresent: true,
		},
		{
			name: "cli_parse/fetch_invalid_presentation", args: []string{"fetch", "1", "--json=maybe"},
			want: core.RejectionCLIParse, wantPresent: true,
		},
		{
			name: "cli_validation/fetch_missing_ids_empty_cursor", args: []string{"fetch", "--cursor="},
			want: core.RejectionCLIValidation, wantPresent: true,
		},
		{
			name: "cli_validation/fetch_supplied_count", args: tooManyFetchIDs,
			want: core.RejectionCLIValidation, wantPresent: true,
		},
		{
			name: "cli_validation/fetch_range", args: []string{"fetch", "0"},
			want: core.RejectionCLIValidation, wantPresent: true,
		},
		{
			name: "cli_validation/fetch_negative_after_separator", args: []string{"fetch", "--", "-1"},
			want: core.RejectionCLIValidation, wantPresent: true,
		},
		{
			name: "cli_validation/fetch_cursor_with_ids", args: []string{"fetch", "--cursor", "any-token", "1"},
			want: core.RejectionCLIValidation, wantPresent: true,
		},
		// --- cli_parse: unset-marker shapes (unknown command, Args rejection) ---
		{
			name:        "cli_parse/unknown_command",
			args:        []string{"nosuchcmd"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/positional_rejection_status_noargs",
			args:        []string{"status", "extra-arg"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/positional_rejection_poster_get_exactargs",
			args:        []string{"poster", "get"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- cli_parse: pflag ParseFlags failures (flag-error hook) ---
		{
			name:        "cli_parse/unknown_flag",
			args:        []string{"query", "--no-such-flag"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/missing_flag_value",
			args:        []string{"query", "--k"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/invalid_flag_value",
			args:        []string{"query", "--k", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- cli_validation: run-phase, pre-core input validation ---
		{
			name:        "cli_validation/query_k_zero",
			args:        []string{"query", "--k", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			// --poster is presence-aware: an explicit empty value reaches
			// validation and is stamped cli_validation before any DB access.
			name:        "cli_validation/query_poster_empty",
			args:        []string{"query", "--poster", testkit.PosterFilterQueryEmpty},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/query_poster_whitespace_only",
			args:        []string{"query", "--poster", testkit.PosterFilterQueryWhitespace},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			// Pre-core annotate validation stamped inside parseSetEntries
			// (--set with no '='). The "neither --tag nor --set" case is a
			// POST-core EmptyAnnotateError (unstamped by design), so
			// it is deliberately NOT the row exercised here.
			name:        "cli_validation/annotate_set_missing_equals",
			args:        []string{"annotate", "1", "--set", "novalue"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		// --- poster list|get: parse rejections ---
		{
			name:        "cli_parse/poster_list_unknown_flag",
			args:        []string{"poster", "list", "--no-such-flag"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_list_invalid_bool_value",
			args:        []string{"poster", "list", "--bot=maybe"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_list_invalid_int_value",
			args:        []string{"poster", "list", "--k", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_list_positional_rejection_noargs",
			args:        []string{"poster", "list", "extra-arg"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_get_missing_id_exactargs",
			args:        []string{"poster", "get"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_get_two_ids_exactargs",
			args:        []string{"poster", "get", "a:1", "b:2"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- poster list|get: pre-core validation (posterCLIValidationError) ---
		{
			name:        "cli_validation/poster_list_k_zero",
			args:        []string{"poster", "list", "--k", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_list_k_over_max",
			args:        []string{"poster", "list", "--k", strconv.Itoa(core.MaxK + 1)},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_list_max_total_zero",
			args:        []string{"poster", "list", "--max-total", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_list_empty_source",
			args:        []string{"poster", "list", "--source", ""},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_list_cursor_with_fresh_flag",
			args:        []string{"poster", "list", "--cursor", "any-token", "--bot"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_get_malformed_id",
			args:        []string{"poster", "get", "no-separator"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		// --- poster lookup: parse rejections ---
		{
			name:        "cli_parse/poster_lookup_two_positionals_maximumnargs",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, testkit.NameLookupQueryDemo},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_lookup_unknown_flag",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--no-such-flag"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_lookup_invalid_bool_value",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--exact=maybe"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_lookup_invalid_k_value",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--k", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_lookup_invalid_max_total_value",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--max-total", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- poster lookup: pre-core validation (posterCLIValidationError) ---
		{
			name:        "cli_validation/poster_lookup_missing_name",
			args:        []string{"poster", "lookup"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_missing_name_with_fresh_flag",
			args:        []string{"poster", "lookup", "--exact"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_k_zero",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--k", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_k_over_max",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--k", strconv.Itoa(core.MaxK + 1)},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_max_total_zero",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--max-total", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_cursor_with_name",
			args:        []string{"poster", "lookup", testkit.NameLookupQueryLadder, "--cursor", "any-token"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_lookup_cursor_with_fresh_flag",
			args:        []string{"poster", "lookup", "--cursor", "any-token", "--exact=false"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		// --- poster conversations, conversation members: parse rejections ---
		{
			name:        "cli_parse/poster_conversations_two_positionals_maximumnargs",
			args:        []string{"poster", "conversations", "a:1", "b:2"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_conversations_invalid_k_value",
			args:        []string{"poster", "conversations", "a:1", "--k", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/conversation_members_unknown_flag",
			args:        []string{"conversation", "members", "a:1", "--no-such-flag"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/conversation_members_invalid_max_total_value",
			args:        []string{"conversation", "members", "a:1", "--max-total", "not-a-number"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- poster conversations, conversation members: pre-core validation ---
		{
			name:        "cli_validation/poster_conversations_missing_poster_id",
			args:        []string{"poster", "conversations"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_conversations_malformed_poster_id",
			args:        []string{"poster", "conversations", "no-separator"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_conversations_k_over_max",
			args:        []string{"poster", "conversations", "a:1", "--k", strconv.Itoa(core.MaxK + 1)},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/poster_conversations_cursor_with_poster_id",
			args:        []string{"poster", "conversations", "a:1", "--cursor", "any-token"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/conversation_members_missing_reference",
			args:        []string{"conversation", "members", "--k", "2"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/conversation_members_malformed_reference",
			args:        []string{"conversation", "members", "no-separator"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/conversation_members_k_zero",
			args:        []string{"conversation", "members", "a:1", "--k", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/conversation_members_max_total_zero",
			args:        []string{"conversation", "members", "a:1", "--max-total", "0"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name:        "cli_validation/conversation_members_cursor_with_fresh_flag",
			args:        []string{"conversation", "members", "--cursor", "any-token", "--max-total", "5"},
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			// Both caller flags on a Topic command: a caller-flag rule.
			name: "cli_validation/topic_usage_principal_and_principal_env",
			args: append(testkit.TopicCommand(testkit.TopicOpUsage),
				"--"+principalFlagName, testkit.ContractPosterID,
				"--"+principalEnvFlagName, "NO_SUCH_CALLER_VAR"),
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			// The same rule on the reads, paging flags beside it.
			name: "cli_validation/topic_get_principal_and_principal_env",
			args: append(testkit.TopicCommand(testkit.TopicOpGet), testkit.TopicKeyPlaceholder,
				testkit.TopicFlag(testkit.TopicParamK), "1",
				"--"+principalFlagName, testkit.ContractPosterID,
				"--"+principalEnvFlagName, "NO_SUCH_CALLER_VAR"),
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			// The same rule on the alias commands, an alias beside it.
			name: "cli_validation/topic_alias_add_principal_and_principal_env",
			args: append(testkit.TopicCommand(testkit.TopicOpAliasAdd), testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat,
				"--"+principalFlagName, testkit.ContractPosterID,
				"--"+principalEnvFlagName, "NO_SUCH_CALLER_VAR"),
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		{
			name: "cli_validation/topic_alias_remove_principal_and_principal_env",
			args: append(testkit.TopicCommand(testkit.TopicOpAliasRemove), testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat,
				"--"+principalFlagName, testkit.ContractPosterID,
				"--"+principalEnvFlagName, "NO_SUCH_CALLER_VAR"),
			want:        core.RejectionCLIValidation,
			wantPresent: true,
		},
		// --- cli_parse: unknown-name shapes whose row cuts after
		// the name (rejection_unknown_name_test.go pins the row) ---
		{
			name:        "cli_parse/unknown_command_then_positionals_and_flags",
			args:        []string{"nosuchcmd", "stray-one", "--stray-flag", "--", "stray-two"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/unknown_command_after_state_dir_bare",
			args:        []string{"--state-dir", classifyStateDirToken, "nosuchcmd", "stray-one"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/unknown_command_after_state_dir_equals",
			args:        []string{"--state-dir=" + classifyStateDirToken, "nosuchcmd", "stray-one"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/unknown_command_after_principal_bare",
			args:        []string{"--principal", testkit.ContractPosterID, "nosuchcmd", "stray-one"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/unknown_command_after_principal_equals",
			args:        []string{"--principal=" + testkit.ContractPosterID, "nosuchcmd", "stray-one"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/unknown_command_after_principal_env",
			args:        []string{"--principal-env", "NO_SUCH_CALLER_VAR", "nosuchcmd", "stray-one"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			// An unknown subcommand under the Topic group, then more tokens.
			name:        "cli_parse/topic_unknown_subcommand_then_tokens",
			args:        append(testkit.TopicGroupCommand(), "nosuchsub", "stray-one", "stray-two"),
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/secrets_unknown_subcommand_then_tokens",
			args:        []string{"secrets", "nosuchsub", "stray-one", "stray-two"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/supervise_unknown_subcommand_then_tokens",
			args:        []string{"supervise", "nosuchsub", "stray-one", "stray-two"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		{
			name:        "cli_parse/poster_unknown_subcommand_arguments_and_flag_error",
			args:        []string{"poster", "nosuchsub", "stray-one", "--no-such-flag"},
			want:        core.RejectionCLIParse,
			wantPresent: true,
		},
		// --- no classification: exit-0 path never classifies ---
		{
			name:        "no_class/help_flag_exit_zero",
			args:        []string{"--help"},
			want:        "",
			wantPresent: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			args := make([]string, len(tc.args))
			for i, a := range tc.args {
				args[i] = strings.ReplaceAll(a, classifyStateDirToken, stateDir)
			}
			tc.args = args

			code, stdout, stderr, cls := runExecute(t, tc.args...)

			// Exit-0 rows must exit 0 and carry no class; error rows exit 1.
			if !tc.wantPresent {
				if code != 0 {
					t.Fatalf("exit-0 row exited %d, want 0. stderr=%q", code, stderr)
				}
			} else if code != 1 {
				t.Fatalf("error row exited %d, want 1. stderr=%q", code, stderr)
			}

			if cls.present != tc.wantPresent {
				t.Fatalf("classification present = %v, want %v (class=%q)", cls.present, tc.wantPresent, cls.class)
			}
			if tc.wantPresent && cls.class != tc.want {
				t.Fatalf("classification class = %q, want %q", cls.class, tc.want)
			}

			// The classification outcome must never alter the operator-visible
			// output relative to the exit-code-only Execute wrapper on the same
			// argv. Re-run through Execute and compare byte-for-byte.
			var eStdout, eStderr bytes.Buffer
			eCode := Execute(tc.args, &eStdout, &eStderr)
			if eCode != code {
				t.Fatalf("Execute exit %d != execute exit %d", eCode, code)
			}
			if eStdout.String() != stdout {
				t.Fatalf("Execute stdout differs from execute:\n Execute=%q\n execute=%q", eStdout.String(), stdout)
			}
			if eStderr.String() != stderr {
				t.Fatalf("Execute stderr differs from execute:\n Execute=%q\n execute=%q", eStderr.String(), stderr)
			}
		})
	}
}

// TestExecute_UnstampedRunPhaseErrorNoClass pins the default-deny edge
// separately because it needs on-disk setup: a --state-dir pointing at a
// regular file. Environment resolution (resolveStateDir) fails in the run
// phase AFTER the marker is set, and the error is left UNWRAPPED, so the
// marker-set-but-unstamped branch of classifyOutcome yields no class.
func TestExecute_UnstampedRunPhaseErrorNoClass(t *testing.T) {
	isolate(t)

	// A regular file where a directory is expected makes ResolveStateDir fail.
	bad := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(bad, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed regular file: %v", err)
	}

	code, _, stderr, cls := runExecute(t, "--state-dir", bad, "query")
	if code != 1 {
		t.Fatalf("unstamped run-phase error exited %d, want 1. stderr=%q", code, stderr)
	}
	if cls.present {
		t.Fatalf("unstamped run-phase error must yield no class, got %q", cls.class)
	}
}

// TestExecute_PosterCoreResultsNoClass pins that the poster rejections
// the core returns stay unstamped, as annotate's unknown item and
// query's undecodable cursor do: an unknown well-formed poster ID, a
// cursor issued by `recall query` (to list, to lookup and to both
// membership reads) and a lookup name that is empty after normalization
// (an empty argument included: present, so it passes the binding's
// presence check) exit 1 with no class, so no rejection row is written.
// All reach the core, so each runs against a fresh state directory.
func TestExecute_PosterCoreResultsNoClass(t *testing.T) {
	queryCursor, err := core.EncodeCursor(&core.CursorPayload{Query: core.NormalizedQuery{K: 1, MaxTotal: 2}, Delivered: 1})
	if err != nil {
		t.Fatalf("encode query cursor: %v", err)
	}
	tests := []struct {
		name      string
		args      []string
		connector bool
	}{
		{name: "poster_get_not_found", args: []string{"poster", "get", testkit.PosterPagingAbsentID}},
		{name: "poster_list_query_cursor", args: []string{"poster", "list", "--cursor", queryCursor}},
		{name: "poster_lookup_empty_name", args: []string{"poster", "lookup", testkit.NameLookupEmptyQueryBlank}},
		{name: "poster_lookup_name_empty_after_normalization", args: []string{"poster", "lookup", testkit.NameLookupEmptyQueryAtSpaced}},
		{name: "poster_lookup_query_cursor", args: []string{"poster", "lookup", "--cursor", queryCursor}},
		{name: "poster_conversations_query_cursor", args: []string{"poster", "conversations", "--cursor", queryCursor}},
		{name: "conversation_members_query_cursor", args: []string{"conversation", "members", "--cursor", queryCursor}},
		{name: "fetch_malformed_cursor", args: []string{"fetch", "--cursor", "malformed"}},
		{name: "fetch_query_cursor", args: []string{"fetch", "--cursor", queryCursor}},
		{name: "fetch_caller_refusal", args: []string{"fetch", "1"}, connector: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			if tc.connector {
				if err := os.MkdirAll(stateDir, 0o700); err != nil {
					t.Fatal(err)
				}
				testkit.ConnectorsSingleDisabled(filepath.Join(t.TempDir(), "absent.jsonl")).Write(t, stateDir)
				testkit.VisibilityEmpty().Write(t, stateDir)
			}
			args := append([]string{"--state-dir", stateDir}, tc.args...)
			code, _, stderr, cls := runExecute(t, args...)
			if code != 1 {
				t.Fatalf("exit %d, want 1. stderr=%q", code, stderr)
			}
			if cls.present {
				t.Fatalf("core result must yield no class, got %q (stderr=%q)", cls.class, stderr)
			}
		})
	}
}
