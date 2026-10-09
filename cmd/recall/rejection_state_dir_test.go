package main

// The choice of the state dir a CLI rejection's invocation-log row is
// written under (rejectionStateDirFlag, main.go; bug b.gqy), from argv and
// what cobra's parse left of --state-dir (parsedStateDir). When the parse
// set the flag or ran to the end, its answer stands and argv is not read,
// so text that only looks like --state-dir (another flag's value, a
// positional after `--`) never picks the directory. Cobra rejects an
// unknown command before it parses any flag and stops at a flag error, so
// then argv is read for the flag the parser never reached. Either way a
// --state-dir with no usable value writes nothing rather than fall back to
// RECALL_STATE_DIR or the default.
//
// This file pins the function's answer per argv and parse shape. That the
// real binary writes the row only where this picks, under a hermetic HOME
// and XDG tree, is test/acceptance/invocation_log_cli_rows_test.go's
// TestInvocationLogCLI_RowOnlyInFlagStateDir.

import "testing"

func TestRejectionStateDirFlag(t *testing.T) {
	const unknown = "no-such-command"
	var (
		// notReached: cobra never parsed --state-dir (an unknown command,
		// or a flag error ahead of it).
		notReached = parsedStateDir{}
		// parsedAbsent: cobra parsed the whole line and found no --state-dir.
		parsedAbsent = parsedStateDir{complete: true}
	)
	cases := []struct {
		name   string
		args   []string
		parsed parsedStateDir
		want   string
		wantOK bool
	}{
		// The parse set the flag or ran to the end: its answer, argv unread.
		{"complete_parse_flag_value", []string{"query", "--state-dir", "/a", "--k", "0"}, parsedStateDir{value: "/a", changed: true, complete: true}, "/a", true},
		{"set_flag_wins_over_argv_after_flag_error", []string{"query", "--state-dir", "/a", "--nope", "--state-dir=/b"}, parsedStateDir{value: "/a", changed: true}, "/a", true},
		{"complete_parse_text_in_another_flags_value", []string{"query", "--intent", "--state-dir=/a", "--k", "0", "hello"}, parsedAbsent, "", true},
		{"complete_parse_text_after_double_dash", []string{"query", "--", "--state-dir", "/a"}, parsedAbsent, "", true},
		{"complete_parse_flag_given_empty", []string{"--state-dir=", "query", "--k", "0"}, parsedStateDir{changed: true, complete: true}, "", false},
		{"set_empty_flag_wins_over_argv_after_flag_error", []string{"query", "--state-dir=", "--nope", "--state-dir=/b"}, parsedStateDir{changed: true}, "", false},
		// No --state-dir: resolution is left to the environment or default.
		{"no_flag", []string{"query", "--nope"}, notReached, "", true},
		{"empty_argv", nil, notReached, "", true},
		{"similar_flag_names_ignored", []string{"--state-directory=/a", "--state-dir-x", "/b", unknown}, notReached, "", true},
		// Cobra never reached the flag: argv names the directory.
		{"bare_after_unknown_command", []string{unknown, "--state-dir", "/a"}, notReached, "/a", true},
		{"equals_before_unknown_command", []string{"--state-dir=/a", unknown}, notReached, "/a", true},
		{"bare_after_flag_error", []string{"query", "--nope", "--state-dir", "/a"}, notReached, "/a", true},
		{"last_occurrence_wins", []string{"--state-dir", "/a", unknown, "--state-dir=/b"}, notReached, "/b", true},
		{"after_double_dash", []string{unknown, "--", "--state-dir", "/a"}, notReached, "/a", true},
		// The token after a bare --state-dir is its value, as the flag
		// parser takes it, even when it looks like a flag.
		{"bare_value_that_looks_like_a_flag", []string{unknown, "--state-dir", "--k"}, notReached, "--k", true},
		{"later_value_replaces_earlier_empty", []string{"--state-dir=", unknown, "--state-dir", "/b"}, notReached, "/b", true},
		// A --state-dir with no usable value: no row at all.
		{"trailing_bare_flag", []string{unknown, "--state-dir"}, notReached, "", false},
		{"equals_empty", []string{unknown, "--state-dir="}, notReached, "", false},
		{"bare_empty_argument", []string{unknown, "--state-dir", ""}, notReached, "", false},
		{"later_empty_replaces_earlier_value", []string{"--state-dir", "/a", unknown, "--state-dir="}, notReached, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := rejectionStateDirFlag(tc.args, tc.parsed)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("rejectionStateDirFlag(%q, %+v) = (%q, %v), want (%q, %v)",
					tc.args, tc.parsed, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}
