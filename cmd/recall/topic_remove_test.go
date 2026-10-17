package main

// The `recall topic remove` and `recall topic delete` bindings (SR-5.1,
// SR-4.5, SR-7.1, SR-7.4, SR-14.2), driven in-process through Execute under
// isolate() over one prepared enforced deployment, copied per case (the
// topic_test.go fixtures). A Topic is created by a real `topic add` before
// each remove or delete; keys and values come from testkit.
//
//   - remove's input: the key, then positionals, a --values-file or standard
//     input, one 0-based list; the splitting rule over the shared input-file
//     contents; the per-call limit past 1 MiB, counted from every source; the
//     unreadable-file text naming only the flag and its place in the
//     read order;
//   - the fixed parse texts and core's key and value texts for both
//     commands; delete takes at most one positional and has no
//     --values-file;
//   - the tables (POSITION and OUTCOME rows for remove; state: absent for
//     delete) and --json (core's encoding plus one newline), a missing Topic,
//     removing the last value, deleting a Topic and a second
//     delete.
//
// Not here: rejection rows (rejection_topic_test.go), the secrets-file reads
// (secrets_readers_test.go), core's semantics and the closures.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// opArgvTT is `--state-dir dir <decl> topic <op> <extra...>`.
func opArgvTT(op testkit.TopicOp, dir string, decl []string, extra ...string) []string {
	args := append([]string{"--state-dir", dir}, decl...)
	args = append(args, testkit.TopicCommand(op)...)
	return append(args, extra...)
}

// seedTopicTT adds values to key as the bot, failing the test when the add is
// refused.
func seedTopicTT(t *testing.T, dir, key string, values ...string) {
	t.Helper()
	code, _, stderr := runBounded(t, addArgvTT(dir, declBotTT, append([]string{key}, values...)...)...)
	if code != 0 {
		t.Fatalf("test-setup: add of %d values: exit %d, stderr %q", len(values), code, stderr)
	}
}

// removeJSONTT is the --json output of a remove result: core's encoding plus
// a newline.
func removeJSONTT(t *testing.T, outcomes []string) string {
	t.Helper()
	b, err := core.EncodeTopicResult(core.TopicRemoveResult{Outcomes: outcomes})
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return string(b) + "\n"
}

// deleteJSONTT is the --json output of a delete result.
func deleteJSONTT(t *testing.T) string {
	t.Helper()
	b, err := core.EncodeTopicResult(core.TopicDeleteResult{State: core.TopicStateAbsent})
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return string(b) + "\n"
}

// notStoredOutcomesTT preserves the full supplied list length.
func notStoredOutcomesTT(items []string) []string { return testkit.TopicNotStoredOutcomes(len(items)) }

// runRemoveInputTT runs `topic remove <key> <positionals...> --values-file
// <src>` with content as the file or standard input.
func runRemoveInputTT(t *testing.T, kind inputKindTT, dir, key string, positionals []string, content []byte, extra ...string) (int, string, string) {
	t.Helper()
	flag := testkit.TopicFlag(testkit.TopicParamValues)
	args := append([]string{key}, positionals...)
	if kind == inputStdinTT {
		args = append(append(args, flag, "-"), extra...)
		return runBoundedStdinTT(t, content, opArgvTT(testkit.TopicOpRemove, dir, declBotTT, args...)...)
	}
	args = append(append(args, flag, valuesFileTT(t, content)), extra...)
	return runBounded(t, opArgvTT(testkit.TopicOpRemove, dir, declBotTT, args...)...)
}

// TestTopicRemove_InputForms: the values come from the positionals, a file or
// standard input, one 0-based list; a repeat is not_stored at its position;
// removing every value deletes the Topic.
func TestTopicRemove_InputForms(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
	removed, absent := core.TopicOutcomeNotStored, core.TopicOutcomeNotStored
	asJSON := testkit.TopicJSONFlag

	t.Run("positionals only", func(t *testing.T) {
		dir := copyStateTT(t, tpl)
		seedTopicTT(t, dir, key, first, second, third)
		code, stdout, stderr := runBounded(t, opArgvTT(testkit.TopicOpRemove, dir, declBotTT, key, first, second, asJSON)...)
		if want := removeJSONTT(t, []string{removed, removed}); code != 0 || stderr != "" || stdout != want {
			t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
		}
	})

	cases := []struct {
		name        string
		positionals []string
		content     []byte
		deleted     bool
		want        []string
	}{
		{"input only", nil, []byte(first + "\x00" + second), false, []string{removed, removed}},
		{"positionals then input, positions continue", []string{first}, []byte(second + "\x00" + third), true, []string{removed, removed, removed}},
		{"a repeat across the sources is not_stored at its position", []string{first, second}, []byte(second + "\x00" + third), true,
			[]string{removed, removed, absent, removed}},
		{"a repeat inside the input", nil, []byte(first + "\x00" + first + "\x00"), false, []string{removed, absent}},
		{"a value the Topic does not hold", nil, []byte(testkit.TopicAddValueFirst + "-other"), false, []string{absent}},
	}
	for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
		for _, tc := range cases {
			t.Run(kind.String()+": "+tc.name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				seedTopicTT(t, dir, key, first, second, third)
				code, stdout, stderr := runRemoveInputTT(t, kind, dir, key, tc.positionals, tc.content, asJSON)
				// Every value gone is the last-value remove: the Topic is deleted.
				if want := removeJSONTT(t, tc.want); code != 0 || stderr != "" || stdout != want {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
				}
			})
		}
	}
}

// TestTopicRemove_InputFileContents: the splitting rule (SR-5.1) over the
// shared input-file contents, from a file and from standard input: the items
// an add of the same content stored are the items a remove finds, byte for
// byte; a content with an empty item or no item gets core's text.
func TestTopicRemove_InputFileContents(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	asJSON := testkit.TopicJSONFlag

	for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
		for _, tc := range testkit.TopicInputFileCases() {
			t.Run(kind.String()+": "+tc.Name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				if tc.WantText == "" {
					seedTopicTT(t, dir, key, tc.Items...)
				}
				code, stdout, stderr := runRemoveInputTT(t, kind, dir, key, nil, tc.Content, asJSON)
				if tc.WantText != "" {
					assertRefusedTT(t, tc.Name, code, stdout, stderr, tc.WantText, w)
					return
				}
				if want := removeJSONTT(t, notStoredOutcomesTT(tc.Items)); code != 0 || stderr != "" || stdout != want {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
				}
			})
		}
	}
}

// TestTopicRemove_PerCallLimitFromInput: input past 1 MiB is refused with the
// true total bytes, from a file and from standard input, with positionals
// counted; no size cap applies to a remove below the limit's refusal.
func TestTopicRemove_PerCallLimitFromInput(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	limits := testkit.TopicAddCallLimitCases()

	cases := []struct {
		name  string
		items [][]byte
		total int64
	}{
		{"one byte over", limits.OverByOne, limits.OverByOneTotal},
		{"several times over", limits.FarOver, limits.FarOverTotal},
	}
	for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
		for _, tc := range cases {
			t.Run(kind.String()+": "+tc.name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				code, stdout, stderr := runRemoveInputTT(t, kind, dir, key, nil, joinItemsTT(tc.items))
				assertRefusedTT(t, tc.name, code, stdout, stderr, core.TopicValuesOverCallLimitError(tc.total).Error(), w)
			})
		}
	}

	t.Run("positionals count toward the total", func(t *testing.T) {
		dir := copyStateTT(t, tpl)
		code, stdout, stderr := runRemoveInputTT(t, inputFileTT, dir, key, []string{string(limits.OverByOne[0])}, joinItemsTT(limits.OverByOne[1:]))
		assertRefusedTT(t, "positional plus file", code, stdout, stderr, core.TopicValuesOverCallLimitError(limits.OverByOneTotal).Error(), w)
	})
}

// TestTopicRemove_UnreadableValuesFile: a --values-file that cannot be read
// prints one fixed text that names the command and the flag, never the path,
// and exits 1.
func TestTopicRemove_UnreadableValuesFile(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	flag := testkit.TopicFlag(testkit.TopicParamValues)
	want := strings.Join(testkit.TopicCommand(testkit.TopicOpRemove), " ") + ": " + flag + ": cannot read the input"

	missing := filepath.Join(t.TempDir(), "no-such-"+runToken(t))
	directory := t.TempDir()
	for name, path := range map[string]string{"a missing path": missing, "a directory": directory} {
		for _, form := range []string{"spaced", "equals"} {
			t.Run(name+", "+form, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				args := []string{key, flag, path}
				if form == "equals" {
					args = []string{key, flag + "=" + path}
				}
				code, stdout, stderr := runBounded(t, opArgvTT(testkit.TopicOpRemove, dir, declBotTT, args...)...)
				assertRefusedTT(t, name, code, stdout, stderr, want, w, path, filepath.Base(path))
			})
		}
	}
}

// TestTopicOrder_RemoveValuesFile: remove reads --values-file after
// topics.yaml and RECALL_QUERY_LOG and before tier 2: an unreadable file is
// reported over a database that is down, an undeclared caller and an invalid
// key, and after an invalid topics.yaml and an invalid RECALL_QUERY_LOG.
func TestTopicOrder_RemoveValuesFile(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	remove := strings.Join(testkit.TopicCommand(testkit.TopicOpRemove), " ")
	invalid := testkit.TopicsConfigInvalidNotPositive()
	key := testkit.TopicAddKeys(1)[0]
	fixed := func(*testing.T, string) string { return remove + ": " + valuesFlag + ": cannot read the input" }
	missing := filepath.Join(t.TempDir(), "no-such-input")
	readable := valuesFileTT(t, []byte(testkit.TopicAddValueFirst))

	rows := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		qlog   bool
		dbDown bool
		decl   []string
		args   []string
		want   func(t *testing.T, dir string) string
		writes bool
	}{
		{name: "tier 1 over an unreadable file", args: []string{key, valuesFlag, missing, owner},
			want: func(*testing.T, string) string { return remove + ": flag " + owner + " needs a value" }, writes: true},
		{name: "an invalid topics.yaml over an unreadable file", topics: &invalid, args: []string{key, valuesFlag, missing}, want: loaderLineTT},
		{name: "an invalid RECALL_QUERY_LOG over an unreadable file", qlog: true, args: []string{key, valuesFlag, missing}, want: queryLogLineTT},
		{name: "an unreadable file over a database that is down", dbDown: true, decl: declBotTT, args: []string{key, valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over tier 3", args: []string{key, valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over an invalid key", decl: declBotTT, args: []string{"a\xffb", valuesFlag, missing}, want: fixed},
		{name: "an unreadable file over no key", decl: declBotTT, args: []string{valuesFlag, missing}, want: fixed},
		{name: "an invalid topics.yaml over a database that is down", topics: &invalid, dbDown: true, decl: declBotTT,
			args: []string{key, valuesFlag, readable}, want: loaderLineTT},
		{name: "a database that is down over tier 3", dbDown: true, args: []string{key, valuesFlag, readable},
			want: func(*testing.T, string) string { return core.ErrTopicDatabaseUnavailable.Error() }},
		{name: "control: tier 3 alone", args: []string{key, valuesFlag, readable},
			want: func(*testing.T, string) string { return core.ErrTopicCallerIdentityRequired.Error() }},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if r.topics != nil {
				r.topics.Write(t, dir)
			}
			if r.dbDown {
				dbDownTT(t, dir)
			}
			if r.qlog {
				t.Setenv(config.QueryLogEnvVar, runToken(t))
			}
			want := r.want(t, dir)
			before := snapTT(t, dir)
			code, stdout, stderr := runBounded(t, opArgvTT(testkit.TopicOpRemove, dir, r.decl, r.args...)...)
			if code != 1 || stdout != "" || stderr != "recall: "+want+"\n" {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 1, empty stdout and stderr %q", code, stdout, stderr, "recall: "+want+"\n")
			}
			if strings.Contains(stderr, missing) {
				t.Errorf("stderr names the file path: %q", stderr)
			}
			if diff := before.Diff(snapTT(t, dir)); !r.writes && len(diff) != 0 {
				t.Errorf("the state directory changed: %v", diff)
			}
		})
	}
}

// TestTopicRemoveDelete_ParseAndValueTexts: the tier-1 and tier-5 texts. The
// tier-1 texts are fixed and hold no token typed on the command line; a
// missing key is core's text, and so are the key and value texts; a value
// that begins with "-" is accepted after "--"; delete takes one positional
// and has no --values-file.
func TestTopicRemoveDelete_ParseAndValueTexts(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	remove := strings.Join(testkit.TopicCommand(testkit.TopicOpRemove), " ")
	del := strings.Join(testkit.TopicCommand(testkit.TopicOpDelete), " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	key, first := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst
	a, b := runToken(t), runToken(t)
	unknownFlag := func(cmd string) string { return cmd + `: unknown flag; a value that begins with "-" goes after "--"` }

	cases := []struct {
		name string
		op   testkit.TopicOp
		argv []string // after the caller declaration and the command
		want string
	}{
		{"remove, no positionals: the key is required", testkit.TopicOpRemove, nil, core.ErrTopicKeyRequired.Error()},
		{"remove, a key alone: no values", testkit.TopicOpRemove, []string{key}, core.ErrTopicValuesNoneGiven.Error()},
		{"remove, a key and an empty input: no values", testkit.TopicOpRemove, []string{key, valuesFlag + "=" + os.DevNull}, core.ErrTopicValuesNoneGiven.Error()},
		{"remove, an unknown flag then a value-like token", testkit.TopicOpRemove, []string{key, "--" + a, b}, unknownFlag(remove)},
		{"remove, an unknown flag with =", testkit.TopicOpRemove, []string{key, "--" + a + "=" + b}, unknownFlag(remove)},
		{"remove, --values-file with no value", testkit.TopicOpRemove, []string{key, valuesFlag}, remove + ": flag " + valuesFlag + " needs a value"},
		{"remove, --owner with no value", testkit.TopicOpRemove, []string{key, first, owner}, remove + ": flag " + owner + " needs a value"},
		{"remove, an invalid --json value", testkit.TopicOpRemove, []string{key, first, testkit.TopicJSONFlag + "=" + a}, remove + ": invalid value for flag " + testkit.TopicJSONFlag},
		{"remove, an invalid UTF-8 value", testkit.TopicOpRemove, []string{key, first, "a\xffb"},
			core.TopicValueError(1, core.TopicValueInvalidUTF8).Error()},
		{"remove, an invalid UTF-8 key", testkit.TopicOpRemove, []string{"a\xffb", first}, core.ErrTopicKeyInvalidUTF8.Error()},
		{"remove, an empty value", testkit.TopicOpRemove, []string{key, first, ""}, core.TopicValueError(1, core.TopicValueEmpty).Error()},
		{"delete, no positionals: the key is required", testkit.TopicOpDelete, nil, core.ErrTopicKeyRequired.Error()},
		{"delete, two positionals", testkit.TopicOpDelete, []string{a, b}, del + ": too many arguments"},
		{"delete, a key and a value", testkit.TopicOpDelete, []string{key, first}, del + ": too many arguments"},
		{"delete, no --values-file", testkit.TopicOpDelete, []string{key, valuesFlag, a}, unknownFlag(del)},
		{"delete, an unknown flag then a value-like token", testkit.TopicOpDelete, []string{key, "--" + a, b}, unknownFlag(del)},
		{"delete, --owner with no value", testkit.TopicOpDelete, []string{key, owner}, del + ": flag " + owner + " needs a value"},
		{"delete, an invalid --json value", testkit.TopicOpDelete, []string{key, testkit.TopicJSONFlag + "=" + a}, del + ": invalid value for flag " + testkit.TopicJSONFlag},
		{"delete, an invalid UTF-8 key", testkit.TopicOpDelete, []string{"a\xffb"}, core.ErrTopicKeyInvalidUTF8.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			code, stdout, stderr := runBounded(t, opArgvTT(tc.op, dir, declBotTT, tc.argv...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
		})
	}

	accepted := []struct {
		name string
		op   testkit.TopicOp
		argv []string
	}{
		{"remove, a value after --", testkit.TopicOpRemove, []string{key, "--", "-" + first}},
		{"remove, a key and values after --", testkit.TopicOpRemove, []string{"--", "-" + key, "-" + first}},
		{"remove, a flag-like value after --", testkit.TopicOpRemove, []string{testkit.TopicJSONFlag, key, "--", testkit.TopicJSONFlag}},
		{"remove, a value spelled like a command", testkit.TopicOpRemove, []string{key, remove}},
		{"delete, a key after --", testkit.TopicOpDelete, []string{"--", "-" + key}},
		{"delete, a key spelled like a command", testkit.TopicOpDelete, []string{del}},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			code, stdout, stderr := runBounded(t, opArgvTT(tc.op, dir, declBotTT, tc.argv...)...)
			if code != 0 || stderr != "" {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 0 and empty stderr", code, stdout, stderr)
			}
		})
	}
}

// assertLinesTT checks stdout is exactly want's lines, newline-terminated.
func assertLinesTT(t *testing.T, stdout string, want ...string) {
	t.Helper()
	if got := strings.TrimSuffix(stdout, "\n"); !strings.HasSuffix(stdout, "\n") || got != strings.Join(want, "\n") {
		t.Errorf("stdout = %q, want %q", stdout, strings.Join(want, "\n")+"\n")
	}
}

// assertRemoveTableTT checks per-position absence states and table alignment.
func assertRemoveTableTT(t *testing.T, stdout string, outcomes []string) {
	t.Helper()
	assertAddTableTT(t, stdout, outcomes)
}

// TestTopicRemove_RendersTableAndJSON checks state-only results for present, missing and last-value requests.
func TestTopicRemove_RendersTableAndJSON(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
	intent := testkit.TopicFlag(testkit.TopicParamIntent)
	removed, absent := core.TopicOutcomeNotStored, core.TopicOutcomeNotStored

	calls := []struct {
		name     string
		seeded   bool
		extra    []string
		outcomes []string
	}{
		{"some values", true, []string{key, first, second, first}, []string{removed, removed, absent}},
		{"a value the Topic does not hold", true, []string{key, "no-" + third + "-here", intent, runToken(t)}, []string{absent}},
		{"the last values", true, []string{key, first, second, third}, []string{removed, removed, removed}},
		{"a Topic that is not found", false, []string{key, first, second}, []string{absent, absent}},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if c.seeded {
				seedTopicTT(t, dir, key, first, second, third)
			}
			jsonDir := copyStateTT(t, dir)
			code, stdout, stderr := runBounded(t, opArgvTT(testkit.TopicOpRemove, dir, declBotTT, c.extra...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("table: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			assertRemoveTableTT(t, stdout, c.outcomes)

			code, stdout, stderr = runBounded(t, opArgvTT(testkit.TopicOpRemove, jsonDir, declBotTT, append(c.extra, testkit.TopicJSONFlag)...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("--json: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			if want := removeJSONTT(t, c.outcomes); stdout != want {
				t.Errorf("--json stdout = %q, want %q", stdout, want)
			}
			if keys := topLevelKeysInOrderSR(t, stdout); strings.Join(keys, ",") != strings.Join(testkit.TopicRemoveResultKeys, ",") {
				t.Errorf("--json keys = %v, want %v", keys, testkit.TopicRemoveResultKeys)
			}
			testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
		})
	}

	t.Run("a second remove finds the values gone", func(t *testing.T) {
		dir := copyStateTT(t, tpl)
		seedTopicTT(t, dir, key, first, second)
		args := opArgvTT(testkit.TopicOpRemove, dir, declBotTT, key, first, testkit.TopicJSONFlag)
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != removeJSONTT(t, []string{removed}) {
			t.Fatalf("first remove: exit %d, stdout %q, stderr %q", code, stdout, stderr)
		}
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != removeJSONTT(t, []string{absent}) {
			t.Errorf("second remove: exit %d, stdout %q, stderr %q; want not_stored", code, stdout, stderr)
		}
	})
}

// TestTopicDelete_RendersTableAndJSON checks state: absent for both first and repeated deletes.
func TestTopicDelete_RendersTableAndJSON(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
	intent := testkit.TopicFlag(testkit.TopicParamIntent)
	asJSON := testkit.TopicJSONFlag

	dir := copyStateTT(t, tpl)
	seedTopicTT(t, dir, key, first, second, third)
	jsonDir := copyStateTT(t, dir)

	code, stdout, stderr := runBounded(t, opArgvTT(testkit.TopicOpDelete, dir, declBotTT, key, intent, runToken(t))...)
	if code != 0 || stderr != "" {
		t.Fatalf("table: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
	}
	assertLinesTT(t, stdout, "state: "+core.TopicStateAbsent)

	again := opArgvTT(testkit.TopicOpDelete, dir, declBotTT, key)
	code, stdout, stderr = runBounded(t, again...)
	if code != 0 || stderr != "" {
		t.Fatalf("second delete: exit %d, stderr %q", code, stderr)
	}
	assertLinesTT(t, stdout, "state: "+core.TopicStateAbsent)

	code, stdout, stderr = runBounded(t, opArgvTT(testkit.TopicOpDelete, jsonDir, declBotTT, key, asJSON)...)
	if want := deleteJSONTT(t); code != 0 || stderr != "" || stdout != want {
		t.Errorf("--json: exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
	}
	if keys := topLevelKeysInOrderSR(t, stdout); strings.Join(keys, ",") != strings.Join(testkit.TopicDeleteResultKeys, ",") {
		t.Errorf("--json keys = %v, want %v", keys, testkit.TopicDeleteResultKeys)
	}
	code, stdout, stderr = runBounded(t, opArgvTT(testkit.TopicOpDelete, jsonDir, declBotTT, key, asJSON)...)
	if want := deleteJSONTT(t); code != 0 || stderr != "" || stdout != want {
		t.Errorf("--json of a second delete: exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
	}
	testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
}
