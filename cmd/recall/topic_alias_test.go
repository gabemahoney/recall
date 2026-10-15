package main

// The `recall topic alias-add` and `recall topic alias-remove` bindings
// (SR-5.1, SR-4.5, SR-7.1, SR-14.2), driven in-process through Execute under
// isolate() over one prepared enforced deployment, copied per case (the
// topic_test.go fixtures). A Topic is created by a real `topic add` before
// each call, and alias remove's keys are given by a real alias add; keys and
// aliases come from testkit. The two commands share their input, flags and
// output, so each test runs both over a table of their outcome words.
//
//   - the input: the key, then positionals, a --aliases-file or standard
//     input, one 0-based list; the splitting rule over the shared input-file
//     contents; the per-call limit past 1 MiB counted from every source and a
//     generator reader streamed in alias mode; the unreadable-file text naming
//     only the command and the flag, and its place in the read order;
//   - the fixed parse texts and core's key and alias texts, an alias that
//     begins with "-" after "--", and the unknown subcommand list;
//   - the table (found, POSITION and OUTCOME rows, none when the Topic is not
//     found) and --json (core's encoding plus one newline);
//   - the long help, which is core's description.
//
// Not here: rejection rows (rejection_topic_test.go), the secrets-file reads
// (secrets_readers_test.go), core's semantics and the closures.

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// aliasOpTT is one alias command and its outcome words: fresh is the outcome
// at the first position of a key the call adds or removes, again at a later
// position of the same key.
type aliasOpTT struct {
	op          testkit.TopicOp
	fresh       string
	again       string
	description string
}

func (o aliasOpTT) command() string { return strings.Join(testkit.TopicCommand(o.op), " ") }

func (o aliasOpTT) isAdd() bool { return o.op == testkit.TopicOpAliasAdd }

var aliasOpsTT = []aliasOpTT{
	{testkit.TopicOpAliasAdd, core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall, core.TopicAliasAddDescription()},
	{testkit.TopicOpAliasRemove, core.TopicOutcomeRemoved, core.TopicOutcomeNotAKey, core.TopicAliasRemoveDescription()},
}

// outcomesTT is the outcomes of a call whose items are the keys named by
// index into names: the first position of each is fresh, later ones again.
func (o aliasOpTT) outcomesTT(names ...string) []string {
	seen := map[string]bool{}
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = o.fresh
		if k := strings.ToLower(strings.TrimSpace(n)); seen[k] {
			out[i] = o.again
		} else {
			seen[k] = true
		}
	}
	return out
}

// aliasJSONTT is the --json output of an alias result: core's encoding plus a
// newline.
func aliasJSONTT(t *testing.T, o aliasOpTT, found bool, outcomes []string) string {
	t.Helper()
	if outcomes == nil {
		outcomes = []string{}
	}
	var res core.TopicResult = core.TopicAliasRemoveResult{Found: found, Outcomes: outcomes}
	if o.isAdd() {
		res = core.TopicAliasAddResult{Found: found, Outcomes: outcomes}
	}
	b, err := core.EncodeTopicResult(res)
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return string(b) + "\n"
}

// aliasTopicTT copies the template, creates key with one value and, for the
// aliases given, makes each a key of it by a real alias add. It returns the
// directory.
func aliasTopicTT(t *testing.T, tpl, key string, keys ...string) string {
	t.Helper()
	dir := copyStateTT(t, tpl)
	seedTopicTT(t, dir, key, testkit.TopicAliasValue)
	if len(keys) > 0 {
		code, _, stderr := runBounded(t, opArgvTT(testkit.TopicOpAliasAdd, dir, declBotTT, append([]string{key}, keys...)...)...)
		if code != 0 {
			t.Fatalf("test-setup: alias add of %d keys: exit %d, stderr %q", len(keys), code, stderr)
		}
	}
	return dir
}

// runAliasInputTT runs the command with the key, the positionals and content
// as the --aliases-file file or as standard input.
func runAliasInputTT(t *testing.T, kind inputKindTT, o aliasOpTT, dir, key string, positionals []string, content []byte, extra ...string) (int, string, string) {
	t.Helper()
	flag := testkit.TopicFlag(testkit.TopicParamAliases)
	args := append([]string{key}, positionals...)
	if kind == inputStdinTT {
		args = append(append(args, flag, "-"), extra...)
		return runBoundedStdinTT(t, content, opArgvTT(o.op, dir, declBotTT, args...)...)
	}
	args = append(append(args, flag, valuesFileTT(t, content)), extra...)
	return runBounded(t, opArgvTT(o.op, dir, declBotTT, args...)...)
}

// TestTopicAlias_InputForms: the aliases come from the positionals after the
// key, a file or standard input, one 0-based list; a repeat in any casing is
// the later-position outcome; the key itself is an alias add's already_key and
// an alias remove's removed.
func TestTopicAlias_InputForms(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	aliasOne, aliasTwo, aliasThree := testkit.TopicAliasWombat, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara
	asJSON := testkit.TopicJSONFlag

	for _, o := range aliasOpsTT {
		// held are the keys a remove has to find; an add finds none of them.
		held := []string{aliasOne, aliasTwo, aliasThree}
		setup := func(t *testing.T) string {
			if o.isAdd() {
				return aliasTopicTT(t, tpl, key)
			}
			return aliasTopicTT(t, tpl, key, held...)
		}
		t.Run(o.command()+"/positionals only", func(t *testing.T) {
			dir := setup(t)
			code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, key, aliasOne, aliasTwo, asJSON)...)
			if want := aliasJSONTT(t, o, true, o.outcomesTT(aliasOne, aliasTwo)); code != 0 || stderr != "" || stdout != want {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
			}
		})
		cases := []struct {
			name        string
			positionals []string
			content     []byte
			names       []string
		}{
			{"input only", nil, []byte(aliasOne + "\x00" + aliasTwo), []string{aliasOne, aliasTwo}},
			{"positionals then input, positions continue", []string{aliasOne}, []byte(aliasTwo + "\x00" + aliasThree), []string{aliasOne, aliasTwo, aliasThree}},
			{"a repeat across the sources is the later-position outcome", []string{aliasOne, aliasTwo}, []byte(aliasTwo + "\x00" + aliasThree),
				[]string{aliasOne, aliasTwo, aliasTwo, aliasThree}},
			{"a repeat inside the input", nil, []byte(aliasOne + "\x00" + aliasOne + "\x00"), []string{aliasOne, aliasOne}},
			{"a repeat in another casing", []string{aliasOne}, []byte(testkit.TopicAliasWombatUpper), []string{aliasOne, testkit.TopicAliasWombatUpper}},
		}
		for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
			for _, tc := range cases {
				t.Run(o.command()+"/"+kind.String()+": "+tc.name, func(t *testing.T) {
					dir := setup(t)
					code, stdout, stderr := runAliasInputTT(t, kind, o, dir, key, tc.positionals, tc.content, asJSON)
					if want := aliasJSONTT(t, o, true, o.outcomesTT(tc.names...)); code != 0 || stderr != "" || stdout != want {
						t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
					}
				})
			}
		}
		t.Run(o.command()+"/the key itself", func(t *testing.T) {
			dir := setup(t)
			want := []string{core.TopicOutcomeAlreadyKey}
			if !o.isAdd() {
				want = []string{core.TopicOutcomeRemoved}
			}
			code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, key, key, asJSON)...)
			if wantOut := aliasJSONTT(t, o, true, want); code != 0 || stderr != "" || stdout != wantOut {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, wantOut)
			}
		})
	}
}

// TestTopicAlias_InputFileContents: the splitting rule (SR-5.1) over the
// shared input-file contents, from a file and from standard input. A content
// with an empty item or no item gets core's text (an empty item at its
// 0-based position by the key rules); any other content gives each item its
// own outcome, the bytes exact.
func TestTopicAlias_InputFileContents(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	asJSON := testkit.TopicJSONFlag

	for _, o := range aliasOpsTT {
		for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
			for _, tc := range testkit.TopicInputFileCases() {
				t.Run(o.command()+"/"+kind.String()+": "+tc.Name, func(t *testing.T) {
					// An item's text is a key of the Topic before a remove.
					dir := aliasTopicTT(t, tpl, key)
					var want string
					switch empty := slicesIndexEmptyTT(tc.Items); {
					case len(tc.Items) == 0:
						want = core.ErrTopicAliasesNoneGiven.Error()
					case empty >= 0:
						want = core.TopicAliasError(int64(empty), topickey.RuleEmpty).Error()
					case !o.isAdd():
						if code, _, stderr := runBounded(t, opArgvTT(testkit.TopicOpAliasAdd, dir, declBotTT, append([]string{key}, tc.Items...)...)...); code != 0 {
							t.Fatalf("test-setup: alias add: exit %d, stderr %q", code, stderr)
						}
					}
					code, stdout, stderr := runAliasInputTT(t, kind, o, dir, key, nil, tc.Content, asJSON)
					if want != "" {
						assertRefusedTT(t, tc.Name, code, stdout, stderr, want, w)
						return
					}
					if want := aliasJSONTT(t, o, true, o.outcomesTT(tc.Items...)); code != 0 || stderr != "" || stdout != want {
						t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
					}
				})
			}
		}

	}
}

// slicesIndexEmptyTT is the position of the first empty item, or -1.
func slicesIndexEmptyTT(items []string) int {
	for i, it := range items {
		if it == "" {
			return i
		}
	}
	return -1
}

// TestTopicAlias_PerCallLimitFromInput: input past 1 MiB is refused with the
// true total bytes, from a file and from standard input, with positionals
// counted, whatever the Topic holds.
func TestTopicAlias_PerCallLimitFromInput(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	limits := testkit.TopicAliasCallLimitCases()
	join := func(items []string) []byte { return []byte(strings.Join(items, "\x00")) }

	cases := []struct {
		name  string
		items []string
		total int64
	}{
		{"one byte over", limits.Over, limits.OverTotal},
		{"several times over", limits.Far, limits.FarTotal},
	}
	for _, o := range aliasOpsTT {
		for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
			for _, tc := range cases {
				t.Run(o.command()+"/"+kind.String()+": "+tc.name, func(t *testing.T) {
					dir := aliasTopicTT(t, tpl, key)
					code, stdout, stderr := runAliasInputTT(t, kind, o, dir, key, nil, join(tc.items))
					assertRefusedTT(t, tc.name, code, stdout, stderr, core.TopicAliasesOverCallLimitError(tc.total).Error(), w)
				})
			}
		}
		t.Run(o.command()+"/positionals count toward the total", func(t *testing.T) {
			dir := aliasTopicTT(t, tpl, key)
			code, stdout, stderr := runAliasInputTT(t, inputFileTT, o, dir, key, limits.Over[:1], join(limits.Over[1:]))
			assertRefusedTT(t, "positional plus file", code, stdout, stderr, core.TopicAliasesOverCallLimitError(limits.OverTotal).Error(), w)
		})
	}
}

// TestTopicAlias_StreamsLargeInput: an input many times the limit is counted
// to its true total in alias mode while the binding's allocations stay a small
// multiple of the limit, not of the input (SR-4.5): the reader is a generator,
// so no test buffer holds the input either, and every item is a valid key.
func TestTopicAlias_StreamsLargeInput(t *testing.T) {
	stream := testkit.TopicAddLargeStream()
	in := core.NewTopicAliasInput()
	r := &patternReaderTT{pattern: stream.Pattern, left: stream.Bytes}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if err := feedTopicValuesFileAs(in, "-", r, "unreadable"); err != nil {
		t.Fatalf("feedTopicValuesFileAs: %v", err)
	}
	runtime.ReadMemStats(&after)

	if want := int64(stream.ItemSize) * stream.Items; in.Total() != want {
		t.Errorf("Total = %d, want %d", in.Total(), want)
	}
	if int64(in.Count()) != stream.Items {
		t.Errorf("Count = %d, want %d", in.Count(), stream.Items)
	}
	if !in.OverLimit() || in.Items() != nil {
		t.Errorf("OverLimit = %v, Items nil = %v; want true, true", in.OverLimit(), in.Items() == nil)
	}
	if f := in.Failure(); f != nil {
		t.Errorf("Failure = %q; want none for valid keys", f.Text())
	}
	allocated := int64(after.TotalAlloc - before.TotalAlloc)
	if bound := int64(8 * core.TopicPerCallLimit); allocated > bound {
		t.Errorf("allocated %d bytes for a %d-byte input, want at most %d (a small multiple of the limit)", allocated, in.Total(), bound)
	}
}

// TestTopicAlias_UnreadableAliasesFile: an --aliases-file that cannot be read
// prints one fixed text that names the command and the flag, never the path,
// and exits 1.
func TestTopicAlias_UnreadableAliasesFile(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	flag := testkit.TopicFlag(testkit.TopicParamAliases)

	missing := filepath.Join(t.TempDir(), "no-such-"+runToken(t))
	directory := t.TempDir()
	for _, o := range aliasOpsTT {
		want := o.command() + ": --aliases-file: cannot read the input"
		for name, path := range map[string]string{"a missing path": missing, "a directory": directory} {
			for _, form := range []string{"spaced", "equals"} {
				t.Run(o.command()+"/"+name+", "+form, func(t *testing.T) {
					dir := copyStateTT(t, tpl)
					args := []string{key, flag, path}
					if form == "equals" {
						args = []string{key, flag + "=" + path}
					}
					code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, args...)...)
					assertRefusedTT(t, name, code, stdout, stderr, want, w, path, filepath.Base(path))
				})
			}
		}
	}
}

// TestTopicOrder_AliasesFile: each alias command reads --aliases-file after
// topics.yaml and RECALL_QUERY_LOG and before tier 2: an unreadable file is
// reported over a database that is down, an undeclared caller, an invalid key
// and a missing key, and after an invalid topics.yaml and an invalid
// RECALL_QUERY_LOG.
func TestTopicOrder_AliasesFile(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	aliasesFlag := testkit.TopicFlag(testkit.TopicParamAliases)
	invalid := testkit.TopicsConfigInvalidNotPositive()
	key := testkit.TopicAddKeys(1)[0]
	missing := filepath.Join(t.TempDir(), "no-such-input")
	readable := valuesFileTT(t, []byte(testkit.TopicAliasWombat))

	for _, o := range aliasOpsTT {
		cmd := o.command()
		fixed := func(*testing.T, string) string { return cmd + ": " + aliasesFlag + ": cannot read the input" }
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
			{name: "tier 1 over an unreadable file", args: []string{key, aliasesFlag, missing, owner},
				want: func(*testing.T, string) string { return cmd + ": flag " + owner + " needs a value" }, writes: true},
			{name: "an invalid topics.yaml over an unreadable file", topics: &invalid, args: []string{key, aliasesFlag, missing}, want: loaderLineTT},
			{name: "an invalid RECALL_QUERY_LOG over an unreadable file", qlog: true, args: []string{key, aliasesFlag, missing}, want: queryLogLineTT},
			{name: "an unreadable file over a database that is down", dbDown: true, decl: declBotTT, args: []string{key, aliasesFlag, missing}, want: fixed},
			{name: "an unreadable file over tier 3", args: []string{key, aliasesFlag, missing}, want: fixed},
			{name: "an unreadable file over an invalid key", decl: declBotTT, args: []string{"a\xffb", aliasesFlag, missing}, want: fixed},
			{name: "an unreadable file over no key", decl: declBotTT, args: []string{aliasesFlag, missing}, want: fixed},
			{name: "an invalid topics.yaml over a database that is down", topics: &invalid, dbDown: true, decl: declBotTT,
				args: []string{key, aliasesFlag, readable}, want: loaderLineTT},
			{name: "a database that is down over tier 3", dbDown: true, args: []string{key, aliasesFlag, readable},
				want: func(*testing.T, string) string { return core.ErrTopicDatabaseUnavailable.Error() }},
			{name: "control: tier 3 alone", args: []string{key, aliasesFlag, readable},
				want: func(*testing.T, string) string { return core.ErrTopicCallerIdentityRequired.Error() }},
		}
		for _, r := range rows {
			t.Run(cmd+"/"+r.name, func(t *testing.T) {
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
				code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, r.decl, r.args...)...)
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
}

// TestTopicAlias_ParseAndAliasTexts: the tier-1 and tier-5 texts. The tier-1
// texts are fixed and hold no token typed on the command line; a missing key
// is core's text, a key alone is `aliases: none given`, and the key and alias
// texts are core's; any number of aliases is accepted, an alias that begins
// with "-" goes after "--", and --values-file is an unknown flag.
func TestTopicAlias_ParseAndAliasTexts(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	aliasesFlag := testkit.TopicFlag(testkit.TopicParamAliases)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	key, aliasOne := testkit.TopicAddKeys(1)[0], testkit.TopicAliasWombat
	a, b := runToken(t), runToken(t)

	for _, o := range aliasOpsTT {
		cmd := o.command()
		unknownFlag := cmd + `: unknown flag; a value that begins with "-" goes after "--"`
		cases := []struct {
			name string
			argv []string // after the caller declaration and the command
			want string
		}{
			{"no positionals: the key is required", nil, core.ErrTopicKeyRequired.Error()},
			{"a key alone: no aliases", []string{key}, core.ErrTopicAliasesNoneGiven.Error()},
			{"a key and an empty input: no aliases", []string{key, aliasesFlag + "=" + os.DevNull}, core.ErrTopicAliasesNoneGiven.Error()},
			{"an unknown flag then a value-like token", []string{key, "--" + a, b}, unknownFlag},
			{"an unknown flag with =", []string{key, "--" + a + "=" + b}, unknownFlag},
			{"--values-file is not defined", []string{key, valuesFlag, a}, unknownFlag},
			{"--aliases-file with no value", []string{key, aliasesFlag}, cmd + ": flag " + aliasesFlag + " needs a value"},
			{"--owner with no value", []string{key, aliasOne, owner}, cmd + ": flag " + owner + " needs a value"},
			{"an invalid --json value", []string{key, aliasOne, testkit.TopicJSONFlag + "=" + a}, cmd + ": invalid value for flag " + testkit.TopicJSONFlag},
			{"an invalid UTF-8 alias", []string{key, aliasOne, "a\xffb"}, core.TopicAliasError(1, topickey.RuleInvalidUTF8).Error()},
			{"an invalid UTF-8 key", []string{"a\xffb", aliasOne}, core.ErrTopicKeyInvalidUTF8.Error()},
			{"an empty alias", []string{key, aliasOne, ""}, core.TopicAliasError(1, topickey.RuleEmpty).Error()},
			{"a blank alias", []string{key, " \t"}, core.TopicAliasError(0, topickey.RuleEmpty).Error()},
			{"an alias with a control character", []string{key, "a\x07b"}, core.TopicAliasError(0, topickey.RuleControlOrFormat).Error()},
		}
		for _, tc := range cases {
			t.Run(cmd+"/"+tc.name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, tc.argv...)...)
				assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
			})
		}

		accepted := []struct {
			name string
			argv []string
		}{
			{"three aliases", []string{key, aliasOne, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara}},
			{"an alias after --", []string{key, "--", "-" + aliasOne}},
			{"a key and aliases after --", []string{"--", "-" + key, "-" + aliasOne}},
			{"a flag-like alias after --", []string{testkit.TopicJSONFlag, key, "--", testkit.TopicJSONFlag}},
			{"an alias spelled like a command", []string{key, cmd}},
			{"--aliases-file and --intent together with a positional", []string{key, aliasesFlag + "=" + os.DevNull, aliasOne, testkit.TopicFlag(testkit.TopicParamIntent), a}},
		}
		for _, tc := range accepted {
			t.Run(cmd+"/"+tc.name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, tc.argv...)...)
				if code != 0 || stderr != "" {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 0 and empty stderr", code, stdout, stderr)
				}
			})
		}
	}
}

// assertAliasTableTT checks stdout is the alias table: `found: yes|no`, then a
// POSITION and OUTCOME header and one row per outcome (none when the Topic was
// not found), with the cells aligned and no trailing space.
func assertAliasTableTT(t *testing.T, stdout string, found bool, outcomes []string) {
	t.Helper()
	yesNo := map[bool]string{true: "yes", false: "no"}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if !strings.HasSuffix(stdout, "\n") || len(lines) != len(outcomes)+2 {
		t.Fatalf("alias table = %q, want %d newline-terminated lines", stdout, len(outcomes)+2)
	}
	if lines[0] != "found: "+yesNo[found] {
		t.Errorf("first line = %q; want found: %s", lines[0], yesNo[found])
	}
	wantRows := [][]string{{"POSITION", "OUTCOME"}}
	for i, o := range outcomes {
		wantRows = append(wantRows, []string{strconv.Itoa(i), o})
	}
	var starts [][]int
	for i, line := range lines[1:] {
		if strings.TrimRight(line, " ") != line {
			t.Errorf("line %q has trailing space", line)
		}
		if got := cellTT.FindAllString(line, -1); strings.Join(got, "|") != strings.Join(wantRows[i], "|") {
			t.Errorf("row %d cells = %q, want %q", i, got, wantRows[i])
		}
		var s []int
		for _, loc := range cellTT.FindAllStringIndex(line, -1) {
			s = append(s, loc[0])
		}
		starts = append(starts, s)
	}
	for i, s := range starts[1:] {
		if fmtInts(s) != fmtInts(starts[0]) {
			t.Errorf("row %d cells start at %v, header's at %v: not aligned", i+1, s, starts[0])
		}
	}
}

// TestTopicAlias_RendersTableAndJSON: the found line and one POSITION row per
// call position; a Topic that is not found prints found: no, the header and
// no rows with exit 0; --json is core's encoding plus one newline with
// SR-5.2's keys in order; --intent changes nothing; a second call finds the
// state the first left.
func TestTopicAlias_RendersTableAndJSON(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key, other := testkit.TopicAddKeys(2)[0], testkit.TopicAddKeys(2)[1]
	aliasOne, aliasTwo := testkit.TopicAliasWombat, testkit.TopicAliasPlatypus
	intent := testkit.TopicFlag(testkit.TopicParamIntent)

	for _, o := range aliasOpsTT {
		calls := []struct {
			name     string
			seeded   bool
			extra    []string
			found    bool
			outcomes []string
		}{
			{"some aliases", true, []string{key, aliasOne, aliasTwo, aliasOne}, true, o.outcomesTT(aliasOne, aliasTwo, aliasOne)},
			{"--intent changes nothing", true, []string{key, aliasOne, intent, runToken(t)}, true, o.outcomesTT(aliasOne)},
			{"a key that names no Topic", false, []string{other, aliasOne, aliasTwo}, false, []string{}},
		}
		for _, c := range calls {
			t.Run(o.command()+"/"+c.name, func(t *testing.T) {
				var dir string
				switch {
				case c.seeded && o.isAdd():
					dir = aliasTopicTT(t, tpl, key)
				case c.seeded:
					dir = aliasTopicTT(t, tpl, key, aliasOne, aliasTwo)
				default:
					dir = copyStateTT(t, tpl)
				}
				jsonDir := copyStateTT(t, dir)
				code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declBotTT, c.extra...)...)
				if code != 0 || stderr != "" {
					t.Fatalf("table: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
				}
				assertAliasTableTT(t, stdout, c.found, c.outcomes)

				code, stdout, stderr = runBounded(t, opArgvTT(o.op, jsonDir, declBotTT, append(c.extra, testkit.TopicJSONFlag)...)...)
				if code != 0 || stderr != "" {
					t.Fatalf("--json: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
				}
				if want := aliasJSONTT(t, o, c.found, c.outcomes); stdout != want {
					t.Errorf("--json stdout = %q, want %q", stdout, want)
				}
				if keys := topLevelKeysInOrderSR(t, stdout); strings.Join(keys, ",") != strings.Join(testkit.TopicAliasResultKeys, ",") {
					t.Errorf("--json keys = %v, want %v", keys, testkit.TopicAliasResultKeys)
				}
				testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
			})
		}
	}

	t.Run("an admin names the owner with --owner", func(t *testing.T) {
		owner := testkit.TopicFlag(testkit.TopicParamOwner)
		for _, o := range aliasOpsTT {
			dir := aliasTopicTT(t, tpl, key, aliasOne)
			code, stdout, stderr := runBounded(t, opArgvTT(o.op, dir, declAdminTT, key, aliasOne, owner, testkit.RosterBotFresh.Poster, testkit.TopicJSONFlag)...)
			want := aliasJSONTT(t, o, true, []string{map[bool]string{true: core.TopicOutcomeAlreadyKey, false: core.TopicOutcomeRemoved}[o.isAdd()]})
			if code != 0 || stderr != "" || stdout != want {
				t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 0, stdout %q", o.command(), code, stdout, stderr, want)
			}
		}
	})
	t.Run("alias-add, then again: the second call finds the keys already there", func(t *testing.T) {
		dir := aliasTopicTT(t, tpl, key)
		args := opArgvTT(testkit.TopicOpAliasAdd, dir, declBotTT, key, aliasOne, testkit.TopicJSONFlag)
		first := aliasOpsTT[0]
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != aliasJSONTT(t, first, true, []string{core.TopicOutcomeAdded}) {
			t.Fatalf("first add: exit %d, stdout %q, stderr %q", code, stdout, stderr)
		}
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != aliasJSONTT(t, first, true, []string{core.TopicOutcomeAlreadyKey}) {
			t.Errorf("second add: exit %d, stdout %q, stderr %q; want already_key", code, stdout, stderr)
		}
	})
	t.Run("alias-remove, then again: the second call finds the key gone", func(t *testing.T) {
		dir := aliasTopicTT(t, tpl, key, aliasOne)
		args := opArgvTT(testkit.TopicOpAliasRemove, dir, declBotTT, key, aliasOne, testkit.TopicJSONFlag)
		second := aliasOpsTT[1]
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != aliasJSONTT(t, second, true, []string{core.TopicOutcomeRemoved}) {
			t.Fatalf("first remove: exit %d, stdout %q, stderr %q", code, stdout, stderr)
		}
		if code, stdout, stderr := runBounded(t, args...); code != 0 || stderr != "" || stdout != aliasJSONTT(t, second, true, []string{core.TopicOutcomeNotAKey}) {
			t.Errorf("second remove: exit %d, stdout %q, stderr %q; want not_a_key", code, stdout, stderr)
		}
	})
}

// TestTopicAlias_HelpAndUnknownSubcommand: each alias command's long help is
// core's description and names its flags; the group's help lists the commands;
// the unknown-subcommand text names every subcommand in SR-7.4's order.
func TestTopicAlias_HelpAndUnknownSubcommand(t *testing.T) {
	w := topicSecretsTT(t)
	dir := t.TempDir()
	flags := []string{
		testkit.TopicFlag(testkit.TopicParamAliases), testkit.TopicFlag(testkit.TopicParamOwner),
		testkit.TopicFlag(testkit.TopicParamIntent), testkit.TopicJSONFlag,
	}
	for _, o := range aliasOpsTT {
		t.Run(o.command()+" --help", func(t *testing.T) {
			code, stdout, stderr := runBounded(t, append(append([]string{"--state-dir", dir}, testkit.TopicCommand(o.op)...), "--help")...)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			for _, want := range append([]string{o.description}, flags...) {
				if !strings.Contains(stdout, want) {
					t.Errorf("help does not name %q:\n%s", want, stdout)
				}
			}
			// The shared description names --values-file for add and remove
			// (byte for byte); the flag list is what the command really has.
			if _, flagList, found := strings.Cut(stdout, "Flags:"); !found || strings.Contains(flagList, testkit.TopicFlag(testkit.TopicParamValues)) {
				t.Errorf("the flag list is missing or names %s, which the command does not have:\n%s", testkit.TopicFlag(testkit.TopicParamValues), stdout)
			}
		})
	}

	t.Run("the group lists both", func(t *testing.T) {
		code, stdout, stderr := runBounded(t, append([]string{"--state-dir", dir}, testkit.TopicGroupCommand()...)...)
		if code != 0 || stderr != "" {
			t.Fatalf("exit %d, stderr %q", code, stderr)
		}
		for name, short := range map[string]string{
			testkit.TopicCommand(testkit.TopicOpAliasAdd)[1]:    core.TopicAliasAddShort,
			testkit.TopicCommand(testkit.TopicOpAliasRemove)[1]: core.TopicAliasRemoveShort,
		} {
			if !strings.Contains(stdout, name) || !strings.Contains(stdout, short) {
				t.Errorf("the group help does not carry %q and its summary %q:\n%s", name, short, stdout)
			}
		}
	})
	t.Run("the unknown-subcommand list", func(t *testing.T) {
		const want = "topic: unknown subcommand (want one of: add, remove, delete, get, search, list, usage, alias-add, alias-remove, owners)"
		code, stdout, stderr := runBounded(t, "--state-dir", dir, "topic", "nosuchsub")
		assertRefusedTT(t, "unknown subcommand", code, stdout, stderr, want, w)
		if got := testkit.TopicUnknownSubcommandText(); got != want {
			t.Errorf("testkit's unknown-subcommand text = %q; want %q", got, want)
		}
	})
}
