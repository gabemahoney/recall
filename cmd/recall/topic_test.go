package main

// The `recall topic` group and its `usage` binding (CLI rendering, fixed
// parse texts, supplied owner,
// no disabled-mode warning), driven in-process through Execute
// under isolate(). One case per tier of core's error catalogue is checked
// as CLI rendering, not the tier table (internal/core's Topic tests own
// that).
//
// State directories are the JSONL main fixture with every usage figure set
// of testkit.TopicUsageSeeds seeded, deployed as an enforced connector
// deployment (an empty visibility.yaml, so bots are accepted), a
// disabled-mode one, open mode and a config error. The admin secret comes
// from testkit.WriteSecretsFile and reaches the CLI only through
// --principal-env; a bot is declared with --principal and its poster ID,
// which is not a secret. Command and flag names come from testkit's Topic
// tables; the run-time tokens in the parse cases are generated, so their
// absence from an error is meaningful.
//
//   - rendering: the usage table (columns USAGE, USED, LIMIT; rows topics,
//     values, bytes; cells aligned) and --json (core.EncodeTopicResult's
//     bytes plus one newline) for a bot reading its own figures, an admin
//     reading another owner's with --owner and --owner=, and --intent
//     changing nothing;
//   - errors: a tier-3, tier-4 and tier-5 outcome (and the open-mode and
//     config-error refusals) print `recall: <text>` on stderr, nothing on
//     stdout, exit 1, with and without --json;
//   - the supplied rule: `--owner ""` and `--owner=` from a bot give the
//     tier-4 text, from admin the tier-5 text;
//   - parse texts: a positional, an unknown flag followed by a value-like
//     token, --owner with no value, an invalid --json value, an unknown
//     subcommand (with and without a flag error after it);
//   - `recall topic`, `recall topic --help` and `recall topic usage
//     --help` print help and exit 0;
//   - no disabled-mode warning on any Topic command in a disabled-mode
//     deployment, where `poster list` does write it.
//
// The add binding is tested below the usage tests:
// the input forms and their positions, the splitting of a file or standard
// input, the per-call limit past 1 MiB and the streaming of a large input,
// the unreadable-file text, the tier-1 and tier-5 texts and the add table
// and --json. Every state-changing call runs against a fresh copy of one
// prepared enforced deployment; values and keys come from testkit.
//
// Not here: the order of cross-input errors and the state directory's
// effects (topic_order_test.go), rejection rows (rejection_topic_test.go),
// the secrets-file reads (secrets_readers_test.go) and core's tiers.

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// adminVarTT is the variable --principal-env names for the admin secret.
const adminVarTT = "RECALL_TEST_TOPIC_ADMIN"

// topicDeployTT is how prepareTopicStateTT deploys a state directory.
type topicDeployTT int

const (
	// deployEnforcedTT: a connector deployment, enforced, with an empty
	// visibility.yaml.
	deployEnforcedTT topicDeployTT = iota
	// deployDisabledTT: a connector deployment with enforce: false.
	deployDisabledTT
	// deployOpenTT: open mode.
	deployOpenTT
	// deployConfigErrorTT: an invalid connectors.yaml.
	deployConfigErrorTT
)

// prepareTopicStateTT builds a state directory over the corpus, with every
// usage figure set seeded, deployed as kind. Its store is closed.
func prepareTopicStateTT(t *testing.T, kind topicDeployTT) string {
	t.Helper()
	return prepareTopicStateSeedTT(t, kind, true)
}

// prepareTopicStateSeedTT is prepareTopicStateTT, seeding the usage figure
// sets only when seed: an add needs an owner no direct seed has touched, as
// the seeds write rows without the indexes a real add keeps.
func prepareTopicStateSeedTT(t *testing.T, kind topicDeployTT, seed bool) string {
	t.Helper()
	var h *testkit.Handle
	if kind == deployOpenTT {
		h = testkit.Load(t)
	} else {
		h = testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	}
	if seed {
		testkit.SeedTopicUsageOwners(t, h.Store.DB())
	}
	dir, source := h.StateDir, ""
	if h.JSONL != nil {
		source = h.JSONL.Path
	}
	if err := h.Close(); err != nil {
		t.Fatalf("test-setup: close store: %v", err)
	}
	switch kind {
	case deployEnforcedTT:
		testkit.ConnectorsSingle(source).Write(t, dir)
		testkit.VisibilityEmpty().Write(t, dir)
	case deployDisabledTT:
		testkit.ConnectorsSingle(source).Write(t, dir)
		testkit.RosterBotFresh.TopicVisibility(testkit.TopicStateDisabled).Write(t, dir)
	case deployConfigErrorTT:
		testkit.ConnectorsInvalidUnknownKey().Write(t, dir)
	}
	return dir
}

// topicSecretsTT isolates the process, writes the secrets file and
// exports the admin secret under adminVarTT.
func topicSecretsTT(t *testing.T) *testkit.WrittenSecrets {
	t.Helper()
	isolate(t)
	w := writeSecretsSR(t, testkit.SecretsFixture{})
	t.Setenv(adminVarTT, w.AdminSecret.Reveal())
	// Every transaction an in-process add makes is checked against the write-lock limits.
	testkit.LogTopicTxToFile(t)
	return w
}

// The caller declarations, as argv.
var (
	declAdminTT = []string{"--" + principalEnvFlagName, adminVarTT}
	declBotTT   = []string{"--" + principalFlagName, testkit.RosterBotFresh.Poster}
)

// topicArgvTT is `--state-dir dir <decl> topic usage <extra...>`.
func topicArgvTT(dir string, decl []string, extra ...string) []string {
	args := append([]string{"--state-dir", dir}, decl...)
	args = append(args, testkit.TopicCommand(testkit.TopicOpUsage)...)
	return append(args, extra...)
}

// topicWantTT is the usage result of seed's owner under caps.
func topicWantTT(seed testkit.TopicUsageSeed, caps testkit.TopicsCaps) core.TopicUsageResult {
	return core.TopicUsageResult{
		TopicsUsed: seed.Usage.TopicsUsed, TopicsLimit: caps.MaxTopics,
		ValuesUsed: seed.Usage.ValuesUsed, ValuesLimit: caps.MaxValues,
		BytesUsed: seed.Usage.BytesUsed, BytesLimit: caps.MaxStorageBytes,
	}
}

// wantJSONTT is the --json output of res: core's encoding plus a newline.
func wantJSONTT(t *testing.T, res core.TopicUsageResult) string {
	t.Helper()
	b, err := core.EncodeTopicResult(res)
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return string(b) + "\n"
}

var cellTT = regexp.MustCompile(`\S+`)

// Topic reads still require a writable state directory for the owner lease.
// Serial because topicSecretsTT and logging configuration use t.Setenv.
func TestTopicCLI_ReadOnlyStillRefuses(t *testing.T) {
	testkit.SkipIfRoot(t)
	topicSecretsTT(t)
	t.Setenv(config.QueryLogEnvVar, "off")
	dir := prepareTopicStateTT(t, deployEnforcedTT)
	args := topicArgvTT(dir, declBotTT, testkit.TopicJSONFlag)
	if code, _, diag := run(t, args...); code != 0 || diag != "" {
		t.Fatalf("writable usage: exit=%d stderr=%q", code, diag)
	}
	testkit.DenyStateWrites(t, dir)
	before := testkit.SnapshotDir(t, dir)
	code, out, diag := run(t, args...)
	if code != 1 || out != "" || !strings.Contains(diag, strconv.Quote(dir)+" (from --state-dir flag) is not writable:") {
		t.Errorf("read-only Topic usage: exit=%d stdout=%q stderr=%q; want write-access refusal", code, out, diag)
	}
	if diff := before.Diff(testkit.SnapshotDir(t, dir)); len(diff) != 0 {
		t.Errorf("refused Topic read changed state: %v", diff)
	}
}

// assertUsageTableTT checks stdout is the usage table of want: a header
// and the topics, values and bytes rows, cells separated by padding and
// starting in the same columns on every line, no trailing space.
func assertUsageTableTT(t *testing.T, stdout string, want core.TopicUsageResult) {
	t.Helper()
	wantRows := [][]string{
		{"USAGE", "USED", "LIMIT"},
		{"topics", strconv.FormatInt(want.TopicsUsed, 10), strconv.FormatInt(want.TopicsLimit, 10)},
		{"values", strconv.FormatInt(want.ValuesUsed, 10), strconv.FormatInt(want.ValuesLimit, 10)},
		{"bytes", strconv.FormatInt(want.BytesUsed, 10), strconv.FormatInt(want.BytesLimit, 10)},
	}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if !strings.HasSuffix(stdout, "\n") || len(lines) != len(wantRows) {
		t.Fatalf("usage table = %q, want %d newline-terminated lines", stdout, len(wantRows))
	}
	var starts [][]int
	for i, line := range lines {
		if strings.TrimRight(line, " ") != line {
			t.Errorf("line %q has trailing space", line)
		}
		if got := cellTT.FindAllString(line, -1); strings.Join(got, "|") != strings.Join(wantRows[i], "|") {
			t.Errorf("line %d cells = %q, want %q", i, got, wantRows[i])
		}
		var s []int
		for _, loc := range cellTT.FindAllStringIndex(line, -1) {
			s = append(s, loc[0])
		}
		starts = append(starts, s)
	}
	for i, s := range starts[1:] {
		if fmtInts(s) != fmtInts(starts[0]) {
			t.Errorf("line %d cells start at %v, header's at %v: not aligned", i+1, s, starts[0])
		}
	}
}

// fmtInts renders ints for comparison.
func fmtInts(v []int) string {
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = strconv.Itoa(n)
	}
	return strings.Join(parts, " ")
}

// assertRefusedTT checks a refused call: exit 1, empty stdout, stderr
// exactly `recall: <text>`, no run-time token nor the admin secret.
func assertRefusedTT(t *testing.T, label string, code int, stdout, stderr, text string, w *testkit.WrittenSecrets, tokens ...string) {
	t.Helper()
	if code != 1 || stdout != "" || stderr != "recall: "+text+"\n" {
		t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 1, empty stdout and stderr %q", label, code, stdout, stderr, "recall: "+text+"\n")
	}
	for _, tok := range tokens {
		if strings.Contains(stdout+stderr, tok) {
			t.Errorf("%s: output holds the run-time token %q", label, tok)
		}
	}
	testkit.AssertNoSecrets(t, label+" stdout", []byte(stdout), w.AdminSecret)
	testkit.AssertNoSecrets(t, label+" stderr", []byte(stderr), w.AdminSecret)
}

// TestTopicUsage_RendersTableAndJSON: a bot reads its own figures and an
// admin another owner's; --json is core's encoding plus one newline; the
// table lists the same figures aligned; --intent changes nothing.
func TestTopicUsage_RendersTableAndJSON(t *testing.T) {
	w := topicSecretsTT(t)
	dir := prepareTopicStateTT(t, deployEnforcedTT)
	caps := testkit.TopicsConfigDefaults()
	own, other := testkit.TopicUsageBotOne, testkit.TopicUsageBotTwo
	if own.Usage == other.Usage {
		t.Fatalf("test-setup: the named figure sets are not distinct")
	}
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	intent := testkit.TopicFlag(testkit.TopicParamIntent)
	asJSON := testkit.TopicJSONFlag

	cases := []struct {
		name  string
		decl  []string
		extra []string
		want  core.TopicUsageResult
	}{
		{"bot reads its own", declBotTT, nil, topicWantTT(own, caps)},
		{"bot with an intent", declBotTT, []string{intent, runToken(t)}, topicWantTT(own, caps)},
		{"admin names an owner", declAdminTT, []string{owner, other.Owner}, topicWantTT(other, caps)},
		{"admin names an owner with =", declAdminTT, []string{owner + "=" + other.Owner}, topicWantTT(other, caps)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runBounded(t, topicArgvTT(dir, tc.decl, tc.extra...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("table: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			assertUsageTableTT(t, stdout, tc.want)

			code, stdout, stderr = runBounded(t, topicArgvTT(dir, tc.decl, append(tc.extra, asJSON)...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("--json: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			if want := wantJSONTT(t, tc.want); stdout != want {
				t.Errorf("--json stdout = %q, want %q", stdout, want)
			}
			if keys := topLevelKeysInOrderSR(t, stdout); strings.Join(keys, ",") != strings.Join(testkit.TopicUsageResultKeys, ",") {
				t.Errorf("--json keys = %v, want %v", keys, testkit.TopicUsageResultKeys)
			}
			testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
		})
	}
}

// TestTopicUsage_ErrorsPrintOnStderr: one outcome per tier 3 to 5, the
// supplied-owner rule on both callers, and the open-mode and config-error
// refusals each print the catalogue text and nothing else.
func TestTopicUsage_ErrorsPrintOnStderr(t *testing.T) {
	w := topicSecretsTT(t)
	enforced := prepareTopicStateTT(t, deployEnforcedTT)
	open := prepareTopicStateTT(t, deployOpenTT)
	broken := prepareTopicStateTT(t, deployConfigErrorTT)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	token := runToken(t)

	tier3 := core.ErrTopicCallerIdentityRequired.Error()
	tier4Admin := core.ErrTopicAdminCallerRequired.Error()
	cases := []struct {
		name  string
		dir   string
		decl  []string
		extra []string
		want  string
	}{
		{"tier 3: nothing declared", enforced, nil, nil, tier3},
		{"tier 3: a bot in open mode", open, declBotTT, nil, tier3},
		{"tier 3: a bot under a config error", broken, declBotTT, nil, tier3},
		{"tier 4: a bot supplies an owner", enforced, declBotTT, []string{owner, token}, tier4Admin},
		{"tier 4: a bot supplies the empty owner", enforced, declBotTT, []string{owner, ""}, tier4Admin},
		{"tier 4: a bot supplies owner= empty", enforced, declBotTT, []string{owner + "="}, tier4Admin},
		{"tier 4: admin names no owner", enforced, declAdminTT, nil, core.ErrTopicOwnerRequired.Error()},
		{"tier 5: admin supplies the empty owner", enforced, declAdminTT, []string{owner, ""}, core.ErrTopicOwnerMalformed.Error()},
		{"tier 5: admin supplies owner= empty", enforced, declAdminTT, []string{owner + "="}, core.ErrTopicOwnerMalformed.Error()},
		{"tier 5: admin names a malformed owner", enforced, declAdminTT, []string{owner, token}, core.ErrTopicOwnerMalformed.Error()},
		{"tier 5: admin under a config error", broken, declAdminTT, []string{owner, token}, core.ErrTopicOwnerMalformed.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range [][]string{nil, {testkit.TopicJSONFlag}} {
				code, stdout, stderr := runBounded(t, topicArgvTT(tc.dir, tc.decl, append(append([]string(nil), tc.extra...), extra...)...)...)
				assertRefusedTT(t, strings.Join(extra, " "), code, stdout, stderr, tc.want, w, token)
			}
		})
	}
}

// TestTopicUsage_ParseTextsAreFixed: each tier-1 failure prints one fixed
// text naming the command, the flag where one is involved and the
// problem class, and no token typed on the command line.
func TestTopicUsage_ParseTextsAreFixed(t *testing.T) {
	w := topicSecretsTT(t)
	dir := t.TempDir()
	usage := strings.Join(testkit.TopicCommand(testkit.TopicOpUsage), " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	asJSON := testkit.TopicJSONFlag
	a, b := runToken(t), runToken(t)
	unknownSub := testkit.TopicUnknownSubcommandText()

	cases := []struct {
		name string
		argv []string
		want string
	}{
		{"a positional", append(testkit.TopicCommand(testkit.TopicOpUsage), a), usage + ": too many arguments"},
		{"two positionals", append(testkit.TopicCommand(testkit.TopicOpUsage), a, b), usage + ": too many arguments"},
		{"an unknown flag then a value-like token", append(testkit.TopicCommand(testkit.TopicOpUsage), "--"+a, b),
			usage + `: unknown flag; a value that begins with "-" goes after "--"`},
		{"an unknown flag with =", append(testkit.TopicCommand(testkit.TopicOpUsage), "--"+a+"="+b),
			usage + `: unknown flag; a value that begins with "-" goes after "--"`},
		{"--owner with no value", append(testkit.TopicCommand(testkit.TopicOpUsage), owner), usage + ": flag " + owner + " needs a value"},
		{"an invalid --json value", append(testkit.TopicCommand(testkit.TopicOpUsage), asJSON+"="+a), usage + ": invalid value for flag " + asJSON},
		{"an unknown subcommand", append(testkit.TopicGroupCommand(), a, b), unknownSub},
		{"an unknown subcommand then a flag error", append(testkit.TopicGroupCommand(), a, "--"+b), unknownSub},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runBounded(t, append([]string{"--state-dir", dir}, tc.argv...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
		})
	}
}

// TestTopicGroup_Help: `recall topic`, `recall topic --help`, `recall topic
// add --help` and `recall topic usage --help` print help naming the subcommand and exit 0.
func TestTopicGroup_Help(t *testing.T) {
	topicSecretsTT(t)
	dir := t.TempDir()
	group := testkit.TopicGroupCommand()
	usage := testkit.TopicCommand(testkit.TopicOpUsage)
	add := testkit.TopicCommand(testkit.TopicOpAdd)
	cases := []struct {
		name string
		argv []string
		want []string
	}{
		{"the group alone", group, []string{usage[1], core.TopicUsageShort, add[1], core.TopicAddShort}},
		{"the group's --help", append(append([]string(nil), group...), "--help"), []string{usage[1], core.TopicUsageShort, add[1], core.TopicAddShort}},
		// The long help is the tool description: the input rules (the
		// splitting of a file, the per-call limit) are core's text.
		{"add --help", append(append([]string(nil), add...), "--help"),
			[]string{core.TopicAddDescription(), testkit.TopicFlag(testkit.TopicParamValues), testkit.TopicFlag(testkit.TopicParamOwner),
				testkit.TopicFlag(testkit.TopicParamIntent), testkit.TopicJSONFlag}},
		{"usage --help", append(append([]string(nil), usage...), "--help"),
			[]string{testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicFlag(testkit.TopicParamIntent), testkit.TopicJSONFlag}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runBounded(t, append([]string{"--state-dir", dir}, tc.argv...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			for _, want := range tc.want {
				if !strings.Contains(stdout, want) {
					t.Errorf("help does not name %q:\n%s", want, stdout)
				}
			}
		})
	}
}

// TestTopicUsage_NoDisabledModeWarning: in a disabled-mode connector
// deployment a Topic call, successful or refused, writes no warning line,
// where `poster list` over the same directory writes it.
func TestTopicUsage_NoDisabledModeWarning(t *testing.T) {
	w := topicSecretsTT(t)
	dir := prepareTopicStateTT(t, deployDisabledTT)

	_, _, stderr := runBounded(t, "--state-dir", dir, "poster", "list")
	if !strings.Contains(stderr, core.DisabledModeWarning) {
		t.Fatalf("test-setup: poster list writes no disabled-mode warning (stderr %q)", stderr)
	}
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	for name, argv := range map[string][]string{
		"bot reads its own": topicArgvTT(dir, declBotTT),
		"admin reads one":   topicArgvTT(dir, declAdminTT, owner, testkit.TopicUsageBotTwo.Owner),
		"nothing declared":  topicArgvTT(dir, nil),
	} {
		t.Run(name, func(t *testing.T) {
			_, stdout, stderr := runBounded(t, argv...)
			if strings.Contains(stderr, core.DisabledModeWarning) {
				t.Errorf("stderr carries the disabled-mode warning: %q", stderr)
			}
			testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
		})
	}
}

// addArgvTT is `--state-dir dir <decl> topic add <extra...>`.
func addArgvTT(dir string, decl []string, extra ...string) []string {
	args := append([]string{"--state-dir", dir}, decl...)
	args = append(args, testkit.TopicCommand(testkit.TopicOpAdd)...)
	return append(args, extra...)
}

// runBoundedStdinTT is runBounded with stdin holding the given bytes, fed
// from a goroutine so input larger than the pipe's buffer streams.
func runBoundedStdinTT(t *testing.T, stdin []byte, args ...string) (int, string, string) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	go func() {
		_, _ = w.Write(stdin) // fails with EPIPE when the call never reads
		_ = w.Close()
	}()
	orig := os.Stdin
	os.Stdin = r
	defer func() {
		os.Stdin = orig
		_ = r.Close()
	}()
	type result struct {
		code           int
		stdout, stderr string
	}
	done := make(chan result, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		code := Execute(args, &stdout, &stderr)
		done <- result{code, stdout.String(), stderr.String()}
	}()
	select {
	case res := <-done:
		return res.code, res.stdout, res.stderr
	case <-time.After(60 * time.Second):
		t.Fatalf("%v did not return within bound", args)
		return 0, "", ""
	}
}

// valuesFileTT writes content to a file under t.TempDir() and returns its
// path.
func valuesFileTT(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "values-input")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("test-setup: write the values file: %v", err)
	}
	return path
}

// joinItemsTT is the file content of items: U+0000 between them.
func joinItemsTT(items [][]byte) []byte {
	return bytes.Join(items, []byte{0})
}

// addJSONTT is the --json output of an add result: core's encoding plus a
// newline.
func addJSONTT(t *testing.T, outcomes []string) string {
	t.Helper()
	b, err := core.EncodeTopicResult(core.TopicAddResult{Outcomes: outcomes})
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	return string(b) + "\n"
}

// inputKindTT is how a test feeds an add's values: positionals, a file or
// standard input.
type inputKindTT int

const (
	inputFileTT inputKindTT = iota
	inputStdinTT
)

func (k inputKindTT) String() string {
	if k == inputStdinTT {
		return "stdin"
	}
	return "file"
}

// runAddInputTT runs `topic add <key> <positionals...> --values-file <src>`
// with content as the file or standard input; kinds both run.
func runAddInputTT(t *testing.T, kind inputKindTT, dir string, decl []string, key string, positionals []string, content []byte, extra ...string) (int, string, string) {
	t.Helper()
	flag := testkit.TopicFlag(testkit.TopicParamValues)
	args := append([]string{key}, positionals...)
	if kind == inputStdinTT {
		args = append(args, flag, "-")
		args = append(args, extra...)
		return runBoundedStdinTT(t, content, addArgvTT(dir, decl, args...)...)
	}
	args = append(args, flag, valuesFileTT(t, content))
	args = append(args, extra...)
	return runBounded(t, addArgvTT(dir, decl, args...)...)
}

// TestTopicAdd_InputForms: values come from the positionals, a file or
// standard input, one 0-based list over positionals then input; the first
// add creates the Topic; --json is core's encoding plus a newline.
func TestTopicAdd_InputForms(t *testing.T) {
	topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
	added, dup := core.TopicOutcomeStored, core.TopicOutcomeStored
	asJSON := testkit.TopicJSONFlag

	t.Run("positionals only", func(t *testing.T) {
		dir := copyStateTT(t, tpl)
		code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, key, first, second, asJSON)...)
		if want := addJSONTT(t, testkit.TopicStoredOutcomes(2)); code != 0 || stderr != "" || stdout != want {
			t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
		}
	})

	cases := []struct {
		name        string
		positionals []string
		content     []byte
		want        []string
	}{
		{"input only", nil, []byte(first + "\x00" + second), []string{added, added}},
		{"positionals then input, positions continue", []string{first, second}, []byte(third), []string{added, added, added}},
		{"a repeat across the sources is a duplicate at its position", []string{first, second}, []byte(second + "\x00" + third),
			[]string{added, added, dup, added}},
		{"a repeat inside the input", nil, []byte(first + "\x00" + first + "\x00"), []string{added, dup}},
	}
	for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
		for _, tc := range cases {
			t.Run(kind.String()+": "+tc.name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				code, stdout, stderr := runAddInputTT(t, kind, dir, declBotTT, key, tc.positionals, tc.content, asJSON)
				if want := addJSONTT(t, tc.want); code != 0 || stderr != "" || stdout != want {
					t.Errorf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
				}
			})
		}
	}
}

// TestTopicAdd_InputFileContents: the splitting rule: U+0000
// separates items, one trailing U+0000 is dropped, a lone U+0000 is one
// empty item, and bytes are kept exactly: a second add of the same items as
// positionals finds every one already present.
func TestTopicAdd_InputFileContents(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	asJSON := testkit.TopicJSONFlag

	for _, kind := range []inputKindTT{inputFileTT, inputStdinTT} {
		for _, tc := range testkit.TopicInputFileCases() {
			t.Run(kind.String()+": "+tc.Name, func(t *testing.T) {
				dir := copyStateTT(t, tpl)
				code, stdout, stderr := runAddInputTT(t, kind, dir, declBotTT, key, nil, tc.Content, asJSON)
				if tc.WantText != "" {
					assertRefusedTT(t, tc.Name, code, stdout, stderr, tc.WantText, w)
					return
				}
				if want := addJSONTT(t, testkit.TopicStoredOutcomes(len(tc.Items))); code != 0 || stderr != "" || stdout != want {
					t.Fatalf("exit %d, stdout %q, stderr %q; want exit 0, stdout %q", code, stdout, stderr, want)
				}
				again := runAgainTT(t, dir, key, tc.Items)
				if want := addJSONTT(t, storedOutcomesTT(len(tc.Items))); again != want {
					t.Errorf("re-adding the items as positionals = %q, want %q: bytes were not kept exactly", again, want)
				}
			})
		}
	}
}

// runAgainTT adds items as positionals and returns stdout.
func runAgainTT(t *testing.T, dir, key string, items []string) string {
	t.Helper()
	args := append([]string{key}, items...)
	args = append(args, testkit.TopicJSONFlag)
	code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, args...)...)
	if code != 0 || stderr != "" {
		t.Fatalf("re-add: exit %d, stderr %q", code, stderr)
	}
	return stdout
}

// storedOutcomesTT returns one stored state per position.
func storedOutcomesTT(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = core.TopicOutcomeStored
	}
	return out
}

// TestTopicAdd_PerCallLimitFromInput: input past 1 MiB is refused with the
// true total bytes, from a file and from standard input; positionals before
// the input count toward it.
func TestTopicAdd_PerCallLimitFromInput(t *testing.T) {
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
				code, stdout, stderr := runAddInputTT(t, kind, dir, declBotTT, key, nil, joinItemsTT(tc.items))
				assertRefusedTT(t, tc.name, code, stdout, stderr, core.TopicValuesOverCallLimitError(tc.total).Error(), w)
			})
		}
	}

	t.Run("positionals count toward the total", func(t *testing.T) {
		dir := copyStateTT(t, tpl)
		first := limits.OverByOne[0]
		rest := joinItemsTT(limits.OverByOne[1:])
		code, stdout, stderr := runAddInputTT(t, inputFileTT, dir, declBotTT, key, []string{string(first)}, rest)
		assertRefusedTT(t, "positional plus file", code, stdout, stderr, core.TopicValuesOverCallLimitError(limits.OverByOneTotal).Error(), w)
	})
}

// patternReaderTT yields n bytes of a repeating pattern, without holding
// them: the generator of an input far larger than memory is allowed to grow.
type patternReaderTT struct {
	pattern []byte
	left    int64
	at      int
}

func (r *patternReaderTT) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && r.left > 0 {
		c := copy(p[n:], r.pattern[r.at:])
		if int64(c) > r.left {
			c = int(r.left)
		}
		n += c
		r.left -= int64(c)
		r.at = (r.at + c) % len(r.pattern)
	}
	return n, nil
}

// TestTopicAdd_StreamsLargeInput: an input many times the limit is counted
// to its true total while the binding's allocations stay a small multiple of
// the limit, not of the input: the reader is a generator, so no
// test buffer holds the input either.
func TestTopicAdd_StreamsLargeInput(t *testing.T) {
	stream := testkit.TopicAddLargeStream()
	in := &core.TopicValueInput{}
	r := &patternReaderTT{pattern: stream.Pattern, left: stream.Bytes}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if err := feedTopicValuesFile(in, "-", r); err != nil {
		t.Fatalf("feedTopicValuesFile: %v", err)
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
	allocated := int64(after.TotalAlloc - before.TotalAlloc)
	if bound := int64(8 * core.TopicPerCallLimit); allocated > bound {
		t.Errorf("allocated %d bytes for a %d-byte input, want at most %d (a small multiple of the limit)", allocated, in.Total(), bound)
	}
}

// TestTopicAdd_UnreadableValuesFile: a --values-file that cannot be read
// prints one fixed text that names the flag, never the path, and exits 1.
func TestTopicAdd_UnreadableValuesFile(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	flag := testkit.TopicFlag(testkit.TopicParamValues)
	const want = "topic add: --values-file: cannot read the input"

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
				code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, args...)...)
				assertRefusedTT(t, name, code, stdout, stderr, want, w, path, filepath.Base(path))
			})
		}
	}
}

// TestTopicAdd_ParseAndValueTexts: the tier-1 and tier-5 texts of the add
// binding. Tier-1 texts are fixed and hold no token typed on the command
// line; a missing key and no values are core's texts; a value that begins
// with "-" is accepted after "--"; invalid UTF-8 in argv reaches core and is
// refused at its value position.
func TestTopicAdd_ParseAndValueTexts(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	add := strings.Join(testkit.TopicCommand(testkit.TopicOpAdd), " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	valuesFlag := testkit.TopicFlag(testkit.TopicParamValues)
	key := testkit.TopicAddKeys(1)[0]
	first := testkit.TopicAddValueFirst
	a, b := runToken(t), runToken(t)
	badAt := func(i int64) string {
		return core.TopicValueError(i, core.TopicValueInvalidUTF8).Error()
	}

	cases := []struct {
		name string
		argv []string // after the caller declaration and the add command
		want string
	}{
		{"no positionals: the key is required", nil, core.ErrTopicKeyRequired.Error()},
		{"a key alone: no values", []string{key}, core.ErrTopicValuesNoneGiven.Error()},
		{"a key and an empty input: no values", []string{key, valuesFlag + "=" + os.DevNull}, core.ErrTopicValuesNoneGiven.Error()},
		{"an unknown flag then a value-like token", []string{key, "--" + a, b},
			add + `: unknown flag; a value that begins with "-" goes after "--"`},
		{"an unknown flag with =", []string{key, "--" + a + "=" + b},
			add + `: unknown flag; a value that begins with "-" goes after "--"`},
		{"--values-file with no value", []string{key, valuesFlag}, add + ": flag " + valuesFlag + " needs a value"},
		{"--owner with no value", []string{key, first, owner}, add + ": flag " + owner + " needs a value"},
		{"an invalid UTF-8 value", []string{key, first, "a\xffb"}, badAt(1)},
		{"an invalid UTF-8 key", []string{"a\xffb", first}, core.ErrTopicKeyInvalidUTF8.Error()},
		{"an empty value", []string{key, first, ""}, core.TopicValueError(1, core.TopicValueEmpty).Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, tc.argv...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
		})
	}

	dashValues := []struct {
		name string
		argv []string
	}{
		{"a value after --", []string{key, "--", "-" + first}},
		{"a key and values after --", []string{"--", "-" + key, "-" + first}},
		{"a flag-like value after --", []string{testkit.TopicJSONFlag, key, "--", testkit.TopicJSONFlag}},
		{"a value spelled like a command", []string{key, add}},
	}
	for _, tc := range dashValues {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, tc.argv...)...)
			if code != 0 || stderr != "" {
				t.Errorf("exit %d, stdout %q, stderr %q; want exit 0 and empty stderr", code, stdout, stderr)
			}
		})
	}
}

// assertAddTableTT checks the list table header, per-position states and alignment.
func assertAddTableTT(t *testing.T, stdout string, outcomes []string) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if !strings.HasSuffix(stdout, "\n") || len(lines) != len(outcomes)+1 {
		t.Fatalf("add table = %q, want %d newline-terminated lines", stdout, len(outcomes)+1)
	}
	wantRows := [][]string{{"POSITION", "OUTCOME"}}
	for i, o := range outcomes {
		wantRows = append(wantRows, []string{strconv.Itoa(i), o})
	}
	var starts [][]int
	for i, line := range lines {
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

// TestTopicAdd_RendersTableAndJSON checks exact state-only JSON and list text for fresh and repeated adds.
func TestTopicAdd_RendersTableAndJSON(t *testing.T) {
	w := topicSecretsTT(t)
	dir := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	key := testkit.TopicAddKeys(1)[0]
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	intent := testkit.TopicFlag(testkit.TopicParamIntent)
	asJSON := testkit.TopicJSONFlag

	calls := []struct {
		name     string
		extra    []string
		outcomes []string
	}{
		{"a new Topic", []string{key, first, second, first},
			[]string{core.TopicOutcomeStored, core.TopicOutcomeStored, core.TopicOutcomeStored}},
		{"values already present", []string{key, second, first, intent, runToken(t)},
			[]string{core.TopicOutcomeStored, core.TopicOutcomeStored}},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			// The JSON form of the same call is made on a copy, so the
			// table call's effect is not already applied.
			jsonDir := copyStateTT(t, dir)
			code, stdout, stderr := runBounded(t, addArgvTT(dir, declBotTT, c.extra...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("table: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			assertAddTableTT(t, stdout, c.outcomes)

			code, stdout, stderr = runBounded(t, addArgvTT(jsonDir, declBotTT, append(c.extra, asJSON)...)...)
			if code != 0 || stderr != "" {
				t.Fatalf("--json: exit %d, stderr %q; want exit 0 and empty stderr", code, stderr)
			}
			if want := addJSONTT(t, c.outcomes); stdout != want {
				t.Errorf("--json stdout = %q, want %q", stdout, want)
			}
			if keys := topLevelKeysInOrderSR(t, stdout); strings.Join(keys, ",") != strings.Join(testkit.TopicAddResultKeys, ",") {
				t.Errorf("--json keys = %v, want %v", keys, testkit.TopicAddResultKeys)
			}
			testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
		})
	}
}

// TestAnnotateHelp_PointsToTopics: neither `recall annotate --help` nor the
// annotate tool's description tells a reader that Topics are "coming later":
// both point a bot to the Topic commands and tools by name.
func TestAnnotateHelp_PointsToTopics(t *testing.T) {
	topicSecretsTT(t)
	const stale = "(coming later)"
	group := testkit.TopicGroupCommand()[0]
	pointer := "recall " + group
	toolPrefix := strings.TrimSuffix(testkit.TopicOperations[0].Tool, testkit.TopicOperations[0].Command[1]) + "*"

	code, stdout, stderr := runBounded(t, "--state-dir", t.TempDir(), "annotate", "--help")
	if code != 0 || stderr != "" {
		t.Fatalf("annotate --help: exit %d, stderr %q", code, stderr)
	}
	var descriptor string
	for _, tool := range mcp.Tools() {
		if tool.Name == mcpAnnotateTool {
			descriptor = tool.Description
		}
	}
	if descriptor == "" {
		t.Fatalf("mcp.Tools() has no recall_annotate tool")
	}
	for name, text := range map[string]string{"annotate --help": stdout, "the annotate descriptor": descriptor} {
		if strings.Contains(text, stale) {
			t.Errorf("%s still says %q:\n%s", name, stale, text)
		}
		for _, want := range []string{pointer, toolPrefix} {
			if !strings.Contains(text, want) {
				t.Errorf("%s does not point to Topics with %q:\n%s", name, want, text)
			}
		}
	}
}
