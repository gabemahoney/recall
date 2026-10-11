package main

// The `recall topic` group and its `usage` binding (SR-14.1, SR-14.2,
// SR-7.3 CLI rendering, SR-7.4 fixed parse texts, SR-5.1 supplied owner,
// SR-1.1 no disabled-mode warning), driven in-process through Execute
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
// Not here: the order of cross-input errors and the state directory's
// effects (topic_order_test.go), rejection rows (rejection_topic_test.go),
// the secrets-file reads (secrets_readers_test.go) and core's tiers.

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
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
	var h *testkit.Handle
	if kind == deployOpenTT {
		h = testkit.Load(t)
	} else {
		h = testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	}
	testkit.SeedTopicUsageOwners(t, h.Store.DB())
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
	group := strings.Join(testkit.TopicGroupCommand(), " ")
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	asJSON := testkit.TopicJSONFlag
	a, b := runToken(t), runToken(t)
	unknownSub := group + ": unknown subcommand (want one of: " + testkit.TopicCommand(testkit.TopicOpUsage)[1] + ")"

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

// TestTopicGroup_Help: `recall topic`, `recall topic --help` and
// `recall topic usage --help` print help naming the subcommand and exit 0.
func TestTopicGroup_Help(t *testing.T) {
	topicSecretsTT(t)
	dir := t.TempDir()
	group := testkit.TopicGroupCommand()
	usage := testkit.TopicCommand(testkit.TopicOpUsage)
	cases := []struct {
		name string
		argv []string
		want []string
	}{
		{"the group alone", group, []string{usage[1], core.TopicUsageShort}},
		{"the group's --help", append(append([]string(nil), group...), "--help"), []string{usage[1], core.TopicUsageShort}},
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
