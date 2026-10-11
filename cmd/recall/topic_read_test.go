package main

// The `recall topic get`, `list` and `owners` bindings (SR-5.1, SR-5.9,
// SR-7.1, SR-7.3, SR-7.4, SR-14.2), driven in-process through Execute under
// isolate() over the enforced connector deployment of topic_test.go. The
// Topics are made through `recall topic add`, a bot's own and, for another
// owner, admin's with --owner. Keys, values, owners and limits come from
// testkit; the run-time tokens in the parse cases are generated.
//
//   - tables: get (the display key and aliases lines, Go-quoted values in
//     add order, `--- Topic not found` with exit 0, the form of the key
//     typed), list (the DISPLAY KEY, ALIASES and VALUES columns, the usage
//     line, a --k 1 page whose cursor continues the chain) and owners
//     (OWNER as stored, TOPICS, VALUES, BYTES, bytewise order), and the
//     three trailer forms (more, budget, none); --json is core's encoding
//     plus a newline. Alias cells cannot be made until the alias commands
//     exist, so the renderers are also given results holding aliases;
//   - flags: --k, --max-total and --cursor exist on the three reads and not
//     on add; each counts as supplied whenever given (`--cursor ""` and
//     `--cursor=` included) and reaches core's tiers, --max-total at the
//     largest 64-bit value is accepted, and a --k or --max-total beyond 64
//     bits is the tier-1 invalid-value text;
//   - parse texts: get takes one positional and list and owners none, and a
//     token typed is never printed;
//   - help: the long help is the tool description, the group lists the
//     reads;
//   - rejection rows: a tier-1 failure of a read keeps recall's own names,
//     the paging flags' names included, and replaces every value; tiers 2 to
//     9 write no row.
//
// Not here: the tier table (internal/core's Topic tests), the order of
// errors across inputs (topic_order_test.go) and the other commands' rows
// (rejection_topic_test.go).

import (
	"bytes"
	"encoding/json"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// readStateRT is the deployment the read tests share: bot one's Topics (the
// placeholder key holding every kind of valid value, then a second Topic)
// and bot two's one Topic.
type readStateRT struct {
	dir string
	// keyDisplay is the first Topic's display key; values are its values in
	// add order; second is the other Topic of bot one.
	keyDisplay string
	values     [][]byte
	second     string
	// otherKey is bot two's Topic.
	otherKey string
	// bytes are bot one's stored bytes.
	bytes int64
}

// cursorTrailerRT is the line that carries a continuation cursor.
const cursorTrailerRT = "--- more results available; resume with --cursor "

// splitCellsRT splits a table row at runs of two spaces or more.
var splitCellsRT = regexp.MustCompile(` {2,}`)

// seedRT adds values to key through the CLI and requires success.
func seedRT(t *testing.T, dir string, decl []string, key string, values [][]byte, extra ...string) {
	t.Helper()
	args := []string{key}
	for _, v := range values {
		args = append(args, string(v))
	}
	code, _, stderr := runBounded(t, addArgvTT(dir, decl, append(args, extra...)...)...)
	if code != 0 {
		t.Fatalf("test-setup: add to %q: exit %d, stderr %q", key, code, stderr)
	}
}

// prepareReadRT is a fresh deployment holding the Topics of readStateRT.
func prepareReadRT(t *testing.T) (*testkit.WrittenSecrets, readStateRT) {
	t.Helper()
	w := topicSecretsTT(t)
	s := readStateRT{dir: prepareTopicStateSeedTT(t, deployEnforcedTT, false)}
	keys := testkit.TopicAddKeys(2)
	s.keyDisplay, s.second, s.otherKey = testkit.TopicKeyPlaceholder, keys[1], keys[0]
	for _, c := range testkit.TopicAddValidValueCases() {
		s.values = append(s.values, c.Value)
	}
	seedRT(t, s.dir, declBotTT, s.keyDisplay, s.values)
	second := [][]byte{[]byte(testkit.TopicAddValueFirst)}
	seedRT(t, s.dir, declBotTT, s.second, second)
	seedRT(t, s.dir, declAdminTT, s.otherKey, second, testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicUsageBotTwo.Owner)
	for _, v := range s.values {
		s.bytes += int64(len(v))
	}
	s.bytes += int64(len(s.keyDisplay)+len(s.second)) + int64(len(second[0]))
	return w, s
}

// readArgvRT is `--state-dir dir <decl> topic <op> <extra...>`.
func readArgvRT(dir string, decl []string, op testkit.TopicOp, extra ...string) []string {
	args := append([]string{"--state-dir", dir}, decl...)
	args = append(args, testkit.TopicCommand(op)...)
	return append(args, extra...)
}

// cursorOfRT returns the cursor a table's trailer prints, or "".
func cursorOfRT(stdout string) string {
	for _, line := range strings.Split(stdout, "\n") {
		if c, ok := strings.CutPrefix(line, cursorTrailerRT); ok {
			return c
		}
	}
	return ""
}

// decodeRT decodes --json output strictly into out and requires core's
// encoding of it, plus a newline, to be stdout.
func decodeRT(t *testing.T, stdout string, out core.TopicResult) {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(stdout))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		t.Fatalf("decode %q: %v", stdout, err)
	}
	want, err := core.EncodeTopicResult(out)
	if err != nil {
		t.Fatalf("EncodeTopicResult: %v", err)
	}
	if stdout != string(want)+"\n" {
		t.Errorf("--json = %q, want core's encoding plus a newline %q", stdout, string(want)+"\n")
	}
}

// requireOKRT runs argv and requires exit 0, empty stderr and no secret.
func requireOKRT(t *testing.T, w *testkit.WrittenSecrets, argv []string) string {
	t.Helper()
	code, stdout, stderr := runBounded(t, argv...)
	if code != 0 || stderr != "" {
		t.Fatalf("%v: exit %d, stderr %q; want exit 0 and empty stderr", argv, code, stderr)
	}
	testkit.AssertNoSecrets(t, "stdout", []byte(stdout), w.AdminSecret)
	return stdout
}

func TestTopicRead_GetTableAndJSON(t *testing.T) {
	w, s := prepareReadRT(t)
	key := strings.ToUpper(s.keyDisplay)
	trailer := "\n--- (no more results)\n"

	var want strings.Builder
	want.WriteString("display key: " + strconv.Quote(s.keyDisplay) + "\naliases: -\nVALUE\n")
	for _, v := range s.values {
		want.WriteString(strconv.Quote(string(v)) + "\n")
	}
	want.WriteString(trailer)
	// The first writer's spelling is the display key, whatever form is read.
	for _, typed := range []string{key, s.keyDisplay} {
		if got := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, typed)); got != want.String() {
			t.Errorf("get %q = %q, want %q", typed, got, want.String())
		}
	}
	// --intent changes nothing.
	got := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, key, testkit.TopicFlag(testkit.TopicParamIntent), runToken(t)))
	if got != want.String() {
		t.Errorf("get with --intent = %q, want %q", got, want.String())
	}

	var res core.TopicGetResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, key, testkit.TopicJSONFlag)), &res)
	if !res.Found || res.HasMore || res.MoreBeyondBudget || res.Cursor != "" || len(res.Results) != len(s.values) {
		t.Fatalf("json result = %+v", res)
	}
	for i, v := range s.values {
		if res.Results[i].Value != string(v) {
			t.Errorf("value %d = %q, want %q", i, res.Results[i].Value, v)
		}
	}

	// A missing key is a result, not an error.
	missing := runToken(t)
	got = requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, missing))
	if got != "--- Topic not found\n" {
		t.Errorf("get of a missing key = %q", got)
	}
	var nf core.TopicGetResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, missing, testkit.TopicJSONFlag)), &nf)
	if nf.Found || len(nf.Results) != 0 {
		t.Errorf("json of a missing key = %+v", nf)
	}
}

func TestTopicRead_BudgetAndContinuation(t *testing.T) {
	w, s := prepareReadRT(t)
	key := s.keyDisplay
	k, maxTotal, cursor := testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)

	// A page smaller than the Topic carries a cursor.
	page := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, key, k, "2"))
	c := cursorOfRT(page)
	if c == "" || strings.Count(page, "\n\"") != 2 {
		t.Fatalf("page 1 = %q, want two values and a cursor trailer", page)
	}
	// The cursor alone continues it, with the next two values.
	next := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, cursor, c))
	if !strings.HasPrefix(next, "display key: ") || !strings.Contains(next, strconv.Quote(string(s.values[2]))) {
		t.Errorf("continuation = %q, want the third value on", next)
	}
	// A budget spent while values remain says so and gives no cursor.
	spent := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, key, k, "1", maxTotal, "1"))
	if cursorOfRT(spent) != "" || !strings.Contains(spent, "--- delivery budget (max-total) reached") {
		t.Errorf("budget page = %q, want the budget trailer and no cursor", spent)
	}
	var res core.TopicGetResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpGet, key, k, "1", maxTotal, "1", testkit.TopicJSONFlag)), &res)
	if !res.MoreBeyondBudget || res.HasMore || res.Cursor != "" || len(res.Results) != 1 {
		t.Errorf("budget json = %+v", res)
	}
}

func TestTopicRead_ListPagesAndUsageLine(t *testing.T) {
	w, s := prepareReadRT(t)
	k, cursor := testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamCursor)
	caps := testkit.TopicsConfigDefaults()
	usage := "--- usage: 2 of " + strconv.FormatInt(caps.MaxTopics, 10) + " Topics, " +
		strconv.Itoa(len(s.values)+1) + " of " + strconv.FormatInt(caps.MaxValues, 10) + " values, " +
		strconv.FormatInt(s.bytes, 10) + " of " + strconv.FormatInt(caps.MaxStorageBytes, 10) + " bytes"

	rows := func(out string) [][]string {
		lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
		if got := splitCellsRT.Split(strings.TrimRight(lines[0], " "), -1); strings.Join(got, "|") != "DISPLAY KEY|ALIASES|VALUES" {
			t.Fatalf("header cells = %q", got)
		}
		var out2 [][]string
		for _, l := range lines[1:] {
			if l == "" {
				break
			}
			out2 = append(out2, splitCellsRT.Split(strings.TrimRight(l, " "), -1))
		}
		return out2
	}

	page1 := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpList, k, "1"))
	r1 := rows(page1)
	first := []string{strconv.Quote(s.keyDisplay), "-", strconv.Itoa(len(s.values))}
	if len(r1) != 1 || strings.Join(r1[0], "|") != strings.Join(first, "|") {
		t.Fatalf("page 1 rows = %q, want %q", r1, first)
	}
	if !strings.Contains(page1, "\n"+usage+"\n") {
		t.Errorf("page 1 = %q, want the usage line %q", page1, usage)
	}
	c := cursorOfRT(page1)
	if c == "" {
		t.Fatalf("page 1 = %q, want a cursor", page1)
	}
	page2 := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpList, cursor, c))
	r2 := rows(page2)
	want2 := []string{strconv.Quote(s.second), "-", "1"}
	if len(r2) != 1 || strings.Join(r2[0], "|") != strings.Join(want2, "|") {
		t.Fatalf("page 2 rows = %q, want %q", r2, want2)
	}
	if !strings.HasSuffix(page2, "\n--- (no more results)\n") || cursorOfRT(page2) != "" {
		t.Errorf("page 2 = %q, want the closing trailer", page2)
	}

	var res core.TopicListResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpList, testkit.TopicJSONFlag)), &res)
	if len(res.Results) != 2 || res.Usage.TopicsUsed != 2 || res.Usage.BytesUsed != s.bytes || res.HasMore {
		t.Errorf("json = %+v", res)
	}
}

func TestTopicRead_OwnersTableAdminAndBot(t *testing.T) {
	w, s := prepareReadRT(t)
	one, two := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	oneRow := []string{one, "2", strconv.Itoa(len(s.values) + 1), strconv.FormatInt(s.bytes, 10)}
	twoRow := []string{two, "1", "1", strconv.Itoa(len(s.otherKey) + len(testkit.TopicAddValueFirst))}
	want := [][]string{oneRow, twoRow}
	sort.Slice(want, func(i, j int) bool { return want[i][0] < want[j][0] })

	out := requireOKRT(t, w, readArgvRT(s.dir, declAdminTT, testkit.TopicOpOwners))
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if got := cellTT.FindAllString(lines[0], -1); strings.Join(got, "|") != "OWNER|TOPICS|VALUES|BYTES" {
		t.Errorf("header cells = %q", got)
	}
	for i, row := range want {
		if got := cellTT.FindAllString(lines[1+i], -1); strings.Join(got, "|") != strings.Join(row, "|") {
			t.Errorf("row %d cells = %q, want %q", i, got, row)
		}
	}
	if !strings.HasSuffix(out, "\n--- (no more results)\n") {
		t.Errorf("owners table = %q, want the closing trailer", out)
	}
	var res core.TopicOwnersResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declAdminTT, testkit.TopicOpOwners, testkit.TopicJSONFlag)), &res)
	if len(res.Results) != 2 || res.Results[0].Owner != want[0][0] || res.Results[1].Owner != want[1][0] {
		t.Errorf("json owners = %+v", res.Results)
	}

	// A bot is refused, with and without the paging flags, and nothing is
	// printed on stdout.
	for _, extra := range [][]string{nil, {testkit.TopicFlag(testkit.TopicParamK), "1"}} {
		code, stdout, stderr := runBounded(t, readArgvRT(s.dir, declBotTT, testkit.TopicOpOwners, extra...)...)
		assertRefusedTT(t, "bot owners", code, stdout, stderr, core.ErrTopicAdminCallerRequired.Error(), w)
	}
}

// TestTopicRead_RenderersGivenAliases: alias cells are Go-quoted and
// comma-separated, an empty page is a header and the trailer, and the
// trailer's three forms print as documented.
func TestTopicRead_RenderersGivenAliases(t *testing.T) {
	aliases := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond + "\n"}
	quoted := strconv.Quote(aliases[0]) + ", " + strconv.Quote(aliases[1])
	var b bytes.Buffer
	if err := renderTopicGetTable(&b, core.TopicGetResult{Found: true, DisplayKey: testkit.TopicKeyPlaceholder, Aliases: aliases,
		Results: []core.TopicGetValue{{Value: testkit.TopicAddValueThird}}, HasMore: true, Cursor: "C1"}); err != nil {
		t.Fatal(err)
	}
	want := "display key: " + strconv.Quote(testkit.TopicKeyPlaceholder) + "\naliases: " + quoted + "\nVALUE\n" +
		strconv.Quote(testkit.TopicAddValueThird) + "\n\n" + cursorTrailerRT + "C1\n"
	if b.String() != want {
		t.Errorf("get table = %q, want %q", b.String(), want)
	}

	b.Reset()
	if err := renderTopicListTable(&b, core.TopicListResult{
		Results:          []core.TopicListRow{{DisplayKey: testkit.TopicKeyPlaceholder, Aliases: aliases, Values: 3}},
		Usage:            core.TopicUsageResult{TopicsUsed: 1, TopicsLimit: 2, ValuesUsed: 3, ValuesLimit: 4, BytesUsed: 5, BytesLimit: 6},
		MoreBeyondBudget: true}); err != nil {
		t.Fatal(err)
	}
	cells := splitCellsRT.Split(strings.Split(b.String(), "\n")[1], -1)
	if len(cells) != 3 || cells[0] != strconv.Quote(testkit.TopicKeyPlaceholder) || cells[1] != quoted || cells[2] != "3" {
		t.Errorf("list row cells = %q", cells)
	}
	if !strings.Contains(b.String(), "\n--- usage: 1 of 2 Topics, 3 of 4 values, 5 of 6 bytes\n") ||
		!strings.Contains(b.String(), "--- delivery budget (max-total) reached") {
		t.Errorf("list table = %q", b.String())
	}

	b.Reset()
	if err := renderTopicOwnersTable(&b, core.TopicOwnersResult{Results: []core.TopicOwnerRow{}}); err != nil {
		t.Fatal(err)
	}
	if b.String() != "OWNER  TOPICS  VALUES  BYTES\n\n--- (no more results)\n" {
		t.Errorf("empty owners table = %q", b.String())
	}
}

// TestTopicRead_FlagsAndPositionals: the parse texts of the reads, the
// paging flags' presence and the 64-bit bound.
func TestTopicRead_FlagsAndPositionals(t *testing.T) {
	w, s := prepareReadRT(t)
	a, b := runToken(t), runToken(t)
	k, maxTotal, cursor := testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)
	maxInt := strconv.FormatInt(math.MaxInt64, 10)
	beyond := maxInt + "0"
	cmdText := func(op testkit.TopicOp) string { return strings.Join(testkit.TopicCommand(op), " ") }

	cases := []struct {
		name  string
		op    testkit.TopicOp
		decl  []string
		extra []string
		want  string
	}{
		{"get: two positionals", testkit.TopicOpGet, declBotTT, []string{a, b}, cmdText(testkit.TopicOpGet) + ": too many arguments"},
		{"list: a positional", testkit.TopicOpList, declBotTT, []string{a}, cmdText(testkit.TopicOpList) + ": too many arguments"},
		{"owners: a positional", testkit.TopicOpOwners, declAdminTT, []string{a}, cmdText(testkit.TopicOpOwners) + ": too many arguments"},
		{"get: --k beyond 64 bits", testkit.TopicOpGet, declBotTT, []string{k, beyond}, cmdText(testkit.TopicOpGet) + ": invalid value for flag " + k},
		{"list: --k= beyond 64 bits", testkit.TopicOpList, declBotTT, []string{k + "=" + beyond}, cmdText(testkit.TopicOpList) + ": invalid value for flag " + k},
		{"owners: --max-total beyond 64 bits", testkit.TopicOpOwners, declAdminTT, []string{maxTotal, beyond}, cmdText(testkit.TopicOpOwners) + ": invalid value for flag " + maxTotal},
		{"get: --max-total not a number", testkit.TopicOpGet, declBotTT, []string{maxTotal + "=" + a}, cmdText(testkit.TopicOpGet) + ": invalid value for flag " + maxTotal},
		{"list: --k with no value", testkit.TopicOpList, declBotTT, []string{k}, cmdText(testkit.TopicOpList) + ": flag " + k + " needs a value"},
		{"get: --cursor with no value", testkit.TopicOpGet, declBotTT, []string{cursor}, cmdText(testkit.TopicOpGet) + ": flag " + cursor + " needs a value"},
		{"add has no --k", testkit.TopicOpAdd, declBotTT, []string{a, k, "1"}, cmdText(testkit.TopicOpAdd) + ": " + topicUnknownFlagClass},
		{"add has no --cursor=", testkit.TopicOpAdd, declBotTT, []string{a, cursor + "=" + b}, cmdText(testkit.TopicOpAdd) + ": " + topicUnknownFlagClass},
		// Past tier 1, core's tiers answer. Every paging flag counts as
		// supplied whenever it is given.
		{"get: no key", testkit.TopicOpGet, declBotTT, nil, core.ErrTopicKeyRequired.Error()},
		{"get: the empty key", testkit.TopicOpGet, declBotTT, []string{""}, core.ErrTopicKeyEmpty.Error()},
		{"list: --k 0", testkit.TopicOpList, declBotTT, []string{k, "0"}, core.TopicKTooSmallError(0).Error()},
		{"list: --k=-1", testkit.TopicOpList, declBotTT, []string{k + "=-1"}, core.TopicKTooSmallError(-1).Error()},
		{"list: --k over the maximum", testkit.TopicOpList, declBotTT, []string{k, strconv.Itoa(core.MaxK + 1)}, core.TopicKTooLargeError(core.MaxK + 1).Error()},
		{"owners: --max-total 0", testkit.TopicOpOwners, declAdminTT, []string{maxTotal, "0"}, core.TopicMaxTotalTooSmallError(0).Error()},
		{"list: --cursor empty", testkit.TopicOpList, declBotTT, []string{cursor, ""}, core.ErrTopicCursorInvalid.Error()},
		{"list: --cursor= empty", testkit.TopicOpList, declBotTT, []string{cursor + "="}, core.ErrTopicCursorInvalid.Error()},
		{"get: a cursor of nothing", testkit.TopicOpGet, declBotTT, []string{cursor, a}, core.ErrTopicCursorInvalid.Error()},
		{"list: a cursor with --k", testkit.TopicOpList, declBotTT, []string{cursor, a, k, "1"}, core.TopicCursorExclusiveError([]string{"k"}).Error()},
		{"get: a cursor with a key and --max-total", testkit.TopicOpGet, declBotTT, []string{a, cursor, a, maxTotal, "1"}, core.TopicCursorExclusiveError([]string{"key", "max_total"}).Error()},
		{"owners: admin with --owner", testkit.TopicOpOwners, declAdminTT, []string{testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicUsageBotOne.Owner}, core.ErrTopicOwnerNotAccepted.Error()},
		{"get: admin names no owner", testkit.TopicOpGet, declAdminTT, []string{s.keyDisplay}, core.ErrTopicOwnerRequired.Error()},
		{"list: a bot supplies an owner", testkit.TopicOpList, declBotTT, []string{testkit.TopicFlag(testkit.TopicParamOwner), a}, core.ErrTopicAdminCallerRequired.Error()},
		{"list: no caller", testkit.TopicOpList, nil, nil, core.ErrTopicCallerIdentityRequired.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runBounded(t, readArgvRT(s.dir, tc.decl, tc.op, tc.extra...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
		})
	}

	// The largest 64-bit budget is a valid one.
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
		extra := []string{maxTotal, maxInt}
		if op == testkit.TopicOpGet {
			extra = append([]string{s.keyDisplay}, extra...)
		}
		requireOKRT(t, w, readArgvRT(s.dir, declBotTT, op, extra...))
	}
	requireOKRT(t, w, readArgvRT(s.dir, declAdminTT, testkit.TopicOpOwners, maxTotal, maxInt, k, strconv.Itoa(core.MaxK)))
}

// TestTopicRead_Help: each read's long help is its tool description and
// names its flags; the group lists the reads and the unknown-subcommand
// text names them.
func TestTopicRead_Help(t *testing.T) {
	topicSecretsTT(t)
	dir := t.TempDir()
	flags := []testkit.TopicParam{testkit.TopicParamK, testkit.TopicParamMaxTotal, testkit.TopicParamCursor, testkit.TopicParamOwner, testkit.TopicParamIntent}
	cases := []struct {
		op   testkit.TopicOp
		desc string
	}{
		{testkit.TopicOpGet, core.TopicGetDescription()},
		{testkit.TopicOpList, core.TopicListDescription()},
		{testkit.TopicOpOwners, core.TopicOwnersDescription()},
	}
	for _, tc := range cases {
		t.Run(testkit.TopicCommand(tc.op)[1], func(t *testing.T) {
			code, stdout, stderr := runBounded(t, append(append([]string{"--state-dir", dir}, testkit.TopicCommand(tc.op)...), "--help")...)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q", code, stderr)
			}
			want := []string{tc.desc, testkit.TopicJSONFlag}
			for _, f := range flags {
				want = append(want, testkit.TopicFlag(f))
			}
			for _, w := range want {
				if !strings.Contains(stdout, w) {
					t.Errorf("help does not name %q:\n%s", w, stdout)
				}
			}
		})
	}
	code, stdout, _ := runBounded(t, append([]string{"--state-dir", dir}, testkit.TopicGroupCommand()...)...)
	if code != 0 {
		t.Fatalf("group: exit %d", code)
	}
	unknown := testkit.TopicUnknownSubcommandText()
	for _, tc := range cases {
		name := testkit.TopicCommand(tc.op)[1]
		if !strings.Contains(stdout, name) || !strings.Contains(unknown, name) {
			t.Errorf("the group help or the unknown-subcommand text does not name %q", name)
		}
	}
	for op, short := range map[testkit.TopicOp]string{testkit.TopicOpGet: core.TopicGetShort, testkit.TopicOpList: core.TopicListShort, testkit.TopicOpOwners: core.TopicOwnersShort} {
		if !strings.Contains(stdout, short) {
			t.Errorf("the group help does not carry %s's summary %q", op, short)
		}
	}
}

// TestRejectionTopic_ReadRowsAreKeepRuled: a tier-1 failure of a read writes
// one cli_parse row that keeps the command path and every defined flag's
// name, the paging flags included, and replaces each value, positional and
// cursor, one spelled like a flag or a command name included.
func TestRejectionTopic_ReadRowsAreKeepRuled(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	ph := core.CallerPlaceholder
	stateDir := "--state-dir"
	k, maxTotal, cursor := testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)
	owner, intent := testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicFlag(testkit.TopicParamIntent)
	get, list, owners := testkit.TopicCommand(testkit.TopicOpGet), testkit.TopicCommand(testkit.TopicOpList), testkit.TopicCommand(testkit.TopicOpOwners)
	text := func(op []string, tail string) string { return strings.Join(op, " ") + ": " + tail }
	tooMany := "too many arguments"
	beyond := strconv.FormatInt(math.MaxInt64, 10) + "0"
	a, b, c := runToken(t), runToken(t), runToken(t)

	cases := []struct {
		name string
		args []string
		raw  []string
		text string
	}{
		{"get: positionals and every flag", join(get, a, b, k, "5", maxTotal+"=7", cursor, a, owner, b, intent+"="+c),
			join(stateDir, ph, get, ph, ph, k, ph, maxTotal+"="+ph, cursor, ph, owner, ph, intent+"="+ph), text(get, tooMany)},
		{"list: a positional", join(list, a), join(stateDir, ph, list, ph), text(list, tooMany)},
		{"owners: a positional", join(owners, a), join(stateDir, ph, owners, ph), text(owners, tooMany)},
		{"list: --k beyond 64 bits", join(list, k, beyond), join(stateDir, ph, list, k, ph), text(list, "invalid value for flag "+k)},
		{"owners: --max-total= beyond 64 bits", join(owners, maxTotal+"="+beyond), join(stateDir, ph, owners, maxTotal+"="+ph), text(owners, "invalid value for flag "+maxTotal)},
		{"get: --cursor with no value", join(get, a, cursor), join(stateDir, ph, get, ph, cursor), text(get, "flag "+cursor+" needs a value")},
		{"list: a cursor spelled like a flag", join(list, cursor, k, a), join(stateDir, ph, list, cursor, ph, ph), text(list, tooMany)},
		{"get: a cursor spelled like a command", join(get, cursor, get[1], a, b), join(stateDir, ph, get, cursor, ph, ph, ph), text(get, tooMany)},
		{"owners: a cursor= spelled like a command", join(owners, cursor+"="+owners[1], a), join(stateDir, ph, owners, cursor+"="+ph, ph), text(owners, tooMany)},
		{"add: --k is unknown", join(testkit.TopicCommand(testkit.TopicOpAdd), a, k, "1", b),
			join(stateDir, ph, testkit.TopicCommand(testkit.TopicOpAdd), ph, ph, ph, ph), text(testkit.TopicCommand(testkit.TopicOpAdd), topicUnknownFlagClass)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
			dir := copyStateTT(t, tpl)
			code, stdout, stderr := runBounded(t, append([]string{stateDir, dir}, tc.args...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.text, w, a, b, c)
			rows := rowsIn(t, dir)
			if len(rows) != 1 {
				t.Fatalf("%d rows, want 1: %+v", len(rows), rows)
			}
			wantRaw, err := json.Marshal(tc.raw)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			row := rows[0]
			if row.RawInput != string(wantRaw) {
				t.Errorf("raw_input = %s, want %s", row.RawInput, wantRaw)
			}
			if row.RejectionClass != core.RejectionCLIParse || row.Surface != core.SurfaceCLI || row.ToolName.Valid || row.ErrorText != tc.text {
				t.Errorf("row class %q, surface %q, tool_name valid %v, error_text %q", row.RejectionClass, row.Surface, row.ToolName.Valid, row.ErrorText)
			}
			for _, tok := range []string{a, b, c, dir} {
				if strings.Contains(row.RawInput, tok) || strings.Contains(row.ErrorText, tok) {
					t.Errorf("the row holds %q: raw_input=%s", tok, row.RawInput)
				}
			}
		})
	}
}

// TestRejectionTopic_ReadLaterErrorsWriteNoRow: a refusal of a read past
// tier 1 is unstamped and a success is not a rejection, so neither writes a
// row, whatever the paging flags say.
func TestRejectionTopic_ReadLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	invalid := testkit.TopicsConfigInvalidNotPositive()
	cursor, k := testkit.TopicFlag(testkit.TopicParamCursor), testkit.TopicFlag(testkit.TopicParamK)
	cases := []struct {
		name   string
		op     testkit.TopicOp
		topics *testkit.TopicsConfigFixture
		decl   []string
		extra  []string
		code   int
	}{
		{"get: tier 3, no caller", testkit.TopicOpGet, nil, nil, []string{runToken(t)}, 1},
		{"list: tier 4, admin names no owner", testkit.TopicOpList, nil, declAdminTT, nil, 1},
		{"owners: tier 4, a bot", testkit.TopicOpOwners, nil, declBotTT, nil, 1},
		{"get: tier 5, no key", testkit.TopicOpGet, nil, declBotTT, nil, 1},
		{"list: tier 5, an invalid cursor", testkit.TopicOpList, nil, declBotTT, []string{cursor, runToken(t)}, 1},
		{"list: tier 5, k out of range", testkit.TopicOpList, nil, declBotTT, []string{k, "0"}, 1},
		{"list: an invalid topics.yaml", testkit.TopicOpList, &invalid, declBotTT, nil, 1},
		{"get: a missing Topic", testkit.TopicOpGet, nil, declBotTT, []string{runToken(t)}, 0},
		{"list: a success", testkit.TopicOpList, nil, declBotTT, nil, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			code, _, stderr := runBounded(t, readArgvRT(dir, tc.decl, tc.op, tc.extra...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}
