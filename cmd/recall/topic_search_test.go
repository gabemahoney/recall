package main

// The `recall topic search` binding, driven in-process through Execute under isolate() over
// the deployment and Topics of topic_read_test.go (readStateRT), whose
// helpers it reuses. Keys, values, owners and limits come from testkit; the
// run-time tokens in the parse cases are generated.
//
//   - tables: SCORE and VALUE within one Topic, SCORE, DISPLAY KEY and VALUE
//     across Topics, scores with four decimals, values and display keys
//     Go-quoted so a value with surrounding whitespace or a control
//     character stays one row, `--- Topic not found` alone with exit 0, the
//     trailer forms, and no not-yet-searchable line on a lexical page; --json
//     is core's encoding plus a newline;
//   - flags and positionals: zero positionals reach core, one is the text,
//     two are the fixed too-many-arguments text, an unknown flag is the
//     fixed unknown-flag text, a text that begins with "-" goes after "--",
//     and --key "" and --mode= count as supplied;
//   - help: the long help is the tool description, and the group and the
//     unknown-subcommand text name search;
//   - rejection rows: a tier-1 failure keeps recall's own names and `--`
//     and replaces every value, text included; refusals past tier 1 write no
//     row.
//
// Not here: the order of core's tiers (internal/core's Topic tests) and, on
// both surfaces at once, --json against the MCP text and the help against
// the tool description (acceptance).

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func recordSearchModelSR(t *testing.T, dir string) {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	testkit.RecordTopicTx(t, s)
	if err := s.RecordTopicModelAtNormalStart(context.Background(), fake.ModelID); err != nil {
		t.Fatal(err)
	}
}

func TestTopicSearch_LazyResolutionAndSemanticRendering(t *testing.T) {
	w, s := prepareReadRT(t)
	recordSearchModelSR(t, s.dir)
	t.Setenv(config.EmbedderEnvVar, runToken(t))
	// Every non-embedding operation still works with an invalid tier. The
	// sequence exercises real writes, including alias changes and merge.
	key, from, alias := runToken(t), runToken(t), testkit.TopicAliasWombat
	for _, row := range []struct {
		op   testkit.TopicOp
		decl []string
		args []string
	}{
		{testkit.TopicOpSearch, declBotTT, append([]string{testkit.TopicAddValueFirst}, lexicalSR()...)},
		{testkit.TopicOpAdd, declBotTT, []string{key, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}},
		{testkit.TopicOpAdd, declBotTT, []string{from, testkit.TopicAddValueFirst}},
		{testkit.TopicOpGet, declBotTT, []string{key}},
		{testkit.TopicOpList, declBotTT, nil},
		{testkit.TopicOpUsage, declBotTT, nil},
		{testkit.TopicOpOwners, declAdminTT, nil},
		{testkit.TopicOpAliasAdd, declBotTT, []string{key, alias}},
		{testkit.TopicOpAliasRemove, declBotTT, []string{key, alias}},
		{testkit.TopicOpMerge, declBotTT, []string{key, from}},
		{testkit.TopicOpRemove, declBotTT, []string{key, testkit.TopicAddValueSecond}},
		{testkit.TopicOpDelete, declBotTT, []string{key}},
	} {
		t.Run("unresolvable tier/"+string(row.op), func(t *testing.T) {
			requireOKRT(t, w, readArgvRT(s.dir, row.decl, row.op, row.args...))
		})
	}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		args := readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, testkit.TopicAddValueFirst, testkit.TopicFlag(testkit.TopicParamMode), mode)
		code, out, stderr := runBounded(t, args...)
		if code != 1 || out != "" || stderr != "recall: "+core.TopicTextEmbedderUnavailable+"\n" {
			t.Fatalf("%s with an unresolvable tier: exit=%d out=%q stderr=%q", mode, code, out, stderr)
		}
	}
	t.Setenv(config.EmbedderEnvVar, "fake")
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, within := range []bool{false, true} {
			t.Run(mode+"/within="+strconv.FormatBool(within), func(t *testing.T) {
				args := []string{testkit.TopicAddValueFirst, testkit.TopicFlag(testkit.TopicParamMode), mode}
				wantPending := len(s.values) + 1
				if within {
					args = append(args, keyFlagSR(), s.keyDisplay)
					wantPending = len(s.values)
				}
				argv := readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, args...)
				out := requireOKRT(t, w, argv)
				count := "--- not yet searchable: " + strconv.Itoa(wantPending) + "\n"
				if strings.Count(out, count) != 1 || !strings.HasSuffix(out, count+"\n--- (no more results)\n") {
					t.Errorf("table count must precede trailer: %q", out)
				}
				// A valid empty hybrid page still prints the count. Missing
				// Topics retain their one-line table while JSON carries zero.
				emptyArgs := slices.Clone(argv)
				for i := range emptyArgs {
					if emptyArgs[i] == testkit.TopicAddValueFirst {
						emptyArgs[i] = testkit.TopicSearchWordE
						break
					}
				}
				if empty := requireOKRT(t, w, emptyArgs); !strings.HasSuffix(empty, count+"\n--- (no more results)\n") {
					t.Errorf("empty page omitted count: %q", empty)
				}
				var page core.TopicSearchResult
				decodeRT(t, requireOKRT(t, w, append(argv, testkit.TopicJSONFlag)), &page)
				if page.NotYetSearchable == nil || *page.NotYetSearchable != int64(wantPending) || (mode == core.TopicSearchModeSemantic && len(page.Results) != 0) {
					t.Errorf("page = %+v; want pending=%d and no unseeded semantic result", page, wantPending)
				}
			})
		}
	}
}

func TestRejectionTopic_SearchBackendTooLongWritesNoInvocationRow(t *testing.T) {
	w, s := prepareReadRT(t)
	recordSearchModelSR(t, s.dir)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
	t.Setenv(config.EmbedderEnvVar, "fake")
	tei := testkit.StartFakeTEIServer(t)
	tei.SetInputLimit(len(testkit.TopicSemanticQuery) - 1)
	t.Setenv(config.EmbedderEnvVar, "tei")
	t.Setenv(config.TEIEndpointEnvVar, tei.URL)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		code, out, stderr := runBounded(t, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, testkit.TopicSemanticQuery, testkit.TopicFlag(testkit.TopicParamMode), mode)...)
		assertRefusedTT(t, mode, code, out, stderr, testkit.TopicSemanticWantQueryTooLong, w)
	}
	if rows := rowsIn(t, s.dir); len(rows) != 0 {
		t.Fatalf("backend length refusals wrote invocation rows: %+v", rows)
	}
}

// keyFlagSR is search's --key flag; every other operation's key is positional.
func keyFlagSR() string { return testkit.TopicFlagFor(testkit.TopicOpSearch, testkit.TopicParamKey) }

// lexicalSR is search's `--mode lexical` flag pair.
func lexicalSR() []string {
	return []string{testkit.TopicFlag(testkit.TopicParamMode), core.TopicSearchModeLexical}
}

// searchTableSR splits a search table into its header cells and row cells,
// stopping at the blank line before the trailer.
func searchTableSR(t *testing.T, out string) (header []string, rows [][]string) {
	t.Helper()
	lines := strings.Split(out, "\n")
	header = splitCellsRT.Split(strings.TrimRight(lines[0], " "), -1)
	for _, l := range lines[1:] {
		if l == "" || strings.HasPrefix(l, "--- ") {
			break
		}
		rows = append(rows, splitCellsRT.Split(strings.TrimRight(l, " "), -1))
	}
	return header, rows
}

func TestTopicSearch_WithinOneTopicTableAndJSON(t *testing.T) {
	w, s := prepareReadRT(t)
	key := keyFlagSR()
	argv := func(extra ...string) []string {
		return readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, append([]string{testkit.TopicAddValueFirst, key, strings.ToUpper(s.keyDisplay)}, append(lexicalSR(), extra...)...)...)
	}
	var res core.TopicSearchResult
	decodeRT(t, requireOKRT(t, w, argv(testkit.TopicJSONFlag)), &res)
	if res.NotYetSearchable != nil {
		t.Fatal("lexical JSON carries not_yet_searchable")
	}
	if res.Found == nil || !*res.Found || len(res.Results) < 2 {
		t.Fatalf("json result = %+v; want found within one Topic and several matches", res)
	}

	out := requireOKRT(t, w, argv())
	header, rows := searchTableSR(t, out)
	if strings.Join(header, "|") != "SCORE|VALUE" {
		t.Errorf("header cells = %q, want SCORE and VALUE", header)
	}
	if len(rows) != len(res.Results) {
		t.Fatalf("%d table rows, want the %d results of --json:\n%s", len(rows), len(res.Results), out)
	}
	for i, r := range res.Results {
		want := []string{strconv.FormatFloat(r.Score, 'f', 4, 64), strconv.Quote(r.Value)}
		// A quoted value holds no run of two spaces, so a cell split keeps it
		// whole, but a value of spaces only is not one of these matches.
		if strings.Join(rows[i], "|") != strings.Join(want, "|") {
			t.Errorf("row %d cells = %q, want %q", i, rows[i], want)
		}
	}
	// The values that surround the match with whitespace or hold a control
	// character are one quoted row each, never split across lines.
	if !strings.Contains(out, strconv.Quote(string(s.values[3]))) {
		t.Errorf("table = %q, want the value with surrounding spaces Go-quoted on one row", out)
	}
	if !strings.HasSuffix(out, "\n--- (no more results)\n") || strings.Contains(out, "searchable") {
		t.Errorf("table = %q, want the closing trailer and no not-yet-searchable line", out)
	}
	if got := requireOKRT(t, w, argv(testkit.TopicFlag(testkit.TopicParamIntent), runToken(t))); got != out {
		t.Errorf("table with --intent = %q, want it unchanged: %q", got, out)
	}
	// A query naming only the Topic's key returns every one of its values.
	var all core.TopicSearchResult
	decodeRT(t, requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, testkit.TopicSearchAccentQuery, key, s.keyDisplay, testkit.TopicJSONFlag, lexicalSR()[0], lexicalSR()[1])), &all)
	if len(all.Results) != len(s.values) {
		t.Errorf("a key-only query found %d values, want all %d", len(all.Results), len(s.values))
	}
}

func TestTopicSearch_AcrossTopicsTableAndIsolation(t *testing.T) {
	w, s := prepareReadRT(t)
	argv := func(extra ...string) []string {
		return readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, append([]string{testkit.TopicAddValueFirst}, append(lexicalSR(), extra...)...)...)
	}
	var res core.TopicSearchResult
	decodeRT(t, requireOKRT(t, w, argv(testkit.TopicJSONFlag)), &res)
	if res.Found != nil {
		t.Fatalf("json result = %+v; want no found across Topics", res)
	}
	seen := map[string]bool{}
	for _, r := range res.Results {
		seen[r.DisplayKey] = true
	}
	if !seen[s.keyDisplay] || !seen[s.second] || seen[s.otherKey] || len(seen) != 2 {
		t.Errorf("display keys %v; want both of the caller's Topics and none of the other bot's", seen)
	}

	out := requireOKRT(t, w, argv())
	header, rows := searchTableSR(t, out)
	if strings.Join(header, "|") != "SCORE|DISPLAY KEY|VALUE" {
		t.Errorf("header cells = %q, want SCORE, DISPLAY KEY and VALUE", header)
	}
	if len(rows) != len(res.Results) {
		t.Fatalf("%d table rows, want %d:\n%s", len(rows), len(res.Results), out)
	}
	for i, r := range res.Results {
		want := []string{strconv.FormatFloat(r.Score, 'f', 4, 64), strconv.Quote(r.DisplayKey), strconv.Quote(r.Value)}
		if len(rows[i]) != 3 || rows[i][0] != want[0] || rows[i][1] != want[1] {
			t.Errorf("row %d cells = %q, want %q", i, rows[i], want)
		}
	}
}

func TestTopicSearch_MissingTopicIsAResultNotAnError(t *testing.T) {
	w, s := prepareReadRT(t)
	missing := runToken(t)
	argv := func(extra ...string) []string {
		return readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, append([]string{testkit.TopicAddValueFirst, keyFlagSR(), missing}, append(lexicalSR(), extra...)...)...)
	}
	if got := requireOKRT(t, w, argv()); got != "--- Topic not found\n" {
		t.Errorf("search within a missing Topic = %q, want only the not-found line", got)
	}
	var res core.TopicSearchResult
	decodeRT(t, requireOKRT(t, w, argv(testkit.TopicJSONFlag)), &res)
	if res.Found == nil || *res.Found || len(res.Results) != 0 {
		t.Errorf("json of a missing Topic = %+v, want found false and no results", res)
	}
}

func TestTopicSearch_BudgetAndContinuation(t *testing.T) {
	w, s := prepareReadRT(t)
	k, maxTotal, cursor := testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)
	key := keyFlagSR()
	base := func(extra ...string) []string {
		return readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, append([]string{testkit.TopicSearchAccentQuery, key, s.keyDisplay}, append(lexicalSR(), extra...)...)...)
	}
	page := requireOKRT(t, w, base(k, "2"))
	c := cursorOfRT(page)
	_, rows := searchTableSR(t, page)
	if c == "" || len(rows) != 2 {
		t.Fatalf("page 1 = %q, want two rows and a cursor trailer", page)
	}
	// The cursor alone continues the chain, as a table of the same shape.
	next := requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, cursor, c))
	header, more := searchTableSR(t, next)
	if strings.Join(header, "|") != "SCORE|VALUE" || len(more) == 0 {
		t.Errorf("continuation = %q, want a SCORE and VALUE table with the next rows", next)
	}
	spent := requireOKRT(t, w, base(k, "1", maxTotal, "1"))
	if cursorOfRT(spent) != "" || !strings.Contains(spent, "--- delivery budget (max-total) reached") {
		t.Errorf("budget page = %q, want the budget trailer and no cursor", spent)
	}
	var res core.TopicSearchResult
	decodeRT(t, requireOKRT(t, w, base(k, "1", maxTotal, "1", testkit.TopicJSONFlag)), &res)
	if !res.MoreBeyondBudget || res.HasMore || res.Cursor != "" || len(res.Results) != 1 {
		t.Errorf("budget json = %+v", res)
	}
}

// TestTopicSearch_RendererGivenEdgeResults: scores print with four decimals,
// a display key or value holding a newline or a quote stays one quoted cell,
// an empty page is a header and the trailer, and a missing Topic is the one
// line, whatever else the result holds.
func TestTopicSearch_RendererGivenEdgeResults(t *testing.T) {
	yes, no := true, false
	value, key := testkit.TopicAddValueFirst+"\n\"", testkit.TopicKeyPlaceholder+"\t"
	var b bytes.Buffer
	if err := renderTopicSearchTable(&b, core.TopicSearchResult{
		Results: []core.TopicSearchRow{{Value: value, Score: 1.23456, DisplayKey: key}}, HasMore: true, Cursor: "C1"}); err != nil {
		t.Fatal(err)
	}
	qk := strconv.Quote(key)
	want := "SCORE   DISPLAY KEY" + strings.Repeat(" ", len(qk)-len("DISPLAY KEY")+2) + "VALUE\n1.2346  " + qk + "  " + strconv.Quote(value) + "\n\n" + cursorTrailerRT + "C1\n"
	if b.String() != want {
		t.Errorf("across-Topics table = %q, want %q", b.String(), want)
	}

	b.Reset()
	if err := renderTopicSearchTable(&b, core.TopicSearchResult{Found: &yes, Results: []core.TopicSearchRow{}}); err != nil {
		t.Fatal(err)
	}
	if b.String() != "SCORE  VALUE\n\n--- (no more results)\n" {
		t.Errorf("empty within-Topic table = %q", b.String())
	}

	b.Reset()
	if err := renderTopicSearchTable(&b, core.TopicSearchResult{Found: &no, Results: []core.TopicSearchRow{{Value: value}}, HasMore: true, Cursor: "C2", NotYetSearchable: new(int64)}); err != nil {
		t.Fatal(err)
	}
	if b.String() != "--- Topic not found\n" {
		t.Errorf("not-found table = %q, want only the not-found line", b.String())
	}
}

// TestTopicSearch_FlagsAndPositionals: the parse texts, the supplied flags
// that reach core, and what core answers for each.
func TestTopicSearch_FlagsAndPositionals(t *testing.T) {
	w, s := prepareReadRT(t)
	a, b := runToken(t), runToken(t)
	key, mode, k, maxTotal, cursor := keyFlagSR(), testkit.TopicFlag(testkit.TopicParamMode),
		testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)
	owner := testkit.TopicFlag(testkit.TopicParamOwner)
	beyond := strconv.FormatInt(math.MaxInt64, 10) + "0"
	name := strings.Join(testkit.TopicCommand(testkit.TopicOpSearch), " ")
	lexical := core.TopicSearchModeLexical
	over := strings.Repeat("a", core.TopicEmbeddingBound+1)

	cases := []struct {
		name  string
		decl  []string
		extra []string
		want  string
	}{
		{"two positionals", declBotTT, []string{a, b}, name + ": too many arguments"},
		{"an unknown flag", declBotTT, []string{a, "--" + b}, name + ": " + topicUnknownFlagClass},
		{"an unknown flag after the mode", declBotTT, []string{a, mode, lexical, "--" + b + "=1"}, name + ": " + topicUnknownFlagClass},
		{"--k beyond 64 bits", declBotTT, []string{a, k, beyond}, name + ": invalid value for flag " + k},
		{"--max-total= beyond 64 bits", declBotTT, []string{a, maxTotal + "=" + beyond}, name + ": invalid value for flag " + maxTotal},
		{"--mode with no value", declBotTT, []string{a, mode}, name + ": flag " + mode + " needs a value"},
		{"--key with no value", declBotTT, []string{a, key}, name + ": flag " + key + " needs a value"},
		// Past tier 1, core answers; every flag counts as supplied when given.
		{"no text", declBotTT, lexicalSR(), core.ErrTopicTextRequired.Error()},
		{"a blank text", declBotTT, append([]string{"  \t"}, lexicalSR()...), core.ErrTopicTextRequired.Error()},
		{"an empty text", declBotTT, append([]string{""}, lexicalSR()...), core.ErrTopicTextRequired.Error()},
		{"a text of invalid UTF-8", declBotTT, append([]string{"a\xff\xfeb"}, lexicalSR()...), core.ErrTopicTextInvalidUTF8.Error()},
		{"the empty key", declBotTT, []string{a, key, "", mode, lexical}, core.ErrTopicKeyEmpty.Error()},
		{"--mode= empty", declBotTT, []string{a, mode + "="}, core.TopicModeError("").Error()},
		{"an unknown mode", declBotTT, []string{a, mode, "browse"}, core.TopicModeError("browse").Error()},
		{"over 8000 bytes beside an invalid mode reports the mode", declBotTT, []string{over, mode, "browse"}, core.TopicModeError("browse").Error()},
		{"over 8000 bytes in the default mode", declBotTT, []string{over}, core.TopicSearchTextTooLargeError(int64(len(over))).Error()},
		{"over 8000 bytes in semantic mode", declBotTT, []string{over, mode, core.TopicSearchModeSemantic}, core.TopicSearchTextTooLargeError(int64(len(over))).Error()},
		{"the default mode while no model is recorded", declBotTT, []string{a}, core.ErrTopicEmbedderUnavailable.Error()},
		{"hybrid while no model is recorded", declBotTT, []string{a, mode, core.TopicSearchModeHybrid}, core.ErrTopicEmbedderUnavailable.Error()},
		{"--k 0", declBotTT, []string{a, mode, lexical, k, "0"}, core.TopicKTooSmallError(0).Error()},
		{"--max-total 0", declBotTT, []string{a, mode, lexical, maxTotal, "0"}, core.TopicMaxTotalTooSmallError(0).Error()},
		{"--cursor empty", declBotTT, []string{cursor, ""}, core.ErrTopicCursorInvalid.Error()},
		{"--cursor= empty", declBotTT, []string{cursor + "="}, core.ErrTopicCursorInvalid.Error()},
		{"a cursor that was never issued", declBotTT, []string{cursor, a}, core.ErrTopicCursorInvalid.Error()},
		{"a cursor beside the text and the mode", declBotTT, []string{a, cursor, b, mode, lexical}, core.TopicCursorExclusiveError([]string{"text", "mode"}).Error()},
		{"a cursor beside --key and --k", declBotTT, []string{cursor, a, key, b, k, "1"}, core.TopicCursorExclusiveError([]string{"key", "k"}).Error()},
		{"a bot supplies an owner", declBotTT, []string{a, owner, b}, core.ErrTopicAdminCallerRequired.Error()},
		{"admin names no owner", declAdminTT, append([]string{a}, lexicalSR()...), core.ErrTopicOwnerRequired.Error()},
		{"no caller", nil, append([]string{a}, lexicalSR()...), core.ErrTopicCallerIdentityRequired.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runBounded(t, readArgvRT(s.dir, tc.decl, testkit.TopicOpSearch, tc.extra...)...)
			assertRefusedTT(t, tc.name, code, stdout, stderr, tc.want, w, a, b)
		})
	}

	// A text that begins with "-" goes after "--", and reaches core as the text.
	_, out := searchPositionalAfterDashesSR(t, w, s)
	if !strings.HasPrefix(out, "SCORE") {
		t.Errorf("a text after `--` = %q, want a search table", out)
	}
	// Admin names an owner and searches that bot's Topics.
	adminOut := requireOKRT(t, w, readArgvRT(s.dir, declAdminTT, testkit.TopicOpSearch, testkit.TopicAddValueFirst, owner, testkit.TopicUsageBotTwo.Owner, mode, lexical))
	_, rows := searchTableSR(t, adminOut)
	if len(rows) != 1 || !strings.Contains(rows[0][1], s.otherKey) {
		t.Errorf("admin search of bot two = %q, want its one Topic's value", adminOut)
	}
	// The largest 64-bit budget is a valid one.
	requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, testkit.TopicAddValueFirst, mode, lexical, maxTotal, strconv.FormatInt(math.MaxInt64, 10)))
}

// searchPositionalAfterDashesSR runs a lexical search whose text begins with
// "-" and so follows `--`.
func searchPositionalAfterDashesSR(t *testing.T, w *testkit.WrittenSecrets, s readStateRT) (string, string) {
	t.Helper()
	text := "-" + testkit.TopicAddValueFirst
	argv := append(readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, lexicalSR()...), "--", text)
	return text, requireOKRT(t, w, argv)
}

// TestTopicSearch_Help: the long help is the tool description and names every
// flag; the group lists search with its summary and the unknown-subcommand
// text names it in documented order.
func TestTopicSearch_Help(t *testing.T) {
	topicSecretsTT(t)
	dir := t.TempDir()
	code, stdout, stderr := runBounded(t, append(append([]string{"--state-dir", dir}, testkit.TopicCommand(testkit.TopicOpSearch)...), "--help")...)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	want := []string{core.TopicSearchDescription(), testkit.TopicJSONFlag}
	for _, f := range []testkit.TopicParam{testkit.TopicParamKey, testkit.TopicParamMode, testkit.TopicParamK, testkit.TopicParamMaxTotal,
		testkit.TopicParamCursor, testkit.TopicParamOwner, testkit.TopicParamIntent} {
		want = append(want, testkit.TopicFlag(f))
	}
	for _, w := range want {
		if !strings.Contains(stdout, w) {
			t.Errorf("help does not name %q:\n%s", w, stdout)
		}
	}
	code, group, _ := runBounded(t, append([]string{"--state-dir", dir}, testkit.TopicGroupCommand()...)...)
	if code != 0 || !strings.Contains(group, core.TopicSearchShort) || !strings.Contains(group, testkit.TopicCommand(testkit.TopicOpSearch)[1]) {
		t.Errorf("group help (exit %d) = %q, want search and its summary", code, group)
	}
	if unknown := testkit.TopicUnknownSubcommandText(); !strings.Contains(unknown, testkit.TopicCommand(testkit.TopicOpSearch)[1]) {
		t.Errorf("the unknown-subcommand text %q does not name search", unknown)
	}
}

// TestRejectionTopic_SearchRowsAreKeepRuled: a tier-1 failure of search writes
// one cli_parse row that keeps the command path, every defined flag's name
// and `--`, and replaces each value, the text included, and every token after
// `--`, one spelled like a flag or a command name too.
func TestRejectionTopic_SearchRowsAreKeepRuled(t *testing.T) {
	w := topicSecretsTT(t)
	tpl := prepareTopicStateTT(t, deployEnforcedTT)
	ph := core.CallerPlaceholder
	stateDir := "--state-dir"
	key, mode, k, maxTotal, cursor := keyFlagSR(), testkit.TopicFlag(testkit.TopicParamMode),
		testkit.TopicFlag(testkit.TopicParamK), testkit.TopicFlag(testkit.TopicParamMaxTotal), testkit.TopicFlag(testkit.TopicParamCursor)
	owner, intent := testkit.TopicFlag(testkit.TopicParamOwner), testkit.TopicFlag(testkit.TopicParamIntent)
	search := testkit.TopicCommand(testkit.TopicOpSearch)
	text := func(tail string) string { return strings.Join(search, " ") + ": " + tail }
	tooMany := "too many arguments"
	beyond := strconv.FormatInt(math.MaxInt64, 10) + "0"
	a, b, c := runToken(t), runToken(t), runToken(t)

	cases := []struct {
		name string
		args []string
		raw  []string
		text string
	}{
		{"two positionals and every flag", join(search, a, b, key, c, mode, a, k, "5", maxTotal+"="+"7", cursor, a, owner, b, intent+"="+c, testkit.TopicJSONFlag),
			join(stateDir, ph, search, ph, ph, key, ph, mode, ph, k, ph, maxTotal+"="+ph, cursor, ph, owner, ph, intent+"="+ph, testkit.TopicJSONFlag), text(tooMany)},
		{"a text spelled like a flag", join(search, "--", k, a), join(stateDir, ph, search, "--", ph, ph), text(tooMany)},
		{"a text spelled like a command", join(search, search[1], search[0], a), join(stateDir, ph, search, ph, ph, ph), text(tooMany)},
		{"every token after --", join(search, mode, a, "--", b, k, c), join(stateDir, ph, search, mode, ph, "--", ph, ph, ph), text(tooMany)},
		{"an unknown flag", join(search, a, "--"+b), join(stateDir, ph, search, ph, ph), text(topicUnknownFlagClass)},
		{"--k beyond 64 bits", join(search, a, k, beyond), join(stateDir, ph, search, ph, k, ph), text("invalid value for flag " + k)},
		{"--mode= with no value", join(search, a, mode), join(stateDir, ph, search, ph, mode), text("flag " + mode + " needs a value")},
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

// TestRejectionTopic_SearchLaterErrorsWriteNoRow: a refusal of search past
// tier 1 (caller identity, admin, a bad mode, text over B, the embedder, an
// invalid cursor, an invalid topics.yaml) is unstamped and a success is not a
// rejection, so none writes a row.
func TestRejectionTopic_SearchLaterErrorsWriteNoRow(t *testing.T) {
	topicSecretsTT(t)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
	tpl := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
	invalid := testkit.TopicsConfigInvalidNotPositive()
	mode, cursor := testkit.TopicFlag(testkit.TopicParamMode), testkit.TopicFlag(testkit.TopicParamCursor)
	text := testkit.TopicAddValueFirst
	cases := []struct {
		name   string
		topics *testkit.TopicsConfigFixture
		decl   []string
		extra  []string
		code   int
		dbDown bool
	}{
		{"tier 2, the database is down", nil, declBotTT, []string{text, mode, core.TopicSearchModeLexical}, 1, true},
		{"tier 2, the database is down, a bad mode", nil, declBotTT, []string{text, mode, "browse"}, 1, true},
		{"tier 3, no caller", nil, nil, []string{text, mode, core.TopicSearchModeLexical}, 1, false},
		{"tier 4, a bot supplies an owner", nil, declBotTT, []string{text, testkit.TopicFlag(testkit.TopicParamOwner), runToken(t)}, 1, false},
		{"tier 5, no text", nil, declBotTT, nil, 1, false},
		{"tier 5, a bad mode", nil, declBotTT, []string{text, mode, "browse"}, 1, false},
		{"tier 5, text over the limit", nil, declBotTT, []string{strings.Repeat("a", core.TopicEmbeddingBound+1)}, 1, false},
		{"tier 5, an invalid cursor", nil, declBotTT, []string{cursor, runToken(t)}, 1, false},
		{"tier 6, the embedder", nil, declBotTT, []string{text}, 1, false},
		{"an invalid topics.yaml", &invalid, declBotTT, []string{text, mode, core.TopicSearchModeLexical}, 1, false},
		{"a missing Topic", nil, declBotTT, []string{text, keyFlagSR(), runToken(t), mode, core.TopicSearchModeLexical}, 0, false},
		{"a success", nil, declBotTT, []string{text, mode, core.TopicSearchModeLexical}, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := copyStateTT(t, tpl)
			if tc.topics != nil {
				tc.topics.Write(t, dir)
			}
			if tc.dbDown {
				dbDownTT(t, dir)
			}
			before := snapTT(t, dir)
			code, _, stderr := runBounded(t, readArgvRT(dir, tc.decl, testkit.TopicOpSearch, tc.extra...)...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if tc.dbDown {
				// No log can be read, and none could be written: the
				// directory is unchanged.
				if diff := before.Diff(snapTT(t, dir)); len(diff) != 0 {
					t.Errorf("the state directory changed: %v", diff)
				}
				return
			}
			if rows := rowsIn(t, dir); len(rows) != 0 {
				t.Errorf("%d rows, want none: %+v", len(rows), rows)
			}
		})
	}
}

func TestTopicSearch_SemanticSwitchPerInvocation(t *testing.T) {
	w, s := prepareReadRT(t)
	recordSearchModelSR(t, s.dir)
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, ":invalid")
	for _, value := range []string{"off", "on", "off", "invalid", "unparsable", "missing", "unreadable"} {
		switch value {
		case "missing":
			testkit.WithMissingConfig(t, s.dir)
		case "unreadable":
			testkit.WithUnreadableConfig(t, s.dir)
		case "unparsable":
			testkit.WithUnparsableConfig(t, s.dir)
		default:
			testkit.WithSemanticSearchConfig(t, s.dir, value, fake.ModelID)
		}
		want := core.TopicTextEmbedderUnavailable
		if value == "off" {
			want = core.TopicTextSemanticSearchOff
		}
		for _, mode := range []string{"", core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			args := []string{testkit.TopicSearchWordA}
			if mode != "" {
				args = append(args, testkit.TopicFlag(testkit.TopicParamMode), mode)
			}
			code, out, stderr := runBounded(t, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, args...)...)
			assertRefusedTT(t, value+"/"+mode, code, out, stderr, want, w)
		}
	}
	// The valid on value still uses the normal backend and stored model.
	testkit.WithMissingConfig(t, s.dir)
	testkit.WithSemanticSearchConfig(t, s.dir, "on", fake.ModelID)
	t.Setenv(config.EmbedderEnvVar, "fake")
	requireOKRT(t, w, readArgvRT(s.dir, declBotTT, testkit.TopicOpSearch, testkit.TopicSearchWordA))
}
