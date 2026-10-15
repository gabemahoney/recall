package acceptance

// Topic aliases over the real binaries (Topics PRD AM-1, AM-2, AM-6, AM-15,
// KV-10, RS-4, AM-17, AM-18, II-6 and the Epic's demo items 1 and 2; Epic 10,
// Tasks t2.f43.fz.mb): `recall topic alias-add` and `alias-remove` as one-shot
// CLI children and recall_topic_alias_add and recall_topic_alias_remove over
// a real `recall serve`, every read compared across the surfaces with
// testkit.CheckTopicEquivalence.
//
// The merge cases below cover the demo, former-source-key addressing,
// no-op outcomes and serializable concurrent mutations across both surfaces.
//
// Groups, by top-level test:
//
//   - TestTopicAliases_AnyKeyAddressesTheTopic (AM-1, AM-2, KV-10): after an
//     alias add, the alias (as written, in upper case and padded, on each surface)
//     addresses the same Topic in add, remove, get, search within, alias add,
//     alias remove and delete; delete removes the whole Topic and frees its
//     usage at once.
//   - TestTopicAliases_DisplayKeyAndListShapes (AM-6, AM-15): list shows each
//     Topic once with its aliases in key order and its value count, get shows
//     the display key and every alias on every page, and removing the display
//     key promotes the oldest remaining key.
//   - TestTopicAliases_DemoItemOne: the Epic's demo, end to end on the CLI
//     with the tables a person reads.
//   - TestTopicAliases_LexicalMatchingAtOnce (AM-17, RS-4): a lexical query
//     naming only an alias finds the Topic's values the moment alias add
//     returns and stops the moment alias remove returns.
//   - TestTopicAliases_SameAliasForTwoOwners (II-6).
//   - TestTopicAliasesConcurrent_* (AM-18, the add racing an alias add).
//
// Every test starts its own deployment and calls t.Parallel(); each call has
// its own deadline (topicStepCtx), never a shared parent's.

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// amSurfaces are the two surfaces, in the order a loop alternates them.
var amSurfaces = []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}

// amWord is a fresh alias that is one search token, so a lexical query of it
// matches only a Topic that holds it as a key.
func amWord(t testing.TB) string { return topicRuntimeValue(t, "w") }

// amAliasOn runs an alias add or alias remove on surface.
func amAliasOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, op testkit.TopicOp, key string, items ...string) testkit.TopicResult {
	t.Helper()
	return d.TopicOn(t, ctx, surface, testkit.TopicAliasReq(op, key, items...), kvBot(d))
}

// amWant requires r to be a successful alias result with found and outcomes.
func amWant(t *testing.T, label string, r testkit.TopicResult, found bool, outcomes ...string) {
	t.Helper()
	var gotFound bool
	var got []string
	switch {
	case r.Rejected():
		t.Errorf("%s: rejected %q; want found %v, outcomes %v", label, r.ErrorText, found, outcomes)
		return
	case r.AliasAdd != nil:
		gotFound, got = r.AliasAdd.Found, r.AliasAdd.Outcomes
	case r.AliasRemove != nil:
		gotFound, got = r.AliasRemove.Found, r.AliasRemove.Outcomes
	default:
		t.Errorf("%s: no alias result in %+v", label, r)
		return
	}
	if gotFound != found || !slices.Equal(got, outcomes) {
		t.Errorf("%s: found %v, outcomes %v; want found %v, outcomes %v", label, gotFound, got, found, outcomes)
	}
}

// amRefusedOn requires r to be rejected with the text of want.
func amRefusedOn(t *testing.T, label string, r testkit.TopicResult, want *core.TopicError) {
	t.Helper()
	if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != want.Error() {
		t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", label, text, rejected, err, want.Error())
	}
}

// amGet reads key on both surfaces, requires them equivalent and a get
// result, and returns the CLI's.
func amGet(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, key string) core.TopicGetResult {
	t.Helper()
	res := d.Topic(t, ctx, kvGetReq(key), kvBot(d))
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("get %q: %v", key, err)
	}
	r := res[testkit.StatusSurfaceCLI]
	if r.Rejected() || r.Get == nil {
		t.Fatalf("get %q: rejected %v (%q), result %+v", key, r.Rejected(), r.ErrorText, r.Get)
	}
	return *r.Get
}

// amWantGet requires a get of key to find the Topic with displayKey, aliases
// and values.
func amWantGet(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label, key, displayKey string, aliases, values []string) {
	t.Helper()
	g := amGet(t, ctx, d, key)
	got := make([]string, len(g.Results))
	for i, v := range g.Results {
		got[i] = v.Value
	}
	if !g.Found || g.DisplayKey != displayKey || !slices.Equal(g.Aliases, aliases) || !slices.Equal(got, values) {
		t.Errorf("%s: get %q = found %v, display key %q, aliases %q, values %q; want display key %q, aliases %q, values %q",
			label, key, g.Found, g.DisplayKey, g.Aliases, got, displayKey, aliases, values)
	}
}

// amList reads the bot's whole list on both surfaces (page by page
// equivalent) and returns its rows.
func amList(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment) []core.TopicListRow {
	t.Helper()
	var rows []core.TopicListRow
	for _, p := range kvChain(t, ctx, d, testkit.TopicRequest{Op: testkit.TopicOpList}, kvBot(d)) {
		rows = append(rows, p.List.Results...)
	}
	return rows
}

// amWantList requires the bot's list to be exactly the Topics of want, as
// testkit.TopicListItem strings, in any order.
func amWantList(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label string, want ...string) {
	t.Helper()
	var got []string
	for _, r := range amList(t, ctx, d) {
		got = append(got, testkit.TopicListItem(r.DisplayKey, r.Aliases, r.Values))
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("%s: list %q; want %q", label, got, want)
	}
}

// amCasings are the spellings an alias is addressed by: as written, and in
// upper case (AM-2).
func amCasings(s string) []string { return []string{s, strings.ToUpper(s)} }

// amWalk runs every key-taking operation through alias on surface, with the
// alias spelled as spell(alias) in each call (AM-1, AM-2, KV-10): the Topic's
// own keys are untouched in the result.
func amWalk(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, spell func(string) string) {
	t.Helper()
	key, alias, extra := topicAddKey(t), amWord(t), amWord(t)
	first, second := topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v")
	kvWantAdd(t, "create", kvAddOn(t, ctx, d, surface, topicAddReq(key, first)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	amWant(t, "alias add", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, key, alias), true, core.TopicOutcomeAdded)
	addr := spell(alias)
	topicsBefore := kvUsage(t, ctx, d).TopicsUsed

	// add through the alias: the value joins the Topic and the Topic count is
	// unchanged.
	kvWantAdd(t, "add through the alias", kvAddOn(t, ctx, d, surface, topicAddReq(addr, second)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	if got := kvUsage(t, ctx, d).TopicsUsed; got != topicsBefore {
		t.Errorf("the Topic count is %d after an add through the alias; want %d", got, topicsBefore)
	}
	amWantGet(t, ctx, d, "get of the display key", key, key, []string{alias}, []string{first, second})

	// get and search within, both through the alias.
	amWantGet(t, ctx, d, "get through the alias", addr, key, []string{alias}, []string{first, second})
	kvRequireSearch(t, ctx, d, "search within through the alias", alias, addr, kvHits("", first, second)...)

	// remove through the alias, then alias add and alias remove through it.
	kvWantRemove(t, "remove through the alias", kvRemoveOn(t, ctx, d, surface, testkit.TopicRequest{Op: testkit.TopicOpRemove, Key: testkit.TopicKeyArg(addr), Values: []string{second}}),
		true, false, []string{core.TopicOutcomeRemoved})
	amWant(t, "alias add through the alias", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, addr, extra), true, core.TopicOutcomeAdded)
	amWantGet(t, ctx, d, "after the alias add", addr, key, []string{alias, extra}, []string{first})
	amWant(t, "alias remove through the alias", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasRemove, addr, extra), true, core.TopicOutcomeRemoved)
	amWantGet(t, ctx, d, "after the alias remove", addr, key, []string{alias}, []string{first})

	// delete through the alias removes the Topic with every key and value and
	// frees its usage at once (KV-10).
	del := kvDeleteOn(t, ctx, d, surface, testkit.TopicRequest{Op: testkit.TopicOpDelete, Key: testkit.TopicKeyArg(addr)})
	if !del.Found || del.ValuesRemoved != 1 {
		t.Errorf("delete through the alias = %+v; want found with 1 value removed", del)
	}
	kvWantGone(t, ctx, d, key, alias, extra, addr)
	kvWantUsage(t, ctx, d, 0, 0, 0)
	kvRequireSearch(t, ctx, d, "search of the freed alias", alias, "")
}

func TestTopicAliases_AnyKeyAddressesTheTopic(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	for _, surface := range amSurfaces {
		for _, casing := range []struct {
			name  string
			spell func(string) string
		}{
			{"as written", func(s string) string { return s }},
			{"upper case", strings.ToUpper},
			{"padded upper case", func(s string) string { return testkit.TopicAliasPaddedAddress(strings.ToUpper(s)) }},
		} {
			t.Run(surface+"/"+casing.name, func(t *testing.T) {
				ctx := topicStepCtx(t)
				amWalk(t, ctx, d, surface, casing.spell)
			})
		}
	}
}

// amNoSuchTopic requires the alias operation op over a key that names no Topic
// to give found false and empty outcomes on both surfaces.
func amNoSuchTopic(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, op testkit.TopicOp, key string, items ...string) {
	t.Helper()
	for _, surface := range amSurfaces {
		r := amAliasOn(t, ctx, d, surface, op, key, items...)
		amWant(t, surface+" "+string(op)+" of no Topic", r, false)
	}
}

func TestTopicAliases_DisplayKeyAndListShapes(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	key, a, b := topicAddKey(t), amWord(t), amWord(t)
	other, otherValue := topicAddKey(t), topicRuntimeValue(t, "v")
	values := []string{topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v")}
	kvWantAdd(t, "create", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, values...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 3))
	kvWantAdd(t, "create the other", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(other, otherValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	// The aliases follow the display key in the order the calls added them,
	// each in the written form of its call (AM-15).
	amWant(t, "alias add a, b", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, key, strings.ToUpper(a), b), true, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
	amWantList(t, ctx, d, "two Topics, each once",
		testkit.TopicListItem(key, []string{strings.ToUpper(a), b}, 3), testkit.TopicListItem(other, []string{}, 1))
	// get shows the display key and all aliases on every page.
	req := kvGetReq(b)
	req.K = testkit.TopicKArg(1)
	pages := kvChain(t, ctx, d, req, kvBot(d))
	if len(pages) != len(values) {
		t.Fatalf("get at k=1 gave %d pages; want %d", len(pages), len(values))
	}
	for i, p := range pages {
		if p.Get.DisplayKey != key || !slices.Equal(p.Get.Aliases, []string{strings.ToUpper(a), b}) {
			t.Errorf("page %d shows display key %q, aliases %q; want %q and both aliases", i+1, p.Get.DisplayKey, p.Get.Aliases, key)
		}
	}
	kvRequireItems(t, "the chain", pages, values)

	// Removing the display key promotes the oldest remaining key (AM-6); the
	// values are unchanged, and a cross-Topic lexical search shows the new
	// display key.
	amWant(t, "remove the display key", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, strings.ToUpper(key), key), true, core.TopicOutcomeRemoved)
	amWantList(t, ctx, d, "after the promotion",
		testkit.TopicListItem(strings.ToUpper(a), []string{b}, 3), testkit.TopicListItem(other, []string{}, 1))
	amWantGet(t, ctx, d, "get after the promotion", b, strings.ToUpper(a), []string{b}, values)
	kvWantGone(t, ctx, d, key)
	kvRequireSearch(t, ctx, d, "search of the alias across Topics", b, "", kvHits(strings.ToUpper(a), values...)...)

	// A key that names no Topic is a result, not an error, on every operation
	// of the pair; nothing is created.
	missing := topicAddKey(t)
	amNoSuchTopic(t, ctx, d, testkit.TopicOpAliasAdd, missing, amWord(t))
	amNoSuchTopic(t, ctx, d, testkit.TopicOpAliasRemove, missing, amWord(t))
	kvWantUsage(t, ctx, d, 2, 4, kvValueBytes(values...)+kvValueBytes(otherValue)+int64(len(strings.ToUpper(a))+len(b)+len(other)))
}

// amTable runs req as the bot's CLI table call and returns the outcome with
// stdout as its lines, each with its columns joined by one space.
func amTable(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, req testkit.TopicRequest) (testkit.CLIOutcome, []string) {
	t.Helper()
	out, err := testkit.RunCLITopicTable(ctx, d.CLI, req, kvBot(d))
	if err != nil {
		t.Fatalf("RunCLITopicTable %s: %v", req.Op, err)
	}
	var lines []string
	for _, l := range strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n") {
		lines = append(lines, strings.Join(strings.Fields(l), " "))
	}
	return out, lines
}

// amWantTable requires req's table call to exit 0 and its first lines to be
// want (a pagination trailer or a usage line may follow).
func amWantTable(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label string, req testkit.TopicRequest, want ...string) []string {
	t.Helper()
	out, lines := amTable(t, ctx, d, req)
	if out.ExitCode != 0 || len(lines) < len(want) || !slices.Equal(lines[:len(want)], want) {
		t.Errorf("%s: exit %d, stderr %q, table lines %q; want exit 0 and the lines %q", label, out.ExitCode, out.Stderr, lines, want)
	}
	return lines
}

// amWantTableRefused requires req's table call to fail with the refusal on
// stderr, prefixed `recall: `, and nothing on stdout.
func amWantTableRefused(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label string, req testkit.TopicRequest, want *core.TopicError) {
	t.Helper()
	out, _ := amTable(t, ctx, d, req)
	if out.ExitCode == 0 || strings.TrimSpace(out.Stderr) != "recall: "+want.Error() || out.Stdout != "" {
		t.Errorf("%s: exit %d, stderr %q, stdout %q; want a failure printing %q", label, out.ExitCode, out.Stderr, out.Stdout, "recall: "+want.Error())
	}
}

// TestTopicAliases_DemoItemOne is the Epic's demo item 1 as written, on the
// CLI tables a person reads (AM-1, AM-2, AM-6, KV-10): an alias is added, the
// alias addresses the Topic in get, add and a lexical search, an alias that is
// another Topic's key is refused, the last key cannot be removed and removing
// the display key promotes the alias.
func TestTopicAliases_DemoItemOne(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	person, alias := testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat
	other := testkit.TopicAliasPlatypus
	own, cat, otherValue := testkit.TopicAliasValue, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	kvWantAdd(t, "the Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(person, own)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "the other Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(other, otherValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	amWantTable(t, ctx, d, "alias-add", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, person, alias),
		"found: yes", "POSITION OUTCOME", "0 "+core.TopicOutcomeAdded)
	amWantTable(t, ctx, d, "get through the lower-case alias", kvGetReq(strings.ToLower(alias)),
		fmt.Sprintf("display key: %q", person), fmt.Sprintf("aliases: %q", alias), "VALUE", fmt.Sprintf("%q", own))

	// Adding through the alias joins the same Topic: the Topic count is the same.
	amWantTable(t, ctx, d, "add through the alias", topicAddReq(alias, cat),
		"created: no", "POSITION OUTCOME", "0 "+core.TopicOutcomeAdded)
	if got := kvUsage(t, ctx, d).TopicsUsed; got != 2 {
		t.Errorf("%d Topics after the add through the alias; want 2", got)
	}

	// A lexical search naming the alias returns the Topic's values.
	search := tsLexical(alias)
	out, lines := amTable(t, ctx, d, search)
	if out.ExitCode != 0 || len(lines) < 4 || lines[0] != "SCORE DISPLAY KEY VALUE" ||
		!strings.Contains(out.Stdout, fmt.Sprintf("%q", person)) ||
		!strings.Contains(out.Stdout, fmt.Sprintf("%q", own)) || !strings.Contains(out.Stdout, fmt.Sprintf("%q", cat)) {
		t.Errorf("search of the alias: exit %d, stderr %q, table:\n%s\nwant the Topic's display key and both values", out.ExitCode, out.Stderr, out.Stdout)
	}
	if strings.Contains(out.Stdout, fmt.Sprintf("%q", otherValue)) {
		t.Errorf("search of the alias found the other Topic's value:\n%s", out.Stdout)
	}

	// An alias that is another Topic's key is refused, as written or in
	// upper case; the last key cannot be removed.
	amWantTableRefused(t, ctx, d, "alias of another Topic's key", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, person, testkit.TopicAliasPlatypusUpper), core.TopicAliasConflictError(0))
	amWantTableRefused(t, ctx, d, "removing every key", testkit.TopicAliasReq(testkit.TopicOpAliasRemove, person, person, alias), core.ErrTopicAliasesLastKey)
	amWantGet(t, ctx, d, "after the refusals", person, person, []string{alias}, []string{own, cat})

	// Removing the display key promotes the alias in list and get.
	amWantTable(t, ctx, d, "alias-remove", testkit.TopicAliasReq(testkit.TopicOpAliasRemove, alias, person),
		"found: yes", "POSITION OUTCOME", "0 "+core.TopicOutcomeRemoved)
	listLines := amWantTable(t, ctx, d, "list", testkit.TopicRequest{Op: testkit.TopicOpList}, "DISPLAY KEY ALIASES VALUES")
	for _, row := range []string{fmt.Sprintf("%q - 2", alias), fmt.Sprintf("%q - 1", other)} {
		if !slices.Contains(listLines, row) {
			t.Errorf("list lines %q lack the row %q", listLines, row)
		}
	}
	amWantTable(t, ctx, d, "get after the promotion", kvGetReq(alias),
		fmt.Sprintf("display key: %q", alias), "aliases: -", "VALUE", fmt.Sprintf("%q", own), fmt.Sprintf("%q", cat))
	kvWantGone(t, ctx, d, person)
}

// amHits is the cross-Topic lexical search of text as c on both surfaces
// (page by page equivalent), in the fixed order.
func amHits(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller, text string) []testkit.TopicSearchHit {
	t.Helper()
	req := tsLexical(text)
	req.K, req.MaxTotal = testkit.TopicKArg(core.MaxK), testkit.TopicMaxTotalArg(math.MaxInt64)
	var hits []testkit.TopicSearchHit
	for _, p := range kvChain(t, ctx, d, req, c) {
		hits = append(hits, testkit.TopicSearchHits(p)...)
	}
	slices.SortFunc(hits, tsHitOrder)
	return hits
}

// amWantHits requires the lexical search of text as c to find exactly want.
func amWantHits(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller, label, text string, want ...testkit.TopicSearchHit) {
	t.Helper()
	want = slices.Clone(want)
	slices.SortFunc(want, tsHitOrder)
	if got := amHits(t, ctx, d, c, text); !slices.Equal(got, want) {
		t.Errorf("%s: search of %q found %d hits %q; want %d hits %q", label, text, len(got), clipStrings(got), len(want), clipStrings(want))
	}
}

// TestTopicAliases_LexicalMatchingAtOnce (AM-17, RS-4): a lexical query
// naming only an alias finds the Topic's values the moment alias add returns,
// in either casing and from either surface that wrote it, and finds nothing
// the moment alias remove returns. Another Topic is never matched.
func TestTopicAliases_LexicalMatchingAtOnce(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	key, other := topicAddKey(t), topicAddKey(t)
	values := []string{topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v")}
	otherValue := topicRuntimeValue(t, "v")
	kvWantAdd(t, "create", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, values...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 2))
	kvWantAdd(t, "create the other", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(other, otherValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	for _, surface := range amSurfaces {
		word := amWord(t)
		amWantHits(t, ctx, d, bot, surface+": before the alias add", word)
		amWant(t, surface+" alias add", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, key, word), true, core.TopicOutcomeAdded)
		for _, spell := range amCasings(word) {
			amWantHits(t, ctx, d, bot, surface+": after the alias add", spell, kvHits(key, values...)...)
		}
		amWant(t, surface+" alias remove", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasRemove, key, word), true, core.TopicOutcomeRemoved)
		for _, spell := range amCasings(word) {
			amWantHits(t, ctx, d, bot, surface+": after the alias remove", spell)
		}
	}
	// The other Topic was never matched, and nothing stored or removed changed
	// the figures.
	amWantHits(t, ctx, d, bot, "the other Topic by its own value", otherValue, kvHits(other, otherValue)...)
	kvWantUsage(t, ctx, d, 2, 3, kvValueBytes(append(values, otherValue)...)+int64(len(key)+len(other)))
}

// TestTopicAliases_SameAliasForTwoOwners (II-6, alias part): two bots each
// hold a Topic of the same key with different values and an unrelated Topic;
// each gives its unrelated Topic the same alias with no conflict, and each
// sees only its own through it, by get and by lexical search.
func TestTopicAliases_SameAliasForTwoOwners(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bots := []testkit.SurfaceCaller{
		testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner),
		testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner),
	}
	shared, alias := topicAddKey(t), amWord(t)
	type world struct{ unrelated, sharedValue, ownValue string }
	worlds := make([]world, len(bots))
	for i, bot := range bots {
		w := world{unrelated: topicAddKey(t), sharedValue: topicRuntimeValue(t, "v"), ownValue: topicRuntimeValue(t, "v")}
		worlds[i] = w
		surface := amSurfaces[i%2]
		for _, req := range []testkit.TopicRequest{topicAddReq(shared, w.sharedValue), topicAddReq(w.unrelated, w.ownValue)} {
			if r := d.TopicOn(t, ctx, surface, req, bot); r.Rejected() || r.Add == nil || !r.Add.Created {
				t.Fatalf("bot %d create %q: %+v (%q)", i, *req.Key, r.Add, r.ErrorText)
			}
		}
	}
	for i, bot := range bots {
		r := d.TopicOn(t, ctx, amSurfaces[i%2], testkit.TopicAliasReq(testkit.TopicOpAliasAdd, worlds[i].unrelated, alias), bot)
		amWant(t, fmt.Sprintf("bot %d alias add of the same alias", i), r, true, core.TopicOutcomeAdded)
	}
	for i, bot := range bots {
		w := worlds[i]
		res := d.Topic(t, ctx, kvGetReq(alias), bot)
		if err := testkit.CheckTopicEquivalence(res); err != nil {
			t.Errorf("bot %d get: %v", i, err)
		}
		g := res[testkit.StatusSurfaceCLI].Get
		if g == nil || !g.Found || g.DisplayKey != w.unrelated || len(g.Results) != 1 || g.Results[0].Value != w.ownValue {
			t.Errorf("bot %d get of the alias = %+v; want its own unrelated Topic %q holding %q", i, g, w.unrelated, w.ownValue)
		}
		amWantHits(t, ctx, d, bot, fmt.Sprintf("bot %d search", i), alias, kvHits(w.unrelated, w.ownValue)...)
	}
	// Removing one bot's alias leaves the other's.
	amWant(t, "bot 0 alias remove", d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, testkit.TopicAliasReq(testkit.TopicOpAliasRemove, worlds[0].unrelated, alias), bots[0]), true, core.TopicOutcomeRemoved)
	amWantHits(t, ctx, d, bots[0], "bot 0 after its alias remove", alias)
	amWantHits(t, ctx, d, bots[1], "bot 1 after bot 0's alias remove", alias, kvHits(worlds[1].unrelated, worlds[1].ownValue)...)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// amConcurrent runs the calls at once, call i as MCP when i is even and as a
// CLI child otherwise (flipped when flip), each as the bot, and returns their
// results.
func amConcurrent(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, flip bool, reqs ...testkit.TopicRequest) []testkit.TopicResult {
	t.Helper()
	bot := kvBot(d)
	out := make([]testkit.TopicResult, len(reqs))
	errs := make([]error, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if (i%2 == 0) != flip {
				out[i], errs[i] = testkit.RunMCPTopic(ctx, d.Serve, req, bot)
			} else {
				out[i], errs[i] = testkit.RunCLITopic(ctx, d.CLI, req, bot)
			}
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("call %d (%s): %v", i, reqs[i].Op, err)
		}
	}
	return out
}

// TestTopicAliasesConcurrent_SameAliasOnThreeTopics (AM-18): several alias
// adds of one alias to different Topics of one owner, at once over both
// surfaces, give exactly one success; every other call is refused with the
// conflict at position 0. The alias then addresses the winner alone, and the
// owner's usage and the key documents are consistent.
func TestTopicAliasesConcurrent_SameAliasOnThreeTopics(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	const rounds, topics = 3, 3
	for round := range rounds {
		alias := amWord(t)
		keys := make([]string, topics)
		values := make([]string, topics)
		reqs := make([]testkit.TopicRequest, topics)
		for i := range keys {
			keys[i], values[i] = topicAddKey(t), topicRuntimeValue(t, "v")
			kvWantAdd(t, "create", kvAddOn(t, ctx, d, amSurfaces[i%2], topicAddReq(keys[i], values[i])), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
			reqs[i] = testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[i], alias)
		}
		results := amConcurrent(t, ctx, d, round%2 == 1, reqs...)

		winner := -1
		for i, r := range results {
			if r.Rejected() {
				amRefusedOn(t, fmt.Sprintf("round %d call %d", round, i), r, core.TopicAliasConflictError(0))
				continue
			}
			amWant(t, fmt.Sprintf("round %d call %d", round, i), r, true, core.TopicOutcomeAdded)
			if winner >= 0 {
				t.Errorf("round %d: calls %d and %d both succeeded; want exactly one", round, winner, i)
			}
			winner = i
		}
		if winner < 0 {
			t.Fatalf("round %d: every call was refused; want exactly one success", round)
		}
		amWantGet(t, ctx, d, fmt.Sprintf("round %d: the alias", round), alias, keys[winner], []string{alias}, []string{values[winner]})
		amWantHits(t, ctx, d, kvBot(d), fmt.Sprintf("round %d: search of the alias", round), alias, kvHits(keys[winner], values[winner])...)
		for i, key := range keys {
			if i != winner {
				amWantGet(t, ctx, d, fmt.Sprintf("round %d: a loser", round), key, key, nil, []string{values[i]})
			}
		}
	}
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// TestTopicAliasesConcurrent_AddRacingAliasAdd: an add of a new key X and an
// alias add of X to an existing Topic E, at once, end in one of two serial
// orders. Either the add came first (X is a new Topic with its value and the
// alias add is refused with the conflict), or the alias add came first (the
// add joined E through the alias and no Topic X exists). Never both Topics,
// never neither, and the figures are consistent.
func TestTopicAliasesConcurrent_AddRacingAliasAdd(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	const rounds = 6
	var addFirst, aliasFirst int
	for round := range rounds {
		existing, existingValue := topicAddKey(t), topicRuntimeValue(t, "v")
		x, xValue := topicAddKey(t), topicRuntimeValue(t, "v")
		kvWantAdd(t, "create the existing", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(existing, existingValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		results := amConcurrent(t, ctx, d, round%2 == 1, topicAddReq(x, xValue), testkit.TopicAliasReq(testkit.TopicOpAliasAdd, existing, x))
		add, alias := results[0], results[1]
		label := fmt.Sprintf("round %d", round)
		if add.Rejected() || add.Add == nil {
			t.Fatalf("%s: the add was rejected (%q) or gave no add result", label, add.ErrorText)
		}
		if alias.Rejected() {
			// The add came first: X is its own Topic, E has no alias.
			addFirst++
			amRefusedOn(t, label+": the alias add", alias, core.TopicAliasConflictError(0))
			kvWantAdd(t, label+": the add", *add.Add, true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
			amWantGet(t, ctx, d, label+": X", x, x, nil, []string{xValue})
			amWantGet(t, ctx, d, label+": E", existing, existing, nil, []string{existingValue})
			continue
		}
		// The alias add came first: the add joined E through the alias.
		aliasFirst++
		amWant(t, label+": the alias add", alias, true, core.TopicOutcomeAdded)
		kvWantAdd(t, label+": the add", *add.Add, false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		amWantGet(t, ctx, d, label+": X", x, existing, []string{x}, []string{existingValue, xValue})
		amWantGet(t, ctx, d, label+": E", existing, existing, []string{x}, []string{existingValue, xValue})
	}
	t.Logf("add first %d times, alias add first %d times", addFirst, aliasFirst)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// amMergeOn uses the shared runner; callers compare independent mutation
// results, since replaying a merge on the same pair changes its outcome.
func amMergeOn(t *testing.T, d *testkit.MatrixDeployment, surface, into, from string) testkit.TopicResult {
	t.Helper()
	return d.TopicOn(t, topicStepCtx(t), surface, testkit.TopicMergeReq(into, from), kvBot(d))
}

func TestTopicMerge_DemoAndFormerKeys(t *testing.T) {
	t.Parallel()
	results := map[string]testkit.TopicResult{}
	for _, surface := range amSurfaces {
		t.Run(surface, func(t *testing.T) {
			d := kvStart(t, nil)
			ctx := topicStepCtx(t)
			into, from := testkit.TopicKeyPlaceholder, testkit.TopicMergeDemoFrom
			alias, fromAlias := testkit.TopicMergeDemoAlias, testkit.TopicAliasPlatypus
			a, b := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
			kvAddOn(t, ctx, d, surface, topicAddReq(into, a))
			kvAddOn(t, ctx, d, surface, topicAddReq(from, b, a))
			amWant(t, "target alias", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, into, alias), true, core.TopicOutcomeAdded)
			before := kvUsage(t, ctx, d)
			got := amMergeOn(t, d, surface, alias, from)
			results[surface] = got
			requireCanonical(t, "demo merge through the survivor alias", got, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesMoved: 1, ValuesCollapsed: 1, KeysMoved: 1})
			amWantGet(t, ctx, d, "merged values and key order", from, into, []string{alias, from}, []string{a, b})
			amWantList(t, ctx, d, "one survivor", testkit.TopicListItem(into, []string{alias, from}, 2))
			after := kvUsage(t, ctx, d)
			if after.TopicsUsed != before.TopicsUsed-1 || after.ValuesUsed != before.ValuesUsed-1 || after.BytesUsed != before.BytesUsed-int64(len(a)) {
				t.Errorf("usage before %+v after %+v", before, after)
			}
			amWant(t, "alias through former source", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, from, fromAlias), true, core.TopicOutcomeAdded)
			for _, key := range []string{from, fromAlias} {
				// Every former source key reaches the survivor through every binding.
				kvWantAdd(t, "add via former source", kvAddOn(t, ctx, d, surface, topicAddReq(key, a)), false, []string{core.TopicOutcomeAlreadyPresent})
				kvWantRemove(t, "remove via former source", kvRemoveOn(t, ctx, d, surface, testkit.TopicRequest{Op: testkit.TopicOpRemove, Key: testkit.TopicKeyArg(key), Values: []string{b}}), true, false, []string{core.TopicOutcomeRemoved})
				kvAddOn(t, ctx, d, surface, topicAddReq(key, b))
				amWantGet(t, ctx, d, "former key get", key, into, []string{alias, from, fromAlias}, []string{a, b})
				kvRequireSearch(t, ctx, d, "former key lexical search", testkit.TopicAddValueSharedWord(), key, kvHits("", a, b)...)
				extra := topicAddKey(t)
				amWant(t, "former key alias add", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, key, extra), true, core.TopicOutcomeAdded)
				amWant(t, "former key alias remove", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasRemove, key, extra), true, core.TopicOutcomeRemoved)
				requireCanonical(t, "former key merge", amMergeOn(t, d, surface, key, into), core.TopicMergeResult{Outcome: core.TopicOutcomeSameTopic})
			}
			other, otherAlias := topicAddKey(t), topicAddKey(t)
			kvAddOn(t, ctx, d, surface, topicAddReq(other, a))
			amWant(t, "new source alias", amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, other, otherAlias), true, core.TopicOutcomeAdded)
			requireCanonical(t, "both parameters addressed by aliases", amMergeOn(t, d, surface, fromAlias, otherAlias), core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesCollapsed: 1, KeysMoved: 2})

			kvDeleteOn(t, ctx, d, surface, topicDeleteReq(fromAlias))
			kvWantGone(t, ctx, d, into, alias, from, fromAlias)
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			testkit.CheckTopicConsistency(t, d.StateDir)
		})
	}
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Error(err)
	}
}

func TestTopicMerge_NoopOutcomesPreserveState(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	ctx := topicStepCtx(t)
	keys := testkit.TopicAddKeys(3)
	for _, k := range keys[:2] {
		kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(k, testkit.TopicAddValueFirst))
	}
	amWant(t, "alias", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, keys[0], testkit.TopicAliasWombat), true, core.TopicOutcomeAdded)
	before := bulkSnapshot(t, ctx, d, kvBot(d), keys...)
	for _, tc := range []struct{ into, from, missing string }{
		{keys[0], testkit.TopicAliasWombat, ""}, {keys[2], keys[1], core.TopicMissingIntoKey}, {keys[0], keys[2], core.TopicMissingFromKey}, {keys[2], topicAddKey(t), core.TopicMissingBoth},
	} {
		results := d.Topic(t, topicStepCtx(t), testkit.TopicMergeReq(tc.into, tc.from), kvBot(d))
		if err := testkit.CheckTopicEquivalence(results); err != nil {
			t.Error(err)
		}
		outcome := core.TopicOutcomeNotFound
		if tc.missing == "" {
			outcome = core.TopicOutcomeSameTopic
		}
		for _, r := range results {
			requireCanonical(t, "no-op", r, core.TopicMergeResult{Outcome: outcome, Missing: tc.missing})
		}
	}
	requireSnapshot(t, "no-op merges", bulkSnapshot(t, topicStepCtx(t), d, kvBot(d), keys...), before)
}

func TestTopicMergeConcurrent_ResultsAndStateHaveASerialOrder(t *testing.T) {
	t.Parallel()
	keys := testkit.TopicAddKeys(3)
	mutations := []testkit.TopicRequest{
		topicAddReq(keys[0], testkit.TopicAddValueThird), topicAddReq(keys[1], testkit.TopicAddValueThird),
		topicRemoveReq(keys[0], testkit.TopicAddValueFirst), topicRemoveReq(keys[1], testkit.TopicAddValueSecond),
		topicDeleteReq(keys[0]), topicDeleteReq(keys[1]),
		testkit.TopicAliasReq(testkit.TopicOpAliasAdd, keys[0], testkit.TopicAliasWombat),
		testkit.TopicAliasReq(testkit.TopicOpAliasRemove, keys[1], testkit.TopicAliasPlatypus),
		testkit.TopicMergeReq(keys[1], keys[0]),
	}
	for i, mutation := range mutations {
		t.Run(fmt.Sprint(i, "/", mutation.Op), func(t *testing.T) {
			t.Parallel()
			run := func(order int, flip bool) string {
				ctx := topicStepCtx(t)
				d := kvStart(t, nil)
				kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[0], testkit.TopicAddValueFirst))
				kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[1], testkit.TopicAddValueSecond, testkit.TopicAddValueFirst))
				amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, keys[1], testkit.TopicAliasPlatypus)
				reqs := []testkit.TopicRequest{testkit.TopicMergeReq(keys[0], keys[1]), mutation}
				var results []testkit.TopicResult
				if order < 0 {
					results = amConcurrent(t, ctx, d, flip, reqs...)
				} else {
					results = make([]testkit.TopicResult, len(reqs))
					for _, j := range []int{order, 1 - order} {
						results[j] = d.TopicOn(t, ctx, amSurfaces[j], reqs[j], kvBot(d))
					}
				}
				testkit.WaitTopicCleanupDone(t, d.StateDir)
				testkit.CheckTopicConsistency(t, d.StateDir)
				transcript := bulkSnapshot(t, ctx, d, kvBot(d), keys...)
				for _, r := range results {
					text, rejected, _, err := testkit.TopicCanonical(r)
					if err != nil {
						t.Fatal(err)
					}
					transcript = append(transcript, fmt.Sprint(rejected, "/", text))
				}
				return strings.Join(transcript, "\n")
			}
			first, second := run(0, false), run(1, false)
			for _, flip := range []bool{false, true} {
				got := run(-1, flip)
				if got != first && got != second {
					t.Fatal("concurrent results/state match neither serial order")
				}
			}
		})
	}
}
