package acceptance

// The Topic read pagination contract over the real binaries (including owner
// chains): `recall topic get`, `list` and `owners` as one-shot
// CLI children and recall_topic_get, recall_topic_list and recall_topic_owners
// over a real `recall serve`, every page compared across the surfaces with
// testkit.CheckTopicEquivalence and then with the items worked out from the
// seeds. Populations are written through core add as admin before serve
// starts (MatrixDeployment.SeedTopics) from testkit's read fixture, whose
// sizes derive from DefaultK and MaxK.
//
//   - TestTopicPagination_DefaultChains: the default page holds
//     DefaultK items, the whole chain of each read delivers the population
//     once, in order, with has_more and a cursor on every page but the last,
//     and a max_total at the largest signed 64-bit value changes nothing.
//   - TestTopicPagination_LargestPage: k at MaxK returns that many
//     items and a cursor to the rest; one above is refused identically on
//     both surfaces.
//   - TestTopicPagination_BudgetEndsTheChain: --k, --max-total and
//     --cursor give the pages MCP's k, max_total and cursor give, and a
//     smaller budget ends on more_beyond_budget with no cursor.
//   - TestTopicPagination_AddedWhileChaining: values added to a Topic,
//     and Topics added, between pages of a chain: everything present
//     throughout is delivered exactly once, in order, and nothing is
//     delivered twice.
//   - TestTopicPagination_DeletedAndRemovedWhileChaining: the removals of the above, with the cursors crossing surfaces on
//     every page. A get chain whose Topic is deleted reports not found on its
//     next page; values removed between pages are not delivered after, while
//     the values present throughout are delivered once each, in order, and a
//     value removed and added again may come again; a list chain keeps its
//     place across a Topic deleted and created again under the same folded
//     display key and never repeats it.
//   - TestTopicPagination_CursorBinding: a cursor serves only
//     the caller that got it, and an empty cursor is invalid.
//
// Not here: single-page shapes and the budget arithmetic (internal/core),
// the tier order, the trailer texts (cmd/recall), chains over lowered caps
// (topics_caps_test.go) and the cursors' crossing of surfaces and restarts
// (cross_surface_cursor_test.go).
//
// Every top-level test calls t.Parallel(); the mutating test uses a
// deployment per surface.

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// pgSurfaces are the surfaces every chain runs on, one chain each.
var pgSurfaces = []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}

// pgOps are the read operations.
var pgOps = []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners}

// pgEnv is a deployment with a seeded population: its bot, whose Topics
// get and list read, and the sets owners lists.
type pgEnv struct {
	d       *testkit.MatrixDeployment
	tg      topicTarget
	bot     testkit.SurfaceCaller
	admin   testkit.SurfaceCaller
	botSet  testkit.TopicOwnerSeed
	allSets []testkit.TopicOwnerSeed
	n       int
}

// pgStart starts a static deployment under caps, seeds the bot with n Topics
// and, under the placeholder key, n values, plus ownersN other owners with
// one Topic each, then starts serve.
func pgStart(t *testing.T, caps testkit.TopicsCaps, n, ownersN int) *pgEnv {
	t.Helper()
	cfg := testkit.TopicsConfigOfCaps(caps)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{TopicsConfig: &cfg, NoStart: true})
	botSet := testkit.TopicOwnerSeed{
		Owner: testkit.RosterBotFresh.Poster,
		Seeds: append(testkit.TopicReadTopicSeeds(n), testkit.TopicReadValueSeeds(testkit.TopicKeyPlaceholder, n)...),
	}
	others := testkit.TopicReadOwnerSets(ownersN)
	all := append([]testkit.TopicOwnerSeed{botSet}, others...)
	d.SeedTopics(t, caps, all...)
	d.Start(t)
	tg := matrixTopicTarget(d)
	tg.caps = caps
	return &pgEnv{d: d, tg: tg, bot: d.Caller(testkit.RosterBotFresh), admin: d.Admin(), botSet: botSet, allSets: all, n: n}
}

// caller is who makes op's calls: the bot for get and list, admin for owners.
func (e *pgEnv) caller(op testkit.TopicOp) testkit.SurfaceCaller {
	if op == testkit.TopicOpOwners {
		return e.admin
	}
	return e.bot
}

// first is op's first-page request: the placeholder key for get.
func pgFirst(op testkit.TopicOp) testkit.TopicRequest {
	req := testkit.TopicRequest{Op: op}
	if op == testkit.TopicOpGet {
		req.Key = testkit.TopicKeyArg(testkit.TopicKeyPlaceholder)
	}
	return req
}

// want is the items op's whole chain delivers, in order.
func (e *pgEnv) want(op testkit.TopicOp) []string {
	switch op {
	case testkit.TopicOpGet:
		var out []string
		for _, v := range testkit.TopicReadValues(e.n) {
			out = append(out, string(v))
		}
		return out
	case testkit.TopicOpList:
		out := []string{testkit.TopicListItem(testkit.TopicKeyPlaceholder, nil, int64(e.n))}
		for _, k := range testkit.TopicAddKeys(e.n) {
			out = append(out, testkit.TopicListItem(k, nil, 1))
		}
		return out
	}
	return testkit.TopicReadOwnerItems(e.allSets...)
}

// pgChains runs req's whole chain on each surface and requires the two to
// agree page by page. It returns the pages (the CLI's, which equal MCP's).
func pgChains(t *testing.T, ctx context.Context, e *pgEnv, req testkit.TopicRequest, c testkit.SurfaceCaller) []testkit.TopicResult {
	t.Helper()
	by := map[string][]testkit.TopicResult{}
	for _, s := range pgSurfaces {
		by[s] = e.d.TopicPages(t, ctx, req, c, 0, s)
	}
	cli, mcp := by[testkit.StatusSurfaceCLI], by[testkit.StatusSurfaceMCP]
	if len(cli) != len(mcp) {
		t.Fatalf("the CLI chain has %d pages and MCP's %d", len(cli), len(mcp))
	}
	for i := range cli {
		if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cli[i], testkit.StatusSurfaceMCP: mcp[i]}); err != nil {
			t.Errorf("page %d: %v", i+1, err)
		}
	}
	return cli
}

// pgRequireChain requires pages to be one chain: no rejection, every page
// but the last pageSize items with has_more and a cursor, the last short or
// full with neither, more_beyond_budget only on the last and only when
// beyond, and the items exactly want.
func pgRequireChain(t *testing.T, label string, pages []testkit.TopicResult, want []string, pageSize int, beyond bool) {
	t.Helper()
	for i, p := range pages {
		if p.Rejected() {
			t.Fatalf("%s page %d rejected: %q", label, i+1, p.ErrorText)
		}
		items := testkit.TopicPageItems(p)
		hasMore, moreBeyond := p.TopicPageMeta()
		last := i == len(pages)-1
		switch {
		case !last && (len(items) != pageSize || !hasMore || p.NextCursor() == "" || moreBeyond):
			t.Errorf("%s page %d: %d items, has_more %v, cursor %q, more_beyond_budget %v; want %d items, has_more and a cursor",
				label, i+1, len(items), hasMore, p.NextCursor(), moreBeyond, pageSize)
		case last && (len(items) > pageSize || hasMore || p.NextCursor() != "" || moreBeyond != beyond):
			t.Errorf("%s last page %d: %d items, has_more %v, cursor %q, more_beyond_budget %v; want at most %d items, no cursor, more_beyond_budget %v",
				label, i+1, len(items), hasMore, p.NextCursor(), moreBeyond, pageSize, beyond)
		}
	}
	if got := testkit.TopicChainItems(pages); !slices.Equal(got, want) {
		t.Errorf("%s: the chain delivers %d items, want %d, in order and without repeat or gap\n got %q\nwant %q",
			label, len(got), len(want), clip(got), clip(want))
	}
}

// pgClip keeps a failure's lists short.
func clip(items []string) []string {
	if len(items) > 8 {
		return items[:8]
	}
	return items
}

func TestTopicPagination_DefaultChains(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	e := pgStart(t, testkit.TopicsConfigDefaults(), n, n)
	for _, op := range pgOps {
		t.Run(string(op), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c := e.caller(op)
			want := e.want(op)
			pgRequireChain(t, "default k", pgChains(t, ctx, e, pgFirst(op), c), want, core.DefaultK, false)

			// The largest budget changes nothing, on both surfaces.
			req := pgFirst(op)
			req.MaxTotal = testkit.TopicMaxTotalArg(math.MaxInt64)
			pgRequireChain(t, "max_total at the largest", pgChains(t, ctx, e, req, c), want, core.DefaultK, false)
		})
	}
}

func TestTopicPagination_LargestPage(t *testing.T) {
	t.Parallel()
	large := testkit.TopicReadLargeSize()
	for _, op := range pgOps {
		t.Run(string(op), func(t *testing.T) {
			// Keep these heavy starts sequential, each with only the population
			// this operation pages. In particular, get/list do not need the
			// thousand other owners' lexical schemas on every CLI open.
			caps := testkit.TopicReadLargeCaps()
			cfg := testkit.TopicsConfigOfCaps(caps)
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{TopicsConfig: &cfg, NoStart: true})
			sets, want := testkit.TopicReadPagePopulation(op, large)
			d.SeedTopics(t, caps, sets...)
			d.Start(t)
			tg := matrixTopicTarget(d)
			ctx := t.Context()
			c := d.Caller(testkit.RosterBotFresh)
			if op == testkit.TopicOpOwners {
				c = d.Admin()
			}
			req := pgFirst(op)
			req.K = testkit.TopicKArg(core.MaxK)
			first := tg.results(t, ctx, req, c)
			cli := first[testkit.StatusSurfaceCLI]
			if cli.Rejected() {
				t.Fatalf("k at the largest page is rejected: %q", cli.ErrorText)
			}
			if got := testkit.TopicPageItems(cli); !slices.Equal(got, want[:core.MaxK]) {
				t.Errorf("page 1 holds %d items, want the first %d in order", len(got), core.MaxK)
			}
			if hasMore, _ := cli.TopicPageMeta(); !hasMore || cli.NextCursor() == "" {
				t.Errorf("page 1 of %d items at k=%d: has_more %v, cursor %q; want has_more and a cursor", len(want), core.MaxK, hasMore, cli.NextCursor())
			}
			rest := tg.results(t, ctx, testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(cli.NextCursor())}, c)
			if got := testkit.TopicPageItems(rest[testkit.StatusSurfaceCLI]); !slices.Equal(got, want[core.MaxK:]) {
				t.Errorf("page 2 holds %v, want the remaining %d items", clip(got), len(want)-core.MaxK)
			}

			over := pgFirst(op)
			over.K = testkit.TopicKArg(core.MaxK + 1)
			pgKLimitRefusal(t, ctx, probeAnswerWait, func() (map[string]testkit.TopicResult, error) {
				return tg.run(t, ctx, over, c), nil
			})
		})
	}
}

// pgKLimitRefusal rereads the earlier database refusal under the shared bound,
// then requires the exact k-limit refusal and parity. The bare database reason
// does not identify why the probe was down; persistent unavailability fails.
func pgKLimitRefusal(t testing.TB, ctx context.Context, wait time.Duration, read func() (map[string]testkit.TopicResult, error)) {
	t.Helper()
	want := core.TopicKTooLargeError(core.MaxK + 1).Error()
	res, err := untilProbesAnswerWithin(t, ctx, wait, read, func(res map[string]testkit.TopicResult, err error) string {
		if err != nil || len(res) != len(pgSurfaces) {
			return ""
		}
		sign := ""
		for _, surface := range pgSurfaces {
			r := res[surface]
			text, rejected, tier1, err := testkit.TopicCanonical(r)
			if r.Surface != surface || err != nil || !rejected || tier1 || len(r.Output) != 0 {
				return ""
			}
			switch text {
			case core.ErrTopicDatabaseUnavailable.Error():
				sign = surface + ": " + text
			case want:
			default:
				return ""
			}
		}
		return sign
	})
	if err != nil {
		t.Fatalf("k-limit read: %v", err)
	}
	if len(res) != len(pgSurfaces) {
		t.Fatalf("%d surface(s) answered; want %d", len(res), len(pgSurfaces))
	}
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("k-limit parity: %v", err)
	}
	for _, surface := range pgSurfaces {
		r := res[surface]
		text, rejected, tier1, err := testkit.TopicCanonical(r)
		if r.Surface != surface || err != nil || !rejected || tier1 || text != want || len(r.Output) != 0 {
			t.Errorf("%s: result %+v, text %q, rejected %v, tier1 %v, err %v; want the refusal %q", surface, r, text, rejected, tier1, err, want)
		}
	}
}

// Script the same assertion path LargestPage uses without depending on host
// load. The existing assertion reporter captures expected negative controls.
func TestProbeDeadline_TopicKLimit(t *testing.T) {
	t.Parallel()
	want := core.TopicKTooLargeError(core.MaxK + 1).Error()
	down := core.ErrTopicDatabaseUnavailable.Error()
	pair := func(cli, mcp string) map[string]testkit.TopicResult {
		return map[string]testkit.TopicResult{
			testkit.StatusSurfaceCLI: {Surface: testkit.StatusSurfaceCLI, Op: testkit.TopicOpOwners, ExitCode: 1, ErrorText: testkit.CLIRefusalPrefix + cli},
			testkit.StatusSurfaceMCP: {Surface: testkit.StatusSurfaceMCP, Op: testkit.TopicOpOwners, IsError: true, ErrorText: mcp},
		}
	}
	transportErr := errors.New("Topic transport failed")
	operation, err := testkit.TopicOperationFor(testkit.TopicOpOwners)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		first       map[string]testkit.TopicResult
		mutate      func(map[string]testkit.TopicResult)
		readErr     error
		atDeadline  bool
		wantReads   int
		wantFailure bool
	}{
		{name: "exact refusal", first: pair(want, want), wantReads: 1},
		{name: "MCP database unavailable then recovery", first: pair(want, down), wantReads: 2},
		{name: "CLI database unavailable then recovery", first: pair(down, want), wantReads: 2},
		{name: "both unavailable then recovery", first: pair(down, down), wantReads: 2},
		{name: "persistent unavailable at deadline", first: pair(down, down), atDeadline: true, wantReads: 1, wantFailure: true},
		{name: "persistent divergence at deadline", first: pair(want, down), atDeadline: true, wantReads: 1, wantFailure: true},
		{name: "unrelated mismatch", first: pair(want, core.ErrTopicDatabaseUnavailable.Error()+": unexpected"), wantReads: 1, wantFailure: true},
		{name: "schema error beside unavailable", first: pair(down, operation.Tool+": invalid arguments: k"), wantReads: 1, wantFailure: true},
		{name: "wrong refusal beside unavailable", first: pair(down, core.TopicKTooLargeError(core.MaxK+2).Error()), wantReads: 1, wantFailure: true},
		{name: "transport error beside unavailable", first: pair(down, down), readErr: transportErr, wantReads: 1, wantFailure: true},
		{name: "missing surface", first: pair(down, down), mutate: func(r map[string]testkit.TopicResult) { delete(r, testkit.StatusSurfaceCLI) }, wantReads: 1, wantFailure: true},
		{name: "malformed CLI beside unavailable", first: pair(want, down), mutate: func(r map[string]testkit.TopicResult) {
			cli := r[testkit.StatusSurfaceCLI]
			cli.Output = []byte("unexpected stdout")
			r[testkit.StatusSurfaceCLI] = cli
		}, wantReads: 1, wantFailure: true},
		{name: "MCP success beside unavailable", first: pair(down, want), mutate: func(r map[string]testkit.TopicResult) {
			mcp := r[testkit.StatusSurfaceMCP]
			mcp.IsError = false
			r[testkit.StatusSurfaceMCP] = mcp
		}, wantReads: 1, wantFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.mutate != nil {
				tc.mutate(tc.first)
			}
			wait := probeAnswerWait
			if tc.atDeadline {
				wait = 0
			}
			reads := 0
			failures := captureProbeAssertions(t, func(tb testing.TB) {
				pgKLimitRefusal(tb, t.Context(), wait, func() (map[string]testkit.TopicResult, error) {
					reads++
					switch reads {
					case 1:
						return tc.first, tc.readErr
					case 2:
						return pair(want, want), nil
					default:
						t.Fatal("read beyond Topic refusal script")
						return nil, nil
					}
				})
			})
			if reads != tc.wantReads || (len(failures) != 0) != tc.wantFailure {
				t.Errorf("reads=%d, assertion failures=%v; want reads=%d, failure=%v", reads, failures, tc.wantReads, tc.wantFailure)
			}
		})
	}
}

func TestTopicPagination_BudgetEndsTheChain(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	e := pgStart(t, testkit.TopicsConfigDefaults(), n, n)
	k, budget := testkit.TopicReadBudget()
	for _, op := range pgOps {
		t.Run(string(op), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c := e.caller(op)
			req := pgFirst(op)
			req.K, req.MaxTotal = testkit.TopicKArg(k), testkit.TopicMaxTotalArg(budget)
			pages := pgChains(t, ctx, e, req, c)
			pgRequireChain(t, "budgeted", pages, e.want(op)[:budget], int(k), true)
			if want := int(budget/k) + 1; len(pages) != want {
				t.Errorf("%d pages, want %d", len(pages), want)
			}

			// A budget that covers the population is no budget: nothing
			// is left beyond it.
			req.MaxTotal = testkit.TopicMaxTotalArg(int64(len(e.want(op))))
			pgRequireChain(t, "budget equal to the population", pgChains(t, ctx, e, req, c), e.want(op), int(k), false)
		})
	}
}

// pgChainWhile reads op's chain on surface, page by page, calling between
// after each page but the last. It returns every page.
func pgChainWhile(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller, between func(page int)) []testkit.TopicResult {
	t.Helper()
	var pages []testkit.TopicResult
	for len(pages) < 64 {
		r := d.TopicOn(t, ctx, surface, req, c)
		if r.Rejected() {
			t.Fatalf("%s page %d rejected: %q", surface, len(pages)+1, r.ErrorText)
		}
		pages = append(pages, r)
		if r.NextCursor() == "" {
			return pages
		}
		between(len(pages))
		req = testkit.TopicRequest{Op: req.Op, Cursor: testkit.TopicCursorArg(r.NextCursor())}
	}
	t.Fatalf("%s: a chain of more than 64 pages", surface)
	return pages
}

// pgRequireStable requires got to hold every original item once, in order,
// no item twice, and nothing else but items of extras (which may appear).
func pgRequireStable(t *testing.T, label string, got, original, extras []string) {
	t.Helper()
	seen := map[string]bool{}
	for _, g := range got {
		if seen[g] {
			t.Errorf("%s: %q is delivered twice", label, g)
		}
		seen[g] = true
	}
	var kept []string
	for _, g := range got {
		if slices.Contains(original, g) {
			kept = append(kept, g)
		} else if !slices.Contains(extras, g) {
			t.Errorf("%s: %q was never in the population", label, g)
		}
	}
	if !slices.Equal(kept, original) {
		t.Errorf("%s: the items present throughout are not each delivered once in order: %d of %d", label, len(kept), len(original))
	}
}

func TestTopicPagination_AddedWhileChaining(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
			bot := e.bot
			add := func(key string, values ...string) {
				t.Helper()
				e.tg.on(t, ctx, surface, topicAddReq(key, values...), bot)
			}

			// Values added to the Topic after the first page: appended after
			// every value present, so the chain may or may not reach them.
			var added []string
			for _, v := range testkit.TopicReadValues(n + 3)[n:] {
				added = append(added, string(v))
			}
			pages := pgChainWhile(t, ctx, e.d, surface, pgFirst(testkit.TopicOpGet), bot, func(page int) {
				if page == 1 {
					add(testkit.TopicKeyPlaceholder, added...)
				}
			})
			pgRequireStable(t, "get while values are added", testkit.TopicChainItems(pages), e.want(testkit.TopicOpGet), added)

			// Topics added after the first page of a list: those sorting after
			// the cursor may be delivered, none twice.
			keys := testkit.TopicAddKeys(n + 2)
			after := []string{testkit.TopicListItem(keys[n], nil, 1), testkit.TopicListItem(keys[n+1], nil, 1)}
			// The placeholder Topic holds the original values now.
			stored := testkit.TopicListItem(testkit.TopicKeyPlaceholder, nil, int64(n+len(added)))
			original := append([]string{stored}, e.want(testkit.TopicOpList)[1:]...)
			listPages := pgChainWhile(t, ctx, e.d, surface, pgFirst(testkit.TopicOpList), bot, func(page int) {
				if page == 1 {
					add(keys[n], string(testkit.TopicReadValues(1)[0]))
					add(keys[n+1], string(testkit.TopicReadValues(1)[0]))
				}
			})
			pgRequireStable(t, "list while Topics are added", testkit.TopicChainItems(listPages), original, after)
		})
	}
}

func TestTopicPagination_CursorBinding(t *testing.T) {
	t.Parallel()
	n := 2
	e := pgStart(t, testkit.TopicsConfigDefaults(), n, n)
	other := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	otherSet := testkit.TopicOwnerSeed{Owner: testkit.TopicUsageBotTwo.Owner, Seeds: append(testkit.TopicReadTopicSeeds(n), testkit.TopicReadValueSeeds(testkit.TopicKeyPlaceholder, n)...)}
	e.d.Stop(t)
	e.d.SeedTopics(t, testkit.TopicsConfigDefaults(), otherSet)
	e.d.Start(t)
	e.tg = matrixTopicTarget(e.d)
	ctx := t.Context()

	one := testkit.TopicKArg(1)
	owner := testkit.TopicOwnerArg(e.botSet.Owner)
	page := func(req testkit.TopicRequest, c testkit.SurfaceCaller) string {
		t.Helper()
		req.K = one
		r := e.tg.results(t, ctx, req, c)[testkit.StatusSurfaceCLI]
		if r.Rejected() || r.NextCursor() == "" {
			t.Fatalf("test-setup: %s first page: rejected %v (%q), cursor %q", req.Op, r.Rejected(), r.ErrorText, r.NextCursor())
		}
		return r.NextCursor()
	}
	adminOf := func(op testkit.TopicOp) testkit.TopicRequest {
		req := pgFirst(op)
		if op != testkit.TopicOpOwners {
			req.Owner = owner
		}
		return req
	}
	cur := map[string]string{
		"bot get":      page(pgFirst(testkit.TopicOpGet), e.bot),
		"bot list":     page(pgFirst(testkit.TopicOpList), e.bot),
		"other get":    page(pgFirst(testkit.TopicOpGet), other),
		"other list":   page(pgFirst(testkit.TopicOpList), other),
		"admin get":    page(adminOf(testkit.TopicOpGet), e.admin),
		"admin list":   page(adminOf(testkit.TopicOpList), e.admin),
		"admin owners": page(adminOf(testkit.TopicOpOwners), e.admin),
	}
	invalid, adminOnly := core.ErrTopicCursorInvalid.Error(), core.ErrTopicAdminCallerRequired.Error()
	withCursor := func(op testkit.TopicOp, c string) testkit.TopicRequest {
		return testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(c)}
	}

	cases := []struct {
		name   string
		op     testkit.TopicOp
		cursor string
		caller testkit.SurfaceCaller
		want   string
	}{
		{"another bot presents a bot's get cursor", testkit.TopicOpGet, cur["bot get"], other, invalid},
		{"another bot presents a bot's list cursor", testkit.TopicOpList, cur["bot list"], other, invalid},
		{"the other way round, get", testkit.TopicOpGet, cur["other get"], e.bot, invalid},
		{"the other way round, list", testkit.TopicOpList, cur["other list"], e.bot, invalid},
		{"a bot presents an admin get cursor", testkit.TopicOpGet, cur["admin get"], e.bot, adminOnly},
		{"a bot presents an admin list cursor", testkit.TopicOpList, cur["admin list"], e.bot, adminOnly},
		{"a bot presents an admin owners cursor", testkit.TopicOpOwners, cur["admin owners"], e.bot, adminOnly},
		{"a bot presents a bot's cursor to owners", testkit.TopicOpOwners, cur["bot list"], e.bot, adminOnly},
		{"admin presents a bot's get cursor", testkit.TopicOpGet, cur["bot get"], e.admin, invalid},
		{"admin presents a bot's list cursor", testkit.TopicOpList, cur["bot list"], e.admin, invalid},
		{"admin presents a bot's cursor to owners", testkit.TopicOpOwners, cur["bot get"], e.admin, invalid},
		{"an empty cursor to get", testkit.TopicOpGet, "", e.bot, invalid},
		{"an empty cursor to list", testkit.TopicOpList, "", e.bot, invalid},
		{"an empty cursor to owners as admin", testkit.TopicOpOwners, "", e.admin, invalid},
		{"an empty cursor to get as admin", testkit.TopicOpGet, "", e.admin, invalid},
	}
	for _, tc := range cases {
		t.Run(strings.ReplaceAll(tc.name, " ", "_"), func(t *testing.T) {
			e.tg.refusal(t, ctx, withCursor(tc.op, tc.cursor), tc.caller, tc.want)
		})
	}

	// The matching presenter continues, on both surfaces: a bot its own
	// chains, and admin its chains with no owner named again.
	for name, tc := range map[string]struct {
		op testkit.TopicOp
		c  testkit.SurfaceCaller
	}{
		"bot get": {testkit.TopicOpGet, e.bot}, "bot list": {testkit.TopicOpList, e.bot},
		"admin get": {testkit.TopicOpGet, e.admin}, "admin list": {testkit.TopicOpList, e.admin},
		"admin owners": {testkit.TopicOpOwners, e.admin},
	} {
		res := e.tg.results(t, ctx, withCursor(tc.op, cur[name]), tc.c)
		if r := res[testkit.StatusSurfaceCLI]; r.Rejected() || len(testkit.TopicPageItems(r)) == 0 {
			t.Errorf("%s: its own cursor is refused or empty: %q", name, r.ErrorText)
		}
	}
}

// pgChainAcross reads req's chain page by page, each page on the next of
// surfaces in turn (so every cursor crosses surfaces), calling between after
// each page but the last with the page's number. It returns every page.
func pgChainAcross(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surfaces []string, req testkit.TopicRequest, c testkit.SurfaceCaller, between func(page int)) []testkit.TopicResult {
	t.Helper()
	var pages []testkit.TopicResult
	for len(pages) < 64 {
		r := d.TopicOn(t, ctx, surfaces[len(pages)%len(surfaces)], req, c)
		if r.Rejected() {
			t.Fatalf("page %d rejected: %q", len(pages)+1, r.ErrorText)
		}
		pages = append(pages, r)
		if r.NextCursor() == "" {
			return pages
		}
		between(len(pages))
		req = testkit.TopicRequest{Op: req.Op, Cursor: testkit.TopicCursorArg(r.NextCursor())}
	}
	t.Fatal("a chain of more than 64 pages")
	return pages
}

// pgOrders are the surface orders a crossing chain starts from.
var pgOrders = [][]string{
	{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP},
	{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI},
}

func TestTopicPagination_DeletedAndRemovedWhileChaining(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	for _, order := range pgOrders {
		t.Run(order[0]+" first", func(t *testing.T) {
			t.Parallel()
			// The writes between pages run on the surface the second page is
			// read on, so writes and reads cross surfaces too.
			other := order[1]
			t.Run("get chain whose Topic is deleted", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				var deleted bool
				var pages []testkit.TopicResult
				var req = pgFirst(testkit.TopicOpGet)
				for i := 0; i < 2; i++ {
					r := e.d.TopicOn(t, ctx, order[i%2], req, e.bot)
					if r.Rejected() {
						t.Fatalf("page %d rejected: %q", i+1, r.ErrorText)
					}
					if i == 0 {
						if r.Get == nil || !r.Get.Found || r.NextCursor() == "" {
							t.Fatalf("premise: page 1 %+v; want a found Topic with a cursor", r.Get)
						}
						del := e.tg.on(t, ctx, other, topicDeleteReq(testkit.TopicKeyPlaceholder), e.bot)
						if del.Rejected() || del.Delete == nil || del.Delete.State != core.TopicStateAbsent {
							t.Fatalf("delete: rejected %v (%q), result %+v; want state absent (fixture values %d)", del.Rejected(), del.ErrorText, del.Delete, n)
						}
						deleted = true
						req = testkit.TopicRequest{Op: testkit.TopicOpGet, Cursor: testkit.TopicCursorArg(r.NextCursor())}
					}
					pages = append(pages, r)
				}
				if !deleted {
					t.Fatal("premise: nothing deleted")
				}
				next := pages[1]
				if next.Get == nil || next.Get.Found || len(next.Get.Results) != 0 || next.Get.HasMore || next.NextCursor() != "" {
					t.Errorf("the page after the delete: %+v; want not found, no values and no cursor", next.Get)
				}
				// The same page on the other surface reads the same.
				again := e.d.TopicOn(t, ctx, order[0], req, e.bot)
				if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{order[1]: next, order[0]: again}); err != nil {
					t.Error(err)
				}
				// Created again under the same key it is a new Topic: the old
				// chain still finds nothing.
				e.tg.on(t, ctx, other, topicAddReq(testkit.TopicKeyPlaceholder, testkit.TopicAddValueFirst), e.bot)
				re := e.d.TopicOn(t, ctx, order[0], req, e.bot)
				if re.Rejected() || re.Get == nil || re.Get.Found || len(re.Get.Results) != 0 {
					t.Errorf("the old chain after the Topic is created again: rejected %v (%q), %+v; want not found", re.Rejected(), re.ErrorText, re.Get)
				}
			})

			t.Run("get chain with values removed", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				all := e.want(testkit.TopicOpGet)
				k := core.DefaultK
				// By position: gone before it is delivered, delivered then
				// removed, delivered then removed and added again, and removed
				// and added again before it is delivered.
				undelivered, delivered, readded, readdedEarly := all[k+5], all[2], all[3], all[k+9]
				run := func(surface string, req testkit.TopicRequest) {
					t.Helper()
					r := e.tg.on(t, ctx, surface, req, e.bot)
					if r.Rejected() {
						t.Fatalf("%s %s: %q", surface, req.Op, r.ErrorText)
					}
				}
				pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpGet), e.bot, func(page int) {
					if page != 1 {
						return
					}
					run(other, topicRemoveReq(testkit.TopicKeyPlaceholder, undelivered, delivered, readded, readdedEarly))
					run(order[0], topicAddReq(testkit.TopicKeyPlaceholder, readded, readdedEarly))
				})
				got := testkit.TopicChainItems(pages)
				count := map[string]int{}
				for _, g := range got {
					count[g]++
				}
				touched := []string{undelivered, delivered, readded, readdedEarly}
				var stable, present []string
				for _, v := range all {
					if !slices.Contains(touched, v) {
						stable = append(stable, v)
					}
				}
				for _, g := range got {
					if !slices.Contains(touched, g) {
						present = append(present, g)
					}
				}
				if !slices.Equal(present, stable) {
					t.Errorf("the values present throughout are not each delivered once, in order: %d delivered of %d", len(present), len(stable))
				}
				if count[undelivered] != 0 {
					t.Errorf("a value removed before it was delivered came %d times", count[undelivered])
				}
				if count[delivered] != 1 {
					t.Errorf("a value delivered then removed came %d times; want once", count[delivered])
				}
				if c := count[readded]; c < 1 || c > 2 {
					t.Errorf("a value delivered, removed and added again came %d times; want once or twice", c)
				}
				if c := count[readdedEarly]; c > 1 {
					t.Errorf("a value removed and added again before it was delivered came %d times; want at most once", c)
				}
			})

			t.Run("list chain with a Topic deleted and created again", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				keys := testkit.TopicAddKeys(n)
				k := core.DefaultK
				// A Topic after the first page, created again in another
				// casing (the same folded key, a new display key), and one
				// already delivered, created again as it was.
				later, earlier := keys[k+4], keys[2]
				laterUpper := strings.ToUpper(later)
				if laterUpper == later {
					t.Fatalf("premise: %q has no cased letter", later)
				}
				wantItems := e.want(testkit.TopicOpList)
				for i, it := range wantItems {
					if it == testkit.TopicListItem(later, nil, 1) {
						wantItems[i] = testkit.TopicListItem(laterUpper, nil, 1)
					}
				}
				run := func(surface string, req testkit.TopicRequest) {
					t.Helper()
					r := e.tg.on(t, ctx, surface, req, e.bot)
					if r.Rejected() {
						t.Fatalf("%s %s: %q", surface, req.Op, r.ErrorText)
					}
				}
				one := string(testkit.TopicReadValues(1)[0])
				pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpList), e.bot, func(page int) {
					if page != 1 {
						return
					}
					run(other, topicDeleteReq(later))
					run(order[0], topicAddReq(laterUpper, one))
					run(other, topicDeleteReq(earlier))
					run(order[0], topicAddReq(earlier, one))
				})
				if got := testkit.TopicChainItems(pages); !slices.Equal(got, wantItems) {
					t.Errorf("list chain: %d items; want %d, the re-created Topic once in its place and no Topic twice\n got %q\nwant %q", len(got), len(wantItems), clip(got), clip(wantItems))
				}
			})
		})
	}
}

// Search chains (the exactly-once and follows-its-Topic rules for recall
// topic search / recall_topic_search), over a population of testkit's
// over-budget seed: the
// bot's two Topics each hold testkit.TopicSearchOverBudgetCount values that
// match one word and tie on score, so every chain's order and content is
// known from one single-page reference read of the whole result.
//
//   - TestTopicPagination_SearchPageSizes: the first page holds
//     DefaultK rows; k at MaxK is accepted and one above is refused.
//   - TestTopicPagination_SearchDefaultBudget: a default chain, across
//     Topics and within one, stops at DefaultMaxTotal rows with
//     more_beyond_budget and no cursor; the CLI table says the budget ended it.
//   - TestTopicPagination_SearchBudgetEndsTheChain: --k and --max-total
//     give the pages MCP's k and max_total give, no cursor on the final page.
//   - TestTopicPagination_SearchAlternatingSurfaces: a chain over unchanged
//     data, one page per surface in turn, delivers each match once in order.
//   - TestTopicPagination_SearchChainFollowsItsTopic: a within-Topic chain
//     whose Topic is deleted gets not found on its next page.
//   - TestTopicPagination_SearchCursorExclusivity: every fresh parameter
//     supplied beside a cursor is named in the refusal; --json, --state-dir
//     and the caller flags never are.

// psBudgetTrailer is the CLI table's line when the delivery budget ended a
// chain with matches remaining.
const psBudgetTrailer = "--- delivery budget (max-total) reached"

// psStart starts a static deployment whose bot holds two Topics of over-budget
// matches (testkit.TopicSearchWordE) and returns it as a pgEnv.
func psStart(t *testing.T) *pgEnv {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	seeds := append(testkit.TopicSearchOverBudgetSeeds(testkit.TopicSearchKeyHarbor), testkit.TopicSearchOverBudgetSeeds(testkit.TopicSearchKeyMeadow)...)
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: seeds})
	d.Start(t)
	return &pgEnv{d: d, tg: matrixTopicTarget(d), bot: d.Caller(testkit.RosterBotFresh), admin: d.Admin()}
}

// psFirst is the first-page request of the matches' search, across Topics
// when key is empty and within the Topic of key otherwise.
func psFirst(key string) testkit.TopicRequest {
	req := tsLexical(testkit.TopicSearchWordE)
	if key != "" {
		req = tsIn(req, key)
	}
	return req
}

// psReference is every match of the search of key, in order, from one page
// with the largest page size and no budget, and requires its size to be the
// population's.
func psReference(t *testing.T, ctx context.Context, e *pgEnv, key string) []string {
	t.Helper()
	req := psFirst(key)
	req.K, req.MaxTotal = testkit.TopicKArg(core.MaxK), testkit.TopicMaxTotalArg(math.MaxInt64)
	r := tsSearch(t, ctx, e.tg, req, e.bot)
	want := testkit.TopicSearchOverBudgetCount
	if key == "" {
		want *= 2
	}
	if items := testkit.TopicPageItems(r); len(items) != want || r.Search.HasMore || r.Search.MoreBeyondBudget {
		t.Fatalf("test-setup: the reference read holds %d rows (has_more %v, more_beyond_budget %v); want all %d", len(items), r.Search.HasMore, r.Search.MoreBeyondBudget, want)
	}
	return testkit.TopicPageItems(r)
}

// psScopes are the two shapes of search: across every Topic and within one.
var psScopes = []struct{ name, key string }{
	{"across Topics", ""},
	{"within one Topic", testkit.TopicSearchKeyHarbor},
}

func TestTopicPagination_SearchPageSizes(t *testing.T) {
	t.Parallel()
	e := psStart(t)
	for _, sc := range psScopes {
		t.Run(strings.ReplaceAll(sc.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			want := psReference(t, ctx, e, sc.key)

			first := tsSearch(t, ctx, e.tg, psFirst(sc.key), e.bot)
			if got := testkit.TopicPageItems(first); !slices.Equal(got, want[:core.DefaultK]) || !first.Search.HasMore || first.NextCursor() == "" {
				t.Errorf("the default page holds %d rows (has_more %v, cursor %q); want the first %d in order with has_more and a cursor", len(got), first.Search.HasMore, first.NextCursor(), core.DefaultK)
			}

			// The largest page is accepted; the default budget cuts it short.
			large := psFirst(sc.key)
			large.K = testkit.TopicKArg(core.MaxK)
			r := tsSearch(t, ctx, e.tg, large, e.bot)
			if got := testkit.TopicPageItems(r); !slices.Equal(got, want[:core.DefaultMaxTotal]) || !r.Search.MoreBeyondBudget || r.NextCursor() != "" {
				t.Errorf("k at the largest page: %d rows (more_beyond_budget %v, cursor %q); want the first %d and the budget's end", len(got), r.Search.MoreBeyondBudget, r.NextCursor(), core.DefaultMaxTotal)
			}

			over := psFirst(sc.key)
			over.K = testkit.TopicKArg(core.MaxK + 1)
			e.tg.refusal(t, ctx, over, e.bot, core.TopicKTooLargeError(core.MaxK+1).Error())
		})
	}
}

func TestTopicPagination_SearchDefaultBudget(t *testing.T) {
	t.Parallel()
	e := psStart(t)
	for _, sc := range psScopes {
		t.Run(strings.ReplaceAll(sc.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			want := psReference(t, ctx, e, sc.key)
			pages := pgChains(t, ctx, e, psFirst(sc.key), e.bot)
			pgRequireChain(t, "default budget", pages, want[:core.DefaultMaxTotal], core.DefaultK, true)

			// The CLI says so: a page that reaches the budget with matches
			// left prints the budget trailer, not "no more results".
			req := psFirst(sc.key)
			req.K = testkit.TopicKArg(core.DefaultMaxTotal)
			out, err := testkit.RunCLITopicTable(ctx, e.d.CLI, req, e.bot)
			if err != nil || out.ExitCode != 0 {
				t.Fatalf("table: exit %d, err %v, stderr %q", out.ExitCode, err, out.Stderr)
			}
			if lines := strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n"); !strings.HasPrefix(lines[len(lines)-1], psBudgetTrailer) {
				t.Errorf("the table's last line is %q; want the budget trailer %q", lines[len(lines)-1], psBudgetTrailer)
			}

			// A budget that covers every match is no budget.
			req.K, req.MaxTotal = testkit.TopicKArg(core.MaxK), testkit.TopicMaxTotalArg(int64(len(want)))
			all := tsSearch(t, ctx, e.tg, req, e.bot)
			if got := testkit.TopicPageItems(all); !slices.Equal(got, want) || all.Search.MoreBeyondBudget {
				t.Errorf("max_total covering every match: %d rows, more_beyond_budget %v; want all %d and none beyond", len(got), all.Search.MoreBeyondBudget, len(want))
			}
		})
	}
}

func TestTopicPagination_SearchBudgetEndsTheChain(t *testing.T) {
	t.Parallel()
	e := psStart(t)
	k, budget := testkit.TopicReadBudget()
	for _, sc := range psScopes {
		t.Run(strings.ReplaceAll(sc.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			want := psReference(t, ctx, e, sc.key)
			req := psFirst(sc.key)
			req.K, req.MaxTotal = testkit.TopicKArg(k), testkit.TopicMaxTotalArg(budget)
			pages := pgChains(t, ctx, e, req, e.bot)
			pgRequireChain(t, "budgeted", pages, want[:budget], int(k), true)
			if wantPages := int(budget/k) + 1; len(pages) != wantPages {
				t.Errorf("%d pages, want %d", len(pages), wantPages)
			}
		})
	}
}

func TestTopicPagination_SearchAlternatingSurfaces(t *testing.T) {
	t.Parallel()
	e := psStart(t)
	for _, sc := range psScopes {
		for _, order := range pgOrders {
			t.Run(strings.ReplaceAll(sc.name, " ", "_")+"_"+order[0]+"_first", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				want := psReference(t, ctx, e, sc.key)
				req := psFirst(sc.key)
				req.K, req.MaxTotal = testkit.TopicKArg(core.DefaultK), testkit.TopicMaxTotalArg(int64(len(want)))
				native := e.d.TopicPages(t, ctx, req, e.bot, 0, order[0])
				mixed := e.d.TopicPages(t, ctx, req, e.bot, 0, order...)
				pgRequireChain(t, "alternating", mixed, want, core.DefaultK, false)
				if len(native) != len(mixed) {
					t.Fatalf("%d native pages and %d alternating", len(native), len(mixed))
				}
				for i := range native {
					pages := map[string]testkit.TopicResult{"aaa_native": native[i], "bbb_mixed": mixed[i]}
					if err := testkit.CheckTopicEquivalence(pages); err != nil {
						t.Errorf("page %d resumed on the other surface: %v", i+1, err)
					}
				}
			})
		}
	}
}

func TestTopicPagination_SearchChainFollowsItsTopic(t *testing.T) {
	t.Parallel()
	for _, order := range pgOrders {
		t.Run(order[0]+"_first", func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			e := psStart(t)
			key := testkit.TopicSearchKeyHarbor
			req := psFirst(key)
			req.K = testkit.TopicKArg(core.DefaultK)
			p1 := e.d.TopicOn(t, ctx, order[0], req, e.bot)
			if p1.Rejected() || p1.Search == nil || p1.Search.Found == nil || !*p1.Search.Found || p1.NextCursor() == "" {
				t.Fatalf("premise: page 1 rejected %v (%q), %+v; want a found Topic with a cursor", p1.Rejected(), p1.ErrorText, p1.Search)
			}
			del := e.tg.on(t, ctx, order[1], topicDeleteReq(key), e.bot)
			if del.Rejected() || del.Delete == nil || del.Delete.State != core.TopicStateAbsent {
				t.Fatalf("delete: rejected %v (%q), %+v; want state absent", del.Rejected(), del.ErrorText, del.Delete)
			}
			next := testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(p1.NextCursor())}
			res := e.tg.results(t, ctx, next, e.bot)
			for surface, r := range res {
				if r.Rejected() || r.Search == nil || r.Search.Found == nil || *r.Search.Found || len(r.Search.Results) != 0 || r.Search.HasMore || r.NextCursor() != "" {
					t.Errorf("%s: the page after the delete: rejected %v (%q), %+v; want not found, no rows and no cursor", surface, r.Rejected(), r.ErrorText, r.Search)
				}
			}
			// Created again under the same key it is a new Topic: the old
			// chain still finds nothing.
			e.tg.on(t, ctx, order[0], topicAddReq(key, testkit.TopicAddValueFirst), e.bot)
			for surface, r := range e.tg.results(t, ctx, next, e.bot) {
				if r.Rejected() || r.Search == nil || r.Search.Found == nil || *r.Search.Found || len(r.Search.Results) != 0 {
					t.Errorf("%s: the old chain after the Topic is created again: rejected %v (%q), %+v; want not found", surface, r.Rejected(), r.ErrorText, r.Search)
				}
			}
		})
	}
}

func TestTopicPagination_SearchCursorExclusivity(t *testing.T) {
	t.Parallel()
	e := psStart(t)
	ctx := t.Context()
	owner := testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
	type fresh struct {
		name string
		set  func(*testkit.TopicRequest)
	}
	freshs := []fresh{
		{"text", func(r *testkit.TopicRequest) { r.Text = testkit.TopicTextArg(testkit.TopicSearchWordE) }},
		{"key", func(r *testkit.TopicRequest) { r.Key = testkit.TopicKeyArg(testkit.TopicSearchKeyHarbor) }},
		{"mode", func(r *testkit.TopicRequest) { r.Mode = testkit.TopicModeArg(core.TopicSearchModeLexical) }},
		{"k", func(r *testkit.TopicRequest) { r.K = testkit.TopicKArg(1) }},
		{"max_total", func(r *testkit.TopicRequest) { r.MaxTotal = testkit.TopicMaxTotalArg(core.DefaultMaxTotal) }},
		{"owner", func(r *testkit.TopicRequest) { r.Owner = owner }},
		{"intent", func(r *testkit.TopicRequest) { r.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, "")) }},
	}
	cursorOf := func(first testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicRequest {
		first.K = testkit.TopicKArg(1)
		r := e.tg.results(t, ctx, first, c)[testkit.StatusSurfaceCLI]
		if r.Rejected() || r.NextCursor() == "" {
			t.Fatalf("test-setup: first page at k=1: rejected %v (%q), cursor %q", r.Rejected(), r.ErrorText, r.NextCursor())
		}
		return testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(r.NextCursor())}
	}
	adminFirst := psFirst("")
	adminFirst.Owner = owner
	cursors := map[string]testkit.TopicRequest{
		"bot":   cursorOf(psFirst(""), e.bot),
		"admin": cursorOf(adminFirst, e.admin),
	}
	// A bot may not name an owner; so owner is tried as admin, as are all
	// the parameters together.
	for _, f := range freshs {
		who, c := "bot", e.bot
		if f.name == "owner" {
			who, c = "admin", e.admin
		}
		t.Run(f.name, func(t *testing.T) {
			ctx := t.Context()
			req := cursors[who]
			f.set(&req)
			e.tg.refusal(t, ctx, req, c, core.TopicCursorExclusiveError([]string{f.name}).Error())
		})
	}
	t.Run("every parameter at once", func(t *testing.T) {
		ctx := t.Context()
		req := cursors["admin"]
		var names []string
		for _, f := range freshs {
			f.set(&req)
			names = append(names, f.name)
		}
		e.tg.refusal(t, ctx, req, e.admin, core.TopicCursorExclusiveError(names).Error())
	})
	t.Run("a cursor alone continues", func(t *testing.T) {
		ctx := t.Context()
		for who, c := range map[string]testkit.SurfaceCaller{"bot": e.bot, "admin": e.admin} {
			if r := tsSearch(t, ctx, e.tg, cursors[who], c); len(r.Search.Results) == 0 {
				t.Errorf("%s: the cursor alone gave an empty page", who)
			}
		}
	})
}

// Alias changes between pages, with
// the cursors crossing surfaces on every page and the writes running on the
// surface the next page is read on:
//
//   - TestTopicPagination_AliasChangesWhileChaining: a get chain started
//     through an alias continues on its Topic after that alias is removed
//     mid-chain, and after the alias is then added to another Topic;
//     aliases added to and removed from a Topic mid-chain never make a get
//     chain skip or repeat a value, or a list chain a Topic present for the
//     whole chain.
//   - TestTopicPagination_ListChainWhoseTopicChangesDisplayKey: the
//     Topics whose display key is stable are each delivered once, in order,
//     and the one whose display key changes is asserted only as "may be
//     skipped or repeated".

// pgSeedValue is the one value of the i-th seeded Topic of testkit.TopicAddKeys.
func pgSeedValue(i int) string {
	return string(testkit.TopicAddValueOfSize(i, testkit.TopicStoreValueMinSize))
}

// pgAlias runs an alias add or remove of items on key on surface and requires
// every supplied position to report the expected state word.
func pgAlias(t *testing.T, ctx context.Context, e *pgEnv, surface string, op testkit.TopicOp, key string, word string, items ...string) {
	t.Helper()
	amWant(t, string(op)+" of "+key+" on "+surface, e.tg.on(t, ctx, surface, testkit.TopicAliasReq(op, key, items...), e.bot), testkit.TopicOutcomes(word, len(items))...)
}

// pgDisplayKeys returns the display keys of every row of the list pages, in
// order.
func pgDisplayKeys(pages []testkit.TopicResult) []string {
	var out []string
	for _, p := range pages {
		if p.List != nil {
			for _, r := range p.List.Results {
				out = append(out, r.DisplayKey)
			}
		}
	}
	return out
}

func TestTopicPagination_AliasChangesWhileChaining(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	added, removed := core.TopicOutcomeSet, core.TopicOutcomeNotSet
	for _, order := range pgOrders {
		t.Run(order[0]+" first", func(t *testing.T) {
			t.Parallel()
			other := order[1]
			t.Run("get chain started through an alias that is removed", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				alias := topicAddKey(t)
				pgAlias(t, ctx, e, order[0], add, testkit.TopicKeyPlaceholder, added, alias)
				// Another Topic of the population takes the alias after the
				// Topic loses it.
				taker := testkit.TopicAddKeys(n)[0]
				req := pgFirst(testkit.TopicOpGet)
				req.Key = testkit.TopicKeyArg(alias)
				pages := pgChainAcross(t, ctx, e.d, order, req, e.bot, func(page int) {
					switch page {
					case 1:
						pgAlias(t, ctx, e, other, remove, testkit.TopicKeyPlaceholder, removed, alias)
					case 2:
						pgAlias(t, ctx, e, order[0], add, taker, added, alias)
					}
				})
				if len(pages) < 3 {
					t.Fatalf("premise: the chain has %d pages; want at least three", len(pages))
				}
				// Every page is the Topic the chain started on, and the values
				// are delivered once each, in order.
				for i, p := range pages {
					if p.Get == nil || !p.Get.Found || p.Get.DisplayKey != testkit.TopicKeyPlaceholder {
						t.Errorf("page %d: %+v; want the Topic the chain started on", i+1, p.Get)
					}
				}
				pgRequireStable(t, "get chain while its alias is removed and given away", testkit.TopicChainItems(pages), e.want(testkit.TopicOpGet), nil)
				// The alias now names the other Topic.
				amWantGet(t, ctx, e.d, "after the chain", alias, taker, []string{alias}, []string{pgSeedValue(0)})
			})

			t.Run("get chain while aliases are added and removed", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				kept, gone := topicAddKey(t), topicAddKey(t)
				pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpGet), e.bot, func(page int) {
					switch page {
					case 1:
						pgAlias(t, ctx, e, other, add, testkit.TopicKeyPlaceholder, added, kept, gone)
					case 2:
						pgAlias(t, ctx, e, other, remove, testkit.TopicKeyPlaceholder, removed, gone)
					}
				})
				pgRequireStable(t, "get chain while aliases change", testkit.TopicChainItems(pages), e.want(testkit.TopicOpGet), nil)
				for i, p := range pages {
					if p.Get == nil || !p.Get.Found {
						t.Errorf("page %d: %+v; want found", i+1, p.Get)
					}
				}
				// A get is one page: the Topic's first values.
				amWantGet(t, ctx, e.d, "after the chain", kept, testkit.TopicKeyPlaceholder, []string{kept}, e.want(testkit.TopicOpGet)[:core.DefaultK])
			})

			t.Run("list chain while aliases are added and removed", func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
				keys := testkit.TopicAddKeys(n)
				// A Topic already delivered and one still to come get and lose
				// non-display aliases between the pages.
				earlier, later := keys[2], keys[core.DefaultK+4]
				first, second, third := topicAddKey(t), topicAddKey(t), topicAddKey(t)
				pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpList), e.bot, func(page int) {
					switch page {
					case 1:
						pgAlias(t, ctx, e, other, add, earlier, added, first)
						pgAlias(t, ctx, e, order[0], add, later, added, second, third)
					case 2:
						pgAlias(t, ctx, e, other, remove, later, removed, second)
						pgAlias(t, ctx, e, order[0], remove, earlier, removed, first)
					}
				})
				want := []string{testkit.TopicKeyPlaceholder}
				want = append(want, keys...)
				if got := pgDisplayKeys(pages); !slices.Equal(got, want) {
					t.Errorf("list chain while aliases change: %d Topics; want the %d present throughout, each once and in order\n got %q\nwant %q", len(got), len(want), clip(got), clip(want))
				}
			})
		})
	}
}

func TestTopicPagination_ListChainWhoseTopicChangesDisplayKey(t *testing.T) {
	t.Parallel()
	n := testkit.TopicReadChainSize()
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	for _, order := range pgOrders {
		t.Run(order[0]+" first", func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			other := order[1]
			e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
			keys := testkit.TopicAddKeys(n)
			// Topics after the first page and one before it each get an alias
			// first, then lose their display key between the pages: the alias
			// becomes the display key and the Topic changes its place.
			changingAt := []int{core.DefaultK + 4, 2}
			var changing []string
			for _, i := range changingAt {
				changing = append(changing, keys[i])
			}
			promoted := map[string]string{}
			for _, k := range changing {
				a := topicAddKey(t)
				promoted[k] = a
				pgAlias(t, ctx, e, order[0], add, k, core.TopicOutcomeSet, a)
			}
			pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpList), e.bot, func(page int) {
				if page != 1 {
					return
				}
				for _, k := range changing {
					pgAlias(t, ctx, e, other, remove, k, core.TopicOutcomeNotSet, k)
				}
			})
			got := pgDisplayKeys(pages)
			// Every Topic whose display key is stable is delivered once, in order.
			var stable, present []string
			stable = append(stable, testkit.TopicKeyPlaceholder)
			for _, k := range keys {
				if !slices.Contains(changing, k) {
					stable = append(stable, k)
				}
			}
			for _, g := range got {
				if slices.Contains(stable, g) {
					present = append(present, g)
				}
			}
			if !slices.Equal(present, stable) {
				t.Errorf("the Topics with a stable display key are not each delivered once, in order: %d delivered of %d", len(present), len(stable))
			}
			// A Topic that changes its display key may be skipped or repeated,
			// and nothing else may appear.
			for _, k := range changing {
				seen := 0
				for _, g := range got {
					if g == k || g == promoted[k] {
						seen++
					}
				}
				if seen > 2 {
					t.Errorf("the Topic %q that changed its display key came %d times; want at most twice", k, seen)
				}
			}
			for _, g := range got {
				known := slices.Contains(stable, g)
				for _, k := range changing {
					known = known || g == k || g == promoted[k]
				}
				if !known {
					t.Errorf("%q was never in the population", g)
				}
			}
			// The Topics read back by their new display keys.
			for i, k := range changing {
				amWantGet(t, ctx, e.d, "after the display key change", promoted[k], promoted[k], nil, []string{pgSeedValue(changingAt[i])})
			}
		})
	}
}

func TestTopicPagination_ChainsAcrossMerges(t *testing.T) {
	t.Parallel()
	for _, order := range pgOrders {
		for _, receives := range []bool{false, true} {
			t.Run(order[0]+"/receives-"+strconv.FormatBool(receives), func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				n := testkit.TopicReadChainSize()
				large := testkit.TopicKeyPlaceholder
				small := testkit.TopicAddKeys(n)[0]
				// A get follows one Topic, so only its values and the merge
				// mate belong in this fixture. List cases keep their population.
				d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
				seeds := append(testkit.TopicReadValueSeeds(large, n), testkit.TopicReadTopicSeeds(testkit.TopicReadSmallSize())...)
				d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: seeds})
				d.Start(t)
				bot := kvBot(d)
				req := pgFirst(testkit.TopicOpGet)
				original := testkit.TopicItemStrings(testkit.TopicReadValues(n))
				pages := pgChainAcross(t, ctx, d, order, req, bot, func(page int) {
					if page == 1 {
						into, from := small, large
						if receives {
							into, from = large, small
						}
						r := amMergeOn(t, d, order[1], into, from)
						if r.Rejected() || r.Merge == nil || r.Merge.Outcome != core.TopicOutcomeMerged {
							t.Fatal("mid-chain merge failed")
						}
					}
				})
				if receives {
					pgRequireStable(t, "survivor chain", testkit.TopicChainItems(pages), original, []string{pgSeedValue(0)})
				} else {
					if len(pages) != 2 || pages[1].Get == nil || pages[1].Get.Found {
						t.Fatal("merged-away get chain must end not found on next page")
					}
				}
			})
		}
		t.Run(order[0]+"/survivor across physical cleanup", func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			hold := testkit.TopicCleanupHoldFile(t)
			t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
			// The source exceeds the physical row budget. The destination's
			// original values span cleanup, including values not yet delivered
			// when the second page releases the hold.
			moved, collapsed := testkit.TopicMergeDeferredCount, testkit.TopicReadChainSize()
			d, into, from, _ := bulkMergeSeeded(t, moved, collapsed, testkit.TopicCleanupHoldEnv(hold))
			keys := testkit.TopicStoreKeys
			req := testkit.TopicRequest{Op: testkit.TopicOpGet, Key: testkit.TopicKeyArg(keys[0].Written)}
			cleanupCompleted := false
			pages := pgChainAcross(t, ctx, d, order, req, kvBot(d), func(page int) {
				switch page {
				case 1:
					r := amMergeOn(t, d, order[1], keys[0].Written, keys[1].Written)
					requireCanonical(t, "mid-chain deferred merge", r, core.TopicMergeResult{
						Outcome: core.TopicOutcomeMerged})
				case 2:
					// This chain has now read before publish and while the
					// committed move is outstanding. Its next cursor must also
					// survive the physical relocation of the source's rows.
					if kind, outstanding := testkit.TopicCleanupOutstandingForOwner(t, d.StateDir, testkit.RosterBotFresh.Poster); !outstanding || kind != store.TopicCleanupMoves {
						t.Fatalf("before releasing cleanup: kind %q, outstanding %v; want an outstanding physical move", kind, outstanding)
					}
					testkit.ReleaseTopicCleanupHold(t, hold)
					testkit.WaitTopicCleanupDoneForOwner(t, d.StateDir, testkit.RosterBotFresh.Poster)
					cleanupCompleted = true
				}
			})
			if !cleanupCompleted {
				t.Fatal("survivor chain ended before cleanup could run between its pages")
			}
			pgRequireStable(t, "survivor chain across physical cleanup", testkit.TopicChainItems(pages), testkit.TopicItemStrings(into), testkit.TopicItemStrings(from))
		})
	}
	for _, order := range pgOrders {
		t.Run(order[0]+"/list", func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			n := testkit.TopicReadChainSize()
			e := pgStart(t, testkit.TopicsConfigDefaults(), n, 0)
			keys := testkit.TopicAddKeys(n)
			into, from := keys[0], keys[len(keys)-1]
			pages := pgChainAcross(t, ctx, e.d, order, pgFirst(testkit.TopicOpList), e.bot, func(page int) {
				if page == 1 {
					r := amMergeOn(t, e.d, order[1], into, from)
					if r.Rejected() {
						t.Fatal("merge failed")
					}
				}
			})
			counts := map[string]int{}
			for _, k := range pgDisplayKeys(pages) {
				counts[k]++
			}
			for _, k := range append([]string{testkit.TopicKeyPlaceholder}, keys...) {
				if k != into && k != from && counts[k] != 1 {
					t.Errorf("unaffected Topic delivered %d times", counts[k])
				}
				delete(counts, k)
			}
			if len(counts) != 0 {
				t.Error("chain returned an unknown Topic")
			}
		})
	}
}

func TestTopicPagination_MergedAwaySearchChainEndsNotFound(t *testing.T) {
	t.Parallel()
	for _, order := range pgOrders {
		t.Run(order[0], func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			e := psStart(t)
			key := testkit.TopicSearchKeyHarbor
			into := topicAddKey(t)
			kvAddOn(t, ctx, e.d, testkit.StatusSurfaceCLI, topicAddReq(into, testkit.TopicAddValueFirst))
			req := psFirst(key)
			req.K = testkit.TopicKArg(core.DefaultK)
			first := e.d.TopicOn(t, ctx, order[0], req, e.bot)
			if first.Rejected() || first.NextCursor() == "" {
				t.Fatal("search fixture needs a second page")
			}
			r := amMergeOn(t, e.d, order[1], into, key)
			if r.Rejected() {
				t.Fatal("merge failed")
			}
			next := e.d.TopicOn(t, ctx, order[1], testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(first.NextCursor())}, e.bot)
			if next.Rejected() || next.Search == nil || next.Search.Found == nil || *next.Search.Found || next.NextCursor() != "" {
				t.Fatal("merged-away search chain did not end not found")
			}
		})
	}
}
