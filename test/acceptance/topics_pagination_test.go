package acceptance

// The Topic read pagination contract over the real binaries (Topics SRD
// SR-9.1, SR-9.4, SR-9.5, SR-14.2; PC-1, PC-2, PC-3, PC-6, PC-8, PC-9 and
// AD-4's owners chain): `recall topic get`, `list` and `owners` as one-shot
// CLI children and recall_topic_get, recall_topic_list and recall_topic_owners
// over a real `recall serve`, every page compared across the surfaces with
// testkit.CheckTopicEquivalence and then with the items worked out from the
// seeds. Populations are written through core add as admin before serve
// starts (MatrixDeployment.SeedTopics) from testkit's read fixture, whose
// sizes derive from DefaultK and MaxK.
//
//   - TestTopicPagination_DefaultChains (PC-1, PC-2): the default page holds
//     DefaultK items, the whole chain of each read delivers the population
//     once, in order, with has_more and a cursor on every page but the last,
//     and a max_total at the largest signed 64-bit value changes nothing.
//   - TestTopicPagination_LargestPage (PC-1): k at MaxK returns that many
//     items and a cursor to the rest; one above is refused identically on
//     both surfaces.
//   - TestTopicPagination_BudgetEndsTheChain (PC-3): --k, --max-total and
//     --cursor give the pages MCP's k, max_total and cursor give, and a
//     smaller budget ends on more_beyond_budget with no cursor.
//   - TestTopicPagination_AddedWhileChaining (PC-6): values added to a Topic,
//     and Topics added, between pages of a chain: everything present
//     throughout is delivered exactly once, in order, and nothing is
//     delivered twice.
//   - TestTopicPagination_DeletedAndRemovedWhileChaining (PC-5, PC-6; Epic
//     6c): the removals of the above, with the cursors crossing surfaces on
//     every page. A get chain whose Topic is deleted reports not found on its
//     next page; values removed between pages are not delivered after, while
//     the values present throughout are delivered once each, in order, and a
//     value removed and added again may come again; a list chain keeps its
//     place across a Topic deleted and created again under the same folded
//     display key and never repeats it.
//   - TestTopicPagination_CursorBinding (PC-8, PC-9): a cursor serves only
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
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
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
			ctx := topicStepCtx(t)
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
	e := pgStart(t, testkit.TopicReadLargeCaps(), large, large)
	for _, op := range pgOps {
		t.Run(string(op), func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			c := e.caller(op)
			want := e.want(op)
			req := pgFirst(op)
			req.K = testkit.TopicKArg(core.MaxK)
			first := e.tg.results(t, ctx, req, c)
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
			rest := e.tg.results(t, ctx, testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(cli.NextCursor())}, c)
			if got := testkit.TopicPageItems(rest[testkit.StatusSurfaceCLI]); !slices.Equal(got, want[core.MaxK:]) {
				t.Errorf("page 2 holds %v, want the remaining %d items", clip(got), len(want)-core.MaxK)
			}

			over := pgFirst(op)
			over.K = testkit.TopicKArg(core.MaxK + 1)
			e.tg.refusal(t, ctx, over, c, core.TopicKTooLargeError(core.MaxK+1).Error())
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
			ctx := topicStepCtx(t)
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
			ctx := topicStepCtx(t)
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
	ctx := topicStepCtx(t) // after the setup and the restart: the deadline covers only the calls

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
				ctx := topicStepCtx(t)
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
						if del.Rejected() || del.Delete == nil || !del.Delete.Found || del.Delete.ValuesRemoved != int64(n) {
							t.Fatalf("delete: rejected %v (%q), result %+v; want found with %d values removed", del.Rejected(), del.ErrorText, del.Delete, n)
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
				ctx := topicStepCtx(t)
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
				ctx := topicStepCtx(t)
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
