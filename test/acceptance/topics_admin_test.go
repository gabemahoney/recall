package acceptance

// Admin Topic writes and reads over the real binaries (Topics SRD SR-1.4
// part, AD-2 add, AD-5; Epic 6b; SR-1.5, SR-9.4, AD-1, AD-3, AD-4, AD-6 for
// the reads): `recall topic add`, `get`, `list` and `owners` as one-shot CLI
// children and the recall_topic_ tools over a real `recall serve`, the admin
// secret generated at run time and declared only through testkit.CallerEnv
// (MatrixDeployment.Admin). Later Epics add the admin rows of remove, delete,
// alias and merge here.
//
//   - TestTopicAdmin_AddActsOnTheTargetOnly (AD-2): an admin add with `owner`
//     naming bot A creates and appends in bot A's Topics alone (bot B's, which
//     hold the same key, are unchanged), counts against bot A's usage as
//     bot A reads it, is refused at bot A's lowered Topic cap while bot B can
//     still add, and gives exactly the result bot A's own identical call gives
//     on a twin deployment, a refusal included.
//   - TestTopicAdmin_AddToUnknownTarget (AD-5, SR-1.4): an admin add naming a
//     well-formed owner nothing has written under creates the Topic under that
//     identity; admin's usage read with the same `owner` shows it, a second
//     add finds it, and bot A's figures are unchanged.
//
//   - TestTopicAdmin_Reads (AD-1, AD-3, AD-4, AD-5, AD-6): over a seeded
//     deployment, admin's get and list with `owner` give exactly the result
//     the target's own identical call gives (its items, flags and cursor presence) and none
//     of another bot's; owners lists exactly the owners holding a Topic,
//     bytewise sorted, each row equal to that bot's usage, an owner with
//     nothing absent; a fresh get or list naming no owner or a malformed one
//     is refused; a chain continues from its cursor alone and is refused with
//     `owner` beside it; owners refuses `owner` of any kind; an unknown
//     well-formed target reads as a bot with no Topics; and no refusal or
//     read of a target echoes its text. The reads change nothing, so one
//     deployment serves every row, each on both surfaces.
//
// Each write case runs once per surface, on its own deployment (a state-changing
// add run on both surfaces of one deployment would find the first call's
// Topic). The CLI deployment is never started as a server.
//
// Not here: the refusal of a non-admin naming `owner` and admin naming none
// (topics_identity_test.go), error-text identity across caller kinds, and the
// redaction of the admin secret (secrets_never_exposed_test.go).

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// topicAdminSurfaces are the surfaces each admin case runs on.
var topicAdminSurfaces = []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}

// startTopicAdminDeployment starts a deployment under cfg serving only when
// the case runs on MCP.
func startTopicAdminDeployment(t *testing.T, surface string, cfg testkit.TopicsConfigFixture) *testkit.MatrixDeployment {
	t.Helper()
	return testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{TopicsConfig: &cfg, NoStart: surface == testkit.StatusSurfaceCLI})
}

// requireRefusedOn runs req on surface for c and requires the refusal want.
func requireRefusedOn(t *testing.T, ctx context.Context, tg topicTarget, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller, want string) testkit.TopicResult {
	t.Helper()
	r := tg.on(t, ctx, surface, req, c)
	if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != want {
		t.Errorf("%s: %q, rejected %v, err %v; want the refusal %q", surface, text, rejected, err, want)
	}
	return r
}

func TestTopicAdmin_AddActsOnTheTargetOnly(t *testing.T) {
	t.Parallel()
	for _, surface := range topicAdminSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			low := testkit.TopicAddLoweredTopicCap()
			cfg := testkit.TopicsConfigOfCaps(low.Caps)
			keys := low.Keys
			first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
			botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
			botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)

			d := startTopicAdminDeployment(t, surface, cfg)
			tg := matrixTopicTarget(d)
			tg.caps = low.Caps
			admin := d.Admin()
			asA := func(key string, values ...string) testkit.TopicRequest {
				return topicAddOwnerReq(key, testkit.TopicUsageBotOne.Owner, values...)
			}

			// Bot B holds the same key as bot A is about to get.
			requireAddOutcome(t, ctx, tg, surface, topicAddReq(keys[0], first), botB, true, testkit.TopicAddedOutcomes(1))
			bFigures := topicUsageAfter(low.Caps, []string{keys[0], first})
			tg.usage(t, ctx, topicUsageReq(), botB, bFigures)

			// Admin creates the Topic in bot A's set, and it counts as bot A's.
			created := tg.on(t, ctx, surface, asA(keys[0], first, second), admin)
			requireCreated(t, map[string]testkit.TopicResult{surface: created}, []string{first, second})
			aFigures := topicUsageAfter(low.Caps, []string{keys[0], first, second})
			tg.usage(t, ctx, topicUsageReq(), botA, aFigures)
			tg.usage(t, ctx, topicOwnerReq(testkit.TopicUsageBotOne.Owner), admin, aFigures)
			tg.usage(t, ctx, topicUsageReq(), botB, bFigures)

			// Admin fills bot A to its Topic cap, then is refused at it with
			// bot A's own usage in the text: the target's caps, not admin's.
			filled := tg.on(t, ctx, surface, asA(keys[1], first), admin)
			requireCreated(t, map[string]testkit.TopicResult{surface: filled}, []string{first})
			aFull := topicUsageAfter(low.Caps, []string{keys[0], first, second}, []string{keys[1], first})
			tg.usage(t, ctx, topicUsageReq(), botA, aFull)
			capText := core.TopicCapTopicsError(low.Limit, low.Limit).Error()
			refused := requireRefusedOn(t, ctx, tg, surface, asA(keys[2], first), admin, capText)
			tg.usage(t, ctx, topicUsageReq(), botA, aFull)

			// Bot B is below its own cap: bot A's filled set took none of it.
			requireAddOutcome(t, ctx, tg, surface, topicAddReq(keys[1], first), botB, true, testkit.TopicAddedOutcomes(1))
			tg.usage(t, ctx, topicUsageReq(), botB, topicUsageAfter(low.Caps, []string{keys[0], first}, []string{keys[1], first}))

			// A twin deployment, with bot A's own identical calls.
			twin := startTopicAdminDeployment(t, surface, cfg)
			ttg := matrixTopicTarget(twin)
			ttg.caps = low.Caps
			ownCreated := ttg.on(t, ctx, surface, topicAddReq(keys[0], first, second), botA)
			ownFilled := ttg.on(t, ctx, surface, topicAddReq(keys[1], first), botA)
			ownRefused := requireRefusedOn(t, ctx, ttg, surface, topicAddReq(keys[2], first), botA, capText)
			for name, pair := range map[string][2]testkit.TopicResult{
				"create":      {created, ownCreated},
				"fill":        {filled, ownFilled},
				"cap refusal": {refused, ownRefused},
			} {
				if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{"admin naming bot A": pair[0], "bot A itself": pair[1]}); err != nil {
					t.Errorf("%s: %v", name, err)
				}
				if string(pair[0].Output) != string(pair[1].Output) {
					t.Errorf("%s: admin's output %q differs from bot A's own %q", name, pair[0].Output, pair[1].Output)
				}
			}
			ttg.usage(t, ctx, topicUsageReq(), botA, aFull)
		})
	}
}

func TestTopicAdmin_AddToUnknownTarget(t *testing.T) {
	t.Parallel()
	for _, surface := range topicAdminSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
			botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
			d := startTopicAdminDeployment(t, surface, testkit.TopicsConfigAbsent())
			tg := matrixTopicTarget(d)
			admin := d.Admin()
			target := topicFreshOwner(t)
			key := topicAddKey(t)

			// Bot A has figures of its own to leave unchanged.
			ownKey := topicAddKey(t)
			requireAddOutcome(t, ctx, tg, surface, topicAddReq(ownKey, first), botA, true, testkit.TopicAddedOutcomes(1))
			aFigures := topicUsageAfter(tg.caps, []string{ownKey, first})
			tg.usage(t, ctx, topicUsageReq(), botA, aFigures)
			tg.usage(t, ctx, topicOwnerReq(target), admin, topicUsageAfter(tg.caps))

			requireAddOutcome(t, ctx, tg, surface, topicAddOwnerReq(key, target, first, second), admin, true, testkit.TopicAddedOutcomes(2))
			tg.usage(t, ctx, topicOwnerReq(target), admin, topicUsageAfter(tg.caps, []string{key, first, second}))
			// The Topic is the target's: a second add finds it.
			requireAddOutcome(t, ctx, tg, surface, topicAddOwnerReq(key, target, first), admin, false, []string{core.TopicOutcomeAlreadyPresent})
			tg.usage(t, ctx, topicUsageReq(), botA, aFigures)
		})
	}
}

// taReadEnv is a seeded deployment of two bots and admin.
type taReadEnv struct {
	d          *testkit.MatrixDeployment
	tg         topicTarget
	admin      testkit.SurfaceCaller
	botA, botB testkit.SurfaceCaller
	setA, setB testkit.TopicOwnerSeed
}

// taStartReads seeds bot A with Topics and values under the placeholder key
// and bot B with Topics alone, then serves.
func taStartReads(t *testing.T) *taReadEnv {
	t.Helper()
	n := testkit.TopicReadChainSize()
	e := &taReadEnv{
		setA: testkit.TopicOwnerSeed{Owner: testkit.TopicUsageBotOne.Owner, Seeds: append(testkit.TopicReadTopicSeeds(n), testkit.TopicReadValueSeeds(testkit.TopicKeyPlaceholder, n)...)},
		setB: testkit.TopicOwnerSeed{Owner: testkit.TopicUsageBotTwo.Owner, Seeds: testkit.TopicReadTopicSeeds(2)},
	}
	e.d = testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	e.d.SeedTopics(t, testkit.TopicsConfigDefaults(), e.setA, e.setB)
	e.d.Start(t)
	e.tg = matrixTopicTarget(e.d)
	e.admin = e.d.Admin()
	e.botA, e.botB = testkit.CallerLiteral(e.setA.Owner), testkit.CallerLiteral(e.setB.Owner)
	return e
}

// taNamed is op's first-page request naming owner.
func taNamed(op testkit.TopicOp, owner string, k int64) testkit.TopicRequest {
	req := pgFirst(op)
	req.Owner = testkit.TopicOwnerArg(owner)
	if k > 0 {
		req.K = testkit.TopicKArg(k)
	}
	return req
}

// taSamePage reports whether a and b are the same page but for the cursor,
// which holds the admin marker and target in one and the owner in the other.
func taSamePage(a, b testkit.TopicResult) bool {
	aMore, aBeyond := a.TopicPageMeta()
	bMore, bBeyond := b.TopicPageMeta()
	return slices.Equal(testkit.TopicPageItems(a), testkit.TopicPageItems(b)) &&
		aMore == bMore && aBeyond == bBeyond && (a.NextCursor() == "") == (b.NextCursor() == "")
}

// taRequireNoEcho requires no output, stderr or error text of rs to hold text.
func taRequireNoEcho(t *testing.T, text string, rs map[string]testkit.TopicResult) {
	t.Helper()
	for surface, r := range rs {
		if bytes.Contains(r.Output, []byte(text)) || strings.Contains(r.ErrorText, text) {
			t.Errorf("%s: the %s call echoes the target it named: output %q, error %q", surface, r.Op, r.Output, r.ErrorText)
		}
	}
}

func TestTopicAdmin_Reads(t *testing.T) {
	t.Parallel()
	e := taStartReads(t)
	target := topicFreshOwner(t)

	t.Run("get and list act on the target only", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
			asAdmin := e.tg.results(t, ctx, taNamed(op, e.setA.Owner, 0), e.admin)
			own := e.tg.results(t, ctx, pgFirst(op), e.botA)
			for surface, r := range asAdmin {
				if r.Rejected() || len(testkit.TopicPageItems(r)) == 0 {
					t.Fatalf("%s %s naming bot A: rejected %v (%q) or empty", surface, op, r.Rejected(), r.ErrorText)
				}
				if !taSamePage(r, own[surface]) {
					t.Errorf("%s %s naming bot A differs from bot A's own call", surface, op)
				}
			}
			if err := testkit.CheckTopicEquivalence(asAdmin); err != nil {
				t.Errorf("%s naming bot A: %v", op, err)
			}
			// Bot B's Topics are not bot A's: B has no placeholder values, and
			// its list holds none of A's items beyond the keys they share.
			other := e.tg.results(t, ctx, taNamed(op, e.setB.Owner, 0), e.admin)
			ownB := e.tg.results(t, ctx, pgFirst(op), e.botB)
			for surface, r := range other {
				if !taSamePage(r, ownB[surface]) {
					t.Errorf("%s %s naming bot B differs from bot B's own call", surface, op)
				}
				if taSamePage(r, asAdmin[surface]) {
					t.Errorf("%s %s naming bot B gives bot A's output", surface, op)
				}
			}
		}
	})

	t.Run("owners lists every owner of a Topic, sorted, matching usage", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		results := e.tg.results(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpOwners}, e.admin)
		if err := testkit.CheckTopicEquivalence(results); err != nil {
			t.Error(err)
		}
		for surface, r := range results {
			if r.Rejected() {
				t.Fatalf("%s owners: %q", surface, r.ErrorText)
			}
			if got, want := testkit.TopicPageItems(r), testkit.TopicReadOwnerItems(e.setA, e.setB); !slices.Equal(got, want) {
				t.Errorf("%s owners: %q, want exactly bot A and bot B, bytewise sorted: %q", surface, got, want)
			}
			rows := r.Owners.Results
			if !slices.IsSortedFunc(rows, func(a, b core.TopicOwnerRow) int { return strings.Compare(a.Owner, b.Owner) }) {
				t.Errorf("%s owners: rows are not sorted bytewise: %+v", surface, rows)
			}
			for _, row := range rows {
				c := e.botA
				if row.Owner == e.setB.Owner {
					c = e.botB
				}
				u := e.tg.results(t, ctx, topicUsageReq(), c)[surface].Usage
				if u == nil || u.TopicsUsed != row.Topics || u.ValuesUsed != row.ValuesUsed || u.BytesUsed != row.BytesUsed {
					t.Errorf("%s owners: row %+v differs from that bot's usage %+v", surface, row, u)
				}
			}
			if slices.ContainsFunc(rows, func(row core.TopicOwnerRow) bool { return row.Owner == target }) {
				t.Errorf("%s owners lists an owner holding no Topic", surface)
			}
		}
	})

	t.Run("a fresh get or list names a valid owner", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
			e.tg.refusal(t, ctx, pgFirst(op), e.admin, core.TopicTextOwnerRequired)
			e.tg.refusal(t, ctx, taNamed(op, testkit.CallerMalformedPosterID, 0), e.admin, core.TopicTextOwnerMalformed)
		}
	})

	t.Run("a chain continues from its cursor alone", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
			for _, surface := range pgSurfaces {
				viaAdmin := e.d.TopicPages(t, ctx, taNamed(op, e.setA.Owner, 0), e.admin, 0, surface)
				viaBot := e.d.TopicPages(t, ctx, pgFirst(op), e.botA, 0, surface)
				if len(viaAdmin) < 3 || len(viaAdmin) != len(viaBot) {
					t.Fatalf("%s %s: %d pages via admin and %d via the bot; want equal chains of several pages", surface, op, len(viaAdmin), len(viaBot))
				}
				for i := range viaAdmin {
					if !taSamePage(viaAdmin[i], viaBot[i]) {
						t.Errorf("%s %s page %d: admin's continuation differs from the bot's", surface, op, i+1)
					}
				}
				// `owner` beside the cursor is the offender.
				beside := testkit.TopicRequest{Op: op, Owner: testkit.TopicOwnerArg(e.setA.Owner), Cursor: testkit.TopicCursorArg(viaAdmin[0].NextCursor())}
				e.tg.refusal(t, ctx, beside, e.admin, core.TopicCursorExclusiveError([]string{"owner"}).Error())
			}
		}
	})

	t.Run("owners accepts no owner", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, owner := range []string{testkit.CallerMalformedPosterID, e.setA.Owner, target, ""} {
			e.tg.refusal(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpOwners, Owner: testkit.TopicOwnerArg(owner)}, e.admin, core.TopicTextOwnerNotAccepted)
		}
	})

	t.Run("an unknown target is a bot with no Topics", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for surface, r := range e.tg.results(t, ctx, taNamed(testkit.TopicOpGet, target, 0), e.admin) {
			if r.Rejected() || r.Get == nil || r.Get.Found || len(r.Get.Results) != 0 || r.Get.HasMore {
				t.Errorf("%s get: rejected %v (%q), result %+v; want not found", surface, r.Rejected(), r.ErrorText, r.Get)
			}
		}
		for surface, r := range e.tg.results(t, ctx, taNamed(testkit.TopicOpList, target, 0), e.admin) {
			if want := topicUsageAfter(e.tg.caps); r.Rejected() || r.List == nil || len(r.List.Results) != 0 || r.List.HasMore || r.List.Usage != want {
				t.Errorf("%s list: rejected %v (%q), result %+v; want an empty page with usage %+v", surface, r.Rejected(), r.ErrorText, r.List, want)
			}
		}
	})

	t.Run("no call echoes its target", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, text := range []string{target, testkit.CallerMalformedPosterID} {
			for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners} {
				taRequireNoEcho(t, text, e.tg.results(t, ctx, testkit.TopicRequest{Op: op, Owner: testkit.TopicOwnerArg(text), Key: pgFirst(op).Key}, e.admin))
			}
		}
	})
}
