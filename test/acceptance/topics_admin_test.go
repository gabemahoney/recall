package acceptance

// Admin Topic writes and reads over the real binaries (Topics SRD SR-1.4
// part, AD-2 add, AD-5; Epic 6b; SR-1.5, SR-9.4, AD-1, AD-3, AD-4, AD-6 for
// the reads): `recall topic add`, `get`, `list` and `owners` as one-shot CLI
// children and the recall_topic_ tools over a real `recall serve`, the admin
// secret generated at run time and declared only through testkit.CallerEnv
// (MatrixDeployment.Admin). Later Epics add the admin rows of alias and merge
// here.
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
// The remove and delete rows (Epic 6c; AD-2, AD-5, AD-6, AD-7):
//
//   - TestTopicAdmin_RemoveDeleteActOnTheTargetOnly (AD-2): an admin remove or
//     delete with `owner` naming bot A works on bot A's Topics alone (bot B
//     holds the same key and is unchanged) and gives, step for step, exactly
//     the result or error bot A's own identical call gives on a twin
//     deployment.
//   - TestTopicAdmin_DeleteReclaimsAMistypedTarget (AD-5): an admin add to a
//     well-formed mistyped owner creates a Topic under it, admin deletes it,
//     and `owners` lists the target while it holds one and not after.
//   - TestTopicAdmin_RetiredBotKeepsItsTopics (AD-7): a bot reported gone is
//     refused, keeps its Topics and its usage; admin lists, gets and deletes
//     them one at a time, each delete freeing the usage at once, and `owners`
//     drops the bot after the last.
//   - TestTopicAdmin_NoCallEchoesItsTarget (AD-6): no remove or delete naming
//     a target leaves its text in an output, an error, a query_log row or an
//     invocation_log row.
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
	"fmt"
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

// taRequireSameCall requires admin's call naming a target and the target's own
// identical call to have given one result: the same text, rejection and bytes.
func taRequireSameCall(t *testing.T, label string, admin, own testkit.TopicResult) {
	t.Helper()
	if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{"admin naming the target": admin, "the target itself": own}); err != nil {
		t.Errorf("%s: %v", label, err)
	}
	if string(admin.Output) != string(own.Output) || admin.ErrorText != own.ErrorText {
		t.Errorf("%s: admin's output %q and error %q differ from the target's own %q and %q", label, admin.Output, admin.ErrorText, own.Output, own.ErrorText)
	}
}

func TestTopicAdmin_RemoveDeleteActOnTheTargetOnly(t *testing.T) {
	t.Parallel()
	for _, surface := range topicAdminSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
			botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
			botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
			key, missing := topicAddKey(t), topicAddKey(t)

			d := startTopicAdminDeployment(t, surface, testkit.TopicsConfigAbsent())
			tg := matrixTopicTarget(d)
			admin := d.Admin()
			twin := startTopicAdminDeployment(t, surface, testkit.TopicsConfigAbsent())
			ttg := matrixTopicTarget(twin)

			// Bot B holds the same key and must be left alone by every step.
			requireAddOutcome(t, ctx, tg, surface, topicAddReq(key, first, second, third), botB, true, testkit.TopicAddedOutcomes(3))
			bFigures := topicUsageAfter(tg.caps, []string{key, first, second, third})
			tg.usage(t, ctx, topicUsageReq(), botB, bFigures)

			steps := []struct {
				name     string
				req      testkit.TopicRequest
				rejected bool
				// a, when set, is bot A's usage after the step.
				a *core.TopicUsageResult
			}{
				{name: "create", req: topicAddReq(key, first, second, third), a: ptr(topicUsageAfter(tg.caps, []string{key, first, second, third}))},
				{name: "remove one value, one absent", req: topicRemoveReq(key, first, topicRuntimeValue(t, testkit.TopicValuePrefixAbsent)), a: ptr(topicUsageAfter(tg.caps, []string{key, second, third}))},
				{name: "remove an empty value", req: topicRemoveReq(key, ""), rejected: true},
				{name: "remove with an empty key", req: topicRemoveReq("", first), rejected: true},
				{name: "remove from a missing Topic", req: topicRemoveReq(missing, first)},
				{name: "delete a missing Topic", req: topicDeleteReq(missing)},
				{name: "remove the last values", req: topicRemoveReq(key, second, third), a: ptr(topicUsageAfter(tg.caps))},
				{name: "re-create", req: topicAddReq(key, first), a: ptr(topicUsageAfter(tg.caps, []string{key, first}))},
				{name: "delete", req: topicDeleteReq(key), a: ptr(topicUsageAfter(tg.caps))},
				{name: "delete again", req: topicDeleteReq(key)},
			}
			for _, st := range steps {
				asAdmin := tg.on(t, ctx, surface, topicNaming(st.req, testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)), admin)
				own := ttg.on(t, ctx, surface, st.req, botA)
				taRequireSameCall(t, st.name, asAdmin, own)
				if asAdmin.Rejected() != st.rejected {
					t.Errorf("%s: rejected %v (%q); want %v", st.name, asAdmin.Rejected(), asAdmin.ErrorText, st.rejected)
				}
				if st.a != nil {
					tg.usage(t, ctx, topicUsageReq(), botA, *st.a)
					tg.usage(t, ctx, topicOwnerReq(testkit.TopicUsageBotOne.Owner), admin, *st.a)
				}
				tg.usage(t, ctx, topicUsageReq(), botB, bFigures)
			}
			// Bot B's Topic still holds all three values.
			pages := d.TopicPages(t, ctx, kvGetReq(key), botB, 0, surface)
			kvRequireItems(t, "bot B's Topic", pages, []string{first, second, third})
		})
	}
}

func TestTopicAdmin_DeleteReclaimsAMistypedTarget(t *testing.T) {
	t.Parallel()
	for _, surface := range topicAdminSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
			botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
			// One character off bot A's identity: well-formed, and nobody's.
			target := testkit.TopicMistypedBotOneOwner
			d := startTopicAdminDeployment(t, surface, testkit.TopicsConfigAbsent())
			tg := matrixTopicTarget(d)
			admin := d.Admin()
			key, ownKey := topicAddKey(t), topicAddKey(t)

			requireAddOutcome(t, ctx, tg, surface, topicAddReq(ownKey, first), botA, true, testkit.TopicAddedOutcomes(1))
			aFigures := topicUsageAfter(tg.caps, []string{ownKey, first})
			listsTarget := func() bool {
				r := tg.on(t, ctx, surface, testkit.TopicRequest{Op: testkit.TopicOpOwners}, admin)
				if r.Rejected() || r.Owners == nil {
					t.Fatalf("owners: rejected %v (%q)", r.Rejected(), r.ErrorText)
				}
				return slices.ContainsFunc(r.Owners.Results, func(row core.TopicOwnerRow) bool { return row.Owner == target })
			}
			if listsTarget() {
				t.Fatalf("premise: owners lists %q before anything is written under it", target)
			}

			requireAddOutcome(t, ctx, tg, surface, topicAddOwnerReq(key, target, first, second), admin, true, testkit.TopicAddedOutcomes(2))
			if !listsTarget() {
				t.Errorf("owners does not list the target holding a Topic")
			}
			tg.usage(t, ctx, topicOwnerReq(target), admin, topicUsageAfter(tg.caps, []string{key, first, second}))

			del := tg.on(t, ctx, surface, topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(target)), admin)
			if del.Rejected() || del.Delete == nil || !del.Delete.Found || del.Delete.ValuesRemoved != 2 {
				t.Errorf("admin delete: rejected %v (%q), result %+v; want found with 2 values removed", del.Rejected(), del.ErrorText, del.Delete)
			}
			if listsTarget() {
				t.Errorf("owners still lists the target after its last Topic was deleted")
			}
			tg.usage(t, ctx, topicOwnerReq(target), admin, topicUsageAfter(tg.caps))
			tg.usage(t, ctx, topicUsageReq(), botA, aFigures)
		})
	}
}

func TestTopicAdmin_RetiredBotKeepsItsTopics(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startTopicAdminDeployment(t, testkit.StatusSurfaceMCP, testkit.TopicsConfigAbsent())
	tg := matrixTopicTarget(d)
	admin := d.Admin()
	retiring := testkit.JSONLPosterID(testkit.JSONLBotTwo)
	bot := testkit.CallerLiteral(retiring)
	keys := testkit.TopicAddKeys(3)
	values := [][]string{
		{testkit.TopicAddValueFirst},
		{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond},
		{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird},
	}
	var topics [][]string
	for i, k := range keys {
		requireAddOutcome(t, ctx, tg, capSurface(i), topicAddReq(k, values[i]...), bot, true, testkit.TopicAddedOutcomes(len(values[i])))
		topics = append(topics, append([]string{k}, values[i]...))
	}
	tg.usage(t, ctx, topicUsageReq(), bot, topicUsageAfter(tg.caps, topics...))

	// The bot is reported gone: its next call is refused, its Topics remain.
	d.AppendScript(t, ctx, testkit.JSONLScriptGoingGone)
	for _, req := range []testkit.TopicRequest{topicUsageReq(), kvGetReq(keys[0]), {Op: testkit.TopicOpList}, topicAddReq(keys[0], testkit.TopicAddValueSecond), topicRemoveReq(keys[0], testkit.TopicAddValueFirst), topicDeleteReq(keys[0])} {
		tg.refusal(t, ctx, req, bot, core.RefusalAcceptedCallerIdentityRequired)
	}
	tg.usage(t, ctx, topicOwnerReq(retiring), admin, topicUsageAfter(tg.caps, topics...))

	// Admin lists and gets them, then deletes them one at a time, the usage
	// freed by each delete at once.
	listed := testkit.TopicChainItems(d.TopicPages(t, ctx, taNamed(testkit.TopicOpList, retiring, 0), admin, 0, testkit.StatusSurfaceCLI))
	var wantList []string
	for i, k := range keys {
		wantList = append(wantList, testkit.TopicListItem(k, nil, int64(len(values[i]))))
	}
	slices.Sort(listed)
	slices.Sort(wantList)
	if !slices.Equal(listed, wantList) {
		t.Errorf("admin list of the retired bot: %q; want %q", listed, wantList)
	}
	owners := func() []string {
		r := tg.on(t, ctx, testkit.StatusSurfaceMCP, testkit.TopicRequest{Op: testkit.TopicOpOwners}, admin)
		if r.Rejected() || r.Owners == nil {
			t.Fatalf("owners: rejected %v (%q)", r.Rejected(), r.ErrorText)
		}
		var out []string
		for _, row := range r.Owners.Results {
			out = append(out, row.Owner)
		}
		return out
	}
	for i, k := range keys {
		get := taNamed(testkit.TopicOpGet, retiring, 0)
		get.Key = testkit.TopicKeyArg(k)
		kvRequireItems(t, "admin get of "+k, d.TopicPages(t, ctx, get, admin, 0, capSurface(i)), values[i])
		if !slices.Contains(owners(), retiring) {
			t.Errorf("owners drops the retired bot before its last Topic is deleted (%d left)", len(keys)-i)
		}
		del := tg.on(t, ctx, capSurface(i), topicNaming(topicDeleteReq(k), testkit.TopicOwnerArg(retiring)), admin)
		if del.Rejected() || del.Delete == nil || !del.Delete.Found || del.Delete.ValuesRemoved != int64(len(values[i])) {
			t.Errorf("admin delete of %s: rejected %v (%q), result %+v; want %d values removed", k, del.Rejected(), del.ErrorText, del.Delete, len(values[i]))
		}
		tg.usage(t, ctx, topicOwnerReq(retiring), admin, topicUsageAfter(tg.caps, topics[i+1:]...))
	}
	if slices.Contains(owners(), retiring) {
		t.Errorf("owners still lists the retired bot after its last Topic was deleted")
	}
}

func TestTopicAdmin_NoCallEchoesItsTarget(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{QueryLog: true})
	tg := matrixTopicTarget(d)
	admin := d.Admin()
	bot := d.Caller(testkit.RosterBotFresh)
	targets := []string{topicFreshOwner(t), testkit.CallerMalformedPosterID}
	invBefore := invocationRows(t, ctx, d.StateDir)

	// A well-formed target nobody has written under gets a Topic, a remove
	// and a delete; the malformed one is refused at every operation. Writes
	// are not repeatable across the surfaces of one deployment, so each
	// surface has a Topic of its own.
	for _, surface := range tg.names {
		key := topicAddKey(t)
		for _, target := range targets {
			for _, req := range []testkit.TopicRequest{
				topicAddOwnerReq(key, target, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond),
				topicNaming(topicRemoveReq(key, testkit.TopicAddValueFirst, testkit.TopicAddValueThird), testkit.TopicOwnerArg(target)),
				topicNaming(topicRemoveReq(key, ""), testkit.TopicOwnerArg(target)),
				topicNaming(topicRemoveReq(key, testkit.TopicAddValueSecond), testkit.TopicOwnerArg(target)),
				topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(target)),
				topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(target)),
			} {
				// Another caller naming the target is refused, and says nothing of it.
				for _, c := range []testkit.SurfaceCaller{admin, bot} {
					taRequireNoEcho(t, target, map[string]testkit.TopicResult{surface: tg.on(t, ctx, surface, req, c)})
				}
			}
		}
	}
	// Neither a refusal nor a read wrote an invocation_log row: only tier-1
	// rejections do, and none of these is one.
	rows, err := testkit.ReadInvocationLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	if len(rows) != invBefore {
		t.Errorf("invocation_log rows %d; want the %d before the calls", len(rows), invBefore)
	}
	log, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, target := range targets {
		for _, row := range rows {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("an invocation_log row holds the target %q: %+v", target, row)
			}
		}
		for _, row := range log {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("a query_log row holds the target %q: %+v", target, row)
			}
		}
	}
}

// Search rows (AD-1, AD-4, AD-6; Epic 3 E3). Admin's search is wanted with an
// owner on its first page and continues from its cursor alone, like get and
// list.
//
//   - TestTopicAdmin_Search: admin's lexical search naming a bot, within one
//     Topic and across Topics, gives exactly the page the bot's own identical
//     search gives, scores included, and none of another bot's values; a
//     fresh search naming no owner or a malformed one is refused; a chain
//     continues from its cursor alone, page for page what the bot's own chain
//     gives, and is refused with `owner` beside the cursor.
//   - TestTopicAdmin_SearchNoCallEchoesItsTarget (AD-6): no search naming a
//     target, read or refusal, leaves its text in an output, an error, a
//     query_log row or an invocation_log row.

// taSearchEnv is a deployment holding the search world for bot A, and one
// Topic under a key of that world, matching the same word, for bot B.
type taSearchEnv struct {
	d          *testkit.MatrixDeployment
	tg         topicTarget
	admin      testkit.SurfaceCaller
	botA, botB testkit.SurfaceCaller
	ownerA     string
	ownerB     string
	// bHit is bot B's one hit of the across search, and bot B's Topic's key.
	bHit testkit.TopicSearchHit
}

func taStartSearch(t *testing.T, queryLog bool) *taSearchEnv {
	t.Helper()
	e := &taSearchEnv{ownerA: testkit.TopicUsageBotOne.Owner, ownerB: testkit.TopicUsageBotTwo.Owner}
	e.bHit = testkit.TopicSearchHit{DisplayKey: testkit.TopicSearchKeyKestrel, Value: testkit.TopicAddValueFirst}
	e.d = testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: queryLog})
	e.d.SeedTopics(t, testkit.TopicsConfigDefaults(),
		testkit.TopicOwnerSeed{Owner: e.ownerA, Seeds: testkit.TopicSearchSeeds()},
		testkit.TopicOwnerSeed{Owner: e.ownerB, Seeds: []testkit.TopicCoreSeed{{Key: e.bHit.DisplayKey, Values: [][]byte{[]byte(e.bHit.Value)}}}})
	e.d.Start(t)
	e.tg = matrixTopicTarget(e.d)
	e.admin = e.d.Admin()
	e.botA, e.botB = testkit.CallerLiteral(e.ownerA), testkit.CallerLiteral(e.ownerB)
	return e
}

// taSearchNaming is req naming owner.
func taSearchNaming(req testkit.TopicRequest, owner string) testkit.TopicRequest {
	req.Owner = testkit.TopicOwnerArg(owner)
	return req
}

// taRequireSameSearch requires admin's page and the bot's own to be the same
// but for the cursor, which carries the admin marker and the target in one
// and the owner in the other: the same rows with the same scores in the same
// order, and the same flags.
func taRequireSameSearch(t *testing.T, label string, admin, own testkit.TopicResult) {
	t.Helper()
	if admin.Rejected() || own.Rejected() || admin.Search == nil || own.Search == nil {
		t.Fatalf("%s: admin rejected %v (%q), bot rejected %v (%q); want pages", label, admin.Rejected(), admin.ErrorText, own.Rejected(), own.ErrorText)
	}
	a, b := *admin.Search, *own.Search
	a.Cursor, b.Cursor = "", ""
	if !slices.Equal(a.Results, b.Results) || a.HasMore != b.HasMore || a.MoreBeyondBudget != b.MoreBeyondBudget ||
		(a.NotYetSearchable == nil) != (b.NotYetSearchable == nil) || (a.NotYetSearchable != nil && *a.NotYetSearchable != *b.NotYetSearchable) ||
		(a.Found == nil) != (b.Found == nil) || (a.Found != nil && *a.Found != *b.Found) || (admin.NextCursor() == "") != (own.NextCursor() == "") {
		t.Errorf("%s: admin's page %+v differs from the bot's own %+v", label, admin.Search, own.Search)
	}
}

func TestTopicAdmin_Search(t *testing.T) {
	t.Parallel()
	e := taStartSearch(t, false)
	across := testkit.TopicSearchCases[1]
	within := testkit.TopicSearchCases[3]
	acrossReq := tsLexical(across.Text)
	withinReq := tsIn(tsLexical(within.Text), within.Key)

	t.Run("acts on the target only and gives the target's own page", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for label, req := range map[string]testkit.TopicRequest{"across Topics": acrossReq, "within one Topic": withinReq} {
			asAdmin := e.tg.results(t, ctx, taSearchNaming(req, e.ownerA), e.admin)
			own := e.tg.results(t, ctx, req, e.botA)
			for surface, r := range asAdmin {
				taRequireSameSearch(t, surface+" "+label+" naming bot A", r, own[surface])
				// The same bytes, the scores as written included.
				if string(r.Output) != string(own[surface].Output) {
					t.Errorf("%s %s naming bot A: output %q; want the bot's own %q", surface, label, r.Output, own[surface].Output)
				}
				if len(r.Search.Results) == 0 {
					t.Errorf("%s %s naming bot A: no hit; want the world's", surface, label)
				}
			}
			// Bot B's Topic holds only bot B's value.
			other := e.tg.results(t, ctx, taSearchNaming(req, e.ownerB), e.admin)
			ownB := e.tg.results(t, ctx, req, e.botB)
			for surface, r := range other {
				taRequireSameSearch(t, surface+" "+label+" naming bot B", r, ownB[surface])
				if string(r.Output) == string(asAdmin[surface].Output) {
					t.Errorf("%s %s naming bot B gives bot A's output", surface, label)
				}
			}
		}
		for surface, r := range e.tg.results(t, ctx, taSearchNaming(acrossReq, e.ownerB), e.admin) {
			if got := testkit.TopicSearchHits(r); !slices.Equal(got, []testkit.TopicSearchHit{e.bHit}) {
				t.Errorf("%s naming bot B: hits %q; want exactly bot B's %q", surface, got, e.bHit)
			}
		}
	})

	t.Run("a fresh search names a valid owner", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, req := range []testkit.TopicRequest{acrossReq, withinReq} {
			e.tg.refusal(t, ctx, req, e.admin, core.TopicTextOwnerRequired)
			e.tg.refusal(t, ctx, taSearchNaming(req, testkit.CallerMalformedPosterID), e.admin, core.TopicTextOwnerMalformed)
		}
	})

	t.Run("an unknown target is a bot with no Topics", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		target := topicFreshOwner(t)
		tsRequireHits(t, "across", tsSearch(t, ctx, e.tg, taSearchNaming(acrossReq, target), e.admin), false, nil)
		for surface, r := range e.tg.results(t, ctx, taSearchNaming(withinReq, target), e.admin) {
			if r.Rejected() || r.Search == nil || r.Search.Found == nil || *r.Search.Found || len(r.Search.Results) != 0 || r.NextCursor() != "" {
				t.Errorf("%s: rejected %v (%q), page %+v; want found false and an empty page", surface, r.Rejected(), r.ErrorText, r.Search)
			}
		}
	})

	t.Run("a chain continues from its cursor alone", func(t *testing.T) {
		t.Parallel()
		ctx := topicStepCtx(t)
		for _, c := range []struct {
			req  testkit.TopicRequest
			want []testkit.TopicSearchHit
		}{{acrossReq, across.Want}, {withinReq, within.Want}} {
			// One short of the hits, so the chain has two pages at least.
			small := c.req
			small.K = testkit.TopicKArg(int64(len(c.want) - 1))
			for _, surface := range pgSurfaces {
				viaAdmin := e.d.TopicPages(t, ctx, taSearchNaming(small, e.ownerA), e.admin, 0, surface)
				viaBot := e.d.TopicPages(t, ctx, small, e.botA, 0, surface)
				if len(viaAdmin) < 2 || len(viaAdmin) != len(viaBot) {
					t.Fatalf("%s: %d pages via admin and %d via the bot; want equal chains of several pages", surface, len(viaAdmin), len(viaBot))
				}
				for i := range viaAdmin {
					taRequireSameSearch(t, fmt.Sprintf("%s page %d", surface, i+1), viaAdmin[i], viaBot[i])
				}
				// `owner` beside the cursor is the offender.
				beside := testkit.TopicRequest{Op: testkit.TopicOpSearch, Owner: testkit.TopicOwnerArg(e.ownerA), Cursor: testkit.TopicCursorArg(viaAdmin[0].NextCursor())}
				e.tg.refusal(t, ctx, beside, e.admin, core.TopicCursorExclusiveError([]string{"owner"}).Error())
			}
		}
	})
}

func TestTopicAdmin_SearchNoCallEchoesItsTarget(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	e := taStartSearch(t, true)
	targets := []string{topicFreshOwner(t), testkit.CallerMalformedPosterID}
	invBefore := invocationRows(t, ctx, e.d.StateDir)
	across := testkit.TopicSearchCases[1]
	within := testkit.TopicSearchCases[3]
	semantic := tsInMode(across.Text, testkit.TopicModeArg(core.TopicSearchModeSemantic))
	for _, target := range targets {
		for _, req := range []testkit.TopicRequest{
			tsLexical(across.Text),
			tsIn(tsLexical(within.Text), within.Key),
			tsIn(tsLexical(within.Text), topicFreshOwner(t)),
			semantic,
			tsInMode(across.Text, testkit.TopicModeArg(core.TopicSearchModeHybrid)),
			tsLexical(""),
			{Op: testkit.TopicOpSearch},
		} {
			// Another caller naming the target is refused, and says nothing of it.
			for _, c := range []testkit.SurfaceCaller{e.admin, e.botA} {
				for _, surface := range e.tg.names {
					taRequireNoEcho(t, target, map[string]testkit.TopicResult{surface: e.tg.on(t, ctx, surface, taSearchNaming(req, target), c)})
				}
			}
		}
	}
	rows, err := testkit.ReadInvocationLogStateDir(ctx, e.d.StateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	if len(rows) != invBefore {
		t.Errorf("invocation_log rows %d; want the %d before the calls", len(rows), invBefore)
	}
	log, err := testkit.ReadQueryLogStateDir(ctx, e.d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, target := range targets {
		for _, row := range rows {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("an invocation_log row holds the target %q: %+v", target, row)
			}
		}
		for _, row := range log {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("a query_log row holds the target %q: %+v", target, row)
			}
		}
	}
}

// Alias rows (Epic 10, Task t2.f43.fz.mb; AD-2, AD-4, AD-6).
//
//   - TestTopicAdmin_AliasesActOnTheTargetOnly (AD-2): an admin alias add or
//     alias remove with `owner` naming bot A changes bot A's Topic alone (bot
//     B holds the same key and is unchanged), counts against bot A's storage
//     cap and its key-size cap, and gives, step for step, exactly the result
//     or error bot A's own identical call gives on a twin deployment.
//   - TestTopicAdmin_AliasesNeedAnOwner (AD-4): an admin alias add or remove
//     naming no owner or a malformed one is refused with the owner text, after
//     the key's and the aliases' own tier-5 texts, and changes nothing.
//   - TestTopicAdmin_AliasCallsNeverEchoTheirTarget (AD-6): no alias add or
//     alias remove naming a target leaves its text in an output, an error, a
//     query_log row or an invocation_log row.

func TestTopicAdmin_AliasesActOnTheTargetOnly(t *testing.T) {
	t.Parallel()
	for _, surface := range topicAdminSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			sc := testkit.TopicAliasStorageScenario()
			kc := testkit.TopicAliasKeyCapScenario()
			base := int64(len(sc.Key) + len(sc.Value))
			held, smaller := int64(len(sc.Held)), int64(len(sc.Smaller))
			caps := kc.Caps.With(testkit.TopicsConfigKeyMaxStorageBytes, base+held)
			cfg := testkit.TopicsConfigOfCaps(caps)
			botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
			botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
			missing := topicAddKey(t)

			d := startTopicAdminDeployment(t, surface, cfg)
			tg := matrixTopicTarget(d)
			tg.caps = caps
			admin := d.Admin()
			twin := startTopicAdminDeployment(t, surface, cfg)
			ttg := matrixTopicTarget(twin)
			ttg.caps = caps

			// Bot B holds the same key and must be left alone by every step.
			requireAddOutcome(t, ctx, tg, surface, topicAddReq(sc.Key, sc.Value), botB, true, testkit.TopicAddedOutcomes(1))
			bFigures := topicUsageAfter(caps, []string{sc.Key, sc.Value})
			tg.usage(t, ctx, topicUsageReq(), botB, bFigures)
			aliased := func(op testkit.TopicOp, key string, items ...string) testkit.TopicRequest {
				return testkit.TopicAliasReq(op, key, items...)
			}
			add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
			usageWith := func(aliasBytes int64) *core.TopicUsageResult {
				u := topicUsageAfter(caps, []string{sc.Key, sc.Value})
				u.BytesUsed += aliasBytes
				return &u
			}

			steps := []struct {
				name string
				req  testkit.TopicRequest
				// err is the refusal; else the result is found, outcomes.
				err      *core.TopicError
				found    bool
				outcomes []string
				// a, when set, is bot A's usage after the step.
				a *core.TopicUsageResult
			}{
				{name: "create", req: topicAddReq(sc.Key, sc.Value), found: true, a: usageWith(0)},
				{name: "alias add", req: aliased(add, sc.Key, sc.Held), found: true, outcomes: []string{core.TopicOutcomeAdded}, a: usageWith(held)},
				{name: "alias add at the storage cap", req: aliased(add, sc.Key, sc.Refused), err: core.TopicCapStorageError(base+held, caps.MaxStorageBytes), a: usageWith(held)},
				{name: "alias add over the key cap", req: aliased(add, sc.Key, kc.Over), err: core.TopicAliasTooLargeError(0, kc.OverSize, kc.Cap), a: usageWith(held)},
				{name: "alias add to a missing Topic", req: aliased(add, missing, sc.Smaller), found: false},
				{name: "alias remove of a missing Topic", req: aliased(remove, missing, sc.Held), found: false},
				{name: "alias remove of a key and an absent one", req: aliased(remove, sc.Key, sc.Held, sc.Refused), found: true,
					outcomes: []string{core.TopicOutcomeRemoved, core.TopicOutcomeNotAKey}, a: usageWith(0)},
				{name: "alias remove of the last key", req: aliased(remove, sc.Key, sc.Key), err: core.ErrTopicAliasesLastKey, a: usageWith(0)},
				{name: "alias add that fits", req: aliased(add, sc.Key, sc.Smaller), found: true, outcomes: []string{core.TopicOutcomeAdded}, a: usageWith(smaller)},
				{name: "alias remove", req: aliased(remove, sc.Key, sc.Smaller), found: true, outcomes: []string{core.TopicOutcomeRemoved}, a: usageWith(0)},
			}
			for _, st := range steps {
				asAdmin := tg.on(t, ctx, surface, topicNaming(st.req, testkit.TopicOwnerArg(testkit.TopicUsageBotOne.Owner)), admin)
				own := ttg.on(t, ctx, surface, st.req, botA)
				taRequireSameCall(t, st.name, asAdmin, own)
				switch {
				case st.err != nil:
					amRefusedOn(t, st.name, asAdmin, st.err)
				case st.req.Op == testkit.TopicOpAdd:
					requireCreated(t, map[string]testkit.TopicResult{surface: asAdmin}, []string{sc.Value})
				default:
					amWant(t, st.name, asAdmin, st.found, st.outcomes...)
				}
				if st.a != nil {
					tg.usage(t, ctx, topicUsageReq(), botA, *st.a)
					tg.usage(t, ctx, topicOwnerReq(testkit.TopicUsageBotOne.Owner), admin, *st.a)
				}
				tg.usage(t, ctx, topicUsageReq(), botB, bFigures)
			}
			// Bot B's Topic gained and lost no key.
			got := tg.on(t, ctx, surface, kvGetReq(sc.Key), botB)
			if got.Rejected() || got.Get == nil || !got.Get.Found || len(got.Get.Aliases) != 0 || got.Get.DisplayKey != sc.Key {
				t.Errorf("bot B's Topic: rejected %v (%q), get %+v; want it found with no alias", got.Rejected(), got.ErrorText, got.Get)
			}
		})
	}
}

func TestTopicAdmin_AliasesNeedAnOwner(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	tg := matrixTopicTarget(d)
	admin := d.Admin()
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	key := topicAddKey(t)
	requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(key, testkit.TopicAddValueFirst), botA, true, testkit.TopicAddedOutcomes(1))
	before := tg.snapshot(t, ctx, testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner)
	aliases := []string{testkit.TopicAliasWombat}
	for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		t.Run(string(op), func(t *testing.T) {
			// A missing owner is refused at tier 4, before the aliases; a malformed
			// one at tier 5, after them, so a call with no alias at all gets the
			// aliases' text first.
			tg.refusal(t, ctx, testkit.TopicAliasReq(op, key, aliases...), admin, core.TopicTextOwnerRequired)
			tg.refusal(t, ctx, topicNaming(testkit.TopicAliasReq(op, key, aliases...), testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), admin, core.TopicTextOwnerMalformed)
			tg.refusal(t, ctx, testkit.TopicAliasReq(op, key), admin, core.TopicTextOwnerRequired)
			tg.refusal(t, ctx, topicNaming(testkit.TopicAliasReq(op, key), testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), admin, core.TopicTextAliasesNoneGiven)
			tg.requireUnchanged(t, ctx, string(op), before)
			// The same call naming a well-formed owner runs, on the owner's own
			// (absent) Topic.
			for surface, r := range tg.results(t, ctx, topicNaming(testkit.TopicAliasReq(op, key, aliases...), testkit.TopicOwnerArg(topicFreshOwner(t))), admin) {
				amWant(t, surface+" naming a fresh owner", r, false)
			}
		})
	}
}

func TestTopicAdmin_AliasCallsNeverEchoTheirTarget(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{QueryLog: true})
	tg := matrixTopicTarget(d)
	admin := d.Admin()
	bot := d.Caller(testkit.RosterBotFresh)
	targets := []string{topicFreshOwner(t), testkit.CallerMalformedPosterID}
	invBefore := invocationRows(t, ctx, d.StateDir)
	aliases := []string{testkit.TopicAliasWombat, testkit.TopicAliasPlatypus}

	for _, surface := range tg.names {
		key := topicAddKey(t)
		for _, target := range targets {
			named := func(req testkit.TopicRequest) testkit.TopicRequest {
				return topicNaming(req, testkit.TopicOwnerArg(target))
			}
			reqs := []testkit.TopicRequest{
				topicAddOwnerReq(key, target, testkit.TopicAddValueFirst),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, aliases...)),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, aliases...)),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key)),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, "")),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, aliases[0], aliases[1])),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, aliases[0])),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, key)),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key)),
				named(testkit.TopicAliasReq(testkit.TopicOpAliasRemove, key, "")),
				named(testkit.TopicMergeReq(key, key)),
				named(testkit.TopicRequest{Op: testkit.TopicOpMerge}),
			}
			for _, req := range reqs {
				// Another caller naming the target is refused, and says nothing of it.
				for _, c := range []testkit.SurfaceCaller{admin, bot} {
					taRequireNoEcho(t, target, map[string]testkit.TopicResult{surface: tg.on(t, ctx, surface, req, c)})
				}
			}
		}
	}
	rows, err := testkit.ReadInvocationLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	if len(rows) != invBefore {
		t.Errorf("invocation_log rows %d; want the %d before the calls", len(rows), invBefore)
	}
	log, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, target := range targets {
		for _, row := range rows {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("an invocation_log row holds the target %q: %+v", target, row)
			}
		}
		for _, row := range log {
			if strings.Contains(fmt.Sprintf("%+v", row), target) {
				t.Errorf("a query_log row holds the target %q: %+v", target, row)
			}
		}
	}
}

func TestTopicAdmin_MergeTargetsOnlyNamedOwner(t *testing.T) {
	t.Parallel()
	for _, bound := range []bool{false, true} {
		t.Run(fmt.Sprint("bound-", bound), func(t *testing.T) {
			t.Parallel()
			results := map[string]testkit.TopicResult{}
			for _, surface := range amSurfaces {
				for _, admin := range []bool{false, true} {
					t.Run(fmt.Sprint(surface, "/admin-", admin), func(t *testing.T) {
						ctx := topicStepCtx(t)
						vis := testkit.VisibilityWithMembershipMaxAge(testkit.PosterFilterMembershipMaxAge)
						d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, Visibility: &vis, QueryLog: true})
						sc := testkit.TopicMergeBoundScenario(!bound)
						testkit.SeedTopicMergeBoundState(t, d.StateDir, testkit.RosterBotFresh.Poster, sc)
						d.Start(t)
						other := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
						r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(sc.IntoKeys[0], testkit.TopicAddValueFirst), other)
						if r.Rejected() {
							t.Fatal("seed other owner")
						}
						before := bulkSnapshot(t, ctx, d, other, sc.IntoKeys[0])
						req := testkit.TopicMergeReq(sc.IntoKeys[0], sc.FromKeys[0])
						caller := kvBot(d)
						if admin {
							req.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
							caller = d.Admin()
						}
						got := d.TopicOn(t, ctx, surface, req, caller)
						if admin {
							results[surface] = got
						} else {
							results[surface+"-own"] = got
						}
						if bound {
							amRefusedOn(t, "admin merge bound", got, core.TopicMergeBoundError(sc.Size))
						} else {
							requireCanonical(t, "admin merged", got, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesCollapsed: 1, KeysMoved: int64(len(sc.FromKeys))})
						}
						requireSnapshot(t, "other owner", bulkSnapshot(t, ctx, d, other, sc.IntoKeys[0]), before)
						// A well-formed unknown target creates no owner; owners stays byte-identical.
						owners := testkit.TopicRequest{Op: testkit.TopicOpOwners}
						was := d.Topic(t, ctx, owners, d.Admin())
						req.Owner = testkit.TopicOwnerArg(testkit.TopicMistypedBotOneOwner)
						for _, r := range d.Topic(t, ctx, req, d.Admin()) {
							requireCanonical(t, "unknown target", r, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth})
						}
						now := d.Topic(t, ctx, owners, d.Admin())
						for _, s := range amSurfaces {
							a, _, _, _ := testkit.TopicCanonical(was[s])
							b, _, _, _ := testkit.TopicCanonical(now[s])
							if a != b {
								t.Error("unknown-target merge created an owner")
							}
						}
					})
				}
			}
			if err := testkit.CheckTopicEquivalence(results); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestTopicAdmin_SemanticHybridTargetAndChains(t *testing.T) {
	t.Parallel()
	d, bot := tsSemanticStart(t, true)
	tg, ctx := matrixTopicTarget(d), topicStepCtx(t)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, key := range []string{"", testkit.TopicSemanticKeyA} {
			t.Run(mode+"/"+key, func(t *testing.T) {
				req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
				if key != "" {
					req.Key = testkit.TopicKeyArg(key)
				}
				own := tg.results(t, ctx, req, bot)
				named := taSearchNaming(req, testkit.RosterBotFresh.Poster)
				for surface, r := range tg.results(t, ctx, named, d.Admin()) {
					taRequireSameSearch(t, surface, r, own[surface])
					if string(r.Output) != string(own[surface].Output) {
						t.Fatal("admin target changed exact page")
					}
				}
				tg.refusal(t, ctx, req, d.Admin(), core.TopicTextOwnerRequired)
				tg.refusal(t, ctx, taSearchNaming(req, testkit.CallerMalformedPosterID), d.Admin(), core.TopicTextOwnerMalformed)
				req.K = testkit.TopicKArg(1)
				ownerPages := d.TopicPages(t, ctx, req, bot, 0, testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI)
				adminPages := d.TopicPages(t, ctx, taSearchNaming(req, testkit.RosterBotFresh.Poster), d.Admin(), 0, testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP)
				if len(ownerPages) < 2 || len(ownerPages) != len(adminPages) {
					t.Fatal("target chain length changed")
				}
				for i := range ownerPages {
					taRequireSameSearch(t, mode, adminPages[i], ownerPages[i])
				}
				cursor := adminPages[0].NextCursor()
				tg.refusal(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(cursor), Owner: testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)}, d.Admin(), core.TopicCursorExclusiveError([]string{"owner"}).Error())
				tg.refusal(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(cursor)}, bot, core.TopicTextAdminCallerRequired)
			})
		}
	}
}
