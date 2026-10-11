package acceptance

// Admin Topic writes over the real binaries (Topics SRD SR-1.4 part, AD-2
// add, AD-5; Epic 6b): `recall topic add` as a one-shot CLI child and
// recall_topic_add over a real `recall serve`, the admin secret generated at
// run time and declared only through testkit.CallerEnv (MatrixDeployment.Admin).
// Later Epics add the admin rows of remove, delete, alias and merge here.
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
// Each case runs once per surface, on its own deployment (a state-changing
// add run on both surfaces of one deployment would find the first call's
// Topic). The CLI deployment is never started as a server.
//
// Not here: the refusal of a non-admin naming `owner` and admin naming none
// (topics_identity_test.go), error-text identity across caller kinds, and the
// redaction of the admin secret (secrets_never_exposed_test.go).

import (
	"context"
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
