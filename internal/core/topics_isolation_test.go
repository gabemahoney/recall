package core_test

// Scope: the in-process isolation script (SR-17.6's isolation rule, II-7,
// SR-2.3; the script starts with add and usage). Bot A runs the shared script
// (testkit.TopicIsolationBotAScript) in two fresh deployments, as itself: one
// where bot B's data (testkit.TopicIsolationBotBScript) was written first,
// through core add, and one without it. Every response is recorded and the two
// transcripts must be byte for byte the same (results, usage and error texts;
// nothing is masked, Topic responses carry no request id); each response must
// also be the one the script states, so a path that read another owner in both
// runs the same way still fails. A core path that reads bot B's rows (a cap
// check counting both owners, a by-value lookup or key fold across owners)
// fails a step here.
//
// Both core forms run. The acceptance isolation test runs the same script
// over the surfaces; the script lives in testkit so neither copies it.
//
// Not here: the per-operation behaviour of add and usage
// (topics_ops_test.go) and the store's own owner scoping (internal/store).

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// isoRunTIS runs script as owner on form index form of fx and returns the
// transcript, a line per step, checking each response against the script.
func isoRunTIS(t *testing.T, fx *topicFixtureTI, d core.Deployment, form int, owner string, script []testkit.TopicIsolationStep) []string {
	t.Helper()
	ctx := context.Background()
	caller := core.DeclareCaller(owner)
	var transcript []string
	for _, step := range script {
		var opts []core.TopicOption
		if step.Caps != nil {
			opts = append(opts, capOptTO(*step.Caps))
		}
		var line string
		switch step.Op {
		case testkit.TopicIsolationAdd:
			res, err := addFormsTO[form].add(ctx, fx, d, testkit.CoreTopicAddRequest(caller, step.Key, step.Items...), opts...)
			switch {
			case step.WantRefusal != nil:
				if err == nil || !errorsIsTopicTIS(err, step.WantRefusal) {
					t.Errorf("%s: err %v, result %+v, want exactly %q", step.Name, err, res, step.WantRefusal.Error())
				}
			case err != nil:
				t.Errorf("%s: %v, want it accepted", step.Name, err)
			case res.Created != step.WantCreated || !slices.Equal(res.Outcomes, step.WantOutcomes):
				t.Errorf("%s: created %v outcomes %v, want %v and %v", step.Name, res.Created, res.Outcomes, step.WantCreated, step.WantOutcomes)
			}
			// A staged add settles before the next step is read (see the
			// script's header): no stage may still be staging.
			testkit.WaitTopicCondition(t, "no stage in staging after "+step.Name, func() (bool, string) {
				staged := testkit.TopicStagedWrite(t, fx.h.StateDir)
				return !staged, fmt.Sprintf("a stage in staging: %v", staged)
			})
			if err != nil {
				tier, _ := core.TopicErrorTier(err)
				line = fmt.Sprintf("refused tier=%d text=%q", tier, err.Error())
			} else {
				line = fmt.Sprintf("created=%v outcomes=%v", res.Created, res.Outcomes)
			}
		case testkit.TopicIsolationUsage:
			res, err := topicFormsTI[form].usage(ctx, fx, d, core.TopicRequest{Caller: caller}, opts...)
			switch {
			case err != nil:
				t.Errorf("%s: %v", step.Name, err)
			case res.TopicsUsed != step.WantTopics || res.ValuesUsed != step.WantValues:
				t.Errorf("%s: usage %+v, want %d Topics and %d values", step.Name, res, step.WantTopics, step.WantValues)
			}
			line = fmt.Sprintf("%+v err=%v", res, err)
		default:
			t.Fatalf("%s: unknown operation %d", step.Name, step.Op)
		}
		transcript = append(transcript, step.Name+": "+line)
	}
	return transcript
}

// errorsIsTopicTIS is exact equality of a Topic error: tier and text.
func errorsIsTopicTIS(err error, want *core.TopicError) bool {
	tier, ok := core.TopicErrorTier(err)
	return ok && tier == want.Tier() && err.Error() == want.Error()
}

// TestTopicsIsolation_BotAResponsesIgnoreBotB: see the file comment. Bot B's
// own script is checked against its stated responses as it is written, and
// bot B's usage is read again after bot A's run, so bot A's steps are shown
// not to have touched bot B either.
func TestTopicsIsolation_BotAResponsesIgnoreBotB(t *testing.T) {
	secrets := topicSecretsTI(t)
	botA, botB := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
	scriptA, scriptB := testkit.TopicIsolationBotAScript(), testkit.TopicIsolationBotBScript()
	if botA == botB {
		t.Fatalf("premise: the two bots are one owner")
	}
	fresh := func(t *testing.T) (*topicFixtureTI, core.Deployment) {
		t.Helper()
		fx := loadTopicFixtureTI(t, secrets, false)
		testkit.RecordTopicTx(t, fx.h.Store)
		testkit.LogTopicTxToFile(t) // the state-directory form's own handles
		return fx, fx.enforcedTI(t)
	}
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			withoutFx, withoutD := fresh(t)
			without := isoRunTIS(t, withoutFx, withoutD, form, botA, scriptA)

			withFx, withD := fresh(t)
			isoRunTIS(t, withFx, withD, form, botB, scriptB)
			with := isoRunTIS(t, withFx, withD, form, botA, scriptA)

			if len(with) != len(scriptA) || len(without) != len(scriptA) {
				t.Fatalf("transcripts have %d and %d lines, want %d each", len(with), len(without), len(scriptA))
			}
			for i := range scriptA {
				if with[i] != without[i] {
					t.Errorf("step %q differs with bot B's data written first:\n with:    %s\n without: %s", scriptA[i].Name, with[i], without[i])
				}
			}
			if strings.Join(with, "\n") != strings.Join(without, "\n") {
				t.Errorf("the transcripts are not byte for byte the same")
			}

			// Bot B's usage is still its own after bot A's run.
			after := isoRunTIS(t, withFx, withD, form, botB, scriptB[len(scriptB)-1:])
			if len(after) != 1 {
				t.Fatalf("premise: bot B's usage step ran %d times", len(after))
			}
		})
	}
}
