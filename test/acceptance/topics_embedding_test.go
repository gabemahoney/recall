package acceptance

// Scope: durable current-model recording by first-run and normal serve
// starts, and the one-shot CLI leaving that record empty (SR-11.1).
// The shared process launchers record and validate every Topic transaction.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicsEmbedding_FirstRunRestartAndOneShotCLI(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("fresh state already has Topic model %q", model)
	}
	// Exercise a real write and read without serve. Neither may reconcile.
	ctx := topicStepCtx(t)
	bot := kvBot(d)
	key := testkit.TopicStoreKeys[0].Written
	result, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(key, testkit.TopicAddValueFirst), bot)
	if err != nil {
		t.Fatal(err)
	}
	requireCanonical(t, "one-shot add", result, core.TopicAddResult{Created: true, Outcomes: []string{core.TopicOutcomeAdded}})
	if _, err := testkit.RunCLITopic(ctx, d.CLI, testkit.TopicRequest{Op: testkit.TopicOpUsage}, bot); err != nil {
		t.Fatal(err)
	}
	if model := testkit.TopicCurrentModel(t, d.StateDir); model != "" {
		t.Fatalf("one-shot CLI recorded Topic model %q", model)
	}
	dir := t.TempDir()
	for _, name := range []string{"first run", "normal restart"} {
		srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		testkit.WaitTopicCondition(t, name+" records active Topic model", func() (bool, string) {
			model := testkit.TopicCurrentModel(t, dir)
			return model == fake.ModelID, model
		})
		// Compare with the routed service model, not only the fake's configured id.
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		active, ok := testkit.ReadActiveModelIDFromDB(t, s)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if !ok || testkit.TopicCurrentModel(t, dir) != active {
			t.Fatal("Topic model differs from routed active model")
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
