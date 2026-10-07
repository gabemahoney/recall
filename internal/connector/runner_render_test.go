package connector_test

// Scope: the cycle runner and a connector's optional render step
// (ingest.MessageRenderer; SR-4.2, SR-5.5), driven with testkit's
// scripted fake connector and FakeRenderer over a real store: the
// runner hands a connector's render step to core, which runs it once
// per new message and per raw-text change and never for a re-delivery
// whose raw text is unchanged, also after the mentioned poster's
// rename; a connector without one (the fake, the JSONL connector)
// stores the default text; a render error fails that conversation
// only, leaving its cursor and page marks, and the refetched page
// renders only what was not stored.
//
// Not here: the render rules message by message
// (internal/core/connector_render_test.go) and the Slack render step
// (internal/ingest/slack/slackconn).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/testkit"
)

// storedText returns a stored message's text, fataling when there is
// none.
func storedText(t *testing.T, rig *testkit.ConnectorRig, conv, msg string) string {
	t.Helper()
	d, err := rig.Handle.Store.LookupConnectorItem(context.Background(), testkit.ContractInstance, testkit.FakeExternalID(conv, msg))
	if err != nil {
		t.Fatalf("stored item %s: %v", msg, err)
	}
	return d.Text
}

// renderedIDs returns the IDs of the messages rendered since the last
// call, in order.
func renderedIDs(r *testkit.FakeRenderer) []string {
	ids := []string{}
	for _, m := range r.TakeRenders() {
		ids = append(ids, m.ID)
	}
	return ids
}

func expectRendered(t *testing.T, step string, r *testkit.FakeRenderer, want ...string) {
	t.Helper()
	got := renderedIDs(r)
	if len(got) != len(want) {
		t.Fatalf("%s: rendered %v, want %v", step, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: rendered %v, want %v", step, got, want)
		}
	}
}

// TestCycle_RenderStepRunsOnlyForNewOrChangedMessages: the runner wires
// a rendering connector's step into core. Each new message is rendered
// once and stores the rendered text. After the mentioned poster is
// renamed, an unchanged re-delivery is neither rendered nor an edit,
// while a raw-text edit is rendered with the new name and propagated;
// a cycle with nothing new renders nothing.
func TestCycle_RenderStepRunsOnlyForNewOrChangedMessages(t *testing.T) {
	ctx := context.Background()
	id := testkit.ContractMessageID
	rig := testkit.NewConnectorRig(t)
	r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
	fake := testkit.NewFakeRenderingConnector(r)
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake.FakeConnector, convA, userA, 1, 3)
	run := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})

	run.Cycle(ctx)
	expectRendered(t, "first cycle", r, id(1), id(2), id(3))
	for i := 1; i <= 3; i++ {
		if got, want := storedText(t, rig, convA, id(i)), testkit.FakeRenderedText(testkit.ContractMessageTextOther, testkit.ContractNameA); got != want {
			t.Fatalf("message %d stored %q, want the rendered %q", i, got, want)
		}
	}

	r.SetRender(testkit.FakeRenderMention(testkit.ContractNameB))
	fake.Append(
		testkit.FakeNewMessage(convA, id(1), userA, testkit.ContractMessageTextOther), // unchanged re-delivery
		testkit.FakeEditMessage(convA, id(2), testkit.ContractMessageTextEdited),
	)
	rep := run.Cycle(ctx)
	expectRendered(t, "cycle after the rename", r, id(2))
	if rep.Messages[core.MessageUnchanged] != 1 || rep.Messages[core.MessageEdited] != 1 {
		t.Fatalf("outcomes %v, want one unchanged and one edited", rep.Messages)
	}
	if n := pendingTotal(t, rig, coretype.PendingEditPropagate); n != 1 {
		t.Fatalf("edit-propagate rows = %d, want 1 (the raw-text edit only)", n)
	}
	w, err := propagate.NewEditWorker(propagate.Options{Store: rig.Handle.Store})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	if _, err := w.Drain(ctx); err != nil {
		t.Fatalf("edit Drain: %v", err)
	}
	if got, want := storedText(t, rig, convA, id(1)), testkit.FakeRenderedText(testkit.ContractMessageTextOther, testkit.ContractNameA); got != want {
		t.Fatalf("re-delivered message stored %q, want its first rendering %q", got, want)
	}
	if got, want := storedText(t, rig, convA, id(2)), testkit.FakeRenderedText(testkit.ContractMessageTextEdited, testkit.ContractNameB); got != want {
		t.Fatalf("edited message stored %q, want the re-rendered %q", got, want)
	}

	run.Cycle(ctx)
	expectRendered(t, "cycle with nothing new", r)
}

// TestCycle_NoRenderStepStoresTheDefaultText: the plain fake connector
// and the JSONL connector have no render step, so the runner wires
// none and a message stores its raw text, byte for byte.
func TestCycle_NoRenderStepStoresTheDefaultText(t *testing.T) {
	fake := testkit.NewFakeConnector()
	conns := []struct {
		name string
		conn ingest.Connector
	}{
		{"fake", fake},
		{"jsonl", (*jsonl.Connector)(nil)},
	}
	for _, c := range conns {
		if _, ok := c.conn.(ingest.MessageRenderer); ok {
			t.Fatalf("the %s connector has a render step; its stored text would change", c.name)
		}
	}

	rig := testkit.NewConnectorRig(t)
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.Append(testkit.FakeNewMessage(convA, testkit.ContractMessageNative, userA, testkit.ContractMessageText))
	newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour}).Cycle(context.Background())
	if got := storedText(t, rig, convA, testkit.ContractMessageNative); got != testkit.ContractMessageText {
		t.Fatalf("stored %q, want the raw text %q", got, testkit.ContractMessageText)
	}
}

// renderingTrackingFake is the thread-tracking fake with a render
// step, so a render error's effect on page marks is visible.
type renderingTrackingFake struct {
	*threadTrackingFake
	*testkit.FakeRenderer
}

// TestCycle_RenderErrorFailsTheConversationAndLeavesItsCursorAndMarks:
// a render error on a page's second message fails that conversation
// with the error's class, after the first message was stored; the
// page's cursor and thread marks are not recorded, and the other
// conversation carries on. The next cycle refetches the page, renders
// only the message not stored, and records the cursor and marks.
func TestCycle_RenderErrorFailsTheConversationAndLeavesItsCursorAndMarks(t *testing.T) {
	ctx := context.Background()
	id := testkit.ContractMessageID
	cause := ingest.NewError(ingest.ClassSourceUnavailable, "test: render failed")
	rendered := testkit.FakeRenderMention(testkit.ContractNameA)
	failing := func(m ingest.Message) (string, error) {
		if m.ID == id(2) {
			return "", cause
		}
		return rendered(m)
	}
	rig := testkit.NewConnectorRig(t)
	r := testkit.NewFakeRenderer(failing)
	fake := &renderingTrackingFake{
		threadTrackingFake: &threadTrackingFake{
			FakeConnector: testkit.NewFakeConnector(),
			marks: map[string][]ingest.ThreadMark{"": {{
				RootID: id(1), RootTime: testkit.ContractEpoch,
				LatestReplyID: id(2), LatestReplyTime: testkit.ContractEpoch.Add(time.Second),
			}}},
		},
		FakeRenderer: r,
	}
	fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
	appendMessages(fake.FakeConnector, convA, userA, 1, 2) // one page
	appendMessages(fake.FakeConnector, convB, userB, 3, 1)
	run := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := run.Instance()

	rep := run.Cycle(ctx)
	if got := ingest.ClassOf(rep.ConversationErrors[convA]); got != ingest.ClassSourceUnavailable || len(rep.ConversationErrors) != 1 {
		t.Fatalf("conversation errors %v, want only A with %q", rep.ConversationErrors, ingest.ClassSourceUnavailable)
	}
	if st := ingestState(t, ci, convA); st.Cursor != "" || st.LastErrorClass != string(ingest.ClassSourceUnavailable) || st.FetchedCount != 1 {
		t.Fatalf("conversation A state %+v, want no cursor, the render error's class and only the first message fetched", st)
	}
	if got := trackedRoots(t, fake.threadTrackingFake, convA); len(got) != 0 {
		t.Fatalf("marks = %v, want none: the page was not stored whole", got)
	}
	if _, err := rig.Handle.Store.LookupConnectorItem(ctx, testkit.ContractInstance, testkit.FakeExternalID(convA, id(2))); err == nil {
		t.Fatalf("the message whose render failed was stored")
	}
	if st := ingestState(t, ci, convB); st.LastErrorClass != "" || st.FetchedCount != 1 {
		t.Fatalf("conversation B state %+v, want synced with no error", st)
	}

	r.SetRender(rendered)
	r.TakeRenders()
	rep = run.Cycle(ctx)
	if len(rep.ConversationErrors) != 0 {
		t.Fatalf("recovery cycle errors %v", rep.ConversationErrors)
	}
	expectRendered(t, "recovery cycle", r, id(2))
	if st := ingestState(t, ci, convA); st.Cursor != testkit.FakeCursor(2) || st.LastErrorClass != "" || st.FetchedCount != 2 {
		t.Fatalf("conversation A state after recovery %+v, want caught up at %q with no error", st, testkit.FakeCursor(2))
	}
	if got := trackedRoots(t, fake.threadTrackingFake, convA); len(got) != 1 || got[0] != id(1) {
		t.Fatalf("marks after recovery = %v, want [%s]", got, id(1))
	}
	if got, want := storedText(t, rig, convA, id(2)), testkit.FakeRenderedText(testkit.ContractMessageTextOther, testkit.ContractNameA); got != want {
		t.Fatalf("recovered message stored %q, want the rendered %q", got, want)
	}
}
