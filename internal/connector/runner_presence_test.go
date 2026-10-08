package connector_test

// Scope: presence reports through the cycle runner (SR-5.4, SR-2.2,
// SR-4.4): a page's reports (ingest.FetchResult.Presence) are applied
// after every message of the page is stored and before its cursor is
// recorded. A page whose message fails to store, or that the ingest
// gate refuses, applies no report; a report that is refused (gate,
// malformed, another conversation) leaves the cursor, so the page is
// fetched again and its report applied then; a report repeated on a
// later page deletes nothing more. Driven with the testkit scripted
// fake connector (wrapped to attach reports to its pages), test clock
// and ingest gate over a real store, asserting persisted state.
//
// Not here: which items a report deletes (internal/core/
// connector_presence_test.go) and the Slack rescan that sends reports
// (internal/ingest/slack/slackconn).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// presenceFake is the scripted fake whose pages of a conversation each
// carry that conversation's scripted presence reports.
type presenceFake struct {
	*testkit.FakeConnector
	reports map[string][]ingest.PresenceReport
}

func (f *presenceFake) Fetch(ctx context.Context, conversationID, cursor string) (ingest.FetchResult, error) {
	res, err := f.FakeConnector.Fetch(ctx, conversationID, cursor)
	if err == nil {
		res.Presence = f.reports[conversationID]
	}
	return res, err
}

// presenceAt is the time of message n: n minutes after ContractEpoch.
func presenceAt(n int) time.Time { return testkit.ContractEpoch.Add(time.Duration(n) * time.Minute) }

// presenceMsg is message n of convA, posted at presenceAt(n).
func presenceMsg(n int) ingest.Message {
	m := testkit.FakeNewMessage(convA, testkit.ContractMessageID(n), userA, testkit.ContractMessageText)
	m.Timestamp = presenceAt(n)
	return m
}

// presenceReport is a top-level report of convA over the whole seconds
// of messages from to to, naming present.
func presenceReport(from, to int, present ...int) ingest.PresenceReport {
	r := ingest.PresenceReport{
		ConversationID: convA,
		From:           presenceAt(from),
		To:             presenceAt(to).Add(time.Second - time.Nanosecond),
	}
	for _, n := range present {
		r.Present = append(r.Present, testkit.ContractMessageID(n))
	}
	return r
}

// presenceState is what the store holds after a cycle.
type presenceState struct {
	items, fetched int64
	deleteRows     int
	cursor         string
}

func readPresenceState(t *testing.T, rig *testkit.ConnectorRig, r *connector.Runner) presenceState {
	t.Helper()
	st := ingestState(t, r.Instance(), convA)
	return presenceState{
		items:      countItems(t, rig, testkit.ContractInstance),
		fetched:    st.FetchedCount,
		deleteRows: pendingTotal(t, rig, coretype.PendingDeletePropagate),
		cursor:     st.Cursor,
	}
}

// TestCyclePresence_ARefusedPageAppliesNoReportUntilItIsStored: after
// messages 1 and 2 are stored, the source drops message 1 and posts
// message 3; the next page carries message 3 and a report over
// messages 1 and 2 naming 2. Each refused step stores what it says,
// deletes nothing and leaves the cursor; the next clean cycle stores
// the page, applies the report (one delete) and records the cursor; a
// later page repeating the report deletes nothing more.
func TestCyclePresence_ARefusedPageAppliesNoReportUntilItIsStored(t *testing.T) {
	ctx := context.Background()
	id := testkit.ContractMessageID
	report := presenceReport(1, 2, 2)
	otherConversation := report
	otherConversation.ConversationID = convB
	backwards := report
	backwards.From, backwards.To = report.To, report.From

	cases := []struct {
		name    string
		cutAt   string // the message whose external ID cuts the page short
		byGate  bool   // the cut closes the gate instead of failing
		reports []ingest.PresenceReport
		gated   bool
		class   ingest.ErrorClass
		stored  int64 // items after the refused cycle
	}{
		{name: "a message of the page fails to store", cutAt: id(3),
			reports: []ingest.PresenceReport{report}, class: ingest.ClassMalformedSource, stored: 2},
		{name: "the gate refuses a message of the page", cutAt: id(3), byGate: true,
			reports: []ingest.PresenceReport{report}, gated: true, stored: 2},
		{name: "the gate closes while the report is applied", cutAt: id(2), byGate: true,
			reports: []ingest.PresenceReport{report}, gated: true, stored: 3},
		{name: "the report names another conversation",
			reports: []ingest.PresenceReport{otherConversation}, class: ingest.ClassMalformedSource, stored: 3},
		{name: "core refuses the report",
			reports: []ingest.PresenceReport{backwards}, class: ingest.ClassMalformedSource, stored: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			var cutAt string
			externalIDs := func(conv, msg string) (string, error) {
				if msg == cutAt {
					if !tc.byGate {
						return "", ingest.NewError(ingest.ClassMalformedSource, "test: message refused")
					}
					rig.Gate.Close()
				}
				return testkit.FakeExternalID(conv, msg), nil
			}
			fake := &presenceFake{
				FakeConnector: testkit.NewFakeConnector(testkit.WithFakeExternalIDs(externalIDs)),
				reports:       map[string][]ingest.PresenceReport{},
			}
			fake.SetConversations(testkit.FakeConversation(convA))
			fake.Append(presenceMsg(1), presenceMsg(2))
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			r.Cycle(ctx)
			stored := presenceState{items: 2, fetched: 2, cursor: testkit.FakeCursor(2)}
			if got := readPresenceState(t, rig, r); got != stored {
				t.Fatalf("precondition: state %+v, want %+v", got, stored)
			}

			fake.Append(presenceMsg(3))
			fake.reports[convA] = tc.reports
			cutAt = tc.cutAt
			rep := r.Cycle(ctx)
			cutAt = ""
			rig.Gate.Open()
			if rep.Gated != tc.gated {
				t.Fatalf("report Gated = %v, want %v", rep.Gated, tc.gated)
			}
			if got := ingest.ClassOf(rep.ConversationErrors[convA]); got != tc.class {
				t.Fatalf("conversation error class %q (%v), want %q", got, rep.ConversationErrors[convA], tc.class)
			}
			refused := presenceState{items: tc.stored, fetched: tc.stored, cursor: testkit.FakeCursor(2)}
			if got := readPresenceState(t, rig, r); got != refused || rep.PresenceDeleted != 0 {
				t.Fatalf("refused page: state %+v, presence deleted %d; want %+v and none", got, rep.PresenceDeleted, refused)
			}

			fake.reports[convA] = []ingest.PresenceReport{report}
			rep = r.Cycle(ctx)
			applied := presenceState{items: 3, fetched: 2, deleteRows: 1, cursor: testkit.FakeCursor(3)}
			if got := readPresenceState(t, rig, r); got != applied || rep.PresenceDeleted != 1 || len(rep.ConversationErrors) != 0 {
				t.Fatalf("clean page: state %+v, presence deleted %d, errors %v; want %+v, 1, none",
					got, rep.PresenceDeleted, rep.ConversationErrors, applied)
			}

			rep = r.Cycle(ctx) // an empty page repeating the report
			if got := readPresenceState(t, rig, r); got != applied || rep.PresenceDeleted != 0 {
				t.Fatalf("repeated report: state %+v, presence deleted %d; want %+v and none", got, rep.PresenceDeleted, applied)
			}
		})
	}
}

// TestCyclePresence_AppliedAfterThePagesMessagesAreStored: a report
// covering a message of its own page that it does not name deletes that
// message, which is only possible once the page's messages are stored.
func TestCyclePresence_AppliedAfterThePagesMessagesAreStored(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := &presenceFake{FakeConnector: testkit.NewFakeConnector(), reports: map[string][]ingest.PresenceReport{}}
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.Append(presenceMsg(1), presenceMsg(2))
	fake.reports[convA] = []ingest.PresenceReport{presenceReport(1, 2, 1)}
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	rep := r.Cycle(ctx)
	want := presenceState{items: 2, fetched: 1, deleteRows: 1, cursor: testkit.FakeCursor(2)}
	if got := readPresenceState(t, rig, r); got != want || rep.PresenceDeleted != 1 {
		t.Fatalf("state %+v, presence deleted %d; want %+v, 1", got, rep.PresenceDeleted, want)
	}
}
