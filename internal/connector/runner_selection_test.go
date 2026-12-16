package connector_test

// Scope: the cycle runner's conversation listings, driven with the testkit
// scripted fake connector and test clock over a real store:
//
//   - deselection: a conversation a successful listing omits is no
//     longer included, gets no membership refresh or fetch, keeps every
//     stored row while its snapshot ages, and, listed again, resumes
//     from its stored cursor with nothing duplicated;
//   - a failed listing changes no included flag;
//   - a conversation the connector never lists leaves no record.
//
// Not here: read-path membership freshness (internal/store), JSONL
// deselection end to end (test/acceptance/jsonl_connector_test.go), and
// cycle order or explicit exhaustive purge (runner_test.go).

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// convRow returns the stored conversation conv of ci, fataling when it
// has none.
func convRow(t *testing.T, ci *core.ConnectorInstance, conv string) core.ConnectorConversation {
	t.Helper()
	cs, err := ci.Conversations(context.Background())
	if err != nil {
		t.Fatalf("Conversations: %v", err)
	}
	for _, c := range cs {
		if c.NativeID == conv {
			return c
		}
	}
	t.Fatalf("no stored conversation %s in %+v", conv, cs)
	return core.ConnectorConversation{}
}

// includedFlags returns every stored conversation of ci as native ID ->
// included.
func includedFlags(t *testing.T, ci *core.ConnectorInstance) map[string]bool {
	t.Helper()
	cs, err := ci.Conversations(context.Background())
	if err != nil {
		t.Fatalf("Conversations: %v", err)
	}
	out := make(map[string]bool, len(cs))
	for _, c := range cs {
		out[c.NativeID] = c.Included
	}
	return out
}

// convItems returns conv's stored items, oldest first.
func convItems(t *testing.T, rig *testkit.ConnectorRig, conv string) []coretype.Item {
	t.Helper()
	items, err := rig.Handle.Store.ListItemsChronological(context.Background(), testkit.ContractInstance, conv)
	if err != nil {
		t.Fatalf("ListItemsChronological(%s): %v", conv, err)
	}
	return items
}

// callsOf returns the Membership and Fetch calls of conv among calls.
func callsOf(calls []testkit.FakeCall, conv string) []testkit.FakeCall {
	var out []testkit.FakeCall
	for _, c := range calls {
		if c.ConversationID == conv {
			out = append(out, c)
		}
	}
	return out
}

// TestCycle_DroppedConversationIsDeselectedThenResumesWhenRelisted: a
// conversation a successful listing omits is no longer included, gets
// no membership refresh or fetch (messages and member changes that
// arrive meanwhile are not read), and keeps its conversation row, items,
// membership rows, snapshot, ingest state and posters unchanged; its
// snapshot age keeps growing while it is omitted. Listed again, it is
// included, refreshed, and fetched from its stored cursor, storing only
// what arrived meanwhile.
func TestCycle_DroppedConversationIsDeselectedThenResumesWhenRelisted(t *testing.T) {
	ctx := context.Background()
	userC := testkit.ContractPosterNativeThird
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userA}, Complete: true})
	fake.SetMembership(convB, ingest.MembershipReport{Members: []string{userB}, Complete: true})
	fake.SetPosterReports(ingest.PosterReport{ID: userB, Name: testkit.ContractNameB})
	appendMessages(fake, convA, userA, 10, 1)
	appendMessages(fake, convB, userB, 1, 3) // two pages
	// No full poster refresh (which re-reports every poster, B's member
	// too) within the test.
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour, PosterRefreshPeriod: time.Hour})
	ci := r.Instance()
	// The second cycle refreshes the posters the first observed, so no
	// poster refresh is pending when B is dropped.
	r.Cycle(ctx)
	r.Cycle(ctx)
	t0 := rig.Clock.Now()

	type rows struct {
		conv     core.ConnectorConversation
		items    []coretype.Item
		members  []core.Membership
		snapshot core.MembershipSnapshot
		state    core.ConnectorIngestState
		poster   core.Poster
	}
	read := func() rows {
		t.Helper()
		ms, err := ci.Memberships(ctx, convB)
		if err != nil {
			t.Fatalf("Memberships: %v", err)
		}
		snap, ok, err := ci.MembershipSnapshot(ctx, convB)
		if err != nil || !ok {
			t.Fatalf("MembershipSnapshot: ok %v, err %v", ok, err)
		}
		p, ok, err := ci.Poster(ctx, userB)
		if err != nil || !ok {
			t.Fatalf("Poster: ok %v, err %v", ok, err)
		}
		return rows{convRow(t, ci, convB), convItems(t, rig, convB), ms, snap, ingestState(t, ci, convB), p}
	}
	before := read()
	if !before.conv.Included || len(before.items) != 3 || before.state.Cursor != testkit.FakeCursor(3) || !before.snapshot.LastSuccessfulAt.Equal(t0) {
		t.Fatalf("B before the drop: %+v, want included, 3 items, caught up at %q, snapshot at %v", before, testkit.FakeCursor(3), t0)
	}

	// B is dropped; a message and a member arrive there meanwhile.
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake, convB, userB, 4, 2)
	fake.SetMembership(convB, ingest.MembershipReport{Members: []string{userB, userC}, Complete: true})
	steps := []struct {
		name string
		at   time.Duration // since t0
	}{
		{"first cycle after the drop", 10 * time.Minute},
		{"still omitted in a later cycle", 20 * time.Minute},
	}
	for _, s := range steps {
		rig.Clock.Advance(t0.Add(s.at).Sub(rig.Clock.Now()))
		fake.TakeCalls()
		rep := r.Cycle(ctx)
		if !reflect.DeepEqual(rep.Conversations, []string{convA}) {
			t.Fatalf("%s: cycle conversations %v, want only A", s.name, rep.Conversations)
		}
		if got := callsOf(fake.TakeCalls(), convB); len(got) != 0 {
			t.Fatalf("%s: calls for B %+v, want none", s.name, got)
		}
		after := read()
		if after.conv.Included {
			t.Fatalf("%s: B still included", s.name)
		}
		after.conv.Included = true
		if !reflect.DeepEqual(after, before) {
			t.Fatalf("%s: B's rows changed\n got: %+v\nwant: %+v", s.name, after, before)
		}
		if age := rig.Clock.Now().Sub(after.snapshot.LastSuccessfulAt); age != s.at {
			t.Fatalf("%s: B's snapshot age %v, want %v", s.name, age, s.at)
		}
	}

	// Listed again.
	fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
	rig.Clock.Advance(time.Minute)
	fake.TakeCalls()
	rep := r.Cycle(ctx)
	if !includedFlags(t, ci)[convB] {
		t.Fatalf("B not included after it was listed again")
	}
	want := []testkit.FakeCall{callMember(convB), callFetch(convB, 3)}
	if got := callsOf(fake.TakeCalls(), convB); !reflect.DeepEqual(got, want) {
		t.Fatalf("calls for relisted B\n got: %+v\nwant: %+v (refresh, then fetch from the stored cursor)", got, want)
	}
	if rep.Messages[core.MessageCreated] != 2 || rep.Messages[core.MessageUnchanged] != 0 {
		t.Fatalf("relisted cycle outcomes %v, want the 2 new messages created, nothing re-delivered", rep.Messages)
	}
	if st := ingestState(t, ci, convB); len(convItems(t, rig, convB)) != 5 || st.FetchedCount != 5 || st.Cursor != testkit.FakeCursor(5) {
		t.Fatalf("relisted B: %d items, state %+v; want 5 items, 5 fetched, cursor %q", len(convItems(t, rig, convB)), st, testkit.FakeCursor(5))
	}
	if got := testkit.MemberRows(t, ci, convB); !reflect.DeepEqual(got, map[string]bool{userB: true, userC: true}) {
		t.Fatalf("relisted B's members %v, want the meanwhile joiner refreshed in", got)
	}
}

// TestCycle_FailedListingChangesNoIncludedFlag: when Conversations
// fails, the cycle fails instance-wide and no conversation's included
// flag changes, though the scripted list would have flipped both; no
// membership or fetch call is made. The next good listing applies.
func TestCycle_FailedListingChangesNoIncludedFlag(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := r.Instance()
	r.Cycle(ctx)
	fake.SetConversations(testkit.FakeConversation(convA))
	r.Cycle(ctx)
	flags := map[string]bool{convA: true, convB: false}
	if got := includedFlags(t, ci); !reflect.DeepEqual(got, flags) {
		t.Fatalf("flags before the failure %v, want %v", got, flags)
	}

	fake.SetConversations(testkit.FakeConversation(convB))
	fake.SetError(testkit.FakeOpConversations, "", ingest.NewError(ingest.ClassSourceUnavailable, ""))
	fake.TakeCalls()
	rep := r.Cycle(ctx)
	wantCalls := []testkit.FakeCall{callStart, callConvs, callEnd}
	if got := fake.TakeCalls(); !reflect.DeepEqual(got, wantCalls) {
		t.Fatalf("calls\n got: %+v\nwant: %+v", got, wantCalls)
	}
	if got := ingest.ClassOf(rep.InstanceError); !rep.Aborted || got != ingest.ClassSourceUnavailable {
		t.Fatalf("report aborted %v with class %q (%v), want aborted with %q", rep.Aborted, got, rep.InstanceError, ingest.ClassSourceUnavailable)
	}
	if h := health(t, ci); h.State != string(ingest.ClassSourceUnavailable) {
		t.Fatalf("health %q, want %q", h.State, ingest.ClassSourceUnavailable)
	}
	if got := includedFlags(t, ci); !reflect.DeepEqual(got, flags) {
		t.Fatalf("flags after the failed listing %v, want unchanged %v", got, flags)
	}

	fake.SetError(testkit.FakeOpConversations, "", nil)
	r.Cycle(ctx)
	if got, want := includedFlags(t, ci), map[string]bool{convA: false, convB: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("flags after the next good listing %v, want %v", got, want)
	}
}

// TestCycle_NeverListedConversationLeavesNoRecord: a conversation the
// connector never lists, though it holds members and messages, is never
// asked for either, and leaves no conversation, snapshot, membership,
// item or poster record (its only member and author is unknown to
// recall).
func TestCycle_NeverListedConversationLeavesNoRecord(t *testing.T) {
	ctx := context.Background()
	excluded, userD := testkit.ContractConversationNativeExcluded, testkit.ContractPosterNativeFourth
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userA}, Complete: true})
	fake.SetMembership(excluded, ingest.MembershipReport{Members: []string{userD}, Complete: true})
	appendMessages(fake, convA, userA, 1, 1)
	appendMessages(fake, excluded, userD, 2, 1)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := r.Instance()
	for cycle := 1; cycle <= 2; cycle++ {
		rig.Clock.Advance(time.Minute)
		r.Cycle(ctx)
	}

	if got := callsOf(fake.TakeCalls(), excluded); len(got) != 0 {
		t.Fatalf("calls for the never-listed conversation %+v, want none", got)
	}
	if got := includedFlags(t, ci); !reflect.DeepEqual(got, map[string]bool{convA: true}) {
		t.Fatalf("stored conversations %v, want only A", got)
	}
	if snap, ok, err := ci.MembershipSnapshot(ctx, excluded); err != nil || ok {
		t.Fatalf("snapshot of the never-listed conversation %+v (ok %v, err %v), want none", snap, ok, err)
	}
	if got := testkit.MemberRows(t, ci, excluded); len(got) != 0 {
		t.Fatalf("membership rows of the never-listed conversation %v, want none", got)
	}
	if got := convItems(t, rig, excluded); len(got) != 0 {
		t.Fatalf("items of the never-listed conversation %+v, want none", got)
	}
	if got, err := ci.KnownPosters(ctx); err != nil || !reflect.DeepEqual(got, []string{userA}) {
		t.Fatalf("posters %v (err %v), want only A's member and author", got, err)
	}
}
