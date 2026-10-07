package core_test

// Scope: presence-derived deletes at the connector core
// (ConnectorInstance.ApplyPresence, SR-5.4, SR-2.2, SR-4.4) through the
// real store: which stored items a source-neutral presence report
// (ingest.PresenceReport) deletes, and that each goes through the
// message path's delete. Every case asserts persisted state: the
// delete-propagate rows, each conversation's fetched count, and the
// items left once the real delete worker has drained.
//
//   - a top-level range deletes the absent roots and top-level messages
//     inside it, never a reply, and nothing outside the range, in
//     another conversation or in another instance;
//   - a thread range deletes only its root's absent replies inside the
//     range, never the root and never another root's replies, also
//     with nothing present;
//   - the whole-second rule: an item whose stored second straddles a
//     range bound is never deleted;
//   - one delete-propagate row and the fetched count down by one per
//     deleted item, the item gone from lexical search once propagated,
//     and a repeated report changing nothing;
//   - the ingest gate refusing deletes nothing; once it admits, the
//     same report deletes;
//   - an invalid report deletes nothing.
//
// Not here: Epic 9's own delete, edit and idempotency rules
// (connector_messages_test.go), the runner's page order for presence
// reports (internal/connector/runner_presence_test.go), the store's
// candidate query itself (internal/store/connector_presence_test.go)
// and the Slack rescan that sends the reports
// (internal/ingest/slack/slackconn). The msgEnv helpers come from
// connector_messages_test.go, threadMsg and threadAt from
// connector_threads_test.go.

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// presenceEnv is the presence fixture: the primary instance with the
// primary and other conversations, and the other instance with the
// primary conversation, each holding stored messages (presenceStored).
type presenceEnv struct {
	*msgEnv
	other *core.ConnectorInstance
}

// presenceKey names one stored message of the fixture.
type presenceKey struct {
	instance, conv string
	n              int
}

func (k presenceKey) String() string {
	return k.instance + "/" + testkit.FakeExternalID(k.conv, testkit.ContractMessageID(k.n))
}

const (
	pInst  = testkit.ContractInstance
	pOther = testkit.ContractInstanceOther
	pConv  = testkit.ContractConversationNative
	pConvB = testkit.ContractConversationNativeOther
)

// presenceStored is every message the fixture stores. In the primary
// instance's primary conversation: 1, 4 and 8 are top-level messages,
// 2 is the root of replies 3 and 5, and 6 the root of reply 7. The
// other conversation and the other instance hold top-level 1 and 4.
// Message n is posted at threadAt(n).
var presenceStored = []presenceKey{
	{pInst, pConv, 1}, {pInst, pConv, 2}, {pInst, pConv, 3}, {pInst, pConv, 4},
	{pInst, pConv, 5}, {pInst, pConv, 6}, {pInst, pConv, 7}, {pInst, pConv, 8},
	{pInst, pConvB, 1}, {pInst, pConvB, 4},
	{pOther, pConv, 1}, {pOther, pConv, 4},
}

// presenceRoots maps each reply of the fixture to its root.
var presenceRoots = map[int]int{3: 2, 5: 2, 7: 6}

func newPresenceEnv(t *testing.T) *presenceEnv {
	t.Helper()
	e := threadEnv(t, testkit.FakeConversation(pConv), testkit.FakeConversation(pConvB))
	other := e.rig.Instance(t, pOther)
	if err := other.SyncConversations(context.Background(), []ingest.Conversation{testkit.FakeConversation(pConv)}); err != nil {
		t.Fatalf("SyncConversations(%s): %v", pOther, err)
	}
	p := &presenceEnv{msgEnv: e, other: other}
	for _, k := range presenceStored {
		m := threadMsg(k.conv, k.n, presenceRoots[k.n])
		if k == (presenceKey{pInst, pConv, 1}) {
			// The one item with this token, so lexical search finds
			// exactly it.
			m.Text = testkit.ContractMessageTextEdited
		}
		out, err := p.instance(k.instance).ApplyMessage(context.Background(), testkit.FakeExternalID(k.conv, m.ID), m)
		if err != nil || out != core.MessageCreated {
			t.Fatalf("store %s: %q, %v; want created", k, out, err)
		}
	}
	return p
}

func (p *presenceEnv) instance(name string) *core.ConnectorInstance {
	if name == pOther {
		return p.other
	}
	return p.ci
}

// apply applies rep on the named instance and returns what it deleted.
func (p *presenceEnv) apply(instance string, rep ingest.PresenceReport) int {
	p.t.Helper()
	n, err := p.instance(instance).ApplyPresence(context.Background(), rep)
	if err != nil {
		p.t.Fatalf("ApplyPresence(%+v): %v", rep, err)
	}
	return n
}

// fetchedCounts returns the fetched count of each fixture conversation.
func (p *presenceEnv) fetchedCounts() map[presenceKey]int64 {
	p.t.Helper()
	out := map[presenceKey]int64{}
	for _, k := range []presenceKey{{pInst, pConv, 0}, {pInst, pConvB, 0}, {pOther, pConv, 0}} {
		st, err := p.instance(k.instance).IngestState(context.Background(), k.conv)
		if err != nil {
			p.t.Fatalf("IngestState(%s %s): %v", k.instance, k.conv, err)
		}
		out[k] = st.FetchedCount
	}
	return out
}

// remaining returns the fixture messages still stored, sorted.
func (p *presenceEnv) remaining() []string {
	p.t.Helper()
	var out []string
	for _, k := range presenceStored {
		ext := testkit.FakeExternalID(k.conv, testkit.ContractMessageID(k.n))
		_, err := p.rig.Handle.Store.LookupItemByExternalID(context.Background(), k.instance, ext)
		switch {
		case err == nil:
			out = append(out, k.String())
		case !errors.Is(err, store.ErrNotFound):
			p.t.Fatalf("LookupItemByExternalID(%s): %v", k, err)
		}
	}
	sort.Strings(out)
	return out
}

// without returns the fixture's stored messages less gone, sorted.
func without(gone []presenceKey) []string {
	drop := map[presenceKey]bool{}
	for _, k := range gone {
		drop[k] = true
	}
	var out []string
	for _, k := range presenceStored {
		if !drop[k] {
			out = append(out, k.String())
		}
	}
	sort.Strings(out)
	return out
}

func ids(ns ...int) []string {
	out := make([]string, 0, len(ns))
	for _, n := range ns {
		out = append(out, testkit.ContractMessageID(n))
	}
	return out
}

// span is a report of conv over the whole seconds of messages from to
// to, aligned as a connector aligns them: From on the start of
// threadAt(from)'s second, To one nanosecond before the end of
// threadAt(to)'s.
func span(conv string, from, to int, present ...int) ingest.PresenceReport {
	return ingest.PresenceReport{
		ConversationID: conv,
		From:           threadAt(from),
		To:             threadAt(to).Add(time.Second - time.Nanosecond),
		Present:        ids(present...),
	}
}

// threadSpan is span for the replies of root.
func threadSpan(conv string, root, from, to int, present ...int) ingest.PresenceReport {
	r := span(conv, from, to, present...)
	r.ThreadRootID = testkit.ContractMessageID(root)
	return r
}

func TestApplyPresence_DeletesOnlyTheRangesAbsentItemsOfItsKind(t *testing.T) {
	cases := []struct {
		name     string
		instance string
		report   ingest.PresenceReport
		gone     []presenceKey
	}{
		{"a top-level range missing one message deletes it alone, never a reply in the range",
			pInst, span(pConv, 1, 4, 2, 4), []presenceKey{{pInst, pConv, 1}}},
		{"a top-level range naming every message deletes nothing",
			pInst, span(pConv, 1, 8, 1, 2, 4, 6, 8), nil},
		{"a top-level range with nothing present deletes its roots and top-level messages, never a reply",
			pInst, span(pConv, 1, 8), []presenceKey{{pInst, pConv, 1}, {pInst, pConv, 2}, {pInst, pConv, 4}, {pInst, pConv, 6}, {pInst, pConv, 8}}},
		{"a range inside the conversation leaves the items outside it alone",
			pInst, span(pConv, 3, 5), []presenceKey{{pInst, pConv, 4}}},
		{"present replies protect nothing and harm nothing in a top-level range",
			pInst, span(pConv, 1, 4, 2, 3, 4, 5, 7), []presenceKey{{pInst, pConv, 1}}},
		{"the other conversation's range touches only that conversation",
			pInst, span(pConvB, 1, 8), []presenceKey{{pInst, pConvB, 1}, {pInst, pConvB, 4}}},
		{"the other instance's range touches only that instance",
			pOther, span(pConv, 1, 8), []presenceKey{{pOther, pConv, 1}, {pOther, pConv, 4}}},
		{"a thread range deletes only its root's absent replies, never the root or another root's reply",
			pInst, threadSpan(pConv, 2, 1, 8, 3), []presenceKey{{pInst, pConv, 5}}},
		{"a thread range with nothing present deletes only that root's replies",
			pInst, threadSpan(pConv, 2, 1, 8), []presenceKey{{pInst, pConv, 3}, {pInst, pConv, 5}}},
		{"a thread range inside the thread deletes only its replies in the range",
			pInst, threadSpan(pConv, 2, 4, 8), []presenceKey{{pInst, pConv, 5}}},
		{"another root's replies named present protect nothing in a thread range",
			pInst, threadSpan(pConv, 6, 1, 8, 3, 5), []presenceKey{{pInst, pConv, 7}}},
		{"a thread range of a root with no reply deletes nothing, not even the root",
			pInst, threadSpan(pConv, 4, 1, 8), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPresenceEnv(t)
			before := p.fetchedCounts()
			if got := p.apply(tc.instance, tc.report); got != len(tc.gone) {
				t.Fatalf("ApplyPresence deleted %d, want %d", got, len(tc.gone))
			}
			if n := p.pending(coretype.PendingDeletePropagate); n != len(tc.gone) {
				t.Fatalf("delete-propagate rows = %d, want %d", n, len(tc.gone))
			}
			want := map[presenceKey]int64{}
			for k, n := range before {
				want[k] = n
			}
			for _, g := range tc.gone {
				want[presenceKey{g.instance, g.conv, 0}]--
			}
			if got := p.fetchedCounts(); !reflect.DeepEqual(got, want) {
				t.Fatalf("fetched counts = %v, want %v", got, want)
			}
			p.drainDeletes()
			if got, want := p.remaining(), without(tc.gone); !reflect.DeepEqual(got, want) {
				t.Fatalf("stored after propagation = %v, want %v", got, want)
			}
		})
	}
}

// TestApplyPresence_DeletePropagatesOnceAndARepeatChangesNothing: the
// absent item gets one delete-propagate row and its conversation's
// fetched count goes down by one; propagated, it is gone from lexical
// search. The same report again, before or after propagation, changes
// nothing.
func TestApplyPresence_DeletePropagatesOnceAndARepeatChangesNothing(t *testing.T) {
	p := newPresenceEnv(t)
	rep := span(pConv, 1, 4, 2, 4)
	if p.searchable(testkit.ContractTextTokenEdited) != 1 {
		t.Fatalf("precondition: the absent item is not searchable")
	}
	fetched := p.fetched()
	check := func(when string, wantDeleted int) {
		t.Helper()
		if got := p.apply(pInst, rep); got != wantDeleted {
			t.Fatalf("%s: ApplyPresence deleted %d, want %d", when, got, wantDeleted)
		}
		if n := p.pending(coretype.PendingDeletePropagate); n != 1 {
			t.Fatalf("%s: delete-propagate rows = %d, want 1", when, n)
		}
		if got := p.fetched(); got != fetched-1 {
			t.Fatalf("%s: fetched count = %d, want %d", when, got, fetched-1)
		}
	}
	check("first report", 1)
	check("repeated before propagation", 0)
	p.drainDeletes()
	if p.searchable(testkit.ContractTextTokenEdited) != 0 {
		t.Fatalf("the deleted item is still searchable after propagation")
	}
	check("repeated after propagation", 0)
	if got, want := p.remaining(), without([]presenceKey{{pInst, pConv, 1}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored = %v, want %v", got, want)
	}
	fc := p.fetchedCounts()
	if got, want := p.items(), fc[presenceKey{pInst, pConv, 0}]+fc[presenceKey{pInst, pConvB, 0}]; got != want {
		t.Fatalf("stored items %d != the instance's fetched counts %d", got, want)
	}
}

// TestApplyPresence_ItemsStraddlingABoundAreNeverDeleted: items are
// stored at whole seconds, so an item is inside a range only when its
// whole stored second is. The item's source time is part-way through
// its second, so a bound at that time straddles the stored second.
func TestApplyPresence_ItemsStraddlingABoundAreNeverDeleted(t *testing.T) {
	second := threadAt(1)
	sourceTime := second.Add(400 * time.Millisecond)
	cases := []struct {
		name     string
		from, to time.Time
		deleted  bool
	}{
		{"a range covering the item's whole second deletes it", second, second.Add(time.Second - time.Nanosecond), true},
		{"a wide range deletes it", second.Add(-time.Minute), second.Add(time.Minute), true},
		{"a range starting part-way through its second leaves it", sourceTime, second.Add(time.Minute), false},
		{"a range starting one nanosecond into its second leaves it", second.Add(time.Nanosecond), second.Add(time.Minute), false},
		{"a range ending part-way through its second leaves it", second.Add(-time.Minute), sourceTime, false},
		{"a range ending on the start of the next second deletes it", second.Add(-time.Minute), second.Add(time.Second), true},
		{"a range ending one nanosecond short of its second's end leaves it", second, second.Add(time.Second - 2*time.Nanosecond), false},
		{"an instant at the start of its second leaves it", second, second, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			m := original()
			m.Timestamp = sourceTime
			e.expect(m, core.MessageCreated)
			n, err := e.ci.ApplyPresence(context.Background(), ingest.PresenceReport{ConversationID: pConv, From: tc.from, To: tc.to})
			if err != nil {
				t.Fatalf("ApplyPresence: %v", err)
			}
			want := 0
			if tc.deleted {
				want = 1
			}
			if n != want || e.pending(coretype.PendingDeletePropagate) != want || e.fetched() != int64(1-want) {
				t.Fatalf("deleted %d, delete-propagate rows %d, fetched %d; want %d, %d, %d",
					n, e.pending(coretype.PendingDeletePropagate), e.fetched(), want, want, 1-want)
			}
		})
	}
}

// TestApplyPresence_GateRefusesThenTheSameReportDeletes: while the
// ingest gate refuses, a report deletes nothing and leaves the fetched
// count; once it admits, the same report deletes.
func TestApplyPresence_GateRefusesThenTheSameReportDeletes(t *testing.T) {
	p := newPresenceEnv(t)
	rep := span(pConv, 1, 8, 2, 4, 6)
	before := p.fetchedCounts()
	p.rig.Gate.Close()
	n, err := p.ci.ApplyPresence(context.Background(), rep)
	var refusal *core.IngestRefusalError
	if !errors.Is(err, core.ErrIngestRefused) || !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
		t.Fatalf("ApplyPresence with the gate closed: err = %v, want the ingest refusal", err)
	}
	if n != 0 || p.pending(coretype.PendingDeletePropagate) != 0 {
		t.Fatalf("refused report: deleted %d, delete-propagate rows %d; want none", n, p.pending(coretype.PendingDeletePropagate))
	}
	if got := p.fetchedCounts(); !reflect.DeepEqual(got, before) {
		t.Fatalf("refused report moved fetched counts: %v, want %v", got, before)
	}

	p.rig.Gate.Open()
	gone := []presenceKey{{pInst, pConv, 1}, {pInst, pConv, 8}}
	if got := p.apply(pInst, rep); got != len(gone) {
		t.Fatalf("admitted report deleted %d, want %d", got, len(gone))
	}
	if got := p.fetched(); got != before[presenceKey{pInst, pConv, 0}]-int64(len(gone)) {
		t.Fatalf("fetched count after the admitted report = %d, want %d", got, before[presenceKey{pInst, pConv, 0}]-int64(len(gone)))
	}
	p.drainDeletes()
	if got, want := p.remaining(), without(gone); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored after propagation = %v, want %v", got, want)
	}
}

// TestApplyPresence_InvalidReportDeletesNothing: a report core cannot
// apply is refused before any delete.
func TestApplyPresence_InvalidReportDeletesNothing(t *testing.T) {
	withPresent := func(r ingest.PresenceReport, present ...string) ingest.PresenceReport {
		r.Present = present
		return r
	}
	withRoot := func(r ingest.PresenceReport, root string) ingest.PresenceReport {
		r.ThreadRootID = root
		return r
	}
	noFrom := span(pConv, 1, 8)
	noFrom.From = time.Time{}
	cases := []struct {
		name   string
		report ingest.PresenceReport
		class  ingest.ErrorClass // "" when the error is ErrConversationNotIncluded
	}{
		{"a range ending before it starts", span(pConv, 8, 1), ingest.ClassMalformedSource},
		{"a range with no start", noFrom, ingest.ClassMalformedSource},
		{"an invalid present ID", withPresent(span(pConv, 1, 8), testkit.ContractNameBlank), ingest.ClassMalformedSource},
		{"an invalid thread root", withRoot(span(pConv, 1, 8), testkit.ContractNameBlank), ingest.ClassMalformedSource},
		{"a conversation that is not included", span(testkit.ContractConversationNativeExcluded, 1, 8), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPresenceEnv(t)
			before := p.fetchedCounts()
			n, err := p.ci.ApplyPresence(context.Background(), tc.report)
			if tc.class == "" {
				if !errors.Is(err, core.ErrConversationNotIncluded) {
					t.Fatalf("err = %v, want ErrConversationNotIncluded", err)
				}
			} else if got := ingest.ClassOf(err); got != tc.class {
				t.Fatalf("err = %v (class %q), want class %q", err, got, tc.class)
			}
			if n != 0 || p.pending(coretype.PendingDeletePropagate) != 0 {
				t.Fatalf("invalid report: deleted %d, delete-propagate rows %d; want none", n, p.pending(coretype.PendingDeletePropagate))
			}
			if got := p.fetchedCounts(); !reflect.DeepEqual(got, before) {
				t.Fatalf("invalid report moved fetched counts: %v, want %v", got, before)
			}
		})
	}
}
