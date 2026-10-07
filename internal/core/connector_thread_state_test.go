package core_test

// Scope: core's per-root thread state (SR-2.2,
// connector_thread_state.go), through the real store:
//
//   - RecordPageProgress records a page's contract marks, its pruning
//     and its cursor (with the backfill state and the core clock's
//     sync time), and ThreadMarks, the ingest.ThreadState read side,
//     reads the marks back as contract values, by the conversation's
//     native ID and only within the connector's own instance;
//   - a malformed mark or conversation ID is a malformed_source error
//     that records nothing and never echoes the rejected value.
//
// Not here: the store rules underneath (forward-only marks, the
// whole-second root-time range, pruning bounds and the one
// transaction) in internal/store/thread_state_test.go; the runner's
// rule that a page's marks are recorded only after all of its messages
// are stored, and that it hands this read side to a thread-tracking
// connector, in internal/connector/runner_test.go.
// connectorInstance comes from connector_messages_test.go.

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// tstAt is n seconds after ContractEpoch.
func tstAt(n int) time.Time { return testkit.ContractEpoch.Add(time.Duration(n) * time.Second) }

// tstMark is the contract mark of root message root (posted at
// tstAt(root)) whose latest fetched reply is message reply, at
// tstAt(reply).
func tstMark(root, reply int) ingest.ThreadMark {
	return ingest.ThreadMark{
		RootID:          testkit.ContractMessageID(root),
		RootTime:        tstAt(root),
		LatestReplyID:   testkit.ContractMessageID(reply),
		LatestReplyTime: tstAt(reply),
	}
}

// tstMarks reads every mark of conv through ci's read side.
func tstMarks(t *testing.T, ci *core.ConnectorInstance, conv string) []ingest.ThreadMark {
	t.Helper()
	got, err := ci.ThreadMarks(context.Background(), conv, time.Unix(0, 0), tstAt(1_000_000))
	if err != nil {
		t.Fatalf("ThreadMarks(%s): %v", conv, err)
	}
	return got
}

// TestConnectorThreadState_PageProgressReadsBackThroughThreadMarks: a
// page records its marks (an older offer leaves a mark alone), prunes
// the roots before its bound, and records its cursor, backfill state
// and the core clock's time; the read side returns the marks as
// contract values, and the same native conversation ID in another
// instance has none.
func TestConnectorThreadState_PageProgressReadsBackThroughThreadMarks(t *testing.T) {
	ctx := context.Background()
	conv := testkit.ContractConversationNative
	rig, ci := connectorInstance(t, conv)
	other := rig.Instance(t, testkit.ContractInstanceOther)
	if err := other.SyncConversations(ctx, []ingest.Conversation{testkit.FakeConversation(conv)}); err != nil {
		t.Fatalf("SyncConversations (other instance): %v", err)
	}

	first := ingest.FetchResult{Cursor: testkit.FakeCursor(1), ThreadMarks: []ingest.ThreadMark{tstMark(1, 20), tstMark(2, 21), tstMark(3, 22)}}
	if err := ci.RecordPageProgress(ctx, conv, first); err != nil {
		t.Fatalf("RecordPageProgress (first page): %v", err)
	}
	rig.Clock.Advance(time.Minute)
	second := ingest.FetchResult{
		Cursor:             testkit.FakeCursor(2),
		CaughtUp:           true,
		ThreadMarks:        []ingest.ThreadMark{tstMark(2, 30), tstMark(3, 10), tstMark(4, 31)},
		PruneThreadsBefore: tstAt(2),
	}
	if err := ci.RecordPageProgress(ctx, conv, second); err != nil {
		t.Fatalf("RecordPageProgress (second page): %v", err)
	}

	want := []ingest.ThreadMark{tstMark(2, 30), tstMark(3, 22), tstMark(4, 31)}
	if got := tstMarks(t, ci, conv); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks = %+v, want %+v", got, want)
	}
	st, err := ci.IngestState(ctx, conv)
	if err != nil {
		t.Fatalf("IngestState: %v", err)
	}
	if st.Cursor != testkit.FakeCursor(2) || !st.BackfillComplete || !st.LastSuccessfulSyncAt.Equal(rig.Clock.Now().Truncate(time.Second)) {
		t.Fatalf("ingest state = %+v, want cursor %q, backfill complete, synced at %v", st, testkit.FakeCursor(2), rig.Clock.Now())
	}
	if got := tstMarks(t, other, conv); len(got) != 0 {
		t.Fatalf("the other instance's marks for the same native conversation = %+v, want none", got)
	}
}

// TestConnectorThreadState_MalformedInputRecordsNothing: a page whose
// mark lacks an ID or a time, or carries an ID that is not a valid
// native ID, and a conversation ID that is not valid, are refused as
// malformed_source; the earlier page's marks and cursor stay, and the
// error never echoes the rejected value.
func TestConnectorThreadState_MalformedInputRecordsNothing(t *testing.T) {
	ctx := context.Background()
	conv := testkit.ContractConversationNative
	bad := testkit.ContractMessageID(99) + " \t" // whitespace: not a native ID
	edit := func(f func(*ingest.ThreadMark)) ingest.FetchResult {
		m := tstMark(5, 40)
		f(&m)
		return ingest.FetchResult{Cursor: testkit.FakeCursor(9), ThreadMarks: []ingest.ThreadMark{tstMark(1, 41), m}}
	}
	cases := []struct {
		name string
		conv string
		page ingest.FetchResult
	}{
		{"no root ID", conv, edit(func(m *ingest.ThreadMark) { m.RootID = "" })},
		{"an invalid root ID", conv, edit(func(m *ingest.ThreadMark) { m.RootID = bad })},
		{"no root time", conv, edit(func(m *ingest.ThreadMark) { m.RootTime = time.Time{} })},
		{"no latest reply ID", conv, edit(func(m *ingest.ThreadMark) { m.LatestReplyID = "" })},
		{"an invalid latest reply ID", conv, edit(func(m *ingest.ThreadMark) { m.LatestReplyID = bad })},
		{"no latest reply time", conv, edit(func(m *ingest.ThreadMark) { m.LatestReplyTime = time.Time{} })},
		{"an invalid conversation ID", bad, ingest.FetchResult{Cursor: testkit.FakeCursor(9), ThreadMarks: []ingest.ThreadMark{tstMark(1, 41)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ci := connectorInstance(t, conv)
			if err := ci.RecordPageProgress(ctx, conv, ingest.FetchResult{Cursor: testkit.FakeCursor(1), ThreadMarks: []ingest.ThreadMark{tstMark(1, 20)}}); err != nil {
				t.Fatalf("RecordPageProgress (earlier page): %v", err)
			}

			err := ci.RecordPageProgress(ctx, tc.conv, tc.page)
			if ingest.ClassOf(err) != ingest.ClassMalformedSource {
				t.Fatalf("RecordPageProgress err = %v (class %q), want %q", err, ingest.ClassOf(err), ingest.ClassMalformedSource)
			}
			if strings.Contains(err.Error(), testkit.ContractMessageID(99)) {
				t.Fatalf("error %q echoes the rejected value", err)
			}
			if got, want := tstMarks(t, ci, conv), []ingest.ThreadMark{tstMark(1, 20)}; !reflect.DeepEqual(got, want) {
				t.Fatalf("marks = %+v, want the earlier page's %+v", got, want)
			}
			if st, err := ci.IngestState(ctx, conv); err != nil || st.Cursor != testkit.FakeCursor(1) {
				t.Fatalf("cursor = %q (%v), want the earlier page's %q", st.Cursor, err, testkit.FakeCursor(1))
			}
		})
	}

	_, ci := connectorInstance(t, conv)
	if _, err := ci.ThreadMarks(ctx, bad, tstAt(0), tstAt(1)); ingest.ClassOf(err) != ingest.ClassMalformedSource {
		t.Fatalf("ThreadMarks of an invalid conversation ID err = %v, want %q", err, ingest.ClassMalformedSource)
	}
}
