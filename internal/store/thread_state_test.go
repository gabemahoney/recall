package store_test

// Scope: the per-root thread state accessors on migration 012's table
// (SR-2.2, thread_state.go), on a real store:
//
//   - a mark round-trips (root time at whole seconds, reply time at
//     nanoseconds, both UTC) and survives a real close and reopen;
//   - a mark only moves forward: a later reply moves it, an equal or
//     earlier one changes nothing, whatever its ID;
//   - ThreadMarks' root-time range is inclusive at whole seconds,
//     ordered by root time then root ID, and bounded to its
//     conversation;
//   - a mark with a field missing, or of a conversation recall does not
//     know, is refused and writes nothing;
//   - pruning deletes only the conversation's thread state before the
//     bound, never an item;
//   - RecordIngestPage records the marks, the pruning (after the marks)
//     and the cursor together, and a failure at any step, or a mark it
//     refuses, leaves the marks, the thread state and the cursor as
//     they were.
//
// Not here: the schema of 012 (internal/store/schema_test.go); core's
// mapping of contract marks and its validation
// (internal/core/connector_thread_state_test.go); the runner's rule
// that a page's marks are recorded only after its messages are stored
// (internal/connector/runner_test.go). seedConversation and must come
// from connector_store_test.go.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// otherConversation is the second conversation's descriptor.
var otherConversation = store.ConversationDescriptor{
	Instance: testkit.ContractInstance,
	NativeID: testkit.ContractConversationNativeOther,
	Kind:     string(ingest.ConversationPublicChannel),
}

// tsAt is n seconds after ContractEpoch.
func tsAt(n int) time.Time { return testkit.ContractEpoch.Add(time.Duration(n) * time.Second) }

// tsMark is the mark of root message root (posted at tsAt(root)) in
// ref, whose latest fetched reply is message reply at replyAt.
func tsMark(ref string, root, reply int, replyAt time.Time) store.ThreadMark {
	return store.ThreadMark{
		ConversationRef: ref,
		RootID:          testkit.ContractMessageID(root),
		RootAt:          tsAt(root),
		LatestReplyID:   testkit.ContractMessageID(reply),
		LatestReplyAt:   replyAt,
	}
}

// tsStore opens an empty store holding both conversations.
func tsStore(t *testing.T) *testkit.Handle {
	t.Helper()
	h := testkit.OpenEmptyStore(t)
	seedConversation(t, h.Store)
	must(t, h.Store.UpsertConversation(context.Background(), otherConversation), "UpsertConversation (other)")
	return h
}

// tsAdvance advances m and fails unless it moved as want says.
func tsAdvance(t *testing.T, s *store.Store, m store.ThreadMark, want bool) {
	t.Helper()
	moved, err := s.AdvanceThreadMark(context.Background(), m)
	if err != nil || moved != want {
		t.Fatalf("AdvanceThreadMark(%s -> %s) = %v, %v; want %v, nil", m.RootID, m.LatestReplyID, moved, err, want)
	}
}

// tsAll returns every mark of ref.
func tsAll(t *testing.T, s *store.Store, ref string) []store.ThreadMark {
	t.Helper()
	got, err := s.ThreadMarks(context.Background(), ref, time.Unix(0, 0), tsAt(1_000_000))
	must(t, err, "ThreadMarks")
	return got
}

// tsRootIDs returns the marks' root IDs, in order.
func tsRootIDs(ms []store.ThreadMark) []string {
	out := make([]string, 0, len(ms))
	for _, m := range ms {
		out = append(out, m.RootID)
	}
	return out
}

func TestThreadMarks_RoundTripSurvivesReopen(t *testing.T) {
	h := tsStore(t)
	// A root time with a fraction of a second and a reply time with
	// nanoseconds, both outside UTC.
	zone := time.FixedZone("test", 5*3600)
	in := tsMark(testkit.ContractConversationRef, 1, 2, tsAt(60).Add(123_456_789).In(zone))
	in.RootAt = tsAt(1).Add(900 * time.Millisecond).In(zone)
	tsAdvance(t, h.Store, in, true)

	want := []store.ThreadMark{{
		ConversationRef: testkit.ContractConversationRef,
		RootID:          testkit.ContractMessageID(1),
		RootAt:          tsAt(1),
		LatestReplyID:   testkit.ContractMessageID(2),
		LatestReplyAt:   tsAt(60).Add(123_456_789),
	}}
	if got := tsAll(t, h.Store, testkit.ContractConversationRef); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks = %+v, want %+v (root at whole seconds, reply at nanoseconds, UTC)", got, want)
	}
	testkit.Restart(t, h)
	if got := tsAll(t, h.Store, testkit.ContractConversationRef); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks after reopen = %+v, want %+v", got, want)
	}
}

// TestAdvanceThreadMark_OnlyMovesForward walks one root's mark through
// every ordering of a new reply time against the stored one.
func TestAdvanceThreadMark_OnlyMovesForward(t *testing.T) {
	s := tsStore(t).Store
	ref := testkit.ContractConversationRef
	base := tsAt(60)
	steps := []struct {
		name   string
		mark   store.ThreadMark
		moved  bool
		stored store.ThreadMark // the mark afterwards
	}{
		{"the first mark is recorded", tsMark(ref, 1, 2, base), true, tsMark(ref, 1, 2, base)},
		{"a later reply moves it", tsMark(ref, 1, 3, base.Add(time.Second)), true, tsMark(ref, 1, 3, base.Add(time.Second))},
		{"the same time with another reply changes nothing", tsMark(ref, 1, 4, base.Add(time.Second)), false, tsMark(ref, 1, 3, base.Add(time.Second))},
		{"an earlier reply changes nothing", tsMark(ref, 1, 5, base), false, tsMark(ref, 1, 3, base.Add(time.Second))},
		{"a reply one nanosecond later moves it", tsMark(ref, 1, 6, base.Add(time.Second+1)), true, tsMark(ref, 1, 6, base.Add(time.Second+1))},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			tsAdvance(t, s, st.mark, st.moved)
			if got := tsAll(t, s, ref); !reflect.DeepEqual(got, []store.ThreadMark{st.stored}) {
				t.Fatalf("marks = %+v, want [%+v]", got, st.stored)
			}
		})
	}
}

// TestThreadMarks_RangeIsInclusiveAtWholeSecondsAndOrdered: roots in
// the same second as either bound are included, the marks come in root
// time then root ID order, and another conversation's marks never
// appear.
func TestThreadMarks_RangeIsInclusiveAtWholeSecondsAndOrdered(t *testing.T) {
	ctx := context.Background()
	s := tsStore(t).Store
	ref := testkit.ContractConversationRef
	reply := tsAt(100)
	// Roots 9 to 14, one second apart, except roots 11 and 12, posted
	// within root 10's second (11 at 999 ms into it, 12 at its start):
	// the three share a root time and order by ID.
	marks := []store.ThreadMark{
		tsMark(ref, 9, 50, reply),
		tsMark(ref, 10, 50, reply),
		tsMark(ref, 13, 50, reply),
		tsMark(ref, 14, 50, reply),
	}
	inSecond := tsMark(ref, 11, 50, reply)
	inSecond.RootAt = tsAt(10).Add(999 * time.Millisecond)
	sameSecond := tsMark(ref, 12, 50, reply)
	sameSecond.RootAt = tsAt(10)
	marks = append(marks, inSecond, sameSecond, tsMark(testkit.ContractConversationRefOther, 10, 50, reply))
	for _, m := range marks {
		tsAdvance(t, s, m, true)
	}
	id := testkit.ContractMessageID
	cases := []struct {
		name     string
		ref      string
		from, to time.Time
		want     []string
	}{
		{"bounds on whole seconds", ref, tsAt(10), tsAt(13), []string{id(10), id(11), id(12), id(13)}},
		{"bounds inside a second include that second", ref, tsAt(10).Add(500 * time.Millisecond), tsAt(13).Add(500 * time.Millisecond),
			[]string{id(10), id(11), id(12), id(13)}},
		{"one second", ref, tsAt(10), tsAt(10), []string{id(10), id(11), id(12)}},
		{"every root", ref, tsAt(0), tsAt(1000), []string{id(9), id(10), id(11), id(12), id(13), id(14)}},
		{"another conversation", testkit.ContractConversationRefOther, tsAt(0), tsAt(1000), []string{id(10)}},
		{"a range holding no root", ref, tsAt(20), tsAt(30), []string{}},
		{"a conversation with no marks", testkit.ContractInstance + ":" + testkit.ContractConversationNativeExcluded, tsAt(0), tsAt(1000), []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.ThreadMarks(ctx, tc.ref, tc.from, tc.to)
			must(t, err, "ThreadMarks")
			if ids := tsRootIDs(got); !reflect.DeepEqual(ids, tc.want) {
				t.Fatalf("roots = %v, want %v", ids, tc.want)
			}
		})
	}
}

// TestAdvanceThreadMark_RefusesWhatItCannotStore: a mark with a field
// missing, or of a conversation recall does not know, is an error and
// writes nothing.
func TestAdvanceThreadMark_RefusesWhatItCannotStore(t *testing.T) {
	ref := testkit.ContractConversationRef
	unknown := testkit.ContractInstance + ":" + testkit.ContractConversationNativeExcluded
	edit := func(f func(*store.ThreadMark)) store.ThreadMark {
		m := tsMark(ref, 1, 2, tsAt(60))
		f(&m)
		return m
	}
	cases := []struct {
		name string
		mark store.ThreadMark
	}{
		{"no conversation", edit(func(m *store.ThreadMark) { m.ConversationRef = "" })},
		{"no root ID", edit(func(m *store.ThreadMark) { m.RootID = "" })},
		{"no root time", edit(func(m *store.ThreadMark) { m.RootAt = time.Time{} })},
		{"no latest reply ID", edit(func(m *store.ThreadMark) { m.LatestReplyID = "" })},
		{"no latest reply time", edit(func(m *store.ThreadMark) { m.LatestReplyAt = time.Time{} })},
		{"a conversation recall does not know", edit(func(m *store.ThreadMark) { m.ConversationRef = unknown })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tsStore(t).Store
			moved, err := s.AdvanceThreadMark(context.Background(), tc.mark)
			if err == nil || moved {
				t.Fatalf("AdvanceThreadMark = %v, %v; want an error", moved, err)
			}
			for _, r := range []string{ref, unknown} {
				if got := tsAll(t, s, r); len(got) != 0 {
					t.Fatalf("marks of %s = %+v, want none", r, got)
				}
			}
		})
	}
}

// TestPruneThreadMarks_RemovesOnlyThreadStateBeforeTheBound: pruning
// deletes the conversation's marks whose root is before the bound's
// second, keeps a root in that second and later ones, never touches
// another conversation's marks or any item, and reports what it
// deleted.
func TestPruneThreadMarks_RemovesOnlyThreadStateBeforeTheBound(t *testing.T) {
	ctx := context.Background()
	s := tsStore(t).Store
	ref, other := testkit.ContractConversationRef, testkit.ContractConversationRefOther
	for _, root := range []int{8, 9, 10, 11} {
		tsAdvance(t, s, tsMark(ref, root, 50, tsAt(100)), true)
		rkItem(t, s, root, connectorMeta(t), testkit.ContractMessageTextOther)
	}
	tsAdvance(t, s, tsMark(other, 8, 50, tsAt(100)), true)
	items := func() int64 {
		n, err := s.CountItems(ctx, store.ListFilter{Source: testkit.ContractInstance})
		must(t, err, "CountItems")
		return n
	}
	before := items()

	bound := tsAt(10).Add(500 * time.Millisecond)
	steps := []struct {
		name    string
		deleted int64
		left    []string
	}{
		{"the first prune", 2, []string{testkit.ContractMessageID(10), testkit.ContractMessageID(11)}},
		{"a second prune at the same bound", 0, []string{testkit.ContractMessageID(10), testkit.ContractMessageID(11)}},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			n, err := s.PruneThreadMarks(ctx, ref, bound)
			if err != nil || n != st.deleted {
				t.Fatalf("PruneThreadMarks = %d, %v; want %d, nil", n, err, st.deleted)
			}
			if got := tsRootIDs(tsAll(t, s, ref)); !reflect.DeepEqual(got, st.left) {
				t.Fatalf("roots left = %v, want %v", got, st.left)
			}
			if got := tsRootIDs(tsAll(t, s, other)); !reflect.DeepEqual(got, []string{testkit.ContractMessageID(8)}) {
				t.Fatalf("other conversation's roots = %v, want its one root kept", got)
			}
			if n := items(); n != before {
				t.Fatalf("items = %d, want %d: pruning touches no item", n, before)
			}
		})
	}
}

// tsPageFixture stores, in the primary conversation, marks for roots
// 1 (reply 20 at tsAt(100)), 2 and 3, and the cursor "before" at
// tsAt(0), and returns the page that advances root 1 to reply 21, adds
// root 4, offers an older mark for root 2, adds root 0 (older than the
// prune bound, so pruned after it is advanced) and prunes the roots
// before root 3's second, with the cursor "after", backfill complete,
// at tsAt(500).
func tsPageFixture(t *testing.T, s *store.Store) store.IngestPage {
	t.Helper()
	ref := testkit.ContractConversationRef
	for _, root := range []int{1, 2, 3} {
		tsAdvance(t, s, tsMark(ref, root, 20, tsAt(100)), true)
	}
	must(t, s.RecordIngestProgress(context.Background(), ref, "before", false, tsAt(0)), "RecordIngestProgress")
	return store.IngestPage{
		ConversationRef:  ref,
		Cursor:           "after",
		BackfillComplete: true,
		At:               tsAt(500),
		ThreadMarks: []store.ThreadMark{
			tsMark(ref, 1, 21, tsAt(101)),
			tsMark(ref, 4, 22, tsAt(102)),
			tsMark(ref, 2, 19, tsAt(99)),
			tsMark(ref, 0, 23, tsAt(103)),
		},
		PruneThreadsBefore: tsAt(3),
	}
}

// TestRecordIngestPage_RecordsMarksPruningAndCursorTogether: one call
// advances the marks that move, leaves an older one alone, prunes after
// advancing (a mark the page brings for a root before the bound goes
// too), and records the cursor, the backfill state and the sync time.
func TestRecordIngestPage_RecordsMarksPruningAndCursorTogether(t *testing.T) {
	ctx := context.Background()
	s := tsStore(t).Store
	ref := testkit.ContractConversationRef
	page := tsPageFixture(t, s)
	must(t, s.RecordIngestPage(ctx, page), "RecordIngestPage")

	want := []store.ThreadMark{tsMark(ref, 3, 20, tsAt(100)), tsMark(ref, 4, 22, tsAt(102))}
	if got := tsAll(t, s, ref); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks = %+v, want %+v", got, want)
	}
	st, err := s.GetIngestState(ctx, ref)
	must(t, err, "GetIngestState")
	if st.Cursor != "after" || !st.BackfillComplete || !st.LastSuccessfulSyncAt.Equal(tsAt(500)) || st.LastErrorClass != "" {
		t.Fatalf("ingest state = %+v, want cursor after, backfill complete, synced at %v, no error", st, tsAt(500))
	}

	// Without pruning, the advanced marks stay.
	s2 := tsStore(t).Store
	page = tsPageFixture(t, s2)
	page.PruneThreadsBefore = time.Time{}
	must(t, s2.RecordIngestPage(ctx, page), "RecordIngestPage (no pruning)")
	want = []store.ThreadMark{tsMark(ref, 0, 23, tsAt(103)), tsMark(ref, 1, 21, tsAt(101)),
		tsMark(ref, 2, 20, tsAt(100)), tsMark(ref, 3, 20, tsAt(100)), tsMark(ref, 4, 22, tsAt(102))}
	if got := tsAll(t, s2, ref); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks without pruning = %+v, want %+v", got, want)
	}
}

// TestRecordIngestPage_AFailingStepWritesNothing: a mark the store
// refuses, or a failure at any write of the transaction (a mark, the
// pruning, the cursor, each forced by a trigger), fails the call and
// leaves the marks and the ingest state exactly as they were.
func TestRecordIngestPage_AFailingStepWritesNothing(t *testing.T) {
	ref := testkit.ContractConversationRef
	cases := []struct {
		name    string
		trigger string // forces the failure; empty when the page itself is refused
		page    func(p store.IngestPage) store.IngestPage
		wantErr string
	}{
		{"a mark of another conversation", "", func(p store.IngestPage) store.IngestPage {
			p.ThreadMarks = append(p.ThreadMarks, tsMark(testkit.ContractConversationRefOther, 5, 24, tsAt(104)))
			return p
		}, "another conversation"},
		{"a mark with no reply ID", "", func(p store.IngestPage) store.IngestPage {
			p.ThreadMarks[1].LatestReplyID = ""
			return p
		}, "required"},
		{"the second mark's write fails", fmt.Sprintf(
			`CREATE TRIGGER ts_block BEFORE INSERT ON connector_thread_state WHEN NEW.root_id = '%s'
			 BEGIN SELECT RAISE(ABORT, 'blocked'); END`, testkit.ContractMessageID(4)),
			func(p store.IngestPage) store.IngestPage { return p }, "blocked"},
		{"the pruning fails", `CREATE TRIGGER ts_block BEFORE DELETE ON connector_thread_state
			 BEGIN SELECT RAISE(ABORT, 'blocked'); END`,
			func(p store.IngestPage) store.IngestPage { return p }, "blocked"},
		{"the cursor write fails", `CREATE TRIGGER ts_block BEFORE UPDATE ON conversation_ingest_state
			 BEGIN SELECT RAISE(ABORT, 'blocked'); END`,
			func(p store.IngestPage) store.IngestPage { return p }, "blocked"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := tsStore(t).Store
			page := tc.page(tsPageFixture(t, s))
			if tc.trigger != "" {
				_, err := s.DB().ExecContext(ctx, tc.trigger)
				must(t, err, "create trigger")
			}
			beforeMarks := tsAll(t, s, ref)
			beforeOther := tsAll(t, s, testkit.ContractConversationRefOther)
			beforeState, err := s.GetIngestState(ctx, ref)
			must(t, err, "GetIngestState")

			err = s.RecordIngestPage(ctx, page)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("RecordIngestPage err = %v, want one containing %q", err, tc.wantErr)
			}
			if got := tsAll(t, s, ref); !reflect.DeepEqual(got, beforeMarks) {
				t.Errorf("marks = %+v, want unchanged %+v", got, beforeMarks)
			}
			if got := tsAll(t, s, testkit.ContractConversationRefOther); !reflect.DeepEqual(got, beforeOther) {
				t.Errorf("other conversation's marks = %+v, want unchanged %+v", got, beforeOther)
			}
			if st, err := s.GetIngestState(ctx, ref); err != nil || !reflect.DeepEqual(st, beforeState) {
				t.Errorf("ingest state = %+v (%v), want unchanged %+v", st, err, beforeState)
			}
		})
	}
}

// TestRecordIngestPage_UnknownConversationWritesNothing: a page of a
// conversation recall does not know fails at its first write and
// leaves no thread state and no ingest state.
func TestRecordIngestPage_UnknownConversationWritesNothing(t *testing.T) {
	ctx := context.Background()
	s := tsStore(t).Store
	unknown := testkit.ContractInstance + ":" + testkit.ContractConversationNativeExcluded
	err := s.RecordIngestPage(ctx, store.IngestPage{
		ConversationRef: unknown,
		Cursor:          "after",
		ThreadMarks:     []store.ThreadMark{tsMark(unknown, 1, 2, tsAt(60))},
	})
	if err == nil {
		t.Fatalf("RecordIngestPage of an unknown conversation succeeded")
	}
	if got := tsAll(t, s, unknown); len(got) != 0 {
		t.Errorf("marks = %+v, want none", got)
	}
	if _, err := s.GetIngestState(ctx, unknown); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetIngestState err = %v, want ErrNotFound", err)
	}
}
