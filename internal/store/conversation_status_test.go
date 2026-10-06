package store_test

// Scope: the per-conversation status row reader
// (Store.ConversationStatusRows, conversation_status.go; SR-14.2,
// SR-14.3, SR-12.4 item 10, SR-18.5) over the JSONL main fixture with
// every admin-only population, loaded and drained in process, plus one
// included conversation that has not synced yet. Admin-only items share
// channel one's scope under other sources, and the never-snapshotted
// conversation has stored items but is not included.
//
//   - TestConversationStatusRows_Restriction: unrestricted, a
//     one-conversation restriction, a restriction naming an excluded
//     conversation beside an included one, one whose key matches a
//     conversation's scope under another source, one naming a
//     nonexistent conversation, and the restricted-empty value. Each
//     returns exactly the included conversations it admits, sorted by
//     reference bytewise, and every row equals the durable state read
//     through the store's own primitives: the conversation, its ingest
//     state (or the never-synced defaults), its snapshot (or none), the
//     number of items stored under its (instance, native ID) and the
//     newest one's timestamp, null when none is stored.
//
// Not here: how core maps a row onto status and which caller sees which
// rows (internal/core/status_scoping_test.go); the restriction value's
// semantics on the item read paths (visibility_items_test.go).

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// convStatusKey is the restriction key of a JSONL conversation native.
func convStatusKey(native string) store.ConversationKey {
	return store.ConversationKey{Source: testkit.JSONLInstance, Scope: native}
}

// convStatusItems is the timestamp of every item stored under (source,
// scope).
func convStatusItems(t *testing.T, s *store.Store, source, scope string) []time.Time {
	t.Helper()
	items, err := s.ListItems(context.Background(), store.ListFilter{Source: source, Scope: scope})
	must(t, err, "ListItems")
	out := make([]time.Time, 0, len(items))
	for _, it := range items {
		out = append(out, it.Timestamp)
	}
	return out
}

// convStatusDurable is ref's row as the store's own primitives hold it.
func convStatusDurable(t *testing.T, s *store.Store, ref string) store.ConversationStatusRow {
	t.Helper()
	ctx := context.Background()
	c, err := s.GetConversation(ctx, ref)
	must(t, err, "GetConversation")
	row := store.ConversationStatusRow{Ref: c.Ref, Instance: c.Instance, NativeID: c.NativeID, Name: c.Name, Kind: c.Kind}
	st, err := s.GetIngestState(ctx, ref)
	switch {
	case err == nil:
		row.BackfillComplete, row.LastSuccessfulSyncAt, row.LastErrorClass, row.FetchedCount = st.BackfillComplete, st.LastSuccessfulSyncAt, st.LastErrorClass, st.FetchedCount
	case !errors.Is(err, store.ErrNotFound):
		t.Fatalf("GetIngestState(%s): %v", ref, err)
	}
	snap, err := s.GetMembershipSnapshot(ctx, ref)
	switch {
	case err == nil:
		row.Snapshot = &snap
	case !errors.Is(err, store.ErrNotFound):
		t.Fatalf("GetMembershipSnapshot(%s): %v", ref, err)
	}
	ts := convStatusItems(t, s, c.Instance, c.NativeID)
	row.StoredCount = int64(len(ts))
	if len(ts) > 0 {
		n := slices.MaxFunc(ts, func(a, b time.Time) int { return a.Compare(b) }).UTC()
		row.NewestItemAt = &n
	}
	return row
}

func TestConversationStatusRows_Restriction(t *testing.T) {
	ctx := context.Background()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}, AdminOnly: testkit.AllAdminOnlyPopulations})
	h.JSONL.DrainQueues(t)
	s := h.Store

	// Include one more conversation, as a cycle's selection would, before
	// its first sync: no item, no ingest state, no snapshot.
	var ds []store.ConversationDescriptor
	var included []string
	for _, c := range testkit.JSONLExpectedConversations {
		ds = append(ds, store.ConversationDescriptor{Instance: testkit.JSONLInstance, NativeID: c.ID, Name: c.Name, Kind: string(c.Kind)})
		included = append(included, testkit.JSONLConversationRef(c.ID))
	}
	ds = append(ds, store.ConversationDescriptor{Instance: testkit.JSONLInstance, NativeID: testkit.ContractConversationNativeOther, Kind: string(ingest.ConversationPublicChannel)})
	emptyRef := testkit.JSONLConversationRef(testkit.ContractConversationNativeOther)
	included = append(included, emptyRef)
	slices.Sort(included)
	must(t, s.SyncIncludedConversations(ctx, testkit.JSONLInstance, ds), "SyncIncludedConversations")

	// An ingest error on channel two and a failed snapshot attempt on the
	// DM after its successful one, so those columns are read too.
	must(t, s.RecordIngestError(ctx, testkit.JSONLConversationRef(testkit.JSONLChannelTwo), string(ingest.ClassRateLimited)), "RecordIngestError")
	must(t, s.RecordMembershipFailure(ctx, testkit.JSONLConversationRef(testkit.JSONLDM), string(ingest.ClassConversationUnavailable), h.JSONL.Clock.Now()), "RecordMembershipFailure")

	// Premises: the never-snapshotted conversation has items and is not
	// included; channel one's scope holds items under other sources; the
	// rows' content varies (no state, an error, a failed snapshot).
	neverRef := testkit.JSONLConversationRef(testkit.JSONLNeverSnapshottedConversation)
	never, err := s.GetConversation(ctx, neverRef)
	must(t, err, "GetConversation(never-snapshotted)")
	if never.Included || len(convStatusItems(t, s, testkit.JSONLInstance, testkit.JSONLNeverSnapshottedConversation)) == 0 {
		t.Fatalf("premise: the never-snapshotted conversation is %+v, want stored items and not included", never)
	}
	all, err := s.ListItems(ctx, store.ListFilter{Scope: testkit.JSONLChannelOne})
	must(t, err, "ListItems(channel one's scope)")
	if mine := convStatusItems(t, s, testkit.JSONLInstance, testkit.JSONLChannelOne); len(mine) == 0 || len(all) <= len(mine) {
		t.Fatalf("premise: channel one's scope holds %d item(s), %d of them channel one's; want items under other sources too", len(all), len(mine))
	}
	if d := convStatusDurable(t, s, testkit.JSONLConversationRef(testkit.JSONLDM)); d.Snapshot == nil || d.Snapshot.LastAttemptOK || d.Snapshot.LastSuccessfulAt.IsZero() {
		t.Fatalf("premise: the DM's snapshot is %+v, want a failed attempt after a successful one", d.Snapshot)
	}
	if d := convStatusDurable(t, s, emptyRef); d.Snapshot != nil || d.StoredCount != 0 || d.NewestItemAt != nil {
		t.Fatalf("premise: the not-yet-synced conversation is %+v", d)
	}

	cases := []struct {
		name  string
		restr store.ConversationRestriction
		want  []string
	}{
		{"unrestricted", store.Unrestricted(), included},
		{"restricted to channel two", store.RestrictToConversations([]store.ConversationKey{convStatusKey(testkit.JSONLChannelTwo)}),
			[]string{testkit.JSONLConversationRef(testkit.JSONLChannelTwo)}},
		{"restricted to the excluded conversation, the DM and the not-yet-synced one", store.RestrictToConversations([]store.ConversationKey{
			convStatusKey(testkit.ContractConversationNativeOther), convStatusKey(testkit.JSONLNeverSnapshottedConversation), convStatusKey(testkit.JSONLDM),
		}), []string{emptyRef, testkit.JSONLConversationRef(testkit.JSONLDM)}},
		{"restricted to channel one's scope under another source", store.RestrictToConversations([]store.ConversationKey{
			{Source: testkit.SourceSlackfake, Scope: testkit.JSONLChannelOne},
		}), nil},
		{"restricted to a nonexistent conversation", store.RestrictToConversations([]store.ConversationKey{convStatusKey(testkit.NonexistentConversation)}), nil},
		{"restricted to the empty set", store.RestrictToConversations(nil), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := s.ConversationStatusRows(ctx, tc.restr)
			must(t, err, "ConversationStatusRows")
			var refs []string
			for _, r := range rows {
				refs = append(refs, r.Ref)
			}
			if !slices.Equal(refs, tc.want) {
				t.Fatalf("rows %v, want %v", refs, tc.want)
			}
			for _, r := range rows {
				if want := convStatusDurable(t, s, r.Ref); !reflect.DeepEqual(r, want) {
					t.Errorf("row %s\n got: %+v\nwant: %+v", r.Ref, r, want)
				}
			}
		})
	}
}
