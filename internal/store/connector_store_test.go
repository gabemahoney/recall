package store_test

// Scope: the connector persistence primitives on the 007 and 008
// tables (SR-2.2, SR-2.3): posters and their tri-state flags, accrued
// name rows and the observation sequence, conversations and the
// included set, ingest state, memberships and snapshots (including a
// partial report recorded as a failed attempt), per-item connector data
// and connector health. Each is pinned as a round-trip that survives a real close
// and reopen of the same state directory (testkit.Restart), plus the
// SR-2.3 lifetime rule for the store's item delete path.
//
// Not here: the SR-7 rules (current name, A->B->A ordering, which
// observations create posters) and the membership complete/incomplete
// semantics live in internal/core/connector_posters_test.go; the legacy
// forget lifetime case lives in internal/serve/forget_lifetime_test.go.

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func must(t *testing.T, err error, what string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func boolp(b bool) *bool { return &b }

func flagString(p *bool) string {
	if p == nil {
		return "unknown"
	}
	if *p {
		return "true"
	}
	return "false"
}

// primaryConversation is the primary conversation's descriptor.
var primaryConversation = store.ConversationDescriptor{
	Instance: testkit.ContractInstance,
	NativeID: testkit.ContractConversationNative,
	Kind:     string(ingest.ConversationPublicChannel),
}

// seedConversation stores the primary conversation, so ingest state,
// memberships and snapshots (which reference it) can be written.
func seedConversation(t *testing.T, s *store.Store) {
	t.Helper()
	must(t, s.UpsertConversation(context.Background(), primaryConversation), "UpsertConversation")
}

func TestPosters_EnsureIsIdempotentAndIdentityIsTheID(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)

	created, err := h.Store.EnsurePoster(ctx, testkit.ContractPosterID)
	must(t, err, "EnsurePoster (first)")
	if !created {
		t.Fatalf("first EnsurePoster: created = false, want true")
	}
	created, err = h.Store.EnsurePoster(ctx, testkit.ContractPosterID)
	must(t, err, "EnsurePoster (second)")
	if created {
		t.Fatalf("second EnsurePoster: created = true, want false")
	}

	ids, err := h.Store.ListPosterIDs(ctx, testkit.ContractInstance)
	must(t, err, "ListPosterIDs")
	if want := []string{testkit.ContractPosterID}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("ListPosterIDs = %v, want %v", ids, want)
	}
	p, err := h.Store.GetPoster(ctx, testkit.ContractPosterID)
	must(t, err, "GetPoster")
	// The one linked source identity is the poster's own ID (SR-7.3);
	// it is derived from the immutable ID and its two parts.
	if p.ID != testkit.ContractPosterID || p.Instance != testkit.ContractInstance || p.NativeID != testkit.ContractPosterNative {
		t.Fatalf("poster identity = (%q, %q, %q), want (%q, %q, %q)",
			p.ID, p.Instance, p.NativeID,
			testkit.ContractPosterID, testkit.ContractInstance, testkit.ContractPosterNative)
	}
	if p.IsBot != nil || p.Gone != nil || p.CurrentName != "" || len(p.Names) != 0 {
		t.Fatalf("new poster = %+v, want unknown flags, no current name, no names", p)
	}

	if _, err := h.Store.GetPoster(ctx, testkit.ContractPosterIDOther); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPoster(absent) err = %v, want ErrNotFound", err)
	}
}

func TestPosters_TriStateFlagsRoundTripAcrossReopen(t *testing.T) {
	cases := []struct {
		name        string
		isBot, gone *bool
	}{
		{"both unknown", nil, nil},
		{"both true", boolp(true), boolp(true)},
		{"both false", boolp(false), boolp(false)},
		{"bot true, gone unknown", boolp(true), nil},
		{"bot unknown, gone false", nil, boolp(false)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := testkit.OpenEmptyStore(t)
			must(t, h.Store.ApplyPosterReport(ctx, testkit.ContractPosterID, "", tc.isBot, tc.gone, testkit.ContractEpoch), "ApplyPosterReport")
			testkit.Restart(t, h)
			p, err := h.Store.GetPoster(ctx, testkit.ContractPosterID)
			must(t, err, "GetPoster")
			if flagString(p.IsBot) != flagString(tc.isBot) || flagString(p.Gone) != flagString(tc.gone) {
				t.Fatalf("flags after reopen = (bot %s, gone %s), want (bot %s, gone %s)",
					flagString(p.IsBot), flagString(p.Gone), flagString(tc.isBot), flagString(tc.gone))
			}
		})
	}
}

func TestNames_UnseenCreatesOneRowAndKnownMovesOnlyLastSeen(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	t1 := testkit.ContractEpoch
	t2 := t1.Add(time.Hour)

	must(t, h.Store.RecordNameObservation(ctx, testkit.ContractPosterID, testkit.ContractNameA, t1), "first observation")
	seq1, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	p, err := h.Store.GetPoster(ctx, testkit.ContractPosterID)
	must(t, err, "GetPoster")
	want := store.PosterName{
		Name:         testkit.ContractNameA,
		LookupForm:   testkit.ContractLookupTwoTokens,
		FirstSeen:    t1,
		LastSeen:     t1,
		FirstSeenSeq: seq1,
		LastSeenSeq:  seq1,
	}
	if !reflect.DeepEqual(p.Names, []store.PosterName{want}) {
		t.Fatalf("names after an unseen name = %+v, want [%+v]", p.Names, want)
	}

	// The same name again, with surrounding whitespace: no new row, the
	// stored text and first-seen fields are kept, last-seen moves.
	must(t, h.Store.RecordNameObservation(ctx, testkit.ContractPosterID, testkit.ContractNameAPadded, t2), "second observation")
	seq2, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	if seq2 <= seq1 {
		t.Fatalf("sequence after second observation = %d, want > %d", seq2, seq1)
	}
	p, err = h.Store.GetPoster(ctx, testkit.ContractPosterID)
	must(t, err, "GetPoster")
	want.LastSeen, want.LastSeenSeq = t2, seq2
	if !reflect.DeepEqual(p.Names, []store.PosterName{want}) {
		t.Fatalf("names after a known name = %+v, want [%+v]", p.Names, want)
	}
}

func TestNames_EveryRowStoresItsLookupForm(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	names := []string{testkit.ContractNameA, testkit.ContractNameDecomposed, testkit.ContractLookupInSharpS, testkit.ContractLookupInAt}
	for i, n := range names {
		must(t, h.Store.RecordNameObservation(ctx, testkit.ContractPosterID, n, testkit.ContractEpoch.Add(time.Duration(i)*time.Second)), "RecordNameObservation")
	}
	p, err := h.Store.GetPoster(ctx, testkit.ContractPosterID)
	must(t, err, "GetPoster")
	if len(p.Names) != len(names) {
		t.Fatalf("got %d name rows, want %d", len(p.Names), len(names))
	}
	for i, n := range p.Names {
		if n.Name != namenorm.Compare(names[i]) {
			t.Errorf("row %d name = %q, want compare form %q", i, n.Name, namenorm.Compare(names[i]))
		}
		if n.LookupForm == "" || n.LookupForm != namenorm.Lookup(names[i]) {
			t.Errorf("row %d lookup form = %q, want %q", i, n.LookupForm, namenorm.Lookup(names[i]))
		}
	}
}

func TestObservationSequence_StrictlyIncreasingAndDurableAcrossReopen(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)

	seq, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence")
	if seq != 0 {
		t.Fatalf("fresh store sequence = %d, want 0", seq)
	}
	// Three observations in the same second still take three
	// increasing numbers.
	var prev int64
	for _, n := range []string{testkit.ContractNameA, testkit.ContractNameB, testkit.ContractNameA} {
		must(t, h.Store.RecordNameObservation(ctx, testkit.ContractPosterID, n, testkit.ContractEpoch), "RecordNameObservation")
		cur, err := h.Store.LastObservationSequence(ctx)
		must(t, err, "LastObservationSequence")
		if cur <= prev {
			t.Fatalf("sequence %d after %d: not strictly increasing", cur, prev)
		}
		prev = cur
	}

	testkit.Restart(t, h)
	afterReopen, err := h.Store.LastObservationSequence(ctx)
	must(t, err, "LastObservationSequence after reopen")
	if afterReopen != prev {
		t.Fatalf("sequence after reopen = %d, want %d", afterReopen, prev)
	}
	must(t, h.Store.RecordNameObservation(ctx, testkit.ContractPosterIDOther, testkit.ContractNameB, testkit.ContractEpoch), "observation after reopen")
	p, err := h.Store.GetPoster(ctx, testkit.ContractPosterIDOther)
	must(t, err, "GetPoster")
	if got := p.Names[0].FirstSeenSeq; got <= prev {
		t.Fatalf("first observation after reopen took sequence %d, want > %d (never reused)", got, prev)
	}
}

// connectorSnapshot is every connector read model the store returns
// for the fixture, so a reopen can be compared to it wholesale.
type connectorSnapshot struct {
	Poster        store.Poster
	Conversations []store.Conversation
	IngestState   store.IngestState
	Memberships   []store.Membership
	Snapshot      store.MembershipSnapshot
	ItemData      store.ConnectorItem
	Health        []store.ConnectorHealth
}

func readConnectorSnapshot(t *testing.T, s *store.Store, itemID int64) connectorSnapshot {
	t.Helper()
	ctx := context.Background()
	var snap connectorSnapshot
	var err error
	snap.Poster, err = s.GetPoster(ctx, testkit.ContractPosterID)
	must(t, err, "GetPoster")
	snap.Conversations, err = s.ListConversations(ctx, testkit.ContractInstance)
	must(t, err, "ListConversations")
	snap.IngestState, err = s.GetIngestState(ctx, testkit.ContractConversationRef)
	must(t, err, "GetIngestState")
	snap.Memberships, err = s.ListConversationMemberships(ctx, testkit.ContractConversationRef)
	must(t, err, "ListConversationMemberships")
	snap.Snapshot, err = s.GetMembershipSnapshot(ctx, testkit.ContractConversationRef)
	must(t, err, "GetMembershipSnapshot")
	snap.ItemData, err = s.GetConnectorItemData(ctx, itemID)
	must(t, err, "GetConnectorItemData")
	snap.Health, err = s.ListConnectorHealth(ctx)
	must(t, err, "ListConnectorHealth")
	return snap
}

func TestConnectorState_RoundTripsSurviveReopen(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	s := h.Store
	t1 := testkit.ContractEpoch
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)
	extID := testkit.FakeExternalID(testkit.ContractConversationNative, testkit.ContractMessageNative)

	// Conversations: the primary stored with a name, then both listed
	// as included (the primary with no name, which keeps the stored
	// one, and a new kind), then only the primary: the second stays
	// stored but is no longer included.
	must(t, s.UpsertConversation(ctx, store.ConversationDescriptor{
		Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNative,
		Name: testkit.ContractNameA, Kind: string(ingest.ConversationPublicChannel),
	}), "UpsertConversation")
	primary := store.ConversationDescriptor{
		Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNative,
		Kind: string(ingest.ConversationPrivateChannel),
	}
	must(t, s.SyncIncludedConversations(ctx, testkit.ContractInstance, []store.ConversationDescriptor{primary, {
		Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNativeOther,
		Kind: string(ingest.ConversationGroupDM),
	}}), "SyncIncludedConversations (both)")
	must(t, s.SyncIncludedConversations(ctx, testkit.ContractInstance, []store.ConversationDescriptor{primary}),
		"SyncIncludedConversations (primary only)")

	// A poster report with a name and both flags.
	must(t, s.ApplyPosterReport(ctx, testkit.ContractPosterID, testkit.ContractNameA, boolp(true), boolp(false), t1), "ApplyPosterReport")

	// A connector item: hash and author name at ingest. It also counts
	// one fetched message.
	item, err := s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: testkit.ContractInstance, ExternalID: extID, Scope: testkit.ContractConversationNative,
			Timestamp: t1, Author: testkit.ContractPosterID, Text: testkit.ContractMessageText,
		},
		ConversationRef: testkit.ContractConversationRef,
		RawTextHash:     core.RawTextHash(testkit.ContractMessageText),
		AuthorName:      testkit.ContractNameA,
		Posters:         []string{testkit.ContractPosterID},
		ObservedAt:      t1,
	})
	must(t, err, "InsertConnectorItem")

	// Ingest state: progress, then an error that keeps the cursor and
	// sync time, then a fetched-count adjustment.
	must(t, s.RecordIngestProgress(ctx, testkit.ContractConversationRef, testkit.ContractMessageNative, true, t2), "RecordIngestProgress")
	must(t, s.RecordIngestProgress(ctx, testkit.ContractConversationRef, testkit.ContractMessageNative, false, t2), "RecordIngestProgress (not caught up)")
	must(t, s.RecordIngestError(ctx, testkit.ContractConversationRef, string(ingest.ClassRateLimited)), "RecordIngestError")
	must(t, s.AdjustFetchedCount(ctx, testkit.ContractConversationRef, 2), "AdjustFetchedCount")

	// Membership: a successful complete snapshot, then a failed one.
	_, err = s.ApplyMembershipReport(ctx, testkit.ContractConversationRef, store.MembershipInput{
		Members: []string{testkit.ContractPosterID}, Complete: true,
	}, t2)
	must(t, err, "ApplyMembershipReport")
	must(t, s.RecordMembershipFailure(ctx, testkit.ContractConversationRef, string(ingest.ClassConversationUnavailable), t3), "RecordMembershipFailure")

	// Health: a full write, then a write with zero times keeps them.
	must(t, s.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: core.ConnectorStateOK, LastSuccessfulCycleAt: t2, LastFullPosterRefreshAt: t1,
	}), "UpdateConnectorHealth")
	must(t, s.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: string(ingest.ClassMalformedSource), ErrorDetail: (&ingest.Error{Line: 12}).HealthDetail(),
	}), "UpdateConnectorHealth (error)")

	want := connectorSnapshot{
		Poster: store.Poster{
			ID: testkit.ContractPosterID, Instance: testkit.ContractInstance, NativeID: testkit.ContractPosterNative,
			IsBot: boolp(true), Gone: boolp(false), CurrentName: testkit.ContractNameA,
			Names: []store.PosterName{{
				Name: testkit.ContractNameA, LookupForm: testkit.ContractLookupTwoTokens,
				FirstSeen: t1, LastSeen: t1, FirstSeenSeq: 1, LastSeenSeq: 2,
			}},
		},
		Conversations: []store.Conversation{
			{Ref: testkit.ContractConversationRef, Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNative,
				Name: testkit.ContractNameA, Kind: string(ingest.ConversationPrivateChannel), Included: true},
			{Ref: testkit.ContractConversationRefOther, Instance: testkit.ContractInstance, NativeID: testkit.ContractConversationNativeOther,
				Kind: string(ingest.ConversationGroupDM)},
		},
		IngestState: store.IngestState{
			ConversationRef: testkit.ContractConversationRef, Cursor: testkit.ContractMessageNative,
			BackfillComplete: true, LastSuccessfulSyncAt: t2,
			LastErrorClass: string(ingest.ClassRateLimited), FetchedCount: 3,
		},
		Memberships: []store.Membership{{
			Instance: testkit.ContractInstance, ConversationRef: testkit.ContractConversationRef,
			PosterID: testkit.ContractPosterID, FirstSeen: t2, LastSeen: t2, IsCurrent: true,
		}},
		Snapshot: store.MembershipSnapshot{
			ConversationRef: testkit.ContractConversationRef, LastSuccessfulAt: t2, Complete: true,
			LastAttemptAt: t3, LastAttemptOK: false, LastErrorClass: string(ingest.ClassConversationUnavailable),
		},
		ItemData: store.ConnectorItem{
			ItemID: item.ID, Text: testkit.ContractMessageText,
			RawTextHash: core.RawTextHash(testkit.ContractMessageText), AuthorName: testkit.ContractNameA,
		},
		Health: []store.ConnectorHealth{{
			Instance: testkit.ContractInstance, State: string(ingest.ClassMalformedSource), ErrorDetail: "line 12",
			LastSuccessfulCycleAt: t2, LastFullPosterRefreshAt: t1,
		}},
	}

	before := readConnectorSnapshot(t, s, item.ID)
	if !reflect.DeepEqual(before, want) {
		t.Fatalf("round-trip mismatch\n got: %+v\nwant: %+v", before, want)
	}
	testkit.Restart(t, h)
	after := readConnectorSnapshot(t, h.Store, item.ID)
	if !reflect.DeepEqual(after, want) {
		t.Fatalf("state changed across reopen\n got: %+v\nwant: %+v", after, want)
	}
}

func TestFetchedCount_NeverBelowZero(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	seedConversation(t, h.Store)
	must(t, h.Store.AdjustFetchedCount(ctx, testkit.ContractConversationRef, 1), "AdjustFetchedCount(+1)")
	must(t, h.Store.AdjustFetchedCount(ctx, testkit.ContractConversationRef, -3), "AdjustFetchedCount(-3)")
	st, err := h.Store.GetIngestState(ctx, testkit.ContractConversationRef)
	must(t, err, "GetIngestState")
	if st.FetchedCount != 0 {
		t.Fatalf("fetched count = %d, want 0 (clamped)", st.FetchedCount)
	}
}

// TestMembership_PartialReportAppliesRowsAndRecordsAFailedAttempt: a
// partial report changes the rows exactly as a successful one does and,
// in the same transaction, records a failed attempt with its class,
// keeping the last successful snapshot's time and completeness. An
// empty class is refused and writes nothing.
func TestMembership_PartialReportAppliesRowsAndRecordsAFailedAttempt(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	s := h.Store
	seedConversation(t, s)
	third := testkit.ContractInstance + ":" + testkit.ContractPosterNativeThird
	t1 := testkit.ContractEpoch
	t2 := t1.Add(time.Minute)
	_, err := s.ApplyMembershipReport(ctx, testkit.ContractConversationRef, store.MembershipInput{
		Members: []string{testkit.ContractPosterID, testkit.ContractPosterIDOther}, Complete: true,
	}, t1)
	must(t, err, "ApplyMembershipReport")

	ch, err := s.ApplyPartialMembershipReport(ctx, testkit.ContractConversationRef, store.MembershipInput{
		Members: []string{testkit.ContractPosterIDOther, third},
	}, string(ingest.ClassRateLimited), t2)
	must(t, err, "ApplyPartialMembershipReport")
	wantChange := store.MembershipChange{Joined: []string{third}, Left: []string{testkit.ContractPosterID}, CreatedPosters: []string{third}}
	if !reflect.DeepEqual(ch, wantChange) {
		t.Fatalf("change = %+v, want %+v", ch, wantChange)
	}
	readBoth := func() ([]store.Membership, store.MembershipSnapshot) {
		t.Helper()
		ms, err := s.ListConversationMemberships(ctx, testkit.ContractConversationRef)
		must(t, err, "ListConversationMemberships")
		snap, err := s.GetMembershipSnapshot(ctx, testkit.ContractConversationRef)
		must(t, err, "GetMembershipSnapshot")
		return ms, snap
	}
	row := func(pid string, first, last time.Time, current bool) store.Membership {
		return store.Membership{Instance: testkit.ContractInstance, ConversationRef: testkit.ContractConversationRef,
			PosterID: pid, FirstSeen: first, LastSeen: last, IsCurrent: current}
	}
	wantRows := []store.Membership{
		row(testkit.ContractPosterID, t1, t1, false),
		row(testkit.ContractPosterIDOther, t1, t2, true),
		row(third, t2, t2, true),
	}
	wantSnap := store.MembershipSnapshot{
		ConversationRef: testkit.ContractConversationRef, LastSuccessfulAt: t1, Complete: true,
		LastAttemptAt: t2, LastAttemptOK: false, LastErrorClass: string(ingest.ClassRateLimited),
	}
	ms, snap := readBoth()
	if !reflect.DeepEqual(ms, wantRows) || !reflect.DeepEqual(snap, wantSnap) {
		t.Fatalf("after a partial report\n rows: %+v\nwant: %+v\n snapshot: %+v\nwant: %+v", ms, wantRows, snap, wantSnap)
	}

	if _, err := s.ApplyPartialMembershipReport(ctx, testkit.ContractConversationRef, store.MembershipInput{
		Members: []string{testkit.ContractPosterID}, Complete: true,
	}, "", t2.Add(time.Minute)); err == nil {
		t.Fatalf("ApplyPartialMembershipReport with an empty class: nil error, want a refusal")
	}
	if ms, snap := readBoth(); !reflect.DeepEqual(ms, wantRows) || !reflect.DeepEqual(snap, wantSnap) {
		t.Fatalf("a refused partial report wrote rows %+v or snapshot %+v", ms, snap)
	}
}

// TestLifetimes_ItemDeleteKeepsPostersNamesAndMemberships pins SR-2.3
// for the store's delete path: propagating an item's delete removes
// the item and its connector data, and leaves every poster, name and
// membership row as it was.
func TestLifetimes_ItemDeleteKeepsPostersNamesAndMemberships(t *testing.T) {
	ctx := context.Background()
	h := testkit.OpenEmptyStore(t)
	s := h.Store
	must(t, s.SyncIncludedConversations(ctx, testkit.ContractInstance, []store.ConversationDescriptor{primaryConversation}),
		"SyncIncludedConversations")
	must(t, s.ApplyPosterReport(ctx, testkit.ContractPosterID, testkit.ContractNameB, nil, nil, testkit.ContractEpoch), "ApplyPosterReport")
	item, err := s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: testkit.ContractInstance, ExternalID: testkit.FakeExternalID(testkit.ContractConversationNative, testkit.ContractMessageNative),
			Scope: testkit.ContractConversationNative, Timestamp: testkit.ContractEpoch,
			Author: testkit.ContractPosterID, Text: testkit.ContractMessageText,
		},
		ConversationRef: testkit.ContractConversationRef,
		RawTextHash:     core.RawTextHash(testkit.ContractMessageText),
		AuthorName:      testkit.ContractNameAuthor,
		Posters:         []string{testkit.ContractPosterID, testkit.ContractPosterIDOther},
		ObservedAt:      testkit.ContractEpoch,
	})
	must(t, err, "InsertConnectorItem")
	_, err = s.ApplyMembershipReport(ctx, testkit.ContractConversationRef, store.MembershipInput{
		Members: []string{testkit.ContractPosterID, testkit.ContractPosterIDOther}, Complete: true,
	}, testkit.ContractEpoch)
	must(t, err, "ApplyMembershipReport")

	readPeople := func() ([]store.Poster, []store.Membership) {
		t.Helper()
		var ps []store.Poster
		for _, id := range []string{testkit.ContractPosterID, testkit.ContractPosterIDOther} {
			p, err := s.GetPoster(ctx, id)
			must(t, err, "GetPoster")
			ps = append(ps, p)
		}
		ms, err := s.ListConversationMemberships(ctx, testkit.ContractConversationRef)
		must(t, err, "ListConversationMemberships")
		return ps, ms
	}
	postersBefore, membershipsBefore := readPeople()
	if len(postersBefore[0].Names) != 2 || len(membershipsBefore) != 2 {
		t.Fatalf("fixture: names %d, memberships %d, want 2 and 2", len(postersBefore[0].Names), len(membershipsBefore))
	}

	must(t, s.PropagateDelete(ctx, store.DeletePropagation{ItemID: item.ID}), "PropagateDelete")

	if exists, err := s.ItemExistsByID(ctx, item.ID); err != nil || exists {
		t.Fatalf("item exists after delete = %v (err %v), want false", exists, err)
	}
	if _, err := s.GetConnectorItemData(ctx, item.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("connector item data after delete: err = %v, want ErrNotFound", err)
	}
	postersAfter, membershipsAfter := readPeople()
	if !reflect.DeepEqual(postersAfter, postersBefore) {
		t.Fatalf("posters or names changed by item delete\n got: %+v\nwant: %+v", postersAfter, postersBefore)
	}
	if !reflect.DeepEqual(membershipsAfter, membershipsBefore) {
		t.Fatalf("memberships changed by item delete\n got: %+v\nwant: %+v", membershipsAfter, membershipsBefore)
	}
}
