package store_test

// Scope: the connector persistence primitives on the 007 and 008
// tables: posters and their tri-state flags, accrued
// name rows and the observation sequence, conversations and the
// included set, ingest state, memberships and snapshots (including a
// partial report recorded as a failed attempt), per-item connector data
// and connector health, including Credential replacement, validation and
// coherent health/Credential/Tenant/purge snapshots and read-only purge scalars.
// Each is pinned as a round-trip that survives a real close
// and reopen of the same state directory (testkit.Restart), plus the
// The lifetime rule for the store's item delete path.
//
// Not here: the rules (current name, A->B->A ordering, which
// observations create posters) and the membership complete/incomplete
// semantics live in internal/core/connector_posters_test.go.

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/ncruces/go-sqlite3"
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
	// The one linked source identity is the poster's own ID;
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

func readCredentialStatus(t *testing.T, s *store.Store) []store.ConnectorStatusSnapshot {
	t.Helper()
	got, err := s.ListConnectorStatusSnapshots(t.Context())
	must(t, err, "ListConnectorStatusSnapshots")
	return got
}

func TestConnectorCredentials_ReplacementPreservationAndReopen(t *testing.T) {
	ctx := t.Context()
	h := testkit.OpenEmptyStore(t)
	testkit.RecordTopicTx(t, h.Store)
	clock := testkit.NewTestClock(testkit.ContractEpoch)
	if got := readCredentialStatus(t, h.Store); len(got) != 0 {
		t.Fatal("empty store has a status snapshot")
	}
	first := clock.Now()
	reports := []store.ConnectorCredential{
		{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, PosterID: testkit.ContractPosterID},
		{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateDuplicate, PosterID: testkit.ContractPosterID, DuplicateOf: testkit.SecretsTokenKey},
		{Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateMissingScope, NeededScope: "users:read,team.meta_2"},
	}
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: core.ConnectorStateDegraded, LastSuccessfulCycleAt: first, LastFullPosterRefreshAt: first,
		RateLimited: true, At: first, ReplaceListExcluded: true, ListExcluded: []string{testkit.ContractPosterIDOther},
		ReplaceCredentials: true, Credentials: []store.ConnectorCredential{reports[2], reports[1], reports[0]},
	}), "seed reports in reverse name order")
	otherReports := []store.ConnectorCredential{{
		Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, NeededScope: "unrecognized",
		PosterID: testkit.ContractInstanceOther + ":" + testkit.ContractPosterNative,
	}}
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstanceOther, store.HealthUpdate{
		State: string(ingest.ClassAuth), ReplaceCredentials: true, Credentials: otherReports,
	}), "seed other instance")
	health := store.ConnectorHealth{
		Instance: testkit.ContractInstance, State: core.ConnectorStateDegraded,
		LastSuccessfulCycleAt: first, LastFullPosterRefreshAt: first,
		RateLimited: true, ListExcluded: []string{testkit.ContractPosterIDOther},
	}
	want := []store.ConnectorStatusSnapshot{
		{Instance: testkit.ContractInstanceOther, Health: &store.ConnectorHealth{Instance: testkit.ContractInstanceOther, State: string(ingest.ClassAuth)}, Credentials: otherReports},
		{Instance: testkit.ContractInstance, Health: &health, Credentials: reports},
	}
	check := func() {
		t.Helper()
		if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, want) {
			t.Fatal("health/report snapshots differ from the expected complete instance states")
		}
	}
	check()
	// Distinct Tenant and purge states must join the same instance as health
	// and Credentials; a health-only instance still has no synthetic purge.
	for i := range want {
		tenantID := testkit.ContractConversationNative
		if i == 0 {
			tenantID = testkit.ContractConversationNativeOther
		}
		tenant, err := h.Store.BindConnectorTenant(ctx, want[i].Instance, tenantID, first)
		must(t, err, "bind status Tenant")
		purge, err := h.Store.EnsureConnectorPurge(ctx, want[i].Instance)
		must(t, err, "initialize status purge")
		if i == 0 {
			purge, err = h.Store.FixConnectorPurge(ctx, want[i].Instance, nil, first)
			must(t, err, "complete empty status purge")
		}
		want[i].Tenant, want[i].Purge = &tenant, &purge
	}
	check()
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	check()
	var posters int
	must(t, h.Store.DB().QueryRowContext(ctx, `SELECT count(*) FROM posters`).Scan(&posters), "count posters")
	if posters != 0 {
		t.Fatal("Credential reports created poster rows")
	}

	clock.Advance(time.Minute)
	// Omission keeps reports, even if an ignored payload would be invalid.
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: string(ingest.ClassSourceUnavailable), ErrorDetail: "retry later", RateLimited: true, At: clock.Now(),
		Credentials: []store.ConnectorCredential{{}},
	}), "preserve reports")
	health.State, health.ErrorDetail = string(ingest.ClassSourceUnavailable), "retry later"
	check()
	var limitedSince int64
	must(t, h.Store.DB().QueryRowContext(ctx, `SELECT limited_since FROM connector_rate_limits WHERE instance=?`, testkit.ContractInstance).Scan(&limitedSince), "rate-limit start")
	if limitedSince != first.Unix() {
		t.Fatal("health update moved the beginning of an existing rate limit")
	}

	// Retained names lose their old identity, duplicate and scope notes;
	// the omitted name retires.
	replacement := []store.ConnectorCredential{
		{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK},
		{Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateOK},
	}
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: core.ConnectorStateOK, LastSuccessfulCycleAt: clock.Now(), ReplaceCredentials: true, Credentials: replacement,
	}), "replace reports")
	health.State, health.ErrorDetail, health.RateLimited = core.ConnectorStateOK, "", false
	health.LastSuccessfulCycleAt = clock.Now()
	want[1].Credentials = replacement
	check()
	var optionalValues int
	must(t, h.Store.DB().QueryRowContext(ctx, `SELECT count(*) FROM connector_credentials WHERE instance=?
		AND (poster_id IS NOT NULL OR duplicate_of IS NOT NULL OR needed_scope IS NOT NULL)`, testkit.ContractInstance).
		Scan(&optionalValues), "optional fields")
	if optionalValues != 0 {
		t.Fatal("empty optional report fields were not stored as NULL")
	}
	must(t, h.Store.UpdateConnectorHealth(ctx, testkit.ContractInstance, store.HealthUpdate{
		State: core.ConnectorStateOK, ReplaceCredentials: true, ReplaceListExcluded: true,
	}), "clear reports and list warning")
	want[1].Credentials, health.ListExcluded = nil, nil
	check()
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	check()
}

// credentialUpdate exercises every adjunct a failed replacement must roll back.
func credentialUpdate(at time.Time, reports ...store.ConnectorCredential) store.HealthUpdate {
	return store.HealthUpdate{
		State: core.ConnectorStateDegraded, ErrorDetail: "new generation",
		LastSuccessfulCycleAt: at, LastFullPosterRefreshAt: at,
		ReplaceListExcluded: true, ListExcluded: []string{testkit.ContractPosterIDOther},
		ReplaceCredentials: true, Credentials: reports,
	}
}

func seedCredentialHealth(t *testing.T, s *store.Store) {
	t.Helper()
	must(t, s.UpdateConnectorHealth(t.Context(), testkit.ContractInstance, store.HealthUpdate{
		State: core.ConnectorStateOK, LastSuccessfulCycleAt: testkit.ContractEpoch, LastFullPosterRefreshAt: testkit.ContractEpoch,
		RateLimited: true, At: testkit.ContractEpoch,
		ReplaceListExcluded: true, ListExcluded: []string{testkit.ContractPosterID},
		ReplaceCredentials: true, Credentials: []store.ConnectorCredential{{
			Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateOK, PosterID: testkit.ContractPosterID,
		}},
	}), "seed complete health")
}

func TestConnectorCredentials_InvalidReplacementLeavesWholeState(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	seedCredentialHealth(t, h.Store)
	before := readCredentialStatus(t, h.Store)
	secret := testkit.NewAdminSecret(t)
	for _, tc := range []struct {
		name, field, value, diagnostic string
	}{
		{"empty instance", "instance", "", "instance name"},
		{"reserved instance", "instance", "slack", "instance name"},
		{"instance length", "instance", secret.Reveal(), "instance name"},
		{"instance characters", "instance", "bad:instance", "instance name"},
		{"empty key", "credential", "", "invalid credential name"},
		{"key initial digit", "credential", "9" + secret.Reveal(), "invalid credential name"},
		{"key punctuation", "credential", "reader-key", "invalid credential name"},
		{"key non-ASCII", "credential", "readeré", "invalid credential name"},
		{"repeated key", "credential", testkit.SecretsTokenKey, "duplicate credential report"},
		{"duplicate key grammar", "duplicate", "!" + secret.Reveal(), "invalid duplicate credential name"},
		{"native ID alone", "poster", testkit.ContractPosterNative, "credential poster ID"},
		{"empty native ID", "poster", testkit.ContractInstance + ":", "credential poster ID"},
		{"wrong instance", "poster", testkit.ContractInstanceOther + ":" + testkit.ContractPosterNative, "credential poster ID"},
		{"poster whitespace", "poster", testkit.ContractInstance + ":" + secret.Reveal() + " ", "credential poster ID"},
		{"scope empty component", "scope", "users:read,,team:read", "invalid credential needed scope"},
		{"scope trailing comma", "scope", "users:read,", "invalid credential needed scope"},
		{"scope uppercase", "scope", "Users:read", "invalid credential needed scope"},
		{"scope punctuation", "scope", "users-read", "invalid credential needed scope"},
		{"scope whitespace", "scope", secret.Reveal() + "\n", "invalid credential needed scope"},
		{"empty state", "state", "", "invalid credential state"},
		{"unknown state", "state", secret.Reveal(), "invalid credential state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := testkit.ContractInstance
			later := store.ConnectorCredential{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK}
			switch tc.field {
			case "instance":
				instance = tc.value
			case "credential":
				later.Credential = tc.value
			case "duplicate":
				later.State, later.DuplicateOf = ingest.CredentialStateDuplicate, tc.value
			case "poster":
				later.PosterID = tc.value
			case "scope":
				later.State, later.NeededScope = ingest.CredentialStateMissingScope, tc.value
			case "state":
				later.State = ingest.CredentialState(tc.value)
			}
			u := credentialUpdate(testkit.ContractEpoch.Add(time.Minute),
				store.ConnectorCredential{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}, later)
			err := h.Store.UpdateConnectorHealth(t.Context(), instance, u)
			if err == nil {
				t.Fatal("invalid replacement accepted")
			}
			testkit.AssertNoSecrets(t, "Credential validation error", []byte(err.Error()), secret)
			if !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatal("invalid replacement returned a different diagnostic category")
			}
			if tc.value != "" && strings.Contains(err.Error(), tc.value) {
				t.Fatal("validation diagnostic echoed the rejected value")
			}
			if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, before) {
				t.Fatal("invalid replacement changed health, reports, timestamps, rate limits or list exclusions")
			}
		})
	}
}

func TestConnectorCredentials_SQLFailureRollsBackReplacement(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	seedCredentialHealth(t, h.Store)
	before := readCredentialStatus(t, h.Store)
	secret := testkit.NewAdminSecret(t)
	// The second INSERT fails only after the old reports have been deleted,
	// the first new report inserted and the health/list/rate rows changed.
	trigger := `CREATE TRIGGER fail_credential_replacement BEFORE INSERT ON connector_credentials
		WHEN NEW.credential = '` + testkit.SecretsTokenKeyOther + `'
		AND EXISTS (SELECT 1 FROM connector_credentials WHERE instance=NEW.instance AND credential='` + testkit.SecretsTokenKey + `')
		BEGIN SELECT RAISE(ABORT, '` + secret.Reveal() + `'); END`
	_, err := h.Store.DB().ExecContext(t.Context(), trigger)
	if err != nil {
		testkit.AssertNoSecrets(t, "trigger setup", []byte(err.Error()), secret)
		t.Fatal("could not install Credential failure trigger")
	}
	u := credentialUpdate(testkit.ContractEpoch.Add(time.Minute),
		store.ConnectorCredential{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth},
		store.ConnectorCredential{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK})
	err = h.Store.UpdateConnectorHealth(t.Context(), testkit.ContractInstance, u)
	if err == nil {
		t.Fatal("replacement did not reach the failing second insert")
	}
	testkit.AssertNoSecrets(t, "Credential SQL error", []byte(err.Error()), secret)
	if !strings.Contains(err.Error(), "credentials write failed") {
		t.Fatal("SQL failure did not return the fixed Credential-write diagnostic")
	}
	if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, before) {
		t.Fatal("failed replacement left a partially updated status")
	}
	var limitedSince int64
	must(t, h.Store.DB().QueryRowContext(t.Context(), `SELECT limited_since FROM connector_rate_limits WHERE instance=?`, testkit.ContractInstance).Scan(&limitedSince), "rolled-back rate limit")
	if limitedSince != testkit.ContractEpoch.Unix() {
		t.Fatal("failed replacement changed rate-limit start")
	}
	testkit.Restart(t, h)
	if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, before) {
		t.Fatal("rollback did not survive reopen")
	}
	_, err = h.Store.DB().ExecContext(t.Context(), `DROP TRIGGER fail_credential_replacement`)
	must(t, err, "remove Credential failure trigger")
	must(t, h.Store.UpdateConnectorHealth(t.Context(), testkit.ContractInstance, u), "retry replacement")
	wantHealth := store.ConnectorHealth{
		Instance: testkit.ContractInstance, State: u.State, ErrorDetail: u.ErrorDetail,
		LastSuccessfulCycleAt: u.LastSuccessfulCycleAt, LastFullPosterRefreshAt: u.LastFullPosterRefreshAt,
		ListExcluded: u.ListExcluded,
	}
	want := []store.ConnectorStatusSnapshot{{Instance: testkit.ContractInstance, Health: &wantHealth, Credentials: u.Credentials}}
	if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, want) {
		t.Fatal("retry did not replace the whole generation")
	}
}

func TestConnectorCredentials_SnapshotKeepsOneGenerationDuringCommit(t *testing.T) {
	for _, barrier := range []string{"connector_credentials", "connector_tenants", "connector_purges"} {
		t.Run(barrier, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			seedCredentialHealth(t, h.Store)
			_, err := h.Store.EnsureConnectorPurge(t.Context(), testkit.ContractInstance)
			must(t, err, "initialize pending purge")
			before := readCredentialStatus(t, h.Store)
			writer, err := store.Open(h.StateDir)
			must(t, err, "open concurrent writer")
			testkit.RecordTopicTx(t, writer)
			t.Cleanup(func() { _ = writer.Close() })
			at := testkit.ContractEpoch.Add(time.Minute)
			u := credentialUpdate(at,
				store.ConnectorCredential{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth})
			tenant := store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: testkit.ContractConversationNative, BoundAt: at}
			purge := store.ConnectorPurge{Instance: testkit.ContractInstance, State: store.ConnectorPurgeStateDone, FixedAt: at, CompletedAt: at}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			wrote := false
			var writeErr error
			// Health established the snapshot before this controlled barrier.
			// Commit health/Credentials, then Tenant, then purge on the writer.
			// These are independent commits: old health with either new adjunct
			// never existed, so separate reads cannot pass by a lucky ordering.
			tpAuthorizer(t, h.Store, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
				if action == sqlite3.AUTH_READ && table == barrier && !wrote {
					wrote = true
					writeErr = writer.UpdateConnectorHealth(ctx, testkit.ContractInstance, u)
					if writeErr == nil {
						_, writeErr = writer.BindConnectorTenant(ctx, tenant.Instance, tenant.TenantID, at)
					}
					if writeErr == nil {
						_, writeErr = writer.FixConnectorPurge(ctx, purge.Instance, nil, at)
					}
					if writeErr != nil {
						return sqlite3.AUTH_DENY
					}
				}
				return sqlite3.AUTH_OK
			})
			got, readErr := h.Store.ListConnectorStatusSnapshots(ctx)
			tpAuthorizer(t, h.Store, nil)
			must(t, writeErr, "commit between snapshot components")
			must(t, readErr, "snapshot during concurrent commits")
			if !wrote {
				t.Fatal("snapshot did not reach the controlled writer interleaving")
			}
			if !reflect.DeepEqual(got, before) {
				t.Fatal("snapshot mixed health, Credential, Tenant or purge generations")
			}
			wantHealth := store.ConnectorHealth{
				Instance: testkit.ContractInstance, State: u.State, ErrorDetail: u.ErrorDetail,
				LastSuccessfulCycleAt: u.LastSuccessfulCycleAt, LastFullPosterRefreshAt: u.LastFullPosterRefreshAt,
				ListExcluded: u.ListExcluded,
			}
			want := []store.ConnectorStatusSnapshot{{
				Instance: testkit.ContractInstance, Health: &wantHealth, Credentials: u.Credentials, Tenant: &tenant, Purge: &purge,
			}}
			if fresh := readCredentialStatus(t, h.Store); !reflect.DeepEqual(fresh, want) {
				t.Fatal("next snapshot did not see the committed generation")
			}
		})
	}
}

func TestConnectorCredentials_SnapshotIncludesReportsWithoutHealth(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	seedCredentialHealth(t, h.Store)
	want := readCredentialStatus(t, h.Store)
	// No foreign key requires a health row; preserve diagnostics if it is absent.
	_, err := h.Store.DB().ExecContext(t.Context(), `DELETE FROM connector_health WHERE instance=?`, testkit.ContractInstance)
	must(t, err, "remove health row")
	want[0].Health = nil
	if got := readCredentialStatus(t, h.Store); !reflect.DeepEqual(got, want) {
		t.Fatal("snapshot dropped reports that have no health row")
	}
}

func TestConnectorStatusSnapshot_PurgeScalarsAreReadOnly(t *testing.T) {
	for _, scenario := range []string{"absent", "pending", "refused", "running partly drained", "running drained", "done", "done zero"} {
		t.Run(scenario, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			ctx := t.Context()
			instance := testkit.ContractInstance
			at := testkit.ContractEpoch.Add(time.Hour)
			population := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative,
				testkit.ContractConversationNativeOther, testkit.ContractConversationNativeExcluded)
			want := []store.ConnectorStatusSnapshot{}
			if scenario != "absent" {
				_, err := h.Store.EnsureConnectorPurge(ctx, instance)
				must(t, err, "initialize purge without health")
				p := store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStatePending}
				switch scenario {
				case "refused":
					listing := purgeStateListing(t, h.Store, instance)
					_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at)
					must(t, err, "record standing refusal")
					p.RefusedAt, p.RefusedPopulationSize = at, int64(len(population))
				case "running partly drained", "running drained", "done":
					listing := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative)
					_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at)
					must(t, err, "fix two-conversation set")
					p.State, p.FixedAt, p.ConversationCount = store.ConnectorPurgeStateRunning, at, 2
					_, err = h.Store.RunConnectorPurgeBatch(ctx, instance)
					must(t, err, "remove first unfinished conversation")
					remaining := 1
					if scenario != "running partly drained" {
						_, err = h.Store.RunConnectorPurgeBatch(ctx, instance)
						must(t, err, "remove last unfinished conversation")
						remaining = 0
					}
					var unfinished int
					must(t, h.Store.DB().QueryRowContext(ctx, `SELECT count(*) FROM connector_purge_conversations WHERE instance=?`, instance).
						Scan(&unfinished), "count unfinished purge rows")
					if unfinished != remaining {
						t.Fatalf("fixture has %d unfinished conversations, want %d", unfinished, remaining)
					}
					if scenario == "done" {
						p.State, p.CompletedAt = store.ConnectorPurgeStateDone, at.Add(time.Hour)
						_, err = h.Store.CompleteConnectorPurge(ctx, instance, p.CompletedAt)
						must(t, err, "record separate completion")
					}
				case "done zero":
					_, err = h.Store.FixConnectorPurge(ctx, instance, population, at)
					must(t, err, "fix explicit empty set")
					p.State, p.FixedAt, p.CompletedAt = store.ConnectorPurgeStateDone, at, at
				}
				want = append(want, store.ConnectorStatusSnapshot{Instance: instance, Purge: &p})
			}
			// Current population differs from both the captured population and
			// original fixed count; a read must neither derive nor recapture them.
			for _, native := range []string{"status-newcomer-a", "status-newcomer-b"} {
				must(t, h.Store.UpsertConversation(ctx, store.ConversationDescriptor{
					Instance: instance, NativeID: native, Kind: string(ingest.ConversationPublicChannel),
				}), "add post-cutover conversation")
			}
			before := purgeStateSnapshot(t, h.Store)
			readOnly, err := store.OpenExistingReadOnly(ctx, h.StateDir)
			must(t, err, "open existing read-only status store")
			t.Cleanup(func() { _ = readOnly.Close() })
			for _, reader := range []*store.Store{h.Store, readOnly} {
				// Status consumes validated scalars, never conversation identities
				// or either member set. Deny those reads even on a writable handle.
				tpAuthorizer(t, reader, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
					if action == sqlite3.AUTH_READ && (table == "conversations" || table == "connector_purge_population" || table == "connector_purge_conversations") {
						return sqlite3.AUTH_DENY
					}
					return sqlite3.AUTH_OK
				})
				got, readErr := reader.ListConnectorStatusSnapshots(ctx)
				tpAuthorizer(t, reader, nil)
				must(t, readErr, "read scalar-only status snapshot")
				if !reflect.DeepEqual(got, want) {
					t.Fatal("snapshot lost purge-only instance, absence, persisted count or exact lifecycle timestamp")
				}
				requirePurgeUnchanged(t, h.Store, before)
			}
		})
	}
}

func TestConnectorStatusSnapshot_PurgeReadFailures(t *testing.T) {
	for _, scenario := range []string{"read denied", "cancelled at purge read", "invalid stored scalar"} {
		t.Run(scenario, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			seedCredentialHealth(t, h.Store)
			_, err := h.Store.EnsureConnectorPurge(t.Context(), testkit.ContractInstance)
			must(t, err, "initialize status purge")
			secret := testkit.NewAdminSecret(t)
			if scenario == "invalid stored scalar" {
				_, err = h.Store.DB().ExecContext(t.Context(), `PRAGMA ignore_check_constraints=ON`)
				must(t, err, "allow corrupt scalar fixture")
				_, err = h.Store.DB().ExecContext(t.Context(), `UPDATE connector_purges SET state=? WHERE instance=?`, secret.Reveal(), testkit.ContractInstance)
				if err != nil {
					testkit.AssertNoSecrets(t, "corrupt scalar setup", []byte(err.Error()), secret)
					t.Fatal("could not seed corrupt purge scalar")
				}
				_, err = h.Store.DB().ExecContext(t.Context(), `PRAGMA ignore_check_constraints=OFF`)
				must(t, err, "restore constraints")
			}
			before := purgeStateSnapshot(t, h.Store)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			reached := false
			tpAuthorizer(t, h.Store, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
				if action == sqlite3.AUTH_READ && table == "connector_purges" {
					reached = true
					if scenario == "cancelled at purge read" {
						cancel()
					}
					if scenario != "invalid stored scalar" {
						return sqlite3.AUTH_DENY
					}
				}
				return sqlite3.AUTH_OK
			})
			got, readErr := h.Store.ListConnectorStatusSnapshots(ctx)
			tpAuthorizer(t, h.Store, nil)
			if !reached || readErr == nil || got != nil {
				t.Fatal("purge read failure did not discard the partial health/Credential snapshot")
			}
			testkit.AssertNoSecrets(t, "purge status read error", []byte(readErr.Error()), secret)
			if scenario == "cancelled at purge read" {
				if !errors.Is(readErr, context.Canceled) {
					t.Fatal("purge status read lost the cancellation cause")
				}
			} else if !strings.Contains(readErr.Error(), "purge status read failed") {
				t.Fatal("purge status read did not return its fixed diagnostic")
			}
			requirePurgeUnchanged(t, h.Store, before)
			if scenario != "invalid stored scalar" {
				if len(readCredentialStatus(t, h.Store)) != 1 {
					t.Fatal("snapshot could not be read after the failed transaction")
				}
			}
		})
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

// TestLifetimes_ItemDeleteKeepsPostersNamesAndMemberships pins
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
