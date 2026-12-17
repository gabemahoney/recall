package slackconn_test

// Scope: joined Reader/person, Reader/Reader and self-DMs, request-free exact
// IM membership, peer failure and deselection on the injected clock. Full
// caller/surface visibility belongs to the DM acceptance tests.
// Failure diagnostics omit observed strings and records so a redaction
// regression cannot expose a generated credential after a nonfatal scan.

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

func TestDMReaders_JoinedPartiesAndPosters(t *testing.T) {
	t.Parallel()
	sc := fakeslack.BotScenario()
	// The second cycle refreshes posters first observed during message ingest.
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc}, Cycles: 2})
	for _, rep := range s.Reports {
		if rep.InstanceError != nil {
			t.Fatal("DM ingest cycle failed")
		}
	}
	// Both Readers' members methods are held. IM parties still come from
	// the complete listing, so no IM membership call can wait or send.
	retry := "3600"
	for _, key := range []string{testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther} {
		s.Fake.TokenFaultNext(t, key, fakeslack.MethodConversationsMembers, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
		if err := s.Connector.ReaderClient(key).Call(t.Context(), fakeslack.MethodConversationsMembers, url.Values{"channel": {fakeslack.GroupDMBots}}, nil); ingest.ClassOf(err) != ingest.ClassRateLimited {
			t.Fatal("members hold not primed")
		}
	}
	heldAt := s.Clock.Now()
	for _, tc := range []struct {
		name, conversation string
		parties            []string
		message            fakeslack.MessageKey
	}{
		{"public Reader and person", fakeslack.DMBotPublic, []string{fakeslack.UserDMBotPublic, fakeslack.UserOwner}, fakeslack.MsgDMBotPublic},
		{"private Reader and person", fakeslack.DMBotPrivate, []string{fakeslack.UserDMBotPrivate, fakeslack.UserOwner}, fakeslack.MsgDMBotPrivate},
		{"person only in a DM", fakeslack.DMNonBot, []string{fakeslack.UserDMBotPublic, fakeslack.UserDMNonBot}, fakeslack.MsgDMNonBot},
		{"two Readers", fakeslack.DMBotToBot, []string{fakeslack.UserDMBotPrivate, fakeslack.UserDMBotPublic}, fakeslack.MsgDMBotToBot},
		{"self DM", fakeslack.BotDMSelf, []string{fakeslack.UserDMBotPublic}, fakeslack.MsgBotSelf},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, want := convRecords(s.Conversations(t))[tc.conversation], (convRecord{Kind: ingest.ConversationDM, Included: true}); got != want {
				t.Errorf("DM descriptor differs from expected %+v", want)
			}
			before := s.Fake.Total()
			got, err := s.Connector.Membership(t.Context(), tc.conversation)
			testkit.RequireSlackNoSecrets(t, s, "IM membership", []any{got, err})
			if err != nil || !got.Complete || !slices.Equal(got.Members, tc.parties) {
				t.Errorf("membership must succeed with exactly the complete parties %v", tc.parties)
			}
			if s.Fake.Total() != before || !s.Clock.Now().Equal(heldAt) || slices.Contains(requestsNaming(s.Fake, tc.conversation), fakeslack.MethodConversationsMembers) {
				t.Error("1:1 membership made a request")
			}
			want := make([]string, 0, len(tc.parties))
			for _, native := range tc.parties {
				want = append(want, testkit.SlackPosterID(native))
			}
			slices.Sort(want)
			if got, _ := currentMembers(t, s, tc.conversation); !slices.Equal(got, want) {
				t.Errorf("stored members differ from the expected parties %v", want)
			}
			if snap := snapshot(t, s, tc.conversation); !snap.Complete || !snap.LastAttemptOK {
				t.Error("membership snapshot must be complete and successful")
			}
			id := extID(tc.conversation, s.Fake.MustTS(t, tc.message))
			if _, ok := s.Items(t)[id]; !ok || s.StoredCount(t, tc.conversation) != 1 {
				t.Errorf("DM message %s was not stored exactly once", id)
			}
		})
	}
	if got, want := convRecords(s.Conversations(t))[fakeslack.GroupDMBots], (convRecord{Kind: ingest.ConversationGroupDM, Included: true}); got != want {
		t.Errorf("group DM descriptor differs from expected %+v", want)
	}
	if !slices.Contains(requestsNaming(s.Fake, fakeslack.GroupDMBots), fakeslack.MethodConversationsMembers) {
		t.Error("premise: group DM membership was never read")
	}
	for _, entry := range []testkit.SlackDMRosterEntry{testkit.SlackDMRosterPerson, testkit.SlackDMRosterBotNoDM, testkit.SlackDMRosterZero} {
		p, ok := poster(t, s, entry.Native)
		if !ok || p.CurrentName == "" || p.IsBot == nil || *p.IsBot == entry.HumanCaller {
			t.Errorf("%s lacks its expected poster record, current name or bot flag", entry.Name)
		}
		if !s.Fake.UsersInfoAsked(entry.Native) {
			t.Errorf("premise: %s was never looked up", entry.Name)
		}
	}
	for _, id := range []string{fakeslack.DMNonBot, fakeslack.DMBotToBot, fakeslack.GroupDMBots} {
		members, _ := currentMembers(t, s, id)
		for _, native := range []string{testkit.SlackDMRosterZero.Native, testkit.SlackDMRosterBotNoDM.Native} {
			if slices.Contains(members, testkit.SlackPosterID(native)) {
				t.Errorf("unrelated bot %s gained membership in %s", native, id)
			}
		}
	}
	for _, id := range []string{fakeslack.DMOwner, fakeslack.DMBotAdd, fakeslack.DMBotUnknownFlag, fakeslack.GroupDMOwner} {
		if _, ok := convRecords(s.Conversations(t))[id]; ok || len(requestsNaming(s.Fake, id)) != 0 || s.StoredCount(t, id) != 0 {
			t.Errorf("unjoined conversation %s left a discovery/read/item trace", id)
		}
	}
}

func TestDMReaders_HealthyPeerKeepsSharedMembershipFresh(t *testing.T) {
	t.Parallel()
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Cycles: 1}})
	s := h.Slack
	vis, err := config.ReadVisibilityConfig(h.StateDir)
	if err != nil {
		t.Fatalf("ReadVisibilityConfig: %v", err)
	}
	sharedBefore := snapshot(t, s, fakeslack.DMBotToBot)
	exclusiveBefore := snapshot(t, s, fakeslack.DMBotPublic)
	s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodUsersConversations, "", fakeslack.TokenFault{Status: http.StatusInternalServerError, Error: fakeslack.ErrInternal})
	s.Clock.Advance(vis.MembershipMaxAge + time.Minute)
	start := len(s.Fake.Requests())
	if rep := s.Cycle(t); rep.InstanceError != nil {
		t.Fatal("healthy peer cycle failed")
	}
	shared := snapshot(t, s, fakeslack.DMBotToBot)
	if !shared.Complete || !shared.LastAttemptOK || !shared.LastSuccessfulAt.After(sharedBefore.LastSuccessfulAt) || s.Clock.Now().Sub(shared.LastSuccessfulAt) >= vis.MembershipMaxAge {
		t.Error("shared membership did not refresh successfully within the freshness window")
	}
	if got := snapshot(t, s, fakeslack.DMBotPublic); !reflect.DeepEqual(got, exclusiveBefore) || s.Clock.Now().Sub(got.LastSuccessfulAt) <= vis.MembershipMaxAge {
		t.Error("failed Reader's exclusive membership must remain unchanged and stale")
	}
	before := s.Fake.Total()
	members, err := s.Connector.Membership(t.Context(), fakeslack.DMBotPublic)
	if ingest.ClassOf(err) != ingest.ClassConversationUnavailable || !reflect.DeepEqual(members, ingest.MembershipReport{}) || s.Fake.Total() != before {
		t.Error("failed listing's stale provenance must produce unavailable membership without evidence or requests")
	}
	for _, q := range s.Fake.Requests()[start:] {
		if q.Channel == fakeslack.DMBotPublic || q.Channel == fakeslack.DMBotToBot && q.TokenName != testkit.SecretsTokenKeyOther {
			t.Error("failed Reader remained eligible for a conversation request")
		}
	}
}

func TestDMReaders_RecheckEligibilityAfterListing(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"revoked", "not_in_channel", "channel_not_found"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Cycles: 1}})
			s := h.Slack
			vis, err := config.ReadVisibilityConfig(h.StateDir)
			if err != nil {
				t.Fatalf("ReadVisibilityConfig: %v", err)
			}
			old := snapshot(t, s, fakeslack.DMNonBot)
			s.Clock.Advance(vis.MembershipMaxAge + time.Minute)
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("starting the Reader cycle failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("Reader discovery failed")
			}
			// A request after discovery revokes the public Reader for this cycle.
			if cause == "revoked" {
				s.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
			} else {
				s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodConversationsHistory, fakeslack.DMNonBot, fakeslack.TokenFault{Error: cause})
			}
			if _, err := s.Connector.Fetch(t.Context(), fakeslack.DMNonBot, ""); ingest.ClassOf(err) != ingest.ClassConversationUnavailable {
				t.Fatal("fetch after revocation must be unavailable")
			}
			before := s.Fake.Total()
			got, err := s.Connector.Membership(t.Context(), fakeslack.DMNonBot)
			if ingest.ClassOf(err) != ingest.ClassConversationUnavailable || !reflect.DeepEqual(got, ingest.MembershipReport{}) {
				t.Error("revoked Reader must produce unavailable membership without evidence")
			}
			shared, err := s.Connector.Membership(t.Context(), fakeslack.DMBotToBot)
			if err != nil || !shared.Complete || !slices.Equal(shared.Members, []string{fakeslack.UserDMBotPrivate, fakeslack.UserDMBotPublic}) {
				t.Error("healthy peer must supply complete shared DM membership with both Readers")
			}
			if s.Fake.Total() != before {
				t.Error("IM eligibility checks made a request")
			}
			if snap := snapshot(t, s, fakeslack.DMNonBot); !reflect.DeepEqual(snap, old) || s.Clock.Now().Sub(snap.LastSuccessfulAt) <= vis.MembershipMaxAge {
				t.Error("loss of the sole eligible listing freshened the stored DM snapshot")
			}
		})
	}
}

func TestDMReaders_DeselectionPreservesStoredItems(t *testing.T) {
	t.Parallel()
	for _, removal := range []string{"leave", "remove Reader"} {
		t.Run(removal, func(t *testing.T) {
			t.Parallel()
			visibility := testkit.SlackDMVisibility(time.Hour)
			h := testkit.Load(t, testkit.Options{
				Visibility: &visibility,
				Slack:      &testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Clock: testkit.SlackPrepareClock(24 * time.Hour), Cycles: 1},
			})
			s := h.Slack
			vis, err := config.ReadVisibilityConfig(h.StateDir)
			if err != nil {
				t.Fatalf("ReadVisibilityConfig: %v", err)
			}
			id := fakeslack.DMNonBot
			old := snapshot(t, s, id)
			count := s.StoredCount(t, id)
			if count != 1 {
				t.Fatalf("premise: stored DM count = %d; want 1", count)
			}
			if removal == "leave" {
				s.Fake.RemoveMember(t, id, fakeslack.UserDMBotPublic)
			} else {
				s.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKeyOther))
			}
			s.Clock.Advance(vis.MembershipMaxAge + time.Minute)
			start := len(s.Fake.Requests())
			if rep := s.Cycle(t); rep.InstanceError != nil {
				t.Fatal("deselection cycle failed")
			}
			if got := convRecords(s.Conversations(t))[id]; got.Included || got.Kind != ingest.ConversationDM {
				t.Error("deselected conversation must retain its DM kind and clear inclusion")
			}
			if got := s.StoredCount(t, id); got != count {
				t.Errorf("stored count after deselection = %d; want %d", got, count)
			}
			if got := snapshot(t, s, id); !reflect.DeepEqual(got, old) {
				t.Error("deselected membership snapshot changed")
			}
			for _, q := range s.Fake.Requests()[start:] {
				if q.Channel == id || removal == "remove Reader" && q.TokenName == testkit.SecretsTokenKey {
					t.Error("deselected conversation or removed Reader was used")
				}
			}
			for _, entry := range []testkit.SlackDMRosterEntry{testkit.SlackDMRosterPerson, testkit.SlackDMRosterAdmin} {
				got, err := s.LexicalAs(t, s.RosterCaller(entry), testkit.SlackDMToken(id), 10)
				want := 0
				if entry.Admin() {
					want = 1
				}
				testkit.AssertNoSecrets(t, "deselected DM read", []byte(fmt.Sprintf("%+v %v", got, err)), s.Secrets.AdminSecret, s.ReaderTokens[testkit.SecretsTokenKey], s.ReaderTokens[testkit.SecretsTokenKeyOther])
				if err != nil || len(got) != want {
					t.Errorf("%s read must succeed with %d items", entry.Name, want)
				}
			}
		})
	}
}
