package slackconn_test

// Scope: complete Reader listing unions, atomic paging/hold retries, descriptor precedence,
// exhaustive-listing lifecycle, eligible routing and retired Slack interfaces
// through the shared fake/harness.
// DM membership is in dms_test.go; paged membership is in posters_test.go.
// Failure diagnostics omit observed strings and records, which may contain
// secrets when the redaction behavior under test regresses.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// convRecord is the part of a conversation record a listing asserts.
type convRecord struct {
	Name     string
	Kind     ingest.ConversationKind
	Included bool
}

// convRecords maps each conversation record's native ID to its name,
// kind and included flag.
func convRecords(convs []core.ConnectorConversation) map[string]convRecord {
	out := map[string]convRecord{}
	for _, c := range convs {
		out[c.NativeID] = convRecord{Name: c.Name, Kind: ingest.ConversationKind(c.Kind), Included: c.Included}
	}
	return out
}

// requestsNaming returns the methods of every request naming channel, in order.
func requestsNaming(fake *fakeslack.Server, channel string) []string {
	var out []string
	for _, q := range fake.Requests() {
		if q.Channel == channel {
			out = append(out, q.Method)
		}
	}
	return out
}

func assertConversationsExhaustive(t *testing.T, s *testkit.SlackHarness, want bool) {
	t.Helper()
	var lister ingest.ExhaustiveLister = s.Connector
	before, at := s.Fake.Total(), s.Clock.Now()
	reports := s.Connector.CredentialReports()
	for range 3 {
		if got := lister.ConversationsExhaustive(); got != want {
			t.Fatalf("ConversationsExhaustive = %v; want %v", got, want)
		}
	}
	if s.Fake.Total() != before || !s.Clock.Now().Equal(at) || !reflect.DeepEqual(s.Connector.CredentialReports(), reports) {
		t.Fatal("exhaustiveness reads changed requests, time or Reader state")
	}
}

func TestConversations_CompleteReaderUnion(t *testing.T) {
	t.Parallel()
	sc := fakeslack.BotScenario()
	sh := &answerShim{}
	pages := 0
	sh.arm(func(method string, form url.Values, _ map[string]any) {
		if method != fakeslack.MethodUsersConversations {
			return
		}
		pages++
		want := url.Values{"types": {"public_channel,private_channel,mpim,im"}, "limit": {"200"}, "exclude_archived": {"false"}}
		if cursor := form.Get("cursor"); cursor != "" {
			want.Set("cursor", cursor)
		}
		if !reflect.DeepEqual(form, want) {
			t.Error("listing parameters differ from the required types, limit, archive flag and paging cursor")
		}
	})
	readers := append(testkit.SlackDMRosterReaders(), testkit.SlackReaderOptions{Key: "duplicate", UserID: fakeslack.UserDMBotPublic})
	s := loadSlack(t, testkit.SlackOptions{Readers: readers, Fake: fakeslack.Options{Scenario: &sc, PageSize: 2}, Client: sh.client, Cycles: 1})
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Reports, s.Conversations(t), s.RequestCounts(t), s.Connector.CredentialReports()})
	assertConversationsExhaustive(t, s, true)
	if s.Connector.CredentialReports()[2].State != ingest.CredentialStateDuplicate || s.Fake.TokenCount("duplicate", fakeslack.MethodAuthTest) != 1 || s.Fake.TokenCount("duplicate", fakeslack.MethodUsersConversations) != 0 {
		t.Fatal("same-identity duplicate was not authenticated and left idle")
	}
	want := map[string]convRecord{
		fakeslack.ChannelPublic:       {Name: fakeslack.ChannelPublicName, Kind: ingest.ConversationPublicChannel, Included: true},
		fakeslack.ChannelPrivate:      {Name: fakeslack.ChannelPrivateName, Kind: ingest.ConversationPrivateChannel, Included: true},
		fakeslack.BotChannelExclusive: {Name: fakeslack.BotChannelExclusiveName, Kind: ingest.ConversationPublicChannel, Included: true},
		fakeslack.BotChannelArchived:  {Name: fakeslack.BotChannelArchivedName, Kind: ingest.ConversationPublicChannel, Included: true},
		fakeslack.GroupDMBots:         {Kind: ingest.ConversationGroupDM, Included: true},
	}
	for _, id := range []string{fakeslack.DMBotPublic, fakeslack.DMBotPrivate, fakeslack.DMNonBot, fakeslack.DMBotToBot, fakeslack.BotDMSelf} {
		want[id] = convRecord{Kind: ingest.ConversationDM, Included: true}
	}
	if err := s.Reports[0].InstanceError; err != nil {
		t.Fatal("listing cycle failed")
	}
	if got := convRecords(s.Conversations(t)); !reflect.DeepEqual(got, want) {
		t.Error("conversation records differ from the expected Reader union")
	}
	if wantPages := (len(fakeslack.BotFirstConversations)+1)/2 + (len(fakeslack.BotSecondConversations)+1)/2; pages != wantPages {
		t.Errorf("listing pages = %d; want %d", pages, wantPages)
	}
	for _, q := range s.Fake.Requests() {
		if q.Method == fakeslack.MethodConversationsInfo {
			t.Error("discovery requested conversations.info")
		}
		if q.Channel != "" {
			if _, ok := want[q.Channel]; !ok {
				t.Error("a request named an unlisted conversation")
			}
		}
	}
	for _, id := range []string{fakeslack.ChannelOffAllowlist, fakeslack.DMOwner, fakeslack.GroupDMOwner} {
		if n := s.StoredCount(t, id); n != 0 {
			t.Errorf("unjoined conversation %s has %d stored items", id, n)
		}
	}
}

func TestConversations_KindUsesFlags(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		info slackconn.ConversationInfo
		want ingest.ConversationKind
	}{
		{"public with DM prefix", slackconn.ConversationInfo{ID: fakeslack.DMOwner, IsChannel: true}, ingest.ConversationPublicChannel},
		{"legacy private", slackconn.ConversationInfo{ID: fakeslack.ChannelPrivate, IsGroup: true}, ingest.ConversationPrivateChannel},
		{"private with public prefix", slackconn.ConversationInfo{ID: fakeslack.ChannelPublic, IsChannel: true, IsPrivate: true}, ingest.ConversationPrivateChannel},
		{"IM with channel prefix", slackconn.ConversationInfo{ID: fakeslack.ChannelPublic, IsIM: true, IsPrivate: true}, ingest.ConversationDM},
		{"MPIM with channel prefix", slackconn.ConversationInfo{ID: fakeslack.ChannelPublic, IsMPIM: true, IsGroup: true}, ingest.ConversationGroupDM},
		{"no kind flags", slackconn.ConversationInfo{ID: fakeslack.ChannelPublic}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.info.Kind()
			if got != tc.want || ok != (tc.want != "") {
				t.Errorf("kind = %q, %v; want %q, %v", got, ok, tc.want, tc.want != "")
			}
		})
	}
}

func TestConversations_AtomicReaderListingsAndDescriptorPriority(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"complete", "late error", "late hold", "repeated cursor", "malformed descriptor"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.BotScenario()
			sh := &answerShim{}
			malicious := testkit.NewSlackBotToken(t)
			var s *testkit.SlackHarness
			retryAfter := "3600"
			sh.arm(func(method string, form url.Values, ans map[string]any) {
				if method != fakeslack.MethodUsersConversations {
					return
				}
				if form.Get("cursor") != "" {
					if failure == "late error" {
						ans["ok"], ans["error"] = false, malicious.Reveal()
					}
					if failure == "malformed descriptor" {
						ans["channels"] = []any{map[string]any{"id": fakeslack.DMBotPublic, "is_im": true}}
					}
					return
				}
				for _, value := range ans["channels"].([]any) {
					info := value.(map[string]any)
					if info["id"] == fakeslack.ChannelPublic {
						info["name"] = fakeslack.ChannelPrivateName
						info["is_channel"], info["is_private"] = false, true
					}
				}
				if failure == "late hold" {
					s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, method, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
				}
			})
			pageSize := 2
			if failure == "repeated cursor" {
				// Repeating the terminal page's cursor is incomplete even
				// when the pages have already returned every conversation.
				pageSize = len(fakeslack.BotFirstConversations) - 1
			}
			s = loadSlack(t, testkit.SlackOptions{
				Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: pageSize},
				Client: func(cc *slackconn.ClientConfig) {
					if cc.TokenKey == testkit.SecretsTokenKey {
						sh.client(cc)
					}
				},
			})
			if failure == "repeated cursor" {
				s.Fake.RepeatListingCursor(t, testkit.SecretsTokenKey, 1)
			}
			rep := s.Cycle(t)
			testkit.AssertNoSecrets(t, "atomic listing result", []byte(fmt.Sprintf("%+v %+v %+v", rep, s.Connector.CredentialReports(), s.Conversations(t))), malicious, s.ReaderTokens[testkit.SecretsTokenKey], s.ReaderTokens[testkit.SecretsTokenKeyOther])
			if t.Failed() {
				t.FailNow()
			}
			if rep.InstanceError != nil {
				t.Fatal("healthy Reader did not keep the cycle usable")
			}
			assertConversationsExhaustive(t, s, failure == "complete")
			wantIDs := slices.Clone(fakeslack.BotSecondConversations)
			wantDescriptor := convRecord{Name: fakeslack.ChannelPublicName, Kind: ingest.ConversationPublicChannel, Included: true}
			if failure == "complete" {
				wantIDs = append(wantIDs, fakeslack.BotFirstConversations...)
				wantDescriptor.Name, wantDescriptor.Kind = fakeslack.ChannelPrivateName, ingest.ConversationPrivateChannel
			}
			slices.Sort(wantIDs)
			wantIDs = slices.Compact(wantIDs)
			if !slices.Equal(rep.Conversations, wantIDs) {
				t.Errorf("listed IDs differ from the expected complete union %v", wantIDs)
			}
			if got := convRecords(s.Conversations(t))[fakeslack.ChannelPublic]; got != wantDescriptor {
				t.Errorf("shared descriptor differs from the first complete Reader's expected descriptor %+v", wantDescriptor)
			}
			if got := s.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodUsersConversations); got < 2 {
				t.Fatalf("premise: only %d listing pages; need a partial first page", got)
			}
			if failure == "late hold" && !s.Clock.Now().Before(s.Connector.ReaderClient(testkit.SecretsTokenKey).HoldUntil(fakeslack.MethodUsersConversations)) {
				t.Error("healthy complete peer waited for the partial Reader's listing hold")
			}
			if failure != "complete" {
				for _, id := range []string{fakeslack.BotChannelExclusive, fakeslack.DMBotPublic} {
					before := s.Fake.Total()
					members, err := s.Connector.Membership(t.Context(), id)
					if ingest.ClassOf(err) != ingest.ClassConversationUnavailable || !reflect.DeepEqual(members, ingest.MembershipReport{}) {
						t.Error("partial listing membership must be unavailable with no evidence")
					}
					if _, err := s.Connector.Fetch(t.Context(), id, ""); ingest.ClassOf(err) != ingest.ClassConversationUnavailable {
						t.Error("partial listing fetch must be unavailable")
					}
					if s.Fake.Total() != before || len(requestsNaming(s.Fake, id)) != 0 || s.StoredCount(t, id) != 0 {
						t.Errorf("partial-only conversation %s was read or stored", id)
					}
					if _, ok, err := s.Instance().MembershipSnapshot(t.Context(), id); err != nil || ok {
						t.Error("partial-only membership snapshot must be absent without a read error")
					}
				}
				sh.arm(nil)
				s.Fake.RepeatListingCursor(t, testkit.SecretsTokenKey, 0)
				s.Clock.Advance(time.Hour)
				recovered := s.Cycle(t)
				testkit.RequireSlackNoSecrets(t, s, "history observations", []any{recovered, s.Connector.CredentialReports()})
				if recovered.InstanceError != nil || !slices.Contains(recovered.Conversations, fakeslack.BotChannelExclusive) || !slices.Contains(recovered.Conversations, fakeslack.DMBotPublic) {
					t.Fatal("complete retry did not restore the partial Reader's exclusive conversations")
				}
				assertConversationsExhaustive(t, s, true)
			}
		})
	}
}

func TestConversations_HeldListingsRestartAtEarliestDeadline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		firstHold, peerHold string
		wait                time.Duration
		both                bool
		peerFirst           bool
	}{
		{"zero before longer peer", "0", "600", 0, false, false},
		{"shorter first", "120", "600", 120 * time.Second, false, false},
		{"equal deadlines retain configuration priority", "120", "120", 120 * time.Second, true, false},
		{"peer completes before restarted listing", "0", "0", 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			sc := fakeslack.BotScenario()
			sh := &answerShim{}
			readers := testkit.SlackDMRosterReaders()
			if tc.peerFirst {
				slices.Reverse(readers)
			}
			s := loadSlack(t, testkit.SlackOptions{
				Readers: readers, Fake: fakeslack.Options{Scenario: &sc, PageSize: 2},
				Client: func(cc *slackconn.ClientConfig) {
					if cc.TokenKey == first {
						sh.client(cc)
					}
				},
			})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("startup failed")
			}
			abandoned := false
			sh.arm(func(method string, form url.Values, ans map[string]any) {
				if method != fakeslack.MethodUsersConversations || ans["ok"] != true {
					return
				}
				if !abandoned && form.Get("cursor") == "" {
					abandoned = true
					// Keep the fake's genuine token-bound continuation, but
					// put a unique conversation in the abandoned first page.
					ans["channels"] = []any{map[string]any{
						"id": fakeslack.ChannelOffAllowlist, "name": fakeslack.ChannelOffAllowlistName, "is_channel": true,
					}}
					s.Fake.TokenFaultNext(t, first, method, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &tc.firstHold})
					return
				}
				for _, value := range ans["channels"].([]any) {
					info := value.(map[string]any)
					if info["id"] == fakeslack.ChannelPublic {
						info["name"] = fakeslack.ChannelPrivateName
					}
				}
			})
			s.Fake.TokenFaultNext(t, peer, fakeslack.MethodUsersConversations, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &tc.peerHold})
			before, at := s.Fake.Total(), s.Clock.Now()
			sleepsBefore := len(s.Clock.Sleeps())
			convs, err := s.Connector.Conversations(t.Context())
			reqs := s.Fake.Requests()[before:]
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, reqs, s.Connector.CredentialReports()})
			if err != nil {
				t.Fatal("all-held listing did not resume")
			}
			assertConversationsExhaustive(t, s, tc.both)
			var ids []string
			var public ingest.Conversation
			for _, c := range convs {
				ids = append(ids, c.ID)
				if c.ID == fakeslack.ChannelPublic {
					public = c
				}
			}
			wantIDs := slices.Clone(fakeslack.BotFirstConversations)
			if tc.both {
				wantIDs = append(wantIDs, fakeslack.BotSecondConversations...)
			}
			slices.Sort(ids)
			slices.Sort(wantIDs)
			wantIDs = slices.Compact(wantIDs)
			wantName := fakeslack.ChannelPrivateName
			if tc.peerFirst {
				wantName = fakeslack.ChannelPublicName
			}
			if !slices.Equal(ids, wantIDs) || public.Name != wantName || public.Kind != ingest.ConversationPublicChannel {
				t.Fatal("retry retained abandoned union/descriptor data or lost configuration-order precedence")
			}
			if tc.peerFirst {
				if len(reqs) < 5 || reqs[0].TokenName != peer || reqs[0].Error != fakeslack.ErrRateLimited || reqs[1].TokenName != first || reqs[1].Cursor != "" || reqs[2].Status != http.StatusTooManyRequests || reqs[3].TokenName != peer || reqs[3].Cursor != "" {
					t.Fatal("peer did not restart and finish before the other listing")
				}
			} else if len(reqs) < 4 || reqs[0].TokenName != first || reqs[0].Cursor != "" || reqs[1].TokenName != first || reqs[1].Cursor == "" || reqs[1].Status != http.StatusTooManyRequests || reqs[2].TokenName != peer || reqs[2].Error != fakeslack.ErrRateLimited || reqs[3].TokenName != first || reqs[3].Cursor != "" || !reqs[3].At.Equal(at.Add(tc.wait)) {
				t.Fatal("listing did not restart at page one at the earliest hold deadline")
			}
			wantSleeps := []time.Duration(nil)
			if tc.wait > 0 {
				wantSleeps = []time.Duration{tc.wait}
			}
			if !slices.Equal(s.Clock.Sleeps()[sleepsBefore:], wantSleeps) {
				t.Fatal("listing waited for a later hold, added an unnecessary wait or busy-looped")
			}
			before = s.Fake.Total()
			if _, err := s.Connector.Membership(t.Context(), fakeslack.ChannelOffAllowlist); ingest.ClassOf(err) != ingest.ClassConversationUnavailable || s.Fake.Total() != before {
				t.Error("abandoned partial listing became usable membership evidence")
			}
		})
	}
}

func TestConversations_AllListingsFailPreservesStoredEvidence(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Cycles: 1})
	before := convRecords(s.Conversations(t))
	oldSnapshot := snapshot(t, s, fakeslack.DMBotPublic)
	_, oldMembers := currentMembers(t, s, fakeslack.DMBotPublic)
	oldItems := s.StoredCount(t, fakeslack.DMBotPublic)
	if len(before) == 0 || oldItems == 0 {
		t.Fatal("premise: first cycle stored no listing or DM messages")
	}
	s.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
	s.Fake.SetTokenFault(t, testkit.SecretsTokenKeyOther, fakeslack.MethodUsersConversations, "", fakeslack.TokenFault{Status: http.StatusInternalServerError, Error: fakeslack.ErrInternal})
	s.Clock.Advance(time.Minute)
	rep := s.Cycle(t)
	h, ok := s.Health(t)
	testkit.AssertNoSecrets(t, "failed listing reports", []byte(fmt.Sprintf("%+v %+v %+v", rep, h, s.Connector.CredentialReports())), s.ReaderTokens[testkit.SecretsTokenKey], s.ReaderTokens[testkit.SecretsTokenKeyOther])
	if t.Failed() {
		t.FailNow()
	}
	if ingest.ClassOf(rep.InstanceError) != ingest.ClassSourceUnavailable || !ok || h.State != string(ingest.ClassSourceUnavailable) {
		t.Fatal("all-failed result and health must select the transient failure ahead of auth")
	}
	if got := convRecords(s.Conversations(t)); !reflect.DeepEqual(got, before) {
		t.Error("failed listing changed stored inclusion/descriptors")
	}
	if got := snapshot(t, s, fakeslack.DMBotPublic); got.LastSuccessfulAt != oldSnapshot.LastSuccessfulAt || got.Complete != oldSnapshot.Complete || got.LastAttemptOK || got.LastErrorClass != string(ingest.ClassSourceUnavailable) {
		t.Error("failed listing snapshot must retain success and record a source-unavailable attempt")
	}
	if _, got := currentMembers(t, s, fakeslack.DMBotPublic); !reflect.DeepEqual(got, oldMembers) {
		t.Error("failed listing changed membership rows")
	}
	if got := s.StoredCount(t, fakeslack.DMBotPublic); got != oldItems {
		t.Errorf("stored DM count = %d; want %d", got, oldItems)
	}
}

func TestConversations_ReaderRoutingStableAcrossRebuilds(t *testing.T) {
	t.Parallel()
	sc := fakeslack.BotScenario()
	readers := testkit.SlackDMRosterReaders()
	slices.Reverse(readers)
	s := loadSlack(t, testkit.SlackOptions{Readers: readers, Fake: fakeslack.Options{Scenario: &sc, PageSize: 2}})
	// Independently evaluated FNV-1a scores: public channel, first key
	// 0x878dd0d942e89ee5 > second key 0x326427bac8494dec; shared DM,
	// second key 0xf5dc8fa63f94f5f3 > first key 0x102d65aaf31e20c2.
	want := map[string]string{fakeslack.ChannelPublic: testkit.SecretsTokenKey, fakeslack.DMBotToBot: testkit.SecretsTokenKeyOther}
	for _, phase := range []string{"first cycle", "next cycle", "rebuilt connector"} {
		if phase == "rebuilt connector" {
			s.Rebuild(t)
		}
		start := len(s.Fake.Requests())
		if rep := s.Cycle(t); rep.InstanceError != nil {
			t.Fatalf("%s: cycle failed", phase)
		}
		seen := map[string]bool{}
		for _, q := range s.Fake.Requests()[start:] {
			if key, ok := want[q.Channel]; ok {
				seen[q.Channel] = true
				if q.TokenName != key {
					t.Errorf("%s: shared conversation request did not use expected Reader %s", phase, key)
				}
			}
		}
		if len(seen) != len(want) {
			t.Fatalf("%s: requests must cover both shared channel and DM", phase)
		}
	}
}

func TestConversations_ExhaustiveEmptyListing(t *testing.T) {
	t.Parallel()
	sc := fakeslack.BotScenario()
	readers := testkit.SlackDMRosterReaders()
	s := loadSlack(t, testkit.SlackOptions{Readers: readers, Fake: fakeslack.Options{Scenario: &sc}})
	for i, conversations := range [][]string{fakeslack.BotFirstConversations, fakeslack.BotSecondConversations} {
		for _, id := range conversations {
			s.Fake.RemoveMember(t, id, readers[i].UserID)
		}
	}
	assertConversationsExhaustive(t, s, false)
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("startup failed")
	}
	convs, err := s.Connector.Conversations(t.Context())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, s.Connector.CredentialReports()})
	if err != nil || len(convs) != 0 {
		t.Fatal("Readers with no memberships must return a successful empty union")
	}
	for _, key := range s.Config.Slack.Readers {
		if s.Fake.TokenCount(key, fakeslack.MethodUsersConversations) != 1 {
			t.Fatal("empty Reader did not complete a listing request")
		}
	}
	assertConversationsExhaustive(t, s, true)
}

func TestConversations_ExhaustiveLifecycle(t *testing.T) {
	t.Parallel()
	retryAfter := "3600"
	for _, tc := range []struct {
		name, method string
		fault        fakeslack.TokenFault
		state        ingest.CredentialState
	}{
		{"new cycle", fakeslack.MethodUsersConversations, fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth}, ingest.CredentialStateAuth},
		{"same cycle", fakeslack.MethodUsersConversations, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter}, ingest.CredentialStateRateLimited},
		{"rebuild", fakeslack.MethodUsersConversations, fakeslack.TokenFault{Status: http.StatusInternalServerError, Error: fakeslack.ErrInternal}, ingest.CredentialStateSourceUnavailable},
		{"restart", fakeslack.MethodAuthTest, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter}, ingest.CredentialStateRateLimited},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.BotScenario()
			sh := &answerShim{}
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 2}, Client: sh.client, Cycles: 1})
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Reports, s.Connector.CredentialReports()})
			if s.Reports[0].InstanceError != nil {
				t.Fatal("initial cycle failed")
			}
			assertConversationsExhaustive(t, s, true)
			sh.arm(func(method string, _ url.Values, ans map[string]any) {
				if method == fakeslack.MethodUsersConversations {
					testkit.RequireSlackNoSecrets(t, s, "history observations", []any{ans})
					// No prior answer may be visible while a new listing is in flight.
					assertConversationsExhaustive(t, s, false)
				}
			})
			s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, tc.method, "", tc.fault)
			switch tc.name {
			case "rebuild":
				s.Rebuild(t)
				assertConversationsExhaustive(t, s, false)
			case "restart":
				s.Restart(t)
				assertConversationsExhaustive(t, s, false)
			}
			if tc.name != "same cycle" {
				if err := s.Connector.StartCycle(t.Context()); err != nil {
					t.Fatal("healthy peer did not keep startup usable")
				}
				assertConversationsExhaustive(t, s, false)
			}
			convs, err := s.Connector.Conversations(t.Context())
			reports := s.Connector.CredentialReports()
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, reports})
			if err != nil || reports[0].State != tc.state {
				t.Fatal("partial listing did not succeed with the expected failed or held Reader")
			}
			var ids []string
			for _, conv := range convs {
				ids = append(ids, conv.ID)
			}
			want := slices.Clone(fakeslack.BotSecondConversations)
			slices.Sort(ids)
			slices.Sort(want)
			if !slices.Equal(ids, want) {
				t.Fatal("partial union contains conversations beyond the complete healthy peer")
			}
			assertConversationsExhaustive(t, s, false)
			s.Fake.ClearTokenFault(t, testkit.SecretsTokenKey, tc.method, "")
			s.Clock.Advance(time.Hour)
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("recovered startup failed")
			}
			assertConversationsExhaustive(t, s, false)
			convs, err = s.Connector.Conversations(t.Context())
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err})
			if err != nil {
				t.Fatal("recovered listing failed")
			}
			assertConversationsExhaustive(t, s, true)
		})
	}
}

func TestConversations_ExhaustiveFailedAttempt(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"listing failure", "latched Reader failure", "cancelled before listing", "cancelled on final page"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			sh := &answerShim{}
			sc := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{
				Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 2},
				Client: func(cc *slackconn.ClientConfig) {
					if cc.TokenKey == testkit.SecretsTokenKeyOther {
						sh.client(cc)
					}
				}, Cycles: 1,
			})
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Reports})
			assertConversationsExhaustive(t, s, true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch failure {
			case "cancelled before listing":
				cancel()
			case "cancelled on final page":
				sh.arm(func(method string, _ url.Values, ans map[string]any) {
					if method == fakeslack.MethodUsersConversations && ans["response_metadata"].(map[string]any)["next_cursor"] == "" {
						cancel()
					}
				})
			default:
				method, channel := fakeslack.MethodUsersConversations, ""
				fault := fakeslack.TokenFault{Status: http.StatusInternalServerError, Error: fakeslack.ErrInternal}
				if failure == "latched Reader failure" {
					method, channel = fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic
					fault = fakeslack.TokenFault{Error: fakeslack.ErrMissingScope}
				}
				for _, key := range s.Config.Slack.Readers {
					s.Fake.SetTokenFault(t, key, method, channel, fault)
				}
				if failure == "latched Reader failure" {
					members, err := s.Connector.Membership(t.Context(), channel)
					testkit.RequireSlackNoSecrets(t, s, "history observations", []any{members, err})
					if ingest.ClassOf(err) != ingest.ClassAuth {
						t.Fatal("premise: membership did not latch an all-Reader failure")
					}
					assertConversationsExhaustive(t, s, true)
				}
			}
			convs, err := s.Connector.Conversations(ctx)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, s.Connector.CredentialReports()})
			if err == nil || len(convs) != 0 {
				t.Fatal("failed listing returned success or partial conversations")
			}
			if ctx.Err() != nil && !errors.Is(err, context.Canceled) {
				t.Fatal("cancelled listing lost its cancellation cause")
			}
			assertConversationsExhaustive(t, s, false)
		})
	}
}

func TestConversations_ExhaustiveIgnoresUnrelatedHoldAndLaterWithdrawal(t *testing.T) {
	t.Parallel()
	sc := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 2}})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("startup failed")
	}
	retryAfter := "3600"
	s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, fakeslack.MethodUsersInfo, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
	var ans any
	err := s.Connector.ReaderClient(testkit.SecretsTokenKey).Call(t.Context(), fakeslack.MethodUsersInfo, url.Values{"user": {fakeslack.UserDisplay}}, &ans)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{ans, err})
	if ingest.ClassOf(err) != ingest.ClassRateLimited {
		t.Fatal("premise: unrelated lookup method was not held")
	}
	convs, err := s.Connector.Conversations(t.Context())
	reports := s.Connector.CredentialReports()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, reports})
	if err != nil || reports[0].State != ingest.CredentialStateRateLimited || s.Connector.ReaderClient(testkit.SecretsTokenKey).HoldUntil(fakeslack.MethodUsersInfo).IsZero() {
		t.Fatal("complete listing did not retain its unrelated method hold")
	}
	assertConversationsExhaustive(t, s, true)
	s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodConversationsMembers, fakeslack.BotChannelExclusive, fakeslack.TokenFault{Error: fakeslack.ErrNotInChannel})
	members, err := s.Connector.Membership(t.Context(), fakeslack.BotChannelExclusive)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{members, err})
	if ingest.ClassOf(err) != ingest.ClassConversationUnavailable || !reflect.DeepEqual(members, ingest.MembershipReport{}) {
		t.Fatal("premise: exclusive conversation membership was not withdrawn")
	}
	assertConversationsExhaustive(t, s, true)
}
