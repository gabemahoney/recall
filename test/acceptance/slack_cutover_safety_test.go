package acceptance

// Scope: unsafe-to-delete Reader cutovers over the shared owner-era store:
// first-binding refusal, prebound mismatch, incomplete/Failing peers, and Reader
// removal before done. Successful migration/carry-on, component lifecycle truth
// tables and CLI/MCP status parity are covered elsewhere.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

func TestSlackCutover_FirstRefusal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		choice, tenant string
		newConvs       []string
	}{
		{"foreign", fakeslack.BotTeamID, []string{fakeslack.BotWorkspaceChannel, fakeslack.ChannelPublic}},
		{"no-overlap", fakeslack.TeamID, []string{fakeslack.DMBotAdd}},
	} {
		t.Run(tc.choice, func(t *testing.T) {
			t.Parallel()
			f := testkit.SeedSlackCutover(t)
			readers := testkit.SlackCutoverReaders(tc.choice)
			s := f.Open(t, readers, false)
			note := fmt.Sprintf("would delete all %d stored conversations; check the Readers' workspace", len(f.Legacy))
			wantListing := slices.Sorted(slices.Values(tc.newConvs))
			// The second eligible refusal follows discovery and actual ingestion
			// of new conversations: its denominator must still be the original
			// population, and new rows must not count as a safe overlap.
			for cycle := range 2 {
				if cycle != 0 {
					f.Clock.Advance(time.Minute)
				}
				r := testkit.SlackCutoverCycle(t, s)
				if r.Aborted || r.Gated || r.InstanceError != nil || len(r.ConversationErrors) != 0 || !s.Connector.ConversationsExhaustive() || !slices.Equal(r.Conversations, wantListing) {
					t.Fatal("no-overlap cutover did not complete its expected exhaustive listing and ingestion")
				}
				c := cutoverSafetyStatus(t, s, tc.tenant, testkit.CredentialStateOK)
				cutoverSafetyPending(t, c, note)
				cutoverSafetyPopulation(t, f, f.Legacy)
				for _, id := range tc.newConvs {
					if s.StoredCount(t, id) != 1 {
						t.Fatalf("%s: refusal did not permit exactly the new conversation's message", id)
					}
				}
				if len(s.Conversations(t)) != len(f.Legacy)+len(tc.newConvs) {
					t.Fatal("refusal changed the legacy population or omitted newly discovered conversations")
				}
			}

			if tc.choice == "foreign" {
				// Add a correctly installed Reader through the ordinary runtime
				// secrets/config controls. The first foreign Reader stays configured;
				// neither a restart nor the later expected workspace may rebind it.
				token := testkit.NewSlackBotToken(t)
				s.Fake.AcceptBotToken(t, fakeslack.Token{Value: token.Reveal(), Name: testkit.SecretsTokenKeyOther,
					TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPublic})
				s.Secrets.RotateToken(t, testkit.SecretsTokenKeyOther, token)
				s.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther))
				f.ObserveTransactions(t)
				f.Clock.Advance(time.Minute)
				r := testkit.SlackCutoverCycle(t, s)
				if r.Aborted || r.InstanceError != nil || !slices.Equal(r.Conversations, wantListing) || s.Connector.ConversationsExhaustive() {
					t.Fatal("later expected-workspace Reader changed the foreign Reader's usable listing")
				}
				c := cutoverSafetyStatus(t, s, fakeslack.BotTeamID, testkit.CredentialStateOK, testkit.CredentialStateTenantMismatch)
				cutoverSafetyPending(t, c, note)
				cutoverSafetyPopulation(t, f, f.Legacy)
				if s.Fake.TokenCount(testkit.SecretsTokenKeyOther, fakeslack.MethodAuthTest) != 1 || s.Fake.TokenCount(testkit.SecretsTokenKeyOther, fakeslack.MethodUsersConversations) != 0 {
					t.Fatal("expected-workspace Reader was not authenticated and refused before listing")
				}
				return
			}

			// The same expected-workspace Reader now joins one original channel.
			// Gate only message work, exposing the safe purge before its retained
			// cursor can advance. Its already-ingested new DM must also survive.
			s.Fake.AddMember(t, fakeslack.CutoverSteadyChannel, readers[0].UserID)
			s.Gate.Close()
			t.Cleanup(s.Gate.Open)
			f.Clock.Advance(time.Minute)
			r := testkit.SlackCutoverCycle(t, s)
			if r.Aborted || r.InstanceError != nil || !r.Gated || !s.Connector.ConversationsExhaustive() || !slices.Contains(r.Conversations, fakeslack.CutoverSteadyChannel) {
				t.Fatal("joining an original channel did not produce an eligible gated listing")
			}
			cutoverSafetyStatus(t, s, fakeslack.TeamID, testkit.CredentialStateOK)
			cutoverDoneStatus(t, s.AdminStatus(t), s.InstanceName, fakeslack.TeamID, int64(len(f.Legacy)-1))
			cutoverSafetyPopulation(t, f, []string{fakeslack.CutoverSteadyChannel})
			if s.StoredCount(t, fakeslack.DMBotAdd) != 1 {
				t.Fatal("safe purge deleted the conversation ingested while refusal stood")
			}
		})
	}
}

func TestSlackCutover_PreboundMismatch(t *testing.T) {
	t.Parallel()
	f := testkit.SeedSlackCutover(t)
	s := f.Open(t, testkit.SlackCutoverReaders("foreign"), false)
	if tenant, err := s.Instance().BindTenant(t.Context(), fakeslack.TeamID); err != nil || tenant != fakeslack.TeamID {
		t.Fatal("could not prebind the expected Tenant through core")
	}
	// Reopen to prove this is recorded binding, not a connector's transient
	// choice during its first authentication.
	s.Restart(t)
	f.ObserveTransactions(t)
	r := testkit.SlackCutoverCycle(t, s)
	if !r.Aborted || ingest.ClassOf(r.InstanceError) != ingest.ClassAuth || s.Connector.ConversationsExhaustive() {
		t.Fatal("all foreign Readers did not fail against the recorded expected Tenant")
	}
	c := cutoverSafetyStatus(t, s, fakeslack.TeamID, testkit.CredentialStateTenantMismatch)
	cutoverSafetyPending(t, c, "")
	cutoverSafetyPopulation(t, f, f.Legacy)
	if s.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodAuthTest) != 1 || s.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodUsersConversations) != 0 || len(s.Conversations(t)) != len(f.Legacy) {
		t.Fatal("prebound mismatch listed or changed the stored population")
	}
}

func TestSlackCutover_PendingReaderAndRemoval(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, state string
		incomplete  bool
	}{
		{"failing", testkit.CredentialStateAuth, false},
		{"incomplete listing then removal", testkit.CredentialStateRateLimited, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := testkit.SeedSlackCutover(t)
			s := f.Open(t, testkit.SlackCutoverReaders(""), false)
			s.Gate.Close()
			t.Cleanup(s.Gate.Open)
			if tc.incomplete {
				// A method hold leaves this authenticated Reader usable, but with
				// no completed listing in this call. A complete peer lets the real
				// runner return a successful partial union without waiting on it.
				retryAfter := "3600"
				s.Fake.TokenFaultNext(t, testkit.SecretsTokenKeyOther, fakeslack.MethodUsersConversations, "", 1,
					fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
			} else {
				s.Fake.SetTokenFault(t, testkit.SecretsTokenKeyOther, fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth})
			}
			r := testkit.SlackCutoverCycle(t, s)
			wantListing := append(testkit.SlackDMRosterBotPublic.Visible(), fakeslack.CutoverSteadyChannel)
			slices.Sort(wantListing)
			if r.Aborted || r.InstanceError != nil || !r.Gated || !slices.Equal(r.Conversations, wantListing) || s.Connector.ConversationsExhaustive() {
				t.Fatal("healthy peer did not complete its union while the other Reader blocked eligibility")
			}
			c := cutoverSafetyStatus(t, s, fakeslack.TeamID, testkit.CredentialStateOK, tc.state)
			cutoverSafetyPending(t, c, "")
			// Includes the unfinished legacy channel only the blocked Reader
			// could list, plus all otherwise-purgeable legacy populations.
			cutoverSafetyPopulation(t, f, f.Legacy)
			if !tc.incomplete {
				return
			}
			held := testkit.SlackCutoverRequests(s.Fake, 0, testkit.SecretsTokenKeyOther, "", fakeslack.MethodUsersConversations)
			if len(held) != 1 || held[0].Status != http.StatusTooManyRequests || !f.Clock.Now().Before(s.Connector.ReaderClient(testkit.SecretsTokenKeyOther).HoldUntil(fakeslack.MethodUsersConversations)) {
				t.Fatal("incomplete Reader was not still on its observed listing hold at cycle completion")
			}
			if c.Credentials[1].PosterID != testkit.SlackPosterID(fakeslack.UserDMBotPrivate) {
				t.Fatal("incomplete Reader was not authenticated as the distinct private Reader")
			}

			from := len(s.Fake.Requests())
			s.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKey))
			f.ObserveTransactions(t)
			f.Clock.Advance(time.Minute)
			r = testkit.SlackCutoverCycle(t, s)
			if r.Aborted || r.InstanceError != nil || !r.Gated || !s.Connector.ConversationsExhaustive() || !slices.Equal(r.Conversations, wantListing) {
				t.Fatal("removing the incomplete Reader did not make the surviving overlap eligible")
			}
			cutoverSafetyStatus(t, s, fakeslack.TeamID, testkit.CredentialStateOK)
			keep := []string{fakeslack.CutoverSteadyChannel, fakeslack.DMBotPublic}
			cutoverDoneStatus(t, s.AdminStatus(t), s.InstanceName, fakeslack.TeamID, int64(len(f.Legacy)-len(keep)))
			cutoverSafetyPopulation(t, f, keep)
			for _, req := range s.Fake.Requests()[from:] {
				if req.TokenName == testkit.SecretsTokenKeyOther {
					t.Fatal("removed Reader was still used after restart")
				}
			}
		})
	}
}

// Compare only the immutable seed population: normal listings may add new
// conversations or refresh membership even while deletion is forbidden.
func cutoverSafetyPopulation(t *testing.T, f *testkit.SlackCutoverFixture, keep []string) {
	t.Helper()
	got := f.Observe(t)
	for _, id := range f.Legacy {
		c, exists := got.Conversations[id]
		if slices.Contains(keep, id) {
			old := f.Baseline.Conversations[id]
			if !exists || c.Ref != old.Ref || c.NativeID != old.NativeID || c.Kind != old.Kind {
				t.Fatalf("%s: protected legacy conversation lost its identity", id)
			}
			if !reflect.DeepEqual(got.Items[id], f.Baseline.Items[id]) || !reflect.DeepEqual(got.Progress[id], f.Baseline.Progress[id]) || !reflect.DeepEqual(got.Marks[id], f.Baseline.Marks[id]) || !reflect.DeepEqual(got.Chunks[id], f.Baseline.Chunks[id]) || got.ChunkVectors[id] != f.Baseline.ChunkVectors[id] {
				t.Fatalf("%s: protected items, annotations, cursor, counts, backfill, marks or chunk changed", id)
			}
			for _, item := range f.Baseline.Items[id] {
				if got.Vectors[item.ID] != f.Baseline.Vectors[item.ID] || got.Annotations[item.ID] != f.Baseline.Annotations[item.ID] {
					t.Fatalf("%s: protected item vector or annotation changed", id)
				}
			}
			continue
		}
		_, progress := got.Progress[id]
		if exists || progress || len(got.Marks[id]) != 0 || f.Handle.Slack.StoredCount(t, id) != 0 || got.Chunks[id] != nil || got.ChunkVectors[id] {
			t.Fatalf("%s: eligible purge left legacy conversation data", id)
		}
		for _, item := range f.Baseline.Items[id] {
			if got.Vectors[item.ID] || got.Annotations[item.ID] != 0 {
				t.Fatalf("%s: eligible purge left an item vector or annotation", id)
			}
		}
	}
	for _, poster := range f.Baseline.Posters {
		if !slices.Contains(got.Posters, poster) {
			t.Fatal("cutover deleted a legacy poster identity")
		}
	}
}

func cutoverSafetyStatus(t *testing.T, s *testkit.SlackHarness, tenant string, states ...string) availability.ConnectorStatus {
	t.Helper()
	c, ok := connectorEntry(s.AdminStatus(t), s.InstanceName)
	if !ok || c.TenantID != tenant || c.CutoverPurge == nil {
		t.Fatal("admin cutover status omitted or changed the bound Tenant")
	}
	if len(states) != len(s.Config.Slack.Readers) || len(c.Credentials) != len(states) || c.CredentialCount == nil || *c.CredentialCount != len(states) {
		t.Fatal("admin cutover status does not describe exactly the configured Readers")
	}
	failing := 0
	for i, state := range states {
		r := c.Credentials[i]
		if r.Key != s.Config.Slack.Readers[i] || r.State != state || r.DuplicateOf != "" || r.NeededScope != "" {
			t.Fatalf("configured Reader %d has incorrect attribution or health", i)
		}
		if state == testkit.CredentialStateAuth || state == testkit.CredentialStateTenantMismatch {
			failing++
			if r.PosterID != "" {
				t.Fatalf("unaccepted Reader %d exposed a poster identity", i)
			}
		} else if r.PosterID == "" {
			t.Fatalf("accepted Reader %d lacks its poster identity", i)
		}
	}
	if c.CredentialsFailing == nil || *c.CredentialsFailing != failing {
		t.Fatal("admin status counted an incomplete usable Reader as Failing or missed a failed Reader")
	}
	return c
}

func cutoverSafetyPending(t *testing.T, c availability.ConnectorStatus, note string) {
	t.Helper()
	want := &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending, Note: note}
	if !reflect.DeepEqual(c.CutoverPurge, want) {
		t.Fatal("pending purge has the wrong refusal note or premature completion/count fields")
	}
	raw, err := json.Marshal(c.CutoverPurge)
	if err != nil {
		t.Fatal("cannot encode public cutover status")
	}
	keys := testkit.CutoverPurgeKeysPending
	if note != "" {
		keys = testkit.CutoverPurgeKeysRefusedPending
	}
	assertJSONKeys(t, "cutover pending", raw, "", keys)
}
