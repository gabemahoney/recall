package slackconn_test

// Scope: the included conversations (SR-5.3, channels), in-process
// through the testkit Slack harness against the fake Slack Web API:
//
//   - the recorded conversations are exactly the allowlisted channels,
//     each with its name and kind from conversations.info (the private
//     channel is a legacy G-prefixed one, so its kind comes from the
//     flags, not the ID);
//   - a channel the token owner is in but that is not allowlisted is
//     named by no request and has no conversation record;
//   - a 1:1 DM ID and a group DM ID on the allowlist get conversations.info
//     only, never a read, are never recorded, and the cycle reports
//     conversation_unavailable with the fixed detail, naming no ID, as
//     its condition: health shows it, the cycle still succeeds;
//   - an allowlisted ID Slack does not know is never recorded, and a
//     listed channel that becomes unavailable stays listed with its last
//     descriptor; both report conversation_unavailable the same way.
//
// Not here: the served instance (test/acceptance/slack_serve_test.go);
// messages (history_*_test.go), membership and posters
// (posters_test.go); the client
// (client_test.go) and access (access_test.go).

import (
	"errors"
	"reflect"
	"strings"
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

// The default allowlist's records. Cycle reports list conversation IDs
// sorted, and ChannelPublic (C...) sorts before ChannelPrivate (G...).
var (
	publicRecord  = convRecord{Name: fakeslack.ChannelPublicName, Kind: ingest.ConversationPublicChannel, Included: true}
	privateRecord = convRecord{Name: fakeslack.ChannelPrivateName, Kind: ingest.ConversationPrivateChannel, Included: true}
)

// convRecords maps each conversation record's native ID to its name,
// kind and included flag.
func convRecords(convs []core.ConnectorConversation) map[string]convRecord {
	out := map[string]convRecord{}
	for _, c := range convs {
		out[c.NativeID] = convRecord{Name: c.Name, Kind: ingest.ConversationKind(c.Kind), Included: c.Included}
	}
	return out
}

// requestsNaming returns the methods of every request naming channel,
// in order.
func requestsNaming(fake *fakeslack.Server, channel string) []string {
	var out []string
	for _, q := range fake.Requests() {
		if q.Channel == channel {
			out = append(out, q.Method)
		}
	}
	return out
}

// wantUnavailableReport asserts the last cycle reported
// conversation_unavailable with detail as its condition, not as a
// failure (the cycle succeeded and its health records a successful
// cycle at the cycle's start), and that neither the condition nor the
// health detail names any of ids.
func wantUnavailableReport(t *testing.T, s *testkit.SlackHarness, detail string, ids ...string) {
	t.Helper()
	rep := s.Reports[len(s.Reports)-1]
	if rep.InstanceError != nil {
		t.Errorf("cycle error = %v; want none (an unavailable allowlisted conversation does not fail the cycle)", rep.InstanceError)
	}
	var ie *ingest.Error
	if !errors.As(rep.Condition, &ie) || ie.Class != ingest.ClassConversationUnavailable || ie.Detail != detail {
		t.Fatalf("cycle condition = %v; want conversation_unavailable with detail %q", rep.Condition, detail)
	}
	h, ok := s.Health(t)
	if !ok || h.State != string(ingest.ClassConversationUnavailable) {
		t.Errorf("health = %+v (recorded %v); want conversation_unavailable", h, ok)
	}
	if want := rep.Started.Truncate(time.Second); !h.LastSuccessfulCycleAt.Equal(want) {
		t.Errorf("last successful cycle = %v; want the cycle's start %v (the cycle succeeded)", h.LastSuccessfulCycleAt, want)
	}
	for _, id := range ids {
		for where, text := range map[string]string{"cycle condition": rep.Condition.Error(), "health detail": h.ErrorDetail} {
			if strings.Contains(text, id) {
				t.Errorf("%s %q names conversation %s", where, text, id)
			}
		}
	}
}

func TestConversations_ExactlyTheAllowlistedChannelsWithNamesAndKinds(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 2})
	for i, rep := range s.Reports {
		if rep.InstanceError != nil {
			t.Fatalf("cycle %d failed: %v", i+1, rep.InstanceError)
		}
	}
	want := map[string]convRecord{fakeslack.ChannelPublic: publicRecord, fakeslack.ChannelPrivate: privateRecord}
	if got := convRecords(s.Conversations(t)); !reflect.DeepEqual(got, want) {
		t.Errorf("conversation records = %+v\nwant %+v", got, want)
	}
	if got, want := s.Reports[0].Conversations, []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}; !reflect.DeepEqual(got, want) {
		t.Errorf("cycle conversations = %v, want %v", got, want)
	}
	for _, id := range []string{fakeslack.ChannelOffAllowlist, fakeslack.DMOwner, fakeslack.GroupDMOwner} {
		if got := requestsNaming(s.Fake, id); len(got) != 0 {
			t.Errorf("conversation %s is not allowlisted but requests named it: %v", id, got)
		}
	}
}

func TestConversations_AllowlistedDMsAreNeverRead(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{
		Instance: []testkit.SlackInstanceOption{testkit.SlackChannels(fakeslack.ChannelPublic, fakeslack.DMOwner, fakeslack.GroupDMOwner)},
		Cycles:   2,
	})
	if got, want := convRecords(s.Conversations(t)), map[string]convRecord{fakeslack.ChannelPublic: publicRecord}; !reflect.DeepEqual(got, want) {
		t.Errorf("conversation records = %+v\nwant only %+v", got, want)
	}
	for _, id := range []string{fakeslack.DMOwner, fakeslack.GroupDMOwner} {
		want := []string{slackconn.MethodConversationsInfo, slackconn.MethodConversationsInfo}
		if got := requestsNaming(s.Fake, id); !reflect.DeepEqual(got, want) {
			t.Errorf("requests naming %s over two cycles = %v; want conversations.info once a cycle and nothing else", id, got)
		}
	}
	wantUnavailableReport(t, s, slackconn.DetailAllowlistedDM, fakeslack.DMOwner, fakeslack.GroupDMOwner)
}

func TestConversations_UnavailableAllowlistedChannels(t *testing.T) {
	t.Parallel()
	t.Run("an unknown ID is never recorded", func(t *testing.T) {
		t.Parallel()
		s := loadSlack(t, testkit.SlackOptions{
			Instance: []testkit.SlackInstanceOption{testkit.SlackChannels(fakeslack.ChannelPublic, fakeslack.ChannelUnknown)},
			Cycles:   1,
		})
		if got, want := convRecords(s.Conversations(t)), map[string]convRecord{fakeslack.ChannelPublic: publicRecord}; !reflect.DeepEqual(got, want) {
			t.Errorf("conversation records = %+v\nwant only %+v", got, want)
		}
		wantUnavailableReport(t, s, slackconn.DetailAllowlistedUnavailable, fakeslack.ChannelUnknown)
	})
	t.Run("a listed channel that becomes unavailable stays listed", func(t *testing.T) {
		t.Parallel()
		s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
		s.Fake.SetConversationError(t, slackconn.MethodConversationsInfo, fakeslack.ChannelPrivate, fakeslack.ErrChannelNotFound)
		s.Clock.Advance(time.Minute) // so the second cycle's success is told apart from the first's
		s.Cycle(t)
		want := map[string]convRecord{fakeslack.ChannelPublic: publicRecord, fakeslack.ChannelPrivate: privateRecord}
		if got := convRecords(s.Conversations(t)); !reflect.DeepEqual(got, want) {
			t.Errorf("conversation records = %+v\nwant %+v (the private channel kept with its last descriptor)", got, want)
		}
		if got, want := s.Reports[1].Conversations, []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}; !reflect.DeepEqual(got, want) {
			t.Errorf("second cycle conversations = %v, want %v", got, want)
		}
		wantUnavailableReport(t, s, slackconn.DetailAllowlistedUnavailable, fakeslack.ChannelPrivate)
	})
}
