package serve_test

// Scope: the SR-2.3 / SR-4.6 lifetime rule for the legacy forget
// cascade (`recall ingest slack forget`, serve.ForgetSlackChannel):
// forgetting a legacy Slack channel removes its legacy items and
// leaves every poster, accrued name and membership in place, and never
// touches a connector item, even one whose conversation has the same
// native ID. The forget cascade itself (every storage layer, the HWM)
// is pinned end to end in test/acceptance/slack_forget_test.go; the
// store's item delete path lifetime case is in
// internal/store/connector_store_test.go.

import (
	"context"
	"io"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestForgetSlackChannel_KeepsPostersNamesMembershipsAndConnectorItems(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	ci := rig.Instance(t, testkit.ContractInstance)
	conv := testkit.ContractConversationNative

	// Connector state: an included conversation, a named poster, a
	// membership and a connector item with an author name at ingest.
	if err := ci.SyncConversations(ctx, []ingest.Conversation{testkit.FakeConversation(conv)}); err != nil {
		t.Fatalf("SyncConversations: %v", err)
	}
	if err := ci.ApplyPosterReports(ctx, []ingest.PosterReport{{ID: testkit.ContractPosterNative, Name: testkit.ContractNameA}}); err != nil {
		t.Fatalf("ApplyPosterReports: %v", err)
	}
	if _, err := ci.ApplyMembership(ctx, conv, ingest.MembershipReport{
		Members: []string{testkit.ContractPosterNative, testkit.ContractPosterNativeOther}, Complete: true,
	}); err != nil {
		t.Fatalf("ApplyMembership: %v", err)
	}
	msg := testkit.FakeNewMessage(conv, testkit.ContractMessageNative, testkit.ContractPosterNative, testkit.ContractMessageText)
	msg.AuthorName = testkit.ContractNameAuthor
	extID := testkit.FakeExternalID(conv, testkit.ContractMessageNative)
	if out, err := ci.ApplyMessage(ctx, extID, msg); err != nil || out != core.MessageCreated {
		t.Fatalf("ApplyMessage = %q, %v; want created", out, err)
	}

	// A legacy Slack item in a channel with the same native ID.
	if err := rig.Handle.Sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
		Source: slack.Source, ExternalID: extID, Scope: conv,
		Timestamp: testkit.ContractEpoch, Author: testkit.ContractPosterNative, Text: testkit.ContractMessageTextOther,
	}}); err != nil {
		t.Fatalf("Emit legacy item: %v", err)
	}

	type people struct {
		Posters     []core.Poster
		Memberships []core.Membership
	}
	read := func(s *store.Store) people {
		t.Helper()
		var p people
		for _, id := range []string{testkit.ContractPosterID, testkit.ContractPosterIDOther} {
			po, err := s.GetPoster(ctx, id)
			if err != nil {
				t.Fatalf("GetPoster(%s): %v", id, err)
			}
			p.Posters = append(p.Posters, po)
		}
		ms, err := s.ListConversationMemberships(ctx, testkit.ContractConversationRef)
		if err != nil {
			t.Fatalf("ListConversationMemberships: %v", err)
		}
		p.Memberships = ms
		return p
	}
	before := read(rig.Handle.Store)
	if len(before.Posters[0].Names) != 2 || len(before.Memberships) != 2 {
		t.Fatalf("fixture: %d names, %d memberships; want 2 and 2", len(before.Posters[0].Names), len(before.Memberships))
	}
	if err := rig.Handle.Store.Close(); err != nil {
		t.Fatalf("close store before forget: %v", err)
	}

	deleted, err := serve.ForgetSlackChannel(ctx, rig.Handle.StateDir, conv, testkit.OpenVisibility, io.Discard)
	if err != nil || deleted != 1 {
		t.Fatalf("ForgetSlackChannel = %d, %v; want 1 legacy item deleted", deleted, err)
	}

	s, err := store.Open(rig.Handle.StateDir)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if after := read(s); !reflect.DeepEqual(after, before) {
		t.Fatalf("forget changed posters, names or memberships\n got: %+v\nwant: %+v", after, before)
	}
	if _, err := s.LookupConnectorItem(ctx, testkit.ContractInstance, extID); err != nil {
		t.Fatalf("connector item after forget: %v, want it kept", err)
	}
	if _, err := s.LookupItemByExternalID(ctx, slack.Source, extID); err == nil {
		t.Fatalf("legacy item still present after forget")
	}
}
