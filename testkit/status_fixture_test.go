package testkit

// Self-test for the connector-deployment status fixture
// (status_fixture.go): the prepared state directory holds exactly the
// included conversations the fixture promises, each in its promised
// state (fresh, stale, never successfully snapshotted, no stored items),
// read back through the store's status-row and membership readers. What status shows
// for them, per caller, is the acceptance tests' concern
// (test/acceptance/cross_surface_status_test.go).

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

func TestStatusFixture_DelayedMembershipReads(t *testing.T) {
	explicitDefault := VisibilityEnforced()
	explicitAge := VisibilityWithMembershipMaxAge(3 * time.Hour)
	for _, tc := range []struct {
		name       string
		visibility *VisibilityFixture
		delayed    []string
		expires    time.Duration
	}{
		{name: "default", delayed: StatusFixtureBotOneRefs},
		{name: "explicit_default", visibility: &explicitDefault, expires: 15 * time.Minute},
		{name: "explicit_max_age", visibility: &explicitAge, delayed: StatusFixtureBotOneRefs, expires: 3 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Keep the default membership setup, but read its real store in
			// process so read time can advance without sleeping or refreshing.
			d := StartStatusDeployment(t, MatrixOptions{NoStart: true, Visibility: tc.visibility})
			vis, err := config.ReadVisibilityConfig(d.StateDir)
			if err != nil {
				t.Fatalf("read deployment visibility: %v", err)
			}
			s, err := store.Open(d.StateDir)
			if err != nil {
				t.Fatalf("open store: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			check := func(t *testing.T, now time.Time, want []string) {
				t.Helper()
				memberships, err := s.FreshCurrentMemberships(t.Context(), JSONLPosterID(JSONLBotOne), now, vis.MembershipMaxAge)
				if err != nil {
					t.Fatalf("read bot one memberships: %v", err)
				}
				var refs []string
				for _, m := range memberships {
					refs = append(refs, m.Instance+":"+m.NativeID)
				}
				if !slices.Equal(refs, want) {
					t.Errorf("bot one memberships at snapshot age %s (max age %s) = %v; want %v", now.Sub(d.preparedAt), vis.MembershipMaxAge, refs, want)
				}
				// Reading every member also excludes the deliberate stale and
				// never-snapshotted conversations, including those without bot one.
				conversations, err := s.InstanceFreshMembers(t.Context(), JSONLInstance, now, vis.MembershipMaxAge)
				if err != nil {
					t.Fatalf("read instance memberships: %v", err)
				}
				refs = nil
				for _, c := range conversations {
					refs = append(refs, c.Ref)
				}
				if !slices.Equal(refs, want) {
					t.Errorf("conversations with fresh members = %v; want %v", refs, want)
				}
			}
			t.Run("initial", func(t *testing.T) {
				check(t, d.preparedAt.Add(StatusFixtureFreshAge), StatusFixtureBotOneRefs)
			})
			t.Run("delayed", func(t *testing.T) {
				// Simulate a slow acceptance run, beyond production's 15m expiry.
				check(t, d.preparedAt.Add(StatusFixtureFreshAge+2*time.Hour), tc.delayed)
			})
			if tc.expires != 0 {
				t.Run("override_expiry", func(t *testing.T) {
					check(t, d.preparedAt.Add(tc.expires), StatusFixtureBotOneRefs)
					check(t, d.preparedAt.Add(tc.expires+time.Second), nil)
				})
			}
		})
	}
}

func TestStatusFixture_PreparedStates(t *testing.T) {
	before := time.Now().UTC()
	tmpl := prepareStatusTemplate(t)
	dir := t.TempDir()
	if err := writeTree(dir, tmpl.files); err != nil {
		t.Fatalf("write prepared state directory: %v", err)
	}
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	rows, err := s.ConversationStatusRows(context.Background(), store.Unrestricted())
	if err != nil {
		t.Fatalf("status rows: %v", err)
	}
	var refs []string
	byRef := map[string]store.ConversationStatusRow{}
	for _, r := range rows {
		refs = append(refs, r.Ref)
		byRef[r.Ref] = r
	}
	if !slices.Equal(refs, StatusFixtureRefs) {
		t.Fatalf("included conversations %v; want %v", refs, StatusFixtureRefs)
	}

	freshFloor := before.Add(-StatusFixtureFreshAge - time.Second)
	for _, ref := range StatusFixtureFreshRefs {
		snap := byRef[ref].Snapshot
		if snap == nil || !snap.LastAttemptOK || !snap.Complete || snap.LastSuccessfulAt.Before(freshFloor) || snap.LastSuccessfulAt.After(before) {
			t.Errorf("%s: snapshot %+v; want a complete success stamped %s before preparation", ref, snap, StatusFixtureFreshAge)
		}
	}
	for _, ref := range StatusFixtureStaleRefs {
		snap := byRef[ref].Snapshot
		if snap == nil || !snap.LastAttemptOK || !snap.LastSuccessfulAt.Equal(ContractEpoch) {
			t.Errorf("%s: snapshot %+v; want the stale success at %s", ref, snap, ContractEpoch)
		}
	}
	never := byRef[JSONLConversationRef(JSONLNeverSnapshottedConversation)]
	if snap := never.Snapshot; snap == nil || snap.LastAttemptOK || !snap.LastSuccessfulAt.IsZero() || snap.LastErrorClass != string(JSONLNeverSnapshottedClass) {
		t.Errorf("never-snapshotted: snapshot %+v; want one failed attempt (%s) and no success", snap, JSONLNeverSnapshottedClass)
	}
	if never.StoredCount == 0 || never.NewestItemAt == nil {
		t.Errorf("never-snapshotted: stored %d, newest %v; want its stored messages", never.StoredCount, never.NewestItemAt)
	}
	empty := byRef[JSONLConversationRef(StatusFixtureEmptyConversation)]
	if empty.StoredCount != 0 || empty.NewestItemAt != nil || empty.Name != StatusFixtureEmptyConversationName {
		t.Errorf("empty conversation: %+v; want name %q, nothing stored and no newest item", empty, StatusFixtureEmptyConversationName)
	}
	for _, ref := range []string{JSONLConversationRef(JSONLChannelOne), JSONLConversationRef(JSONLDM)} {
		if r := byRef[ref]; r.StoredCount == 0 || r.NewestItemAt == nil {
			t.Errorf("%s: stored %d, newest %v; want its stored messages", ref, r.StoredCount, r.NewestItemAt)
		}
	}
	if !tmpl.preparedAt.Before(before) {
		t.Errorf("preparedAt %s is not before preparation started (%s)", tmpl.preparedAt, before)
	}
}
