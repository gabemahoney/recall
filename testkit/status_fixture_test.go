package testkit

// Self-test for the connector-deployment status fixture
// (status_fixture.go): the prepared state directory holds exactly the
// included conversations the fixture promises, each in its promised
// state (fresh, stale, never successfully snapshotted, no stored items),
// read back through the store's status-row reader. What status shows
// for them, per caller, is the acceptance tests' concern
// (test/acceptance/cross_surface_status_test.go).

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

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
