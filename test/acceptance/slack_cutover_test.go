package acceptance

// Scope: the real Reader connector and runner carry on from core-seeded
// owner-era state. Purge deletion internals and Reader policy matrices have
// their own coverage; this checks their interaction at the migration boundary.

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

func TestSlackCutover_RetainedDataAndEmptyInstance(t *testing.T) {
	t.Parallel()
	f := testkit.SeedSlackCutover(t)
	s := f.Open(t, nil, true)
	home := s.ForInstance(t, testkit.ConnectorsInstanceHome)
	if got := f.Observe(t); !reflect.DeepEqual(got, f.Baseline) {
		t.Fatal("reopening legacy state changed data before the first Reader cycle")
	}
	for _, id := range f.Legacy {
		st := f.Baseline.Progress[id]
		if st.Cursor != f.Cursors[id] || st.BackfillComplete != (id != fakeslack.CutoverWalkChannel) || st.FetchedCount != int64(len(f.Baseline.Items[id])) || len(f.Baseline.Marks[id]) != 1 {
			t.Fatalf("%s: seed lacks literal progress, fetched counts or thread mark", id)
		}
		if f.Baseline.Chunks[id] == nil || !f.Baseline.ChunkVectors[id] {
			t.Fatalf("%s: seed lacks chunk and active vector", id)
		}
		for _, it := range f.Baseline.Items[id] {
			if !f.Baseline.Vectors[it.ID] || f.Baseline.Annotations[it.ID] != 1 {
				t.Fatalf("%s: seed lacks annotated, embedded item %d", id, it.ID)
			}
		}
	}
	if f.Baseline.Conversations[fakeslack.ChannelOffAllowlist].Included {
		t.Fatal("legacy deselected channel is still selected")
	}
	if len(home.Items(t)) != 0 {
		t.Fatal("adjacent instance was not initially empty")
	}

	// The normal ingest gate permits authentication/listing/purge and membership
	// but prevents message progress. This exposes carry-over before any legitimate
	// cursor advancement, without a connector or store-state mutation seam.
	s.Gate.Close()
	for _, instance := range []*testkit.SlackHarness{s, home} {
		r := testkit.SlackCutoverCycle(t, instance)
		if r.Aborted || r.InstanceError != nil || !r.Gated {
			t.Fatalf("gated cutover did not reach its ordinary gate: %+v", r)
		}
	}
	afterPurge := f.Observe(t)
	for _, id := range f.Retained {
		if !reflect.DeepEqual(afterPurge.Progress[id], f.Baseline.Progress[id]) || !reflect.DeepEqual(afterPurge.Marks[id], f.Baseline.Marks[id]) {
			t.Fatalf("%s: cutover reset literal cursor, backfill, fetched count or thread state", id)
		}
		cutoverRetained(t, f, afterPurge, id)
	}
	for _, id := range f.Purged {
		if _, exists := afterPurge.Conversations[id]; exists {
			t.Fatalf("%s: unlisted legacy conversation survived", id)
		}
		if _, exists := afterPurge.Progress[id]; exists {
			t.Fatalf("%s: unlisted progress survived", id)
		}
		if afterPurge.Chunks[id] != nil || afterPurge.ChunkVectors[id] {
			t.Fatalf("%s: purged chunk or active-model vector survived", id)
		}
		for _, it := range f.Baseline.Items[id] {
			if _, err := f.Handle.Store.LookupItemByExternalID(t.Context(), s.InstanceName, it.ExternalID); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("%s: purged item lookup=%v, want not found", id, err)
			}
			if afterPurge.Vectors[it.ID] || afterPurge.Annotations[it.ID] != 0 {
				t.Fatalf("%s: active item vector or annotation survived", id)
			}
		}
		if len(testkit.SlackConversationRequests(s.Fake, id)) != 0 {
			t.Fatalf("%s: unlisted conversation was requested", id)
		}
	}
	for _, poster := range f.Baseline.Posters {
		if !slices.Contains(afterPurge.Posters, poster) {
			t.Fatalf("purge deleted poster %s", poster)
		}
	}
	cutoverDoneStatus(t, s.AdminStatus(t), testkit.ConnectorsInstanceWork, fakeslack.TeamID, int64(len(f.Purged)))
	cutoverDoneStatus(t, s.AdminStatus(t), testkit.ConnectorsInstanceHome, fakeslack.BotTeamID, 0)
	for _, id := range f.New {
		if s.StoredCount(t, id) != 0 {
			t.Fatalf("%s: messages advanced while ingest was gated", id)
		}
	}

	f.PostCarryOn(t)
	from := len(s.Fake.Requests())
	cycleStart := f.Clock.Now()
	s.Gate.Open()
	r := testkit.SlackCutoverCycle(t, s)
	if r.Aborted || r.Gated || r.InstanceError != nil {
		t.Fatalf("Reader carry-on failed: %+v", r)
	}
	after := f.Observe(t)
	for _, id := range f.Retained {
		cutoverRetained(t, f, after, id)
		st := after.Progress[id]
		if !st.BackfillComplete || st.FetchedCount != int64(len(after.Items[id])) || st.LastSuccessfulSyncAt.Before(f.Baseline.Progress[id].LastSuccessfulSyncAt) {
			t.Fatalf("%s: progress or fetched count is inconsistent", id)
		}
		wantAdded := 1
		if id == fakeslack.CutoverWalkChannel {
			wantAdded = 2
		}
		if len(after.Items[id]) != len(f.Baseline.Items[id])+wantAdded {
			t.Fatalf("%s: carry-on duplicated or omitted messages", id)
		}
		var cursor struct {
			V      int             `json:"v"`
			Steady bool            `json:"steady"`
			HWM    string          `json:"hwm"`
			Walk   json.RawMessage `json:"walk"`
		}
		if err := json.Unmarshal([]byte(st.Cursor), &cursor); err != nil {
			t.Fatal(err)
		}
		wantHWM := testkit.SlackCutoverHWM
		switch id {
		case fakeslack.CutoverWalkChannel:
			wantHWM = testkit.SlackCutoverWalkHWM
		case fakeslack.DMBotPublic:
			wantHWM = s.Fake.MustTS(t, fakeslack.MsgCutoverNext)
		}
		if cursor.V != 1 || !cursor.Steady || cursor.HWM != wantHWM || len(cursor.Walk) != 0 {
			t.Fatalf("%s: finished cursor did not continue its historical walk", id)
		}
	}
	marks := after.Marks[fakeslack.CutoverSteadyChannel]
	if len(marks) != 1 || marks[0].RootID != f.Baseline.Marks[fakeslack.CutoverSteadyChannel][0].RootID || marks[0].LatestReplyID != s.Fake.MustTS(t, fakeslack.MsgCutoverNextReply) {
		t.Fatal("retained thread did not advance from its existing mark")
	}
	for _, id := range []string{fakeslack.DMBotPublic, fakeslack.CutoverWalkChannel} {
		if !reflect.DeepEqual(after.Marks[id], f.Baseline.Marks[id]) {
			t.Fatalf("%s: unchanged thread mark was reset", id)
		}
	}
	for _, id := range f.New {
		if got := len(after.Items[id]); got != f.NewItems[id] || !after.Progress[id].BackfillComplete || after.Progress[id].FetchedCount != int64(got) {
			t.Fatalf("%s: new backfill stored %d messages, want %d, with completed progress", id, got, f.NewItems[id])
		}
	}
	// These are fixture-derived counts per conversation/method, with safe token
	// labels for exclusive memberships. No production Reader-selection oracle.
	for _, want := range testkit.SlackCutoverTraffic {
		for method, n := range map[string]int{fakeslack.MethodConversationsHistory: want.History, fakeslack.MethodConversationsReplies: want.Replies} {
			requests := testkit.SlackCutoverRequests(s.Fake, from, want.Reader, want.Conversation, method)
			if len(requests) != n {
				t.Errorf("%s %s %s: requests=%d want=%d", want.Reader, want.Conversation, method, len(requests), n)
			}
			// Check the total too: an unexpected second Reader cannot hide replay.
			if all := testkit.SlackCutoverRequests(s.Fake, from, "", want.Conversation, method); len(all) != n {
				t.Errorf("%s %s: total requests=%d want=%d", want.Conversation, method, len(all), n)
			}
		}
	}
	walk := testkit.SlackCutoverRequests(s.Fake, from, testkit.SecretsTokenKeyOther, fakeslack.CutoverWalkChannel, fakeslack.MethodConversationsHistory)
	if len(walk) != 2 || walk[0].Oldest != "0" || walk[0].Latest != testkit.SlackCutoverHWM || walk[0].Cursor != "" || walk[1].Oldest != "0" || walk[1].Latest != s.Fake.MustTS(t, fakeslack.MsgCutoverWalkMiddle) || walk[1].Cursor != "" {
		t.Fatal("unfinished backfill did not resume from its literal stored bound")
	}
	for _, id := range []string{fakeslack.CutoverSteadyChannel, fakeslack.DMBotPublic} {
		for _, req := range testkit.SlackCutoverRequests(s.Fake, from, testkit.SecretsTokenKey, id, fakeslack.MethodConversationsHistory) {
			lo, err := slack.ParseTS(req.Oldest)
			if err != nil {
				t.Fatal(err)
			}
			// Ordinary steady reads cover D; trailing rescans are narrower. The
			// old sentinel is outside both. Full-history replay must never occur.
			if lo.Before(cycleStart.Add(-s.Config.Slack.ThreadRereadWindow)) || req.Latest == "" || req.Cursor != "" {
				t.Fatalf("%s: history escaped the documented reread window", id)
			}
		}
	}
	// Backfill the independently bound empty instance last, then compare the
	// moved instance's whole observation to prove isolation at this boundary.
	r = testkit.SlackCutoverCycle(t, home)
	if r.Aborted || r.Gated || r.InstanceError != nil {
		t.Fatalf("empty instance backfill failed: %+v", r)
	}
	for _, id := range []string{fakeslack.BotWorkspaceChannel, fakeslack.ChannelPublic} {
		st, ok := home.IngestState(t, id)
		if !ok || !st.BackfillComplete || st.FetchedCount != 1 || home.StoredCount(t, id) != 1 {
			t.Fatalf("fresh instance %s did not backfill exactly its own message", id)
		}
		if got := testkit.SlackCutoverRequests(s.Fake, from, testkit.SlackCutoverEmptyReader, id, fakeslack.MethodConversationsHistory); len(got) != 1 {
			t.Fatalf("fresh instance %s history requests=%d want=1", id, len(got))
		}
	}
	if got := f.Observe(t); !reflect.DeepEqual(got, after) {
		t.Fatal("adjacent empty instance changed the moved instance's data")
	}
	cutoverDoneStatus(t, s.AdminStatus(t), testkit.ConnectorsInstanceHome, fakeslack.BotTeamID, 0)
	testkit.CheckSlackCutoverCaps(t, s.Fake, testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, testkit.SlackCutoverEmptyReader)
	tier, _ := slackconn.TierOf(fakeslack.MethodConversationsHistory)
	if s.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodConversationsHistory) <= tier.Cap() {
		t.Fatal("backfill did not exercise more than one Reader history-rate window")
	}
	// A subsequent restart preserves all terminal data; no second purge/reset.
	s.Restart(t)
	f.ObserveTransactions(t)
	if got := f.Observe(t); !reflect.DeepEqual(got, after) {
		t.Fatal("restart changed completed migration state")
	}
	cutoverDoneStatus(t, s.AdminStatus(t), testkit.ConnectorsInstanceWork, fakeslack.TeamID, int64(len(f.Purged)))
}

func cutoverRetained(t *testing.T, f *testkit.SlackCutoverFixture, got testkit.SlackCutoverSnapshot, id string) {
	t.Helper()
	want := f.Baseline.Conversations[id]
	if c, ok := got.Conversations[id]; !ok || c.Ref != want.Ref || c.NativeID != want.NativeID || c.Kind != want.Kind || !c.Included {
		t.Fatalf("%s: retained conversation identity changed", id)
	}
	for _, old := range f.Baseline.Items[id] {
		i := slices.IndexFunc(got.Items[id], func(it coretype.Item) bool { return it.ID == old.ID })
		if i < 0 || !reflect.DeepEqual(got.Items[id][i], old) {
			t.Fatalf("%s: retained item %d changed identity, poster, text, metadata or annotations", id, old.ID)
		}
		if !got.Vectors[old.ID] || got.Annotations[old.ID] != f.Baseline.Annotations[old.ID] {
			t.Fatalf("%s: retained vector or annotations changed", id)
		}
	}
	if !reflect.DeepEqual(got.Chunks[id], f.Baseline.Chunks[id]) || !got.ChunkVectors[id] {
		t.Fatalf("%s: retained chunk or active vector changed", id)
	}
}

func cutoverDoneStatus(t *testing.T, status availability.Status, instance, tenant string, count int64) {
	t.Helper()
	c, ok := connectorEntry(status, instance)
	if !ok || c.TenantID != tenant || c.CutoverPurge == nil {
		t.Fatalf("%s: missing Tenant or public cutover status", instance)
	}
	p := c.CutoverPurge
	if p.State != testkit.CutoverPurgeStateDone || p.Note != "" || p.Conversations == nil || *p.Conversations != count || p.CompletedAt == nil || p.CompletedAt.IsZero() {
		t.Fatalf("%s: cutover status=%+v want done with explicit count %d", instance, p, count)
	}
}
