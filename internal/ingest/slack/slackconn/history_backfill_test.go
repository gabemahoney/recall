package slackconn_test

// Scope: the full-history backfill and the fetched count (including skipped messages),
// in-process through the testkit Slack harness against the fake Slack
// Web API's default scenario, on the test clock:
//
//   - every Reader-visible channel is backfilled across several history
//     pages and several cycles (each request advances the clock, so the
//     backfill budget ends cycles early), and every thread's replies are
//     fetched once, whatever the parent's age, beyond the horizon too;
//   - per conversation, the stored items are exactly the scenario's
//     messages minus the named skipped ones (the skip-list subtype and
//     the file-only post, top-level and as replies), and the fetched
//     count and the stored count both equal that number;
//   - each item carries source = instance, scope = channel ID, external
//     ID `channelID:ts` and the poster ID of its user author;
//   - admin status rows (core's status for the run-time admin secret)
//     show fetched equal to stored for every conversation;
//   - a restart after every backfill cycle (testkit.Restart through the
//     harness) re-reads no history page and no thread and leaves no gap;
//   - a per-conversation error on one channel leaves the other
//     completing, the failing one records conversation_unavailable, and
//     it completes once the error clears; unavailable conversations do
//     not hold instance health in backfilling, including hand-marked rows;
//   - a thread Slack no longer has (thread_not_found on its replies) is
//     dropped: the backfill completes with no error and its replies are
//     neither stored nor counted.
//   - history failover preserves durable bounds and stored items; terminal
//     errors and exhausted Readers leave progress unchanged;
//   - sustained capped traffic across Readers, including whole multi-page threads,
//     full poster refreshes, retries and a rescan, preserves membership
//     freshness at every injected-time boundary within the cycle budget.
//
// Expected sets derive from the fake's scenario (fakeslack constants),
// never pinned numbers.
//
// Not here: the per-cycle thread tracking, the emission rule and the
// horizon gap (history_threads_test.go); the generic budget and
// cursor rules; bot attribution (posters_test.go); the trailing rescan
// (its own tests next to rescan.go; the tests here that count every
// request or every created item run with SlackOptions.NoRescan);
// store-level thread state and the thread-key index (internal/store).

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// allowlisted names the historical default population, now selected by
// Reader membership rather than a configuration allowlist.
var allowlisted = []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}

// wantFetchingReader checks complete observed Fetch sequences without
// duplicating the selection algorithm. An empty want records the first choice.
func wantFetchingReader(t *testing.T, s *testkit.SlackHarness, reqs []fakeslack.Request, channel, want string) string {
	t.Helper()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	seen := false
	for _, q := range reqs {
		if q.Channel != channel || q.Method != fakeslack.MethodConversationsHistory && q.Method != fakeslack.MethodConversationsReplies {
			continue
		}
		seen = true
		if want == "" {
			want = q.TokenName
		}
		if q.TokenName != want || !slices.Contains(s.Config.Slack.Readers, q.TokenName) {
			t.Fatalf("%s: %s page used Reader %q, want %q", channel, q.Method, q.TokenName, want)
		}
	}
	if !seen {
		t.Fatalf("%s: no history or reply request observed", channel)
	}
	return want
}

// namedSkipped are the scenario's skipped messages: the skip-list
// subtype and the file-only post, top-level and as replies. They are
// the only messages left out of the stored and fetched counts.
var namedSkipped = map[fakeslack.MessageKey]bool{
	fakeslack.MsgSkippedSubtype:                    true,
	fakeslack.MsgFileOnly:                          true,
	fakeslack.MsgThreadRecentSkippedReply:          true,
	fakeslack.MsgThreadRecentFileOnlyReply:         true,
	fakeslack.MsgThreadUnstoredLatestSkippedReply:  true,
	fakeslack.MsgThreadUnstoredLatestFileOnlyReply: true,
}

// multiCycleOptions loads the default instance with every request
// advancing the clock by a second and a backfill budget of a few
// seconds, so the backfill spans several cycles.
func multiCycleOptions() testkit.SlackOptions {
	return testkit.SlackOptions{
		Settings:         &connector.Settings{BackfillBudget: 3 * time.Second, PosterRefreshPeriod: 30 * time.Minute},
		RequestClockStep: time.Second,
	}
}

// scenarioMessages returns the default scenario's messages of channel
// revealed by phase, in scenario order.
func scenarioMessages(channel string, phase int) []fakeslack.Message {
	var out []fakeslack.Message
	for _, m := range fakeslack.DefaultScenario().Messages {
		if m.Channel == channel && m.Phase <= phase {
			out = append(out, m)
		}
	}
	return out
}

// extID is the external ID format: channelID:ts.
func extID(channel, ts string) string { return channel + ":" + ts }

// wantStored returns the external IDs of channel's messages revealed by
// phase that recall stores, minus namedSkipped and except, each mapped
// to its scenario message.
func wantStored(t *testing.T, s *testkit.SlackHarness, channel string, phase int, except ...fakeslack.MessageKey) map[string]fakeslack.Message {
	t.Helper()
	drop := map[fakeslack.MessageKey]bool{}
	for _, k := range except {
		drop[k] = true
	}
	out := map[string]fakeslack.Message{}
	for _, m := range scenarioMessages(channel, phase) {
		if namedSkipped[m.Key] || drop[m.Key] {
			continue
		}
		out[extID(channel, s.Fake.MustTS(t, m.Key))] = m
	}
	return out
}

// storedIn returns the instance's stored items of channel, by external
// ID.
func storedIn(t *testing.T, s *testkit.SlackHarness, channel string) map[string]coretype.Item {
	t.Helper()
	out := map[string]coretype.Item{}
	for id, it := range s.Items(t) {
		if it.Scope == channel {
			out[id] = it
		}
	}
	return out
}

// sortedKeys returns m's keys, sorted.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// wantFetchedEqualsStored asserts that channel's stored items are
// exactly want, and that its stored count and fetched count both equal
// len(want).
func wantFetchedEqualsStored(t *testing.T, s *testkit.SlackHarness, channel string, want map[string]fakeslack.Message) {
	t.Helper()
	got := storedIn(t, s, channel)
	if g, w := sortedKeys(got), sortedKeys(want); !reflect.DeepEqual(g, w) {
		t.Errorf("%s: stored external IDs\n%v\nwant\n%v", channel, g, w)
	}
	if n := s.StoredCount(t, channel); n != int64(len(want)) {
		t.Errorf("%s: stored count %d, want %d", channel, n, len(want))
	}
	st, ok := s.IngestState(t, channel)
	if !ok || st.FetchedCount != int64(len(want)) {
		t.Errorf("%s: fetched count %d (state recorded %v), want %d", channel, st.FetchedCount, ok, len(want))
	}
}

// backfillAll runs cycles until every allowlisted conversation's
// backfill is complete, calling between (when set) after each cycle
// that left one incomplete, and returns the number of cycles run. It
// fails t after max cycles or on an instance-wide failure.
func backfillAll(t *testing.T, s *testkit.SlackHarness, max int, between func()) int {
	t.Helper()
	for n := 1; n <= max; n++ {
		rep := s.Cycle(t)
		testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})
		if rep.InstanceError != nil {
			t.Fatalf("cycle %d failed: %v", n, rep.InstanceError)
		}
		done := true
		for _, ch := range allowlisted {
			if st, ok := s.IngestState(t, ch); !ok || !st.BackfillComplete {
				done = false
			}
		}
		if done {
			return n
		}
		if between != nil {
			between()
		}
	}
	t.Fatalf("backfill incomplete after %d cycles", max)
	return 0
}

// threadParents returns the keys of channel's messages that have a
// reply revealed by phase.
func threadParents(channel string, phase int) map[fakeslack.MessageKey]bool {
	out := map[fakeslack.MessageKey]bool{}
	for _, m := range scenarioMessages(channel, phase) {
		if m.Parent != "" {
			out[m.Parent] = true
		}
	}
	return out
}

// firstPageReplies counts, per channel and root ts, the
// conversations.replies requests in reqs that start a thread fetch (no
// paging cursor).
func firstPageReplies(reqs []fakeslack.Request) map[string]map[string]int {
	out := map[string]map[string]int{}
	for _, q := range reqs {
		if q.Method != fakeslack.MethodConversationsReplies || q.Cursor != "" {
			continue
		}
		if out[q.Channel] == nil {
			out[q.Channel] = map[string]int{}
		}
		out[q.Channel][q.TS]++
	}
	return out
}

// requestsOf returns the requests of method in reqs naming channel.
func requestsOf(reqs []fakeslack.Request, method, channel string) []fakeslack.Request {
	var out []fakeslack.Request
	for _, q := range reqs {
		if q.Method == method && q.Channel == channel {
			out = append(out, q)
		}
	}
	return out
}

func TestBackfill_FullHistoryFetchedEqualsStored(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	o := multiCycleOptions()
	o.NoRescan = true
	s := loadSlack(t, o)
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	cycles := backfillAll(t, s, 60, nil)
	if cycles < 2 {
		t.Fatalf("premise: the backfill took %d cycle(s); want several, so the budget split it", cycles)
	}
	reqs := s.Fake.Requests()

	// The skipped messages are exactly the scenario messages Slack's
	// skip rule covers (a skip-list subtype, or neither text nor
	// blocks), so the expected sets below leave out nothing else.
	for _, ch := range allowlisted {
		for _, m := range scenarioMessages(ch, 0) {
			rule := m.Subtype == fakeslack.SubtypeSkipped || m.Text == "" && m.Blocks == ""
			if rule != namedSkipped[m.Key] {
				t.Fatalf("premise: %s skip rule %v, named skipped %v", m.Key, rule, namedSkipped[m.Key])
			}
		}
	}

	for _, ch := range allowlisted {
		t.Run(ch, func(t *testing.T) {
			want := wantStored(t, s, ch, 0)
			wantFetchedEqualsStored(t, s, ch, want)
			for k := range namedSkipped {
				if ts, ok := s.Fake.TS(t, k); ok {
					if _, stored := storedIn(t, s, ch)[extID(ch, ts)]; stored {
						t.Errorf("skipped message %s was stored", k)
					}
				}
			}

			// Item fields: source, scope, external ID, author.
			items := storedIn(t, s, ch)
			for id, m := range want {
				it, ok := items[id]
				if !ok {
					continue // reported above
				}
				if it.Source != testkit.ConnectorsInstanceWork || it.Scope != ch || it.ExternalID != id {
					t.Errorf("%s: source %q scope %q external ID %q; want %q, %q, %q",
						m.Key, it.Source, it.Scope, it.ExternalID, testkit.ConnectorsInstanceWork, ch, id)
				}
				if m.User == "" {
					continue // bot attribution: posters_test.go
				}
				poster, err := ident.PosterID(testkit.ConnectorsInstanceWork, m.User)
				if err != nil {
					t.Fatalf("ident.PosterID: %v", err)
				}
				if it.Author != poster {
					t.Errorf("%s: author %q, want poster ID %q", m.Key, it.Author, poster)
				}
			}

			// Full history over several pages, and every thread fetched
			// once, whatever its parent's age.
			if pages := len(requestsOf(reqs, fakeslack.MethodConversationsHistory, ch)); ch == fakeslack.ChannelPublic && pages < 2 {
				t.Errorf("history pages = %d; want several (page size %d)", pages, s.Fake.PageSize())
			}
			wantRoots := map[string]int{}
			for k := range threadParents(ch, 0) {
				wantRoots[s.Fake.MustTS(t, k)] = 1
			}
			got := firstPageReplies(reqs)[ch]
			if got == nil {
				got = map[string]int{}
			}
			if !reflect.DeepEqual(got, wantRoots) {
				t.Errorf("thread fetches by root ts = %v; want each parent once: %v", got, wantRoots)
			}
		})
	}
	if root := s.Fake.MustTS(t, fakeslack.MsgThreadBeyondHorizon); firstPageReplies(reqs)[fakeslack.ChannelPublic][root] != 1 {
		t.Errorf("the parent beyond the horizon was not fetched with its replies at backfill")
	}

	// Admin status: fetched equals stored on every row.
	st := s.AdminStatus(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{st, reqs, s.RequestCounts(t)})
	if st.Caller == nil || st.Caller.State != availability.CallerAdmin {
		t.Fatalf("status caller = %+v; want admin", st.Caller)
	}
	rows := map[string]availability.ConversationStatus{}
	for _, r := range st.Conversations {
		rows[r.Ref] = r
	}
	if len(rows) != len(allowlisted) {
		t.Errorf("admin status rows %v; want one per allowlisted channel", sortedKeys(rows))
	}
	for _, ch := range allowlisted {
		ref, err := ident.ConversationRef(testkit.ConnectorsInstanceWork, ch)
		if err != nil {
			t.Fatalf("ident.ConversationRef: %v", err)
		}
		r, ok := rows[ref]
		n := int64(len(wantStored(t, s, ch, 0)))
		if !ok || r.FetchedCount != n || r.StoredCount != n || r.Backfill != availability.BackfillComplete {
			t.Errorf("admin status row %s = %+v (present %v); want fetched = stored = %d, backfill complete", ref, r, ok, n)
		}
	}
}

func TestBackfill_RestartMidBackfillNoDuplicateNoGap(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	o := multiCycleOptions()
	o.NoRescan = true
	s := loadSlack(t, o)
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	restarts := 0
	backfillAll(t, s, 60, func() {
		before := make(map[string]string)
		for _, ch := range allowlisted {
			st, ok := s.IngestState(t, ch)
			if !ok {
				continue
			}
			var cursor struct {
				V int `json:"v"`
			}
			if err := json.Unmarshal([]byte(st.Cursor), &cursor); err != nil || cursor.V != 1 {
				t.Fatalf("%s: expected a version-1 persisted cursor", ch)
			}
			before[ch] = st.Cursor
		}
		s.Restart(t)
		for ch, cursor := range before {
			if st, ok := s.IngestState(t, ch); !ok || st.Cursor != cursor {
				t.Fatalf("%s: restart changed the persisted cursor", ch)
			}
		}
		restarts++
	})
	if restarts == 0 {
		t.Fatalf("premise: the backfill finished in one cycle; no restart happened mid-backfill")
	}
	reqs := s.Fake.Requests()

	created, total := 0, 0
	for i, rep := range s.Reports {
		for outcome, n := range rep.Messages {
			switch outcome {
			case core.MessageCreated:
				created += n
			case core.MessageUnchanged:
				// A broadcast reply is in history and in its thread;
				// core stores it once.
			default:
				t.Errorf("cycle %d: %d message(s) %s; a backfill only creates", i+1, n, outcome)
			}
		}
	}
	for _, ch := range allowlisted {
		want := wantStored(t, s, ch, 0)
		total += len(want)
		wantFetchedEqualsStored(t, s, ch, want)

		// No history page and no thread was read twice across the
		// restarts: each resumed where the stored cursor left off.
		pages := map[[2]string]int{}
		for _, q := range requestsOf(reqs, fakeslack.MethodConversationsHistory, ch) {
			pages[[2]string{q.Oldest, q.Latest}]++
		}
		for b, n := range pages {
			if n > 1 {
				t.Errorf("%s: history page (oldest %s, latest %s) read %d times", ch, b[0], b[1], n)
			}
		}
		for root, n := range firstPageReplies(reqs)[ch] {
			if n > 1 {
				t.Errorf("%s: thread %s fetched %d times", ch, root, n)
			}
		}
	}
	if created != total {
		t.Errorf("created %d items over the backfill; want %d, each message once", created, total)
	}
}

func TestBackfill_ConversationErrorLeavesTheOtherCompleting(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	s.Fake.SetConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate, fakeslack.ErrChannelNotFound)
	rep := s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})

	pub, ok := s.IngestState(t, fakeslack.ChannelPublic)
	if !ok || !pub.BackfillComplete || pub.LastErrorClass != "" {
		t.Errorf("public channel state = %+v (recorded %v); want backfill complete, no error", pub, ok)
	}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPublic, wantStored(t, s, fakeslack.ChannelPublic, 0))

	var ie *ingest.Error
	if err := rep.ConversationErrors[fakeslack.ChannelPrivate]; !errors.As(err, &ie) || ie.Class != ingest.ClassConversationUnavailable {
		t.Errorf("private channel cycle error = %v; want conversation_unavailable", err)
	}
	priv, _ := s.IngestState(t, fakeslack.ChannelPrivate)
	if priv.BackfillComplete || priv.LastErrorClass != string(ingest.ClassConversationUnavailable) {
		t.Errorf("private channel state = %+v; want backfill incomplete, last error conversation_unavailable", priv)
	}
	if n := s.StoredCount(t, fakeslack.ChannelPrivate); n != 0 {
		t.Errorf("private channel stored %d items while its history failed", n)
	}
	if rep.State != core.ConnectorStateOK {
		t.Errorf("health state %q, want ok while only an unavailable backfill is incomplete", rep.State)
	}

	s.Fake.ClearConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Cycle(t)})
	priv, _ = s.IngestState(t, fakeslack.ChannelPrivate)
	if !priv.BackfillComplete {
		t.Errorf("private channel state = %+v after the error cleared; want backfill complete", priv)
	}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPrivate, wantStored(t, s, fakeslack.ChannelPrivate, 0))
}

func TestBackfill_UnavailableDMHealthAndRecovery(t *testing.T) {
	for _, handMarked := range []bool{false, true} {
		t.Run(fmt.Sprintf("hand-marked=%v", handMarked), func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.DMHistoryScenario()
			h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
				Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 2},
			}})
			s := h.Slack
			bad := fakeslack.DMNonBot
			s.Fake.SetConversationError(t, slackconn.MethodConversationsHistory, bad, fakeslack.ErrChannelNotFound)
			for range 8 {
				rep := s.Cycle(t)
				if rep.InstanceError != nil || rep.Aborted || len(rep.ConversationErrors) != 1 ||
					ingest.ClassOf(rep.ConversationErrors[bad]) != ingest.ClassConversationUnavailable {
					t.Fatalf("unavailable cycle: %+v", rep)
				}
				s.Clock.Advance(2 * time.Minute)
			}
			for _, c := range s.Conversations(t) {
				if !c.Included {
					continue
				}
				st, ok := s.IngestState(t, c.NativeID)
				if !ok || st.BackfillComplete != (c.NativeID != bad) {
					t.Fatalf("conversation %s: state %+v, recorded %v", c.NativeID, st, ok)
				}
			}
			if handMarked {
				res, err := h.Store.DB().ExecContext(t.Context(),
					`UPDATE conversation_ingest_state SET backfill_complete=1 WHERE conversation_ref=?`, s.InstanceName+":"+bad)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := res.RowsAffected(); err != nil || n != 1 {
					t.Fatalf("hand-mark: changed %d rows, error %v", n, err)
				}
			}
			for range 3 {
				rep := s.Cycle(t)
				st, ok := s.IngestState(t, bad)
				hl, recorded := s.Health(t)
				if rep.InstanceError != nil || rep.Aborted || len(rep.ConversationErrors) != 1 ||
					ingest.ClassOf(rep.ConversationErrors[bad]) != ingest.ClassConversationUnavailable ||
					!recorded || rep.State != core.ConnectorStateOK || hl.State != core.ConnectorStateOK || hl.ErrorDetail != "" {
					t.Errorf("unavailable steady cycle: report %+v, health %+v (recorded %v)", rep, hl, recorded)
				}
				if !ok || st.BackfillComplete != handMarked || st.Cursor != "" || st.FetchedCount != 0 ||
					st.LastErrorClass != string(ingest.ClassConversationUnavailable) || s.StoredCount(t, bad) != 0 {
					t.Fatalf("unavailable DM: state %+v (recorded %v), stored %d", st, ok, s.StoredCount(t, bad))
				}
				s.Clock.Advance(2 * time.Minute)
			}
			s.Fake.ClearConversationError(t, slackconn.MethodConversationsHistory, bad)
			var cursor string
			for i := range 3 {
				rep := s.Cycle(t)
				st, ok := s.IngestState(t, bad)
				hl, recorded := s.Health(t)
				if rep.InstanceError != nil || rep.Aborted || len(rep.ConversationErrors) != 0 ||
					rep.State != core.ConnectorStateOK || !recorded || hl.State != core.ConnectorStateOK || hl.ErrorDetail != "" {
					t.Fatalf("readable cycle: report %+v, health %+v (recorded %v)", rep, hl, recorded)
				}
				if !ok || !st.BackfillComplete || st.LastErrorClass != "" || st.Cursor == "" ||
					st.FetchedCount != fakeslack.DMHistoryMessageCount || s.StoredCount(t, bad) != fakeslack.DMHistoryMessageCount {
					t.Fatalf("readable DM: state %+v (recorded %v), stored %d", st, ok, s.StoredCount(t, bad))
				}
				if i > 0 && st.Cursor != cursor {
					t.Fatalf("steady cursor changed from %q to %q", cursor, st.Cursor)
				}
				cursor = st.Cursor
				s.Clock.Advance(2 * time.Minute)
			}
		})
	}
}

func TestBackfill_ThreadSlackNoLongerHasIsDropped(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	// The thread's root is gone by the time its replies are asked for:
	// Slack answers thread_not_found. The thread yields nothing and the
	// walk goes on; it is not a conversation error.
	s.Fake.SetConversationError(t, slackconn.MethodConversationsReplies, fakeslack.ChannelPrivate, fakeslack.ErrThreadNotFound)
	before := len(s.Fake.Requests())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Cycle(t)})

	parent := s.Fake.MustTS(t, fakeslack.MsgPrivateParent)
	if n := firstPageReplies(s.Fake.Requests()[before:])[fakeslack.ChannelPrivate][parent]; n != 1 {
		t.Errorf("thread %s asked for %d times; want once", parent, n)
	}
	priv, ok := s.IngestState(t, fakeslack.ChannelPrivate)
	if !ok || !priv.BackfillComplete || priv.LastErrorClass != "" {
		t.Errorf("private channel state = %+v (recorded %v); want backfill complete, no error", priv, ok)
	}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPrivate, wantStored(t, s, fakeslack.ChannelPrivate, 0, fakeslack.MsgPrivateReply))
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPublic, wantStored(t, s, fakeslack.ChannelPublic, 0))
}

func TestBackfill_HistoryFailoverKeepsDurablePosition(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	const method = fakeslack.MethodConversationsHistory
	for _, tc := range []struct {
		name     string
		fault    fakeslack.TokenFault
		want     ingest.ErrorClass
		peerHeld bool
	}{
		{name: "revoked"},
		{name: "subject", fault: fakeslack.TokenFault{Error: "access_denied"}},
		{name: "held", fault: fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited}},
		{name: "holds only", fault: fakeslack.TokenFault{Error: fakeslack.ErrRateLimited}, peerHeld: true, want: ingest.ClassRateLimited},
		{name: "mixed", fault: fakeslack.TokenFault{Error: "access_denied"}, peerHeld: true, want: ingest.ClassConversationUnavailable},
		{name: "HTTP 503", fault: fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: "internal_error"}, want: ingest.ClassSourceUnavailable},
		{name: "internal", fault: fakeslack.TokenFault{Error: "internal"}, want: ingest.ClassInternal},
		{name: "undecodable", want: ingest.ClassMalformedSource},
		{name: "network", want: ingest.ClassSourceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scenario := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			var hook hookTransport
			o := multiCycleOptions()
			o.NoRescan, o.Readers, o.Fake.Scenario = true, testkit.SlackChannelReaders(), &scenario
			o.Settings.BackfillBudget = slackconn.RateWindow
			o.Client = func(c *slackconn.ClientConfig) {
				if c.TokenKey == first {
					hook.install(c)
				}
			}
			s := loadSlack(t, o)
			var saved core.ConnectorIngestState
			var items map[string]coretype.Item
			var marks []ingest.ThreadMark
			var bounds [2]string
			calls, cut := 0, 0
			seconds := fmt.Sprint(int((3 * slackconn.RateWindow).Seconds()))
			hook.set(func(m string, form url.Values) *http.Response {
				if m != method || form.Get("channel") != fakeslack.ChannelPublic {
					return nil
				}
				calls++
				if calls != 2 {
					return nil
				}
				saved, _ = s.IngestState(t, fakeslack.ChannelPublic)
				items = storedIn(t, s, fakeslack.ChannelPublic)
				var err error
				marks, err = s.Instance().ThreadMarks(t.Context(), fakeslack.ChannelPublic, time.Unix(0, 0), s.Clock.Now())
				if err != nil {
					t.Fatal("read pre-failure thread marks")
				}
				bounds = [2]string{form.Get("oldest"), form.Get("latest")}
				cut = s.Fake.Total()
				switch tc.name {
				case "revoked":
					s.Fake.RevokeNamedToken(t, first)
				case "network", "undecodable":
					hook.next = faultTransport{method: method, fail: tc.name == "network"}
				default:
					fault := tc.fault
					fault.RetryAfter = &seconds
					s.Fake.SetTokenFault(t, first, method, fakeslack.ChannelPublic, fault)
				}
				if tc.peerHeld {
					s.Fake.TokenFaultNext(t, peer, method, fakeslack.ChannelPublic, 1,
						fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &seconds})
				}
				return nil
			})
			rep := s.Cycle(t)
			reqs := s.Fake.Requests()
			after, _ := s.IngestState(t, fakeslack.ChannelPublic)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep, reqs, saved, after, items, marks})
			if saved.Cursor == "" || len(items) == 0 || calls < 2 {
				t.Fatal("premise: failure must follow a durable history page")
			}
			initial := requestsOf(reqs[:cut], method, fakeslack.ChannelPublic)
			// Fixed vectors are covered by ReaderRank; neither expectation is
			// calculated with production ranking or inferred from the failure.
			if len(initial) != 1 || initial[0].TokenName != first || initial[0].Latest == bounds[1] {
				t.Fatal("premise: first-ranked Reader must advance the history bound before failure")
			}
			attempts := requestsOf(reqs[cut:], method, fakeslack.ChannelPublic)
			if tc.want == "" {
				if rep.InstanceError != nil || len(rep.ConversationErrors) != 0 || len(attempts) < 2 || attempts[0].TokenName != first || attempts[1].TokenName != peer {
					t.Fatalf("ordered failover missing: report %+v, attempts %+v", rep, attempts)
				}
				if attempts[0].Oldest != bounds[0] || attempts[0].Latest != bounds[1] || attempts[1].Oldest != bounds[0] || attempts[1].Latest != bounds[1] {
					t.Fatal("history failover reset its timestamp bounds")
				}
				for _, q := range reqs[cut:] {
					if q.Channel == fakeslack.ChannelPublic && (q.Method == method || tc.name != "held" && q.Method == fakeslack.MethodConversationsReplies) && q.Seq > attempts[0].Seq && q.TokenName != peer {
						t.Fatal("excluded/held Reader was reused during the cycle")
					}
				}
				if tc.name == "subject" {
					start := s.Fake.Total()
					if _, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPrivate, ""); err != nil {
						t.Fatal("subject refusal spread to another conversation")
					}
					wantFetchingReader(t, s, s.Fake.Requests()[start:], fakeslack.ChannelPrivate, first)
				}
			} else {
				if rep.InstanceError != nil || ingest.ErrorClass(after.LastErrorClass) != tc.want || after.Cursor != saved.Cursor || after.FetchedCount != saved.FetchedCount || !reflect.DeepEqual(storedIn(t, s, fakeslack.ChannelPublic), items) {
					t.Fatalf("failed page changed durable progress: before %+v, after %+v, report %+v", saved, after, rep)
				}
				gotMarks, err := s.Instance().ThreadMarks(t.Context(), fakeslack.ChannelPublic, time.Unix(0, 0), s.Clock.Now())
				if err != nil || !reflect.DeepEqual(gotMarks, marks) {
					t.Fatal("failed history changed thread marks")
				}
				if !tc.peerHeld {
					for _, q := range attempts {
						if q.TokenName != first {
							t.Fatal("terminal error tried a peer")
						}
					}
				}
				start, now := s.Fake.Total(), s.Clock.Now()
				result, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, saved.Cursor)
				testkit.RequireSlackNoSecrets(t, s, "history observations", []any{result, err})
				if ingest.ClassOf(err) != tc.want || !reflect.DeepEqual(result, ingest.FetchResult{}) {
					t.Fatal("failed Fetch returned progressed cursor, messages or marks")
				}
				if tc.peerHeld && (s.Fake.Total() != start || !s.Clock.Now().Equal(now)) {
					t.Fatal("exhausted held candidates waited or sent again")
				}
			}
			for _, q := range reqs {
				if q.Method == method && q.Cursor != "" {
					t.Fatal("history transferred a token paging cursor")
				}
			}
			// Heal faults without changing stored position; every pre-failure
			// item keeps its internal identity after completion and retry.
			hook.set(nil)
			hook.next = nil
			s.Fake.ClearTokenFault(t, first, method, fakeslack.ChannelPublic)
			// The healthy peer can finish without restoring the revoked token.
			if tc.name != "revoked" {
				s.Clock.Advance(3 * slackconn.RateWindow)
			}
			backfillAll(t, s, 60, nil)
			for _, ch := range allowlisted {
				wantFetchedEqualsStored(t, s, ch, wantStored(t, s, ch, 0))
			}
			completed := storedIn(t, s, fakeslack.ChannelPublic)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{completed})
			for id, item := range items {
				if !reflect.DeepEqual(completed[id], item) {
					t.Fatal("retry changed an existing item's identity or contents")
				}
			}
		})
	}
}

func TestBackfill_CappedLoadKeepsMembershipFresh(t *testing.T) {
	t.Parallel()
	historyTier, _ := slackconn.TierOf(slackconn.MethodConversationsHistory)
	replyTier, _ := slackconn.TierOf(slackconn.MethodConversationsReplies)
	replyPages := 2*replyTier.Cap() + 1
	sc := fakeslack.WithChannelReaders(fakeslack.RateScenario(2*historyTier.Cap()+1, replyPages))
	channels := append(append([]string{}, allowlisted...), fakeslack.RateChannels...)
	sort.Strings(channels)
	o := multiCycleOptions()
	o.Fake.Scenario = &sc
	o.Readers = testkit.SlackChannelReaders()
	o.Settings.BackfillBudget = slackconn.RateWindow
	o.Settings.PosterRefreshPeriod = 0 // include full directory work in every cycle
	h := testkit.Load(t, testkit.Options{Slack: &o})
	s := h.Slack
	vis, err := config.ReadVisibilityConfig(h.StateDir)
	if err != nil {
		t.Fatalf("ReadVisibilityConfig: %v", err)
	}
	for _, ch := range channels {
		for _, reader := range o.Readers {
			s.Fake.AddMember(t, ch, reader.UserID)
		}
	}
	// Establish real successful snapshots before measuring age. Gating only
	// message emission leaves all history to backfill under observation.
	s.Gate.Close()
	initial := s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{initial})
	if !initial.Gated || !reflect.DeepEqual(initial.MembershipRefreshed, channels) {
		t.Fatalf("initial snapshot setup: gated %v, refreshed %v", initial.Gated, initial.MembershipRefreshed)
	}
	s.Gate.Open()
	s.Fake.AdvancePhase(t)
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	normal := map[string]string{}
	for _, q := range s.Fake.Requests() {
		if q.Method == fakeslack.MethodConversationsMembers {
			normal[q.Channel] = q.TokenName
		}
	}
	if len(normal) != len(channels) || normal[fakeslack.ChannelPublic] != first || normal[fakeslack.ChannelPrivate] != first {
		t.Fatal("premise: complete membership choices must agree with the fixed channel rank expectations")
	}
	holdDuration := 4 * slackconn.RateWindow
	seconds, zero := fmt.Sprint(int(holdDuration.Seconds())), "0"
	s.Fake.TokenFaultNext(t, first, slackconn.MethodConversationsHistory, fakeslack.ChannelPublic, 1,
		fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &seconds})
	s.Fake.TokenFaultNext(t, first, slackconn.MethodConversationsReplies, fakeslack.ChannelPublic, 1,
		fakeslack.TokenFault{Status: http.StatusOK, Error: fakeslack.ErrRateLimited, RetryAfter: &zero})

	// Cycle budget arithmetic: T <= membership/poster/poll work + backfill
	// budget + one in-flight Fetch. One thread remains one whole Fetch.
	// Allow all reply pages' request work and a window per cap-sized batch,
	// plus one retry/hold; steady polling may include the same full rescan.
	fetchBound := time.Duration((replyPages+replyTier.Cap()-1)/replyTier.Cap())*slackconn.RateWindow +
		time.Duration(replyPages+2)*o.RequestClockStep + time.Second
	otherWorkBound := fetchBound + 2*slackconn.RateWindow
	cycleBound := otherWorkBound + o.Settings.BackfillBudget + fetchBound
	if max(config.DefaultConnectorCycleInterval, cycleBound) >= vis.MembershipMaxAge {
		t.Fatalf("workload exceeds freshness envelope: interval %v, cycle bound %v, max age %v",
			config.DefaultConnectorCycleInterval, cycleBound, vis.MembershipMaxAge)
	}
	lastStamp := map[string]time.Time{}
	refreshes := map[string][]time.Time{}
	for _, ch := range channels {
		lastStamp[ch] = snapshot(t, s, ch).LastSuccessfulAt
	}
	samples, maxAge := 0, time.Duration(0)
	storedDuringHold := false
	observe := func(now time.Time) {
		if s.Connector.ReaderClient(first).HoldUntil(slackconn.MethodConversationsHistory).After(now) && s.StoredCount(t, fakeslack.ChannelPublic) > 0 {
			storedDuringHold = true
		}
		for _, ch := range channels {
			snap := snapshot(t, s, ch)
			age := now.Sub(snap.LastSuccessfulAt)
			if !snap.Complete || !snap.LastAttemptOK || snap.LastSuccessfulAt.IsZero() || age < 0 || age >= vis.MembershipMaxAge {
				t.Fatalf("%s: snapshot %+v at %v, age %v; want fresh throughout backfill", ch, snap, now, age)
			}
			maxAge = max(maxAge, age)
			if snap.LastSuccessfulAt != lastStamp[ch] {
				refreshes[ch] = append(refreshes[ch], snap.LastSuccessfulAt)
				lastStamp[ch] = snap.LastSuccessfulAt
			}
		}
		samples++
	}
	s.Clock.ObserveAdvances(observe)
	defer s.Clock.ObserveAdvances(nil)
	observe(s.Clock.Now())

	deadline := time.Now().Add(testkit.ProbeBackstopTimeout)
	var measured []connector.CycleReport
	lastStart := initial.Started
	runCycle := func() []fakeslack.Request {
		// Match Runner.Run's start-to-start schedule, including overruns.
		if wait := lastStart.Add(config.DefaultConnectorCycleInterval).Sub(s.Clock.Now()); wait > 0 {
			s.Clock.Advance(wait)
		}
		before := len(s.Fake.Requests())
		rep := s.Cycle(t)
		testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})
		lastStart = rep.Started
		measured = append(measured, rep)
		observe(s.Clock.Now())
		if rep.InstanceError != nil || len(rep.ConversationErrors) != 0 || rep.Aborted {
			t.Fatalf("cycle failed: instance %v, conversations %v, aborted %v", rep.InstanceError, rep.ConversationErrors, rep.Aborted)
		}
		if !reflect.DeepEqual(rep.MembershipRefreshed, channels) || rep.PosterRefresh != connector.PosterRefreshFull {
			t.Fatalf("cycle omitted membership/full posters: refreshed %v, posters %q", rep.MembershipRefreshed, rep.PosterRefresh)
		}
		spent := s.Clock.Now().Sub(rep.Started)
		if spent > cycleBound || spent-rep.BackfillSpent > otherWorkBound || rep.BackfillSpent > o.Settings.BackfillBudget+fetchBound {
			t.Fatalf("cycle outside stated budget: total %v, backfill %v, bounds total %v, other %v, in-flight %v",
				spent, rep.BackfillSpent, cycleBound, otherWorkBound, fetchBound)
		}
		reqs := s.Fake.Requests()[before:]
		lastMembers := map[string]fakeslack.Request{}
		for _, q := range reqs {
			if q.Method == slackconn.MethodConversationsMembers {
				lastMembers[q.Channel] = q
			}
		}
		for _, ch := range channels {
			q, ok := lastMembers[ch]
			stamps := refreshes[ch]
			if !ok || len(stamps) != len(measured) || !stamps[len(stamps)-1].Equal(q.At) {
				t.Fatalf("%s: persisted refreshes %v do not match completed membership request at %v", ch, stamps, q.At)
			}
			for _, later := range reqs {
				switch later.Method {
				case slackconn.MethodUsersInfo, slackconn.MethodBotsInfo, slackconn.MethodConversationsHistory, slackconn.MethodConversationsReplies:
					if later.Seq <= q.Seq {
						t.Fatalf("%s: %s ran before all membership snapshots completed", ch, later.Method)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for capped backfill/rescan progress")
		}
		return reqs
	}
	for {
		runCycle()
		done := true
		for _, ch := range channels {
			st, ok := s.IngestState(t, ch)
			done = done && ok && st.BackfillComplete
		}
		if done {
			break
		}
	}
	backfillCycles := len(measured)
	if backfillCycles < 3 || samples <= backfillCycles || maxAge < slackconn.RateWindow {
		t.Fatalf("insufficient sustained/freshness pressure: cycles %d, observations %d, max age %v", backfillCycles, samples, maxAge)
	}
	// Compare exact scenario-derived sets before and after a real rescan.
	checkStored := func(deleted bool) {
		for _, ch := range channels {
			want := map[string]fakeslack.Message{}
			for _, m := range sc.Messages {
				if m.Channel != ch || m.Phase > 1 || namedSkipped[m.Key] || deleted && m.Key == fakeslack.RateRescanTarget {
					continue
				}
				want[extID(ch, s.Fake.MustTS(t, m.Key))] = m
			}
			wantFetchedEqualsStored(t, s, ch, want)
		}
	}
	checkStored(false)
	runCycle() // first steady pass completes the initial rescan
	s.Fake.DeleteMessage(t, fakeslack.RateRescanTarget)
	for {
		runCycle()
		if measured[len(measured)-1].PresenceDeleted > 0 {
			break
		}
	}
	s.DrainQueues(t)
	checkStored(true)
	deleted := 0
	for _, rep := range measured {
		deleted += rep.PresenceDeleted
	}
	if deleted != 1 || !measured[0].RateLimited {
		t.Fatalf("missing workload paths: presence deletes %d, first cycle rate-limited %v", deleted, measured[0].RateLimited)
	}

	reqs := s.Fake.Requests()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs, s.RequestCounts(t)})
	bySender := map[requestIdentity][]time.Time{}
	failures := map[string]int{}
	var heldAt time.Time
	for i, q := range reqs {
		if q.TokenName != first && q.TokenName != peer || q.TokenName == first && q.UserID != fakeslack.UserBot || q.TokenName == peer && q.UserID != fakeslack.UserDMBotPrivate {
			t.Fatalf("request attributed to %q/%q; want the configured Reader bot", q.TokenName, q.UserID)
		}
		id := requestIdentity{q.TokenName, q.Method}
		bySender[id] = append(bySender[id], q.At)
		if q.Status == http.StatusTooManyRequests || q.Error == fakeslack.ErrRateLimited {
			failures[q.Method]++
			if q.Method == slackconn.MethodConversationsHistory {
				heldAt = q.At
			}
			if i+1 >= len(reqs) || reqs[i+1].TokenName != peer || reqs[i+1].Method != q.Method || reqs[i+1].Status != http.StatusOK || reqs[i+1].Error != "" || reqs[i+1].Channel != q.Channel || reqs[i+1].TS != q.TS || reqs[i+1].Cursor != "" || reqs[i+1].Oldest != q.Oldest || reqs[i+1].Latest != q.Latest {
				t.Fatalf("%s: injected limit was not followed by a successful peer retry with the same bounds", q.Method)
			}
		}
	}
	peerDuringHold, otherMethodDuringHold, normalAfterHold := false, false, false
	for _, q := range reqs {
		if q.At.After(heldAt) && q.At.Before(heldAt.Add(holdDuration)) {
			if q.TokenName == first && q.Method == slackconn.MethodConversationsHistory {
				t.Fatal("held Reader sent another history request")
			}
			peerDuringHold = peerDuringHold || q.TokenName == peer && q.Method == slackconn.MethodConversationsHistory && q.Status == http.StatusOK
			otherMethodDuringHold = otherMethodDuringHold || q.TokenName == first && q.Method == slackconn.MethodConversationsReplies && q.Status == http.StatusOK && q.Error == ""
		}
		if !q.At.Before(heldAt.Add(holdDuration)) && (q.Method == slackconn.MethodConversationsHistory || q.Method == slackconn.MethodConversationsReplies) {
			normalAfterHold = true
			if q.TokenName != normal[q.Channel] {
				t.Fatal("ordinary cap wait changed the normal Reader choice")
			}
		}
	}
	if heldAt.IsZero() || !peerDuringHold || !otherMethodDuringHold || !storedDuringHold || !normalAfterHold {
		t.Fatal("missing live-hold ingest, peer traffic, independent-method traffic or resumed normal routing")
	}
	for id, times := range bySender {
		tier, ok := slackconn.TierOf(id.method)
		if !ok || testkit.MaxInRollingWindow(times, slackconn.RateWindow) > tier.Cap() {
			t.Errorf("%s/%s: maximum rolling count %d exceeds derived cap %d", id.reader, id.method, testkit.MaxInRollingWindow(times, slackconn.RateWindow), tier.Cap())
		}
	}
	for _, method := range []string{slackconn.MethodConversationsHistory, slackconn.MethodConversationsReplies} {
		tier, _ := slackconn.TierOf(method)
		// Count disjoint saturated windows anchored at actual requests.
		saturated, total := 0, 0
		for _, reader := range o.Readers {
			times := bySender[requestIdentity{reader.Key, method}]
			if len(times) == 0 {
				t.Fatalf("Reader %s sent no %s", reader.Key, method)
			}
			total += len(times)
			end := time.Time{}
			binding := 0
			for i, at := range times {
				if !at.Before(end) && i+tier.Cap() <= len(times) && times[i+tier.Cap()-1].Before(at.Add(slackconn.RateWindow)) {
					binding++
					end = at.Add(slackconn.RateWindow)
				}
			}
			if method == slackconn.MethodConversationsHistory && binding == 0 {
				t.Fatalf("Reader %s never reached its history cap", reader.Key)
			}
			saturated += binding
		}
		if failures[method] != 1 || saturated < 3 {
			t.Errorf("%s: want retry and binding cap across several windows; requests %d, 429s %d, saturated windows %d, cap %d",
				method, total, failures[method], saturated, tier.Cap())
		}
		t.Logf("%s: %d attempts, %d saturated sender windows at derived cap %d", method, total, saturated, tier.Cap())
	}
	// The long thread's first read stays contiguous across all reply pages
	// and crosses a cap wait; membership cannot run in the middle of Fetch.
	root := s.Fake.MustTS(t, fakeslack.RateLongThread)
	var thread []fakeslack.Request
	for _, q := range reqs {
		if q.Method == slackconn.MethodConversationsReplies && q.TS == root && q.Channel == fakeslack.RateChannels[0] {
			if len(thread) > 0 && q.Cursor == "" && thread[len(thread)-1].Status == 200 {
				break
			}
			thread = append(thread, q)
		}
	}
	if len(thread) < replyPages || thread[len(thread)-1].At.Sub(thread[0].At) < 2*slackconn.RateWindow {
		t.Fatalf("long new-reply Fetch did not span the intended cap windows: %d pages", len(thread))
	}
	if thread[len(thread)-1].Seq-thread[0].Seq+1 != len(thread) {
		t.Fatal("other requests interleaved with the long thread Fetch")
	}
	t.Logf("backfill cycles %d; time-boundary observations %d; maximum membership age %v; cycle bound %v < max age %v",
		backfillCycles, samples, maxAge, cycleBound, vis.MembershipMaxAge)
}
