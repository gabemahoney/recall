package slackconn_test

// Scope: the full-history backfill and the fetched count (SR-5.4
// backfill and skipped messages, SR-2.2, SR-1.3, SR-1.4; Epic 19 AC 1),
// in-process through the testkit Slack harness against the fake Slack
// Web API's default scenario, on the test clock:
//
//   - every allowlisted channel is backfilled across several history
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
//     it completes once the error clears;
//   - a thread Slack no longer has (thread_not_found on its replies) is
//     dropped: the backfill completes with no error and its replies are
//     neither stored nor counted.
//
// Expected sets derive from the fake's scenario (fakeslack constants),
// never pinned numbers.
//
// Not here: the per-cycle thread tracking, the emission rule and the
// horizon gap (history_threads_test.go); Epic 9's generic budget and
// cursor rules; bot attribution (posters_test.go); the trailing rescan
// (its own tests next to rescan.go; the tests here that count every
// request or every created item run with SlackOptions.NoRescan);
// store-level thread state and the thread-key index (internal/store).

import (
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// allowlisted are the default instance's channels.
var allowlisted = []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}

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

// extID is the external ID SR-1.3 names: channelID:ts.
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
	restarts := 0
	backfillAll(t, s, 60, func() {
		s.Restart(t)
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
	s.Fake.SetConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate, fakeslack.ErrChannelNotFound)
	rep := s.Cycle(t)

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
	if rep.State != string(core.ConnectorStateBackfilling) {
		t.Errorf("health state %q, want %q while one backfill is incomplete", rep.State, core.ConnectorStateBackfilling)
	}

	s.Fake.ClearConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate)
	s.Cycle(t)
	priv, _ = s.IngestState(t, fakeslack.ChannelPrivate)
	if !priv.BackfillComplete {
		t.Errorf("private channel state = %+v after the error cleared; want backfill complete", priv)
	}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPrivate, wantStored(t, s, fakeslack.ChannelPrivate, 0))
}

func TestBackfill_ThreadSlackNoLongerHasIsDropped(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	// The thread's root is gone by the time its replies are asked for:
	// Slack answers thread_not_found. The thread yields nothing and the
	// walk goes on; it is not a conversation error.
	s.Fake.SetConversationError(t, slackconn.MethodConversationsReplies, fakeslack.ChannelPrivate, fakeslack.ErrThreadNotFound)
	before := len(s.Fake.Requests())
	s.Cycle(t)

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
