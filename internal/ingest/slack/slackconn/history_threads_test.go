package slackconn_test

// Scope: thread tracking across cycles after the backfill (thread tracking,
// Slack thread keys, the emission rule), in-process through the testkit Slack
// harness against the fake
// Slack Web API's default scenario. Each test backfills in one cycle
// (no per-request clock step; only the client's own waits advance the
// clock), then moves the clock by the default cycle interval before every
// later cycle, so "within five minutes" reads as "after the next default
// cycle":
//
//   - replies arriving after the backfill (the fake's phase 1, and a
//     reply posted later still) to parents inside D, one older than
//     RecentWindow among them, are found by lexical search after the
//     next cycle, and fetched equals stored with only the untracked
//     reply missing;
//   - a thread is fetched only when its root's latest_reply moved past
//     the mark, from the mark on: an idle cycle sends no
//     conversations.replies request, a thread whose newest replies are
//     skipped is not fetched again, and nothing is re-delivered;
//   - each steady cycle's history read covers exactly the newest D (the
//     oldest bound is now minus D on the test clock), with D at its
//     default and shorter than the horizon, where a parent between D
//     and the horizon is not followed;
//   - a reply to a parent beyond the horizon is never fetched or found
//     over several cycles, while that thread's backfilled reply is
//     stored;
//   - a late root gets its own ts as thread key once its first reply
//     arrives, groups with the reply, and records no edit;
//   - emission rule, on the per-cycle path alone (no rescan): a source
//     edit of fetched messages, a top-level message inside D and a
//     reply, creates no edit and leaves the stored text unchanged over
//     several cycles, even when the thread is fetched again for a new
//     reply;
//   - overlapping Readers keep one stable fetching Reader for history
//     and replies across restarts, and threads whose latest_reply did
//     not move are not fetched again;
//   - a queued thread's replacement Reader owns its whole reply chain,
//     even when intervening author lookups choose a different Reader;
//   - after downtime longer than D, the next cycle reads back to the
//     high-water mark, so a top-level message posted during the
//     downtime and now older than D is still stored.
//
// Not here: the backfill and fetched count (history_backfill_test.go);
// the mark when a thread's fetch finds no reply up to its latest_reply
// (history_thread_marks_test.go); the trailing rescan (its own tests
// next to rescan.go; tests here that pin per-cycle request counts or
// "never re-delivered" run with SlackOptions.NoRescan) and the older-band fallback
// band re-read (band_test.go); store-level thread state
// (internal/store).

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// Messages these tests post, beyond the scenario, and the keys of the
// tokens their source edits write. Each text carries the conversation's
// token and its key's distinctive token (fakeslack.MessageToken), so the
// fixture stem is never a literal here.
const (
	postedInsideDReply       fakeslack.MessageKey = "public-thread-inside-d-old-posted-reply"
	postedBeyondHorizonReply fakeslack.MessageKey = "public-thread-beyond-horizon-posted-reply"
	editedRoot               fakeslack.MessageKey = "public-edited-root"
	editedReply              fakeslack.MessageKey = "public-edited-reply"
	postedDuringDowntime     fakeslack.MessageKey = "public-posted-during-downtime"
)

// postReply posts a reply with key's token to parent in ChannelPublic
// and returns its ts.
func postReply(t *testing.T, s *testkit.SlackHarness, key, parent fakeslack.MessageKey) string {
	t.Helper()
	return s.Fake.Post(t, fakeslack.Message{Key: key, Channel: fakeslack.ChannelPublic, Parent: parent,
		User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(key)})
}

// backfilled loads the default instance (with opts applied) and
// backfills it in one cycle.
func backfilled(t *testing.T, opts ...testkit.SlackInstanceOption) *testkit.SlackHarness {
	t.Helper()
	return backfilledWith(t, testkit.SlackOptions{Instance: opts})
}

// backfilledWith preserves the default public/private population through
// bot membership, applies o, and backfills it in one cycle.
func backfilledWith(t *testing.T, o testkit.SlackOptions) *testkit.SlackHarness {
	t.Helper()
	o.Cycles = 0
	s := loadSlack(t, o)
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	rep := s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})
	for _, ch := range allowlisted {
		if st, ok := s.IngestState(t, ch); !ok || !st.BackfillComplete {
			t.Fatalf("premise: %s backfill incomplete after one cycle: %+v", ch, st)
		}
	}
	return s
}

// nextCycle moves the clock by the default cycle interval, runs one
// cycle and returns its report and the requests it sent.
func nextCycle(t *testing.T, s *testkit.SlackHarness) (connector.CycleReport, []fakeslack.Request) {
	t.Helper()
	s.Clock.Advance(config.DefaultConnectorCycleInterval)
	n := len(s.Fake.Requests())
	rep := s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})
	if rep.InstanceError != nil {
		t.Fatalf("cycle failed: %v", rep.InstanceError)
	}
	return rep, s.Fake.Requests()[n:]
}

// threadFetches returns the first-page conversations.replies requests
// of reqs by "channel:root ts".
func threadFetches(reqs []fakeslack.Request) map[string]fakeslack.Request {
	out := map[string]fakeslack.Request{}
	for _, q := range reqs {
		if q.Method == fakeslack.MethodConversationsReplies && q.Cursor == "" {
			out[extID(q.Channel, q.TS)] = q
		}
	}
	return out
}

// lexicalIDs returns the external IDs of the items a lexical lookup for
// token matches.
func lexicalIDs(t *testing.T, s *testkit.SlackHarness, token string) []string {
	t.Helper()
	byID := map[int64]string{}
	for ext, it := range s.Items(t) {
		byID[it.ID] = ext
	}
	var out []string
	for _, env := range s.Lexical(t, token, 10) {
		for _, c := range env.Constituents {
			out = append(out, byID[c.ItemID])
		}
	}
	return out
}

// wantFoundOnce asserts a lexical lookup for key's token finds exactly
// key's message.
func wantFoundOnce(t *testing.T, s *testkit.SlackHarness, channel string, key fakeslack.MessageKey) {
	t.Helper()
	want := []string{extID(channel, s.Fake.MustTS(t, key))}
	if got := lexicalIDs(t, s, fakeslack.MessageToken(key)); !reflect.DeepEqual(got, want) {
		t.Errorf("lexical %s = %v, want %v", key, got, want)
	}
}

// threadKey returns an item's thread key metadata, "" for none.
func threadKey(t *testing.T, it coretype.Item) string {
	t.Helper()
	var meta map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &meta); err != nil {
		t.Fatalf("item %s metadata: %v", it.ExternalID, err)
	}
	k, _ := meta[coretype.MetaThreadKey].(string)
	return k
}

// item returns the stored item of key's message in channel.
func item(t *testing.T, s *testkit.SlackHarness, channel string, key fakeslack.MessageKey) coretype.Item {
	t.Helper()
	id := extID(channel, s.Fake.MustTS(t, key))
	it, ok := s.Items(t)[id]
	if !ok {
		t.Fatalf("%s (%s) is not stored", key, id)
	}
	return it
}

// insideD reports whether key's message is younger than D on the
// clock.
func insideD(t *testing.T, s *testkit.SlackHarness, key fakeslack.MessageKey) bool {
	t.Helper()
	return s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, key))) < s.Config.Slack.ThreadRereadWindow
}

// tsTime parses a fake ts (seconds.micros).
func tsTime(t *testing.T, ts string) time.Time {
	t.Helper()
	var sec, us int64
	if _, err := fmt.Sscanf(ts, "%d.%06d", &sec, &us); err != nil {
		t.Fatalf("ts %q: %v", ts, err)
	}
	return time.Unix(sec, us*1000).UTC()
}

// slackTS renders a time as a ts with six fractional digits.
func slackTS(at time.Time) string {
	us := at.UnixMicro()
	return fmt.Sprintf("%d.%06d", us/1_000_000, us%1_000_000)
}

func TestThreads_LaterRepliesFoundAfterTheNextCycle(t *testing.T) {
	t.Parallel()
	s := backfilled(t)
	nextCycle(t, s)
	s.Fake.AdvancePhase(t)
	nextCycle(t, s)

	if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgThreadInsideDOld))); age <= fakeslack.RecentWindow || age >= s.Config.Slack.ThreadRereadWindow {
		t.Fatalf("premise: the inside-D parent is %v old; want older than %v and inside D (%v)", age, fakeslack.RecentWindow, s.Config.Slack.ThreadRereadWindow)
	}
	for _, k := range []fakeslack.MessageKey{
		fakeslack.MsgThreadInsideDOldLateReply,
		fakeslack.MsgThreadBetweenLateReply,
		fakeslack.MsgThreadRecentLateReply,
		fakeslack.MsgLateRootFirstReply,
		fakeslack.MsgPhaseTopLevel,
	} {
		wantFoundOnce(t, s, fakeslack.ChannelPublic, k)
	}
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, fakeslack.MsgPrivateLate)

	// Fetched equals stored: everything revealed, but the reply to the
	// parent beyond the horizon.
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPublic,
		wantStored(t, s, fakeslack.ChannelPublic, 1, fakeslack.MsgThreadBeyondHorizonLateReply))
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPrivate, wantStored(t, s, fakeslack.ChannelPrivate, 1))

	// A reply posted later still, to the parent older than a week.
	postReply(t, s, postedInsideDReply, fakeslack.MsgThreadInsideDOld)
	nextCycle(t, s)
	wantFoundOnce(t, s, fakeslack.ChannelPublic, postedInsideDReply)
}

func TestThreads_RepliesFetchedOnlyWhenLatestReplyMoves(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	s := backfilledWith(t, testkit.SlackOptions{NoRescan: true})

	// Idle: no thread fetched (the thread whose newest replies are
	// skipped included), nothing re-delivered.
	for i := 0; i < 2; i++ {
		rep, reqs := nextCycle(t, s)
		if f := threadFetches(reqs); len(f) != 0 {
			t.Errorf("idle cycle %d fetched threads %v; want none", i+1, sortedKeys(f))
		}
		if len(rep.Messages) != 0 {
			t.Errorf("idle cycle %d message outcomes %v; want none", i+1, rep.Messages)
		}
	}

	// Phase 1: exactly the tracked threads with a new reply, each once,
	// from its mark (its newest backfilled reply, skipped ones counted)
	// or from the root when it had no reply.
	marks := map[fakeslack.MessageKey]string{}
	for _, m := range scenarioMessages(fakeslack.ChannelPublic, 0) {
		if ts := s.Fake.MustTS(t, m.Key); m.Parent != "" && ts > marks[m.Parent] {
			marks[m.Parent] = ts
		}
	}
	s.Fake.AdvancePhase(t)
	rep, reqs := nextCycle(t, s)
	got := threadFetches(reqs)
	want := map[string]fakeslack.MessageKey{}
	for k := range threadParents(fakeslack.ChannelPublic, 1) {
		if hasPhase1Reply(k) && insideD(t, s, k) {
			want[extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))] = k
		}
	}
	if !reflect.DeepEqual(sortedKeys(got), sortedKeys(want)) {
		t.Errorf("phase-1 cycle fetched threads %v; want %v", sortedKeys(got), sortedKeys(want))
	}
	if unstored := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgThreadUnstoredLatest)); got[unstored].Method != "" {
		t.Errorf("the thread whose newest replies are skipped was fetched again")
	}
	for id, k := range want {
		from := marks[k]
		if from == "" {
			from = s.Fake.MustTS(t, k)
		}
		if q := got[id]; q.Oldest != from {
			t.Errorf("thread %s fetched from %q; want from its mark %q", k, q.Oldest, from)
		}
		if n := firstPageReplies(reqs)[fakeslack.ChannelPublic][s.Fake.MustTS(t, k)]; n != 1 {
			t.Errorf("thread %s fetched %d times in one cycle", k, n)
		}
	}
	for outcome := range rep.Messages {
		if outcome != core.MessageCreated {
			t.Errorf("phase-1 cycle outcomes %v; want only created (nothing re-delivered)", rep.Messages)
		}
	}

	// The marks moved: idle again.
	rep, reqs = nextCycle(t, s)
	if f := threadFetches(reqs); len(f) != 0 || len(rep.Messages) != 0 {
		t.Errorf("cycle after phase 1 fetched threads %v, outcomes %v; want none", sortedKeys(f), rep.Messages)
	}
}

// hasPhase1Reply reports whether the default scenario reveals a reply
// to key at phase 1.
func hasPhase1Reply(key fakeslack.MessageKey) bool {
	for _, m := range fakeslack.DefaultScenario().Messages {
		if m.Parent == key && m.Phase == 1 {
			return true
		}
	}
	return false
}

func TestThreads_HistoryRereadCoversExactlyD(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts []testkit.SlackInstanceOption
		D    time.Duration
	}{
		{name: "default D", D: config.DefaultSlackThreadHorizon},
		{name: "D shorter than the horizon", opts: []testkit.SlackInstanceOption{testkit.SlackThreadRereadWindow(fakeslack.ShortRereadWindow)}, D: fakeslack.ShortRereadWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// NoRescan: this test isolates the per-cycle path; the
			// trailing rescan is covered by its own tests next to
			// rescan.go.
			s := backfilledWith(t, testkit.SlackOptions{Instance: tc.opts, NoRescan: true})
			if s.Config.Slack.ThreadRereadWindow != tc.D {
				t.Fatalf("premise: D = %v, want %v", s.Config.Slack.ThreadRereadWindow, tc.D)
			}
			s.Fake.AdvancePhase(t)
			_, reqs := nextCycle(t, s)
			now := s.Clock.Now()
			for _, ch := range allowlisted {
				hist := requestsOf(reqs, fakeslack.MethodConversationsHistory, ch)
				if len(hist) == 0 {
					t.Fatalf("%s: no history read this cycle", ch)
				}
				for _, q := range hist {
					if q.Oldest != slackTS(now.Add(-tc.D)) {
						t.Errorf("%s: history oldest %s; want now minus D, %s", ch, q.Oldest, slackTS(now.Add(-tc.D)))
					}
				}
				if latest := tsTime(t, hist[0].Latest); latest.Before(now) {
					t.Errorf("%s: first history page latest %s is before now %s", ch, hist[0].Latest, slackTS(now))
				}
			}

			// The parent between ShortRereadWindow and the horizon is
			// followed only while it is inside D.
			between := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgThreadBetween))
			_, fetched := threadFetches(reqs)[between]
			lexical := lexicalIDs(t, s, fakeslack.MessageToken(fakeslack.MsgThreadBetweenLateReply))
			if inside := insideD(t, s, fakeslack.MsgThreadBetween); fetched != inside || (len(lexical) == 1) != inside {
				t.Errorf("parent between %v and the horizon, D %v: thread fetched %v, late reply found %v; want both %v",
					fakeslack.ShortRereadWindow, tc.D, fetched, lexical, inside)
			}
			wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadInsideDOldLateReply)
		})
	}
}

func TestThreads_ReplyBeyondTheHorizonIsNeverTracked(t *testing.T) {
	t.Parallel()
	s := backfilled(t)
	root := s.Fake.MustTS(t, fakeslack.MsgThreadBeyondHorizon)
	wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadBeyondHorizonReply)

	s.Fake.AdvancePhase(t)
	_, reqs := nextCycle(t, s)
	posted := postReply(t, s, postedBeyondHorizonReply, fakeslack.MsgThreadBeyondHorizon)
	for i := 0; i < 3; i++ {
		_, more := nextCycle(t, s)
		reqs = append(reqs, more...)
	}
	for _, q := range reqs {
		if q.Method == fakeslack.MethodConversationsReplies && q.TS == root {
			t.Errorf("the thread beyond the horizon was fetched after backfill: %+v", q)
		}
	}
	items := s.Items(t)
	for _, ts := range []string{s.Fake.MustTS(t, fakeslack.MsgThreadBeyondHorizonLateReply), posted} {
		if _, ok := items[extID(fakeslack.ChannelPublic, ts)]; ok {
			t.Errorf("reply %s to the parent beyond the horizon was stored", ts)
		}
	}
	for _, k := range []fakeslack.MessageKey{fakeslack.MsgThreadBeyondHorizonLateReply, postedBeyondHorizonReply} {
		if got := lexicalIDs(t, s, fakeslack.MessageToken(k)); len(got) != 0 {
			t.Errorf("lexical %s found %v; want nothing", k, got)
		}
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadBeyondHorizonReply)
}

func TestThreads_LateRootKeyedWithoutAnEdit(t *testing.T) {
	t.Parallel()
	s := backfilled(t)
	before := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgLateRoot)
	if k := threadKey(t, before); k != "" {
		t.Fatalf("premise: the late root has thread key %q before its first reply", k)
	}

	s.Fake.AdvancePhase(t)
	rep, _ := nextCycle(t, s)
	root := s.Fake.MustTS(t, fakeslack.MsgLateRoot)
	after := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgLateRoot)
	reply := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgLateRootFirstReply)
	if threadKey(t, after) != root || threadKey(t, reply) != root {
		t.Errorf("thread keys: root %q, reply %q; want both the root's ts %q", threadKey(t, after), threadKey(t, reply), root)
	}
	if after.ID != before.ID || after.Text != before.Text {
		t.Errorf("late root item changed: ID %d -> %d, text %q -> %q", before.ID, after.ID, before.Text, after.Text)
	}
	if n := rep.Messages[core.MessageEdited]; n != 0 {
		t.Errorf("the cycle recorded %d edit(s); keying a late root is not an edit", n)
	}
}

// TestThreads_SourceEditOfAFetchedMessageIsNotSeen pins a property of
// the per-cycle path alone (the emission rule): it emits only
// messages recall has not fetched, so it never re-delivers a source
// edit. With the trailing rescan on, as in production, an edit inside
// rescan_window is picked up by the rescan; that is covered by the
// rescan's own tests next to rescan.go.
func TestThreads_SourceEditOfAFetchedMessageIsNotSeen(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	s := backfilledWith(t, testkit.SlackOptions{NoRescan: true})
	keys := []fakeslack.MessageKey{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentReply}
	stored := map[fakeslack.MessageKey]string{}
	for _, k := range keys {
		stored[k] = item(t, s, fakeslack.ChannelPublic, k).Text
	}
	s.Fake.EditText(t, fakeslack.MsgThreadRecent, fakeslack.TokenPublic+" "+fakeslack.MessageToken(editedRoot))
	s.Fake.EditText(t, fakeslack.MsgThreadRecentReply, fakeslack.TokenPublic+" "+fakeslack.MessageToken(editedReply))

	for i := 0; i < 3; i++ {
		if i == 1 {
			// A new reply moves the thread's latest_reply, so the thread
			// is fetched again; only the new reply is delivered.
			s.Fake.AdvancePhase(t)
		}
		rep, reqs := nextCycle(t, s)
		thread := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgThreadRecent))
		if _, fetched := threadFetches(reqs)[thread]; fetched != (i == 1) {
			t.Errorf("cycle %d: edited thread fetched %v, want %v", i+1, fetched, i == 1)
		}
		for outcome, n := range rep.Messages {
			if outcome != core.MessageCreated {
				t.Errorf("cycle %d: %d message(s) %s; an already-fetched message is never re-delivered", i+1, n, outcome)
			}
		}
	}
	for _, k := range keys {
		if got := item(t, s, fakeslack.ChannelPublic, k).Text; got != stored[k] {
			t.Errorf("%s stored text %q, want unchanged %q", k, got, stored[k])
		}
		wantFoundOnce(t, s, fakeslack.ChannelPublic, k)
	}
	for _, k := range []fakeslack.MessageKey{editedRoot, editedReply} {
		if got := lexicalIDs(t, s, fakeslack.MessageToken(k)); len(got) != 0 {
			t.Errorf("lexical for the edit %s found %v; the edit must not be seen", k, got)
		}
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadRecentLateReply)
}

func TestThreads_RestartDoesNotRefetchUnmovedThreads(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	scenario := fakeslack.BotScenario()
	s := backfilledWith(t, testkit.SlackOptions{
		NoRescan: true, Readers: testkit.SlackDMRosterReaders(),
		Fake: fakeslack.Options{Scenario: &scenario},
	})
	chosen := map[string]string{}
	for _, ch := range allowlisted {
		chosen[ch] = wantFetchingReader(t, s, s.Fake.Requests(), ch, "")
	}
	checkReaders := func(rep connector.CycleReport, reqs []fakeslack.Request) {
		t.Helper()
		if !reflect.DeepEqual(rep.Polled, rep.Conversations) {
			t.Errorf("polled %v; want each union conversation exactly once: %v", rep.Polled, rep.Conversations)
		}
		for _, ch := range allowlisted {
			wantFetchingReader(t, s, reqs, ch, chosen[ch])
		}
	}

	// Marks from the backfill survive a restart.
	s.Restart(t)
	rep, reqs := nextCycle(t, s)
	checkReaders(rep, reqs)
	if f := threadFetches(reqs); len(f) != 0 || len(rep.Messages) != 0 {
		t.Errorf("first cycle after restart fetched threads %v, outcomes %v; want none", sortedKeys(f), rep.Messages)
	}

	// Marks from a steady cycle survive a restart.
	s.Fake.AdvancePhase(t)
	rep, reqs = nextCycle(t, s)
	checkReaders(rep, reqs)
	if len(threadFetches(reqs)) == 0 {
		t.Fatalf("premise: the phase-1 cycle fetched no thread")
	}
	s.Restart(t)
	rep, reqs = nextCycle(t, s)
	checkReaders(rep, reqs)
	if f := threadFetches(reqs); len(f) != 0 || len(rep.Messages) != 0 {
		t.Errorf("cycle after the second restart fetched threads %v, outcomes %v; want none", sortedKeys(f), rep.Messages)
	}
}

func TestThreads_CatchUpAfterDowntimeLongerThanD(t *testing.T) {
	t.Parallel()
	s := backfilled(t, testkit.SlackThreadRereadWindow(fakeslack.ShortRereadWindow))
	D := s.Config.Slack.ThreadRereadWindow

	// Down for longer than D: a message posted a day in is older than D
	// at the next cycle, but newer than the high-water mark.
	s.Clock.Advance(24 * time.Hour)
	ts := s.Fake.Post(t, fakeslack.Message{Key: postedDuringDowntime, Channel: fakeslack.ChannelPublic,
		User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(postedDuringDowntime)})
	s.Clock.Advance(D)
	if insideD(t, s, postedDuringDowntime) {
		t.Fatalf("premise: the message posted during the downtime is inside D")
	}
	rep, _ := nextCycle(t, s)
	if n := rep.Messages[core.MessageCreated]; n != 1 {
		t.Errorf("catch-up cycle created %d items, want the one posted during the downtime (outcomes %v)", n, rep.Messages)
	}
	if _, ok := s.Items(t)[extID(fakeslack.ChannelPublic, ts)]; !ok {
		t.Errorf("the message posted during the downtime was not stored")
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, postedDuringDowntime)

	// Caught up: nothing is delivered again.
	if rep, _ = nextCycle(t, s); len(rep.Messages) != 0 {
		t.Errorf("cycle after catch-up message outcomes %v; want none", rep.Messages)
	}
}

// Independently pinned ranks: ChannelPrivate and UserUsernameOnly choose
// first, UserRealOnly chooses peer. A cold directory exposes both interleavings.
func TestThreads_QueuedReplyFailoverKeepsLookupIndependent(t *testing.T) {
	t.Parallel()
	const method = fakeslack.MethodConversationsReplies
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	const finalReply fakeslack.MessageKey = "private-thread-final-reply"
	shim := &answerShim{}
	scenario := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
	s := loadSlack(t, testkit.SlackOptions{NoRescan: true, Client: shim.client,
		Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &scenario, PageSize: 1}})
	backfillAll(t, s, 60, nil)
	mark := privateMark(t, s)
	keys := []fakeslack.MessageKey{privateNewReply, privateNewerReply, privateAheadReply, finalReply}
	var ids []string
	for i, key := range keys {
		author := fakeslack.UserRealOnly
		if i == 2 {
			author = fakeslack.UserUsernameOnly
		}
		s.Clock.Advance(time.Second)
		ids = append(ids, s.Fake.Post(t, fakeslack.Message{Key: key, Channel: fakeslack.ChannelPrivate,
			Parent: fakeslack.MsgPrivateParent, User: author,
			Text: fakeslack.TokenPrivate + " " + fakeslack.MessageToken(key)}))
	}
	// Persist a pending full-thread Fetch using a real terminal failure.
	s.Fake.SetTokenFault(t, first, method, fakeslack.ChannelPrivate,
		fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: "internal_error"})
	rep, _ := nextCycle(t, s)
	if ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPrivate]) != ingest.ClassSourceUnavailable {
		t.Fatal("premise: thread was not queued")
	}
	before, _ := s.IngestState(t, fakeslack.ChannelPrivate)
	s.Fake.ClearTokenFault(t, first, method, fakeslack.ChannelPrivate)
	s.Restart(t)
	if restarted, _ := s.IngestState(t, fakeslack.ChannelPrivate); restarted.Cursor != before.Cursor {
		t.Fatal("restart changed pending cursor")
	}
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("start direct cycle failed")
	}
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal("list Readers failed")
	}
	pagesSeen := 0
	revised := fakeslack.TokenPrivate + " " + fakeslack.MessageToken(editedReply)
	shim.arm(func(m string, form url.Values, ans map[string]any) {
		if m != method || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPrivate {
			return
		}
		pagesSeen++
		if pagesSeen != 2 {
			return
		}
		if more, _ := ans["has_more"].(bool); !more {
			t.Fatal("premise: no third page")
		}
		s.Fake.HideReply(t, keys[0])
		s.Fake.EditText(t, keys[1], revised)
		seconds := "3600"
		s.Fake.TokenFaultNext(t, first, method, fakeslack.ChannelPrivate, 1,
			fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &seconds})
		shim.arm(nil)
	})
	n := len(s.Fake.Requests())
	result, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPrivate, before.Cursor)
	reqs := s.Fake.Requests()[n:]
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{result, err, reqs})
	if err != nil {
		t.Fatalf("queued Fetch class %s", ingest.ClassOf(err))
	}
	pages := requestsOf(reqs, method, fakeslack.ChannelPrivate)
	if pagesSeen != 2 || len(pages) != 6 {
		t.Fatalf("reply pages %d, want two abandoned, one failure and three replacement pages", len(pages))
	}
	for i, q := range pages {
		wantReader := first
		if i >= 3 {
			wantReader = peer
		}
		if q.TokenName != wantReader || (q.Cursor == "") != (i == 0 || i == 3) || q.TS != s.Fake.MustTS(t, fakeslack.MsgPrivateParent) || q.Oldest != mark || q.Latest != pages[0].Latest {
			t.Fatalf("reply page %d changed Reader, cursor ownership or bounds", i)
		}
		wantError := ""
		if i == 2 {
			wantError = fakeslack.ErrRateLimited
		}
		if q.Error != wantError {
			t.Fatalf("reply page %d error %s, want %s", i, q.Error, wantError)
		}
	}
	// These fixture IDs rank on opposite Readers independently of the
	// private channel. Each lookup is followed by another reply page.
	for _, lookup := range []struct {
		user, reader  string
		after, before int
	}{
		{fakeslack.UserRealOnly, peer, 0, 1},
		{fakeslack.UserUsernameOnly, first, 4, 5},
	} {
		var got []fakeslack.Request
		for _, q := range reqs {
			if q.Method == fakeslack.MethodUsersInfo && q.User == lookup.user {
				got = append(got, q)
			}
		}
		if len(got) != 1 || got[0].TokenName != lookup.reader || got[0].Seq <= pages[lookup.after].Seq || got[0].Seq >= pages[lookup.before].Seq {
			t.Fatalf("lookup %s: requests %+v, want Reader %s between requests %d and %d", lookup.user, got, lookup.reader, pages[lookup.after].Seq, pages[lookup.before].Seq)
		}
	}
	root := s.Fake.MustTS(t, fakeslack.MsgPrivateParent)
	if len(result.Messages) != 3 || len(result.ThreadMarks) != 1 || result.Cursor == before.Cursor {
		t.Fatal("Fetch did not emit exactly the completed attempt and its mark")
	}
	for i, m := range result.Messages {
		wantText := revised
		if i > 0 {
			wantText = fakeslack.TokenPrivate + " " + fakeslack.MessageToken(keys[i+1])
		}
		wantAuthor := fakeslack.UserRealOnly
		if i == 1 {
			wantAuthor = fakeslack.UserUsernameOnly
		}
		if m.Kind != ingest.MessageNew || m.ConversationID != fakeslack.ChannelPrivate || m.ID != ids[i+1] || m.ThreadRootID != root || m.AuthorID != wantAuthor || m.Text != wantText {
			t.Fatalf("emitted reply %d carried abandoned or incorrect data", i)
		}
	}
	wantMark := ingest.ThreadMark{RootID: root, RootTime: tsTime(t, root), LatestReplyID: ids[3], LatestReplyTime: tsTime(t, ids[3])}
	if !reflect.DeepEqual(result.ThreadMarks, []ingest.ThreadMark{wantMark}) {
		t.Fatal("Fetch did not emit one valid mark from its completed attempt")
	}
	if got, _ := s.IngestState(t, fakeslack.ChannelPrivate); got.Cursor != before.Cursor || got.FetchedCount != before.FetchedCount || privateMark(t, s) != mark {
		t.Fatal("Fetch changed durable state before the runner stored it")
	}
	// StartCycle preserves the hold, so the runner resumes on the peer.
	rep, reqs = nextCycle(t, s)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	wantOneFetchFrom(t, s, "runner resumes queued thread", reqs, mark)
	for _, q := range requestsOf(reqs, method, fakeslack.ChannelPrivate) {
		if q.TokenName != peer {
			t.Fatal("new cycle erased the reply hold")
		}
	}
	if until := s.Connector.ReaderClient(first).HoldUntil(method); until.IsZero() || !s.Clock.Now().Before(until) {
		t.Fatal("reply hold expired without an explicit advance")
	}
	if !reflect.DeepEqual(rep.Messages, map[core.MessageOutcome]int{core.MessageCreated: 3}) || privateMark(t, s) != ids[3] || s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount+3 {
		t.Fatal("runner did not store the completed thread exactly once")
	}
	wantPrivateStored(t, s, keys[0], ids[0], false)
	if item(t, s, fakeslack.ChannelPrivate, keys[1]).Text != revised {
		t.Fatal("stored reply retained abandoned contents")
	}
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, keys[2])
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, keys[3])
}
