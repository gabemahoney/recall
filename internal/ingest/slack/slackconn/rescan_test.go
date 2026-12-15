package slackconn_test

// Scope: the trailing rescan end to end, in-process through the testkit Slack harness, core and
// the store, against the fake's rescan variant (fakeslack.RescanScenario)
// at the default rescan settings, on the test clock. Every test
// completes backfill, runs the first steady-state pass (which the
// first rescan follows), changes the source just after that rescan, then
// runs cycles one default cycle interval apart for the configured rescan
// period plus one cycle and drains the queues:
//
//   - an edit and a delete of a top-level message, of a thread reply,
//     and of an in-window reply under a parent older than the window are
//     each reflected: an edit's new token is findable and its old token
//     is not, a deleted item is absent from search and from the store;
//   - a parent deleted while it has replies (Slack's tombstone) is
//     deleted and its replies stay findable; a whole-thread delete
//     (thread_not_found) removes the thread's in-window items and leaves
//     the conversation with no error class;
//   - after every rescan delete, fetched equals stored for every
//     conversation and dropped by exactly the deletes seen;
//   - outside the window (between it and D), and inside it under a
//     parent beyond the thread horizon, an edit and a delete are never
//     reflected over several rescan periods, while an in-window edit in
//     the same conversation is;
//   - no churn: rescans over a source with no change, an `edited` marker
//     with the text kept and a mentioned poster renamed since ingest
//     included, queue no edit or delete work and change no text or hash;
//   - a message stored with a raw mention after a failed lookup, edited
//     at the source once the lookup succeeds, is stored with the name;
//   - a rate limit (Slack's `ratelimited` answer) part-way through a
//     rescan deletes no item still at the source, and the rescan
//     completes in a later cycle, reflecting a delete it had not reached;
//   - an included DM (kind dm, the fake's DM family) is rescanned too: an
//     in-window edit in it is reflected;
//   - sub-second ts, as Slack's always are (a test-local copy of the
//     rescan variant with microsecond offsets): a rescan whose range
//     starts on the second of a top-level message and of a reply a
//     fraction past it deletes nothing when the source is unchanged and
//     reflects their edits and deletes, while a message a quarter second
//     before that second is never touched; and when a history page ends
//     inside a second two posted messages share, the part second is not
//     reported (nothing deleted when the source is unchanged) and an
//     edit or delete of the message the next page reads is reflected;
//   - Slack's paging signals, on answers the fake does not give (rewritten
//     by answerShim): a history page that says there is more (has_more,
//     or a next_cursor with has_more false) but holds no message inside
//     its bounds deletes nothing, and the next whole rescan reflects a
//     pending delete; a replies page with has_more false but a
//     next_cursor is followed, so the thread is reported only once its
//     paging ends;
//   - two eligible Readers share one rescan pass; a Reader failure on a
//     reply continuation preserves progress and presence, with no peer
//     takeover, and reconstruction resumes the pending step.
//
// Every in-window case also runs with the rescan disabled
// (SlackOptions.NoRescan) and then shows nothing reflected, so it fails
// without the rescan. Bounds come from the configured rescan period and
// config.DefaultConnectorCycleInterval; fixtures sit days clear of the
// window's start and of the rescan's trailing minute, except in the
// sub-second tests, which place them on the range start or across a
// history page boundary on purpose.
//
// Not here: the per-cycle path never re-delivering an edit inside D
// (history_threads_test.go); core's render-on-change seam
// (internal/core); raw-hash semantics (core tests); the
// presence diff in isolation (internal/core); the rescan's requests in
// the per-method counts (accounting_test.go); the older-band fallback re-read
// (band_test.go).

import (
	"context"
	"errors"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// rescanModes are the two runs of every in-window case: the rescan as
// production runs it, and disabled, where nothing may be reflected.
var rescanModes = []struct {
	name     string
	noRescan bool
}{
	{"rescan", false},
	{"rescan disabled", true},
}

// rescanned loads the fake's rescan variant (o.Fake.Scenario unless o
// sets one), completes backfill and runs the first steady-state
// pass, which the first rescan follows: a source change made now is
// made just after a rescan. Reader membership preserves the two-channel
// population, including when the caller supplies a boundary variant.
func rescanned(t *testing.T, o testkit.SlackOptions) *testkit.Handle {
	t.Helper()
	if o.Fake.Scenario == nil {
		sc := fakeslack.RescanScenario()
		o.Fake.Scenario = &sc
	}
	sc := fakeslack.WithChannelReaders(*o.Fake.Scenario)
	o.Fake.Scenario = &sc
	o.Cycles = 0
	h := loadHandle(t, o)
	deadline := time.Now().Add(testkit.ProbeBackstopTimeout)
	for {
		rep := h.Slack.Cycle(t)
		if rep.InstanceError != nil || len(rep.ConversationErrors) != 0 {
			t.Fatalf("backfill setup failed: instance %v, conversations %v", rep.InstanceError, rep.ConversationErrors)
		}
		complete := true
		for _, ch := range allowlisted {
			st, ok := h.Slack.IngestState(t, ch)
			complete = complete && ok && st.BackfillComplete
		}
		if complete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for complete backfill before rescan")
		}
	}
	nextCycle(t, h.Slack)
	return h
}

// runFor runs cycles one default cycle interval apart for as long as
// span allows from now, drains the queues, and returns the cycles'
// reports.
func runFor(t *testing.T, s *testkit.SlackHarness, span time.Duration) []connector.CycleReport {
	t.Helper()
	var reps []connector.CycleReport
	end := s.Clock.Now().Add(span)
	for !s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(end) {
		rep, _ := nextCycle(t, s)
		reps = append(reps, rep)
		if s.Clock.Now().After(end) {
			t.Fatalf("cycle completed at %v, past the elapsed-time bound %v", s.Clock.Now(), end)
		}
	}
	s.DrainQueues(t)
	return reps
}

// rescanBound is how long a source change takes at most to be
// reflected: the configured rescan period plus one cycle.
func rescanBound(s *testkit.SlackHarness) time.Duration {
	return s.Config.Slack.RescanPeriod + config.DefaultConnectorCycleInterval
}

// editTo replaces key's source text in ChannelPublic by one carrying
// fakeslack.EditedToken instead of its own token, and returns it.
func editTo(t *testing.T, s *testkit.SlackHarness, key fakeslack.MessageKey, extra ...string) string {
	t.Helper()
	text := strings.Join(append([]string{fakeslack.TokenPublic, fakeslack.EditedToken(key)}, extra...), " ")
	s.Fake.EditText(t, key, text)
	return text
}

// wantEdited asserts the edit of key in channel to text is reflected:
// the stored text is text, its new token finds exactly it and its old
// token finds nothing. With reflected false it asserts the opposite:
// the old text is stored and found, the new token finds nothing.
func wantEdited(t *testing.T, s *testkit.SlackHarness, channel string, key fakeslack.MessageKey, text string, reflected bool) {
	t.Helper()
	it := item(t, s, channel, key)
	newIDs := lexicalIDs(t, s, fakeslack.EditedToken(key))
	oldIDs := lexicalIDs(t, s, fakeslack.MessageToken(key))
	if reflected {
		if it.Text != text || !slices.Equal(newIDs, []string{it.ExternalID}) || len(oldIDs) != 0 {
			t.Errorf("edit of %s not reflected: stored %q (want %q), new token finds %v, old token finds %v",
				key, it.Text, text, newIDs, oldIDs)
		}
		return
	}
	if it.Text == text || len(newIDs) != 0 || !slices.Equal(oldIDs, []string{it.ExternalID}) {
		t.Errorf("edit of %s reflected: stored %q, new token finds %v, old token finds %v; want the old text only",
			key, it.Text, newIDs, oldIDs)
	}
}

// wantDeleted asserts key's item in channel is absent from the store
// and from search; with reflected false, that it is still stored and
// found.
func wantDeleted(t *testing.T, s *testkit.SlackHarness, channel string, key fakeslack.MessageKey, reflected bool) {
	t.Helper()
	id := extID(channel, s.Fake.MustTS(t, key))
	_, stored := s.Items(t)[id]
	found := lexicalIDs(t, s, fakeslack.MessageToken(key))
	if reflected && (stored || len(found) != 0) {
		t.Errorf("delete of %s not reflected: stored %v, its token finds %v", key, stored, found)
	}
	if !reflected && (!stored || !slices.Equal(found, []string{id})) {
		t.Errorf("delete of %s reflected: stored %v, its token finds %v; want it still stored and found", key, stored, found)
	}
}

// fetchedCounts returns every allowlisted conversation's fetched count.
func fetchedCounts(t *testing.T, s *testkit.SlackHarness) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, ch := range allowlisted {
		st, ok := s.IngestState(t, ch)
		if !ok {
			t.Fatalf("%s has no ingest state", ch)
		}
		out[ch] = st.FetchedCount
	}
	return out
}

// wantFetchedDroppedBy asserts, for every allowlisted conversation,
// that fetched equals stored and dropped from before by exactly
// deleted[ch].
func wantFetchedDroppedBy(t *testing.T, s *testkit.SlackHarness, before map[string]int64, deleted map[string]int) {
	t.Helper()
	now := fetchedCounts(t, s)
	for _, ch := range allowlisted {
		stored := s.StoredCount(t, ch)
		if n := int64(len(storedIn(t, s, ch))); now[ch] != stored || stored != n {
			t.Errorf("%s: fetched %d, stored count %d, items %d; want all equal", ch, now[ch], stored, n)
		}
		if drop := before[ch] - now[ch]; drop != int64(deleted[ch]) {
			t.Errorf("%s: fetched dropped by %d (%d -> %d); want exactly the %d deletes seen", ch, drop, before[ch], now[ch], deleted[ch])
		}
	}
}

// presenceDeleted sums the presence deletes of reps.
func presenceDeleted(reps []connector.CycleReport) int {
	n := 0
	for _, r := range reps {
		n += r.PresenceDeleted
	}
	return n
}

func TestRescan_InWindowEditsAndDeletesReflectedWithinThePeriodPlusOneCycle(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		key  fakeslack.MessageKey
		edit bool // false: delete
	}{
		{"top-level edit", fakeslack.MsgRescanTop, true},
		{"top-level delete", fakeslack.MsgRescanTop, false},
		{"reply edit", fakeslack.MsgRescanThreadReply, true},
		{"reply delete", fakeslack.MsgRescanThreadReply, false},
		{"reply under a parent older than the window, edit", fakeslack.MsgRescanOldParentReply, true},
		{"reply under a parent older than the window, delete", fakeslack.MsgRescanOldParentReply, false},
	}
	for _, tc := range cases {
		for _, mode := range rescanModes {
			t.Run(tc.name+"/"+mode.name, func(t *testing.T) {
				t.Parallel()
				s := rescanned(t, testkit.SlackOptions{NoRescan: mode.noRescan}).Slack
				if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, tc.key))); age >= s.Config.Slack.RescanWindow {
					t.Fatalf("premise: %s is %v old, outside the window %v", tc.key, age, s.Config.Slack.RescanWindow)
				}
				if tc.key == fakeslack.MsgRescanOldParentReply {
					if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgRescanOldParent))); age <= s.Config.Slack.RescanWindow {
						t.Fatalf("premise: its parent is %v old, inside the window %v", age, s.Config.Slack.RescanWindow)
					}
				}
				before := fetchedCounts(t, s)
				var text string
				if tc.edit {
					text = editTo(t, s, tc.key)
				} else {
					s.Fake.DeleteMessage(t, tc.key)
				}
				reps := runFor(t, s, rescanBound(s))

				reflected := !mode.noRescan
				deleted := map[string]int{}
				if tc.edit {
					wantEdited(t, s, fakeslack.ChannelPublic, tc.key, text, reflected)
				} else {
					wantDeleted(t, s, fakeslack.ChannelPublic, tc.key, reflected)
					if reflected {
						deleted[fakeslack.ChannelPublic] = 1
					}
				}
				wantFetchedDroppedBy(t, s, before, deleted)
				if n := presenceDeleted(reps); n != deleted[fakeslack.ChannelPublic] {
					t.Errorf("presence deleted %d items; want %d", n, deleted[fakeslack.ChannelPublic])
				}
			})
		}
	}
}

func TestRescan_TombstonedParentAndWholeThreadDelete(t *testing.T) {
	t.Parallel()
	for _, mode := range rescanModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			s := rescanned(t, testkit.SlackOptions{NoRescan: mode.noRescan}).Slack
			before := fetchedCounts(t, s)
			// A parent deleted while it has replies: Slack keeps it as a
			// tombstone, skipped by the connector.
			s.Fake.DeleteMessage(t, fakeslack.MsgRescanThread)
			// A thread deleted whole: its replies answer thread_not_found.
			s.Fake.DeleteThread(t, fakeslack.MsgRescanGoneThread)
			reps := runFor(t, s, rescanBound(s))

			reflected := !mode.noRescan
			for _, k := range []fakeslack.MessageKey{fakeslack.MsgRescanThread, fakeslack.MsgRescanGoneThread, fakeslack.MsgRescanGoneThreadReply} {
				wantDeleted(t, s, fakeslack.ChannelPublic, k, reflected)
			}
			// The tombstone's replies stay, whatever the mode.
			for _, k := range []fakeslack.MessageKey{fakeslack.MsgRescanThreadReply, fakeslack.MsgRescanThreadSecondReply} {
				wantFoundOnce(t, s, fakeslack.ChannelPublic, k)
			}
			for i, rep := range reps {
				if err := rep.ConversationErrors[fakeslack.ChannelPublic]; err != nil {
					t.Errorf("cycle %d: %s error %v; a thread Slack no longer has is no conversation error", i+1, fakeslack.ChannelPublic, err)
				}
			}
			if st, _ := s.IngestState(t, fakeslack.ChannelPublic); st.LastErrorClass != "" {
				t.Errorf("%s last error class %q; want none", fakeslack.ChannelPublic, st.LastErrorClass)
			}
			deleted := map[string]int{}
			if reflected {
				deleted[fakeslack.ChannelPublic] = 3
			}
			wantFetchedDroppedBy(t, s, before, deleted)
			if n := presenceDeleted(reps); n != deleted[fakeslack.ChannelPublic] {
				t.Errorf("presence deleted %d items; want %d", n, deleted[fakeslack.ChannelPublic])
			}
		})
	}
}

func TestRescan_OutsideTheWindowNeverReflected(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name         string
		edit, delete fakeslack.MessageKey
		// beyondHorizon: replies inside the window under a parent beyond
		// the horizon, rather than messages between the window and D.
		beyondHorizon bool
	}{
		{name: "edit a message, delete a reply", edit: fakeslack.MsgRescanOutside, delete: fakeslack.MsgRescanOutsideReply},
		{name: "edit a reply, delete a message", edit: fakeslack.MsgRescanOutsideReply, delete: fakeslack.MsgRescanOutside},
		{name: "replies in the window under a parent beyond the horizon", edit: fakeslack.MsgRescanBeyondHorizonReply,
			delete: fakeslack.MsgRescanBeyondHorizonSecondReply, beyondHorizon: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := rescanned(t, testkit.SlackOptions{}).Slack
			cfg := s.Config.Slack
			for _, k := range []fakeslack.MessageKey{tc.edit, tc.delete} {
				age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, k)))
				if tc.beyondHorizon {
					parent := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgThreadBeyondHorizon)))
					if age >= cfg.RescanWindow || parent <= cfg.ThreadHorizon {
						t.Fatalf("premise: %s is %v old under a parent %v old; want inside the window %v, the parent beyond the horizon %v",
							k, age, parent, cfg.RescanWindow, cfg.ThreadHorizon)
					}
				} else if age <= cfg.RescanWindow || age >= cfg.ThreadRereadWindow {
					t.Fatalf("premise: %s is %v old; want between the window %v and D %v", k, age, cfg.RescanWindow, cfg.ThreadRereadWindow)
				}
			}
			before := fetchedCounts(t, s)
			text := editTo(t, s, tc.edit)
			s.Fake.DeleteMessage(t, tc.delete)
			// An in-window edit in the same conversation shows the rescans
			// ran.
			inside := editTo(t, s, fakeslack.MsgRescanTop)
			const periods = 3
			runFor(t, s, periods*s.Config.Slack.RescanPeriod+config.DefaultConnectorCycleInterval)

			wantEdited(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanTop, inside, true)
			wantEdited(t, s, fakeslack.ChannelPublic, tc.edit, text, false)
			wantDeleted(t, s, fakeslack.ChannelPublic, tc.delete, false)
			wantFetchedDroppedBy(t, s, before, nil)
		})
	}
}

func TestRescan_NoChurnWithoutSourceChange(t *testing.T) {
	t.Parallel()
	h := rescanned(t, testkit.SlackOptions{})
	s := h.Slack
	ctx := context.Background()
	type stored struct{ text, hash string }
	snapshot := func() map[string]stored {
		out := map[string]stored{}
		for id := range s.Items(t) {
			ci, err := h.Store.LookupConnectorItem(ctx, s.InstanceName, id)
			if err != nil {
				t.Fatalf("LookupConnectorItem(%s): %v", id, err)
			}
			out[id] = stored{ci.Text, ci.RawTextHash}
		}
		return out
	}
	pending := func() map[coretype.PendingKind]store.PendingCounts {
		out := map[coretype.PendingKind]store.PendingCounts{}
		for _, k := range []coretype.PendingKind{coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
			c, err := h.Store.CountPending(ctx, k)
			if err != nil {
				t.Fatalf("CountPending(%s): %v", k, err)
			}
			out[k] = c
		}
		return out
	}
	if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgMentionKnown))); age >= s.Config.Slack.RescanWindow {
		t.Fatalf("premise: the message mentioning %s is %v old, outside the window", fakeslack.UserDisplay, age)
	}
	items, queued := snapshot(), pending()

	// Source changes that change no raw text: an `edited` marker on a
	// message and on a reply, and a rename of a mentioned poster, picked
	// up by the next full poster refresh.
	s.Fake.MarkEdited(t, fakeslack.MsgRescanTop)
	s.Fake.MarkEdited(t, fakeslack.MsgRescanThreadReply)
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	reps := runFor(t, s, s.Settings.PosterRefreshPeriod+rescanBound(s))

	if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
		t.Fatalf("premise: %s current name %q, want the rename %q picked up", fakeslack.UserDisplay, p.CurrentName, fakeslack.RenamedDisplayName)
	}
	redelivered := 0
	for i, rep := range reps {
		redelivered += rep.Messages[core.MessageUnchanged]
		for _, o := range []core.MessageOutcome{core.MessageCreated, core.MessageEdited, core.MessageDeleted} {
			if n := rep.Messages[o]; n != 0 {
				t.Errorf("cycle %d: %d message(s) %s; want none", i+1, n, o)
			}
		}
		if rep.PresenceDeleted != 0 {
			t.Errorf("cycle %d: presence deleted %d items; want none", i+1, rep.PresenceDeleted)
		}
	}
	if redelivered == 0 {
		t.Fatalf("premise: no rescan re-delivered a message (no unchanged outcome)")
	}
	if got := pending(); !maps.Equal(got, queued) {
		t.Errorf("edit and delete work %+v; want unchanged %+v", got, queued)
	}
	after := snapshot()
	if len(after) != len(items) {
		t.Errorf("%d items after the rescans; want %d", len(after), len(items))
	}
	for id, was := range items {
		if now := after[id]; now != was {
			t.Errorf("%s: text %q hash %q; want unchanged %q, %q", id, now.text, now.hash, was.text, was.hash)
		}
	}
}

func TestRescan_MentionReRenderedOnALaterSourceEdit(t *testing.T) {
	t.Parallel()
	mention := fakeslack.Mention(fakeslack.UserMentionFailing)
	for _, mode := range rescanModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			s := rescanned(t, testkit.SlackOptions{NoRescan: mode.noRescan}).Slack
			if it := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanMention); it.Text != s.Fake.Text(t, fakeslack.MsgRescanMention) || !strings.Contains(it.Text, mention) {
				t.Fatalf("premise: stored text %q; want the raw text with the raw mention %s after the failed lookup", it.Text, mention)
			}
			// The lookup succeeds from now on, and the message is edited.
			s.Fake.ClearUserLookupError(t, fakeslack.UserMentionFailing)
			raw := editTo(t, s, fakeslack.MsgRescanMention, mention)
			runFor(t, s, rescanBound(s))

			it := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanMention)
			rendered := strings.Replace(raw, mention, "@"+fakeslack.MentionFailingDisplayName, 1)
			if mode.noRescan {
				if it.Text == rendered || !strings.Contains(it.Text, fakeslack.MessageToken(fakeslack.MsgRescanMention)) {
					t.Errorf("stored text %q; want the old text with the raw mention", it.Text)
				}
				return
			}
			if it.Text != rendered {
				t.Errorf("stored text %q; want the edit rendered with the name, %q", it.Text, rendered)
			}
			if got := lexicalIDs(t, s, fakeslack.EditedToken(fakeslack.MsgRescanMention)); !slices.Equal(got, []string{it.ExternalID}) {
				t.Errorf("lexical of the edit's token = %v; want [%s]", got, it.ExternalID)
			}
		})
	}
}

func TestRescan_RateLimitPartWayDeletesNothingPresentAndCompletesLater(t *testing.T) {
	t.Parallel()
	s := rescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders()}).Slack
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
	before := fetchedCounts(t, s)
	presentBefore := storedIn(t, s, fakeslack.ChannelPublic)
	// A pending delete only the rescan's thread step sees: a reply that
	// is not the thread's newest, so its root's latest_reply stays.
	gone := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgRescanThreadReply))
	s.Fake.DeleteMessage(t, fakeslack.MsgRescanThreadReply)

	// Every cycle up to the one the rescan is due in, then that one with
	// Slack's rate-limit answer on every conversations.replies call of
	// the channel: the rescan reads the history, then stops at its first
	// thread.
	var reps []connector.CycleReport
	period := s.Config.Slack.RescanPeriod
	for elapsed := time.Duration(0); elapsed+config.DefaultConnectorCycleInterval < period; elapsed += config.DefaultConnectorCycleInterval {
		rep, _ := nextCycle(t, s)
		reps = append(reps, rep)
	}
	s.Fake.SetTokenFault(t, chosen, slackconn.MethodConversationsReplies, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited})
	s.Clock.Advance(config.DefaultConnectorCycleInterval)
	n := len(s.Fake.Requests())
	limited := s.Cycle(t)
	reqs := s.Fake.Requests()[n:]
	s.Fake.ClearTokenFault(t, chosen, slackconn.MethodConversationsReplies, fakeslack.ChannelPublic)
	s.DrainQueues(t)
	assertHistoryNoSecrets(t, s, limited, s.RequestCounts(t))
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)

	var ie *ingest.Error
	if err := limited.ConversationErrors[fakeslack.ChannelPublic]; !errors.As(err, &ie) || ie.Class != ingest.ClassRateLimited {
		t.Fatalf("premise: the limited cycle's %s error %v; want rate_limited", fakeslack.ChannelPublic, err)
	}
	if hist := requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic); len(hist) < 2 {
		t.Fatalf("premise: the limited cycle read %d history pages of %s; want the steady pass's and the rescan's", len(hist), fakeslack.ChannelPublic)
	}
	for _, r := range append(reps, limited) {
		if r.PresenceDeleted != 0 {
			t.Errorf("a cycle up to the limited one deleted %d items; want none", r.PresenceDeleted)
		}
	}
	// Nothing still at the source was deleted, and the pending delete is
	// not reflected yet.
	now := storedIn(t, s, fakeslack.ChannelPublic)
	if got, want := sortedKeys(now), sortedKeys(presentBefore); !slices.Equal(got, want) {
		t.Errorf("stored after the limited cycle\n%v\nwant unchanged\n%v", got, want)
	}

	// The next cycle completes the rescan, though no new one is due yet.
	done, reqs := nextCycle(t, s)
	s.DrainQueues(t)
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	if len(threadFetches(reqs)) == 0 {
		t.Errorf("the cycle after the limited one fetched no thread; want the rescan's remaining threads")
	}
	if done.PresenceDeleted != 1 {
		t.Errorf("the completing cycle deleted %d items; want the pending delete only", done.PresenceDeleted)
	}
	wantDeleted(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanThreadReply, true)
	delete(presentBefore, gone)
	if got, want := sortedKeys(storedIn(t, s, fakeslack.ChannelPublic)), sortedKeys(presentBefore); !slices.Equal(got, want) {
		t.Errorf("stored after the rescan completed\n%v\nwant\n%v", got, want)
	}
	wantFetchedDroppedBy(t, s, before, map[string]int{fakeslack.ChannelPublic: 1})
}

func TestRescan_IncludedDMEditReflected(t *testing.T) {
	t.Parallel()
	const dm, key = fakeslack.DMBotPublic, fakeslack.MsgDMBotPublic
	for _, mode := range rescanModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{
				Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), NoRescan: mode.noRescan,
			})
			// Reader listings discover the DM directly. Complete its backfill
			// before the first steady-state pass and rescan.
			deadline := time.Now().Add(testkit.ProbeBackstopTimeout)
			for {
				if st, ok := s.IngestState(t, dm); ok && st.BackfillComplete {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("timed out waiting for %s backfill", dm)
				}
				nextCycle(t, s)
			}
			nextCycle(t, s)
			if rec, ok := convRecords(s.Conversations(t))[dm]; !ok || rec.Kind != ingest.ConversationDM || !rec.Included {
				t.Fatalf("premise: %s record %+v (recorded %v); want an included dm", dm, rec, ok)
			}
			if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, key))); age >= s.Config.Slack.RescanWindow {
				t.Fatalf("premise: the DM's message is %v old, outside the window", age)
			}

			text := testkit.SlackDMToken(dm) + " " + fakeslack.EditedToken(key)
			s.Fake.EditText(t, key, text)
			runFor(t, s, rescanBound(s))

			wantEdited(t, s, dm, key, text, !mode.noRescan)
		})
	}
}

func TestRescan_ReaderFailureDuringPagingPreservesProgressAndPresence(t *testing.T) {
	t.Parallel()
	checkReaderFailureDuringReplyPaging(t, false)
}

// Both path families read a whole thread in one Fetch. Interrupt the second
// page, then reconstruct the connector and check the durable boundary.
func checkReaderFailureDuringReplyPaging(t *testing.T, band bool) {
	t.Helper()
	shim := &answerShim{}
	o := testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Client: shim.client, Fake: fakeslack.Options{PageSize: 1}}
	var s *testkit.SlackHarness
	parent := fakeslack.MsgRescanThread
	if band {
		s, parent = bandRescanned(t, o), fakeslack.MsgThreadBetween
	} else {
		s = rescanned(t, o).Slack
	}
	root := s.Fake.MustTS(t, parent)
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
	postReply(t, s, rescanExtraReply, parent)
	if band {
		s.Clock.Advance(time.Minute)
		postLateReply(t, s)
	} else {
		// Store a third reply so the rescan still needs two pages after
		// deleting an older reply. The per-cycle mark already covers both.
		nextCycle(t, s)
		s.Fake.DeleteMessage(t, fakeslack.MsgRescanThreadReply)
	}
	stored := storedIn(t, s, fakeslack.ChannelPublic)
	fetched := fetchedCounts(t, s)
	readMarks := func() []ingest.ThreadMark {
		at := tsTime(t, root)
		marks, err := s.Instance().ThreadMarks(t.Context(), fakeslack.ChannelPublic, at, at)
		if err != nil {
			t.Fatal("read thread marks")
		}
		return marks
	}
	var before core.ConnectorIngestState
	var marksBefore []ingest.ThreadMark
	var fired atomic.Bool
	var failedOldest, failedLatest string
	shim.arm(func(method string, form url.Values, ans map[string]any) {
		if method != fakeslack.MethodConversationsReplies || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPublic ||
			form.Get(fakeslack.ParamTS) != root || form.Get(fakeslack.ParamCursor) != "" {
			return
		}
		latest := form.Get(fakeslack.ParamLatest)
		if tsTime(t, latest).After(s.Clock.Now()) != band || !fired.CompareAndSwap(false, true) {
			return
		}
		if more, _ := ans["has_more"].(bool); !more {
			t.Fatal("premise: target thread has no continuation page")
		}
		before, _ = s.IngestState(t, fakeslack.ChannelPublic)
		marksBefore = readMarks()
		if len(marksBefore) != 1 {
			t.Fatal("premise: target thread has no unique backfilled mark")
		}
		failedOldest, failedLatest = form.Get(fakeslack.ParamOldest), latest
		s.Fake.SetTokenFault(t, chosen, method, fakeslack.ChannelPublic,
			fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: s.ReaderTokens[chosen].Reveal()})
		shim.arm(nil)
	})
	var rep connector.CycleReport
	var reqs []fakeslack.Request
	for deadline := s.Clock.Now().Add(rescanBound(s)); !fired.Load(); {
		if s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(deadline) {
			t.Fatal("target reply step did not run within the rescan period plus one cycle")
		}
		rep, reqs = nextCycle(t, s)
	}
	health, _ := s.Health(t)
	assertHistoryNoSecrets(t, s, rep, health, reqs, s.RequestCounts(t))
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	if rep.InstanceError != nil || ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPublic]) != ingest.ClassConversationUnavailable {
		t.Fatal("Reader failure did not stop the conversation while retaining the healthy peer")
	}
	var pages []fakeslack.Request
	for _, q := range requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic) {
		if q.TS == root && q.Oldest == failedOldest && q.Latest == failedLatest {
			pages = append(pages, q)
		}
	}
	if len(pages) != 2 || pages[0].Cursor != "" || pages[0].Error != "" || pages[1].Cursor == "" || pages[1].Error != fakeslack.ErrMissingScope || pages[1].Seq != pages[0].Seq+1 {
		t.Fatalf("reply pages %+v; want successful first page then failed continuation without yielding or failover", pages)
	}
	after, ok := s.IngestState(t, fakeslack.ChannelPublic)
	if !ok || before.Cursor == "" || after.Cursor != before.Cursor || after.FetchedCount != before.FetchedCount || !slices.Equal(readMarks(), marksBefore) {
		t.Fatal("failed reply Fetch advanced the durable cursor, count or thread mark")
	}
	if rep.PresenceDeleted != 0 || !slices.Equal(sortedKeys(storedIn(t, s, fakeslack.ChannelPublic)), sortedKeys(stored)) {
		t.Fatal("incomplete reply pages changed the stored population or reported a delete")
	}
	wantFetchedDroppedBy(t, s, fetched, nil)
	if len(rep.Credentials) != len(s.Config.Slack.Readers) {
		t.Fatal("failure report omitted a configured Reader")
	}
	for i, credential := range rep.Credentials {
		if credential.Credential != s.Config.Slack.Readers[i] {
			t.Fatal("failure report changed the configured Reader identities or order")
		}
		if credential.Credential == chosen {
			if credential.State != ingest.CredentialStateMissingScope || credential.NeededScope != "unrecognized" {
				t.Fatal("chosen Reader did not report missing_scope with redacted metadata")
			}
		} else if credential.State != ingest.CredentialStateOK {
			t.Fatal("peer Reader did not remain healthy")
		}
	}

	s.Fake.ClearTokenFault(t, chosen, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic)
	if band {
		s.Restart(t)
	} else {
		s.Rebuild(t)
	}
	recovered, reqs := nextCycle(t, s)
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	if len(recovered.ConversationErrors) != 0 {
		t.Fatal("reconstructed connector did not complete the interrupted step")
	}
	// Both retries begin at the original lower bound, not the first page's
	// partial progress. Rescan's upper bound is fixed across reconstruction.
	pages = nil
	for _, q := range requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic) {
		if q.TS == root && q.Oldest == failedOldest && (band || q.Latest == failedLatest) {
			pages = append(pages, q)
		}
	}
	if len(pages) != 2 || pages[0].Cursor != "" || pages[1].Cursor == "" || pages[0].Error != "" || pages[1].Error != "" || pages[1].Seq != pages[0].Seq+1 {
		t.Fatalf("recovered reply pages %+v; want the whole contiguous thread from the unchanged lower bound", pages)
	}
	s.DrainQueues(t)
	deleted := map[string]int{}
	if band {
		fetched[fakeslack.ChannelPublic] += 2
		// The nearby late replies share a search envelope, but remain two
		// distinct stored items under their original external IDs.
		want := []string{extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, rescanExtraReply)), extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, bandLateReply))}
		for _, key := range []fakeslack.MessageKey{rescanExtraReply, bandLateReply} {
			if it := item(t, s, fakeslack.ChannelPublic, key); it.Text != s.Fake.Text(t, key) || threadKey(t, it) != root {
				t.Errorf("%s: recovered reply text or thread identity changed", key)
			}
			if got := lexicalIDs(t, s, fakeslack.MessageToken(key)); !slices.Equal(got, want) {
				t.Errorf("%s: recovered envelope IDs %v, want %v", key, got, want)
			}
		}
		marks := readMarks()
		if len(marks) != 1 || marks[0].LatestReplyID != s.Fake.MustTS(t, bandLateReply) {
			t.Fatal("completed band thread did not advance its mark to the last reply")
		}
	} else {
		deleted[fakeslack.ChannelPublic] = 1
		wantDeleted(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanThreadReply, true)
		wantFoundOnce(t, s, fakeslack.ChannelPublic, rescanExtraReply)
	}
	if recovered.PresenceDeleted != deleted[fakeslack.ChannelPublic] {
		t.Fatal("completed step reported a delete outside the fully read presence range")
	}
	wantFetchedDroppedBy(t, s, fetched, deleted)
	wantReaderFigures(t, s, nil)
}

// subSecondLead is how far the sub-second variant's boundary messages
// sit after the start of the rescan window measured at the fake's
// anchor: later than the first rescan's start (rescanned), so the
// rescan the test runs at the anchor plus subSecondLead, at least a
// rescan period after the first, has its range start on their second.
const subSecondLead = time.Hour

// Fractions of a second of the sub-second variant (Slack's ts always
// carries microseconds): subSecondAfter and subSecondAfterReply put a
// message just inside the range start's second, subSecondBefore one
// just inside the second before it, and subSecondRest is added to
// every other rescan-family message so history pages end on sub-second
// ts.
const (
	subSecondAfter      = 250 * time.Millisecond
	subSecondAfterReply = 500*time.Millisecond + 7*time.Microsecond
	subSecondBefore     = -250 * time.Millisecond
	subSecondRest       = 123456 * time.Microsecond
)

// subSecondScenario returns the fake's rescan variant with sub-second ts
// (offsets from the anchor, window = the rescan window):
//
//   - MsgRescanOutside, top level, at -window + subSecondLead +
//     subSecondAfter: just after the range start of the rescan at the
//     anchor + subSecondLead;
//   - MsgRescanOutsideReply, a reply under MsgRescanOldParent (older
//     than the window), at -window + subSecondLead + subSecondAfterReply,
//     in the same second;
//   - MsgRescanTop, top level, at -window + subSecondLead +
//     subSecondBefore: a quarter second before that range start;
//   - every other rescan-family message moved by subSecondRest.
func subSecondScenario(window time.Duration) fakeslack.Scenario {
	sc := fakeslack.RescanScenario()
	edge := -window + subSecondLead
	family := map[fakeslack.MessageKey]bool{
		fakeslack.MsgRescanThread: true, fakeslack.MsgRescanThreadReply: true, fakeslack.MsgRescanThreadSecondReply: true,
		fakeslack.MsgRescanGoneThread: true, fakeslack.MsgRescanGoneThreadReply: true, fakeslack.MsgRescanOldParent: true,
		fakeslack.MsgRescanOldParentReply: true, fakeslack.MsgRescanMention: true,
		fakeslack.MsgRescanBeyondHorizonReply: true, fakeslack.MsgRescanBeyondHorizonSecondReply: true,
	}
	for i := range sc.Messages {
		m := &sc.Messages[i]
		switch {
		case m.Key == fakeslack.MsgRescanOutside:
			m.Offset = edge + subSecondAfter
		case m.Key == fakeslack.MsgRescanOutsideReply:
			m.Offset = edge + subSecondAfterReply
		case m.Key == fakeslack.MsgRescanTop:
			m.Offset = edge + subSecondBefore
		case family[m.Key]:
			m.Offset += subSecondRest
		}
	}
	return sc
}

// TestRescan_SubSecondTSAtTheRangeStart runs a rescan whose range starts
// on the very second of two sub-second messages (a top-level message
// and a reply under a parent older than the window), with a third
// sub-second message a quarter second before that second, over a
// conversation whose rescan-family ts all carry microseconds:
//
//   - with no source change, the rescan deletes nothing and changes no
//     stored item;
//   - an edit and a delete of the two messages just inside the range
//     are each reflected by that rescan, and of the one just before it
//     are not (it is older than the window), with fetched dropping by
//     exactly the deletes.
//
// Item times are stored at whole seconds, so this pins the connector's
// whole-second ranges and core's precision rule end to end on ts like
// Slack's. The edit and delete cases also run with the rescan disabled
// and then reflect nothing.
func TestRescan_SubSecondTSAtTheRangeStart(t *testing.T) {
	t.Parallel()
	after := []fakeslack.MessageKey{fakeslack.MsgRescanOutside, fakeslack.MsgRescanOutsideReply}
	const before = fakeslack.MsgRescanTop
	all := append(slices.Clone(after), before)
	type change int
	const (
		none change = iota
		edit
		del
	)
	cases := []struct {
		name   string
		change change
		modes  []bool // noRescan values
	}{
		{"no source change", none, []bool{false}},
		{"edits", edit, []bool{false, true}},
		{"deletes", del, []bool{false, true}},
	}
	for _, tc := range cases {
		for _, noRescan := range tc.modes {
			name := tc.name
			if noRescan {
				name += "/rescan disabled"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				sc := subSecondScenario(config.DefaultSlackRescanWindow)
				s := rescanned(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &sc}, NoRescan: noRescan}).Slack
				if w := s.Config.Slack.RescanWindow; w != config.DefaultSlackRescanWindow {
					t.Fatalf("premise: rescan window %v, want the default %v the scenario is placed against", w, config.DefaultSlackRescanWindow)
				}
				// The rescan under test starts where the range start falls
				// on the after messages' second.
				afterAt := tsTime(t, s.Fake.MustTS(t, fakeslack.MsgRescanOutside))
				rangeStart := afterAt.Truncate(time.Second)
				at := rangeStart.Add(config.DefaultSlackRescanWindow)
				for _, k := range all {
					ts := tsTime(t, s.Fake.MustTS(t, k))
					second := rangeStart
					if k == before {
						second = rangeStart.Add(-time.Second)
					}
					if ts.Nanosecond() == 0 || ts.Truncate(time.Second) != second {
						t.Fatalf("premise: %s at %v; want a sub-second ts in the second starting %v (range start %v)", k, ts, second, rangeStart)
					}
				}
				if wait := at.Sub(s.Clock.Now()); wait < s.Config.Slack.RescanPeriod && !noRescan {
					t.Fatalf("premise: the rescan under test is %v after the first; want at least the period %v", wait, s.Config.Slack.RescanPeriod)
				}
				stored := storedIn(t, s, fakeslack.ChannelPublic)
				fetched := fetchedCounts(t, s)

				texts, ingested := map[fakeslack.MessageKey]string{}, map[fakeslack.MessageKey]string{}
				for _, k := range all {
					ingested[k] = s.Fake.Text(t, k)
					switch tc.change {
					case edit:
						texts[k] = editTo(t, s, k)
					case del:
						s.Fake.DeleteMessage(t, k)
					}
				}
				s.Clock.Advance(at.Sub(s.Clock.Now()))
				n := len(s.Fake.Requests())
				rep := s.Cycle(t)
				reqs := s.Fake.Requests()[n:]
				if rep.InstanceError != nil {
					t.Fatalf("cycle failed: %v", rep.InstanceError)
				}
				s.DrainQueues(t)

				if !noRescan {
					oldest := slackTS(rangeStart.Add(-time.Microsecond))
					latest := slackTS(at.Add(-time.Minute))
					found := false
					for _, q := range requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic) {
						if q.Oldest == oldest && q.Latest == latest {
							found = true
						}
					}
					if !found {
						t.Fatalf("premise: no rescan history request of %s from oldest %s, latest %s:\n%+v",
							fakeslack.ChannelPublic, oldest, latest, requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic))
					}
				}

				// The before and after top-level messages are half a second
				// apart, so search folds them into one result: assert on the
				// stored items, which is what a range decides.
				items := storedIn(t, s, fakeslack.ChannelPublic)
				reflected := !noRescan
				deleted := map[string]int{}
				for _, k := range all {
					inRange := k != before
					it, ok := items[extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))]
					switch {
					case tc.change == del && inRange && reflected:
						if ok {
							t.Errorf("delete of %s (ts %s) not reflected: still stored", k, s.Fake.MustTS(t, k))
						}
					case !ok:
						t.Errorf("%s (ts %s) is not stored; want it kept", k, s.Fake.MustTS(t, k))
					case tc.change == edit && inRange && reflected:
						if it.Text != texts[k] {
							t.Errorf("edit of %s (ts %s) not reflected: stored %q, want %q", k, s.Fake.MustTS(t, k), it.Text, texts[k])
						}
					default:
						if want := ingested[k]; it.Text != want {
							t.Errorf("%s (ts %s) stored %q; want the text at ingest %q", k, s.Fake.MustTS(t, k), it.Text, want)
						}
					}
				}
				if tc.change == del && reflected {
					deleted[fakeslack.ChannelPublic] = len(after)
				}
				for id := range stored {
					if _, ok := items[id]; !ok && !slices.ContainsFunc(after, func(k fakeslack.MessageKey) bool {
						return tc.change == del && reflected && id == extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))
					}) {
						t.Errorf("%s was deleted; want only the deletes of the messages inside the range", id)
					}
				}
				if rep.PresenceDeleted != deleted[fakeslack.ChannelPublic] {
					t.Errorf("presence deleted %d items; want %d", rep.PresenceDeleted, deleted[fakeslack.ChannelPublic])
				}
				wantFetchedDroppedBy(t, s, fetched, deleted)
			})
		}
	}
}

// Messages TestRescan_SubSecondTSSecondSplitByAPageBoundary posts,
// beyond the scenario: two in one second (splitLow, then splitHigh a
// half second later) and two newer ones that, with splitHigh, fill the
// rescan's first history page.
const (
	splitLow    fakeslack.MessageKey = "public-rescan-split-low"
	splitHigh   fakeslack.MessageKey = "public-rescan-split-high"
	splitNewer  fakeslack.MessageKey = "public-rescan-split-newer"
	splitNewest fakeslack.MessageKey = "public-rescan-split-newest"
)

// TestRescan_SubSecondTSSecondSplitByAPageBoundary pins the history
// pages' whole-second presence on ts like Slack's: two top-level
// messages share one second (a quarter and three quarters past it) and
// the rescan's first history page ends between them, so that page has
// read their second only in part:
//
//   - with no source change, the rescan deletes nothing (the page does
//     not report the part second, where the lower message would read as
//     absent) and changes no stored item;
//   - an edit and a delete of the lower message, which only the next
//     page reads, are reflected, and the other three messages are kept
//     unchanged.
//
// The edit and delete cases also run with the rescan disabled and then
// reflect nothing. Assertions are on the stored items: search folds
// messages this close together.
func TestRescan_SubSecondTSSecondSplitByAPageBoundary(t *testing.T) {
	t.Parallel()
	posted := []fakeslack.MessageKey{splitLow, splitHigh, splitNewer, splitNewest}
	type change int
	const (
		none change = iota
		edit
		del
	)
	cases := []struct {
		name   string
		change change
		modes  []bool // noRescan values
	}{
		{"no source change", none, []bool{false}},
		{"edit of the lower message", edit, []bool{false, true}},
		{"delete of the lower message", del, []bool{false, true}},
	}
	for _, tc := range cases {
		for _, noRescan := range tc.modes {
			name := tc.name
			if noRescan {
				name += "/rescan disabled"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				s := rescanned(t, testkit.SlackOptions{NoRescan: noRescan}).Slack
				post := func(k fakeslack.MessageKey, after time.Duration) {
					s.Clock.Advance(after)
					s.Fake.Post(t, fakeslack.Message{Key: k, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
						Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(k)})
				}
				post(splitLow, time.Minute+250*time.Millisecond)
				post(splitHigh, 500*time.Millisecond)
				post(splitNewer, 2*time.Second)
				post(splitNewest, time.Second)

				// Premises: the two split messages share a second, carry
				// sub-second ts, and only the two newer posts are newer than
				// it in the conversation, so the first page (the fake's page
				// size) ends on the higher one.
				low, high := tsTime(t, s.Fake.MustTS(t, splitLow)), tsTime(t, s.Fake.MustTS(t, splitHigh))
				second := low.Truncate(time.Second)
				if low.Nanosecond() == 0 || high.Nanosecond() == 0 || high.Truncate(time.Second) != second || !low.Before(high) {
					t.Fatalf("premise: %s at %v and %s at %v; want sub-second ts in one second, the first lower", splitLow, low, splitHigh, high)
				}
				if got := s.Fake.PageSize(); got != len(posted)-1 {
					t.Fatalf("premise: fake page size %d; want %d, so the first page ends on %s", got, len(posted)-1, splitHigh)
				}
				sc := fakeslack.RescanScenario()
				for _, m := range sc.Messages {
					if m.Channel != fakeslack.ChannelPublic {
						continue
					}
					if ts, ok := s.Fake.TS(t, m.Key); ok && !tsTime(t, ts).Before(second) {
						t.Fatalf("premise: %s at %v is not older than the split second %v", m.Key, tsTime(t, ts), second)
					}
				}

				// Store the posts on the per-cycle path, then change the source.
				nextCycle(t, s)
				s.DrainQueues(t)
				stored := storedIn(t, s, fakeslack.ChannelPublic)
				ingested := map[fakeslack.MessageKey]string{}
				for _, k := range posted {
					it, ok := stored[extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))]
					if !ok {
						t.Fatalf("premise: %s not stored after a cycle", k)
					}
					ingested[k] = it.Text
				}
				fetched := fetchedCounts(t, s)
				var text string
				switch tc.change {
				case edit:
					text = editTo(t, s, splitLow)
				case del:
					s.Fake.DeleteMessage(t, splitLow)
				}
				n := len(s.Fake.Requests())
				reps := runFor(t, s, rescanBound(s))
				reqs := s.Fake.Requests()[n:]

				if !noRescan {
					// The first page ended inside the split second: the walk
					// moved on to that second's end, re-reading it.
					latest := slackTS(second.Add(time.Second))
					if !slices.ContainsFunc(requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic),
						func(q fakeslack.Request) bool { return q.Latest == latest && q.Oldest != "" }) {
						t.Fatalf("premise: no rescan history request of %s up to latest %s:\n%+v",
							fakeslack.ChannelPublic, latest, requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic))
					}
				}

				reflected := !noRescan
				items := storedIn(t, s, fakeslack.ChannelPublic)
				deleted := map[string]int{}
				if tc.change == del && reflected {
					deleted[fakeslack.ChannelPublic] = 1
				}
				for _, k := range posted {
					id := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))
					it, ok := items[id]
					switch {
					case k == splitLow && tc.change == del && reflected:
						if ok {
							t.Errorf("delete of %s (ts %s) not reflected: still stored", k, s.Fake.MustTS(t, k))
						}
					case !ok:
						t.Errorf("%s (ts %s) is not stored; want it kept", k, s.Fake.MustTS(t, k))
					case k == splitLow && tc.change == edit && reflected:
						if it.Text != text {
							t.Errorf("edit of %s not reflected: stored %q, want %q", k, it.Text, text)
						}
					default:
						if it.Text != ingested[k] {
							t.Errorf("%s stored %q; want the text at ingest %q", k, it.Text, ingested[k])
						}
					}
				}
				for id := range stored {
					if _, ok := items[id]; !ok && (tc.change != del || !reflected || id != extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, splitLow))) {
						t.Errorf("%s was deleted; want only the delete of %s", id, splitLow)
					}
				}
				if got := presenceDeleted(reps); got != deleted[fakeslack.ChannelPublic] {
					t.Errorf("presence deleted %d items; want %d", got, deleted[fakeslack.ChannelPublic])
				}
				wantFetchedDroppedBy(t, s, fetched, deleted)
			})
		}
	}
}

// strayCursor is a next_cursor TestRescan_HistoryPageWithMoreButNothingInBounds
// writes into a history answer that says has_more false. The rescan
// pages history by `latest`, never by cursor, so it is never sent.
const strayCursor = "rescan-history-cursor-never-followed"

// TestRescan_HistoryPageWithMoreButNothingInBounds pins the guard on a
// rescan history page on which Slack says there is more to send (by
// has_more, or by a next_cursor with has_more false) but sends no
// message inside the page's bounds, none at all or only messages
// outside them. A source delete of an in-window top-level message is
// pending; every conversations.history answer of the channel is
// rewritten so for one rescan period plus a cycle:
//
//   - the rescan deletes nothing (its history pass read nothing, so it
//     reports no range), every stored item stays, the pending delete is
//     not reflected, fetched does not drop, and its thread pass still
//     runs;
//   - once Slack answers whole again, the next rescan reflects the
//     pending delete and nothing else: the unread part heals.
//
// The per-cycle path reads the same rewritten answers and ingests
// nothing from them. The heal's rescan-disabled counterpart is
// TestRescan_InWindowEditsAndDeletesReflectedWithinThePeriodPlusOneCycle
// ("top-level delete").
func TestRescan_HistoryPageWithMoreButNothingInBounds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		hasMore     bool
		nextCursor  string
		outOfBounds bool // messages at the request's oldest and latest, else none
	}{
		{"has_more, no message", true, "", false},
		{"has_more, only messages outside the bounds", true, "", true},
		{"next_cursor without has_more, no message", false, strayCursor, false},
		{"next_cursor without has_more, only messages outside the bounds", false, strayCursor, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shim := &answerShim{}
			s := rescanned(t, testkit.SlackOptions{Client: shim.client}).Slack
			if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgRescanTop))); age >= s.Config.Slack.RescanWindow {
				t.Fatalf("premise: %s is %v old, outside the window %v", fakeslack.MsgRescanTop, age, s.Config.Slack.RescanWindow)
			}
			fetched := fetchedCounts(t, s)
			stored := storedIn(t, s, fakeslack.ChannelPublic)
			gone := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgRescanTop))
			// A pending in-window delete only a rescan history page sees.
			s.Fake.DeleteMessage(t, fakeslack.MsgRescanTop)

			var rewritten atomic.Int64
			shim.arm(func(method string, form url.Values, ans map[string]any) {
				if method != fakeslack.MethodConversationsHistory || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPublic {
					return
				}
				msgs := []any{}
				if tc.outOfBounds {
					// At `oldest` and at `latest`: just outside both bounds.
					for _, ts := range []string{form.Get(fakeslack.ParamOldest), form.Get(fakeslack.ParamLatest)} {
						msgs = append(msgs, map[string]any{"type": "message", "user": fakeslack.UserDisplay,
							"text": fakeslack.TokenPublic, "ts": ts})
					}
				}
				ans["messages"] = msgs
				ans["has_more"] = tc.hasMore
				ans["response_metadata"] = map[string]any{"next_cursor": tc.nextCursor}
				rewritten.Add(1)
			})
			n := len(s.Fake.Requests())
			reps := runFor(t, s, rescanBound(s))
			reqs := s.Fake.Requests()[n:]
			shim.arm(nil)

			if rewritten.Load() == 0 {
				t.Fatalf("premise: no history answer of %s rewritten", fakeslack.ChannelPublic)
			}
			// Nothing the history pages return leads to a thread, so a
			// replies request of the channel is the rescan's thread pass.
			if len(requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic)) == 0 {
				t.Errorf("no conversations.replies request of %s: the rescan's thread pass did not run", fakeslack.ChannelPublic)
			}
			if got := presenceDeleted(reps); got != 0 {
				t.Errorf("presence deleted %d items over a history Slack did not send; want none", got)
			}
			if got, want := sortedKeys(storedIn(t, s, fakeslack.ChannelPublic)), sortedKeys(stored); !slices.Equal(got, want) {
				t.Errorf("stored after the rescan\n%v\nwant unchanged\n%v", got, want)
			}
			wantDeleted(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanTop, false)
			wantFetchedDroppedBy(t, s, fetched, nil)

			// Slack answers whole again: the next rescan reads the part
			// left unread and reflects the pending delete.
			reps = runFor(t, s, rescanBound(s))
			if got := presenceDeleted(reps); got != 1 {
				t.Errorf("presence deleted %d items once Slack answers whole; want the pending delete only", got)
			}
			wantDeleted(t, s, fakeslack.ChannelPublic, fakeslack.MsgRescanTop, true)
			delete(stored, gone)
			if got, want := sortedKeys(storedIn(t, s, fakeslack.ChannelPublic)), sortedKeys(stored); !slices.Equal(got, want) {
				t.Errorf("stored after the healing rescan\n%v\nwant\n%v", got, want)
			}
			wantFetchedDroppedBy(t, s, fetched, map[string]int{fakeslack.ChannelPublic: 1})
		})
	}
}

// rescanExtraReply is a reply
// TestRescan_RepliesPageWithACursorButNoHasMore posts to MsgRescanThread
// after the scenario's two, so the thread spans three pages of one
// reply each, and two once one is deleted.
const rescanExtraReply fakeslack.MessageKey = "public-rescan-thread-extra-reply"

// TestRescan_RepliesPageWithACursorButNoHasMore pins the rescan's
// thread paging on an answer Slack can send: a conversations.replies
// page with has_more false but a next_cursor. At page size one,
// MsgRescanThread's replies span several pages, and every answer of
// that thread with more to send is rewritten to has_more false,
// keeping its cursor:
//
//   - the rescan follows the cursor, so the thread is reported only
//     once its paging really ends: with no source change it deletes
//     nothing (a report after the first page would delete the replies
//     on the later ones);
//   - a reply deleted at the source is deleted, and the reply on the
//     page after it is kept, with fetched dropping by exactly one.
//
// The delete case also runs with the rescan disabled and then reflects
// nothing.
func TestRescan_RepliesPageWithACursorButNoHasMore(t *testing.T) {
	t.Parallel()
	replies := []fakeslack.MessageKey{fakeslack.MsgRescanThreadReply, fakeslack.MsgRescanThreadSecondReply, rescanExtraReply}
	const gone = fakeslack.MsgRescanThreadSecondReply
	cases := []struct {
		name  string
		del   bool
		modes []bool // noRescan values
	}{
		{"no source change", false, []bool{false}},
		{"delete of a reply", true, []bool{false, true}},
	}
	for _, tc := range cases {
		for _, noRescan := range tc.modes {
			name := tc.name
			if noRescan {
				name += "/rescan disabled"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				shim := &answerShim{}
				s := rescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Client: shim.client, Fake: fakeslack.Options{PageSize: 1}, NoRescan: noRescan}).Slack
				chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
				root := s.Fake.MustTS(t, fakeslack.MsgRescanThread)
				s.Fake.Post(t, fakeslack.Message{Key: rescanExtraReply, Channel: fakeslack.ChannelPublic, Parent: fakeslack.MsgRescanThread,
					User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(rescanExtraReply)})
				nextCycle(t, s)
				s.DrainQueues(t)
				stored := storedIn(t, s, fakeslack.ChannelPublic)
				for _, k := range replies {
					if _, ok := stored[extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, k))]; !ok {
						t.Fatalf("premise: %s not stored after a cycle", k)
					}
				}
				if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, fakeslack.MsgRescanThreadReply))); age >= s.Config.Slack.RescanWindow {
					t.Fatalf("premise: %s is %v old, outside the window %v", fakeslack.MsgRescanThreadReply, age, s.Config.Slack.RescanWindow)
				}
				fetched := fetchedCounts(t, s)
				goneID := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, gone))
				if tc.del {
					s.Fake.DeleteMessage(t, gone)
				}

				var rewritten atomic.Int64
				shim.arm(func(method string, form url.Values, ans map[string]any) {
					if method != fakeslack.MethodConversationsReplies || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPublic ||
						form.Get(fakeslack.ParamTS) != root {
						return
					}
					if more, _ := ans["has_more"].(bool); more {
						ans["has_more"] = false
						rewritten.Add(1)
					}
				})
				n := len(s.Fake.Requests())
				reps := runFor(t, s, rescanBound(s))
				reqs := s.Fake.Requests()[n:]
				shim.arm(nil)
				wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
				assertHistoryNoSecrets(t, s, reps, s.RequestCounts(t))

				if !noRescan {
					if rewritten.Load() == 0 {
						t.Fatalf("premise: no replies answer of thread %s rewritten to has_more false with a cursor", root)
					}
					if !slices.ContainsFunc(requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic),
						func(q fakeslack.Request) bool { return q.TS == root && q.Cursor != "" }) {
						t.Errorf("the rescan did not follow the next_cursor of thread %s", root)
					}
				}

				reflected := tc.del && !noRescan
				deleted := map[string]int{}
				if reflected {
					deleted[fakeslack.ChannelPublic] = 1
				}
				items := storedIn(t, s, fakeslack.ChannelPublic)
				for id := range stored {
					_, ok := items[id]
					switch {
					case reflected && id == goneID:
						if ok {
							t.Errorf("delete of %s (%s) not reflected: still stored", gone, id)
						}
					case !ok:
						t.Errorf("%s was deleted; want it kept", id)
					}
				}
				if got := presenceDeleted(reps); got != deleted[fakeslack.ChannelPublic] {
					t.Errorf("presence deleted %d items; want %d", got, deleted[fakeslack.ChannelPublic])
				}
				wantFetchedDroppedBy(t, s, fetched, deleted)
			})
		}
	}
}
