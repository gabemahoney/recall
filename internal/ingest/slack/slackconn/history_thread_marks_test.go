package slackconn_test

// Scope: the latest-reply mark when a thread's fetch finds no reply as
// new as the parent's latest_reply (thread tracking,
// per-root thread state), in-process through the testkit Slack harness
// against the fake's default scenario, on the private channel's one
// thread (its parent is inside D and the horizon), so every
// conversations.replies request a cycle sends there is that thread's:
//
//   - Slack answers thread_not_found for a parent whose latest_reply
//     moved: one request, the mark moves to latest_reply, the next cycle
//     sends none; once the thread answers again, a new reply is fetched
//     from that mark and stored;
//   - the new replies are gone while the parent still reports them
//     (fakeslack HideReply): one request, then none; with only the
//     newest gone, the remaining new reply is stored and the mark is
//     latest_reply;
//   - a thread queued with its latest_reply when a backfill cycle ends
//     is fetched after a restart and marked at that latest_reply, so the
//     next cycle does not fetch it again (the version-1 cursor carries
//     it), with one stable Reader when both list the conversation;
//   - a chosen Reader failing on a continuation page commits no partial
//     replies, cursor or mark and makes no fallback request; a healthy
//     peer keeps working and recovery rereads the whole thread;
//   - guards: a fetch that stopped paging early (has_more with an empty
//     next_cursor) leaves the mark, so the thread is fetched again; a
//     latest_reply after the request's `latest` bound (Slack's clock
//     ahead of recall's) leaves the mark, so replies posted before it
//     are still fetched and it is fetched once recall's clock passes it.
//
// Not here: the backfill's thread_not_found (history_backfill_test.go);
// marks of fetched replies, skipped ones included, and the per-cycle
// tracking (history_threads_test.go); the trailing rescan (its own
// tests next to rescan.go; every test here counts per-cycle thread
// fetches, so runs with SlackOptions.NoRescan); store-level thread
// state (internal/store).

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path"
	"reflect"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// Replies these tests post to the private channel's thread.
const (
	privateNewReply   fakeslack.MessageKey = "private-thread-new-reply"
	privateNewerReply fakeslack.MessageKey = "private-thread-newer-reply"
	privateAheadReply fakeslack.MessageKey = "private-thread-reply-ahead-of-the-clock"
)

// postPrivateReply posts a reply with key's token to the private
// channel's thread and returns its ts.
func postPrivateReply(t *testing.T, s *testkit.SlackHarness, key fakeslack.MessageKey) string {
	t.Helper()
	return s.Fake.Post(t, fakeslack.Message{Key: key, Channel: fakeslack.ChannelPrivate, Parent: fakeslack.MsgPrivateParent,
		User: fakeslack.UserDisplay, Text: fakeslack.TokenPrivate + " " + fakeslack.MessageToken(key)})
}

// privateMark returns the stored mark of the private channel's thread
// (its latest reply ts), "" for none.
func privateMark(t *testing.T, s *testkit.SlackHarness) string {
	t.Helper()
	root := s.Fake.MustTS(t, fakeslack.MsgPrivateParent)
	at := tsTime(t, root)
	marks, err := s.Instance().ThreadMarks(context.Background(), fakeslack.ChannelPrivate, at, at)
	if err != nil {
		t.Fatalf("ThreadMarks: %v", err)
	}
	for _, m := range marks {
		if m.RootID == root {
			if !m.LatestReplyTime.Equal(tsTime(t, m.LatestReplyID)) {
				t.Errorf("mark %s at %v; its time is not its ID's", m.LatestReplyID, m.LatestReplyTime)
			}
			return m.LatestReplyID
		}
	}
	return ""
}

// privateThreadFetches returns the private channel's
// conversations.replies requests in reqs that start a thread fetch.
func privateThreadFetches(reqs []fakeslack.Request) []fakeslack.Request {
	var out []fakeslack.Request
	for _, q := range requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate) {
		if q.Cursor == "" {
			out = append(out, q)
		}
	}
	return out
}

// wantOneFetchFrom asserts reqs fetch the private thread exactly once,
// from oldest.
func wantOneFetchFrom(t *testing.T, s *testkit.SlackHarness, what string, reqs []fakeslack.Request, oldest string) {
	t.Helper()
	f := privateThreadFetches(reqs)
	if len(f) != 1 {
		t.Fatalf("%s: %d thread fetches %+v; want one", what, len(f), f)
	}
	if root := s.Fake.MustTS(t, fakeslack.MsgPrivateParent); f[0].TS != root || f[0].Oldest != oldest {
		t.Errorf("%s: fetched thread %s from %q; want %s from %q", what, f[0].TS, f[0].Oldest, root, oldest)
	}
}

// wantNoFetch asserts reqs do not fetch the private thread.
func wantNoFetch(t *testing.T, what string, reqs []fakeslack.Request) {
	t.Helper()
	if f := privateThreadFetches(reqs); len(f) != 0 {
		t.Errorf("%s: thread fetches %+v; want none", what, f)
	}
}

// wantPrivateStored asserts whether the private message at ts is
// stored.
func wantPrivateStored(t *testing.T, s *testkit.SlackHarness, key fakeslack.MessageKey, ts string, want bool) {
	t.Helper()
	if _, got := s.Items(t)[extID(fakeslack.ChannelPrivate, ts)]; got != want {
		t.Errorf("%s (%s) stored %v, want %v", key, ts, got, want)
	}
}

// backfilledMark backfills the default instance and returns it with the
// private thread's mark, which is its one backfilled reply.
func backfilledMark(t *testing.T, opts testkit.SlackOptions) (*testkit.SlackHarness, string) {
	t.Helper()
	s := backfilledWith(t, opts)
	mark := privateMark(t, s)
	if want := s.Fake.MustTS(t, fakeslack.MsgPrivateReply); mark != want {
		t.Fatalf("premise: backfill mark %q, want the backfilled reply %q", mark, want)
	}
	return s, mark
}

func TestThreadMarks_ThreadNotFoundMarksLatestReply(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	s, backfillMark := backfilledMark(t, testkit.SlackOptions{NoRescan: true})

	lost := postPrivateReply(t, s, privateNewReply)
	s.Fake.SetConversationError(t, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate, fakeslack.ErrThreadNotFound)
	_, reqs := nextCycle(t, s)
	wantOneFetchFrom(t, s, "thread_not_found cycle", reqs, backfillMark)
	if got := privateMark(t, s); got != lost {
		t.Errorf("mark after thread_not_found = %q, want latest_reply %q", got, lost)
	}
	wantPrivateStored(t, s, privateNewReply, lost, false)

	// latest_reply did not move: not fetched again, though the thread
	// still answers thread_not_found.
	_, reqs = nextCycle(t, s)
	wantNoFetch(t, "cycle after thread_not_found", reqs)

	// The thread answers again and gets a new reply: fetched from the
	// mark, the new reply stored and found.
	s.Fake.ClearConversationError(t, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate)
	s.Clock.Advance(time.Minute)
	newer := postPrivateReply(t, s, privateNewerReply)
	_, reqs = nextCycle(t, s)
	wantOneFetchFrom(t, s, "cycle after a new reply", reqs, lost)
	wantPrivateStored(t, s, privateNewerReply, newer, true)
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, privateNewerReply)
	if got := privateMark(t, s); got != newer {
		t.Errorf("mark after the new reply = %q, want %q", got, newer)
	}
	_, reqs = nextCycle(t, s)
	wantNoFetch(t, "idle cycle", reqs)
}

func TestThreadMarks_RepliesGoneWhileLatestReplyStays(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// hideNewest hides only the newer of two new replies; otherwise
		// one new reply is posted and hidden.
		hideNewest bool
	}{
		{name: "every new reply gone"},
		{name: "only the newest gone", hideNewest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// NoRescan: this test isolates the per-cycle path; the
			// trailing rescan is covered by its own tests next to
			// rescan.go.
			s, backfillMark := backfilledMark(t, testkit.SlackOptions{NoRescan: true})
			kept := ""
			if tc.hideNewest {
				kept = postPrivateReply(t, s, privateNewReply)
				s.Clock.Advance(time.Minute)
			}
			gone := postPrivateReply(t, s, privateNewerReply)
			s.Fake.HideReply(t, privateNewerReply)

			_, reqs := nextCycle(t, s)
			wantOneFetchFrom(t, s, "first cycle", reqs, backfillMark)
			if got := privateMark(t, s); got != gone {
				t.Errorf("mark = %q, want latest_reply %q", got, gone)
			}
			wantPrivateStored(t, s, privateNewerReply, gone, false)
			if tc.hideNewest {
				wantPrivateStored(t, s, privateNewReply, kept, true)
				wantFoundOnce(t, s, fakeslack.ChannelPrivate, privateNewReply)
			}

			for i := 0; i < 2; i++ {
				_, reqs = nextCycle(t, s)
				wantNoFetch(t, "later cycle "+strconv.Itoa(i+1), reqs)
			}
		})
	}
}

// answerShim is a client Transport that, while armed, hands each Web
// API answer to a hook that may change it before the client reads it,
// for an answer the fake does not give. It is shared across restarts.
type answerShim struct {
	hook atomic.Pointer[func(method string, form url.Values, ans map[string]any)]
}

// arm sets the hook; nil disarms it.
func (sh *answerShim) arm(fn func(method string, form url.Values, ans map[string]any)) {
	if fn == nil {
		sh.hook.Store(nil)
		return
	}
	sh.hook.Store(&fn)
}

// client installs the shim in front of the configured Transport.
func (sh *answerShim) client(cfg *slackconn.ClientConfig) {
	cfg.Transport = shimTransport{sh: sh, next: cfg.Transport}
}

type shimTransport struct {
	sh   *answerShim
	next http.RoundTripper
}

func (t shimTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	next := t.next
	if next == nil {
		next = http.DefaultTransport
	}
	fn := t.sh.hook.Load()
	if fn == nil {
		return next.RoundTrip(r)
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	form, err := url.ParseQuery(string(body))
	if err != nil {
		return nil, err
	}
	resp, err := next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	var ans map[string]any
	if err := json.Unmarshal(raw, &ans); err != nil {
		return nil, err
	}
	(*fn)(path.Base(r.URL.Path), form, ans)
	if raw, err = json.Marshal(ans); err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	resp.ContentLength = int64(len(raw))
	resp.Header.Set("Content-Length", strconv.Itoa(len(raw)))
	return resp, nil
}

func TestThreadMarks_QueuedLatestReplySurvivesARestart(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{
		NoRescan: true, Readers: testkit.SlackDMRosterReaders(),
		Fake: fakeslack.Options{Scenario: &scenario},
	})
	// The thread's only reply is gone while its parent still reports
	// it, so only latest_reply can mark the thread.
	gone := s.Fake.MustTS(t, fakeslack.MsgPrivateReply)
	s.Fake.HideReply(t, fakeslack.MsgPrivateReply)
	root := s.Fake.MustTS(t, fakeslack.MsgPrivateParent)

	// The thread's fetch fails, so the backfill cycle ends with the
	// thread queued in the stored cursor.
	for _, key := range s.Config.Slack.Readers {
		s.Fake.SetTokenFault(t, key, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate,
			fakeslack.TokenFault{Error: fakeslack.ErrChannelNotFound})
	}
	rep := s.Cycle(t)
	assertHistoryNoSecrets(t, s, rep)
	if rep.InstanceError != nil {
		t.Fatalf("first cycle failed: %v", rep.InstanceError)
	}
	wantUnion := append(slices.Clone(fakeslack.BotFirstConversations), fakeslack.BotSecondConversations...)
	slices.Sort(wantUnion)
	wantUnion = slices.Compact(wantUnion)
	if !reflect.DeepEqual(rep.Conversations, wantUnion) || !reflect.DeepEqual(rep.MembershipRefreshed, wantUnion) {
		t.Fatalf("union listing/membership %v/%v, want %v once", rep.Conversations, rep.MembershipRefreshed, wantUnion)
	}
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPrivate, "")
	st, ok := s.IngestState(t, fakeslack.ChannelPrivate)
	if !ok || st.BackfillComplete {
		t.Fatalf("premise: private channel state %+v (recorded %v); want a backfill in progress", st, ok)
	}
	var cur struct {
		V    int `json:"v"`
		Walk *struct {
			Pending []struct {
				Root        string `json:"root"`
				LatestReply string `json:"latest_reply"`
			} `json:"pending"`
		} `json:"walk"`
	}
	if err := json.Unmarshal([]byte(st.Cursor), &cur); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if cur.V != 1 || cur.Walk == nil || len(cur.Walk.Pending) != 1 || cur.Walk.Pending[0].Root != root || cur.Walk.Pending[0].LatestReply != gone {
		t.Fatalf("stored cursor %s; want the walk to queue thread %s with latest_reply %s", st.Cursor, root, gone)
	}

	for _, key := range s.Config.Slack.Readers {
		s.Fake.ClearTokenFault(t, key, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate)
	}
	s.Restart(t)
	if restarted, ok := s.IngestState(t, fakeslack.ChannelPrivate); !ok || restarted.Cursor != st.Cursor {
		t.Fatal("restart changed the queued version-1 cursor")
	}
	before := len(s.Fake.Requests())
	backfillAll(t, s, 10, nil)
	wantFetchingReader(t, s, s.Fake.Requests()[before:], fakeslack.ChannelPrivate, chosen)
	if f := privateThreadFetches(s.Fake.Requests()[before:]); len(f) != 1 || f[0].TS != root || f[0].Error != "" {
		t.Errorf("thread fetches after the restart %+v; want thread %s once, answered", f, root)
	}
	if got := privateMark(t, s); got != gone {
		t.Errorf("mark after the restart = %q, want the queued latest_reply %q", got, gone)
	}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPrivate,
		wantStored(t, s, fakeslack.ChannelPrivate, 0, fakeslack.MsgPrivateReply))
	_, reqs := nextCycle(t, s)
	wantNoFetch(t, "steady cycle after the backfill", reqs)
}

func TestThreadMarks_EarlyPagingStopLeavesTheMark(t *testing.T) {
	t.Parallel()
	shim := &answerShim{}
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	s, backfillMark := backfilledMark(t, testkit.SlackOptions{Client: shim.client, NoRescan: true})
	gone := postPrivateReply(t, s, privateNewReply)
	s.Fake.HideReply(t, privateNewReply)

	// Slack says there is more but sends no cursor: the fetch stops
	// without reading the whole thread.
	shim.arm(func(method string, form url.Values, ans map[string]any) {
		if method == fakeslack.MethodConversationsReplies && form.Get(fakeslack.ParamChannel) == fakeslack.ChannelPrivate {
			ans["has_more"] = true
			ans["response_metadata"] = map[string]any{"next_cursor": ""}
		}
	})
	for i := 0; i < 2; i++ {
		_, reqs := nextCycle(t, s)
		wantOneFetchFrom(t, s, "cycle "+strconv.Itoa(i+1)+" with paging cut short", reqs, backfillMark)
		if got := privateMark(t, s); got != backfillMark {
			t.Errorf("cycle %d: mark = %q, want unchanged %q", i+1, got, backfillMark)
		}
	}

	// The whole thread read: marked at latest_reply, then idle.
	shim.arm(nil)
	_, reqs := nextCycle(t, s)
	wantOneFetchFrom(t, s, "cycle with the whole thread", reqs, backfillMark)
	if got := privateMark(t, s); got != gone {
		t.Errorf("mark = %q, want latest_reply %q", got, gone)
	}
	_, reqs = nextCycle(t, s)
	wantNoFetch(t, "idle cycle", reqs)
}

// A Reader failure after one successful reply page rolls back that whole
// Fetch. The healthy peer keeps working, but does not take over its cursor.
func TestThreadMarks_ReaderFailureDuringPagingLeavesCursorAndMark(t *testing.T) {
	t.Parallel()
	shim := &answerShim{}
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{
		NoRescan: true, Client: shim.client, Readers: testkit.SlackDMRosterReaders(),
		Fake: fakeslack.Options{Scenario: &scenario, PageSize: 1},
	})
	backfillAll(t, s, 60, nil)
	backfillMark := privateMark(t, s)
	if backfillMark != s.Fake.MustTS(t, fakeslack.MsgPrivateReply) {
		t.Fatal("premise: private thread's backfilled mark is missing")
	}
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPrivate, "")
	peer := testkit.SecretsTokenKey
	if chosen == peer {
		peer = testkit.SecretsTokenKeyOther
	}
	first := postPrivateReply(t, s, privateNewReply)
	s.Clock.Advance(time.Minute)
	last := postPrivateReply(t, s, privateNewerReply)
	var cursorBefore string
	var fetchedBefore int64
	shim.arm(func(method string, form url.Values, ans map[string]any) {
		if method != fakeslack.MethodConversationsReplies || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPrivate || form.Get(fakeslack.ParamCursor) != "" {
			return
		}
		if more, _ := ans["has_more"].(bool); !more {
			t.Fatal("premise: the private thread has no continuation page")
		}
		st, _ := s.IngestState(t, fakeslack.ChannelPrivate)
		cursorBefore, fetchedBefore = st.Cursor, st.FetchedCount
		// A malicious needed field must never escape through diagnostics.
		s.Fake.SetTokenFault(t, chosen, method, fakeslack.ChannelPrivate,
			fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: s.ReaderTokens[chosen].Reveal()})
		shim.arm(nil)
	})
	rep, reqs := nextCycle(t, s)
	health, ok := s.Health(t)
	assertHistoryNoSecrets(t, s, rep, health, reqs, s.RequestCounts(t))
	if !ok || ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPrivate]) != ingest.ClassConversationUnavailable {
		t.Fatalf("paged failure: health present %v, conversation class %s", ok, ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPrivate]))
	}
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPrivate, chosen)
	pages := requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate)
	if len(pages) != 2 || pages[0].Cursor != "" || pages[0].Error != "" || pages[1].Cursor == "" || pages[1].Error != fakeslack.ErrMissingScope || pages[1].Seq != pages[0].Seq+1 {
		t.Fatalf("reply pages %+v; want one successful page then the chosen Reader's failed continuation, without interleaving or fallback", pages)
	}
	st, recorded := s.IngestState(t, fakeslack.ChannelPrivate)
	if cursorBefore == "" || !recorded || st.Cursor != cursorBefore || st.FetchedCount != fetchedBefore || privateMark(t, s) != backfillMark {
		t.Fatal("failed reply Fetch advanced the cursor, fetched count or thread mark")
	}
	wantPrivateStored(t, s, privateNewReply, first, false)
	wantPrivateStored(t, s, privateNewerReply, last, false)
	states := map[string]ingest.CredentialReport{}
	for _, credential := range rep.Credentials {
		states[credential.Credential] = credential
	}
	if states[chosen].State != ingest.CredentialStateMissingScope || states[chosen].NeededScope != "unrecognized" || states[peer].State != ingest.CredentialStateOK {
		t.Fatal("want chosen Reader missing_scope with redacted metadata and healthy peer")
	}
	peerWorked := false
	for _, q := range reqs {
		peerWorked = peerWorked || q.TokenName == peer && q.Method == fakeslack.MethodConversationsHistory && q.Error == "" && q.Status == http.StatusOK
	}
	if !peerWorked {
		t.Fatal("healthy peer did not perform its own history work")
	}

	s.Fake.ClearTokenFault(t, chosen, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate)
	s.Clock.Advance(ingest.AuthRetryInterval)
	_, reqs = nextCycle(t, s)
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPrivate, chosen)
	wantOneFetchFrom(t, s, "recovered Reader", reqs, backfillMark)
	pages = requestsOf(reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPrivate)
	if len(pages) != 2 || pages[1].Seq != pages[0].Seq+1 || pages[1].Cursor == "" || pages[1].Error != "" {
		t.Fatalf("recovery pages %+v; want the complete contiguous two-page thread", pages)
	}
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, privateNewReply)
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, privateNewerReply)
	if privateMark(t, s) != last || s.StoredCount(t, fakeslack.ChannelPrivate) != fetchedBefore+2 {
		t.Fatal("recovery did not store both replies once and advance the mark")
	}
	_, reqs = nextCycle(t, s)
	wantNoFetch(t, "idle cycle after recovery", reqs)
}

func TestThreadMarks_LatestReplyAheadOfTheClockLeavesTheMark(t *testing.T) {
	t.Parallel()
	// NoRescan: this test isolates the per-cycle path; the trailing
	// rescan is covered by its own tests next to rescan.go.
	s, backfillMark := backfilledMark(t, testkit.SlackOptions{NoRescan: true})

	// A reply Slack places two hours after recall's clock reads.
	const ahead = 2 * time.Hour
	s.Clock.Advance(ahead)
	future := postPrivateReply(t, s, privateAheadReply)
	s.Clock.Advance(-ahead)

	_, reqs := nextCycle(t, s)
	wantOneFetchFrom(t, s, "first cycle", reqs, backfillMark)
	if f := privateThreadFetches(reqs); !tsTime(t, f[0].Latest).Before(tsTime(t, future)) {
		t.Fatalf("premise: the fetch's latest bound %s is not before latest_reply %s", f[0].Latest, future)
	}
	if got := privateMark(t, s); got != backfillMark {
		t.Errorf("mark = %q, want unchanged %q: latest_reply is past the request's bound", got, backfillMark)
	}

	// A reply posted now, before latest_reply, is still fetched.
	now := postPrivateReply(t, s, privateNewReply)
	_, reqs = nextCycle(t, s)
	wantOneFetchFrom(t, s, "cycle after a reply posted now", reqs, backfillMark)
	wantPrivateStored(t, s, privateNewReply, now, true)
	if got := privateMark(t, s); got != now {
		t.Errorf("mark = %q, want the reply fetched %q", got, now)
	}

	// Once recall's clock passes it, the reply ahead is fetched too.
	s.Clock.Advance(ahead)
	_, reqs = nextCycle(t, s)
	wantOneFetchFrom(t, s, "cycle past latest_reply", reqs, now)
	wantPrivateStored(t, s, privateAheadReply, future, true)
	wantFoundOnce(t, s, fakeslack.ChannelPrivate, privateAheadReply)
	if got := privateMark(t, s); got != future {
		t.Errorf("mark = %q, want %q", got, future)
	}
}
