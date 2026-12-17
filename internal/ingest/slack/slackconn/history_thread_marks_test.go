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
//   - a failed reply attempt restarts on an eligible Reader without
//     carrying partial messages or token-owned cursors; exhausted and
//     terminal failures leave durable progress unchanged;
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

	"github.com/gabemahoney/recall/internal/core"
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
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep})
	if rep.InstanceError != nil {
		t.Fatalf("first cycle failed: %v", rep.InstanceError)
	}
	wantUnion := append(slices.Clone(fakeslack.BotFirstConversations), fakeslack.BotSecondConversations...)
	slices.Sort(wantUnion)
	wantUnion = slices.Compact(wantUnion)
	if !reflect.DeepEqual(rep.Conversations, wantUnion) || !reflect.DeepEqual(rep.MembershipRefreshed, wantUnion) {
		t.Fatalf("union listing/membership %v/%v, want %v once", rep.Conversations, rep.MembershipRefreshed, wantUnion)
	}
	// Independently established rendezvous order for ChannelPrivate.
	chosen, peer := testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	failed := privateThreadFetches(s.Fake.Requests())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{failed})
	if len(failed) != 2 || failed[0].TokenName != chosen || failed[1].TokenName != peer ||
		failed[0].Error != fakeslack.ErrChannelNotFound || failed[1].Error != fakeslack.ErrChannelNotFound {
		t.Fatalf("queued thread attempts %+v; want both Readers in rank order", failed)
	}
	st, ok := s.IngestState(t, fakeslack.ChannelPrivate)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{st})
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

// Two successful pages precede every injected failure. A replacement starts
// fresh, and an early stop may mark only what that attempt actually read.
func TestThreadMarks_ReplyPagingFailover(t *testing.T) {
	t.Parallel()
	const method = fakeslack.MethodConversationsReplies
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	for _, tc := range []struct {
		name, code, peerCode, transport string
		status                          int
		want                            ingest.ErrorClass
		earlyStop                       bool
	}{
		{name: "Reader failure", code: fakeslack.ErrMissingScope},
		{name: "subject failure", code: fakeslack.ErrAccessDenied},
		{name: "method hold", code: fakeslack.ErrRateLimited, status: http.StatusTooManyRequests},
		{name: "abandoned mark", code: fakeslack.ErrAccessDenied, earlyStop: true},
		{name: "holds only", code: fakeslack.ErrRateLimited, status: http.StatusTooManyRequests, peerCode: fakeslack.ErrRateLimited, want: ingest.ClassRateLimited},
		{name: "mixed exhaustion", code: fakeslack.ErrAccessDenied, peerCode: fakeslack.ErrRateLimited, want: ingest.ClassConversationUnavailable},
		{name: "subject exhaustion", code: fakeslack.ErrAccessDenied, peerCode: fakeslack.ErrAccessDenied, want: ingest.ClassConversationUnavailable},
		{name: "network", transport: "network", want: ingest.ClassSourceUnavailable},
		{name: "HTTP 503", code: "internal_error", status: http.StatusServiceUnavailable, want: ingest.ClassSourceUnavailable},
		{name: "undecodable", transport: "undecodable", want: ingest.ClassMalformedSource},
		{name: "internal", code: fakeslack.ErrInvalidArguments, want: ingest.ClassInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shim := &answerShim{}
			var transportFails bool
			var attempts []string
			scenario := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			s := loadSlack(t, testkit.SlackOptions{
				NoRescan: true, Readers: testkit.SlackChannelReaders(),
				Fake: fakeslack.Options{Scenario: &scenario, PageSize: 1},
				Client: func(c *slackconn.ClientConfig) {
					key, prior := c.TokenKey, c.OnRequest
					c.OnRequest = func(m string, at time.Time) {
						if prior != nil {
							prior(m, at)
						}
						if m == method {
							attempts = append(attempts, key)
						}
					}
					shim.client(c)
					next := c.Transport
					c.Transport = rereadRoundTrip(func(r *http.Request) (*http.Response, error) {
						if transportFails && path.Base(r.URL.Path) == method {
							return (faultTransport{method: method, fail: tc.transport == "network"}).RoundTrip(r)
						}
						return next.RoundTrip(r)
					})
				},
			})
			backfillAll(t, s, 60, nil)
			mark := privateMark(t, s)
			if mark != s.Fake.MustTS(t, fakeslack.MsgPrivateReply) {
				t.Fatal("premise: missing backfill mark")
			}
			keys := []fakeslack.MessageKey{privateNewReply, privateNewerReply, privateAheadReply}
			var ids []string
			for _, key := range keys {
				s.Clock.Advance(time.Second)
				ids = append(ids, postPrivateReply(t, s, key))
			}

			attempts = nil
			var before core.ConnectorIngestState
			pagesSeen := 0
			var armedAt time.Time
			revised := fakeslack.TokenPrivate + " " + fakeslack.MessageToken(editedReply)
			shim.arm(func(m string, form url.Values, ans map[string]any) {
				if m != method || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPrivate {
					return
				}
				if !armedAt.IsZero() {
					if ok, _ := ans["ok"].(bool); tc.earlyStop && ok {
						// Reuse the early-stop seam: only the oldest reply
						// remains, and this answer cannot prove completeness.
						ans["has_more"] = true
						ans["response_metadata"] = map[string]any{"next_cursor": ""}
						shim.arm(nil)
					}
					return
				}
				pagesSeen++
				if pagesSeen == 1 {
					before, _ = s.IngestState(t, fakeslack.ChannelPrivate)
				}
				if pagesSeen != 2 {
					return
				}
				if more, _ := ans["has_more"].(bool); !more {
					t.Fatal("premise: need a third reply page")
				}
				armedAt = s.Clock.Now()
				if tc.want == "" {
					// Hidden replies, old contents and seen IDs from the
					// abandoned attempt must not taint the takeover.
					if tc.earlyStop {
						s.Fake.HideReply(t, keys[1])
						s.Fake.HideReply(t, keys[2])
						s.Fake.EditText(t, keys[0], revised)
					} else {
						s.Fake.HideReply(t, keys[0])
						s.Fake.EditText(t, keys[1], revised)
					}
				}
				if tc.transport != "" {
					transportFails = true
				} else {
					fault := fakeslack.TokenFault{Error: tc.code, Status: tc.status}
					if tc.code == fakeslack.ErrMissingScope {
						fault.Needed = s.ReaderTokens[first].Reveal()
					}
					if tc.code == fakeslack.ErrRateLimited {
						seconds := "3600"
						fault.RetryAfter = &seconds
					}
					s.Fake.SetTokenFault(t, first, method, fakeslack.ChannelPrivate, fault)
				}
				if tc.peerCode != "" {
					fault := fakeslack.TokenFault{Error: tc.peerCode}
					if tc.peerCode == fakeslack.ErrRateLimited {
						seconds := "3600"
						fault.RetryAfter = &seconds
					}
					s.Fake.SetTokenFault(t, peer, method, fakeslack.ChannelPrivate, fault)
				}
				if !tc.earlyStop {
					shim.arm(nil)
				}
			})
			rep, reqs := nextCycle(t, s)
			st, recorded := s.IngestState(t, fakeslack.ChannelPrivate)
			pages := requestsOf(reqs, method, fakeslack.ChannelPrivate)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep, st, pages, attempts, s.RequestCounts(t)})
			if pagesSeen != 2 || !recorded || before.Cursor == "" {
				t.Fatal("premise: failure was not armed after two successful pages")
			}
			if got := ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPrivate]); got != tc.want {
				t.Fatalf("conversation class %s, want %s", got, tc.want)
			}
			wantAttempts := []string{first, first, first}
			if tc.want == "" {
				wantAttempts = append(wantAttempts, peer)
				if !tc.earlyStop {
					wantAttempts = append(wantAttempts, peer)
				}
			} else if tc.peerCode != "" {
				wantAttempts = append(wantAttempts, peer)
			}
			if !reflect.DeepEqual(attempts, wantAttempts) {
				t.Fatalf("reply Readers %v, want %v", attempts, wantAttempts)
			}
			if pages[0].Cursor != "" || pages[1].Cursor == "" || pages[0].Error != "" || pages[1].Error != "" {
				t.Fatal("premise: first two pages were not a successful chain")
			}
			for i, q := range pages {
				if q.TS != s.Fake.MustTS(t, fakeslack.MsgPrivateParent) || q.Oldest != mark || q.Latest != pages[0].Latest {
					t.Fatalf("page %d changed thread bounds", i)
				}
				if q.TokenName == peer && ((i == 3) != (q.Cursor == "")) {
					t.Fatalf("replacement page %d did not start and continue its own cursor chain", i)
				}
				if q.Error == fakeslack.ErrInvalidCursor {
					t.Fatal("token-bound cursor crossed Readers")
				}
			}
			if tc.code == fakeslack.ErrRateLimited || tc.peerCode == fakeslack.ErrRateLimited {
				for _, key := range []string{first, peer} {
					if (key == first && tc.code == fakeslack.ErrRateLimited) || (key == peer && tc.peerCode == fakeslack.ErrRateLimited) {
						until := s.Connector.ReaderClient(key).HoldUntil(method)
						if until.IsZero() || !s.Clock.Now().Before(until) || until.Before(armedAt.Add(time.Hour)) {
							t.Fatal("reply exchange waited out or cleared its method hold")
						}
					}
				}
			}
			if tc.want != "" {
				if st.Cursor != before.Cursor || st.FetchedCount != before.FetchedCount || privateMark(t, s) != mark || s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount || len(rep.Messages) != 0 {
					t.Fatal("failed thread published partial messages or progress")
				}
				for i, key := range keys {
					wantPrivateStored(t, s, key, ids[i], false)
				}
				transportFails = false
				for _, key := range []string{first, peer} {
					s.Fake.ClearTokenFault(t, key, method, fakeslack.ChannelPrivate)
				}
				// Expire holds explicitly; StartCycle alone must not erase them.
				s.Clock.Advance(time.Hour)
				rep, reqs = nextCycle(t, s)
				testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
				if len(rep.ConversationErrors) != 0 {
					t.Fatal("recovery failed")
				}
				wantOneFetchFrom(t, s, "recovery", reqs, mark)
				for _, key := range keys {
					wantFoundOnce(t, s, fakeslack.ChannelPrivate, key)
				}
				if s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount+3 || !reflect.DeepEqual(rep.Messages, map[core.MessageOutcome]int{core.MessageCreated: 3}) {
					t.Fatal("recovery did not emit and store all three replies exactly once")
				}
			} else if tc.earlyStop {
				if st.Cursor == before.Cursor || st.FetchedCount != before.FetchedCount+1 || s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount+1 || !reflect.DeepEqual(rep.Messages, map[core.MessageOutcome]int{core.MessageCreated: 1}) || privateMark(t, s) != ids[0] {
					t.Fatal("early replacement inherited an abandoned newer mark or claimed completeness")
				}
				if item(t, s, fakeslack.ChannelPrivate, keys[0]).Text != revised {
					t.Fatal("early replacement retained abandoned contents or seen IDs")
				}
				wantPrivateStored(t, s, keys[1], ids[1], false)
				wantPrivateStored(t, s, keys[2], ids[2], false)
				s.Fake.ClearTokenFault(t, first, method, fakeslack.ChannelPrivate)
				rep, reqs = nextCycle(t, s)
				testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
				wantOneFetchFrom(t, s, "complete the stopped replacement", reqs, ids[0])
				if len(rep.ConversationErrors) != 0 || len(rep.Messages) != 0 || s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount+1 {
					t.Fatal("completing the hidden replies changed stored messages")
				}
			} else {
				if st.Cursor == before.Cursor || st.FetchedCount != before.FetchedCount+2 || s.StoredCount(t, fakeslack.ChannelPrivate) != before.FetchedCount+2 || !reflect.DeepEqual(rep.Messages, map[core.MessageOutcome]int{core.MessageCreated: 2}) {
					t.Fatal("completed attempt did not publish exactly its two replies")
				}
				wantPrivateStored(t, s, keys[0], ids[0], false)
				if got := item(t, s, fakeslack.ChannelPrivate, keys[1]).Text; got != revised {
					t.Fatal("abandoned contents or seen IDs tainted replacement")
				}
				wantFoundOnce(t, s, fakeslack.ChannelPrivate, keys[2])
				if tc.code == fakeslack.ErrMissingScope {
					states := map[string]ingest.CredentialReport{}
					for _, state := range rep.Credentials {
						states[state.Credential] = state
					}
					if states[first].State != ingest.CredentialStateMissingScope || states[first].NeededScope != "unrecognized" || states[peer].State != ingest.CredentialStateOK {
						t.Fatal("Reader failure lost its redacted metadata or affected the healthy peer")
					}
				}
			}
			root := s.Fake.MustTS(t, fakeslack.MsgPrivateParent)
			marks, err := s.Instance().ThreadMarks(t.Context(), fakeslack.ChannelPrivate, tsTime(t, root), tsTime(t, root))
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{marks, err})
			if err != nil || len(marks) != 1 || marks[0].RootID != root || marks[0].LatestReplyID != ids[2] || !marks[0].LatestReplyTime.Equal(tsTime(t, ids[2])) {
				t.Fatal("completed thread did not publish one valid final mark")
			}
			_, reqs = nextCycle(t, s)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
			wantNoFetch(t, "idle cycle after completion", reqs)
		})
	}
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
