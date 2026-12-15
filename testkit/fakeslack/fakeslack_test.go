package fakeslack_test

// Tests: the fake Slack Web API's own behaviour, driven with a
// raw HTTP client and no recall connector code: paging and cursors on
// every paged method (the replies root heading every page, the forward
// history walk with only `oldest`, cursors refused across walk
// directions), the oldest/latest/inclusive bounds, thread fields
// (`reply_count`, `latest_reply`) across a phase advance, a posted
// reply and a hidden reply, users.conversations visibility of another user's non-public
// conversations, run-time timestamps from the test clock, the auth answers and
// revocation, 429/5xx injection, per-conversation errors, the
// observation points (counters, request log, users.info record, unknown
// methods), the scenario controls, the response shapes of the eight
// methods, the attribution variant (a message with neither user nor bot
// ID, a deleted bot, a bot whose bots.info fails), the DM variant (the
// owner's DM listing, each 1:1 DM's two parties, the self-DM, the
// bot-to-bot DM the owner cannot see, each partner's channels and bot
// flag, an absent `is_bot` really omitted, the `types` log record), the
// bot-flag control, the rescan variant (each message's place against the
// rescan window, the older band's existing data) and its controls (an
// `edited` marker with the text kept, deletes of a message, a reply and
// a parent that becomes a tombstone, a whole-thread delete), the
// controls' failure on misuse, and that the package imports only the
// standard library. Bot-token cases cover caller/workspace isolation, scoped
// faults and counters, token-bound cursors, rotation and concurrent identities.
//
// The fake is harness code complex enough to have its own bugs (test
// review guide exception): every later Slack test compares recall
// against its counters and injections, so a counter or cursor bug here
// would let those pass for the wrong reason.
//
// Not here: the run-time token generators and the secrets-file token
// entries (testkit/slack_tokens_test.go, testkit/secrets_test.go), and
// the deny-set registration of this package's literals
// (testkit/lint_test.go).

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// httpClient talks to the fake over loopback; the timeout only bounds a
// hung fake, no assertion depends on it.
var httpClient = &http.Client{Timeout: 30 * time.Second}

// Wire shapes, decoded the way a Slack client would.

type apiMsg struct {
	Type        string          `json:"type"`
	Subtype     string          `json:"subtype"`
	TS          string          `json:"ts"`
	ThreadTS    string          `json:"thread_ts"`
	ReplyCount  int             `json:"reply_count"`
	LatestReply string          `json:"latest_reply"`
	User        string          `json:"user"`
	BotID       string          `json:"bot_id"`
	Text        string          `json:"text"`
	Blocks      json.RawMessage `json:"blocks"`
	Files       []struct {
		ID string `json:"id"`
	} `json:"files"`
	UserProfile *struct {
		DisplayName string `json:"display_name"`
	} `json:"user_profile"`
	Edited *struct {
		TS string `json:"ts"`
	} `json:"edited"`
	Hidden bool `json:"hidden"`
}

type apiConv struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	IsChannel  bool   `json:"is_channel"`
	IsGroup    bool   `json:"is_group"`
	IsIM       bool   `json:"is_im"`
	IsMPIM     bool   `json:"is_mpim"`
	IsPrivate  bool   `json:"is_private"`
	IsMember   bool   `json:"is_member"`
	IsArchived bool   `json:"is_archived"`
	User       string `json:"user"`
}

type apiUser struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	RealName string `json:"real_name"`
	Deleted  bool   `json:"deleted"`
	IsBot    bool   `json:"is_bot"`
	Profile  struct {
		DisplayName string `json:"display_name"`
		RealName    string `json:"real_name"`
		BotID       string `json:"bot_id"`
	} `json:"profile"`
}

type apiBot struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	UserID  string `json:"user_id"`
	Deleted bool   `json:"deleted"`
}

type apiResp struct {
	OK       bool            `json:"ok"`
	Error    string          `json:"error"`
	Needed   json.RawMessage `json:"needed"`
	Messages []apiMsg        `json:"messages"`
	HasMore  *bool           `json:"has_more"`
	Members  []string        `json:"members"`
	Channels []apiConv       `json:"channels"`
	Channel  *apiConv        `json:"channel"`
	// User is auth.test's username string or users.info's user object.
	User   json.RawMessage `json:"user"`
	UserID string          `json:"user_id"`
	TeamID string          `json:"team_id"`
	Bot    *apiBot         `json:"bot"`
	Meta   *struct {
		NextCursor string `json:"next_cursor"`
	} `json:"response_metadata"`
}

// answer is one HTTP response from the fake.
type answer struct {
	apiResp
	status            int
	retryAfter        string
	retryAfterPresent bool
	raw               []byte
}

// userObject decodes users.info's `user`.
func (a answer) userObject(tb testing.TB) apiUser {
	tb.Helper()
	var u apiUser
	if err := json.Unmarshal(a.User, &u); err != nil {
		tb.Fatalf("decode users.info user: %v", err)
	}
	return u
}

// do sends req and decodes the envelope.
func do(tb testing.TB, req *http.Request) answer {
	tb.Helper()
	resp, err := httpClient.Do(req)
	if err != nil {
		tb.Fatalf("%s %s: %v", req.Method, req.URL.Path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		tb.Fatalf("read %s: %v", req.URL.Path, err)
	}
	_, hasRetryAfter := resp.Header[http.CanonicalHeaderKey(fakeslack.HeaderRetryAfter)]
	a := answer{retryAfterPresent: hasRetryAfter, status: resp.StatusCode, retryAfter: resp.Header.Get(fakeslack.HeaderRetryAfter), raw: raw}
	if err := json.Unmarshal(raw, &a.apiResp); err != nil {
		tb.Fatalf("decode %s answer (HTTP %d): %v", req.URL.Path, resp.StatusCode, err)
	}
	return a
}

// client calls the fake the way a Slack client does: POST, form
// parameters, `Authorization: Bearer`. An empty token sends none.
type client struct {
	tb      testing.TB
	fake    *fakeslack.Server
	token   string
	secrets []testkit.TestSecret
}

// form builds form values from key/value pairs.
func form(kv ...string) url.Values {
	v := url.Values{}
	for i := 0; i+1 < len(kv); i += 2 {
		v.Set(kv[i], kv[i+1])
	}
	return v
}

func (c client) call(method string, kv ...string) answer {
	c.tb.Helper()
	req, err := http.NewRequest(http.MethodPost, c.fake.URL()+method, strings.NewReader(form(kv...).Encode()))
	if err != nil {
		c.tb.Fatalf("build %s request: %v", method, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	a := do(c.tb, req)
	testkit.AssertNoSecrets(c.tb, "fake response", a.raw, c.secrets...)
	return a
}

// mustOK calls method and fails tb unless the answer is ok.
func (c client) mustOK(method string, kv ...string) answer {
	c.tb.Helper()
	a := c.call(method, kv...)
	if a.status != http.StatusOK || !a.OK {
		c.tb.Fatalf("%s %v: HTTP %d error %q, want ok", method, kv, a.status, a.Error)
	}
	return a
}

// rig is one started fake with its clock and run-time token.
type rig struct {
	fake  *fakeslack.Server
	clock *testkit.TestClock
	token testkit.TestSecret
	c     client
}

// newRig starts a fake on a fresh test clock and token; opts.Token and
// opts.Now are filled in.
func newRig(t *testing.T, opts fakeslack.Options) *rig {
	t.Helper()
	r := &rig{clock: testkit.NewTestClock(time.Time{}), token: testkit.NewSlackUserToken(t)}
	if opts.Token == "" && len(opts.Tokens) == 0 {
		opts.Token = r.token.Reveal()
	}
	opts.Now = r.clock.Now
	r.fake = fakeslack.Start(t, opts)
	r.c = client{tb: t, fake: r.fake, token: r.token.Reveal()}
	return r
}

// tsAt renders a time as a Slack ts.
func tsAt(tm time.Time) string { return fmt.Sprintf("%d.%06d", tm.Unix(), tm.Nanosecond()/1000) }

// micros parses a ts the fake rendered.
func micros(tb testing.TB, ts string) int64 {
	tb.Helper()
	sec, frac, ok := strings.Cut(ts, ".")
	s, err1 := strconv.ParseInt(sec, 10, 64)
	f, err2 := strconv.ParseInt(frac, 10, 64)
	if !ok || len(frac) != 6 || err1 != nil || err2 != nil {
		tb.Fatalf("ts %q is not <seconds>.<6 digits>", ts)
	}
	return s*1_000_000 + f
}

// tsOf returns the ts of each key, in order.
func tsOf(tb testing.TB, fake *fakeslack.Server, keys ...fakeslack.MessageKey) []string {
	tb.Helper()
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = fake.MustTS(tb, k)
	}
	return out
}

// historyTS is the ts of every phase-0 message conversations.history
// shows for channel (top-level and broadcast replies), newest first.
func historyTS(tb testing.TB, fake *fakeslack.Server, channel string) []string {
	tb.Helper()
	var keys []fakeslack.MessageKey
	for _, m := range fakeslack.DefaultScenario().Messages {
		if m.Channel == channel && m.Phase == 0 && (m.Parent == "" || m.Broadcast) {
			keys = append(keys, m.Key)
		}
	}
	out := tsOf(tb, fake, keys...)
	sort.Slice(out, func(i, j int) bool { return micros(tb, out[i]) > micros(tb, out[j]) })
	return out
}

// sortedIDs returns ids sorted, the order of every ID-keyed list the
// fake pages (members, users.conversations).
func sortedIDs(ids ...string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// chunk splits items into pages of size, the last page the remainder.
func chunk(items []string, size int) [][]string {
	var out [][]string
	for len(items) > size {
		out = append(out, items[:size])
		items = items[size:]
	}
	return append(out, items)
}

// threadPages is the pages conversations.replies answers for a thread:
// the root heads every page, followed by up to size replies (the root
// is not counted against the page size).
func threadPages(root string, replies []string, size int) [][]string {
	var out [][]string
	for _, p := range chunk(replies, size) {
		out = append(out, append([]string{root}, p...))
	}
	return out
}

// Item extractors for walk.
func messageTS(a answer) []string {
	out := make([]string, len(a.Messages))
	for i, m := range a.Messages {
		out[i] = m.TS
	}
	return out
}

func memberIDs(a answer) []string { return a.Members }

func channelIDs(a answer) []string {
	out := make([]string, len(a.Channels))
	for i, c := range a.Channels {
		out[i] = c.ID
	}
	return out
}

// walked is a cursor walk's result: every item in order, and the items
// of each page.
type walked struct {
	items     []string
	pageItems [][]string
}

// walk follows next_cursor from the first page to the last, checking
// that has_more (when the method sends it) agrees with the cursor.
func walk(c client, method string, items func(answer) []string, kv ...string) walked {
	c.tb.Helper()
	var w walked
	cursor := ""
	for page := 1; ; page++ {
		if page > 100 {
			c.tb.Fatalf("%s: more than 100 pages; the cursor does not advance", method)
		}
		args := append([]string(nil), kv...)
		if cursor != "" {
			args = append(args, fakeslack.ParamCursor, cursor)
		}
		a := c.mustOK(method, args...)
		got := items(a)
		w.items = append(w.items, got...)
		w.pageItems = append(w.pageItems, got)
		if a.Meta == nil {
			c.tb.Fatalf("%s page %d: no response_metadata", method, page)
		}
		next := a.Meta.NextCursor
		if a.HasMore != nil && *a.HasMore != (next != "") {
			c.tb.Fatalf("%s page %d: has_more %v with next_cursor %q", method, page, *a.HasMore, next)
		}
		if next == "" {
			return w
		}
		cursor = next
	}
}

// threadTS is root's ts followed by its phase-0 replies' ts, oldest
// first.
func threadTS(tb testing.TB, fake *fakeslack.Server, root fakeslack.MessageKey) []string {
	tb.Helper()
	var keys []fakeslack.MessageKey
	for _, m := range fakeslack.DefaultScenario().Messages {
		if m.Parent == root && m.Phase == 0 {
			keys = append(keys, m.Key)
		}
	}
	replies := tsOf(tb, fake, keys...)
	sort.Slice(replies, func(i, j int) bool { return micros(tb, replies[i]) < micros(tb, replies[j]) })
	return append([]string{fake.MustTS(tb, root)}, replies...)
}

func TestPaging_WalkReturnsEveryRecordOnce(t *testing.T) {
	t.Parallel()
	allTypes := strings.Join([]string{fakeslack.TypePublicChannel, fakeslack.TypePrivateChannel, fakeslack.TypeIM, fakeslack.TypeMPIM}, ",")
	publicHistory := func(tb testing.TB, fake *fakeslack.Server) []string {
		return historyTS(tb, fake, fakeslack.ChannelPublic)
	}
	recentThread := func(tb testing.TB, fake *fakeslack.Server) []string {
		return threadTS(tb, fake, fakeslack.MsgThreadRecent)
	}
	cases := []struct {
		name     string
		pageSize int
		method   string
		args     []string
		// tsArgs adds arguments that carry a run-time ts.
		tsArgs func(tb testing.TB, fake *fakeslack.Server) []string
		items  func(answer) []string
		// want returns the expected items in the method's order; with
		// rootHeads, want[0] is the thread root, which heads every page
		// on top of the page size, and the rest are the paged replies.
		want      func(tb testing.TB, fake *fakeslack.Server) []string
		rootHeads bool
		hasMore   bool
		limit     int
	}{
		{
			name: "history newest first", method: fakeslack.MethodConversationsHistory,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: publicHistory,
		},
		{
			name: "history at a configured page size", pageSize: 5, method: fakeslack.MethodConversationsHistory,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: publicHistory,
		},
		{
			name: "limit lowers the page size", method: fakeslack.MethodConversationsHistory, limit: 2,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: publicHistory,
		},
		{
			name: "limit never raises the page size", method: fakeslack.MethodConversationsHistory, limit: 1000,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: publicHistory,
		},
		{
			// Only `oldest` sent: the pages hold the messages closest to
			// oldest, oldest first, and the cursor continues forwards.
			name: "history with only oldest pages forward oldest first", method: fakeslack.MethodConversationsHistory,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			tsArgs: func(tb testing.TB, fake *fakeslack.Server) []string {
				return []string{fakeslack.ParamOldest, fake.MustTS(tb, fakeslack.FillerKey(1))}
			},
			want: func(tb testing.TB, fake *fakeslack.Server) []string {
				oldest := micros(tb, fake.MustTS(tb, fakeslack.FillerKey(1)))
				var out []string
				for _, ts := range slices.Backward(historyTS(tb, fake, fakeslack.ChannelPublic)) {
					if micros(tb, ts) > oldest {
						out = append(out, ts)
					}
				}
				return out
			},
		},
		{
			name: "replies root heads every page then oldest first", method: fakeslack.MethodConversationsReplies,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: recentThread, rootHeads: true,
		},
		{
			// At limit 1 a page is the root and one reply; the walk still
			// advances, and yields every reply once.
			name: "replies at limit 1", method: fakeslack.MethodConversationsReplies, limit: 1,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: messageTS, hasMore: true,
			want: recentThread, rootHeads: true,
		},
		{
			name: "members sorted", method: fakeslack.MethodConversationsMembers,
			args: []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, items: memberIDs,
			want: func(testing.TB, *fakeslack.Server) []string {
				return sortedIDs(fakeslack.UserOwner, fakeslack.UserDisplay, fakeslack.UserRealOnly,
					fakeslack.UserUsernameOnly, fakeslack.UserNoName, fakeslack.UserBot)
			},
		},
		{
			name: "users.conversations of every type sorted by ID", method: fakeslack.MethodUsersConversations,
			args: []string{fakeslack.ParamTypes, allTypes}, items: channelIDs,
			want: func(testing.TB, *fakeslack.Server) []string {
				return sortedIDs(fakeslack.ChannelPublic, fakeslack.ChannelPrivate, fakeslack.ChannelOffAllowlist,
					fakeslack.DMOwner, fakeslack.GroupDMOwner)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{PageSize: tc.pageSize})
			args := slices.Clone(tc.args)
			if tc.method == fakeslack.MethodConversationsReplies {
				args = append(args, fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgThreadRecent))
			}
			if tc.tsArgs != nil {
				args = append(args, tc.tsArgs(t, r.fake)...)
			}
			size := r.fake.PageSize()
			if tc.limit > 0 {
				args = append(args, fakeslack.ParamLimit, strconv.Itoa(tc.limit))
				size = min(size, tc.limit)
			}
			want := tc.want(t, r.fake)
			wantPages, paged := chunk(want, size), len(want)
			if tc.rootHeads {
				wantPages, paged = threadPages(want[0], want[1:], size), len(want)-1
			}
			if paged <= size {
				t.Fatalf("fixture: %d items fit one page of %d; the walk would prove nothing", paged, size)
			}
			first := r.c.mustOK(tc.method, args...)
			if (first.HasMore != nil) != tc.hasMore {
				t.Errorf("has_more present = %v, want %v", first.HasMore != nil, tc.hasMore)
			}
			w := walk(r.c, tc.method, tc.items, args...)
			if !slices.EqualFunc(w.pageItems, wantPages, slices.Equal) {
				t.Errorf("walk returned pages %v\nwant (each record once, in order) %v", w.pageItems, wantPages)
			}
		})
	}
}

func TestPaging_CursorNeitherRepeatsNorSkipsAcrossChanges(t *testing.T) {
	t.Parallel()
	t.Run("history page after a phase advance", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, fakeslack.Options{})
		want := historyTS(t, r.fake, fakeslack.ChannelPublic)
		first := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic)
		r.clock.Advance(time.Hour)
		r.fake.AdvancePhase(t)
		rest := walk(r.c, fakeslack.MethodConversationsHistory, messageTS,
			fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamCursor, first.Meta.NextCursor)
		got := append(messageTS(first), rest.items...)
		if !slices.Equal(got, want) {
			t.Errorf("history across a reveal = %v\nwant the phase-0 set once each %v", got, want)
		}
	})
	t.Run("members page after removing the cursor's member and adding one", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, fakeslack.Options{})
		first := r.c.mustOK(fakeslack.MethodConversationsMembers, fakeslack.ParamChannel, fakeslack.ChannelPublic)
		if want := []string{fakeslack.UserOwner, fakeslack.UserDisplay, fakeslack.UserRealOnly}; !slices.Equal(first.Members, want) {
			t.Fatalf("first page %v, want %v", first.Members, want)
		}
		r.fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserRealOnly)
		r.fake.AddMember(t, fakeslack.ChannelPublic, fakeslack.UserDMPartner)
		rest := walk(r.c, fakeslack.MethodConversationsMembers, memberIDs,
			fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamCursor, first.Meta.NextCursor)
		want := []string{fakeslack.UserUsernameOnly, fakeslack.UserNoName, fakeslack.UserBot, fakeslack.UserDMPartner}
		if !slices.Equal(rest.items, want) {
			t.Errorf("members after the cursor = %v, want %v", rest.items, want)
		}
	})
}

func TestBounds_HistoryAndReplies(t *testing.T) {
	t.Parallel()
	type keys = []fakeslack.MessageKey
	cases := []struct {
		name     string
		method   string
		oldest   fakeslack.MessageKey
		latest   fakeslack.MessageKey
		incl     bool
		wantKeys keys
	}{
		{
			name: "history oldest and latest exclusive", method: fakeslack.MethodConversationsHistory,
			oldest: fakeslack.MsgMentionResolved, latest: fakeslack.MsgThreadRecent,
			wantKeys: keys{fakeslack.MsgLateRoot, fakeslack.MsgMentionFailing},
		},
		{
			name: "history oldest and latest inclusive", method: fakeslack.MethodConversationsHistory,
			oldest: fakeslack.MsgMentionResolved, latest: fakeslack.MsgThreadRecent, incl: true,
			wantKeys: keys{fakeslack.MsgThreadRecent, fakeslack.MsgLateRoot, fakeslack.MsgMentionFailing, fakeslack.MsgMentionResolved},
		},
		{
			name: "history oldest only is unbounded above", method: fakeslack.MethodConversationsHistory,
			oldest:   fakeslack.MsgThreadRecent,
			wantKeys: keys{fakeslack.MsgThreadRecentBroadcast},
		},
		{
			name: "history latest only", method: fakeslack.MethodConversationsHistory,
			latest:   fakeslack.FillerKey(2),
			wantKeys: keys{fakeslack.FillerKey(1)},
		},
		{
			name: "replies oldest exclusive keeps the root", method: fakeslack.MethodConversationsReplies,
			oldest: fakeslack.MsgThreadRecentReply,
			wantKeys: keys{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentSkippedReply,
				fakeslack.MsgThreadRecentFileOnlyReply, fakeslack.MsgThreadRecentBroadcast},
		},
		{
			name: "replies oldest inclusive", method: fakeslack.MethodConversationsReplies,
			oldest: fakeslack.MsgThreadRecentReply, incl: true,
			wantKeys: keys{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentReply, fakeslack.MsgThreadRecentSkippedReply,
				fakeslack.MsgThreadRecentFileOnlyReply, fakeslack.MsgThreadRecentBroadcast},
		},
		{
			name: "replies latest exclusive", method: fakeslack.MethodConversationsReplies,
			latest:   fakeslack.MsgThreadRecentSkippedReply,
			wantKeys: keys{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentReply},
		},
		{
			name: "replies window past every reply is the root alone", method: fakeslack.MethodConversationsReplies,
			oldest:   fakeslack.MsgThreadRecentBroadcast,
			wantKeys: keys{fakeslack.MsgThreadRecent},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			args := []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}
			if tc.method == fakeslack.MethodConversationsReplies {
				args = append(args, fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgThreadRecent))
			}
			if tc.oldest != "" {
				args = append(args, fakeslack.ParamOldest, r.fake.MustTS(t, tc.oldest))
			}
			if tc.latest != "" {
				args = append(args, fakeslack.ParamLatest, r.fake.MustTS(t, tc.latest))
			}
			if tc.incl {
				args = append(args, fakeslack.ParamInclusive, "true")
			}
			// wantKeys is in the method's order; a replies answer repeats
			// the root (wantKeys[0]) at the head of every page.
			want := tsOf(t, r.fake, tc.wantKeys...)
			wantPages := chunk(want, r.fake.PageSize())
			if tc.method == fakeslack.MethodConversationsReplies {
				wantPages = threadPages(want[0], want[1:], r.fake.PageSize())
			}
			if got := walk(r.c, tc.method, messageTS, args...).pageItems; !slices.EqualFunc(got, wantPages, slices.Equal) {
				t.Errorf("pages %v, want %v (%v)", got, wantPages, tc.wantKeys)
			}
		})
	}
}

// threadState is a root's thread fields as history and replies show it.
type threadState struct {
	threadTS, latest string
	count            int
}

// rootState reads root's thread fields from conversations.history and
// from the first entry of conversations.replies, failing tb when they
// disagree.
func rootState(tb testing.TB, r *rig, root fakeslack.MessageKey) threadState {
	tb.Helper()
	c := client{tb: tb, fake: r.fake, token: r.token.Reveal()}
	ts := r.fake.MustTS(tb, root)
	var fromHistory *apiMsg
	for _, m := range c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
		fakeslack.ParamOldest, ts, fakeslack.ParamLatest, ts, fakeslack.ParamInclusive, "true").Messages {
		if m.TS == ts {
			fromHistory = &m
		}
	}
	if fromHistory == nil {
		tb.Fatalf("history does not show root %s", root)
	}
	rep := c.mustOK(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, ts)
	if len(rep.Messages) == 0 || rep.Messages[0].TS != ts {
		tb.Fatalf("replies of %s does not start with the root", root)
	}
	h, p := *fromHistory, rep.Messages[0]
	got := threadState{threadTS: h.ThreadTS, latest: h.LatestReply, count: h.ReplyCount}
	if p.ThreadTS != h.ThreadTS || p.LatestReply != h.LatestReply || p.ReplyCount != h.ReplyCount {
		tb.Fatalf("root %s: history %+v and replies %+v disagree", root, got, threadState{p.ThreadTS, p.LatestReply, p.ReplyCount})
	}
	for _, m := range rep.Messages[1:] {
		if m.ThreadTS != ts {
			tb.Errorf("reply %s of %s has thread_ts %q", m.TS, root, m.ThreadTS)
		}
	}
	return got
}

func TestThreads_LatestReplyFollowsTheNewestVisibleReply(t *testing.T) {
	t.Parallel()
	type thread struct {
		root fakeslack.MessageKey
		// latest is the newest visible reply; "" means not a parent.
		latest fakeslack.MessageKey
		count  int
	}
	phase0 := []thread{
		{fakeslack.MsgThreadBeyondHorizon, fakeslack.MsgThreadBeyondHorizonReply, 1},
		{fakeslack.MsgThreadBetween, fakeslack.MsgThreadBetweenReply, 1},
		{fakeslack.MsgThreadInsideDOld, fakeslack.MsgThreadInsideDOldReply, 1},
		{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentBroadcast, 4},
		{fakeslack.MsgLateRoot, "", 0},
		// The newest reply is a skip-list reply, so latest_reply names a
		// reply the connector does not store.
		{fakeslack.MsgThreadUnstoredLatest, fakeslack.MsgThreadUnstoredLatestSkippedReply, 3},
	}
	phase1 := []thread{
		{fakeslack.MsgThreadBeyondHorizon, fakeslack.MsgThreadBeyondHorizonLateReply, 2},
		{fakeslack.MsgThreadBetween, fakeslack.MsgThreadBetweenLateReply, 2},
		{fakeslack.MsgThreadInsideDOld, fakeslack.MsgThreadInsideDOldLateReply, 2},
		{fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentLateReply, 5},
		{fakeslack.MsgLateRoot, fakeslack.MsgLateRootFirstReply, 1},
		{fakeslack.MsgThreadUnstoredLatest, fakeslack.MsgThreadUnstoredLatestSkippedReply, 3},
	}
	const posted fakeslack.MessageKey = "selftest-posted-reply"
	cases := []struct {
		name  string
		setup func(t *testing.T, r *rig)
		want  []thread
	}{
		{name: "phase 0", setup: func(*testing.T, *rig) {}, want: phase0},
		{name: "after a phase advance", setup: func(t *testing.T, r *rig) {
			r.clock.Advance(time.Hour)
			r.fake.AdvancePhase(t)
		}, want: phase1},
		{name: "after a posted reply", setup: func(t *testing.T, r *rig) {
			r.clock.Advance(time.Hour)
			r.fake.AdvancePhase(t)
			r.clock.Advance(time.Minute)
			r.fake.Post(t, fakeslack.Message{Key: posted, Channel: fakeslack.ChannelPublic, Parent: fakeslack.MsgLateRoot,
				User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(posted)})
		}, want: func() []thread {
			out := slices.Clone(phase1)
			i := slices.IndexFunc(out, func(th thread) bool { return th.root == fakeslack.MsgLateRoot })
			out[i] = thread{fakeslack.MsgLateRoot, posted, 2}
			return out
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			tc.setup(t, r)
			for _, th := range tc.want {
				got := rootState(t, r, th.root)
				want := threadState{}
				if th.latest != "" {
					want = threadState{threadTS: r.fake.MustTS(t, th.root), latest: r.fake.MustTS(t, th.latest), count: th.count}
				}
				if got != want {
					t.Errorf("%s: thread fields %+v, want %+v (latest reply %s)", th.root, got, want, th.latest)
				}
			}
		})
	}
}

func TestClock_TimestampsComeFromTheTestClock(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	anchor := r.clock.Now()
	if !r.fake.Anchor().Equal(anchor) {
		t.Fatalf("Anchor %v, want the clock at Start %v", r.fake.Anchor(), anchor)
	}
	if got, want := r.fake.MustTS(t, fakeslack.MsgThreadRecent), tsAt(anchor.Add(-2*time.Hour)); got != want {
		t.Errorf("phase-0 ts %s, want anchor + offset %s", got, want)
	}
	if ts, ok := r.fake.TS(t, fakeslack.MsgPhaseTopLevel); ok || ts != "" {
		t.Errorf("phase-1 message revealed before AdvancePhase: %q", ts)
	}

	r.clock.Advance(90 * time.Minute)
	revealAt := r.clock.Now()
	if got := r.fake.AdvancePhase(t); got != 1 || r.fake.Phase() != 1 {
		t.Fatalf("AdvancePhase = %d, Phase = %d; want 1", got, r.fake.Phase())
	}
	seen := map[string]fakeslack.MessageKey{}
	var phase1 []fakeslack.MessageKey
	for _, m := range fakeslack.DefaultScenario().Messages {
		if m.Channel == fakeslack.ChannelPublic {
			ts := r.fake.MustTS(t, m.Key)
			if other, dup := seen[ts]; dup {
				t.Errorf("%s and %s share ts %s in one conversation", m.Key, other, ts)
			}
			seen[ts] = m.Key
			if m.Phase == 1 {
				phase1 = append(phase1, m.Key)
			}
		}
	}
	lo := micros(t, tsAt(revealAt))
	for _, k := range phase1 {
		// Collisions are bumped one microsecond, so every phase-1 ts lies
		// within len(phase1) microseconds of the reveal.
		if m := micros(t, r.fake.MustTS(t, k)); m < lo || m >= lo+int64(len(phase1)) {
			t.Errorf("phase-1 %s at %d, want within [%d, %d)", k, m, lo, lo+int64(len(phase1)))
		}
	}

	r.clock.Advance(time.Minute)
	const posted fakeslack.MessageKey = "selftest-posted-top-level"
	ts := r.fake.Post(t, fakeslack.Message{Key: posted, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
		Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(posted)})
	if ts != tsAt(r.clock.Now()) || r.fake.MustTS(t, posted) != ts {
		t.Errorf("posted ts %s, want the clock's reading %s", ts, tsAt(r.clock.Now()))
	}
	if got := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic).Messages; len(got) == 0 || got[0].TS != ts {
		t.Errorf("history's newest message is not the posted one")
	}
}

func TestAuth_TokenAnswers(t *testing.T) {
	t.Parallel()
	type send int
	const (
		bearer send = iota
		formParam
		queryOnGET
	)
	cases := []struct {
		name    string
		token   func(t *testing.T, r *rig) string
		send    send
		wantErr string
	}{
		{name: "bearer header accepted", token: func(_ *testing.T, r *rig) string { return r.token.Reveal() }},
		{name: "token form parameter accepted", token: func(_ *testing.T, r *rig) string { return r.token.Reveal() }, send: formParam},
		{name: "token query parameter on GET accepted", token: func(_ *testing.T, r *rig) string { return r.token.Reveal() }, send: queryOnGET},
		{name: "missing token is not_authed", token: func(*testing.T, *rig) string { return "" }, wantErr: fakeslack.ErrNotAuthed},
		{name: "another user token is invalid_auth", token: func(t *testing.T, _ *rig) string { return testkit.NewSlackUserToken(t).Reveal() },
			wantErr: fakeslack.ErrInvalidAuth},
		{name: "a bot-shaped token is invalid_auth",
			token: func(t *testing.T, _ *rig) string {
				return testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot).Reveal()
			},
			wantErr: fakeslack.ErrInvalidAuth},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			tok := tc.token(t, r)
			var a answer
			switch tc.send {
			case bearer:
				a = client{tb: t, fake: r.fake, token: tok}.call(fakeslack.MethodAuthTest)
			case formParam:
				req, err := http.NewRequest(http.MethodPost, r.fake.URL()+fakeslack.MethodAuthTest,
					strings.NewReader(form(fakeslack.ParamToken, tok).Encode()))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				a = do(t, req)
			case queryOnGET:
				req, err := http.NewRequest(http.MethodGet, r.fake.URL()+fakeslack.MethodAuthTest+"?"+form(fakeslack.ParamToken, tok).Encode(), nil)
				if err != nil {
					t.Fatal(err)
				}
				a = do(t, req)
			}
			if a.status != http.StatusOK || a.OK != (tc.wantErr == "") || a.Error != tc.wantErr {
				t.Errorf("HTTP %d ok=%v error %q, want ok=%v error %q", a.status, a.OK, a.Error, tc.wantErr == "", tc.wantErr)
			}
			if tc.wantErr == "" && a.UserID != fakeslack.UserOwner {
				t.Errorf("auth.test user_id %q, want the owner", a.UserID)
			}
			reqs := r.fake.Requests()
			if r.fake.Count(fakeslack.MethodAuthTest) != 1 || len(reqs) != 1 || reqs[0].Error != tc.wantErr {
				t.Errorf("count %d, log %+v; want one auth.test logged with error %q", r.fake.Count(fakeslack.MethodAuthTest), reqs, tc.wantErr)
			}
		})
	}
}

func TestAuth_RevocationAndReplacement(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	r.c.mustOK(fakeslack.MethodAuthTest)
	r.fake.RevokeToken(t)
	argsFor := map[string][]string{
		fakeslack.MethodConversationsHistory: {fakeslack.ParamChannel, fakeslack.ChannelPublic},
		fakeslack.MethodConversationsReplies: {fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgThreadRecent)},
		fakeslack.MethodConversationsMembers: {fakeslack.ParamChannel, fakeslack.ChannelPublic},
		fakeslack.MethodConversationsInfo:    {fakeslack.ParamChannel, fakeslack.ChannelPublic},
		fakeslack.MethodUsersInfo:            {fakeslack.ParamUser, fakeslack.UserDisplay},
		fakeslack.MethodBotsInfo:             {fakeslack.ParamBot, fakeslack.BotWithUser},
	}
	for _, m := range fakeslack.Methods {
		if a := r.c.call(m, argsFor[m]...); a.status != http.StatusOK || a.OK || a.Error != fakeslack.ErrTokenRevoked {
			t.Errorf("%s with the revoked token: HTTP %d error %q, want %q", m, a.status, a.Error, fakeslack.ErrTokenRevoked)
		}
	}
	replacement := testkit.NewSlackUserToken(t)
	r.fake.AcceptToken(t, replacement.Reveal())
	repl := client{tb: t, fake: r.fake, token: replacement.Reveal()}
	for _, m := range fakeslack.Methods {
		repl.mustOK(m, argsFor[m]...)
	}
	if a := r.c.call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrTokenRevoked {
		t.Errorf("old token after a replacement: error %q, want %q", a.Error, fakeslack.ErrTokenRevoked)
	}
	if a := (client{tb: t, fake: r.fake, token: testkit.NewSlackUserToken(t).Reveal()}).call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrInvalidAuth {
		t.Errorf("unknown token after revocation: error %q, want %q", a.Error, fakeslack.ErrInvalidAuth)
	}
	want := map[string]int{fakeslack.MethodAuthTest: 5}
	for _, m := range fakeslack.Methods[1:] {
		want[m] = 2
	}
	if got := r.fake.Counts(); !mapsEqual(got, want) {
		t.Errorf("counts %v, want %v (every request counted)", got, want)
	}
	// The log and the answers never carry a token.
	logText := fmt.Sprintf("%+v %#v", r.fake.Requests(), r.fake.Requests())
	if n := testkit.CountSecretMatches([]byte(logText), r.token, replacement); n != 0 {
		t.Errorf("request log holds a token: %d match(es)", n)
	}
}

func mapsEqual(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func TestFaults_RateLimitAndServerErrors(t *testing.T) {
	t.Parallel()
	history := fakeslack.MethodConversationsHistory
	type step struct {
		method     string
		noToken    bool
		status     int
		errCode    string
		retryAfter string
	}
	ok := func(m string) step { return step{method: m, status: http.StatusOK} }
	limited := func(m, ra string) step {
		return step{method: m, status: http.StatusTooManyRequests, errCode: fakeslack.ErrRateLimited, retryAfter: ra}
	}
	failed := func(m string, status int) step {
		return step{method: m, status: status, errCode: fakeslack.ErrInternal}
	}
	cases := []struct {
		name  string
		arm   func(t *testing.T, f *fakeslack.Server)
		steps []step
	}{
		{
			name:  "429 exactly N times then normal",
			arm:   func(t *testing.T, f *fakeslack.Server) { f.RateLimitNext(t, history, 2, 7) },
			steps: []step{limited(history, "7"), limited(history, "7"), ok(history)},
		},
		{
			name:  "429 leaves other methods alone",
			arm:   func(t *testing.T, f *fakeslack.Server) { f.RateLimitNext(t, history, 1, 30) },
			steps: []step{ok(fakeslack.MethodUsersInfo), ok(fakeslack.MethodAuthTest), limited(history, "30"), ok(history)},
		},
		{
			name: "429 comes before the token check",
			arm:  func(t *testing.T, f *fakeslack.Server) { f.RateLimitNext(t, fakeslack.MethodAuthTest, 1, 1) },
			steps: []step{
				{method: fakeslack.MethodAuthTest, noToken: true, status: http.StatusTooManyRequests, errCode: fakeslack.ErrRateLimited, retryAfter: "1"},
				{method: fakeslack.MethodAuthTest, noToken: true, status: http.StatusOK, errCode: fakeslack.ErrNotAuthed},
			},
		},
		{
			name: "re-arming replaces the remaining count",
			arm: func(t *testing.T, f *fakeslack.Server) {
				f.RateLimitNext(t, history, 3, 5)
				f.RateLimitNext(t, history, 1, 9)
			},
			steps: []step{limited(history, "9"), ok(history)},
		},
		{
			name: "arming zero disarms",
			arm: func(t *testing.T, f *fakeslack.Server) {
				f.RateLimitNext(t, history, 2, 5)
				f.RateLimitNext(t, history, 0, 5)
			},
			steps: []step{ok(history)},
		},
		{
			name: "5xx exactly N times then normal",
			arm: func(t *testing.T, f *fakeslack.Server) {
				f.FailNext(t, fakeslack.MethodUsersInfo, 2, http.StatusServiceUnavailable)
			},
			steps: []step{failed(fakeslack.MethodUsersInfo, 503), ok(history), failed(fakeslack.MethodUsersInfo, 503), ok(fakeslack.MethodUsersInfo)},
		},
		{
			name: "429 is answered before an armed 5xx",
			arm: func(t *testing.T, f *fakeslack.Server) {
				f.FailNext(t, history, 1, http.StatusInternalServerError)
				f.RateLimitNext(t, history, 1, 2)
			},
			steps: []step{limited(history, "2"), failed(history, 500), ok(history)},
		},
	}
	argsFor := map[string][]string{
		history:                   {fakeslack.ParamChannel, fakeslack.ChannelPublic},
		fakeslack.MethodUsersInfo: {fakeslack.ParamUser, fakeslack.UserDisplay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			tc.arm(t, r.fake)
			wantCounts := map[string]int{}
			for i, s := range tc.steps {
				c := r.c
				if s.noToken {
					c.token = ""
				}
				a := c.call(s.method, argsFor[s.method]...)
				wantCounts[s.method]++
				if a.status != s.status || a.Error != s.errCode || a.OK != (s.errCode == "") || a.retryAfter != s.retryAfter {
					t.Errorf("step %d %s: HTTP %d error %q Retry-After %q, want HTTP %d error %q Retry-After %q",
						i+1, s.method, a.status, a.Error, a.retryAfter, s.status, s.errCode, s.retryAfter)
				}
			}
			if got := r.fake.Counts(); !mapsEqual(got, wantCounts) {
				t.Errorf("counts %v, want %v (injected answers count too)", got, wantCounts)
			}
			reqs := r.fake.Requests()
			if len(reqs) != len(tc.steps) {
				t.Fatalf("log has %d entries, want %d", len(reqs), len(tc.steps))
			}
			for i, s := range tc.steps {
				if reqs[i].Method != s.method || reqs[i].Status != s.status || reqs[i].Error != s.errCode {
					t.Errorf("log entry %d = %s HTTP %d %q, want %s HTTP %d %q", i+1, reqs[i].Method, reqs[i].Status, reqs[i].Error, s.method, s.status, s.errCode)
				}
			}
		})
	}
}

func TestFaults_PerConversationError(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	history := fakeslack.MethodConversationsHistory
	r.fake.SetConversationError(t, history, fakeslack.ChannelPrivate, fakeslack.ErrNotInChannel)

	type probe struct {
		name    string
		c       client
		method  string
		args    []string
		wantErr string
	}
	privateRoot := r.fake.MustTS(t, fakeslack.MsgPrivateParent)
	wrong := client{tb: t, fake: r.fake, token: testkit.NewSlackUserToken(t).Reveal()}
	probes := []probe{
		{"the chosen method and conversation fail", r.c, history, []string{fakeslack.ParamChannel, fakeslack.ChannelPrivate}, fakeslack.ErrNotInChannel},
		{"another conversation is unaffected", r.c, history, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, ""},
		{"another method on the conversation is unaffected", r.c, fakeslack.MethodConversationsReplies,
			[]string{fakeslack.ParamChannel, fakeslack.ChannelPrivate, fakeslack.ParamTS, privateRoot}, ""},
		{"conversations.info on the conversation is unaffected", r.c, fakeslack.MethodConversationsInfo,
			[]string{fakeslack.ParamChannel, fakeslack.ChannelPrivate}, ""},
		{"the token check comes first", wrong, history, []string{fakeslack.ParamChannel, fakeslack.ChannelPrivate}, fakeslack.ErrInvalidAuth},
	}
	for _, p := range probes {
		if a := p.c.call(p.method, p.args...); a.Error != p.wantErr || a.OK != (p.wantErr == "") {
			t.Errorf("%s: error %q, want %q", p.name, a.Error, p.wantErr)
		}
	}
	r.fake.ClearConversationError(t, history, fakeslack.ChannelPrivate)
	r.c.mustOK(history, fakeslack.ParamChannel, fakeslack.ChannelPrivate)
	if got := r.fake.Count(history); got != 4 {
		t.Errorf("history count %d, want 4 (failed requests count too)", got)
	}
	// Every method that takes a `channel` takes a per-conversation error.
	for _, m := range []string{history, fakeslack.MethodConversationsReplies, fakeslack.MethodConversationsMembers, fakeslack.MethodConversationsInfo} {
		args := []string{fakeslack.ParamChannel, fakeslack.ChannelPrivate, fakeslack.ParamTS, privateRoot}
		r.fake.SetConversationError(t, m, fakeslack.ChannelPrivate, fakeslack.ErrNotInChannel)
		if a := r.c.call(m, args...); a.Error != fakeslack.ErrNotInChannel {
			t.Errorf("%s after SetConversationError: error %q, want %q", m, a.Error, fakeslack.ErrNotInChannel)
		}
		r.fake.ClearConversationError(t, m, fakeslack.ChannelPrivate)
		r.c.mustOK(m, args...)
	}
}

func TestObservation_CountersLogAndRecords(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	start := r.clock.Now()
	tick := func() { r.clock.Advance(time.Second) }
	root := r.fake.MustTS(t, fakeslack.MsgThreadRecent)
	oldest := r.fake.MustTS(t, fakeslack.MsgMentionKnown)

	r.c.mustOK(fakeslack.MethodAuthTest)
	tick()
	first := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
		fakeslack.ParamLimit, "2", fakeslack.ParamOldest, oldest, fakeslack.ParamLatest, root, fakeslack.ParamInclusive, "true")
	tick()
	r.c.call(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, root,
		fakeslack.ParamCursor, first.Meta.NextCursor)
	tick()
	r.c.call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserMentionFailing)
	r.c.call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserUnknown)
	r.fake.RateLimitNext(t, fakeslack.MethodUsersInfo, 1, 1)
	r.c.call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDisplay)
	tick()
	r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotWithUser)
	r.c.mustOK(fakeslack.MethodUsersConversations, fakeslack.ParamUser, fakeslack.UserDMPartner, fakeslack.ParamTypes, fakeslack.TypeIM)
	const unknownMethod = "chat.postMessage"
	r.c.call(unknownMethod, fakeslack.ParamChannel, fakeslack.ChannelPublic)
	tick()
	outside, err := http.NewRequest(http.MethodGet, strings.TrimSuffix(r.fake.URL(), fakeslack.APIPath)+"/elsewhere", nil)
	if err != nil {
		t.Fatal(err)
	}
	do(t, outside)

	sec := func(n int) time.Time { return start.Add(time.Duration(n) * time.Second) }
	want := []fakeslack.Request{
		{Seq: 1, Method: fakeslack.MethodAuthTest, At: sec(0), Status: 200},
		{Seq: 2, Method: fakeslack.MethodConversationsHistory, At: sec(1), Channel: fakeslack.ChannelPublic, Limit: "2",
			Oldest: oldest, Latest: root, Inclusive: "true", Status: 200},
		// A history cursor handed to replies is refused, and still logged.
		{Seq: 3, Method: fakeslack.MethodConversationsReplies, At: sec(2), Channel: fakeslack.ChannelPublic, TS: root,
			Cursor: first.Meta.NextCursor, Status: 200, Error: fakeslack.ErrInvalidCursor},
		{Seq: 4, Method: fakeslack.MethodUsersInfo, At: sec(3), User: fakeslack.UserMentionFailing, Status: 200, Error: fakeslack.ErrUserNotFound},
		{Seq: 5, Method: fakeslack.MethodUsersInfo, At: sec(3), User: fakeslack.UserUnknown, Status: 200, Error: fakeslack.ErrUserNotFound},
		{Seq: 6, Method: fakeslack.MethodUsersInfo, At: sec(3), User: fakeslack.UserDisplay, Status: 429, Error: fakeslack.ErrRateLimited},
		{Seq: 7, Method: fakeslack.MethodBotsInfo, At: sec(4), Bot: fakeslack.BotWithUser, Status: 200},
		{Seq: 8, Method: fakeslack.MethodUsersConversations, At: sec(4), User: fakeslack.UserDMPartner, Types: fakeslack.TypeIM, Status: 200},
		{Seq: 9, Method: unknownMethod, At: sec(4), Channel: fakeslack.ChannelPublic, Status: 200, Error: fakeslack.ErrUnknownMethod},
		{Seq: 10, Method: "/elsewhere", At: sec(5), Status: 200, Error: fakeslack.ErrUnknownMethod},
	}
	got := r.fake.Requests()
	if len(got) != len(want) {
		t.Fatalf("log has %d entries, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		want[i].TokenName = fakeslack.OwnerTokenName
		want[i].TeamID, want[i].UserID = fakeslack.TeamID, fakeslack.UserOwner
		if i == len(want)-1 {
			want[i].TokenName, want[i].TeamID, want[i].UserID = fakeslack.UnknownTokenName, "", ""
		}
		g := got[i]
		if !g.At.Equal(want[i].At) {
			t.Errorf("log entry %d stamped %v, want the clock's reading %v", i+1, g.At, want[i].At)
		}
		g.At = want[i].At
		if g != want[i] {
			t.Errorf("log entry %d:\n got %+v\nwant %+v", i+1, g, want[i])
		}
	}
	wantCounts := map[string]int{
		fakeslack.MethodAuthTest: 1, fakeslack.MethodConversationsHistory: 1, fakeslack.MethodConversationsReplies: 1,
		fakeslack.MethodUsersInfo: 3, fakeslack.MethodBotsInfo: 1, fakeslack.MethodUsersConversations: 1,
		unknownMethod: 1, "/elsewhere": 1,
	}
	if c := r.fake.Counts(); !mapsEqual(c, wantCounts) || r.fake.Total() != len(want) {
		t.Errorf("counts %v total %d, want %v total %d", c, r.fake.Total(), wantCounts, len(want))
	}
	for m, n := range wantCounts {
		if r.fake.Count(m) != n {
			t.Errorf("Count(%s) = %d, want %d", m, r.fake.Count(m), n)
		}
	}
	// Every ID users.info was asked about, whatever the answer; the
	// `user` of another method is not a users.info question.
	wantAsked := []string{fakeslack.UserUnknown, fakeslack.UserDisplay, fakeslack.UserMentionFailing}
	if ids := r.fake.UsersInfoIDs(); !slices.Equal(ids, wantAsked) {
		t.Errorf("UsersInfoIDs %v, want sorted %v", ids, wantAsked)
	}
	if !r.fake.UsersInfoAsked(fakeslack.UserDisplay) || r.fake.UsersInfoAsked(fakeslack.UserDMPartner) {
		t.Errorf("UsersInfoAsked: want true for an ID asked under a 429, false for one only named to users.conversations")
	}
	if u := r.fake.UnknownMethods(); !slices.Equal(u, []string{unknownMethod, "/elsewhere"}) {
		t.Errorf("UnknownMethods %v, want [%s /elsewhere]", u, unknownMethod)
	}
}

func TestObservation_ConcurrentRequestsAreAllCounted(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	const workers, each = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, workers*each)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				// Plain HTTP here: Fatalf may not run off the test goroutine.
				req, err := http.NewRequest(http.MethodPost, r.fake.URL()+fakeslack.MethodUsersInfo,
					strings.NewReader(form(fakeslack.ParamUser, fakeslack.UserDisplay).Encode()))
				if err == nil {
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					req.Header.Set("Authorization", "Bearer "+r.token.Reveal())
					var resp *http.Response
					if resp, err = httpClient.Do(req); err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				}
				if err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("request: %v", err)
	}
	reqs := r.fake.Requests()
	if r.fake.Count(fakeslack.MethodUsersInfo) != workers*each || len(reqs) != workers*each {
		t.Fatalf("count %d, log %d; want %d each", r.fake.Count(fakeslack.MethodUsersInfo), len(reqs), workers*each)
	}
	for i, q := range reqs {
		if q.Seq != i+1 {
			t.Fatalf("log entry %d has Seq %d; Seq must follow arrival order", i+1, q.Seq)
		}
	}
}

func TestControls_VisibleOnTheNextCall(t *testing.T) {
	t.Parallel()
	usersInfo := func(c client, id string) answer { return c.call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, id) }
	botsInfo := func(c client, id string) answer { return c.call(fakeslack.MethodBotsInfo, fakeslack.ParamBot, id) }
	members := func(c client, ch string) []string {
		return walk(c, fakeslack.MethodConversationsMembers, memberIDs, fakeslack.ParamChannel, ch).items
	}
	cases := []struct {
		name  string
		check func(t *testing.T, r *rig)
	}{
		{"set a user's bot flag", func(t *testing.T, r *rig) {
			// Each setting is what the very next users.info reports.
			for _, step := range []struct {
				flag    fakeslack.BotFlag
				present bool
				isBot   bool
			}{
				{fakeslack.BotFlagAbsent, false, false},
				{fakeslack.BotFlagTrue, true, true},
				{fakeslack.BotFlagFalse, true, false},
				{fakeslack.BotFlagAbsent, false, false},
			} {
				r.fake.SetBotFlag(t, fakeslack.UserDisplay, step.flag)
				a := usersInfo(r.c, fakeslack.UserDisplay)
				present, isBot := botFlagOf(t, a)
				if present != step.present || isBot != step.isBot {
					t.Errorf("after SetBotFlag(%d): is_bot present %v value %v, want present %v value %v",
						step.flag, present, isBot, step.present, step.isBot)
				}
				if u := a.userObject(t); u.Profile.DisplayName != fakeslack.DisplayUserDisplayName {
					t.Errorf("after SetBotFlag(%d): display %q; the rest of the record must not change", step.flag, u.Profile.DisplayName)
				}
			}
			// Another user's flag is untouched.
			if present, isBot := botFlagOf(t, usersInfo(r.c, fakeslack.UserBot)); !present || !isBot {
				t.Errorf("%s is_bot present %v value %v, want true", fakeslack.UserBot, present, isBot)
			}
		}},
		{"rename a user", func(t *testing.T, r *rig) {
			r.fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
			u := usersInfo(r.c, fakeslack.UserDisplay).userObject(t)
			if u.Profile.DisplayName != fakeslack.RenamedDisplayName || u.RealName != fakeslack.DisplayUserRealName {
				t.Errorf("after rename: display %q real %q, want %q and the old real name", u.Profile.DisplayName, u.RealName, fakeslack.RenamedDisplayName)
			}
		}},
		{"edit a message's source text", func(t *testing.T, r *rig) {
			r.clock.Advance(time.Minute)
			text := fakeslack.TokenPublic + " " + fakeslack.MessageToken(fakeslack.MsgMentionKnown) + " " + fakeslack.Mention(fakeslack.UserRealOnly)
			r.fake.EditText(t, fakeslack.MsgMentionKnown, text)
			ts := r.fake.MustTS(t, fakeslack.MsgMentionKnown)
			msgs := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
				fakeslack.ParamOldest, ts, fakeslack.ParamLatest, ts, fakeslack.ParamInclusive, "true").Messages
			if len(msgs) != 1 || msgs[0].Text != text || msgs[0].Edited == nil || msgs[0].Edited.TS != tsAt(r.clock.Now()) {
				t.Errorf("after edit: %+v, want the new text marked edited at the clock", msgs)
			}
			if r.fake.Text(t, fakeslack.MsgMentionKnown) != text {
				t.Errorf("Text does not return the edited text")
			}
		}},
		{"mark a message edited and keep its text", func(t *testing.T, r *rig) {
			text := r.fake.Text(t, fakeslack.MsgMentionKnown)
			r.clock.Advance(time.Minute)
			r.fake.MarkEdited(t, fakeslack.MsgMentionKnown)
			ts := r.fake.MustTS(t, fakeslack.MsgMentionKnown)
			msgs := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
				fakeslack.ParamOldest, ts, fakeslack.ParamLatest, ts, fakeslack.ParamInclusive, "true").Messages
			if len(msgs) != 1 || msgs[0].Text != text || msgs[0].Edited == nil || msgs[0].Edited.TS != tsAt(r.clock.Now()) {
				t.Errorf("after MarkEdited: %+v, want the unchanged text %q marked edited at the clock", msgs, text)
			}
		}},
		{"add a member", func(t *testing.T, r *rig) {
			r.fake.AddMember(t, fakeslack.ChannelPublic, fakeslack.UserDMPartner)
			if got := members(r.c, fakeslack.ChannelPublic); !slices.Contains(got, fakeslack.UserDMPartner) || !slices.Equal(got, r.fake.Members(t, fakeslack.ChannelPublic)) {
				t.Errorf("members %v after adding %s; Members() %v", got, fakeslack.UserDMPartner, r.fake.Members(t, fakeslack.ChannelPublic))
			}
			uc := r.c.mustOK(fakeslack.MethodUsersConversations, fakeslack.ParamUser, fakeslack.UserDMPartner)
			if !slices.Equal(channelIDs(uc), []string{fakeslack.ChannelPublic}) {
				t.Errorf("users.conversations of the new member: %v, want [%s]", channelIDs(uc), fakeslack.ChannelPublic)
			}
		}},
		{"remove a member", func(t *testing.T, r *rig) {
			r.fake.RemoveMember(t, fakeslack.ChannelPrivate, fakeslack.UserDeleted)
			want := []string{fakeslack.UserOwner, fakeslack.UserRealOnly, fakeslack.UserUsernameOnly}
			if got := members(r.c, fakeslack.ChannelPrivate); !slices.Equal(got, want) {
				t.Errorf("members %v, want %v", got, want)
			}
		}},
		{"make users.info fail and succeed", func(t *testing.T, r *rig) {
			r.fake.SetUserLookupError(t, fakeslack.UserDisplay, fakeslack.ErrUserNotFound)
			if a := usersInfo(r.c, fakeslack.UserDisplay); a.Error != fakeslack.ErrUserNotFound {
				t.Errorf("after SetUserLookupError: error %q", a.Error)
			}
			r.fake.ClearUserLookupError(t, fakeslack.UserDisplay)
			if a := usersInfo(r.c, fakeslack.UserDisplay); !a.OK {
				t.Errorf("after ClearUserLookupError: error %q", a.Error)
			}
			if a := usersInfo(r.c, fakeslack.UserMentionFailing); a.Error != fakeslack.ErrUserNotFound {
				t.Errorf("scenario lookup failure: error %q, want %q", a.Error, fakeslack.ErrUserNotFound)
			}
			r.fake.ClearUserLookupError(t, fakeslack.UserMentionFailing)
			if u := usersInfo(r.c, fakeslack.UserMentionFailing).userObject(t); u.Profile.DisplayName != fakeslack.MentionFailingDisplayName {
				t.Errorf("cleared scenario failure: display %q, want %q", u.Profile.DisplayName, fakeslack.MentionFailingDisplayName)
			}
		}},
		{"make bots.info fail and succeed", func(t *testing.T, r *rig) {
			r.fake.SetBotLookupError(t, fakeslack.BotNoUser, fakeslack.ErrBotNotFound)
			if a := botsInfo(r.c, fakeslack.BotNoUser); a.Error != fakeslack.ErrBotNotFound {
				t.Errorf("after SetBotLookupError: error %q", a.Error)
			}
			r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotWithUser)
			r.fake.ClearBotLookupError(t, fakeslack.BotNoUser)
			if b := botsInfo(r.c, fakeslack.BotNoUser).Bot; b == nil || b.Name != fakeslack.BotNoUserName {
				t.Errorf("after ClearBotLookupError: bot %+v, want %s", b, fakeslack.BotNoUserName)
			}
		}},
		{"change the token owner", func(t *testing.T, r *rig) {
			r.fake.SetOwner(t, fakeslack.UserDMPartner)
			if a := r.c.mustOK(fakeslack.MethodAuthTest); a.UserID != fakeslack.UserDMPartner {
				t.Errorf("auth.test user_id %q, want the new owner", a.UserID)
			}
			if a := r.c.call(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPrivate); a.Error != fakeslack.ErrChannelNotFound {
				t.Errorf("private channel the new owner is not in: error %q, want %q", a.Error, fakeslack.ErrChannelNotFound)
			}
			r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.DMOwner)
			uc := r.c.mustOK(fakeslack.MethodUsersConversations, fakeslack.ParamTypes, fakeslack.TypeIM+","+fakeslack.TypeMPIM)
			if want := sortedIDs(fakeslack.DMOwner, fakeslack.GroupDMOwner); !slices.Equal(channelIDs(uc), want) {
				t.Errorf("users.conversations of the new owner %v, want %v", channelIDs(uc), want)
			}
		}},
		{"owner removed from a private channel cannot see it", func(t *testing.T, r *rig) {
			r.fake.RemoveMember(t, fakeslack.ChannelPrivate, fakeslack.UserOwner)
			root := r.fake.MustTS(t, fakeslack.MsgPrivateParent)
			for _, m := range []string{fakeslack.MethodConversationsHistory, fakeslack.MethodConversationsReplies,
				fakeslack.MethodConversationsMembers, fakeslack.MethodConversationsInfo} {
				if a := r.c.call(m, fakeslack.ParamChannel, fakeslack.ChannelPrivate, fakeslack.ParamTS, root); a.Error != fakeslack.ErrChannelNotFound {
					t.Errorf("%s: error %q, want %q", m, a.Error, fakeslack.ErrChannelNotFound)
				}
			}
			r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.check(t, newRig(t, fakeslack.Options{}))
		})
	}
}

func TestAttributionScenario_ServesTheAttributionFamily(t *testing.T) {
	t.Parallel()
	sc := fakeslack.AttributionScenario()
	r := newRig(t, fakeslack.Options{Scenario: &sc})

	// Each added message is served in ChannelPublic's history with the
	// author fields its family names.
	want := map[fakeslack.MessageKey][2]string{
		fakeslack.MsgUnattributed:     {"", ""},
		fakeslack.MsgBotDeleted:       {"", fakeslack.BotDeleted},
		fakeslack.MsgBotLookupFailing: {"", fakeslack.BotLookupFailing},
	}
	for key, author := range want {
		ts := r.fake.MustTS(t, key)
		msgs := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
			fakeslack.ParamOldest, ts, fakeslack.ParamLatest, ts, fakeslack.ParamInclusive, "true").Messages
		if len(msgs) != 1 || msgs[0].User != author[0] || msgs[0].BotID != author[1] || !strings.Contains(msgs[0].Text, fakeslack.MessageToken(key)) {
			t.Errorf("%s: history %+v, want one message with user %q, bot_id %q and its token", key, msgs, author[0], author[1])
		}
	}
	if b := r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotDeleted).Bot; b == nil || !b.Deleted || b.Name != fakeslack.BotDeletedName || b.UserID != "" {
		t.Errorf("bots.info %s = %+v, want deleted, named, no user", fakeslack.BotDeleted, b)
	}
	if a := r.c.call(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotLookupFailing); a.Error != fakeslack.ErrBotNotFound {
		t.Errorf("bots.info %s: error %q, want %q", fakeslack.BotLookupFailing, a.Error, fakeslack.ErrBotNotFound)
	}
	r.fake.ClearBotLookupError(t, fakeslack.BotLookupFailing)
	if b := r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotLookupFailing).Bot; b == nil || b.Name != fakeslack.BotLookupFailingName {
		t.Errorf("bots.info %s after the error cleared = %+v", fakeslack.BotLookupFailing, b)
	}

	// The default scenario is untouched by the variant.
	def := fakeslack.DefaultScenario()
	if len(sc.Messages) != len(def.Messages)+len(want) || len(def.BotLookupErrors) != 0 {
		t.Errorf("variant adds %d messages to the default's %d (default bot lookup errors %v); want %d added, none in the default",
			len(sc.Messages)-len(def.Messages), len(def.Messages), def.BotLookupErrors, len(want))
	}
}

// botFlagOf reports whether users.info's user object carries `is_bot`
// at all, and its value.
func botFlagOf(tb testing.TB, a answer) (present, isBot bool) {
	tb.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(a.User, &fields); err != nil {
		tb.Fatalf("decode users.info user: %v (answer %s)", err, a.raw)
	}
	raw, ok := fields["is_bot"]
	if !ok {
		return false, false
	}
	if err := json.Unmarshal(raw, &isBot); err != nil {
		tb.Fatalf("decode is_bot %s: %v", raw, err)
	}
	return true, isBot
}

func TestDMListScenario_ServesTheDMFamily(t *testing.T) {
	t.Parallel()
	sc := fakeslack.DMListScenario()
	r := newRig(t, fakeslack.Options{Scenario: &sc})
	owner := fakeslack.UserOwner
	channelTypes := fakeslack.TypePublicChannel + "," + fakeslack.TypePrivateChannel

	// Each partner: its DM, the DM's message and token, the channels it
	// is in, and its bot flag (present and value).
	partners := []struct {
		user, dm, token string
		msg             fakeslack.MessageKey
		// author is the message's `user`; "" for the bot-ID-only one.
		author      string
		channels    []string
		flagPresent bool
		isBot       bool
	}{
		{fakeslack.UserDMBotPublic, fakeslack.DMBotPublic, fakeslack.TokenDMBotPublic, fakeslack.MsgDMBotPublic, fakeslack.UserDMBotPublic,
			[]string{fakeslack.ChannelPublic}, true, true},
		{fakeslack.UserDMBotPrivate, fakeslack.DMBotPrivate, fakeslack.TokenDMBotPrivate, fakeslack.MsgDMBotPrivate, fakeslack.UserDMBotPrivate,
			[]string{fakeslack.ChannelPrivate}, true, true},
		{fakeslack.UserDMBotOffAllowlist, fakeslack.DMBotOffAllowlist, fakeslack.TokenDMBotOffAllowlist, fakeslack.MsgDMBotOffAllowlist, fakeslack.UserDMBotOffAllowlist,
			[]string{fakeslack.ChannelOffAllowlist}, true, true},
		{fakeslack.UserDMBotUnknownFlag, fakeslack.DMBotUnknownFlag, fakeslack.TokenDMBotUnknownFlag, fakeslack.MsgDMBotUnknownFlag, fakeslack.UserDMBotUnknownFlag,
			[]string{fakeslack.ChannelPublic}, false, false},
		{fakeslack.UserDMBotIntegration, fakeslack.DMBotIntegration, fakeslack.TokenDMBotIntegration, fakeslack.MsgDMBotIntegration, "",
			nil, true, true},
		{fakeslack.UserDMBotAdd, fakeslack.DMBotAdd, fakeslack.TokenDMBotAdd, fakeslack.MsgDMBotAdd, fakeslack.UserDMBotAdd,
			nil, true, true},
		{fakeslack.UserDMNonBot, fakeslack.DMNonBot, fakeslack.TokenDMNonBot, fakeslack.MsgDMNonBot, fakeslack.UserDMNonBot,
			nil, true, false},
		{fakeslack.UserDMBotOnlyExcluded, fakeslack.DMBotOnlyExcluded, fakeslack.TokenDMBotOnlyExcluded, fakeslack.MsgDMBotOnlyExcluded, fakeslack.UserDMBotOnlyExcluded,
			[]string{fakeslack.ChannelPublic}, true, true},
		// The default scenario's human DM partner, in no channel.
		{fakeslack.UserDMPartner, fakeslack.DMOwner, fakeslack.TokenDM, fakeslack.MsgDMPartner, fakeslack.UserDMPartner,
			nil, true, false},
	}

	// The owner's 1:1 DM listing: every partner's DM and the self-DM,
	// never the bot-to-bot DM.
	wantIMs := []string{fakeslack.DMSelf}
	for _, p := range partners {
		wantIMs = append(wantIMs, p.dm)
	}
	if got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamTypes, fakeslack.TypeIM).items; !slices.Equal(got, sortedIDs(wantIMs...)) {
		t.Errorf("owner's im listing %v, want %v", got, sortedIDs(wantIMs...))
	}
	if got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamTypes, fakeslack.TypeMPIM).items; !slices.Equal(got, sortedIDs(fakeslack.GroupDMOwner, fakeslack.GroupDMBots)) {
		t.Errorf("owner's mpim listing %v, want %v", got, sortedIDs(fakeslack.GroupDMOwner, fakeslack.GroupDMBots))
	}

	for _, p := range partners {
		t.Run(p.user, func(t *testing.T) {
			// The DM's members are exactly its two parties.
			if got := walk(r.c, fakeslack.MethodConversationsMembers, memberIDs, fakeslack.ParamChannel, p.dm).items; !slices.Equal(got, sortedIDs(owner, p.user)) {
				t.Errorf("members of %s = %v, want exactly %v", p.dm, got, sortedIDs(owner, p.user))
			}
			want := apiConv{ID: p.dm, IsIM: true, IsPrivate: true, IsMember: true, User: p.user}
			if a := r.c.mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, p.dm); a.Channel == nil || *a.Channel != want {
				t.Errorf("info of %s = %+v, want %+v", p.dm, a.Channel, want)
			}
			// Its history holds its message, carrying the DM's token.
			ts := r.fake.MustTS(t, p.msg)
			hist := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, p.dm).Messages
			found := false
			for _, m := range hist {
				if !strings.HasPrefix(m.Text, p.token+" ") {
					t.Errorf("%s message %s text %q lacks the DM token %q", p.dm, m.TS, m.Text, p.token)
				}
				if m.TS == ts {
					found = true
					if m.User != p.author {
						t.Errorf("%s: %s has user %q, want %q", p.dm, p.msg, m.User, p.author)
					}
				}
			}
			if !found {
				t.Errorf("%s history %+v lacks %s", p.dm, hist, p.msg)
			}
			// The channels the partner is in.
			if got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamUser, p.user, fakeslack.ParamTypes, channelTypes).items; !slices.Equal(got, sortedIDs(p.channels...)) {
				t.Errorf("channels of %s = %v, want %v", p.user, got, sortedIDs(p.channels...))
			}
			// The bot flag; an unknown one has no `is_bot` key at all.
			a := r.c.mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, p.user)
			if present, isBot := botFlagOf(t, a); present != p.flagPresent || isBot != p.isBot {
				t.Errorf("users.info %s is_bot present %v value %v, want present %v value %v (record %s)",
					p.user, present, isBot, p.flagPresent, p.isBot, a.raw)
			}
		})
	}

	t.Run("integration-style bot", func(t *testing.T) {
		m := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.DMBotIntegration).Messages
		if len(m) != 1 || m[0].User != "" || m[0].BotID != fakeslack.BotDMIntegration || m[0].Subtype != fakeslack.SubtypeBotMessage {
			t.Errorf("integration DM history %+v, want one bot-ID-only message of %s", m, fakeslack.BotDMIntegration)
		}
		if b := r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotDMIntegration).Bot; b == nil || b.UserID != fakeslack.UserDMBotIntegration || b.Name != fakeslack.BotDMIntegrationName {
			t.Errorf("bots.info %s = %+v, want user %s", fakeslack.BotDMIntegration, b, fakeslack.UserDMBotIntegration)
		}
		if u := r.c.mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDMBotIntegration).userObject(t); u.Profile.BotID != fakeslack.BotDMIntegration {
			t.Errorf("users.info %s profile.bot_id %q, want %s", fakeslack.UserDMBotIntegration, u.Profile.BotID, fakeslack.BotDMIntegration)
		}
	})

	t.Run("roster bot is in a channel and has no DM", func(t *testing.T) {
		got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamUser, fakeslack.UserDMBotRoster,
			fakeslack.ParamTypes, channelTypes+","+fakeslack.TypeIM+","+fakeslack.TypeMPIM).items
		if !slices.Equal(got, []string{fakeslack.ChannelPublic}) {
			t.Errorf("conversations of %s = %v, want [%s]", fakeslack.UserDMBotRoster, got, fakeslack.ChannelPublic)
		}
		if present, isBot := botFlagOf(t, r.c.mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDMBotRoster)); !present || !isBot {
			t.Errorf("%s is_bot present %v value %v, want true", fakeslack.UserDMBotRoster, present, isBot)
		}
	})

	t.Run("self-DM", func(t *testing.T) {
		// One party, the owner: members answer it once, and the
		// conversation's `user` is the owner.
		if got := walk(r.c, fakeslack.MethodConversationsMembers, memberIDs, fakeslack.ParamChannel, fakeslack.DMSelf).items; !slices.Equal(got, []string{owner}) {
			t.Errorf("members of the self-DM = %v, want [%s]", got, owner)
		}
		want := apiConv{ID: fakeslack.DMSelf, IsIM: true, IsPrivate: true, IsMember: true, User: owner}
		if a := r.c.mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.DMSelf); a.Channel == nil || *a.Channel != want {
			t.Errorf("info of the self-DM = %+v, want %+v", a.Channel, want)
		}
		m := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.DMSelf).Messages
		if len(m) != 1 || m[0].User != owner || m[0].TS != r.fake.MustTS(t, fakeslack.MsgDMSelf) || !strings.HasPrefix(m[0].Text, fakeslack.TokenDMSelf+" ") {
			t.Errorf("self-DM history %+v, want %s by the owner", m, fakeslack.MsgDMSelf)
		}
	})

	t.Run("bot-to-bot DM is invisible to the owner", func(t *testing.T) {
		for _, m := range []string{fakeslack.MethodConversationsHistory, fakeslack.MethodConversationsMembers, fakeslack.MethodConversationsInfo} {
			if a := r.c.call(m, fakeslack.ParamChannel, fakeslack.DMBotToBot); a.Error != fakeslack.ErrChannelNotFound {
				t.Errorf("%s of the bot-to-bot DM: error %q, want %q", m, a.Error, fakeslack.ErrChannelNotFound)
			}
		}
		// Not listed for either bot either: the owner shares no
		// membership in it.
		for _, u := range []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate} {
			got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamUser, u, fakeslack.ParamTypes, fakeslack.TypeIM).items
			if slices.Contains(got, fakeslack.DMBotToBot) {
				t.Errorf("users.conversations of %s lists the bot-to-bot DM: %v", u, got)
			}
		}
		// The scenario does hold it, with its two bots.
		if got := r.fake.Members(t, fakeslack.DMBotToBot); !slices.Equal(got, sortedIDs(fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate)) {
			t.Errorf("bot-to-bot DM members %v", got)
		}
		if _, ok := r.fake.TS(t, fakeslack.MsgDMBotToBot); !ok {
			t.Errorf("%s is not revealed", fakeslack.MsgDMBotToBot)
		}
	})

	t.Run("group DM with two bots", func(t *testing.T) {
		want := apiConv{ID: fakeslack.GroupDMBots, Name: fakeslack.GroupDMBotsName, IsMPIM: true, IsPrivate: true, IsMember: true}
		if a := r.c.mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.GroupDMBots); a.Channel == nil || *a.Channel != want {
			t.Errorf("info of %s = %+v, want %+v", fakeslack.GroupDMBots, a.Channel, want)
		}
		if got, w := walk(r.c, fakeslack.MethodConversationsMembers, memberIDs, fakeslack.ParamChannel, fakeslack.GroupDMBots).items,
			sortedIDs(owner, fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate); !slices.Equal(got, w) {
			t.Errorf("members of %s = %v, want %v", fakeslack.GroupDMBots, got, w)
		}
	})

	// The default scenario holds none of the family: none of its users
	// is a member of any default conversation, and no default user has
	// an unknown bot flag.
	def := fakeslack.DefaultScenario()
	family := map[string]bool{}
	for _, u := range sc.Users[len(def.Users):] {
		family[u.ID] = true
	}
	if len(family) == 0 || len(sc.Conversations) <= len(def.Conversations) {
		t.Fatalf("fixture: DMListScenario adds no user or conversation")
	}
	for _, u := range def.Users {
		if family[u.ID] || u.BotFlagAbsent {
			t.Errorf("DefaultScenario holds DM-family user %s", u.ID)
		}
	}
	for _, c := range def.Conversations {
		for _, m := range c.Members {
			if family[m] {
				t.Errorf("DefaultScenario conversation %s holds DM-family member %s", c.ID, m)
			}
		}
	}
}

func TestObservation_TypesRecordedVerbatim(t *testing.T) {
	t.Parallel()
	sc := fakeslack.DMListScenario()
	r := newRig(t, fakeslack.Options{Scenario: &sc})
	// The `types` parameter is logged exactly as sent: order, spacing
	// and absence kept, never normalised.
	sent := []string{
		fakeslack.TypeIM,
		fakeslack.TypeMPIM + "," + fakeslack.TypeIM,
		fakeslack.TypeIM + ", " + fakeslack.TypePublicChannel,
		"",
	}
	for _, types := range sent {
		args := []string{}
		if types != "" {
			args = append(args, fakeslack.ParamTypes, types)
		}
		r.c.mustOK(fakeslack.MethodUsersConversations, args...)
	}
	// Another method's `types`-free entry records none.
	r.c.mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDMBotPublic)
	got := r.fake.Requests()
	if len(got) != len(sent)+1 {
		t.Fatalf("log has %d entries, want %d", len(got), len(sent)+1)
	}
	for i, types := range sent {
		if got[i].Method != fakeslack.MethodUsersConversations || got[i].Types != types {
			t.Errorf("entry %d: method %s types %q, want %s types %q", i+1, got[i].Method, got[i].Types, fakeslack.MethodUsersConversations, types)
		}
	}
	if last := got[len(sent)]; last.Types != "" {
		t.Errorf("users.info entry types %q, want none", last.Types)
	}
}

func TestControls_HideReplyKeepsTheRootsThreadFields(t *testing.T) {
	t.Parallel()
	const posted fakeslack.MessageKey = "selftest-posted-after-hide"
	without := func(all []string, drop ...string) []string {
		return slices.DeleteFunc(slices.Clone(all), func(ts string) bool { return slices.Contains(drop, ts) })
	}
	cases := []struct {
		name   string
		root   fakeslack.MessageKey
		hide   []fakeslack.MessageKey
		post   bool
		latest fakeslack.MessageKey
		count  int
	}{
		// The newest reply is also a broadcast reply in history.
		{name: "the newest of several", root: fakeslack.MsgThreadRecent,
			hide: []fakeslack.MessageKey{fakeslack.MsgThreadRecentBroadcast}, latest: fakeslack.MsgThreadRecentBroadcast, count: 4},
		{name: "the only reply", root: fakeslack.MsgThreadInsideDOld,
			hide: []fakeslack.MessageKey{fakeslack.MsgThreadInsideDOldReply}, latest: fakeslack.MsgThreadInsideDOldReply, count: 1},
		{name: "then a reply is posted", root: fakeslack.MsgThreadInsideDOld,
			hide: []fakeslack.MessageKey{fakeslack.MsgThreadInsideDOldReply}, post: true, latest: posted, count: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			thread := threadTS(t, r.fake, tc.root)
			hidden := tsOf(t, r.fake, tc.hide...)
			for _, k := range tc.hide {
				r.fake.HideReply(t, k)
			}
			want := without(thread, hidden...)
			if tc.post {
				r.clock.Advance(time.Minute)
				want = append(want, r.fake.Post(t, fakeslack.Message{Key: posted, Channel: fakeslack.ChannelPublic, Parent: tc.root,
					User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(posted)}))
			}

			// The root still counts the hidden replies.
			got := rootState(t, r, tc.root)
			if w := (threadState{threadTS: thread[0], latest: r.fake.MustTS(t, tc.latest), count: tc.count}); got != w {
				t.Errorf("root thread fields %+v, want %+v", got, w)
			}
			// conversations.replies serves the rest, the root heading
			// every page.
			rootTS := thread[0]
			served := walk(r.c, fakeslack.MethodConversationsReplies, messageTS,
				fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, rootTS)
			if got := append([]string{rootTS}, without(served.items, rootTS)...); !slices.Equal(got, want) {
				t.Errorf("replies served %v, want %v", got, want)
			}
			// A hidden reply is neither a thread handle nor in history.
			hist := walk(r.c, fakeslack.MethodConversationsHistory, messageTS, fakeslack.ParamChannel, fakeslack.ChannelPublic).items
			for _, ts := range hidden {
				if a := r.c.call(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, ts); a.Error != fakeslack.ErrThreadNotFound {
					t.Errorf("replies naming the hidden reply %s: error %q, want %q", ts, a.Error, fakeslack.ErrThreadNotFound)
				}
				if slices.Contains(hist, ts) {
					t.Errorf("history still shows the hidden reply %s", ts)
				}
			}
		})
	}

	// Other threads are untouched.
	r := newRig(t, fakeslack.Options{})
	r.fake.HideReply(t, fakeslack.MsgThreadRecentBroadcast)
	if got := rootState(t, r, fakeslack.MsgThreadInsideDOld); got.latest != r.fake.MustTS(t, fakeslack.MsgThreadInsideDOldReply) || got.count != 1 {
		t.Errorf("another thread's fields %+v changed", got)
	}
	if !slices.Contains(walk(r.c, fakeslack.MethodConversationsHistory, messageTS, fakeslack.ParamChannel, fakeslack.ChannelPublic).items,
		r.fake.MustTS(t, fakeslack.MsgThreadRecent)) {
		t.Errorf("history no longer shows the root of the hidden reply")
	}
}

// historyMsg returns the message history serves at ts in ChannelPublic,
// or nil when it serves none there.
func historyMsg(tb testing.TB, r *rig, ts string) *apiMsg {
	tb.Helper()
	for _, m := range r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
		fakeslack.ParamOldest, ts, fakeslack.ParamLatest, ts, fakeslack.ParamInclusive, "true").Messages {
		if m.TS == ts {
			return &m
		}
	}
	return nil
}

func TestControls_DeleteMessageAndThread(t *testing.T) {
	t.Parallel()
	type keys = []fakeslack.MessageKey
	cases := []struct {
		name     string
		scenario func() fakeslack.Scenario
		// deleteMsgs are deleted with DeleteMessage, in order; thread,
		// when set, with DeleteThread.
		deleteMsgs keys
		thread     fakeslack.MessageKey
		// root is the thread whose state is checked; served are the
		// replies it still serves, oldest first (nil: the thread is
		// gone, every handle answers thread_not_found).
		root   fakeslack.MessageKey
		served keys
		// tombstone: the root is served as a tombstone.
		tombstone bool
		// gone are the messages history no longer serves.
		gone keys
	}{
		{name: "a reply", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanThreadReply},
			root:       fakeslack.MsgRescanThread, served: keys{fakeslack.MsgRescanThreadSecondReply}},
		// latest_reply moves back to the reply before it.
		{name: "the newest reply", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanThreadSecondReply},
			root:       fakeslack.MsgRescanThread, served: keys{fakeslack.MsgRescanThreadReply}},
		// Unlike HideReply, the root no longer counts it, and history no
		// longer serves it.
		{name: "a broadcast reply", scenario: fakeslack.DefaultScenario,
			deleteMsgs: keys{fakeslack.MsgThreadRecentBroadcast},
			root:       fakeslack.MsgThreadRecent,
			served:     keys{fakeslack.MsgThreadRecentReply, fakeslack.MsgThreadRecentSkippedReply, fakeslack.MsgThreadRecentFileOnlyReply},
			gone:       keys{fakeslack.MsgThreadRecentBroadcast}},
		{name: "a top-level message", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanTop},
			root:       fakeslack.MsgRescanTop, gone: keys{fakeslack.MsgRescanTop}},
		{name: "a parent with replies becomes a tombstone", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanThread},
			root:       fakeslack.MsgRescanThread, served: keys{fakeslack.MsgRescanThreadReply, fakeslack.MsgRescanThreadSecondReply},
			tombstone: true},
		{name: "a tombstone loses a reply", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanThread, fakeslack.MsgRescanThreadSecondReply},
			root:       fakeslack.MsgRescanThread, served: keys{fakeslack.MsgRescanThreadReply}, tombstone: true},
		{name: "a tombstone loses its last reply", scenario: fakeslack.RescanScenario,
			deleteMsgs: keys{fakeslack.MsgRescanThread, fakeslack.MsgRescanThreadReply, fakeslack.MsgRescanThreadSecondReply},
			root:       fakeslack.MsgRescanThread, gone: keys{fakeslack.MsgRescanThread}},
		{name: "a whole thread", scenario: fakeslack.RescanScenario,
			thread: fakeslack.MsgRescanGoneThread,
			root:   fakeslack.MsgRescanGoneThread, gone: keys{fakeslack.MsgRescanGoneThread}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := tc.scenario()
			r := newRig(t, fakeslack.Options{Scenario: &sc})
			before := walk(r.c, fakeslack.MethodConversationsHistory, messageTS, fakeslack.ParamChannel, fakeslack.ChannelPublic).items
			rootTS := r.fake.MustTS(t, tc.root)
			thread := []string{rootTS}
			for _, m := range sc.Messages {
				if m.Parent == tc.root && m.Phase == 0 {
					thread = append(thread, r.fake.MustTS(t, m.Key))
				}
			}
			// Every message of the thread before the delete, and the
			// deleted messages: the handles that answer thread_not_found
			// once the thread is gone.
			handles := append(slices.Clone(thread), tsOf(t, r.fake, append(slices.Clone(tc.deleteMsgs), tc.gone...)...)...)
			for _, k := range tc.deleteMsgs {
				r.fake.DeleteMessage(t, k)
			}
			if tc.thread != "" {
				r.fake.DeleteThread(t, tc.thread)
			}

			// History: exactly the gone messages left it.
			gone := tsOf(t, r.fake, tc.gone...)
			wantHist := slices.DeleteFunc(slices.Clone(before), func(ts string) bool { return slices.Contains(gone, ts) })
			if got := walk(r.c, fakeslack.MethodConversationsHistory, messageTS, fakeslack.ParamChannel, fakeslack.ChannelPublic).items; !slices.Equal(got, wantHist) {
				t.Errorf("history %v, want %v", got, wantHist)
			}

			// The thread: its served replies and the root's fields, or
			// thread_not_found for every handle once it is gone.
			if tc.served == nil {
				for _, ts := range handles {
					if a := r.c.call(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, ts); a.Error != fakeslack.ErrThreadNotFound {
						t.Errorf("replies naming %s: error %q, want %q", ts, a.Error, fakeslack.ErrThreadNotFound)
					}
				}
			} else {
				served := tsOf(t, r.fake, tc.served...)
				got := rootState(t, r, tc.root)
				if w := (threadState{threadTS: rootTS, latest: served[len(served)-1], count: len(served)}); got != w {
					t.Errorf("root thread fields %+v, want %+v", got, w)
				}
				for _, handle := range append([]string{rootTS}, served...) {
					w := walk(r.c, fakeslack.MethodConversationsReplies, messageTS,
						fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, handle).items
					if got := append([]string{rootTS}, slices.DeleteFunc(w, func(ts string) bool { return ts == rootTS })...); !slices.Equal(got, append([]string{rootTS}, served...)) {
						t.Errorf("replies naming %s served %v, want the root then %v", handle, got, served)
					}
				}
				for _, ts := range tsOf(t, r.fake, tc.deleteMsgs...) {
					if ts == rootTS {
						continue
					}
					if a := r.c.call(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, ts); a.Error != fakeslack.ErrThreadNotFound {
						t.Errorf("replies naming the deleted reply %s: error %q, want %q", ts, a.Error, fakeslack.ErrThreadNotFound)
					}
				}
			}

			// A tombstone: Slack's fixed shape, in history and at the head
			// of the replies.
			if tc.tombstone {
				h := historyMsg(t, r, rootTS)
				head := r.c.mustOK(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, rootTS).Messages[0]
				for where, m := range map[string]*apiMsg{"history": h, "replies": &head} {
					if m == nil || m.Subtype != fakeslack.SubtypeTombstone || m.Text != fakeslack.TombstoneText || !m.Hidden ||
						m.User != "" || m.BotID != "" || m.Edited != nil || m.UserProfile != nil {
						t.Errorf("%s serves the deleted parent as %+v, want a tombstone", where, m)
					}
				}
			} else if m := historyMsg(t, r, rootTS); m != nil && m.Subtype == fakeslack.SubtypeTombstone {
				t.Errorf("root served as a tombstone: %+v", m)
			}

			// TS still names every deleted message.
			for _, k := range append(slices.Clone(tc.deleteMsgs), tc.gone...) {
				if _, ok := r.fake.TS(t, k); !ok {
					t.Errorf("TS(%s) reports it unrevealed after the delete", k)
				}
			}
		})
	}
}

func TestRescanScenario_PlacesTheFamilyAgainstTheWindow(t *testing.T) {
	t.Parallel()
	sc := fakeslack.RescanScenario()
	r := newRig(t, fakeslack.Options{Scenario: &sc})
	// clear is how far every fixture keeps from a window bound: the
	// window's start, the newest minutes, the end of the test D.
	const clear = 24 * time.Hour
	if !(fakeslack.RescanWindow+clear < fakeslack.ShortRereadWindow && fakeslack.ShortRereadWindow+clear < fakeslack.Horizon) {
		t.Fatalf("the older band's test D %v is not between the rescan window %v and the horizon %v",
			fakeslack.ShortRereadWindow, fakeslack.RescanWindow, fakeslack.Horizon)
	}
	age := func(k fakeslack.MessageKey) time.Duration {
		us := micros(t, r.fake.MustTS(t, k))
		return r.fake.Anchor().Sub(time.UnixMicro(us))
	}
	inside := []fakeslack.MessageKey{fakeslack.MsgRescanTop, fakeslack.MsgRescanThread, fakeslack.MsgRescanThreadReply,
		fakeslack.MsgRescanThreadSecondReply, fakeslack.MsgRescanGoneThread, fakeslack.MsgRescanGoneThreadReply,
		fakeslack.MsgRescanOldParentReply, fakeslack.MsgRescanMention,
		fakeslack.MsgRescanBeyondHorizonReply, fakeslack.MsgRescanBeyondHorizonSecondReply}
	outside := []fakeslack.MessageKey{fakeslack.MsgRescanOutside, fakeslack.MsgRescanOutsideReply, fakeslack.MsgRescanOldParent}
	for _, k := range inside {
		if a := age(k); a < clear || a > fakeslack.RescanWindow-clear {
			t.Errorf("%s is %v old; want inside the window, %v clear of its bounds", k, a, clear)
		}
	}
	for _, k := range outside {
		if a := age(k); a < fakeslack.RescanWindow+clear || a > fakeslack.ShortRereadWindow-clear {
			t.Errorf("%s is %v old; want between the window and the test D, %v clear of both", k, a, clear)
		}
	}
	if a := age(fakeslack.MsgThreadBeyondHorizon); a < fakeslack.Horizon+clear {
		t.Errorf("%s is %v old; want beyond the horizon %v, %v clear", fakeslack.MsgThreadBeyondHorizon, a, fakeslack.Horizon, clear)
	}
	// The older band's existing data lies between the test D and the
	// horizon.
	for _, k := range []fakeslack.MessageKey{fakeslack.MsgThreadBetween, fakeslack.MsgThreadBetweenReply} {
		if a := age(k); a < fakeslack.ShortRereadWindow+clear || a > fakeslack.Horizon-clear {
			t.Errorf("%s is %v old; want between the test D and the horizon, %v clear of both", k, a, clear)
		}
	}

	// Each family message is in ChannelPublic, carries its token, and
	// the threads are as named.
	all := append(slices.Clone(inside), outside...)
	for _, k := range all {
		if m := historyMsg(t, r, r.fake.MustTS(t, k)); m != nil && !strings.Contains(m.Text, fakeslack.MessageToken(k)) {
			t.Errorf("%s: history text %q lacks its token", k, m.Text)
		}
		if strings.Contains(fakeslack.EditedToken(k), fakeslack.MessageToken(k)) || !strings.Contains(fakeslack.EditedToken(k), fakeslack.Stem) {
			t.Errorf("%s: edited token %q contains the message token %q or lacks the stem", k, fakeslack.EditedToken(k), fakeslack.MessageToken(k))
		}
	}
	for root, replies := range map[fakeslack.MessageKey][]fakeslack.MessageKey{
		fakeslack.MsgRescanThread:     {fakeslack.MsgRescanThreadReply, fakeslack.MsgRescanThreadSecondReply},
		fakeslack.MsgRescanGoneThread: {fakeslack.MsgRescanGoneThreadReply},
		fakeslack.MsgRescanOldParent:  {fakeslack.MsgRescanOutsideReply, fakeslack.MsgRescanOldParentReply},
		fakeslack.MsgThreadBeyondHorizon: {fakeslack.MsgThreadBeyondHorizonReply,
			fakeslack.MsgRescanBeyondHorizonReply, fakeslack.MsgRescanBeyondHorizonSecondReply},
	} {
		want := threadState{threadTS: r.fake.MustTS(t, root), latest: r.fake.MustTS(t, replies[len(replies)-1]), count: len(replies)}
		if got := rootState(t, r, root); got != want {
			t.Errorf("%s thread fields %+v, want %+v", root, got, want)
		}
	}
	if text := r.fake.Text(t, fakeslack.MsgRescanMention); !strings.Contains(text, fakeslack.Mention(fakeslack.UserMentionFailing)) {
		t.Errorf("mention message text %q does not mention %s", text, fakeslack.UserMentionFailing)
	}
	if a := r.c.call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserMentionFailing); a.Error != fakeslack.ErrUserNotFound {
		t.Errorf("users.info of the mentioned user: error %q, want %q until cleared", a.Error, fakeslack.ErrUserNotFound)
	}

	// The default scenario is untouched by the variant.
	if def := fakeslack.DefaultScenario(); len(sc.Messages) != len(def.Messages)+len(all) ||
		len(sc.Users) != len(def.Users) || len(sc.Conversations) != len(def.Conversations) {
		t.Errorf("variant has %d messages, %d users, %d conversations; want the default's %d messages plus %d, and its %d users and %d conversations",
			len(sc.Messages), len(sc.Users), len(sc.Conversations), len(def.Messages), len(all), len(def.Users), len(def.Conversations))
	}
}

func TestUsersConversations_NonPublicListedOnlyWhenTheOwnerIsAMember(t *testing.T) {
	t.Parallel()
	allTypes := strings.Join([]string{fakeslack.TypePublicChannel, fakeslack.TypePrivateChannel, fakeslack.TypeIM, fakeslack.TypeMPIM}, ",")
	cases := []struct {
		name  string
		setup func(t *testing.T, f *fakeslack.Server)
		user  string
		want  []string
	}{
		{
			name: "another user's private channel the owner shares", setup: func(*testing.T, *fakeslack.Server) {},
			user: fakeslack.UserRealOnly,
			want: sortedIDs(fakeslack.ChannelPublic, fakeslack.ChannelOffAllowlist, fakeslack.ChannelPrivate),
		},
		{
			// Public channels stay listed whatever the owner's membership;
			// the private one drops out.
			name: "the owner left the private channel and a public one",
			setup: func(t *testing.T, f *fakeslack.Server) {
				f.RemoveMember(t, fakeslack.ChannelPrivate, fakeslack.UserOwner)
				f.RemoveMember(t, fakeslack.ChannelOffAllowlist, fakeslack.UserOwner)
			},
			user: fakeslack.UserRealOnly,
			want: sortedIDs(fakeslack.ChannelPublic, fakeslack.ChannelOffAllowlist),
		},
		{
			// The new owner shares the DM and the group DM with the old
			// owner, not the private channel.
			name:  "the previous owner seen by a new owner",
			setup: func(t *testing.T, f *fakeslack.Server) { f.SetOwner(t, fakeslack.UserDMPartner) },
			user:  fakeslack.UserOwner,
			want:  sortedIDs(fakeslack.ChannelPublic, fakeslack.ChannelOffAllowlist, fakeslack.DMOwner, fakeslack.GroupDMOwner),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, fakeslack.Options{})
			tc.setup(t, r.fake)
			got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamUser, tc.user, fakeslack.ParamTypes, allTypes).items
			if !slices.Equal(got, tc.want) {
				t.Errorf("users.conversations of %s = %v, want %v", tc.user, got, tc.want)
			}
		})
	}
}

func TestMethods_ResponseShapes(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	t.Run("auth.test", func(t *testing.T) {
		a := r.c.mustOK(fakeslack.MethodAuthTest)
		var user string
		if err := json.Unmarshal(a.User, &user); err != nil || user != fakeslack.OwnerUsername || a.UserID != fakeslack.UserOwner || a.TeamID != fakeslack.TeamID {
			t.Errorf("auth.test user %q user_id %q team_id %q", user, a.UserID, a.TeamID)
		}
	})
	t.Run("conversations.info kind flags", func(t *testing.T) {
		cases := []struct {
			id   string
			want apiConv
		}{
			{fakeslack.ChannelPublic, apiConv{ID: fakeslack.ChannelPublic, Name: fakeslack.ChannelPublicName, IsChannel: true, IsMember: true}},
			// A legacy (G-prefixed) private channel is a group, not a
			// channel; is_private is the flag to classify by.
			{fakeslack.ChannelPrivate, apiConv{ID: fakeslack.ChannelPrivate, Name: fakeslack.ChannelPrivateName, IsGroup: true, IsPrivate: true, IsMember: true}},
			{fakeslack.DMOwner, apiConv{ID: fakeslack.DMOwner, IsIM: true, IsPrivate: true, IsMember: true, User: fakeslack.UserDMPartner}},
			{fakeslack.GroupDMOwner, apiConv{ID: fakeslack.GroupDMOwner, Name: fakeslack.GroupDMOwnerName, IsMPIM: true, IsPrivate: true, IsMember: true}},
		}
		for _, tc := range cases {
			if a := r.c.mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, tc.id); a.Channel == nil || *a.Channel != tc.want {
				t.Errorf("%s: %+v, want %+v", tc.id, a.Channel, tc.want)
			}
		}
	})
	t.Run("a C-prefixed private channel is a channel, not a group", func(t *testing.T) {
		// A variant scenario makes the C-prefixed ChannelOffAllowlist
		// private: a private channel created since March 2021.
		sc := fakeslack.DefaultScenario()
		i := slices.IndexFunc(sc.Conversations, func(c fakeslack.Conversation) bool { return c.ID == fakeslack.ChannelOffAllowlist })
		if i < 0 || strings.HasPrefix(fakeslack.ChannelOffAllowlist, fakeslack.LegacyPrivatePrefix) {
			t.Fatalf("fixture: %s is not a C-prefixed scenario conversation", fakeslack.ChannelOffAllowlist)
		}
		sc.Conversations[i].Kind = fakeslack.KindPrivate
		v := newRig(t, fakeslack.Options{Scenario: &sc})
		want := apiConv{ID: fakeslack.ChannelOffAllowlist, Name: fakeslack.ChannelOffAllowlistName, IsChannel: true, IsPrivate: true, IsMember: true}
		if a := v.c.mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.ChannelOffAllowlist); a.Channel == nil || *a.Channel != want {
			t.Errorf("%s: %+v, want %+v", fakeslack.ChannelOffAllowlist, a.Channel, want)
		}
	})
	t.Run("users.info name fields", func(t *testing.T) {
		cases := []struct {
			id                  string
			display, real, name string
			deleted, isBot      bool
			botID               string
		}{
			{id: fakeslack.UserDisplay, display: fakeslack.DisplayUserDisplayName, real: fakeslack.DisplayUserRealName, name: fakeslack.DisplayUserUsername},
			{id: fakeslack.UserRealOnly, real: fakeslack.RealOnlyRealName, name: fakeslack.RealOnlyUsername},
			{id: fakeslack.UserUsernameOnly, name: fakeslack.UsernameOnlyUsername},
			{id: fakeslack.UserNoName},
			{id: fakeslack.UserDeleted, display: fakeslack.DeletedDisplayName, name: fakeslack.DeletedUsername, deleted: true},
			{id: fakeslack.UserBot, display: fakeslack.BotUserDisplayName, name: fakeslack.BotUserUsername, isBot: true, botID: fakeslack.BotWithUser},
		}
		for _, tc := range cases {
			u := r.c.mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, tc.id).userObject(t)
			if u.ID != tc.id || u.Profile.DisplayName != tc.display || u.RealName != tc.real || u.Profile.RealName != tc.real ||
				u.Name != tc.name || u.Deleted != tc.deleted || u.IsBot != tc.isBot || u.Profile.BotID != tc.botID {
				t.Errorf("%s: %+v", tc.id, u)
			}
		}
	})
	t.Run("bots.info", func(t *testing.T) {
		if b := r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotWithUser).Bot; b == nil || b.UserID != fakeslack.UserBot || b.Name != fakeslack.BotWithUserName {
			t.Errorf("bot with a user: %+v", b)
		}
		if b := r.c.mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser).Bot; b == nil || b.UserID != "" || b.ID != fakeslack.BotNoUser {
			t.Errorf("bot with no user: %+v", b)
		}
	})
	t.Run("message fields", func(t *testing.T) {
		byTS := map[string]apiMsg{}
		for _, m := range walk(r.c, fakeslack.MethodConversationsHistory, func(a answer) []string {
			for _, m := range a.Messages {
				byTS[m.TS] = m
			}
			return messageTS(a)
		}, fakeslack.ParamChannel, fakeslack.ChannelPublic).items {
			if byTS[m].Type != "message" {
				t.Errorf("message %s has type %q", m, byTS[m].Type)
			}
		}
		get := func(k fakeslack.MessageKey) apiMsg { return byTS[r.fake.MustTS(t, k)] }
		root := r.fake.MustTS(t, fakeslack.MsgThreadRecent)
		checks := []struct {
			key fakeslack.MessageKey
			ok  func(m apiMsg) bool
		}{
			{fakeslack.MsgStaleProfile, func(m apiMsg) bool {
				return m.UserProfile != nil && m.UserProfile.DisplayName == fakeslack.StaleProfileName && m.User == fakeslack.UserDisplay
			}},
			{fakeslack.MsgThreadRecentBroadcast, func(m apiMsg) bool {
				return m.Subtype == fakeslack.SubtypeThreadBroadcast && m.ThreadTS == root && m.ReplyCount == 0
			}},
			{fakeslack.MsgFileOnly, func(m apiMsg) bool {
				return m.Text == "" && len(m.Blocks) == 0 && len(m.Files) == 1 && m.Files[0].ID == fakeslack.FileOnlyFileID
			}},
			{fakeslack.MsgSkippedSubtype, func(m apiMsg) bool { return m.Subtype == fakeslack.SubtypeSkipped }},
			// An app's post for a user: the author is `user`, and
			// bots.info names another user for the bot (bots.info row).
			{fakeslack.MsgUserAndBotID, func(m apiMsg) bool {
				return m.User == fakeslack.UserDisplay && m.BotID == fakeslack.BotWithUser && m.Subtype == ""
			}},
			{fakeslack.MsgBotNoUser, func(m apiMsg) bool {
				return m.BotID == fakeslack.BotNoUser && m.User == "" && m.Subtype == fakeslack.SubtypeBotMessage && json.Valid(m.Blocks) && len(m.Blocks) > 0
			}},
			{fakeslack.MsgMentionResolved, func(m apiMsg) bool {
				return strings.Contains(m.Text, fakeslack.Mention(fakeslack.UserMentionResolved)) &&
					strings.Contains(m.Text, fakeslack.MessageToken(fakeslack.MsgMentionResolved))
			}},
			{fakeslack.MsgMentionKnownLabel, func(m apiMsg) bool {
				return strings.Contains(m.Text, fakeslack.MentionWithLabel(fakeslack.UserUsernameOnly, fakeslack.MentionLabel))
			}},
		}
		for _, c := range checks {
			if m := get(c.key); !c.ok(m) {
				t.Errorf("%s: %+v", c.key, m)
			}
		}
	})
	t.Run("users.conversations types filter", func(t *testing.T) {
		cases := []struct {
			args []string
			want []string
		}{
			{nil, []string{fakeslack.ChannelPublic, fakeslack.ChannelOffAllowlist}},
			{[]string{fakeslack.ParamTypes, fakeslack.TypePrivateChannel}, []string{fakeslack.ChannelPrivate}},
			{[]string{fakeslack.ParamTypes, fakeslack.TypeIM}, []string{fakeslack.DMOwner}},
			{[]string{fakeslack.ParamTypes, fakeslack.TypeMPIM}, []string{fakeslack.GroupDMOwner}},
			{[]string{fakeslack.ParamUser, fakeslack.UserDMPartner, fakeslack.ParamTypes, fakeslack.TypeIM + "," + fakeslack.TypeMPIM},
				sortedIDs(fakeslack.DMOwner, fakeslack.GroupDMOwner)},
		}
		for _, tc := range cases {
			if got := walk(r.c, fakeslack.MethodUsersConversations, channelIDs, tc.args...).items; !slices.Equal(got, tc.want) {
				t.Errorf("%v: %v, want %v", tc.args, got, tc.want)
			}
		}
	})
	t.Run("replies of any ts in a thread is the whole thread", func(t *testing.T) {
		want := walk(r.c, fakeslack.MethodConversationsReplies, messageTS,
			fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgThreadRecent)).items
		thread := tsOf(t, r.fake, fakeslack.MsgThreadRecent, fakeslack.MsgThreadRecentReply, fakeslack.MsgThreadRecentSkippedReply,
			fakeslack.MsgThreadRecentFileOnlyReply, fakeslack.MsgThreadRecentBroadcast)
		if wantPages := slices.Concat(threadPages(thread[0], thread[1:], r.fake.PageSize())...); !slices.Equal(want, wantPages) {
			t.Fatalf("replies of the parent = %v, want (root heading each page) %v", want, wantPages)
		}
		for _, k := range []fakeslack.MessageKey{fakeslack.MsgThreadRecentReply, fakeslack.MsgThreadRecentBroadcast} {
			got := walk(r.c, fakeslack.MethodConversationsReplies, messageTS,
				fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, r.fake.MustTS(t, k)).items
			if !slices.Equal(got, want) {
				t.Errorf("replies of %s = %v, want the parent's thread, parent first, %v", k, got, want)
			}
		}
	})
	t.Run("unstored-latest thread reply shapes", func(t *testing.T) {
		// Content reply, then a file-only reply, then the newest, a
		// skip-list reply that latest_reply names.
		a := r.c.mustOK(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic,
			fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgThreadUnstoredLatest))
		want := tsOf(t, r.fake, fakeslack.MsgThreadUnstoredLatest, fakeslack.MsgThreadUnstoredLatestReply,
			fakeslack.MsgThreadUnstoredLatestFileOnlyReply, fakeslack.MsgThreadUnstoredLatestSkippedReply)
		if got := messageTS(a); !slices.Equal(got, want) {
			t.Fatalf("thread %v, want %v", got, want)
		}
		root, content, fileOnly, skipped := a.Messages[0], a.Messages[1], a.Messages[2], a.Messages[3]
		if root.LatestReply != skipped.TS {
			t.Errorf("latest_reply %s, want the skip-list reply %s", root.LatestReply, skipped.TS)
		}
		if content.Subtype != "" || !strings.Contains(content.Text, fakeslack.MessageToken(fakeslack.MsgThreadUnstoredLatestReply)) {
			t.Errorf("content reply: %+v", content)
		}
		if fileOnly.Subtype != "" || fileOnly.Text != "" || len(fileOnly.Blocks) != 0 || len(fileOnly.Files) != 1 || fileOnly.Files[0].ID != fakeslack.FileOnlyFileID {
			t.Errorf("file-only reply: %+v", fileOnly)
		}
		if skipped.Subtype != fakeslack.SubtypeSkipped {
			t.Errorf("newest reply subtype %q, want %q", skipped.Subtype, fakeslack.SubtypeSkipped)
		}
	})
	t.Run("replies of an unthreaded message is the message alone", func(t *testing.T) {
		ts := r.fake.MustTS(t, fakeslack.MsgLateRoot)
		a := r.c.mustOK(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, ts)
		if got := messageTS(a); !slices.Equal(got, []string{ts}) || a.Meta == nil || a.Meta.NextCursor != "" {
			t.Errorf("replies of %s = %v (metadata %+v), want just %s and no cursor", fakeslack.MsgLateRoot, got, a.Meta, ts)
		}
	})
	t.Run("error codes", func(t *testing.T) {
		historyCursor := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic).Meta.NextCursor
		oldestTS, latestTS := r.fake.MustTS(t, fakeslack.FillerKey(1)), r.fake.MustTS(t, fakeslack.MsgThreadRecent)
		forwardCursor := r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic,
			fakeslack.ParamOldest, oldestTS).Meta.NextCursor
		if historyCursor == "" || forwardCursor == "" {
			t.Fatalf("fixture: a first history page has no next cursor (backward %q, forward %q)", historyCursor, forwardCursor)
		}
		cases := []struct {
			name, method string
			args         []string
			want         string
		}{
			{"history of an unknown channel", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelUnknown}, fakeslack.ErrChannelNotFound},
			{"info of an unknown channel", fakeslack.MethodConversationsInfo, []string{fakeslack.ParamChannel, fakeslack.ChannelUnknown}, fakeslack.ErrChannelNotFound},
			{"members of an unknown channel", fakeslack.MethodConversationsMembers, []string{fakeslack.ParamChannel, fakeslack.ChannelUnknown}, fakeslack.ErrChannelNotFound},
			{"users.info of an unknown user", fakeslack.MethodUsersInfo, []string{fakeslack.ParamUser, fakeslack.UserUnknown}, fakeslack.ErrUserNotFound},
			{"bots.info of an unknown bot", fakeslack.MethodBotsInfo, []string{fakeslack.ParamBot, fakeslack.BotUnknown}, fakeslack.ErrBotNotFound},
			{"replies of a ts no message has", fakeslack.MethodConversationsReplies, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, tsAt(r.clock.Now().Add(time.Hour))}, fakeslack.ErrThreadNotFound},
			{"replies of another conversation's reply ts", fakeslack.MethodConversationsReplies, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, r.fake.MustTS(t, fakeslack.MsgPrivateReply)}, fakeslack.ErrThreadNotFound},
			{"replies with a malformed ts", fakeslack.MethodConversationsReplies, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, "yesterday"}, fakeslack.ErrThreadNotFound},
			{"replies without ts", fakeslack.MethodConversationsReplies, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, fakeslack.ErrThreadNotFound},
			{"history with a bad oldest", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamOldest, "yesterday"}, fakeslack.ErrInvalidTSOldest},
			{"history with a bad latest", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamLatest, "1.1234567"}, fakeslack.ErrInvalidTSLatest},
			{"history with a garbage cursor", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamCursor, "%%%"}, fakeslack.ErrInvalidCursor},
			{"history backward (no bounds) with a forward cursor", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamCursor, forwardCursor}, fakeslack.ErrInvalidCursor},
			{"history backward (both bounds) with a forward cursor", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamOldest, oldestTS, fakeslack.ParamLatest, latestTS, fakeslack.ParamCursor, forwardCursor}, fakeslack.ErrInvalidCursor},
			{"history forward (only oldest) with a backward cursor", fakeslack.MethodConversationsHistory, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamOldest, oldestTS, fakeslack.ParamCursor, historyCursor}, fakeslack.ErrInvalidCursor},
			{"members with a history cursor", fakeslack.MethodConversationsMembers, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamCursor, historyCursor}, fakeslack.ErrInvalidCursor},
			{"users.conversations with an unknown type", fakeslack.MethodUsersConversations, []string{fakeslack.ParamTypes, "channels"}, fakeslack.ErrInvalidTypes},
			{"users.conversations of an unknown user", fakeslack.MethodUsersConversations, []string{fakeslack.ParamUser, fakeslack.UserUnknown}, fakeslack.ErrUserNotFound},
		}
		for _, tc := range cases {
			if a := r.c.call(tc.method, tc.args...); a.status != http.StatusOK || a.OK || a.Error != tc.want {
				t.Errorf("%s: HTTP %d ok=%v error %q, want HTTP 200 error %q", tc.name, a.status, a.OK, a.Error, tc.want)
			}
		}
		// A form body that does not parse is invalid_arguments.
		req, err := http.NewRequest(http.MethodPost, r.fake.URL()+fakeslack.MethodConversationsHistory, strings.NewReader(fakeslack.ParamChannel+"=%zz"))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "Bearer "+r.token.Reveal())
		if a := do(t, req); a.status != http.StatusOK || a.OK || a.Error != fakeslack.ErrInvalidArguments {
			t.Errorf("unparseable form: HTTP %d ok=%v error %q, want HTTP 200 error %q", a.status, a.OK, a.Error, fakeslack.ErrInvalidArguments)
		}
	})
}

// fatalRecorder stands in for a test's tb so a control's misuse can be
// observed: Fatalf records the message and ends the goroutine, as the
// real Fatalf does.
type fatalRecorder struct {
	testing.TB
	msg    string
	called bool
}

func (f *fatalRecorder) Helper() {}

func (f *fatalRecorder) Fatalf(format string, args ...any) {
	f.called, f.msg = true, fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// fatalOf runs fn with a fatalRecorder on its own goroutine and returns
// whether it called Fatalf, and the message.
func fatalOf(t *testing.T, fn func(tb testing.TB)) (bool, string) {
	t.Helper()
	rec := &fatalRecorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(rec)
	}()
	<-done
	return rec.called, rec.msg
}

func TestControls_FailTheTestOnMisuse(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	clock := testkit.NewTestClock(time.Time{})
	badScenario := fakeslack.DefaultScenario()
	badScenario.Conversations[0].Members = append(badScenario.Conversations[0].Members, fakeslack.UserUnknown)
	revoked := r.token.Reveal()
	const deleted = fakeslack.MsgLateRoot
	r.fake.DeleteMessage(t, deleted)
	r.fake.RevokeToken(t)
	type misuse struct {
		name string
		fn   func(tb testing.TB)
	}
	cases := []misuse{
		{"Start without a token", func(tb testing.TB) { fakeslack.Start(tb, fakeslack.Options{Now: clock.Now}) }},
		{"Start without a clock", func(tb testing.TB) {
			fakeslack.Start(tb, fakeslack.Options{Token: testkit.NewSlackUserToken(t).Reveal()})
		}},
		{"Start with an inconsistent scenario", func(tb testing.TB) {
			fakeslack.Start(tb, fakeslack.Options{Token: testkit.NewSlackUserToken(t).Reveal(), Now: clock.Now, Scenario: &badScenario})
		}},
		{"TS of an unknown key", func(tb testing.TB) { r.fake.TS(tb, "selftest-no-such-key") }},
		{"MustTS of an unrevealed message", func(tb testing.TB) { r.fake.MustTS(tb, fakeslack.MsgPhaseTopLevel) }},
		{"RenameUser of an unknown user", func(tb testing.TB) { r.fake.RenameUser(tb, fakeslack.UserUnknown, fakeslack.RenamedDisplayName) }},
		{"AddMember to an unknown conversation", func(tb testing.TB) { r.fake.AddMember(tb, fakeslack.ChannelUnknown, fakeslack.UserDisplay) }},
		{"AddMember of an unknown user", func(tb testing.TB) { r.fake.AddMember(tb, fakeslack.ChannelPublic, fakeslack.UserUnknown) }},
		{"RateLimitNext on a method not served", func(tb testing.TB) { r.fake.RateLimitNext(tb, "chat.postMessage", 1, 1) }},
		{"FailNext with a non-5xx status", func(tb testing.TB) { r.fake.FailNext(tb, fakeslack.MethodAuthTest, 1, http.StatusNotFound) }},
		{"SetConversationError without a code", func(tb testing.TB) {
			r.fake.SetConversationError(tb, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic, "")
		}},
		{"AcceptToken of a revoked token", func(tb testing.TB) { r.fake.AcceptToken(tb, revoked) }},
		{"SetConversationError on a method not served", func(tb testing.TB) {
			r.fake.SetConversationError(tb, "chat.postMessage", fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)
		}},
		{"Post under an unrevealed parent", func(tb testing.TB) {
			r.fake.Post(tb, fakeslack.Message{Key: "selftest-orphan", Channel: fakeslack.ChannelPublic, Parent: fakeslack.MsgPhaseTopLevel, User: fakeslack.UserDisplay})
		}},
		{"HideReply of an unknown key", func(tb testing.TB) { r.fake.HideReply(tb, "selftest-no-such-key") }},
		{"HideReply of a top-level message", func(tb testing.TB) { r.fake.HideReply(tb, fakeslack.MsgThreadRecent) }},
		{"HideReply of an unrevealed reply", func(tb testing.TB) { r.fake.HideReply(tb, fakeslack.MsgThreadRecentLateReply) }},
		{"Post with neither a user nor a bot ID", func(tb testing.TB) {
			r.fake.Post(tb, fakeslack.Message{Key: "selftest-authorless", Channel: fakeslack.ChannelPublic, Text: fakeslack.TokenPublic})
		}},
		{"Post an unattributed message with a user", func(tb testing.TB) {
			r.fake.Post(tb, fakeslack.Message{Key: "selftest-unattributed-user", Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay, Unattributed: true})
		}},
		{"SetBotLookupError without a code", func(tb testing.TB) { r.fake.SetBotLookupError(tb, fakeslack.BotNoUser, "") }},
		{"SetBotFlag of an unknown user", func(tb testing.TB) { r.fake.SetBotFlag(tb, fakeslack.UserUnknown, fakeslack.BotFlagTrue) }},
		{"SetBotFlag with no flag", func(tb testing.TB) { r.fake.SetBotFlag(tb, fakeslack.UserDisplay, 0) }},
		{"Post with an existing key", func(tb testing.TB) {
			r.fake.Post(tb, fakeslack.Message{Key: fakeslack.MsgLateRoot, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay})
		}},
		{"MarkEdited of an unknown key", func(tb testing.TB) { r.fake.MarkEdited(tb, "selftest-no-such-key") }},
		{"DeleteMessage of an unknown key", func(tb testing.TB) { r.fake.DeleteMessage(tb, "selftest-no-such-key") }},
		{"DeleteMessage of an unrevealed message", func(tb testing.TB) { r.fake.DeleteMessage(tb, fakeslack.MsgPhaseTopLevel) }},
		{"DeleteMessage of a deleted message", func(tb testing.TB) { r.fake.DeleteMessage(tb, deleted) }},
		{"DeleteThread of a reply", func(tb testing.TB) { r.fake.DeleteThread(tb, fakeslack.MsgThreadRecentReply) }},
		{"DeleteThread of an unrevealed message", func(tb testing.TB) { r.fake.DeleteThread(tb, fakeslack.MsgPhaseTopLevel) }},
		{"DeleteThread of a deleted message", func(tb testing.TB) { r.fake.DeleteThread(tb, deleted) }},
		{"Post under a deleted parent", func(tb testing.TB) {
			r.fake.Post(tb, fakeslack.Message{Key: "selftest-under-deleted", Channel: fakeslack.ChannelPublic, Parent: deleted, User: fakeslack.UserDisplay})
		}},
	}
	// A per-conversation error on a served method that takes no
	// `channel` could never fire.
	for _, m := range []string{fakeslack.MethodAuthTest, fakeslack.MethodUsersInfo, fakeslack.MethodBotsInfo, fakeslack.MethodUsersConversations} {
		cases = append(cases,
			misuse{"SetConversationError on " + m, func(tb testing.TB) {
				r.fake.SetConversationError(tb, m, fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)
			}},
			misuse{"ClearConversationError on " + m, func(tb testing.TB) { r.fake.ClearConversationError(tb, m, fakeslack.ChannelPublic) }},
		)
	}
	for _, tc := range cases {
		called, msg := fatalOf(t, tc.fn)
		if !called {
			t.Errorf("%s: did not fail the test", tc.name)
		}
		if testkit.CountSecretMatches([]byte(msg), r.token) != 0 {
			t.Errorf("%s: the failure message shows a token", tc.name)
		}
	}
	// A failed control leaves the fake usable: its lock was released.
	if a := r.c.call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrTokenRevoked {
		t.Errorf("after the misuse cases: error %q, want %q", a.Error, fakeslack.ErrTokenRevoked)
	}
}

func TestPackage_ImportsOnlyTheStandardLibrary(t *testing.T) {
	t.Parallel()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller: cannot locate this file")
	}
	files, err := filepath.Glob(filepath.Join(filepath.Dir(self), "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		n++
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", filepath.Base(path), err)
		}
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if first, _, _ := strings.Cut(p, "/"); strings.Contains(first, ".") {
				t.Errorf("%s imports %s; the fake must stay a stdlib-only leaf package", filepath.Base(path), p)
			}
		}
	}
	if n == 0 {
		t.Fatal("found no package source files; the check would be vacuous")
	}
}

// newBotRig reuses the raw-HTTP rig with bot-only startup. No owner credential
// is supplied. The alias is a distinct credential for the first bot.
func newBotRig(t *testing.T, opts fakeslack.Options) (*rig, map[string]client) {
	t.Helper()
	if opts.Scenario == nil {
		sc := fakeslack.BotScenario()
		opts.Scenario = &sc
	}
	identities := []struct{ name, user, team string }{
		{"first", fakeslack.UserDMBotPublic, fakeslack.TeamID},
		{"alias", fakeslack.UserDMBotPublic, fakeslack.TeamID},
		{"second", fakeslack.UserDMBotPrivate, fakeslack.TeamID},
		{"foreign", fakeslack.BotWorkspaceUser, fakeslack.BotTeamID},
	}
	var secrets []testkit.TestSecret
	for _, id := range identities {
		secret := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
		secrets = append(secrets, secret)
		opts.Tokens = append(opts.Tokens, fakeslack.Token{Value: secret.Reveal(), Name: id.name, UserID: id.user, TeamID: id.team})
		token := opts.Tokens[len(opts.Tokens)-1]
		for _, value := range []any{token, &token, []fakeslack.Token{token}, struct{ Credentials []fakeslack.Token }{[]fakeslack.Token{token}}} {
			for _, format := range []string{"%v", "%+v", "%#v", "%d", "%+020.3d", "%f", "%x", "%q"} {
				testkit.AssertNoSecrets(t, "credential diagnostics "+format, []byte(fmt.Sprintf(format, value)), secret)
			}
		}
	}
	r := newRig(t, opts)
	clients := map[string]client{}
	for i, id := range identities {
		clients[id.name] = client{tb: t, fake: r.fake, token: secrets[i].Reveal(), secrets: secrets}
	}
	t.Cleanup(func() {
		data, err := json.Marshal(r.fake.Requests())
		if err != nil {
			t.Fatal(err)
		}
		testkit.AssertNoSecrets(t, "fake observations", data, secrets...)
	})
	return r, clients
}

func TestBotTokens_IdentityListingsAndWorkspaceIsolation(t *testing.T) {
	t.Parallel()
	r, clients := newBotRig(t, fakeslack.Options{PageSize: 2})
	allTypes := strings.Join([]string{fakeslack.TypePublicChannel, fakeslack.TypePrivateChannel, fakeslack.TypeIM, fakeslack.TypeMPIM}, ",")
	for _, tc := range []struct {
		name, user, team string
		want             []string
	}{
		{"first", fakeslack.UserDMBotPublic, fakeslack.TeamID, fakeslack.BotFirstConversations},
		{"alias", fakeslack.UserDMBotPublic, fakeslack.TeamID, fakeslack.BotFirstConversations},
		{"second", fakeslack.UserDMBotPrivate, fakeslack.TeamID, fakeslack.BotSecondConversations},
		{"foreign", fakeslack.BotWorkspaceUser, fakeslack.BotTeamID, []string{fakeslack.ChannelPublic, fakeslack.BotWorkspaceChannel}},
	} {
		c := clients[tc.name]
		a := c.mustOK(fakeslack.MethodAuthTest)
		if a.UserID != tc.user || a.TeamID != tc.team {
			t.Errorf("%s auth identity = %s/%s", tc.name, a.TeamID, a.UserID)
		}
		got := walk(c, fakeslack.MethodUsersConversations, channelIDs, fakeslack.ParamTypes, allTypes, fakeslack.ParamLimit, "200").items
		if !slices.Equal(got, sortedIDs(tc.want...)) {
			t.Errorf("%s listing = %v, want %v", tc.name, got, sortedIDs(tc.want...))
		}
	}
	for _, tc := range []struct {
		types, exclude string
		want           []string
	}{
		{fakeslack.TypePublicChannel, "true", []string{fakeslack.ChannelPublic, fakeslack.BotChannelExclusive}},
		{fakeslack.TypePublicChannel, "false", []string{fakeslack.ChannelPublic, fakeslack.BotChannelExclusive, fakeslack.BotChannelArchived}},
		{fakeslack.TypePrivateChannel, "false", []string{fakeslack.ChannelPrivate}},
		{fakeslack.TypeMPIM, "false", []string{fakeslack.GroupDMBots}},
	} {
		got := walk(clients["first"], fakeslack.MethodUsersConversations, channelIDs,
			fakeslack.ParamTypes, tc.types, fakeslack.ParamExcludeArchived, tc.exclude, fakeslack.ParamLimit, "200",
			fakeslack.ParamUser, fakeslack.UserOwner).items
		if !slices.Equal(got, sortedIDs(tc.want...)) {
			t.Errorf("type %s exclude %s = %v, want %v", tc.types, tc.exclude, got, tc.want)
		}
	}
	for _, tc := range []struct{ name, channel, partner string }{
		{"first", fakeslack.DMBotToBot, fakeslack.UserDMBotPrivate},
		{"second", fakeslack.DMBotToBot, fakeslack.UserDMBotPublic},
		{"first", fakeslack.BotDMSelf, fakeslack.UserDMBotPublic},
	} {
		a := clients[tc.name].mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, tc.channel)
		if a.Channel == nil || !a.Channel.IsIM || !a.Channel.IsPrivate || !a.Channel.IsMember || a.Channel.User != tc.partner {
			t.Errorf("%s DM info = %+v, want partner %s", tc.name, a.Channel, tc.partner)
		}
		walk(clients[tc.name], fakeslack.MethodUsersConversations, func(a answer) []string {
			for _, conv := range a.Channels {
				if conv.ID == tc.channel && conv.User != tc.partner {
					t.Errorf("listed DM partner = %s, want %s", conv.User, tc.partner)
				}
			}
			return channelIDs(a)
		}, fakeslack.ParamTypes, fakeslack.TypeIM, fakeslack.ParamLimit, "200")
	}
	archived := clients["first"].mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.BotChannelArchived)
	if !archived.Channel.IsArchived {
		t.Error("archived flag absent")
	}
	private := clients["first"].mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.ChannelPrivate)
	group := clients["first"].mustOK(fakeslack.MethodConversationsInfo, fakeslack.ParamChannel, fakeslack.GroupDMBots)
	if !private.Channel.IsGroup || private.Channel.IsChannel || !private.Channel.IsPrivate || !group.Channel.IsMPIM || !group.Channel.IsPrivate {
		t.Error("private/group kind flags changed")
	}
	// A directory lookup needs no shared conversation, but cannot cross a team.
	for _, name := range []string{"first", "alias", "second"} {
		if u := clients[name].mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDMNonBot).userObject(t); u.ID != fakeslack.UserDMNonBot {
			t.Error("workspace user lookup failed")
		}
		if b := clients[name].mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser).Bot; b.ID != fakeslack.BotNoUser {
			t.Error("workspace bot lookup failed")
		}
		if a := clients[name].call(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.BotWorkspaceUser); a.Error != fakeslack.ErrUserNotFound {
			t.Error("foreign user visible")
		}
		if a := clients[name].call(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotWorkspaceBot); a.Error != fakeslack.ErrBotNotFound {
			t.Error("foreign bot visible")
		}
	}
	clients["foreign"].mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.BotWorkspaceUser)
	clients["foreign"].mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotWorkspaceBot)
	if a := clients["foreign"].mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic); len(a.Messages) != 1 || a.Messages[0].Text != fakeslack.BotWorkspaceSharedText {
		t.Error("shared conversation ID crossed workspaces")
	}
	if u := clients["foreign"].mustOK(fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDisplay).userObject(t); u.Name != fakeslack.BotWorkspaceUsername {
		t.Error("shared user ID crossed workspaces")
	}
	if b := clients["foreign"].mustOK(fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser).Bot; b.Name != fakeslack.BotWorkspaceBotName {
		t.Error("shared bot ID crossed workspaces")
	}

	for _, tc := range []struct{ name, channel, code string }{
		{"first", fakeslack.ChannelOffAllowlist, fakeslack.ErrNotInChannel},
		{"second", fakeslack.BotChannelExclusive, fakeslack.ErrNotInChannel},
		{"first", fakeslack.DMOwner, fakeslack.ErrChannelNotFound},
		{"first", fakeslack.BotWorkspaceChannel, fakeslack.ErrChannelNotFound},
		{"foreign", fakeslack.ChannelPrivate, fakeslack.ErrChannelNotFound},
	} {
		for _, method := range []string{fakeslack.MethodConversationsHistory, fakeslack.MethodConversationsReplies, fakeslack.MethodConversationsMembers, fakeslack.MethodConversationsInfo} {
			if a := clients[tc.name].call(method, fakeslack.ParamChannel, tc.channel); a.Error != tc.code {
				t.Errorf("%s %s = %s, want %s", tc.name, method, a.Error, tc.code)
			}
		}
	}
	// Mixed setup still gives owner tokens public-channel access without membership.
	r.fake.AcceptToken(t, r.token.Reveal())
	r.c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.BotChannelExclusive)
	r.fake.SetOwner(t, fakeslack.UserDMPartner)
	if a := clients["first"].mustOK(fakeslack.MethodAuthTest); a.UserID != fakeslack.UserDMBotPublic {
		t.Error("legacy owner changed bot identity")
	}
}

func TestBotTokens_PagingCursorBindingAndRuntimeChanges(t *testing.T) {
	t.Parallel()
	r, clients := newBotRig(t, fakeslack.Options{PageSize: 1})
	if got := walk(clients["first"], fakeslack.MethodConversationsMembers, memberIDs, fakeslack.ParamChannel, fakeslack.ChannelPublic).items; !slices.Equal(got, sortedIDs(fakeslack.BotPublicMembers...)) {
		t.Errorf("complete channel roster = %v, want %v", got, sortedIDs(fakeslack.BotPublicMembers...))
	}
	root := r.fake.MustTS(t, fakeslack.MsgThreadRecent)
	replacement := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
	for _, tc := range []struct {
		method string
		items  func(answer) []string
		args   []string
		want   []string
	}{
		{fakeslack.MethodUsersConversations, channelIDs, []string{fakeslack.ParamTypes, fakeslack.TypePublicChannel}, sortedIDs(fakeslack.ChannelPublic, fakeslack.BotChannelArchived, fakeslack.BotChannelExclusive)},
		{fakeslack.MethodConversationsHistory, messageTS, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic}, historyTS(t, r.fake, fakeslack.ChannelPublic)},
		{fakeslack.MethodConversationsReplies, messageTS, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, root}, nil},
		{fakeslack.MethodConversationsMembers, memberIDs, []string{fakeslack.ParamChannel, fakeslack.GroupDMBots}, sortedIDs(fakeslack.UserOwner, fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate)},
	} {
		first := clients["first"].mustOK(tc.method, tc.args...)
		if first.Meta == nil || first.Meta.NextCursor == "" {
			t.Fatalf("%s did not page", tc.method)
		}
		cursor := first.Meta.NextCursor
		decoded, err := base64.StdEncoding.DecodeString(cursor)
		if err != nil {
			t.Fatal("invalid cursor encoding")
		}
		testkit.AssertNoSecrets(t, "cursor bytes", decoded, clients["first"].secrets...)
		args := append(slices.Clone(tc.args), fakeslack.ParamCursor, cursor)
		if tc.method == fakeslack.MethodConversationsHistory {
			forward := append(slices.Clone(args), fakeslack.ParamOldest, r.fake.MustTS(t, fakeslack.FillerKey(1)))
			if a := clients["first"].call(tc.method, forward...); a.Error != fakeslack.ErrInvalidCursor {
				t.Error("bot history cursor crossed directions")
			}
			if a := clients["first"].call(fakeslack.MethodConversationsReplies, fakeslack.ParamChannel, fakeslack.ChannelPublic, fakeslack.ParamTS, root, fakeslack.ParamCursor, cursor); a.Error != fakeslack.ErrInvalidCursor {
				t.Error("bot cursor crossed methods")
			}
		}

		for _, name := range []string{"alias", "second"} {
			if a := clients[name].call(tc.method, args...); a.Error != fakeslack.ErrInvalidCursor {
				t.Errorf("%s accepted %s cursor", name, tc.method)
			}
		}
		clients["first"].mustOK(tc.method, args...)
		w := walk(clients["first"], tc.method, tc.items, tc.args...)
		if tc.method == fakeslack.MethodConversationsReplies {
			full := threadTS(t, r.fake, fakeslack.MsgThreadRecent)
			want := threadPages(full[0], full[1:], 1)
			if !slices.EqualFunc(w.pageItems, want, func(a, b []string) bool { return slices.Equal(a, b) }) {
				t.Errorf("reply pages = %v, want %v", w.pageItems, want)
			}
		} else if !slices.Equal(w.items, tc.want) {
			t.Errorf("%s walk = %v, want %v", tc.method, w.items, tc.want)
		}
		// A fresh credential for the same bot never inherits this cursor.
		name := "replacement-" + tc.method
		fresh := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
		r.fake.AcceptBotToken(t, fakeslack.Token{Value: fresh.Reveal(), Name: name, TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPublic})
		c := client{tb: t, fake: r.fake, token: fresh.Reveal(), secrets: []testkit.TestSecret{fresh}}
		if a := c.call(tc.method, args...); a.Error != fakeslack.ErrInvalidCursor {
			t.Error("replacement inherited cursor")
		}
	}
	c := clients["first"]
	first := c.mustOK(fakeslack.MethodUsersConversations)
	r.fake.RepeatListingCursor(t, "first", 1)
	aliasFirst := clients["alias"].mustOK(fakeslack.MethodUsersConversations)
	if next := clients["alias"].mustOK(fakeslack.MethodUsersConversations, fakeslack.ParamCursor, aliasFirst.Meta.NextCursor).Meta.NextCursor; next == aliasFirst.Meta.NextCursor {
		t.Error("repeat control affected a peer")
	}

	args := []string{fakeslack.ParamCursor, first.Meta.NextCursor}
	if got := c.mustOK(fakeslack.MethodUsersConversations, args...).Meta.NextCursor; got != first.Meta.NextCursor {
		t.Error("listing cursor did not repeat")
	}
	if got := c.mustOK(fakeslack.MethodUsersConversations, args...).Meta.NextCursor; got == first.Meta.NextCursor {
		t.Error("bounded repeat did not expire")
	}
	r.fake.RepeatListingCursor(t, "first", 3)
	r.fake.RepeatListingCursor(t, "first", 0)
	if got := c.mustOK(fakeslack.MethodUsersConversations, args...).Meta.NextCursor; got == first.Meta.NextCursor {
		t.Error("repeat was not cleared")
	}
	// Membership transitions affect listing and reads immediately; optional team selects controls.
	r.fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserDMBotPublic)
	if a := c.call(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic); a.Error != fakeslack.ErrNotInChannel {
		t.Error("leave did not remove access")
	}
	if ids := walk(c, fakeslack.MethodUsersConversations, channelIDs).items; slices.Contains(ids, fakeslack.ChannelPublic) {
		t.Error("left channel still listed")
	}
	clients["second"].mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic)
	r.fake.AddMember(t, fakeslack.ChannelPublic, fakeslack.UserDMBotPublic)
	c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPublic)
	r.fake.RemoveMember(t, fakeslack.ChannelPrivate, fakeslack.UserDMBotPublic)
	if a := c.call(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPrivate); a.Error != fakeslack.ErrChannelNotFound {
		t.Error("left private channel stayed accessible")
	}
	r.fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserDMBotPublic)
	c.mustOK(fakeslack.MethodConversationsHistory, fakeslack.ParamChannel, fakeslack.ChannelPrivate)

	r.fake.RemoveMember(t, fakeslack.BotWorkspaceChannel, fakeslack.BotWorkspaceUser, fakeslack.BotTeamID)
	if a := clients["foreign"].call(fakeslack.MethodConversationsMembers, fakeslack.ParamChannel, fakeslack.BotWorkspaceChannel); a.Error != fakeslack.ErrNotInChannel {
		t.Error("workspace leave ineffective")
	}
	r.fake.AddMember(t, fakeslack.BotWorkspaceChannel, fakeslack.BotWorkspaceUser, fakeslack.BotTeamID)
	clients["foreign"].mustOK(fakeslack.MethodConversationsMembers, fakeslack.ParamChannel, fakeslack.BotWorkspaceChannel)
	// Reusing a presented value under another key is still one observable token.
	r.fake.AcceptBotToken(t, fakeslack.Token{Value: c.token, Name: "duplicate-key", TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPublic})
	before := r.fake.TokenCount("first", fakeslack.MethodAuthTest)
	c.mustOK(fakeslack.MethodAuthTest)
	if r.fake.TokenCount("first", fakeslack.MethodAuthTest) != before+1 || len(r.fake.TokenCounts("duplicate-key")) != 0 {
		t.Error("same presented value counted twice")
	}
	r.fake.RotateToken(t, "first", fakeslack.Token{Value: replacement.Reveal(), Name: "rotated", TeamID: fakeslack.BotTeamID, UserID: fakeslack.BotWorkspaceUser})
	if a := c.call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrTokenRevoked {
		t.Error("old token still accepted")
	}
	rotated := client{tb: t, fake: r.fake, token: replacement.Reveal(), secrets: []testkit.TestSecret{replacement}}
	if a := rotated.mustOK(fakeslack.MethodAuthTest); a.UserID != fakeslack.BotWorkspaceUser || a.TeamID != fakeslack.BotTeamID {
		t.Error("rotation did not rebind identity")
	}
	clients["alias"].mustOK(fakeslack.MethodAuthTest)
	r.fake.RevokeNamedToken(t, "second")
	if a := clients["second"].call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrTokenRevoked {
		t.Error("targeted revocation ineffective")
	}
	clients["alias"].mustOK(fakeslack.MethodAuthTest)
	rotated.mustOK(fakeslack.MethodAuthTest)
	data, err := json.Marshal(r.fake.Requests())
	if err != nil {
		t.Fatal(err)
	}
	testkit.AssertNoSecrets(t, "rotation observations", data, replacement)
}

func TestBotTokens_ScopedFaultEnvelopesAndCounts(t *testing.T) {
	t.Parallel()
	r, clients := newBotRig(t, fakeslack.Options{})
	retry, unusable := "17", "later"
	cases := []struct {
		method, channel string
		fault           fakeslack.TokenFault
		args            []string
	}{
		{fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Status: 429, Error: fakeslack.ErrRateLimited, RetryAfter: &retry}, nil},
		{fakeslack.MethodUsersConversations, "", fakeslack.TokenFault{Status: 429, Error: fakeslack.ErrRateLimited}, nil},
		{fakeslack.MethodUsersInfo, "", fakeslack.TokenFault{Status: 429, Error: fakeslack.ErrRateLimited, RetryAfter: &unusable}, []string{fakeslack.ParamUser, fakeslack.UserDisplay}},
		{fakeslack.MethodBotsInfo, "", fakeslack.TokenFault{Error: fakeslack.ErrRateLimited}, []string{fakeslack.ParamBot, fakeslack.BotNoUser}},
		{fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth}, nil},
		{fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: fakeslack.ErrTokenRevoked}, nil},
		{fakeslack.MethodUsersConversations, "", fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: "channels:read,groups:read"}, nil},
		{fakeslack.MethodUsersInfo, "", fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: "channels:read,,bad scope"}, []string{fakeslack.ParamUser, fakeslack.UserDisplay}},
		{fakeslack.MethodBotsInfo, "", fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: []int{1}}, []string{fakeslack.ParamBot, fakeslack.BotNoUser}},
	}
	for _, code := range []string{fakeslack.ErrChannelNotFound, fakeslack.ErrNotInChannel, fakeslack.ErrAccessDenied, fakeslack.ErrChannelLimitedAccess, fakeslack.ErrMethodNotSupported, fakeslack.ErrEKMAccessDenied, fakeslack.ErrTeamAccessNotGranted} {
		cases = append(cases, struct {
			method, channel string
			fault           fakeslack.TokenFault
			args            []string
		}{
			fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: code}, []string{fakeslack.ParamChannel, fakeslack.ChannelPublic},
		})
	}
	wantFirst, wantAlias, wantAggregate := map[string]int{}, map[string]int{}, map[string]int{}
	for _, tc := range cases {
		r.fake.TokenFaultNext(t, "first", tc.method, tc.channel, 2, tc.fault)
		clients["alias"].mustOK(tc.method, tc.args...)
		wantAlias[tc.method]++
		for range 2 {
			a := clients["first"].call(tc.method, tc.args...)
			status := tc.fault.Status
			if status == 0 {
				status = 200
			}
			if a.OK || a.status != status || a.Error != tc.fault.Error {
				t.Errorf("fault %s: status %d error %s", tc.method, a.status, a.Error)
			}
			if a.retryAfterPresent != (tc.fault.RetryAfter != nil) || tc.fault.RetryAfter != nil && a.retryAfter != *tc.fault.RetryAfter {
				t.Error("scoped Retry-After differs")
			}
			var needed []byte
			if tc.fault.Needed != nil {
				var err error
				needed, err = json.Marshal(tc.fault.Needed)
				if err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal([]byte(a.Needed), needed) {
				t.Errorf("needed = %s, want %s", a.Needed, needed)
			}
		}
		clients["first"].mustOK(tc.method, tc.args...)
		wantFirst[tc.method] += 3
		wantAggregate[tc.method] += 4
	}
	if !mapsEqual(r.fake.TokenCounts("first"), wantFirst) || !mapsEqual(r.fake.TokenCounts("alias"), wantAlias) || !mapsEqual(r.fake.Counts(), wantAggregate) {
		t.Error("scoped/aggregate counts differ from request sequence")
	}
	if r.fake.Total() != len(cases)*4 {
		t.Errorf("total %d, want %d", r.fake.Total(), len(cases)*4)
	}
	// Precedence: legacy global transport faults, auth, scoped channel, scoped
	// method, global channel, handler. Clearing one scope preserves the others.
	method, channel := fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic
	r.fake.SetConversationError(t, method, channel, fakeslack.ErrChannelNotFound)
	r.fake.SetTokenFault(t, "first", method, "", fakeslack.TokenFault{Error: fakeslack.ErrAccessDenied})
	r.fake.SetTokenFault(t, "first", method, channel, fakeslack.TokenFault{Error: fakeslack.ErrNotInChannel})
	r.fake.RateLimitNext(t, method, 1, 9)
	r.fake.FailNext(t, method, 1, 503)
	for _, want := range []string{fakeslack.ErrRateLimited, fakeslack.ErrInternal, fakeslack.ErrNotInChannel} {
		if a := clients["first"].call(method, fakeslack.ParamChannel, channel); a.Error != want {
			t.Errorf("fault precedence = %s, want %s", a.Error, want)
		}
	}
	r.fake.ClearTokenFault(t, "first", method, channel)
	if a := clients["first"].call(method, fakeslack.ParamChannel, channel); a.Error != fakeslack.ErrAccessDenied {
		t.Error("method fault cleared with channel fault")
	}
	r.fake.SetTokenFault(t, "alias", method, "", fakeslack.TokenFault{Error: fakeslack.ErrTeamAccessNotGranted})
	r.fake.ClearTokenFault(t, "first", method, "")
	if a := clients["alias"].call(method, fakeslack.ParamChannel, channel); a.Error != fakeslack.ErrTeamAccessNotGranted {
		t.Error("clearing a scope cleared a peer fault")
	}
	r.fake.TokenFaultNext(t, "alias", method, "", 0, fakeslack.TokenFault{})

	if a := clients["first"].call(method, fakeslack.ParamChannel, channel); a.Error != fakeslack.ErrChannelNotFound {
		t.Error("global fault was cleared")
	}
	r.fake.ClearConversationError(t, method, channel)
	clients["alias"].mustOK(method, fakeslack.ParamChannel, channel)
	// The fault applies to no other conversation or peer; revocation wins over it.
	r.fake.SetTokenFault(t, "first", method, channel, fakeslack.TokenFault{Error: fakeslack.ErrAccessDenied})
	clients["first"].mustOK(method, fakeslack.ParamChannel, fakeslack.BotChannelExclusive)
	clients["second"].mustOK(method, fakeslack.ParamChannel, channel)
	r.fake.RevokeNamedToken(t, "first")
	if a := clients["first"].call(method, fakeslack.ParamChannel, channel); a.Error != fakeslack.ErrTokenRevoked {
		t.Error("scope overrode revocation")
	}
}

func TestBotTokens_ConcurrentIdentityAndObservation(t *testing.T) {
	t.Parallel()
	r, clients := newBotRig(t, fakeslack.Options{})
	r.fake.TokenFaultNext(t, "first", fakeslack.MethodAuthTest, "", 3, fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth})
	const calls = 12
	var wg sync.WaitGroup
	for _, tc := range []struct{ name, team, user string }{
		{"first", fakeslack.TeamID, fakeslack.UserDMBotPublic},
		{"alias", fakeslack.TeamID, fakeslack.UserDMBotPublic},
		{"second", fakeslack.TeamID, fakeslack.UserDMBotPrivate},
		{"foreign", fakeslack.BotTeamID, fakeslack.BotWorkspaceUser},
	} {
		wg.Go(func() {
			for range calls {
				a := clients[tc.name].call(fakeslack.MethodAuthTest)
				if tc.name == "first" && a.Error == fakeslack.ErrInvalidAuth {
					continue
				}
				if !a.OK || a.TeamID != tc.team || a.UserID != tc.user {
					t.Errorf("%s concurrent identity = %s/%s (%s)", tc.name, a.TeamID, a.UserID, a.Error)
				}
			}
		})
	}
	wg.Wait()
	r.clock.Advance(time.Minute)
	unknown := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
	c := client{tb: t, fake: r.fake, token: unknown.Reveal(), secrets: []testkit.TestSecret{unknown}}
	if a := c.call(fakeslack.MethodAuthTest); a.Error != fakeslack.ErrInvalidAuth {
		t.Error("unknown token accepted")
	}
	if r.fake.Total() != len(clients)*calls+1 || r.fake.Count(fakeslack.MethodAuthTest) != len(clients)*calls+1 {
		t.Error("concurrent request count lost")
	}
	for name := range clients {
		if r.fake.TokenCount(name, fakeslack.MethodAuthTest) != calls {
			t.Errorf("%s count differs", name)
		}
	}
	if r.fake.TokenCount(fakeslack.UnknownTokenName, fakeslack.MethodAuthTest) != 1 {
		t.Error("unknown token attribution differs")
	}
	requests := r.fake.Requests()
	failures := 0
	for i, request := range requests {
		if request.Seq != i+1 || request.Method != fakeslack.MethodAuthTest {
			t.Error("request order/method differs")
		}
		wantAt := r.fake.Anchor()
		if request.TokenName == fakeslack.UnknownTokenName {
			wantAt = r.clock.Now()
			if request.UserID != "" || request.TeamID != "" {
				t.Error("unknown credential has identity")
			}
		} else {
			wantTeam, wantUser := fakeslack.TeamID, fakeslack.UserDMBotPublic
			if request.TokenName == "second" {
				wantUser = fakeslack.UserDMBotPrivate
			}
			if request.TokenName == "foreign" {
				wantTeam, wantUser = fakeslack.BotTeamID, fakeslack.BotWorkspaceUser
			}
			if request.TeamID != wantTeam || request.UserID != wantUser {
				t.Error("request identity differs")
			}
		}
		if !request.At.Equal(wantAt) {
			t.Error("arrival timestamp differs from injected clock")
		}
		if request.TokenName == "first" && request.Error != "" {
			failures++
		}
	}
	if failures != 3 {
		t.Errorf("fault count = %d, want 3", failures)
	}
	data, err := json.Marshal(requests)
	if err != nil {
		t.Fatal(err)
	}
	testkit.AssertNoSecrets(t, "unknown token observations", data, unknown)
	// Returned count maps are snapshots.
	counts := r.fake.TokenCounts("first")
	counts[fakeslack.MethodAuthTest] = 0
	if r.fake.TokenCount("first", fakeslack.MethodAuthTest) != calls {
		t.Error("TokenCounts exposed mutable state")
	}
}

// Credential-bearing containers must also protect legacy credentials and
// authentication map keys when a diagnostic formats the whole setup or server.
func TestCredentialContainers_Diagnostics(t *testing.T) {
	t.Parallel()
	r := newRig(t, fakeslack.Options{})
	bot := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
	token := fakeslack.Token{Value: bot.Reveal(), Name: "reader", TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot}
	r.fake.AcceptBotToken(t, token)
	opts := fakeslack.Options{Token: r.token.Reveal(), Tokens: []fakeslack.Token{token}}
	for _, value := range []any{opts, &opts, r.fake, []any{opts, r.fake}, struct{ Options fakeslack.Options }{opts}} {
		for _, format := range []string{"%v", "%+v", "%#v", "%d", "%+020.3d", "%f", "%x", "%q"} {
			testkit.AssertNoSecrets(t, "credential container diagnostics "+format, []byte(fmt.Sprintf(format, value)), r.token, bot)
		}
	}
	data, err := json.Marshal(token)
	if err != nil {
		t.Fatal("marshal credential metadata failed")
	}
	testkit.AssertNoSecrets(t, "credential JSON", data, bot)
}
