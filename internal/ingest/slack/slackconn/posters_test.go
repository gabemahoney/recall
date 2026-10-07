package slackconn_test

// Scope: posters, bot-ID attribution and membership (SR-5.5, SR-7.1;
// Epic 19 AC 3, first half), in-process through the testkit Slack
// harness against the fake Slack Web API, on the test clock:
//
//   - poster reports end to end: the name precedence (display, real,
//     username, none), is_bot as the bot flag, deleted as gone, for
//     users and bots; a failed lookup reports nothing, never a made-up
//     name or flag;
//   - the users.info / bots.info request counts that prove the
//     directory caches: a steady cycle sends none, and a full refresh,
//     once per poster refresh period, looks every known poster up again
//     so a rename shows from then on (and not before);
//   - a poster refresh whose lookup fails for a reason that says
//     nothing about the poster (5xx, auth, rate_limited without a 429,
//     cancelled) fails at that lookup, applies nothing and is not
//     counted: a full refresh runs again next cycle (after auth, the
//     cycle that retries authentication), an observed poster stays
//     observed; an HTTP 429 is waited out within the refresh, which
//     succeeds with the instance shown rate limited;
//   - attribution: `user` wins over `bot_id` (bots.info not called); a
//     bot-ID-only message goes to the bot's user when bots.info reports
//     one, else to `<instance>:B…`; a message with neither goes to the
//     unattributed author, is stored and counted, and never blocks its
//     conversation;
//   - the author name at ingest is the connector's current name then,
//     never a stale embedded profile name, and is never revisited;
//   - membership: cursor-paged conversations.members over several
//     pages is a complete snapshot; a removed member stops being
//     current; a failure on page two is a failed snapshot attempt with
//     the rows unchanged.
//
// Expected names, IDs and flags come from fakeslack constants.
//
// Not here: mention rendering and lookups at ingest that fail the page
// (mentions_test.go, mentions_render_test.go); Epic 9's generic poster
// recording (accrual order, A to B to A, tri-state storage) and core's
// membership store rules (internal/core, internal/store).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// loadHandle loads the Slack harness and returns its Handle, for the
// tests that read the store directly (connector data, pending work).
func loadHandle(t *testing.T, o testkit.SlackOptions) *testkit.Handle {
	t.Helper()
	return testkit.Load(t, testkit.Options{Slack: &o})
}

// attributionOptions loads the fake's attribution variant.
func attributionOptions() testkit.SlackOptions {
	sc := fakeslack.AttributionScenario()
	return testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &sc}}
}

// pid is the poster ID of a native ID of the harness's instance.
func pid(t *testing.T, native string) string {
	t.Helper()
	id, err := ident.PosterID(testkit.ConnectorsInstanceWork, native)
	if err != nil {
		t.Fatalf("ident.PosterID(%q): %v", native, err)
	}
	return id
}

// poster reads a poster of the instance; ok is false when none exists.
func poster(t *testing.T, s *testkit.SlackHarness, native string) (core.Poster, bool) {
	t.Helper()
	p, ok, err := s.Instance().Poster(context.Background(), native)
	if err != nil {
		t.Fatalf("Poster(%s): %v", native, err)
	}
	return p, ok
}

// meta decodes an item's metadata.
func meta(t *testing.T, it coretype.Item) map[string]any {
	t.Helper()
	m := map[string]any{}
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		t.Fatalf("item %s metadata: %v", it.ExternalID, err)
	}
	return m
}

// authorName is the author name recorded at ingest on an item ("" when
// none was recorded).
func authorName(t *testing.T, it coretype.Item) string {
	t.Helper()
	name, _ := meta(t, it)[coretype.MetaAuthorName].(string)
	return name
}

// flag is a tri-state poster flag as the store holds it.
type flag int

const (
	unknown flag = iota
	no
	yes
)

func flagOf(b *bool) flag {
	switch {
	case b == nil:
		return unknown
	case *b:
		return yes
	}
	return no
}

func (f flag) String() string { return [...]string{"unknown", "false", "true"}[f] }

// lookups counts users.info (by user) and bots.info (by bot) requests
// in reqs.
func lookups(reqs []fakeslack.Request) (users, bots map[string]int) {
	users, bots = map[string]int{}, map[string]int{}
	for _, q := range reqs {
		switch q.Method {
		case fakeslack.MethodUsersInfo:
			users[q.User]++
		case fakeslack.MethodBotsInfo:
			bots[q.Bot]++
		}
	}
	return users, bots
}

// once maps each ID to 1.
func once(ids ...string) map[string]int {
	out := map[string]int{}
	for _, id := range ids {
		out[id] = 1
	}
	return out
}

// cycleRequests runs one cycle and returns its report and the requests
// the fake received during it.
func cycleRequests(t *testing.T, s *testkit.SlackHarness) (connector.CycleReport, []fakeslack.Request) {
	t.Helper()
	before := len(s.Fake.Requests())
	rep := s.Cycle(t)
	return rep, s.Fake.Requests()[before:]
}

// hookTransport lets a test answer chosen Web API requests itself
// (installed through SlackOptions.Client): hook sees each request's
// method and form and returns a response to answer it, or nil to pass
// it on to the fake.
type hookTransport struct {
	next http.RoundTripper
	mu   sync.Mutex
	hook func(method string, form url.Values) *http.Response
}

// install is a SlackOptions.Client function that routes the client
// through h.
func (h *hookTransport) install(c *slackconn.ClientConfig) {
	h.next = c.Transport
	c.Transport = h
}

// set replaces the hook (nil passes every request on).
func (h *hookTransport) set(hook func(method string, form url.Values) *http.Response) {
	h.mu.Lock()
	h.hook = hook
	h.mu.Unlock()
}

func (h *hookTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		_ = r.Body.Close()
		body = b
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	form, _ := url.ParseQuery(string(body))
	h.mu.Lock()
	hook := h.hook
	h.mu.Unlock()
	if hook != nil {
		if resp := hook(r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:], form); resp != nil {
			resp.Request = r
			return resp, nil
		}
	}
	next := h.next
	if next == nil {
		next = http.DefaultTransport
	}
	return next.RoundTrip(r)
}

// slackAnswer is a Slack error envelope with the HTTP status.
func slackAnswer(status int, code string) *http.Response {
	body, _ := json.Marshal(map[string]any{"ok": false, "error": code})
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     http.Header{"Content-Type": {"application/json; charset=utf-8"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
}

// errClass is the class of a cycle's error for a conversation ("" when
// none).
func errClass(err error) ingest.ErrorClass {
	var ie *ingest.Error
	if errors.As(err, &ie) {
		return ie.Class
	}
	if err != nil {
		return ingest.ClassInternal
	}
	return ""
}

func TestPosters_ReportedFromUsersAndBotsInfo(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, attributionOptions())
	// Cycle 1's full refresh reports the members; the authors and
	// mentions it ingests are reported by cycle 2's observed refresh.
	s.Cycles(t, 2)

	cases := []struct {
		name      string
		id        string
		wantName  string
		bot, gone flag
	}{
		{"display name first", fakeslack.UserDisplay, fakeslack.DisplayUserDisplayName, no, no},
		{"real name when no display name", fakeslack.UserRealOnly, fakeslack.RealOnlyRealName, no, no},
		{"username when nothing else", fakeslack.UserUsernameOnly, fakeslack.UsernameOnlyUsername, no, no},
		{"no name at all", fakeslack.UserNoName, "", no, no},
		{"token owner", fakeslack.UserOwner, fakeslack.OwnerDisplayName, no, no},
		{"deleted user is gone", fakeslack.UserDeleted, fakeslack.DeletedDisplayName, no, yes},
		{"bot user has the bot flag", fakeslack.UserBot, fakeslack.BotUserDisplayName, yes, no},
		{"user known only from a mention", fakeslack.UserMentionResolved, fakeslack.MentionResolvedDisplayName, no, no},
		{"bot ID without a user", fakeslack.BotNoUser, fakeslack.BotNoUserName, yes, no},
		{"deleted bot is gone", fakeslack.BotDeleted, fakeslack.BotDeletedName, yes, yes},
		// A failed user lookup reports nothing: the poster exists (as
		// a mention or author) with no name and unknown flags. A failed
		// bot lookup still reports the bot flag (the B prefix is the
		// source's type tag), with no name and gone unknown.
		{"user lookup fails", fakeslack.UserMentionFailing, "", unknown, unknown},
		{"bot lookup fails", fakeslack.BotLookupFailing, "", yes, unknown},
		{"unattributed author", slackconn.UnattributedAuthor, "", unknown, unknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, ok := poster(t, s, tc.id)
			if !ok {
				t.Fatalf("no poster %s", pid(t, tc.id))
			}
			if p.CurrentName != tc.wantName || flagOf(p.IsBot) != tc.bot || flagOf(p.Gone) != tc.gone {
				t.Errorf("poster %s: name %q bot %v gone %v; want %q, %v, %v",
					p.ID, p.CurrentName, flagOf(p.IsBot), flagOf(p.Gone), tc.wantName, tc.bot, tc.gone)
			}
		})
	}

	// A bot whose bots.info reports a user is never a poster of its own:
	// its messages are its user's.
	if _, ok := poster(t, s, fakeslack.BotWithUser); ok {
		t.Errorf("poster %s exists; a bot with a user is attributed to the user", pid(t, fakeslack.BotWithUser))
	}
	// The unattributed author is never looked up.
	for _, q := range s.Fake.Requests() {
		if q.User == slackconn.UnattributedAuthor || q.Bot == slackconn.UnattributedAuthor {
			t.Errorf("%s was asked about the unattributed author", q.Method)
		}
	}
}

func TestPosters_LookupsCachedUntilTheFullRefresh(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})

	// Cycle 1: every member (full refresh), then each author, bot and
	// mentioned user the backfill meets that the directory lacks, each
	// once: the public and private channels' members, the two users
	// known only from mentions (one of which fails), and the two bots
	// of the bot-ID-only messages.
	_, reqs := cycleRequests(t, s)
	users, bots := lookups(reqs)
	wantUsers := once(fakeslack.UserOwner, fakeslack.UserDisplay, fakeslack.UserRealOnly, fakeslack.UserUsernameOnly,
		fakeslack.UserNoName, fakeslack.UserBot, fakeslack.UserDeleted, fakeslack.UserMentionResolved, fakeslack.UserMentionFailing)
	if !maps.Equal(users, wantUsers) || !maps.Equal(bots, once(fakeslack.BotWithUser, fakeslack.BotNoUser)) {
		t.Fatalf("cycle 1 lookups: users.info %v, bots.info %v; want %v and each bot once", users, bots, wantUsers)
	}

	// Cycle 2 retries only the lookup that failed; cycle 3 sends none.
	_, reqs = cycleRequests(t, s)
	if users, bots := lookups(reqs); !maps.Equal(users, once(fakeslack.UserMentionFailing)) || len(bots) != 0 {
		t.Errorf("cycle 2 lookups: users.info %v, bots.info %v; want only the failed user again", users, bots)
	}
	_, reqs = cycleRequests(t, s)
	if users, bots := lookups(reqs); len(users) != 0 || len(bots) != 0 {
		t.Errorf("steady cycle lookups: users.info %v, bots.info %v; want none", users, bots)
	}

	// A rename is not seen before the next full refresh: no lookup, the
	// current name unchanged.
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	rep, reqs := cycleRequests(t, s)
	if users, bots := lookups(reqs); len(users) != 0 || len(bots) != 0 || rep.PosterRefresh == connector.PosterRefreshFull {
		t.Errorf("cycle after a rename, inside the refresh period: users.info %v, bots.info %v, refresh %q; want no lookup, no full refresh",
			users, bots, rep.PosterRefresh)
	}
	if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.DisplayUserDisplayName {
		t.Errorf("current name %q before the full refresh, want %q", p.CurrentName, fakeslack.DisplayUserDisplayName)
	}

	// One poster refresh period on: a full refresh looks every known
	// poster up again, once (users through users.info, the one bot-ID
	// poster through bots.info), and the rename shows.
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	rep, reqs = cycleRequests(t, s)
	users, bots = lookups(reqs)
	if rep.PosterRefresh != connector.PosterRefreshFull || !maps.Equal(users, wantUsers) || !maps.Equal(bots, once(fakeslack.BotNoUser)) {
		t.Errorf("full refresh: kind %q, users.info %v, bots.info %v; want full, %v and %s once",
			rep.PosterRefresh, users, bots, wantUsers, fakeslack.BotNoUser)
	}
	p, _ := poster(t, s, fakeslack.UserDisplay)
	var names []string
	for _, n := range p.Names {
		names = append(names, n.Name)
	}
	if p.CurrentName != fakeslack.RenamedDisplayName || !slices.Contains(names, fakeslack.DisplayUserDisplayName) {
		t.Errorf("after the full refresh: current name %q, names %v; want %q with the old name kept", p.CurrentName, names, fakeslack.RenamedDisplayName)
	}
}

func TestAttribution_AuthorAndAuthorNameAtIngest(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, attributionOptions())
	rep := s.Cycle(t)

	cases := []struct {
		name     string
		channel  string
		key      fakeslack.MessageKey
		author   string
		wantName string // "" means no author name recorded
	}{
		{"user post", fakeslack.ChannelPublic, fakeslack.MsgThreadBetween, fakeslack.UserRealOnly, fakeslack.RealOnlyRealName},
		{"deleted user's post", fakeslack.ChannelPrivate, fakeslack.MsgPrivateDeletedUser, fakeslack.UserDeleted, fakeslack.DeletedDisplayName},
		{"stale embedded profile name is ignored", fakeslack.ChannelPublic, fakeslack.MsgStaleProfile, fakeslack.UserDisplay, fakeslack.DisplayUserDisplayName},
		{"user wins over bot_id", fakeslack.ChannelPublic, fakeslack.MsgUserAndBotID, fakeslack.UserDisplay, fakeslack.DisplayUserDisplayName},
		{"bot ID only, bots.info reports a user", fakeslack.ChannelPublic, fakeslack.MsgBotWithUser, fakeslack.UserBot, fakeslack.BotUserDisplayName},
		{"bot ID only, no user", fakeslack.ChannelPublic, fakeslack.MsgBotNoUser, fakeslack.BotNoUser, fakeslack.BotNoUserName},
		{"bot ID only, deleted bot", fakeslack.ChannelPublic, fakeslack.MsgBotDeleted, fakeslack.BotDeleted, fakeslack.BotDeletedName},
		{"bot ID only, bots.info not found", fakeslack.ChannelPublic, fakeslack.MsgBotLookupFailing, fakeslack.BotLookupFailing, ""},
		{"neither user nor bot ID", fakeslack.ChannelPublic, fakeslack.MsgUnattributed, slackconn.UnattributedAuthor, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			it := item(t, s, tc.channel, tc.key)
			if it.Author != pid(t, tc.author) || authorName(t, it) != tc.wantName {
				t.Errorf("%s: author %q, author name %q; want %q, %q", tc.key, it.Author, authorName(t, it), pid(t, tc.author), tc.wantName)
			}
		})
	}

	// The stale embedded name is recorded nowhere: not as an author
	// name, not as a name of the poster.
	for _, it := range s.Items(t) {
		if strings.Contains(it.MetadataJSON, fakeslack.StaleProfileName) {
			t.Errorf("item %s metadata carries the stale embedded name", it.ExternalID)
		}
	}
	if p, _ := poster(t, s, fakeslack.UserDisplay); slices.ContainsFunc(p.Names, func(n core.PosterName) bool { return n.Name == fakeslack.StaleProfileName }) {
		t.Errorf("poster %s accrued the stale embedded name", p.ID)
	}

	// The unattributed message is stored and counted like any other and
	// never fails or blocks its conversation: the backfill completes,
	// fetched equals stored, and it is found by its token.
	if err := rep.ConversationErrors[fakeslack.ChannelPublic]; err != nil {
		t.Errorf("public channel cycle error %v; want none", err)
	}
	want := len(wantStored(t, s, fakeslack.ChannelPublic, 0)) + 3 // the variant's three messages
	st, ok := s.IngestState(t, fakeslack.ChannelPublic)
	if !ok || !st.BackfillComplete || st.LastErrorClass != "" || st.FetchedCount != int64(want) || s.StoredCount(t, fakeslack.ChannelPublic) != int64(want) {
		t.Errorf("public channel state %+v (recorded %v), stored %d; want backfill complete, no error, fetched = stored = %d",
			st, ok, s.StoredCount(t, fakeslack.ChannelPublic), want)
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgUnattributed)
}

func TestAttribution_UserWinsWithoutAskingBotsInfo(t *testing.T) {
	t.Parallel()
	// Without the bot's own bot-ID-only message, the message carrying
	// both `user` and `bot_id` is the only one naming the bot: bots.info
	// is never asked about it.
	sc := fakeslack.DefaultScenario()
	sc.Messages = slices.DeleteFunc(sc.Messages, func(m fakeslack.Message) bool { return m.Key == fakeslack.MsgBotWithUser })
	s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &sc}, Cycles: 1})

	if it := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgUserAndBotID); it.Author != pid(t, fakeslack.UserDisplay) {
		t.Errorf("author %q, want %q", it.Author, pid(t, fakeslack.UserDisplay))
	}
	if _, bots := lookups(s.Fake.Requests()); bots[fakeslack.BotWithUser] != 0 {
		t.Errorf("bots.info asked about %s %d times; want never", fakeslack.BotWithUser, bots[fakeslack.BotWithUser])
	}
}

func TestAttribution_AuthorNameIsTheConnectorsCurrentNameAtIngest(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	post := func(key fakeslack.MessageKey) {
		s.Clock.Advance(time.Minute)
		s.Fake.Post(t, fakeslack.Message{Key: key, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
			Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(key)})
	}
	const (
		postedBeforeRefresh fakeslack.MessageKey = "public-posted-before-refresh"
		postedAfterRefresh  fakeslack.MessageKey = "public-posted-after-refresh"
	)

	// Renamed before the backfill: an old message carries the name at
	// backfill time, not the one it was posted under.
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	s.Cycle(t)
	if got := authorName(t, item(t, s, fakeslack.ChannelPublic, fakeslack.MsgStaleProfile)); got != fakeslack.RenamedDisplayName {
		t.Fatalf("backfilled author name %q, want the name at backfill time %q", got, fakeslack.RenamedDisplayName)
	}

	// Renamed back: until the next full refresh the connector's current
	// name is still the one it last read, and a new message carries it.
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.DisplayUserDisplayName)
	post(postedBeforeRefresh)
	s.Cycle(t)
	p, _ := poster(t, s, fakeslack.UserDisplay)
	if got := authorName(t, item(t, s, fakeslack.ChannelPublic, postedBeforeRefresh)); got != fakeslack.RenamedDisplayName || p.CurrentName != got {
		t.Errorf("before the full refresh: author name %q, current name %q; want both %q", got, p.CurrentName, fakeslack.RenamedDisplayName)
	}

	// After the full refresh the new name is current and a new message
	// carries it; names recorded at ingest are never revisited.
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	post(postedAfterRefresh)
	s.Cycle(t)
	p, _ = poster(t, s, fakeslack.UserDisplay)
	if got := authorName(t, item(t, s, fakeslack.ChannelPublic, postedAfterRefresh)); got != fakeslack.DisplayUserDisplayName || p.CurrentName != got {
		t.Errorf("after the full refresh: author name %q, current name %q; want both %q", got, p.CurrentName, fakeslack.DisplayUserDisplayName)
	}
	for _, k := range []fakeslack.MessageKey{fakeslack.MsgStaleProfile, postedBeforeRefresh} {
		if got := authorName(t, item(t, s, fakeslack.ChannelPublic, k)); got != fakeslack.RenamedDisplayName {
			t.Errorf("%s author name %q after the refresh; want the name at its ingest %q", k, got, fakeslack.RenamedDisplayName)
		}
	}
}

// currentMembers returns the poster IDs of a conversation's current
// members, sorted, and every row by poster ID.
func currentMembers(t *testing.T, s *testkit.SlackHarness, channel string) ([]string, map[string]core.Membership) {
	t.Helper()
	rows, err := s.Instance().Memberships(context.Background(), channel)
	if err != nil {
		t.Fatalf("Memberships(%s): %v", channel, err)
	}
	var cur []string
	all := map[string]core.Membership{}
	for _, r := range rows {
		all[r.PosterID] = r
		if r.IsCurrent {
			cur = append(cur, r.PosterID)
		}
	}
	slices.Sort(cur)
	return cur, all
}

// fakeMembers is the poster IDs of the fake's current members of
// channel, sorted.
func fakeMembers(t *testing.T, s *testkit.SlackHarness, channel string) []string {
	t.Helper()
	var out []string
	for _, u := range s.Fake.Members(t, channel) {
		out = append(out, pid(t, u))
	}
	slices.Sort(out)
	return out
}

// snapshot reads a conversation's membership snapshot.
func snapshot(t *testing.T, s *testkit.SlackHarness, channel string) core.MembershipSnapshot {
	t.Helper()
	snap, ok, err := s.Instance().MembershipSnapshot(context.Background(), channel)
	if err != nil || !ok {
		t.Fatalf("MembershipSnapshot(%s): recorded %v, err %v", channel, ok, err)
	}
	return snap
}

func TestMembership_CursorPagedCompleteSnapshot(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	_, reqs := cycleRequests(t, s)

	for _, ch := range allowlisted {
		pages := requestsOf(reqs, fakeslack.MethodConversationsMembers, ch)
		n := len(s.Fake.Members(t, ch))
		if want := (n + s.Fake.PageSize() - 1) / s.Fake.PageSize(); want < 2 || len(pages) != want {
			t.Errorf("%s: %d conversations.members pages for %d members at page size %d; want %d (at least two)", ch, len(pages), n, s.Fake.PageSize(), want)
		}
		for i, q := range pages {
			if (i == 0) != (q.Cursor == "") {
				t.Errorf("%s page %d cursor %q; want a cursor on every page but the first", ch, i+1, q.Cursor)
			}
		}
		if cur, _ := currentMembers(t, s, ch); !slices.Equal(cur, fakeMembers(t, s, ch)) {
			t.Errorf("%s current members %v; want every member %v", ch, cur, fakeMembers(t, s, ch))
		}
		if snap := snapshot(t, s, ch); !snap.LastAttemptOK || !snap.Complete || !snap.LastSuccessfulAt.Equal(s.Clock.Now()) {
			t.Errorf("%s snapshot %+v; want a successful complete snapshot at %v", ch, snap, s.Clock.Now())
		}
	}

	// A removed member stops being current at the next cycle; a new one
	// becomes current. The leaver keeps its row.
	s.Fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserNoName)
	s.Fake.AddMember(t, fakeslack.ChannelPublic, fakeslack.UserDMPartner)
	s.Clock.Advance(time.Minute)
	s.Cycle(t)
	cur, rows := currentMembers(t, s, fakeslack.ChannelPublic)
	if !slices.Equal(cur, fakeMembers(t, s, fakeslack.ChannelPublic)) || !slices.Contains(cur, pid(t, fakeslack.UserDMPartner)) {
		t.Errorf("current members after the change %v; want %v", cur, fakeMembers(t, s, fakeslack.ChannelPublic))
	}
	if r, ok := rows[pid(t, fakeslack.UserNoName)]; !ok || r.IsCurrent {
		t.Errorf("removed member row %+v (kept %v); want kept, not current", r, ok)
	}
	if snap := snapshot(t, s, fakeslack.ChannelPublic); !snap.LastAttemptOK || !snap.Complete || !snap.LastSuccessfulAt.Equal(s.Clock.Now()) {
		t.Errorf("snapshot after the change %+v; want successful and complete at %v", snap, s.Clock.Now())
	}
}

func TestMembership_FailureOnPageTwoLeavesRowsUnchanged(t *testing.T) {
	t.Parallel()
	ht := &hookTransport{}
	s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Cycles: 1})
	first := snapshot(t, s, fakeslack.ChannelPublic)
	_, before := currentMembers(t, s, fakeslack.ChannelPublic)

	// The fake drops a member, but the next read fails on its second
	// page: Slack answers the first page and fails the second.
	s.Fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserNoName)
	var failed int
	ht.set(func(method string, form url.Values) *http.Response {
		if method == slackconn.MethodConversationsMembers && form.Get(fakeslack.ParamChannel) == fakeslack.ChannelPublic && form.Get(fakeslack.ParamCursor) != "" {
			failed++
			return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal)
		}
		return nil
	})
	s.Clock.Advance(time.Minute)
	rep, reqs := cycleRequests(t, s)
	ht.set(nil)

	if failed == 0 || len(requestsOf(reqs, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic)) != 1 {
		t.Fatalf("premise: %d page-two failures, fake answered %d public member pages; want the first page served and the second failed",
			failed, len(requestsOf(reqs, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic)))
	}
	if c := errClass(rep.ConversationErrors[fakeslack.ChannelPublic]); c != ingest.ClassSourceUnavailable {
		t.Errorf("public channel cycle error class %q; want %q", c, ingest.ClassSourceUnavailable)
	}
	if slices.Contains(rep.MembershipRefreshed, fakeslack.ChannelPublic) || !slices.Contains(rep.MembershipRefreshed, fakeslack.ChannelPrivate) {
		t.Errorf("membership refreshed %v; want the private channel only", rep.MembershipRefreshed)
	}
	if _, after := currentMembers(t, s, fakeslack.ChannelPublic); !maps.EqualFunc(after, before, sameRow) {
		t.Errorf("membership rows changed by a failed snapshot:\n%v\nwant\n%v", after, before)
	}
	snap := snapshot(t, s, fakeslack.ChannelPublic)
	if snap.LastAttemptOK || snap.LastErrorClass != string(ingest.ClassSourceUnavailable) ||
		!snap.LastAttemptAt.Equal(s.Clock.Now()) || !snap.LastSuccessfulAt.Equal(first.LastSuccessfulAt) || !snap.Complete {
		t.Errorf("snapshot %+v; want a failed attempt now with class %s, the last success (%v, complete) unchanged",
			snap, ingest.ClassSourceUnavailable, first.LastSuccessfulAt)
	}

	// Once the read succeeds again the removal shows.
	s.Clock.Advance(time.Minute)
	s.Cycle(t)
	if _, rows := currentMembers(t, s, fakeslack.ChannelPublic); rows[pid(t, fakeslack.UserNoName)].IsCurrent {
		t.Errorf("removed member still current after a successful read")
	}
	if snap := snapshot(t, s, fakeslack.ChannelPublic); !snap.LastAttemptOK || !snap.LastSuccessfulAt.Equal(s.Clock.Now()) {
		t.Errorf("snapshot after recovery %+v; want successful at %v", snap, s.Clock.Now())
	}
}

// sameRow reports whether two membership rows are the same.
func sameRow(a, b core.Membership) bool {
	return a.IsCurrent == b.IsCurrent && a.FirstSeen.Equal(b.FirstSeen) && a.LastSeen.Equal(b.LastSeen)
}

// failFirstLookup arms ht to answer the first users.info or bots.info
// request with answer (nil passes it on, after the hook ran) and to
// count every lookup request it sees, answered or passed on; before is
// called on the first lookup, before it is answered.
func failFirstLookup(ht *hookTransport, before func(), answer func() *http.Response) *int {
	n := new(int)
	ht.set(func(method string, _ url.Values) *http.Response {
		if method != slackconn.MethodUsersInfo && method != slackconn.MethodBotsInfo {
			return nil
		}
		*n++
		if *n > 1 {
			return nil
		}
		if before != nil {
			before()
		}
		if answer == nil {
			return nil
		}
		return answer()
	})
	return n
}

// health reads the instance's stored health.
func health(t *testing.T, s *testkit.SlackHarness) core.ConnectorHealth {
	t.Helper()
	h, ok := s.Health(t)
	if !ok {
		t.Fatalf("no health recorded")
	}
	return h
}

func TestPosters_LookupOutageFailsTheFullRefresh(t *testing.T) {
	t.Parallel()
	answer := func(status int, code string) func() *http.Response {
		return func() *http.Response { return slackAnswer(status, code) }
	}
	cases := []struct {
		name   string
		answer func() *http.Response // nil: the cycle's context is cancelled instead
		class  ingest.ErrorClass     // "" means the cycle is aborted and records no health
	}{
		{"server error", answer(http.StatusBadGateway, fakeslack.ErrInternal), ingest.ClassSourceUnavailable},
		{"auth error", answer(http.StatusOK, fakeslack.ErrInvalidAuth), ingest.ClassAuth},
		{"rate limited without a 429", answer(http.StatusOK, fakeslack.ErrRateLimited), ingest.ClassRateLimited},
		{"cancelled", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ht := &hookTransport{}
			// Three cycles reach the steady state: no lookup at ingest.
			s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Cycles: 3})
			healthBefore := health(t, s)

			// A rename the full refresh would pick up; the refresh's
			// first lookup fails.
			s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
			s.Clock.Advance(s.Settings.PosterRefreshPeriod)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var asked *int
			if tc.answer != nil {
				asked = failFirstLookup(ht, nil, tc.answer)
			} else {
				asked = failFirstLookup(ht, cancel, nil)
			}
			rep := s.Runner.Cycle(ctx)
			ht.set(nil)

			// The call stops at the first failed lookup: no further
			// users.info or bots.info, and nothing applied.
			if *asked != 1 {
				t.Errorf("%d users.info/bots.info requests in the failed refresh; want 1 (stop at the first failure)", *asked)
			}
			if rep.PosterRefresh != "" || rep.PostersReported != 0 {
				t.Errorf("refresh %q, %d posters reported; want none counted", rep.PosterRefresh, rep.PostersReported)
			}
			if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.DisplayUserDisplayName {
				t.Errorf("current name %q after the failed refresh; want unchanged %q", p.CurrentName, fakeslack.DisplayUserDisplayName)
			}
			h := health(t, s)
			if tc.class != "" {
				if c := errClass(rep.InstanceError); c != tc.class || rep.State != string(tc.class) || h.State != string(tc.class) {
					t.Errorf("instance error class %q, report state %q, health state %q; want %q", c, rep.State, h.State, tc.class)
				}
			} else if !rep.Aborted || h.State != healthBefore.State {
				t.Errorf("aborted %v, health state %q; want aborted with health unchanged (%q)", rep.Aborted, h.State, healthBefore.State)
			}
			if !h.LastFullPosterRefreshAt.Equal(healthBefore.LastFullPosterRefreshAt) {
				t.Errorf("last full poster refresh %v; want unchanged %v", h.LastFullPosterRefreshAt, healthBefore.LastFullPosterRefreshAt)
			}

			// The next cycle is a full refresh again and picks the
			// rename up. After refused credentials that is the cycle
			// that retries authentication, once the retry interval has
			// passed (recovery_test.go covers the wait itself).
			if tc.class == ingest.ClassAuth {
				s.Clock.Advance(connector.AuthRetryInterval)
			}
			rep = s.Cycle(t)
			if rep.PosterRefresh != connector.PosterRefreshFull || rep.PostersReported == 0 || rep.InstanceError != nil {
				t.Errorf("next cycle: refresh %q, %d reported, error %v; want a full refresh, no error", rep.PosterRefresh, rep.PostersReported, rep.InstanceError)
			}
			if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
				t.Errorf("current name %q after the retried full refresh; want %q", p.CurrentName, fakeslack.RenamedDisplayName)
			}
			if h := health(t, s); !h.LastFullPosterRefreshAt.After(healthBefore.LastFullPosterRefreshAt) {
				t.Errorf("last full poster refresh %v; want later than %v", h.LastFullPosterRefreshAt, healthBefore.LastFullPosterRefreshAt)
			}
		})
	}
}

func TestPosters_LookupOutageKeepsTheObservedPoster(t *testing.T) {
	t.Parallel()
	ht := &hookTransport{}
	s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Cycles: 3})

	// A member who becomes current is a newly seen poster: the cycle's
	// observed refresh looks it up, and that lookup fails with a 5xx.
	s.Fake.AddMember(t, fakeslack.ChannelPublic, fakeslack.UserDMPartner)
	s.Clock.Advance(time.Minute)
	asked := failFirstLookup(ht, nil, func() *http.Response { return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal) })
	rep := s.Cycle(t)
	ht.set(nil)

	if *asked != 1 || rep.PosterRefresh != "" || rep.PostersReported != 0 {
		t.Errorf("failed observed refresh: %d lookups, refresh %q, %d reported; want 1 lookup, none counted", *asked, rep.PosterRefresh, rep.PostersReported)
	}
	if c := errClass(rep.InstanceError); c != ingest.ClassSourceUnavailable || rep.State != string(c) {
		t.Errorf("instance error class %q, state %q; want %q", c, rep.State, ingest.ClassSourceUnavailable)
	}
	if obs := s.Instance().ObservedPosters(); !slices.Contains(obs, fakeslack.UserDMPartner) {
		t.Errorf("observed posters %v after the failed refresh; want %s kept", obs, fakeslack.UserDMPartner)
	}
	if p, ok := poster(t, s, fakeslack.UserDMPartner); ok && (p.CurrentName != "" || p.IsBot != nil || p.Gone != nil) {
		t.Errorf("poster %s %+v after the failed refresh; want no name and unknown flags", p.ID, p)
	}

	// Once the fault clears, the next cycle reports it with exactly one
	// users.info.
	s.Clock.Advance(time.Minute)
	rep, reqs := cycleRequests(t, s)
	if users, bots := lookups(reqs); !maps.Equal(users, once(fakeslack.UserDMPartner)) || len(bots) != 0 {
		t.Errorf("recovery lookups: users.info %v, bots.info %v; want %s once", users, bots, fakeslack.UserDMPartner)
	}
	if rep.PosterRefresh != connector.PosterRefreshObserved || rep.PostersReported != 1 || rep.InstanceError != nil {
		t.Errorf("recovery: refresh %q, %d reported, error %v; want observed, 1, none", rep.PosterRefresh, rep.PostersReported, rep.InstanceError)
	}
	if p, ok := poster(t, s, fakeslack.UserDMPartner); !ok || p.CurrentName != fakeslack.DMPartnerDisplayName || flagOf(p.IsBot) != no || flagOf(p.Gone) != no {
		t.Errorf("poster %s %+v (exists %v); want named %q, not a bot, not gone", pid(t, fakeslack.UserDMPartner), p, ok, fakeslack.DMPartnerDisplayName)
	}
	if obs := s.Instance().ObservedPosters(); slices.Contains(obs, fakeslack.UserDMPartner) {
		t.Errorf("observed posters %v; want %s forgotten once reported", obs, fakeslack.UserDMPartner)
	}
}

func TestPosters_HTTP429IsWaitedOutWithinTheFullRefresh(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 3})
	healthBefore := health(t, s)

	// The client honours a 429's Retry-After and asks again, so the
	// refresh completes and counts; the cycle does not fail, and its
	// health reports the rate limit (state and flag).
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	s.Fake.RateLimitNext(t, fakeslack.MethodUsersInfo, 1, 1)
	rep, reqs := cycleRequests(t, s)

	var limited []string
	for _, q := range reqs {
		if q.Method == fakeslack.MethodUsersInfo && q.Status == http.StatusTooManyRequests {
			limited = append(limited, q.User)
		}
	}
	if len(limited) != 1 {
		t.Fatalf("premise: users.info answered 429 for %v; want one", limited)
	}
	if users, _ := lookups(reqs); users[limited[0]] != 2 {
		t.Errorf("users.info for the rate-limited %s sent %d times; want 2 (429, then the retry)", limited[0], users[limited[0]])
	}
	if rep.PosterRefresh != connector.PosterRefreshFull || rep.PostersReported == 0 {
		t.Errorf("refresh %q, %d reported; want a full refresh counted", rep.PosterRefresh, rep.PostersReported)
	}
	if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
		t.Errorf("current name %q; want %q", p.CurrentName, fakeslack.RenamedDisplayName)
	}
	h := health(t, s)
	if rep.InstanceError != nil || !rep.RateLimited || rep.State != string(ingest.ClassRateLimited) {
		t.Errorf("cycle error %v, rate limited %v, state %q; want no error, rate limited, %s", rep.InstanceError, rep.RateLimited, rep.State, ingest.ClassRateLimited)
	}
	if h.State != string(ingest.ClassRateLimited) || !h.RateLimited ||
		!h.LastFullPosterRefreshAt.After(healthBefore.LastFullPosterRefreshAt) || !h.LastSuccessfulCycleAt.After(healthBefore.LastSuccessfulCycleAt) {
		t.Errorf("health %+v; want %s, flagged, with the cycle and the full refresh stamped after %v",
			h, ingest.ClassRateLimited, healthBefore.LastFullPosterRefreshAt)
	}
}

func TestPosters_FailedLookupInAFullRefreshOmitsOnlyThatPoster(t *testing.T) {
	t.Parallel()
	body := func(status int, b string) func() *http.Response {
		return func() *http.Response {
			resp := slackAnswer(status, "")
			resp.Body = io.NopCloser(strings.NewReader(b))
			return resp
		}
	}
	other, _ := json.Marshal(map[string]any{"ok": true, "user": map[string]any{"id": fakeslack.UserDisplay, "name": fakeslack.UsernameOnlyUsername}})
	cases := []struct {
		name   string
		answer func() *http.Response
	}{
		{"user not found", func() *http.Response { return slackAnswer(http.StatusOK, fakeslack.ErrUserNotFound) }},
		{"answer does not decode", body(http.StatusOK, "{not json")},
		{"answer names another user", body(http.StatusOK, string(other))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ht := &hookTransport{}
			s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Cycles: 3})
			before, _ := poster(t, s, fakeslack.UserRealOnly)

			// The full refresh's lookup of one known user fails in a way
			// that is about that user; another user was renamed.
			s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
			s.Clock.Advance(s.Settings.PosterRefreshPeriod)
			var asked int
			ht.set(func(method string, form url.Values) *http.Response {
				if method == slackconn.MethodUsersInfo && form.Get(fakeslack.ParamUser) == fakeslack.UserRealOnly {
					asked++
					return tc.answer()
				}
				return nil
			})
			rep, reqs := cycleRequests(t, s)
			ht.set(nil)

			// One report per lookup the fake answered ok (the steady
			// cycle's only lookups are the refresh's): the failed one
			// is omitted, not reported from the directory.
			served := 0
			for _, q := range reqs {
				if (q.Method == fakeslack.MethodUsersInfo || q.Method == fakeslack.MethodBotsInfo) && q.Error == "" {
					served++
				}
			}
			if rep.PosterRefresh != connector.PosterRefreshFull || rep.PostersReported != served || served == 0 || rep.InstanceError != nil {
				t.Errorf("refresh %q, %d reported of %d lookups served, error %v; want the full refresh counted with one report per served lookup, no instance error",
					rep.PosterRefresh, rep.PostersReported, served, rep.InstanceError)
			}
			if asked != 1 {
				t.Errorf("users.info asked about %s %d times in the cycle; want once (a failed lookup is not repeated)", fakeslack.UserRealOnly, asked)
			}
			if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
				t.Errorf("renamed poster's current name %q; want %q", p.CurrentName, fakeslack.RenamedDisplayName)
			}
			// Omitted, not reported with a made-up name or flag: the
			// stored poster is unchanged.
			if p, _ := poster(t, s, fakeslack.UserRealOnly); p.CurrentName != before.CurrentName || flagOf(p.IsBot) != flagOf(before.IsBot) || flagOf(p.Gone) != flagOf(before.Gone) {
				t.Errorf("poster %s after its failed lookup: name %q bot %v gone %v; want unchanged %q, %v, %v",
					p.ID, p.CurrentName, flagOf(p.IsBot), flagOf(p.Gone), before.CurrentName, flagOf(before.IsBot), flagOf(before.Gone))
			}
		})
	}
}
