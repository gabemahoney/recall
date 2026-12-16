package slackconn_test

// Scope: posters, bot-ID attribution and membership, in-process through the testkit Slack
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
//     nothing about the poster (5xx, unrecoverable auth,
//     cancelled) fails at that lookup, applies nothing and is not
//     counted: a full refresh runs again next cycle (after auth, the
//     cycle that retries authentication), an observed poster stays
//     observed; HTTP 429 and decoded limits are waited out by Posters, which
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
// (mentions_test.go, mentions_render_test.go); the generic poster
// recording (accrual order, A to B to A, tri-state storage) and core's
// membership store rules (internal/core, internal/store).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// requireDirectoryNoSecrets stops before a diagnostic can print leaked bytes.
// Scan accepted, current and explicitly injected values without exposing them.
func requireDirectoryNoSecrets(t *testing.T, s *testkit.SlackHarness, location string, value any, extra ...testkit.TestSecret) {
	t.Helper()
	secrets := append([]testkit.TestSecret{s.Secrets.AdminSecret}, extra...)
	secrets = append(secrets, slices.Collect(maps.Values(s.ReaderTokens))...)
	secrets = append(secrets, slices.Collect(maps.Values(s.Secrets.Tokens))...)
	data := []byte(fmt.Sprintf("%+v", value))
	testkit.AssertNoSecrets(t, location, data, secrets...)
	if testkit.CountSecretMatches(data, secrets...) != 0 {
		t.FailNow()
	}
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
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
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
		{"human member", fakeslack.UserOwner, fakeslack.OwnerDisplayName, no, no},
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
	// once: the public channel's members, the two users
	// known only from mentions (one of which fails), and the two bots
	// of the bot-ID-only messages.
	_, reqs := cycleRequests(t, s)
	users, bots := lookups(reqs)
	wantUsers := once(fakeslack.UserOwner, fakeslack.UserDisplay, fakeslack.UserRealOnly, fakeslack.UserUsernameOnly,
		fakeslack.UserNoName, fakeslack.UserBot, fakeslack.UserMentionResolved, fakeslack.UserMentionFailing)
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
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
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
	fake := testkit.SlackDMListFake()
	fake.PageSize = 2 // The three-party group DM must span pages too.
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fake})
	_, reqs := cycleRequests(t, s)

	// Public and private channels each have only their own Reader; the
	// shared group DM ranks connector_token_other above connector_token.
	for ch, reader := range map[string]string{
		fakeslack.ChannelPublic:  testkit.SecretsTokenKey,
		fakeslack.ChannelPrivate: testkit.SecretsTokenKeyOther,
		fakeslack.GroupDMBots:    testkit.SecretsTokenKeyOther,
	} {
		pages := requestsOf(reqs, fakeslack.MethodConversationsMembers, ch)
		n := len(s.Fake.Members(t, ch))
		if want := (n + s.Fake.PageSize() - 1) / s.Fake.PageSize(); want < 2 || len(pages) != want {
			t.Errorf("%s: %d conversations.members pages for %d members at page size %d; want %d (at least two)", ch, len(pages), n, s.Fake.PageSize(), want)
		}
		for i, q := range pages {
			if q.TokenName != reader || q.Limit != "200" {
				t.Errorf("%s page %d Reader %q, limit %s; want %q, 200", ch, i+1, q.TokenName, q.Limit, reader)
			}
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
	for _, fault := range []string{"network", "5xx", "undecodable", "internal"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			transport := &faultTransport{fail: fault == "network"}
			var reader string
			ht := &hookTransport{}
			sc := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &sc}, NoRescan: true, Cycles: 1, Client: func(c *slackconn.ClientConfig) {
				c.Transport = transport
				ht.install(c)
				key, prior := c.TokenKey, c.OnRequest
				c.OnRequest = func(method string, at time.Time) {
					if prior != nil {
						prior(method, at)
					}
					reader = key
				}
			}})
			wantClass := ingest.ClassSourceUnavailable
			if fault == "undecodable" {
				wantClass = ingest.ClassMalformedSource
			}
			if fault == "internal" {
				wantClass = ingest.ClassInternal
			}
			first := snapshot(t, s, fakeslack.ChannelPublic)
			_, before := currentMembers(t, s, fakeslack.ChannelPublic)

			// The fake drops a member, but the next read fails on its second
			// page: Slack answers the first page and fails the second.
			s.Fake.RemoveMember(t, fakeslack.ChannelPublic, fakeslack.UserNoName)
			var failed int
			var attempts []string
			ht.set(func(method string, form url.Values) *http.Response {
				transport.method = ""
				if method == slackconn.MethodConversationsMembers && form.Get(fakeslack.ParamChannel) == fakeslack.ChannelPublic {
					attempts = append(attempts, reader)
				}
				if method == slackconn.MethodConversationsMembers && form.Get(fakeslack.ParamChannel) == fakeslack.ChannelPublic && form.Get(fakeslack.ParamCursor) != "" {
					failed++
					switch fault {
					case "network", "undecodable":
						transport.method = method
						return nil
					case "internal":
						return slackAnswer(http.StatusOK, "invalid_arguments")
					default:
						return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal)
					}
				}
				return nil
			})
			s.Clock.Advance(time.Minute)
			rep, reqs := cycleRequests(t, s)
			requireDirectoryNoSecrets(t, s, "terminal membership cycle", rep)
			if !slices.Equal(attempts, []string{testkit.SecretsTokenKey, testkit.SecretsTokenKey}) {
				t.Fatal("terminal failure tried a peer or failed before its completed prefix")
			}

			if failed == 0 || len(requestsOf(reqs, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic)) != 1 {
				t.Fatalf("premise: %d page-two failures, fake answered %d public member pages; want the first page served and the second failed",
					failed, len(requestsOf(reqs, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic)))
			}
			if c := errClass(rep.ConversationErrors[fakeslack.ChannelPublic]); c != wantClass {
				t.Errorf("public channel cycle error class %q; want %q", c, wantClass)
			}
			if slices.Contains(rep.MembershipRefreshed, fakeslack.ChannelPublic) || !slices.Contains(rep.MembershipRefreshed, fakeslack.ChannelPrivate) {
				t.Errorf("membership refreshed %v; want the private channel and no public channel", rep.MembershipRefreshed)
			}
			if _, after := currentMembers(t, s, fakeslack.ChannelPublic); !maps.EqualFunc(after, before, sameRow) {
				t.Error("membership rows changed by a failed snapshot")
			}
			snap := snapshot(t, s, fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "failed membership snapshot", snap)
			if snap.LastAttemptOK || snap.LastErrorClass != string(wantClass) ||
				!snap.LastAttemptAt.Equal(s.Clock.Now()) || !snap.LastSuccessfulAt.Equal(first.LastSuccessfulAt) || !snap.Complete {
				t.Errorf("snapshot %+v; want a failed attempt now with class %s, the last success (%v, complete) unchanged",
					snap, wantClass, first.LastSuccessfulAt)
			}
			got, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "terminal membership result", []any{got, err})
			if !got.IsZero() || ingest.ClassOf(err) != wantClass || !slices.Equal(attempts, []string{testkit.SecretsTokenKey, testkit.SecretsTokenKey, testkit.SecretsTokenKey, testkit.SecretsTokenKey}) {
				t.Fatal("terminal membership failure returned partial evidence or tried a peer")
			}
			ht.set(nil)
			transport.method = ""

			// Once the read succeeds again the removal shows.
			s.Clock.Advance(time.Minute)
			s.Cycle(t)
			if _, rows := currentMembers(t, s, fakeslack.ChannelPublic); rows[pid(t, fakeslack.UserNoName)].IsCurrent {
				t.Errorf("removed member still current after a successful read")
			}
			snap = snapshot(t, s, fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "recovered membership snapshot", snap)
			if !snap.LastAttemptOK || !snap.LastSuccessfulAt.Equal(s.Clock.Now()) {
				t.Errorf("snapshot after recovery %+v; want successful at %v", snap, s.Clock.Now())
			}
		})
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
				s.Clock.Advance(ingest.AuthRetryInterval)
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

func TestPosters_RateLimitIsWaitedOutWithinTheFullRefresh(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusTooManyRequests, http.StatusOK} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Cycles: 3})
			healthBefore := health(t, s)

			// Posters waits for the lookup hold and asks again, so the
			// refresh completes and counts; the cycle does not fail, and its
			// health reports the rate limit (state and flag).
			s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
			s.Clock.Advance(s.Settings.PosterRefreshPeriod)
			retry := "120"
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, fakeslack.MethodUsersInfo, "", 1, fakeslack.TokenFault{Status: status, Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
			rep, reqs := cycleRequests(t, s)
			requireDirectoryNoSecrets(t, s, "rate-limited poster refresh", rep)

			var limited []string
			for _, q := range reqs {
				if q.Method == fakeslack.MethodUsersInfo && q.Error == fakeslack.ErrRateLimited {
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
			p, _ := poster(t, s, fakeslack.UserDisplay)
			requireDirectoryNoSecrets(t, s, "refreshed poster", p)
			if p.CurrentName != fakeslack.RenamedDisplayName {
				t.Errorf("current name %q; want %q", p.CurrentName, fakeslack.RenamedDisplayName)
			}
			h := health(t, s)
			requireDirectoryNoSecrets(t, s, "rate-limited refresh health", h)
			if rep.InstanceError != nil || !rep.RateLimited || rep.State != string(ingest.ClassRateLimited) {
				t.Errorf("cycle error %v, rate limited %v, state %q; want no error, rate limited, %s", rep.InstanceError, rep.RateLimited, rep.State, ingest.ClassRateLimited)
			}
			if h.State != string(ingest.ClassRateLimited) || !h.RateLimited ||
				!h.LastFullPosterRefreshAt.After(healthBefore.LastFullPosterRefreshAt) || !h.LastSuccessfulCycleAt.After(healthBefore.LastSuccessfulCycleAt) {
				t.Errorf("health %+v; want %s, flagged, with the cycle and the full refresh stamped after %v",
					h, ingest.ClassRateLimited, healthBefore.LastFullPosterRefreshAt)
			}
		})
	}
}

func TestPosters_FailedLookupInAFullRefreshPreservesPreviousAnswers(t *testing.T) {
	t.Parallel()
	body := func(status int, b string) func() *http.Response {
		return func() *http.Response {
			resp := slackAnswer(status, "")
			resp.Body = io.NopCloser(strings.NewReader(b))
			return resp
		}
	}
	other, _ := json.Marshal(map[string]any{"ok": true, "user": map[string]any{"id": fakeslack.UserDisplay, "name": fakeslack.UsernameOnlyUsername}})
	otherBot, _ := json.Marshal(map[string]any{"ok": true, "bot": map[string]any{"id": fakeslack.BotWithUser, "name": fakeslack.BotWithUserName}})
	cases := []struct {
		name, method, param, id string
		answer                  func() *http.Response
	}{
		{"user not found", fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserRealOnly, func() *http.Response { return slackAnswer(http.StatusOK, fakeslack.ErrUserNotFound) }},
		{"user answer does not decode", fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserRealOnly, body(http.StatusOK, "{not json")},
		{"answer names another user", fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserRealOnly, body(http.StatusOK, string(other))},
		{"bot not found", fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, func() *http.Response { return slackAnswer(http.StatusOK, fakeslack.ErrBotNotFound) }},
		{"bot answer does not decode", fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, body(http.StatusOK, "{not json")},
		{"answer names another bot", fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, body(http.StatusOK, string(otherBot))},
	}
	for _, code := range []string{"access_denied", "ekm_access_denied", "team_access_not_granted", fakeslack.ErrInternal} {
		cases = append(cases,
			struct {
				name, method, param, id string
				answer                  func() *http.Response
			}{"user " + code, fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserRealOnly, func() *http.Response { return slackAnswer(http.StatusOK, code) }},
			struct {
				name, method, param, id string
				answer                  func() *http.Response
			}{"bot " + code, fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, func() *http.Response { return slackAnswer(http.StatusOK, code) }},
		)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ht := &hookTransport{}
			s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Cycles: 3})
			before, _ := poster(t, s, tc.id)

			// The full refresh's lookup of one known user fails in a way
			// that is about that user; another user was renamed.
			s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
			s.Clock.Advance(s.Settings.PosterRefreshPeriod)
			var asked int
			ht.set(func(method string, form url.Values) *http.Response {
				if method == tc.method && form.Get(tc.param) == tc.id {
					asked++
					return tc.answer()
				}
				return nil
			})
			rep, reqs := cycleRequests(t, s)
			requireDirectoryNoSecrets(t, s, "failed-ID refresh", rep)
			// A second full refresh in this cycle shares the failed-ID cache.
			_, err := s.Connector.Posters(t.Context(), ingest.PosterRequest{All: true, IDs: []string{tc.id}})
			requireDirectoryNoSecrets(t, s, "cached failed lookup", err)
			if err != nil {
				t.Fatal(err)
			}
			ht.set(nil)

			// A failed user lookup is omitted; a failed bot lookup reports
			// only its type flag. Neither overwrites the previous answer.
			served := 0
			for _, q := range reqs {
				if (q.Method == fakeslack.MethodUsersInfo || q.Method == fakeslack.MethodBotsInfo) && q.Error == "" {
					served++
				}
			}
			wantReported := served
			if tc.method == fakeslack.MethodBotsInfo {
				wantReported++
			}
			if rep.PosterRefresh != connector.PosterRefreshFull || rep.PostersReported != wantReported || served == 0 || rep.InstanceError != nil {
				t.Errorf("refresh %q, %d reported of %d lookups served, error %v; want the full refresh counted without replacing a failed answer, no instance error",
					rep.PosterRefresh, rep.PostersReported, served, rep.InstanceError)
			}
			if asked != 1 {
				t.Errorf("%s asked about %s %d times in the cycle; want once (a failed lookup is not repeated)", tc.method, tc.id, asked)
			}
			if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
				t.Errorf("renamed poster's current name %q; want %q", p.CurrentName, fakeslack.RenamedDisplayName)
			}
			// Omitted, not reported with a made-up name or flag: the
			// stored poster is unchanged.
			if p, _ := poster(t, s, tc.id); p.CurrentName != before.CurrentName || flagOf(p.IsBot) != flagOf(before.IsBot) || flagOf(p.Gone) != flagOf(before.Gone) {
				t.Errorf("poster %s after its failed lookup: name %q bot %v gone %v; want unchanged %q, %v, %v",
					p.ID, p.CurrentName, flagOf(p.IsBot), flagOf(p.Gone), before.CurrentName, flagOf(before.IsBot), flagOf(before.Gone))
			}
		})
	}
}

func TestPosters_ReadersShareDirectoryAcrossFetchAndRender(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), NoRescan: true})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := s.Connector.StartCycle(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Connector.Conversations(ctx); err != nil {
		t.Fatal(err)
	}
	// Fetch public first, then private. The fixture gives each channel a
	// different Reader, while both channels contain UserRealOnly.
	for _, entry := range []struct{ channel, reader string }{
		{fakeslack.ChannelPublic, testkit.SecretsTokenKey},
		{fakeslack.ChannelPrivate, testkit.SecretsTokenKeyOther},
	} {
		channel, reader := entry.channel, entry.reader
		cursor := ""
		for {
			page, err := s.Connector.Fetch(ctx, channel, cursor)
			if err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			for _, message := range page.Messages {
				if _, err := s.Connector.RenderMessage(ctx, message); err != nil {
					t.Fatalf("RenderMessage: %v", err)
				}
			}
			if page.CaughtUp {
				break
			}
			cursor = page.Cursor
		}
		requests := requestsOf(s.Fake.Requests(), fakeslack.MethodConversationsHistory, channel)
		if len(requests) == 0 {
			t.Fatal("premise: Fetch sent no history request")
		}
		for _, request := range requests {
			if request.TokenName != reader {
				t.Errorf("%s fetched by %q; want %q", channel, request.TokenName, reader)
			}
		}
	}
	// These winners were calculated independently from the fixture IDs and
	// keys (64-bit FNV-1a of ID, NUL, key). In particular, both bot lookups
	// and the public-only mention use the Reader outside the public channel.
	winners := map[string]string{
		fakeslack.UserDisplay:         testkit.SecretsTokenKey,
		fakeslack.UserRealOnly:        testkit.SecretsTokenKeyOther,
		fakeslack.UserMentionResolved: testkit.SecretsTokenKeyOther,
		fakeslack.UserMentionFailing:  testkit.SecretsTokenKey,
		fakeslack.BotWithUser:         testkit.SecretsTokenKeyOther,
		fakeslack.BotNoUser:           testkit.SecretsTokenKeyOther,
	}
	seen := map[string]int{}
	for _, q := range s.Fake.Requests() {
		id := q.User
		if q.Method == fakeslack.MethodBotsInfo {
			id = q.Bot
		} else if q.Method != fakeslack.MethodUsersInfo {
			continue
		}
		seen[id]++
		if want, ok := winners[id]; ok && q.TokenName != want {
			t.Errorf("lookup of %s charged %q; want %q", id, q.TokenName, want)
		}
	}
	for id := range winners {
		if seen[id] != 1 {
			t.Errorf("lookup of %s sent %d times across Fetching Readers; want 1", id, seen[id])
		}
	}

	users, bots := lookups(s.Fake.Requests())
	request := ingest.PosterRequest{IDs: []string{fakeslack.UserDisplay, fakeslack.UserRealOnly, fakeslack.BotNoUser, fakeslack.UserDisplay, fakeslack.UserMentionFailing}}
	want := []ingest.PosterReport{
		{ID: fakeslack.UserDisplay, Name: fakeslack.DisplayUserDisplayName, IsBot: ingest.FlagFalse, Gone: ingest.FlagFalse},
		{ID: fakeslack.UserRealOnly, Name: fakeslack.RealOnlyRealName, IsBot: ingest.FlagFalse, Gone: ingest.FlagFalse},
		{ID: fakeslack.BotNoUser, Name: fakeslack.BotNoUserName, IsBot: ingest.FlagTrue, Gone: ingest.FlagFalse},
	}
	got, err := s.Connector.Posters(ctx, request)
	requireDirectoryNoSecrets(t, s, "shared directory reports", []any{got, err})
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("Posters = %+v, %v; want %+v", got, err, want)
	}
	if afterUsers, afterBots := lookups(s.Fake.Requests()); !maps.Equal(afterUsers, users) || !maps.Equal(afterBots, bots) {
		t.Error("observed refresh repeated an author, mention or failed-ID lookup")
	}
	// A full refresh bypasses successful cached answers, but still shares
	// the failed-ID cache for this cycle.
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	request.All = true
	want[0].Name = fakeslack.RenamedDisplayName
	got, err = s.Connector.Posters(ctx, request)
	requireDirectoryNoSecrets(t, s, "full directory reports", []any{got, err})
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("full Posters = %+v, %v; want %+v", got, err, want)
	}
	afterUsers, afterBots := lookups(s.Fake.Requests())
	users[fakeslack.UserDisplay]++
	users[fakeslack.UserRealOnly]++
	bots[fakeslack.BotNoUser]++
	if !maps.Equal(afterUsers, users) || !maps.Equal(afterBots, bots) {
		t.Errorf("full refresh lookups %v / %v; want %v / %v", afterUsers, afterBots, users, bots)
	}
}

func TestPosters_ReaderFailureFailsOverAndRechecksEligibility(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, code, method, id, key, channel string
	}{
		{"credential", fakeslack.ErrInvalidAuth, fakeslack.MethodUsersInfo, fakeslack.UserDisplay, testkit.SecretsTokenKey, fakeslack.ChannelPublic},
		{"scope", "missing_scope", fakeslack.MethodBotsInfo, fakeslack.BotNoUser, testkit.SecretsTokenKeyOther, fakeslack.ChannelPrivate},
		{"no_permission", "no_permission", fakeslack.MethodUsersInfo, fakeslack.UserDisplay, testkit.SecretsTokenKey, fakeslack.ChannelPublic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, peer := range []bool{true, false} {
				t.Run(fmt.Sprintf("healthy_peer=%v", peer), func(t *testing.T) {
					t.Parallel()
					readers := testkit.SlackDMRosterReaders()
					if !peer {
						readers = slices.DeleteFunc(readers, func(r testkit.SlackReaderOptions) bool { return r.Key != tc.key })
					}
					s := loadSlack(t, testkit.SlackOptions{Readers: readers, Fake: testkit.SlackDMListFake()})
					if err := s.Connector.StartCycle(t.Context()); err != nil {
						t.Fatal(err)
					}
					if _, err := s.Connector.Conversations(t.Context()); err != nil {
						t.Fatal(err)
					}
					secret := testkit.NewSlackBotToken(t)
					s.Fake.SetTokenFault(t, tc.key, tc.method, "", fakeslack.TokenFault{Error: tc.code, Needed: secret.Reveal()})
					request := ingest.PosterRequest{IDs: []string{tc.id}}
					got, err := s.Connector.Posters(t.Context(), request)
					class := ingest.ClassAuth
					if peer {
						class = ingest.ClassConversationUnavailable
					}
					reports := s.Connector.CredentialReports()
					requireDirectoryNoSecrets(t, s, "lookup failure and Reader reports", []any{got, err, reports}, secret)
					if peer {
						if err != nil || len(got) != 1 || got[0].ID != tc.id || s.Fake.Count(tc.method) != 2 || s.Fake.TokenCount(tc.key, tc.method) != 1 {
							t.Fatalf("Posters = %+v, %v; want same-call failover and two attempts", got, err)
						}
					} else if len(got) != 0 || errClass(err) != class || s.Fake.Count(tc.method) != 1 {
						t.Fatalf("Posters = %+v, %v; want zero reports, %s and one attempt", got, err, class)
					}
					for _, report := range reports {
						want := ingest.CredentialStateOK
						if report.Credential == tc.key {
							want = ingest.CredentialStateAuth
							if tc.code == "missing_scope" {
								want = ingest.CredentialStateMissingScope
								if report.NeededScope != "unrecognized" {
									t.Error("malicious needed scope was not replaced")
								}
							}
						}
						if report.State != want {
							t.Errorf("Reader %s state %s; want %s", report.Credential, report.State, want)
						}
					}
					before := s.Fake.Total()
					members, err := s.Connector.Membership(t.Context(), tc.channel)
					requireDirectoryNoSecrets(t, s, "membership after Reader failure", []any{members, err}, secret)
					if !members.IsZero() || errClass(err) != class {
						t.Errorf("Membership after failed Reader = %+v, %v; want zero, %s", members, err, class)
					}
					page, err := s.Connector.Fetch(t.Context(), tc.channel, "")
					requireDirectoryNoSecrets(t, s, "fetch after Reader failure", []any{page, err}, secret)
					if len(page.Messages) != 0 || page.Cursor != "" || errClass(err) != class || s.Fake.Total() != before {
						t.Errorf("Fetch after failed Reader = %+v, %v; want zero, %s and no requests", page, err, class)
					}
					got, err = s.Connector.Posters(t.Context(), request)
					requireDirectoryNoSecrets(t, s, "lookup after Reader failure", []any{got, err}, secret)
					if peer {
						if err != nil || len(got) != 1 || got[0].ID != tc.id || s.Fake.Count(tc.method) != 2 {
							t.Errorf("next step through healthy Reader = %+v, %v; want one successful lookup", got, err)
						}
					} else if len(got) != 0 || errClass(err) != ingest.ClassAuth || s.Fake.Total() != before {
						t.Errorf("all-failed Posters = %+v, %v; want auth and no request", got, err)
					}
				})
			}
		})
	}
}

func TestMembership_DeduplicatesOrDiscardsPagedAnswers(t *testing.T) {
	t.Parallel()
	for _, outcome := range []string{"complete", "page error", "repeated cursor"} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			ht := &hookTransport{}
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Client: func(c *slackconn.ClientConfig) {
				if c.TokenKey == testkit.SecretsTokenKeyOther {
					ht.install(c)
				}
			}})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal(err)
			}
			calls := 0
			ht.set(func(method string, form url.Values) *http.Response {
				if method != fakeslack.MethodConversationsMembers || form.Get(fakeslack.ParamChannel) != fakeslack.GroupDMBots {
					return nil
				}
				calls++
				members := []string{fakeslack.UserOwner, "", fakeslack.UserDMBotPublic, fakeslack.UserOwner}
				next := "second-page"
				if calls > 1 {
					if form.Get(fakeslack.ParamCursor) != next {
						t.Error("membership did not continue the returned cursor")
					}
					if outcome == "page error" {
						return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal)
					}
					members = []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate}
					if outcome == "complete" {
						next = ""
					}
				}
				body, err := json.Marshal(map[string]any{"ok": true, "members": members, "response_metadata": map[string]string{"next_cursor": next}})
				if err != nil {
					t.Fatal(err)
				}
				response := slackAnswer(http.StatusOK, "")
				response.Body = io.NopCloser(bytes.NewReader(body))
				return response
			})
			got, err := s.Connector.Membership(t.Context(), fakeslack.GroupDMBots)
			requireDirectoryNoSecrets(t, s, "paged membership", []any{got, err})
			if calls != 2 || s.Fake.Count(fakeslack.MethodConversationsMembers) != 0 {
				t.Fatalf("selected Reader answered %d pages, fake answered %d; want 2 and 0", calls, s.Fake.Count(fakeslack.MethodConversationsMembers))
			}
			if outcome == "complete" {
				if err != nil || !got.Complete || len(got.NonMembers) != 0 || !slices.Equal(got.Members, []string{fakeslack.UserOwner, fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate}) {
					t.Errorf("Membership = %+v, %v; want all three parties once in source order", got, err)
				}
			} else {
				class := ingest.ClassSourceUnavailable
				if outcome == "repeated cursor" {
					class = ingest.ClassMalformedSource
				}
				if !got.IsZero() || errClass(err) != class {
					t.Errorf("Membership = %+v, %v; want zero, %s", got, err, class)
				}
			}
		})
	}
}

func TestMembership_PartialReaderListingSuppliesNoProvenance(t *testing.T) {
	t.Parallel()
	fake := testkit.SlackDMListFake()
	fake.PageSize = 1 // Public is the first ID in the public Reader's listing.
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fake})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Fake.RepeatListingCursor(t, testkit.SecretsTokenKey, 1)
	conversations, err := s.Connector.Conversations(t.Context())
	requireDirectoryNoSecrets(t, s, "partial listing", []any{conversations, err})
	if err != nil || len(conversations) == 0 || slices.ContainsFunc(conversations, func(c ingest.Conversation) bool { return c.ID == fakeslack.ChannelPublic }) {
		t.Fatalf("discovery = %+v, %v; want only the healthy Reader's conversations", conversations, err)
	}
	before := s.Fake.Total()
	got, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
	requireDirectoryNoSecrets(t, s, "partial-listing membership", []any{got, err})
	if !got.IsZero() || errClass(err) != ingest.ClassConversationUnavailable || s.Fake.Total() != before {
		t.Errorf("Membership = %+v, %v; want zero, conversation_unavailable and no request", got, err)
	}
}

func TestMembership_FailoverRestartsCompletedPrefix(t *testing.T) {
	t.Parallel()
	for _, code := range []string{fakeslack.ErrInvalidAuth, fakeslack.ErrNotInChannel, fakeslack.ErrRateLimited} {
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			var s *testkit.SlackHarness
			calls := 0
			s = loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 1}, NoRescan: true, Client: func(c *slackconn.ClientConfig) {
				if c.TokenKey != testkit.SecretsTokenKey {
					return
				}
				prior := c.OnRequest
				c.OnRequest = func(method string, at time.Time) {
					if prior != nil {
						prior(method, at)
					}
					if method != fakeslack.MethodConversationsMembers {
						return
					}
					calls++
					if calls == 3 {
						// Remove a member already returned by the first page. Only the
						// replacement Reader's complete snapshot may be published.
						old := s.Fake.Members(t, fakeslack.ChannelPublic)[0]
						s.Fake.RemoveMember(t, fakeslack.ChannelPublic, old)
						retry := "600"
						s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, method, fakeslack.ChannelPublic, 1, fakeslack.TokenFault{Error: code, RetryAfter: &retry})
					}
				}
			}})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("start failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("listing failed")
			}
			got, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "restarted membership", []any{got, err})
			want := s.Fake.Members(t, fakeslack.ChannelPublic)
			if err != nil || !got.Complete || len(got.NonMembers) != 0 || !slices.Equal(got.Members, want) {
				t.Fatalf("Membership = %+v, %v; want complete %v", got, err, want)
			}
			reqs := requestsOf(s.Fake.Requests(), fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic)
			if len(reqs) != 3+len(want) {
				t.Fatalf("member requests = %d; want %d", len(reqs), 3+len(want))
			}
			for i, q := range reqs {
				key := testkit.SecretsTokenKey
				if i >= 3 {
					key = testkit.SecretsTokenKeyOther
				}
				if q.TokenName != key || (q.Cursor == "") != (i == 0 || i == 3) {
					t.Fatalf("member request %d has wrong Reader or cursor boundary", i)
				}
			}
			if reqs[2].Error != code || reqs[3].Error != "" {
				t.Fatal("fault or replacement first page missing")
			}
		})
	}
}

func TestMembership_SubjectExclusionsAndHoldExhaustion(t *testing.T) {
	t.Parallel()
	codes := []string{"channel_not_found", "not_in_channel", "access_denied", "channel_is_limited_access", "method_not_supported_for_channel_type", "ekm_access_denied", "team_access_not_granted", "thread_not_found", fakeslack.ErrRateLimited}
	for _, code := range codes {
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &sc}, NoRescan: true})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("start failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("listing failed")
			}
			// A live peer hold distinguishes holds-only from mixed exhaustion.
			retry := "3600"
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKeyOther, fakeslack.MethodConversationsMembers, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
			err := s.Connector.ReaderClient(testkit.SecretsTokenKeyOther).Call(t.Context(), fakeslack.MethodConversationsMembers, url.Values{"channel": {fakeslack.ChannelPublic}}, nil)
			if ingest.ClassOf(err) != ingest.ClassRateLimited {
				t.Fatal("peer hold not primed")
			}
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic, 1, fakeslack.TokenFault{Error: code, RetryAfter: &retry})
			at := s.Clock.Now()
			got, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "membership exhaustion", []any{got, err})
			wantClass := ingest.ClassConversationUnavailable
			if code == fakeslack.ErrRateLimited {
				wantClass = ingest.ClassRateLimited
			}
			if !got.IsZero() || ingest.ClassOf(err) != wantClass || !s.Clock.Now().Equal(at) {
				t.Fatalf("Membership = %+v, %v; want zero, %s without waiting", got, err, wantClass)
			}
			offset := len(s.Fake.Requests())
			cursor := ""
			for {
				page, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, cursor)
				requireDirectoryNoSecrets(t, s, "cross-method exclusion", []any{page, err})
				if err != nil {
					t.Fatal(err)
				}
				if len(requestsOf(s.Fake.Requests()[offset:], fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic)) > 0 {
					break
				}
				if page.CaughtUp {
					t.Fatal("premise: no reply in the public backfill")
				}
				cursor = page.Cursor
			}
			expected := testkit.SecretsTokenKeyOther
			if code == "thread_not_found" || code == fakeslack.ErrRateLimited {
				expected = testkit.SecretsTokenKey
			}
			sawHistory, sawReplies := false, false
			for _, q := range s.Fake.Requests()[offset:] {
				if q.Channel != fakeslack.ChannelPublic {
					continue
				}
				if q.TokenName != expected {
					t.Errorf("%s used %s; want %s", q.Method, q.TokenName, expected)
				}
				sawHistory = sawHistory || q.Method == fakeslack.MethodConversationsHistory
				sawReplies = sawReplies || q.Method == fakeslack.MethodConversationsReplies
			}
			if !sawHistory || !sawReplies {
				t.Fatal("premise: Fetch must exercise history and replies")
			}
			// The same Reader still supplies another conversation's membership.
			_, err = s.Connector.Membership(t.Context(), fakeslack.ChannelPrivate)
			if code != fakeslack.ErrRateLimited && err != nil {
				t.Fatal("subject exclusion escaped its conversation")
			}
			if code != fakeslack.ErrRateLimited && s.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodConversationsMembers) < 2 {
				t.Fatal("other conversation did not reach healthy Reader")
			}
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("next start failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("next listing failed")
			}
			offset = len(s.Fake.Requests())
			got, err = s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			requireDirectoryNoSecrets(t, s, "next-cycle membership", []any{got, err})
			if code == fakeslack.ErrRateLimited {
				if !got.IsZero() || ingest.ClassOf(err) != ingest.ClassRateLimited || len(s.Fake.Requests()) != offset {
					t.Fatal("new cycle forgot live member holds")
				}
			} else {
				if err != nil || !got.Complete {
					t.Fatal("new cycle retained subject exclusion")
				}
				for _, q := range s.Fake.Requests()[offset:] {
					if q.TokenName != testkit.SecretsTokenKey {
						t.Fatal("reset did not restore ranked Reader")
					}
				}
			}
		})
	}
}

func TestPosters_LookupHoldsChoosePeerOrEarliest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, param, id, first, second, name string }{
		{fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDisplay, testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, fakeslack.DisplayUserDisplayName},
		{fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, testkit.SecretsTokenKeyOther, testkit.SecretsTokenKey, fakeslack.BotNoUserName},
	} {
		for _, all := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/all_held=%v", tc.method, all), func(t *testing.T) {
				t.Parallel()
				s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake()})
				if err := s.Connector.StartCycle(t.Context()); err != nil {
					t.Fatal("start failed")
				}
				for i, key := range []string{tc.first, tc.second} {
					if i == 1 && !all {
						break
					}
					retry := "300"
					if i == 1 {
						retry = "120"
					}
					s.Fake.TokenFaultNext(t, key, tc.method, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
					if err := s.Connector.ReaderClient(key).Call(t.Context(), tc.method, url.Values{tc.param: {tc.id}}, nil); ingest.ClassOf(err) != ingest.ClassRateLimited {
						t.Fatal("lookup hold not primed")
					}
				}
				at := s.Clock.Now()
				offset := len(s.Fake.Requests())
				got, err := s.Connector.Posters(t.Context(), ingest.PosterRequest{IDs: []string{tc.id}})
				requireDirectoryNoSecrets(t, s, "held lookup", []any{got, err})
				if err != nil || len(got) != 1 || got[0].ID != tc.id || got[0].Name != tc.name {
					t.Fatalf("Posters = %+v, %v; want %s", got, err, tc.name)
				}
				wantAt := at
				if all {
					wantAt = at.Add(120 * time.Second)
				}
				reqs := s.Fake.Requests()[offset:]
				if len(reqs) != 1 || reqs[0].TokenName != tc.second || !reqs[0].At.Equal(wantAt) {
					t.Fatal("lookup did not use the earliest eligible peer exactly once")
				}
			})
		}
	}
}

func TestPosters_NoAnswerTriesNoPeerAndDoesNotCache(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, param, id, key string }{
		{fakeslack.MethodUsersInfo, fakeslack.ParamUser, fakeslack.UserDisplay, testkit.SecretsTokenKey},
		{fakeslack.MethodBotsInfo, fakeslack.ParamBot, fakeslack.BotNoUser, testkit.SecretsTokenKeyOther},
	} {
		for _, fault := range []string{"network", "5xx", "cancelled"} {
			t.Run(tc.method+"/"+fault, func(t *testing.T) {
				t.Parallel()
				network := &faultTransport{fail: true}
				ht := &hookTransport{}
				attempts := []string{}
				s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake(), Client: func(c *slackconn.ClientConfig) {
					c.Transport = network
					ht.install(c)
					key, prior := c.TokenKey, c.OnRequest
					c.OnRequest = func(method string, at time.Time) {
						if prior != nil {
							prior(method, at)
						}
						if method == tc.method {
							attempts = append(attempts, key)
						}
					}
				}})
				if err := s.Connector.StartCycle(t.Context()); err != nil {
					t.Fatal("start failed")
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if fault == "network" {
					network.method = tc.method
				}
				ht.set(func(method string, _ url.Values) *http.Response {
					if method != tc.method {
						return nil
					}
					if fault == "cancelled" {
						cancel()
					}
					if fault != "network" {
						return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal)
					}
					return nil
				})
				request := ingest.PosterRequest{IDs: []string{tc.id}}
				got, err := s.Connector.Posters(ctx, request)
				requireDirectoryNoSecrets(t, s, "no-answer lookup", []any{got, err})
				if len(got) != 0 || ingest.ClassOf(err) != ingest.ClassSourceUnavailable || !slices.Equal(attempts, []string{tc.key}) {
					t.Fatalf("Posters = %+v, %v; attempts %v; want no reports and one no-answer failure", got, err, attempts)
				}
				if fault == "cancelled" && !errors.Is(err, context.Canceled) {
					t.Fatal("cancellation cause lost")
				}
				network.method = ""
				ht.set(nil)
				got, err = s.Connector.Posters(t.Context(), request)
				requireDirectoryNoSecrets(t, s, "same-cycle lookup recovery", []any{got, err})
				if err != nil || len(got) != 1 || got[0].ID != tc.id || !slices.Equal(attempts, []string{tc.key, tc.key}) {
					t.Fatalf("retry = %+v, %v; attempts %v; want same Reader and a fresh successful answer", got, err, attempts)
				}
			})
		}
	}
}
