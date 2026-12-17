package slackconn_test

// Scope: mention rendering and lookups at ingest end to end, in-process through the testkit
// Slack harness, core and the store, against the fake's mention
// scenario:
//
//   - each mention form is stored as `@<current name>` and is found by
//     that name; a failed lookup leaves the raw ID; every mentioned
//     poster ID is recorded, and the mentions filter key selects the
//     item by it;
//   - a known user is not looked up again while the backfill renders;
//     a user first seen in a mention is looked up before its message is
//     stored;
//   - renaming a mentioned poster is no edit: the stored text, the raw
//     text hash and the edit-propagation queue are unchanged across the
//     full refresh that picks the rename up and later cycles, with no
//     new lookup;
//   - a lookup that says nothing about the user (a 5xx, an auth error)
//     fails the page: nothing is stored with a raw ID or a guessed
//     author, and a later cycle (after an auth error, the one that
//     retries authentication) stores it right; a lookup-method hold
//     fails Fetch immediately, while required authentication recovery waits.
//
// Also here: direct RenderMessage behavior on the same harness. Parsing
// alone is in mentions_render_test.go. Not here:
// posters, attribution and membership (posters_test.go); core's
// render-on-new-or-changed seam and the re-render on a raw-text change
// (internal/core; the Slack edit path is a later rescan).

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// mentions is the mentioned poster IDs recorded on an item.
func mentions(t *testing.T, it coretype.Item) []string {
	t.Helper()
	var out []string
	list, _ := meta(t, it)[coretype.MetaMentions].([]any)
	for _, v := range list {
		s, _ := v.(string)
		out = append(out, s)
	}
	return out
}

// mentioning returns the external IDs of the instance's items that the
// mentions filter key selects for posterID, among the public channel's
// messages.
func mentioning(t *testing.T, h *testkit.Handle, posterID string) []string {
	t.Helper()
	s := h.Slack
	f, err := core.NewFilter(core.FilterSpec{Source: s.InstanceName,
		Pairs: []core.KV{{Key: coretype.MetaMentions, Value: posterID, ValueSet: true}}})
	if err != nil {
		t.Fatalf("filter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f, K: 1000,
		Text: fakeslack.TokenPublic, Mode: coretype.RetrievalModeLexical}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	byID := map[int64]string{}
	for ext, it := range s.Items(t) {
		byID[it.ID] = ext
	}
	var out []string
	for _, env := range envs {
		for _, c := range env.Constituents {
			out = append(out, byID[c.ItemID])
		}
	}
	return out
}

// connectorItem reads an item's stored text and raw-text hash.
func connectorItem(t *testing.T, h *testkit.Handle, channel string, key fakeslack.MessageKey) store.ConnectorItem {
	t.Helper()
	ci, err := h.Store.LookupConnectorItem(context.Background(), h.Slack.InstanceName, extID(channel, h.Slack.Fake.MustTS(t, key)))
	if err != nil {
		t.Fatalf("LookupConnectorItem(%s): %v", key, err)
	}
	return ci
}

func TestMentions_RenderedResolvedAndRecorded(t *testing.T) {
	t.Parallel()
	ht := &hookTransport{}
	h := loadHandle(t, testkit.SlackOptions{Client: ht.install})
	s := h.Slack

	// Record, at the moment users.info is asked about the user first
	// seen in a mention, whether its message is stored yet.
	resolved := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgMentionResolved))
	var asked, storedFirst int
	ht.set(func(method string, form url.Values) *http.Response {
		if method == slackconn.MethodUsersInfo && form.Get(fakeslack.ParamUser) == fakeslack.UserMentionResolved {
			asked++
			if _, err := h.Store.LookupConnectorItem(context.Background(), s.InstanceName, resolved); !errors.Is(err, store.ErrNotFound) {
				storedFirst++
			}
		}
		return nil
	})
	_, reqs := cycleRequests(t, s)
	ht.set(nil)

	cases := []struct {
		key       fakeslack.MessageKey
		mentioned string
		form      string // the mention as written
		name      string // "" means the raw form stays
	}{
		{fakeslack.MsgMentionKnown, fakeslack.UserDisplay, fakeslack.Mention(fakeslack.UserDisplay), fakeslack.DisplayUserDisplayName},
		{fakeslack.MsgMentionKnownLabel, fakeslack.UserUsernameOnly,
			fakeslack.MentionWithLabel(fakeslack.UserUsernameOnly, fakeslack.MentionLabel), fakeslack.UsernameOnlyUsername},
		{fakeslack.MsgMentionResolved, fakeslack.UserMentionResolved, fakeslack.Mention(fakeslack.UserMentionResolved), fakeslack.MentionResolvedDisplayName},
		{fakeslack.MsgMentionFailing, fakeslack.UserMentionFailing, fakeslack.Mention(fakeslack.UserMentionFailing), ""},
	}
	for _, tc := range cases {
		t.Run(string(tc.key), func(t *testing.T) {
			it := item(t, s, fakeslack.ChannelPublic, tc.key)
			raw := s.Fake.Text(t, tc.key)
			want := raw
			if tc.name != "" {
				want = strings.Replace(raw, tc.form, "@"+tc.name, 1)
			}
			if it.Text != want || !strings.Contains(raw, tc.form) {
				t.Errorf("stored text %q; want %q (raw %q)", it.Text, want, raw)
			}
			if strings.Contains(it.Text, fakeslack.MentionLabel) {
				t.Errorf("stored text %q carries the mention's label", it.Text)
			}
			if got := mentions(t, it); !slices.Equal(got, []string{pid(t, tc.mentioned)}) {
				t.Errorf("mentions %v; want [%s]", got, pid(t, tc.mentioned))
			}
			if got := mentioning(t, h, pid(t, tc.mentioned)); !slices.Equal(got, []string{it.ExternalID}) {
				t.Errorf("mentions filter for %s selects %v; want [%s]", pid(t, tc.mentioned), got, it.ExternalID)
			}
			if tc.name != "" {
				if got := lexicalIDs(t, s, tc.name); len(got) == 0 || got[0] != it.ExternalID {
					t.Errorf("lexical %q = %v; want %s first", tc.name, got, it.ExternalID)
				}
			}
		})
	}

	// A user the directory already knows (from the full refresh before
	// the backfill) is not looked up again while the backfill renders.
	first := slices.IndexFunc(reqs, func(q fakeslack.Request) bool { return q.Method == fakeslack.MethodConversationsHistory })
	if first < 0 {
		t.Fatalf("premise: no history request in the cycle")
	}
	for _, q := range reqs[first:] {
		if q.Method == fakeslack.MethodUsersInfo && (q.User == fakeslack.UserDisplay || q.User == fakeslack.UserUsernameOnly) {
			t.Errorf("users.info asked about known user %s during the backfill", q.User)
		}
	}
	// The user first seen in a mention is looked up once, before its
	// message is stored.
	if asked != 1 || storedFirst != 0 {
		t.Errorf("users.info for %s: asked %d times, %d of them after its message was stored; want once, before",
			fakeslack.UserMentionResolved, asked, storedFirst)
	}
}

func TestMentions_RenameOfAMentionedPosterIsNoEdit(t *testing.T) {
	t.Parallel()
	h := loadHandle(t, testkit.SlackOptions{Cycles: 1})
	s := h.Slack
	before := connectorItem(t, h, fakeslack.ChannelPublic, fakeslack.MsgMentionKnown)
	pending := func() store.PendingCounts {
		c, err := h.Store.CountPending(context.Background(), coretype.PendingEditPropagate)
		if err != nil {
			t.Fatalf("CountPending: %v", err)
		}
		return c
	}
	queued := pending()
	if want := "@" + fakeslack.DisplayUserDisplayName; !strings.Contains(before.Text, want) || before.RawTextHash != core.RawTextHash(s.Fake.Text(t, fakeslack.MsgMentionKnown)) {
		t.Fatalf("premise: stored text %q with %s, hash of the raw text %v", before.Text, want,
			before.RawTextHash == core.RawTextHash(s.Fake.Text(t, fakeslack.MsgMentionKnown)))
	}

	// The full refresh after the period picks the rename up.
	s.Fake.RenameUser(t, fakeslack.UserDisplay, fakeslack.RenamedDisplayName)
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	s.Cycle(t)
	if p, _ := poster(t, s, fakeslack.UserDisplay); p.CurrentName != fakeslack.RenamedDisplayName {
		t.Fatalf("premise: current name %q after the full refresh, want %q", p.CurrentName, fakeslack.RenamedDisplayName)
	}
	_, reqs := cycleRequests(t, s)

	after := connectorItem(t, h, fakeslack.ChannelPublic, fakeslack.MsgMentionKnown)
	if after.Text != before.Text || after.RawTextHash != before.RawTextHash {
		t.Errorf("after the rename: text %q hash %q; want unchanged %q, %q", after.Text, after.RawTextHash, before.Text, before.RawTextHash)
	}
	if got := pending(); got != queued {
		t.Errorf("edit-propagate work %+v after the rename; want unchanged %+v", got, queued)
	}
	for i, rep := range s.Reports[1:] {
		if n := rep.Messages[core.MessageEdited]; n != 0 {
			t.Errorf("cycle %d after the rename: %d edits; want none", i+2, n)
		}
	}
	if users, _ := lookups(reqs); len(users) != 0 {
		t.Errorf("users.info %v in a later cycle; a rename re-renders nothing and looks nothing up", users)
	}
}

func TestMentions_LookupThatSaysNothingFailsThePage(t *testing.T) {
	t.Parallel()
	const (
		postedByNewUser   fakeslack.MessageKey = "public-posted-by-new-user"
		postedMentionsNew fakeslack.MessageKey = "public-posted-mentions-new"
	)
	// The posted messages name UserDMPartner, a user in no Reader-visible
	// channel and so unknown to the directory until one of them is
	// ingested.
	byNewUser := func(t *testing.T, s *testkit.SlackHarness) fakeslack.MessageKey {
		s.Fake.Post(t, fakeslack.Message{Key: postedByNewUser, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDMPartner,
			Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(postedByNewUser)})
		return postedByNewUser
	}
	mentionsNew := func(t *testing.T, s *testkit.SlackHarness) fakeslack.MessageKey {
		s.Fake.Post(t, fakeslack.Message{Key: postedMentionsNew, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
			Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(postedMentionsNew) + " " + fakeslack.Mention(fakeslack.UserDMPartner)})
		return postedMentionsNew
	}
	serverError := func(t *testing.T, s *testkit.SlackHarness, _ *hookTransport) {
		s.Fake.FailNext(t, fakeslack.MethodUsersInfo, 1, http.StatusBadGateway)
	}
	authError := func(t *testing.T, s *testkit.SlackHarness, ht *hookTransport) {
		fired := false // the cycle's requests are sent one at a time
		ht.set(func(method string, _ url.Values) *http.Response {
			if method == slackconn.MethodUsersInfo && !fired {
				fired = true
				return slackAnswer(http.StatusOK, fakeslack.ErrInvalidAuth)
			}
			return nil
		})
	}
	rateLimited := func(t *testing.T, s *testkit.SlackHarness, _ *hookTransport) {
		s.Fake.RateLimitNext(t, fakeslack.MethodUsersInfo, 1, 1)
	}
	cases := []struct {
		name  string
		post  func(*testing.T, *testkit.SlackHarness) fakeslack.MessageKey
		arm   func(*testing.T, *testkit.SlackHarness, *hookTransport)
		class ingest.ErrorClass
	}{
		{"author lookup, server error", byNewUser, serverError, ingest.ClassSourceUnavailable},
		{"author lookup, auth error", byNewUser, authError, ingest.ClassAuth},
		{"author lookup, rate limited", byNewUser, rateLimited, ingest.ClassRateLimited},
		{"mention lookup, server error", mentionsNew, serverError, ingest.ClassSourceUnavailable},
		{"mention lookup, auth error", mentionsNew, authError, ingest.ClassAuth},
		{"mention lookup, rate limited", mentionsNew, rateLimited, ingest.ClassRateLimited},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ht := &hookTransport{}
			// Three cycles reach the steady state: the next cycle's only
			// lookup is the one the posted message needs.
			s := loadSlack(t, testkit.SlackOptions{Client: ht.install, Cycles: 3})
			s.Clock.Advance(time.Minute)
			key := tc.post(t, s)
			ext := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, key))
			tc.arm(t, s, ht)
			rep := s.Cycle(t)
			ht.set(nil)
			testkit.RequireSlackNoSecrets(t, s, "failed lookup cycle", rep)

			if tc.class != "" {
				got := errClass(rep.ConversationErrors[fakeslack.ChannelPublic])
				if got == "" {
					got = errClass(rep.InstanceError)
				}
				if got != tc.class {
					t.Errorf("cycle error class %q (conversation %v, instance %v); want %q",
						got, rep.ConversationErrors[fakeslack.ChannelPublic], rep.InstanceError, tc.class)
				}
				if _, stored := s.Items(t)[ext]; stored {
					t.Errorf("%s stored while its lookup failed", key)
				}
				if _, ok := poster(t, s, fakeslack.UserDMPartner); ok {
					t.Errorf("poster %s created while its lookup failed", pid(t, fakeslack.UserDMPartner))
				}
				for id, it := range s.Items(t) {
					if strings.Contains(it.Text, fakeslack.Mention(fakeslack.UserDMPartner)) {
						t.Errorf("item %s stored with the raw mention", id)
					}
				}
				// Nothing armed: the page is fetched again. Refused
				// credentials stop polling until authentication is
				// retried, once the retry interval has passed.
				if tc.class == ingest.ClassAuth {
					s.Clock.Advance(ingest.AuthRetryInterval)
				}
				if tc.class == ingest.ClassRateLimited {
					s.Clock.Advance(time.Minute)
				}
				s.Cycle(t)
			}

			it := item(t, s, fakeslack.ChannelPublic, key)
			if key == postedByNewUser {
				if it.Author != pid(t, fakeslack.UserDMPartner) || authorName(t, it) != fakeslack.DMPartnerDisplayName {
					t.Errorf("author %q, name %q; want %q, %q", it.Author, authorName(t, it), pid(t, fakeslack.UserDMPartner), fakeslack.DMPartnerDisplayName)
				}
			} else {
				want := strings.Replace(s.Fake.Text(t, key), fakeslack.Mention(fakeslack.UserDMPartner), "@"+fakeslack.DMPartnerDisplayName, 1)
				if it.Text != want || !slices.Contains(mentions(t, it), pid(t, fakeslack.UserDMPartner)) {
					t.Errorf("text %q, mentions %v; want %q mentioning %s", it.Text, mentions(t, it), want, pid(t, fakeslack.UserDMPartner))
				}
			}
		})
	}
}

func TestMentions_BotLookupThatSaysNothingFailsThePage(t *testing.T) {
	t.Parallel()
	ht := &hookTransport{}
	s := loadSlack(t, testkit.SlackOptions{Client: ht.install})
	// bots.info fails for the bot whose user its message belongs to:
	// the message is not stored under the bot ID instead.
	ht.set(func(method string, form url.Values) *http.Response {
		if method == slackconn.MethodBotsInfo && form.Get(fakeslack.ParamBot) == fakeslack.BotWithUser {
			return slackAnswer(http.StatusServiceUnavailable, fakeslack.ErrInternal)
		}
		return nil
	})
	rep := s.Cycle(t)
	ht.set(nil)

	ext := extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, fakeslack.MsgBotWithUser))
	if c := errClass(rep.ConversationErrors[fakeslack.ChannelPublic]); c != ingest.ClassSourceUnavailable {
		t.Errorf("public channel cycle error class %q; want %q", c, ingest.ClassSourceUnavailable)
	}
	if _, stored := s.Items(t)[ext]; stored {
		t.Errorf("%s stored while bots.info failed", fakeslack.MsgBotWithUser)
	}
	if _, ok := poster(t, s, fakeslack.BotWithUser); ok {
		t.Errorf("poster %s created while bots.info failed", pid(t, fakeslack.BotWithUser))
	}

	s.Cycle(t)
	if it := item(t, s, fakeslack.ChannelPublic, fakeslack.MsgBotWithUser); it.Author != pid(t, fakeslack.UserBot) {
		t.Errorf("author %q after recovery; want %q", it.Author, pid(t, fakeslack.UserBot))
	}
}

func TestRenderMessage_Table(t *testing.T) {
	t.Parallel()
	at := func(name string) string { return "@" + name }
	channelLink := "<#" + fakeslack.ChannelPublic + "|" + fakeslack.ChannelPublicName + ">"
	cases := []struct {
		name string
		text string
		// want is the rendered text; "" means no user mention, so core
		// stores the raw text.
		want string
		// ids are the mentioned user IDs, in order of first mention.
		ids []string
	}{
		{"plain mention",
			"hi " + fakeslack.Mention(fakeslack.UserDisplay) + " there",
			"hi " + at(fakeslack.DisplayUserDisplayName) + " there",
			[]string{fakeslack.UserDisplay}},
		{"labelled mention takes the current name, never the label",
			fakeslack.MentionWithLabel(fakeslack.UserUsernameOnly, fakeslack.MentionLabel),
			at(fakeslack.UsernameOnlyUsername),
			[]string{fakeslack.UserUsernameOnly}},
		{"several mentions, one repeated with a label",
			fakeslack.Mention(fakeslack.UserDisplay) + " and " + fakeslack.Mention(fakeslack.UserRealOnly) + ", " +
				fakeslack.MentionWithLabel(fakeslack.UserDisplay, fakeslack.MentionLabel),
			at(fakeslack.DisplayUserDisplayName) + " and " + at(fakeslack.RealOnlyRealName) + ", " + at(fakeslack.DisplayUserDisplayName),
			[]string{fakeslack.UserDisplay, fakeslack.UserRealOnly}},
		{"failed lookup stays raw, label included",
			fakeslack.MentionWithLabel(fakeslack.UserMentionFailing, fakeslack.MentionLabel) + " " + fakeslack.Mention(fakeslack.UserDisplay),
			fakeslack.MentionWithLabel(fakeslack.UserMentionFailing, fakeslack.MentionLabel) + " " + at(fakeslack.DisplayUserDisplayName),
			[]string{fakeslack.UserMentionFailing, fakeslack.UserDisplay}},
		{"unknown user stays raw",
			fakeslack.Mention(fakeslack.UserUnknown),
			fakeslack.Mention(fakeslack.UserUnknown),
			[]string{fakeslack.UserUnknown}},
		{"user with no name stays raw",
			fakeslack.Mention(fakeslack.UserNoName),
			fakeslack.Mention(fakeslack.UserNoName),
			[]string{fakeslack.UserNoName}},
		{"channel link and special mentions left as they are",
			channelLink + " <!here> <!channel> " + fakeslack.Mention(fakeslack.UserRealOnly),
			channelLink + " <!here> <!channel> " + at(fakeslack.RealOnlyRealName),
			[]string{fakeslack.UserRealOnly}},
		{"no user mention: a bot ID, a channel link, a special mention",
			"<@" + fakeslack.BotNoUser + "> " + channelLink + " <!here>",
			"",
			nil},
		{"no mention at all", fakeslack.TokenPublic, "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatalf("StartCycle: %v", err)
			}
			got, err := s.Connector.RenderMessage(t.Context(), ingest.Message{Text: tc.text})
			testkit.RequireSlackNoSecrets(t, s, "rendered text and error", []any{got, err})
			if err != nil || got != tc.want {
				t.Errorf("RenderMessage(%q) = %q, %v; want %q", tc.text, got, err, tc.want)
			}
			// Every mentioned user is looked up exactly once.
			users, _ := lookups(s.Fake.Requests())
			if !maps.Equal(users, once(tc.ids...)) {
				t.Errorf("users.info counts %v; want %v", users, once(tc.ids...))
			}
			if n := s.Fake.Count(fakeslack.MethodBotsInfo); n != 0 {
				t.Errorf("bots.info asked %d times; a bot mention is never looked up", n)
			}
		})
	}
}

func TestRenderMessage_FailedLookupResolvesInALaterCycle(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatalf("StartCycle: %v", err)
	}
	text := fakeslack.TokenPublic + " " + fakeslack.Mention(fakeslack.UserMentionFailing)
	rendered := fakeslack.TokenPublic + " @" + fakeslack.MentionFailingDisplayName

	got, err := s.Connector.RenderMessage(t.Context(), ingest.Message{Text: text})
	testkit.RequireSlackNoSecrets(t, s, "render while lookup fails", []any{got, err})
	if err != nil || got != text {
		t.Fatalf("while the lookup fails: %q, %v; want the raw text", got, err)
	}
	// Within the cycle the failed lookup is not repeated, even once the
	// source would answer.
	s.Fake.ClearUserLookupError(t, fakeslack.UserMentionFailing)
	got, err = s.Connector.RenderMessage(t.Context(), ingest.Message{Text: text})
	testkit.RequireSlackNoSecrets(t, s, "render with cached failed lookup", []any{got, err})
	if err != nil || got != text {
		t.Errorf("same cycle, after the source recovered: %q, %v; want the raw text, no retry", got, err)
	}
	users, _ := lookups(s.Fake.Requests())
	if n := users[fakeslack.UserMentionFailing]; n != 1 {
		t.Errorf("users.info asked %d times within one cycle; want once", n)
	}
	// A later cycle (a source edit re-renders there) resolves the name.
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatalf("StartCycle: %v", err)
	}
	got, err = s.Connector.RenderMessage(t.Context(), ingest.Message{Text: text})
	testkit.RequireSlackNoSecrets(t, s, "render in later cycle", []any{got, err})
	if err != nil || got != rendered {
		t.Errorf("later cycle: %q, %v; want %q", got, err, rendered)
	}
}

func TestRenderMessage_LookupErrorsAboutNothingFailTheRender(t *testing.T) {
	t.Parallel()
	text := fakeslack.Mention(fakeslack.UserMentionResolved)
	rendered := "@" + fakeslack.MentionResolvedDisplayName
	cases := []struct {
		name  string
		arm   func(t *testing.T, s *testkit.SlackHarness) context.Context
		class ingest.ErrorClass // "" means only that an error is returned
		// recovers: the next render, with nothing armed, resolves the
		// name (the failure was not remembered as a failed lookup).
		recovers bool
	}{
		{"server error", func(t *testing.T, s *testkit.SlackHarness) context.Context {
			s.Fake.FailNext(t, fakeslack.MethodUsersInfo, 1, 503)
			return context.Background()
		}, ingest.ClassSourceUnavailable, true},
		{"network error", func(t *testing.T, s *testkit.SlackHarness) context.Context {
			return t.Context()
		}, ingest.ClassSourceUnavailable, true},
		{"token revoked", func(t *testing.T, s *testkit.SlackHarness) context.Context {
			s.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
			return context.Background()
		}, ingest.ClassAuth, false},
		{"cancelled", func(t *testing.T, s *testkit.SlackHarness) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx
		}, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			network := &faultTransport{fail: true}
			s := loadSlack(t, testkit.SlackOptions{Client: func(c *slackconn.ClientConfig) { c.Transport = network }})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatalf("StartCycle: %v", err)
			}
			if tc.name == "network error" {
				network.method = fakeslack.MethodUsersInfo
			}
			got, err := s.Connector.RenderMessage(tc.arm(t, s), ingest.Message{Text: text})
			network.method = ""
			testkit.RequireSlackNoSecrets(t, s, "render failure", []any{got, err})
			if err == nil || got != "" || (tc.class != "" && ingest.ClassOf(err) != tc.class) {
				t.Fatalf("RenderMessage = %q, %v (class %q); want no text and an error of class %q", got, err, ingest.ClassOf(err), tc.class)
			}
			if !tc.recovers {
				return
			}
			got, err = s.Connector.RenderMessage(t.Context(), ingest.Message{Text: text})
			testkit.RequireSlackNoSecrets(t, s, "render after lookup recovery", []any{got, err})
			if err != nil || got != rendered {
				t.Errorf("next render = %q, %v; want %q", got, err, rendered)
			}
		})
	}
}

// A lookup in Fetch must recover an authentication-held peer when its last
// usable Reader fails, even though ordinary Fetch lookup holds never wait.
func TestMentions_FetchLookupRecoversAuthenticationHeldPeer(t *testing.T) {
	t.Parallel()
	for _, peerFails := range []bool{false, true} {
		name := "recovers"
		if peerFails {
			name = "unrecoverable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sc := fakeslack.WithChannelReaders(fakeslack.DefaultScenario())
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: 1}, NoRescan: true})
			retry := "3600"
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKeyOther, fakeslack.MethodAuthTest, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("start failed")
			}
			until := s.Connector.ReaderClient(testkit.SecretsTokenKeyOther).HoldUntil(fakeslack.MethodAuthTest)
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("listing failed")
			}
			const key fakeslack.MessageKey = "lookup-auth-recovery"
			s.Fake.Post(t, fakeslack.Message{Key: key, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDMPartner, Text: fakeslack.TokenPublic})
			if !s.Clock.Now().Before(until) {
				t.Fatal("premise: authentication hold already ended")
			}
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, fakeslack.MethodUsersInfo, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth})
			if peerFails {
				s.Fake.TokenFaultNext(t, testkit.SecretsTokenKeyOther, fakeslack.MethodUsersInfo, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrMissingScope})
			}
			offset := len(s.Fake.Requests())
			got, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, "")
			testkit.RequireSlackNoSecrets(t, s, "auth recovery Fetch", []any{got, err})
			reqs := s.Fake.Requests()[offset:]
			var lookups, auth, history []fakeslack.Request
			for _, q := range reqs {
				switch q.Method {
				case fakeslack.MethodUsersInfo:
					lookups = append(lookups, q)
				case fakeslack.MethodAuthTest:
					auth = append(auth, q)
				case fakeslack.MethodConversationsHistory:
					history = append(history, q)
				}
			}
			if len(lookups) != 2 || lookups[0].User != fakeslack.UserDMPartner || lookups[1].User != fakeslack.UserDMPartner || lookups[0].TokenName != testkit.SecretsTokenKey || lookups[1].TokenName != testkit.SecretsTokenKeyOther {
				t.Fatal("lookup did not resume the same ID once on the peer")
			}
			if len(auth) != 1 || auth[0].TokenName != testkit.SecretsTokenKeyOther || !auth[0].At.Equal(until) || lookups[1].At.Before(until) {
				t.Fatal("peer was not authenticated at the earliest hold expiry")
			}
			if len(history) != 1 || history[0].TokenName != testkit.SecretsTokenKey {
				t.Fatal("lookup recovery changed or repeated the conversation request")
			}
			if peerFails {
				var failure *ingest.Error
				want := fmt.Sprintf("Slack refused the token in secrets-file key %q (%s: %s)", testkit.SecretsTokenKey, fakeslack.MethodUsersInfo, fakeslack.ErrInvalidAuth)
				if !errors.As(err, &failure) || failure.Class != ingest.ClassAuth || failure.Detail != want || !reflect.DeepEqual(got, ingest.FetchResult{}) {
					t.Fatalf("Fetch = %+v, %v; want zero and first Reader's exact failure", got, err)
				}
				_, again := s.Connector.Posters(t.Context(), ingest.PosterRequest{IDs: []string{fakeslack.UserDMPartner}})
				testkit.RequireSlackNoSecrets(t, s, "latched recovery error", again)
				var repeated *ingest.Error
				if !errors.As(again, &repeated) || repeated.Class != failure.Class || repeated.Detail != failure.Detail {
					t.Fatal("unrecoverable instance failure changed class or detail")
				}
			} else if err != nil || len(got.Messages) != 1 || got.Messages[0].AuthorID != fakeslack.UserDMPartner || got.Messages[0].AuthorName != fakeslack.DMPartnerDisplayName || got.Cursor == "" {
				t.Fatalf("Fetch = %+v, %v; want the recovered author and progress", got, err)
			}
		})
	}
}

// Inject one newly encountered identity in an otherwise real fake response.
// Each row reaches a different mapping/render call site with both Readers held.
func TestMentions_FetchLookupHoldsPreserveProgress(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, path, lookup string
		mention            bool
	}{
		{"history author", "history", fakeslack.MethodUsersInfo, false},
		{"reply bot", "replies", fakeslack.MethodBotsInfo, false},
		{"band reply author", "band", fakeslack.MethodUsersInfo, false},
		{"rescan history author", "rescan history", fakeslack.MethodUsersInfo, false},
		{"rescan reply author", "rescan replies", fakeslack.MethodUsersInfo, false},
		{"rescan mention", "rescan history", fakeslack.MethodUsersInfo, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shim := &answerShim{}
			opts := testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Client: shim.client}
			var s *testkit.SlackHarness
			if tc.path == "band" {
				s = bandRescanned(t, opts)
			} else {
				s = rescanned(t, opts).Slack
			}
			const posted fakeslack.MessageKey = "lookup-held-new-message"
			key, parent := fakeslack.MsgRescanTop, fakeslack.MsgRescanThread
			method := fakeslack.MethodConversationsHistory
			if tc.path == "band" {
				parent = fakeslack.MsgThreadBetween
			}
			if tc.path == "replies" || tc.path == "band" || tc.path == "rescan replies" {
				method = fakeslack.MethodConversationsReplies
				key = fakeslack.MsgRescanThreadReply
			}
			if tc.path == "history" || tc.path == "replies" || tc.path == "band" {
				key = posted
				m := fakeslack.Message{Key: key, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay, Text: fakeslack.TokenPublic}
				if tc.path != "history" {
					m.Parent = parent
				}
				s.Clock.Advance(time.Second)
				s.Fake.Post(t, m)
			}
			target := s.Fake.MustTS(t, key)
			retry := "3600"
			for _, reader := range s.Config.Slack.Readers {
				s.Fake.TokenFaultNext(t, reader, tc.lookup, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retry})
				if err := s.Connector.ReaderClient(reader).Call(t.Context(), tc.lookup, nil, nil); ingest.ClassOf(err) != ingest.ClassRateLimited {
					t.Fatal("lookup hold was not installed")
				}
			}
			readMarks := func() []ingest.ThreadMark {
				marks, err := s.Instance().ThreadMarks(t.Context(), fakeslack.ChannelPublic, s.Clock.Now().Add(-s.Config.Slack.ThreadHorizon), s.Clock.Now())
				if err != nil {
					t.Fatal("read thread marks")
				}
				return marks
			}
			var before core.ConnectorIngestState
			var marksBefore []ingest.ThreadMark
			var at time.Time
			var injected bool
			shim.arm(func(m string, form url.Values, ans map[string]any) {
				if m != method || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPublic {
					return
				}
				isRescan := !tsTime(t, form.Get(fakeslack.ParamLatest)).After(s.Clock.Now())
				if method == fakeslack.MethodConversationsHistory {
					// A steady history continuation also has a past latest;
					// only rescan uses the narrower oldest bound.
					isRescan = tsTime(t, form.Get(fakeslack.ParamOldest)).After(s.Clock.Now().Add(-s.Config.Slack.ThreadRereadWindow))
				}
				if strings.HasPrefix(tc.path, "rescan") != isRescan {
					return
				}
				messages, _ := ans["messages"].([]any)
				for _, raw := range messages {
					msg, _ := raw.(map[string]any)
					if msg["ts"] != target {
						continue
					}
					if !injected {
						before, _ = s.IngestState(t, fakeslack.ChannelPublic)
						marksBefore, at, injected = readMarks(), s.Clock.Now(), true
					}
					if tc.mention {
						msg["text"] = fakeslack.TokenPublic + " " + fakeslack.Mention(fakeslack.UserDMPartner)
					} else if tc.lookup == fakeslack.MethodBotsInfo {
						delete(msg, "user")
						msg["bot_id"] = fakeslack.BotUnknown
					} else {
						msg["user"] = fakeslack.UserDMPartner
					}
				}
			})
			lookupCount := s.Fake.Count(tc.lookup)
			for deadline := s.Clock.Now().Add(rescanBound(s)); !injected; {
				if s.Clock.Now().After(deadline) {
					t.Fatal("target lookup path did not run within the rescan bound")
				}
				rep, _ := nextCycle(t, s)
				testkit.RequireSlackNoSecrets(t, s, "held lookup cycle", rep)
				if !injected {
					continue
				}
				if rep.InstanceError != nil || ingest.ClassOf(rep.ConversationErrors[fakeslack.ChannelPublic]) != ingest.ClassRateLimited {
					t.Fatalf("held lookup = %v, instance %v; want rate_limited", rep.ConversationErrors, rep.InstanceError)
				}
			}
			if !s.Clock.Now().Equal(at) || s.Fake.Count(tc.lookup) != lookupCount {
				t.Fatal("Fetch waited for a lookup hold or sent a held request")
			}
			after, ok := s.IngestState(t, fakeslack.ChannelPublic)
			if !ok || after.Cursor != before.Cursor || after.FetchedCount != before.FetchedCount || !slices.Equal(readMarks(), marksBefore) {
				t.Fatal("held lookup advanced the failed step's cursor, fetched count or thread marks")
			}
			// Once the test advances through the holds, the same step recovers.
			s.Clock.Advance(time.Hour)
			rep := s.Cycle(t)
			testkit.RequireSlackNoSecrets(t, s, "lookup recovery cycle", rep)
			shim.arm(nil)
			if rep.InstanceError != nil || rep.ConversationErrors[fakeslack.ChannelPublic] != nil || s.Fake.Count(tc.lookup) == lookupCount {
				t.Fatal("lookup did not resume after the explicit hold expiry")
			}
		})
	}
}
