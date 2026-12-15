package slackconn

// Scope: the render step itself (mentions), in-package against
// the fake Slack Web API: Connector.RenderMessage turns `<@U…>` and
// `<@U…|label>` into `@<current name>`, several per message, leaves an
// unresolved mention raw and every other `<…>` form as it is, returns
// "" for text with no user mention, and mentionIDs gives the mentioned
// user IDs whether or not they render. A failed lookup is not repeated
// within the cycle, and in a later cycle rendering the same message
// again resolves it (the connector side of re-rendering on a source
// edit); a lookup error that says nothing about the user fails the
// render instead of leaving the raw ID.
//
// This file is in-package (mentionIDs is unexported), so it cannot
// import testkit: it starts the stdlib-only fake directly with a token
// generated at run time here, and a clock that advances on required sleeps.
//
// Not here: rendering end to end through core and the store, the
// rename-is-no-edit rule and lookups that fail a page
// (mentions_test.go); core's render-on-new-or-changed seam
// (internal/core).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// stillClock holds time between sleeps, advancing through client startup
// and pacing without wall-clock waits. The fake and client share its state.
type stillClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stillClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stillClock) Sleep(ctx context.Context, d time.Duration) {
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
}

// renderRig is a connector authenticated against a fresh fake.
type renderRig struct {
	fake *fakeslack.Server
	conn *Connector
}

// newRenderRig starts a fake with a user token generated at run time
// and returns a connector that has authenticated against it.
func newRenderRig(t *testing.T) renderRig {
	t.Helper()
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("generate token: %v", err)
	}
	token := UserTokenPrefix + hex.EncodeToString(raw)
	clock := &stillClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	fake := fakeslack.Start(t, fakeslack.Options{Token: token, Now: clock.Now})
	conn, err := New(Config{
		ThreadHorizon:      fakeslack.Horizon,
		ThreadRereadWindow: fakeslack.ShortRereadWindow,
		Client: ClientConfig{
			BaseURL:  fake.URL(),
			TokenKey: "slack_render_test",
			Token:    func() (string, bool, error) { return token, true, nil },
			Clock:    clock,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := renderRig{fake: fake, conn: conn}
	r.startCycle(t)
	return r
}

// startCycle starts a connector cycle (authenticating the first time).
func (r renderRig) startCycle(t *testing.T) {
	t.Helper()
	if err := r.conn.StartCycle(context.Background()); err != nil {
		t.Fatalf("StartCycle: %v", err)
	}
}

// render renders text as a message's raw text.
func (r renderRig) render(t *testing.T, text string) (string, error) {
	t.Helper()
	return r.conn.RenderMessage(context.Background(), ingest.Message{Text: text})
}

// usersAsked counts users.info requests per user.
func (r renderRig) usersAsked() map[string]int {
	out := map[string]int{}
	for _, q := range r.fake.Requests() {
		if q.Method == fakeslack.MethodUsersInfo {
			out[q.User]++
		}
	}
	return out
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
			r := newRenderRig(t)
			got, err := r.render(t, tc.text)
			if err != nil || got != tc.want {
				t.Errorf("RenderMessage(%q) = %q, %v; want %q", tc.text, got, err, tc.want)
			}
			if ids := mentionIDs(tc.text); !slices.Equal(ids, tc.ids) {
				t.Errorf("mentionIDs(%q) = %v; want %v", tc.text, ids, tc.ids)
			}
			// Each mentioned user is looked up at most once, and nothing
			// else is.
			for id, n := range r.usersAsked() {
				if n != 1 || !slices.Contains(tc.ids, id) {
					t.Errorf("users.info asked about %s %d times; want once, and only for mentioned users %v", id, n, tc.ids)
				}
			}
			if n := r.fake.Count(fakeslack.MethodBotsInfo); n != 0 {
				t.Errorf("bots.info asked %d times; a bot mention is never looked up", n)
			}
		})
	}
}

func TestRenderMessage_FailedLookupResolvesInALaterCycle(t *testing.T) {
	t.Parallel()
	r := newRenderRig(t)
	text := fakeslack.TokenPublic + " " + fakeslack.Mention(fakeslack.UserMentionFailing)
	rendered := fakeslack.TokenPublic + " @" + fakeslack.MentionFailingDisplayName

	if got, err := r.render(t, text); err != nil || got != text {
		t.Fatalf("while the lookup fails: %q, %v; want the raw text", got, err)
	}
	// Within the cycle the failed lookup is not repeated, even once the
	// source would answer.
	r.fake.ClearUserLookupError(t, fakeslack.UserMentionFailing)
	if got, err := r.render(t, text); err != nil || got != text {
		t.Errorf("same cycle, after the source recovered: %q, %v; want the raw text, no retry", got, err)
	}
	if n := r.usersAsked()[fakeslack.UserMentionFailing]; n != 1 {
		t.Errorf("users.info asked %d times within one cycle; want once", n)
	}
	// A later cycle (a source edit re-renders there) resolves the name.
	r.startCycle(t)
	if got, err := r.render(t, text); err != nil || got != rendered {
		t.Errorf("later cycle: %q, %v; want %q", got, err, rendered)
	}
}

func TestRenderMessage_LookupErrorsAboutNothingFailTheRender(t *testing.T) {
	t.Parallel()
	text := fakeslack.Mention(fakeslack.UserMentionResolved)
	rendered := "@" + fakeslack.MentionResolvedDisplayName
	cases := []struct {
		name  string
		arm   func(t *testing.T, r renderRig) context.Context
		class ingest.ErrorClass // "" means only that an error is returned
		// recovers: the next render, with nothing armed, resolves the
		// name (the failure was not remembered as a failed lookup).
		recovers bool
	}{
		{"server error", func(t *testing.T, r renderRig) context.Context {
			r.fake.FailNext(t, fakeslack.MethodUsersInfo, 1, 503)
			return context.Background()
		}, ingest.ClassSourceUnavailable, true},
		{"token revoked", func(t *testing.T, r renderRig) context.Context {
			r.fake.RevokeToken(t)
			return context.Background()
		}, ingest.ClassAuth, false},
		{"cancelled", func(t *testing.T, r renderRig) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx
		}, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRenderRig(t)
			got, err := r.conn.RenderMessage(tc.arm(t, r), ingest.Message{Text: text})
			if err == nil || got != "" || (tc.class != "" && ingest.ClassOf(err) != tc.class) {
				t.Fatalf("RenderMessage = %q, %v (class %q); want no text and an error of class %q", got, err, ingest.ClassOf(err), tc.class)
			}
			if !tc.recovers {
				return
			}
			if got, err := r.render(t, text); err != nil || got != rendered {
				t.Errorf("next render = %q, %v; want %q", got, err, rendered)
			}
		})
	}
}
