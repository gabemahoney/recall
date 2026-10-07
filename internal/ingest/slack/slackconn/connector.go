package slackconn

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// Fixed details of the conversation_unavailable report (EndCycle).
const (
	// DetailAllowlistedDM: an allowlisted ID is a 1:1 DM or a group DM,
	// which the channel allowlist never reads (SR-5.3).
	DetailAllowlistedDM = "an allowlisted conversation is a DM or group DM and is never read"
	// DetailAllowlistedUnavailable: Slack reports an allowlisted
	// conversation as unavailable (not found, or not accessible to the
	// token owner).
	DetailAllowlistedUnavailable = "an allowlisted conversation is unavailable"
	// detailNotRead is the placeholder failure of the reads later Tasks
	// implement.
	detailNotRead = "not read yet"
)

// Config configures New.
type Config struct {
	// Channels is the channel allowlist, as validated by
	// internal/config (each ID valid under ident.ValidateComposableNative,
	// no repeats). Empty means no conversation is read.
	Channels []string

	// ThreadHorizon and ThreadRereadWindow are thread_horizon and D,
	// with defaults applied (D at most the horizon).
	ThreadHorizon      time.Duration
	ThreadRereadWindow time.Duration

	// Client configures the Web API client every call goes through.
	Client ClientConfig
}

// Connector is the Slack connector for one instance (see the package
// comment). Construct with New. The cycle runner calls it from one
// goroutine at a time; its accessors are safe to call concurrently.
type Connector struct {
	client   *Client
	channels []string
	horizon  time.Duration
	reread   time.Duration

	mu sync.Mutex
	// listed is the last descriptor of each allowlisted conversation
	// listed since the connector was built.
	listed map[string]ingest.Conversation
	// unavailable is this cycle's conversation_unavailable report, the
	// first in allowlist order, or nil.
	unavailable *ingest.Error
	// limited is the last rate limit seen this cycle, or nil.
	limited *ingest.Error
	// threads is core's read side of the per-root thread state
	// (UseThreadState), or nil before the runner hands it over.
	threads ingest.ThreadState
}

var (
	_ ingest.Connector     = (*Connector)(nil)
	_ ingest.ThreadTracker = (*Connector)(nil)
)

// New builds a connector. It sends nothing; the first StartCycle
// authenticates.
func New(cfg Config) (*Connector, error) {
	for _, id := range cfg.Channels {
		if err := ident.ValidateComposableNative(id); err != nil {
			return nil, errors.New("slackconn.New: malformed channel ID in the allowlist")
		}
	}
	if cfg.ThreadHorizon <= 0 || cfg.ThreadRereadWindow <= 0 || cfg.ThreadRereadWindow > cfg.ThreadHorizon {
		return nil, errors.New("slackconn.New: thread horizon and re-read window must be positive, the window no longer than the horizon")
	}
	conn := &Connector{
		channels: append([]string(nil), cfg.Channels...),
		horizon:  cfg.ThreadHorizon,
		reread:   cfg.ThreadRereadWindow,
		listed:   map[string]ingest.Conversation{},
	}
	cc := cfg.Client
	observer := cc.OnRateLimited
	cc.OnRateLimited = func(e *ingest.Error) {
		conn.mu.Lock()
		conn.limited = e
		conn.mu.Unlock()
		if observer != nil {
			observer(e)
		}
	}
	client, err := NewClient(cc)
	if err != nil {
		return nil, err
	}
	conn.client = client
	return conn, nil
}

// Client returns the connector's Web API client: its request counts,
// and the one path to Slack for code that extends the connector.
func (c *Connector) Client() *Client { return c.client }

// Owner returns the token owner's user ID from auth.test, or "" before
// the first successful authentication.
func (c *Connector) Owner() string { return c.client.Owner() }

// ThreadHorizon returns thread_horizon.
func (c *Connector) ThreadHorizon() time.Duration { return c.horizon }

// ThreadRereadWindow returns thread_reread_window (D).
func (c *Connector) ThreadRereadWindow() time.Duration { return c.reread }

// StartCycle clears the previous cycle's reports and authenticates when
// the client holds no accepted token (at the first cycle, and after a
// refused one): auth.test is then the cycle's first request. A missing
// or wrong-shaped token, or one Slack refuses, fails as auth naming the
// token key.
func (c *Connector) StartCycle(ctx context.Context) error {
	c.mu.Lock()
	c.unavailable, c.limited = nil, nil
	c.mu.Unlock()
	if c.client.Authenticated() {
		return nil
	}
	_, err := c.client.Authenticate(ctx)
	return err
}

// Conversations describes every allowlisted conversation with
// conversations.info, in allowlist order. A conversation Slack reports
// as a DM or group DM is not listed; one it reports unavailable is
// listed only if it was listed before, with its last descriptor. Any
// other failure is instance-wide.
func (c *Connector) Conversations(ctx context.Context) ([]ingest.Conversation, error) {
	out := make([]ingest.Conversation, 0, len(c.channels))
	for _, id := range c.channels {
		info, err := c.client.ConversationInfo(ctx, id)
		if err != nil {
			if ingest.ClassOf(err) != ingest.ClassConversationUnavailable {
				return nil, err
			}
			c.markUnavailable(DetailAllowlistedUnavailable, err)
			c.mu.Lock()
			prev, ok := c.listed[id]
			c.mu.Unlock()
			if ok {
				out = append(out, prev)
			}
			continue
		}
		kind, ok := info.Kind()
		if !ok {
			return nil, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodConversationsInfo + ": no kind flag"}
		}
		if kind == ingest.ConversationDM || kind == ingest.ConversationGroupDM {
			c.markUnavailable(DetailAllowlistedDM, nil)
			continue
		}
		conv := ingest.Conversation{ID: id, Name: info.Name, Kind: kind}
		c.mu.Lock()
		c.listed[id] = conv
		c.mu.Unlock()
		out = append(out, conv)
	}
	return out, nil
}

// markUnavailable keeps the cycle's first conversation_unavailable
// report.
func (c *Connector) markUnavailable(detail string, cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unavailable == nil {
		c.unavailable = &ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: detail, Err: cause}
	}
}

// Membership is not read yet: it fails with class internal, so the
// runner leaves the membership rows unchanged.
func (c *Connector) Membership(_ context.Context, _ string) (ingest.MembershipReport, error) {
	return ingest.MembershipReport{}, &ingest.Error{Class: ingest.ClassInternal, Detail: "membership " + detailNotRead}
}

// Posters reports nothing yet.
func (c *Connector) Posters(_ context.Context, _ ingest.PosterRequest) ([]ingest.PosterReport, error) {
	return nil, nil
}

// EndCycle reports the cycle's last rate limit, if any (rate_limited
// with its retry hint), else its first unavailable allowlisted
// conversation (conversation_unavailable with a fixed detail), else
// nothing.
func (c *Connector) EndCycle(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.limited != nil:
		return c.limited
	case c.unavailable != nil:
		return c.unavailable
	}
	return nil
}

// ExternalID composes a message's external ID, channelID:ts (SR-1.3),
// with the legacy mapping's helper (slack.ExternalID), after checking
// that both parts are composable native IDs.
func (c *Connector) ExternalID(conversationID, messageID string) (string, error) {
	for _, id := range []string{conversationID, messageID} {
		if err := ident.ValidateComposableNative(id); err != nil {
			return "", &ingest.Error{Class: ingest.ClassMalformedSource, Detail: "malformed conversation or message ID", Err: err}
		}
	}
	return slack.ExternalID(conversationID, messageID), nil
}
