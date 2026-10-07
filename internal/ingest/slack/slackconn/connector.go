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
	// first in allowlist order, or nil (CycleCondition).
	unavailable *ingest.Error
	// onLimit is the runner's rate-limit report
	// (ingest.RateLimitObserver), or nil.
	onLimit func(*ingest.Error)
	// threads is core's read side of the per-root thread state
	// (UseThreadState), or nil before the runner hands it over.
	threads ingest.ThreadState

	// dir is the directory of current names (posters.go).
	dir *directory
}

var (
	_ ingest.Connector         = (*Connector)(nil)
	_ ingest.ThreadTracker     = (*Connector)(nil)
	_ ingest.MessageRenderer   = (*Connector)(nil)
	_ ingest.Reauthenticator   = (*Connector)(nil)
	_ ingest.RateLimitObserver = (*Connector)(nil)
	_ ingest.ConditionReporter = (*Connector)(nil)
	_ ingest.RequestCounter    = (*Connector)(nil)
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
		dir:      newDirectory(),
	}
	cc := cfg.Client
	observer := cc.OnRateLimited
	cc.OnRateLimited = func(e *ingest.Error) {
		conn.mu.Lock()
		report := conn.onLimit
		conn.mu.Unlock()
		if report != nil {
			report(e)
		}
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

// StartCycle clears the previous cycle's report and failed lookups
// (posters.go) and authenticates when the client holds no accepted
// token (the first cycle after a start): auth.test is then the cycle's
// first request. A missing or wrong-shaped token, or one Slack refuses,
// fails as auth naming the token key. After an auth failure the cycle
// runner calls no StartCycle until Reauthenticate has succeeded, so the
// token is retried at the runner's pace (at most once every 5 minutes,
// SR-4.3), never once per cycle.
func (c *Connector) StartCycle(ctx context.Context) error {
	c.mu.Lock()
	c.unavailable = nil
	c.mu.Unlock()
	c.dir.startCycle()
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

// EndCycle reports nothing: no failure the connector finds during a
// cycle is instance-wide. An unavailable allowlisted conversation is the
// cycle's condition (CycleCondition), and every rate limit is reported
// to the runner as it happens (ObserveRateLimits); neither fails the
// cycle (SR-4.3: a failure in one conversation never stops the others).
func (c *Connector) EndCycle(_ context.Context) error {
	return nil
}

// CycleCondition implements ingest.ConditionReporter: the cycle's first
// unavailable allowlisted conversation, in allowlist order, as
// conversation_unavailable with a fixed detail that names no
// conversation (DetailAllowlistedDM for a DM or group DM, which is never
// listed; DetailAllowlistedUnavailable for one Slack reports unavailable,
// listed or not), or nil.
func (c *Connector) CycleCondition() *ingest.Error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unavailable
}

// ObserveRateLimits implements ingest.RateLimitObserver: report is
// called on every HTTP 429 the client meets, with the method and the
// retry hint, before the client waits out Retry-After and asks again.
func (c *Connector) ObserveRateLimits(report func(*ingest.Error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onLimit = report
}

// Reauthenticate implements ingest.Reauthenticator: it reads the token
// again through the token provider (serve's reads the secrets file at
// each call), checks its structure and calls auth.test. A missing,
// unloadable or wrong-shaped token fails as auth naming the token key
// before any request is sent; a token Slack refuses fails as auth too.
// No error carries the token.
func (c *Connector) Reauthenticate(ctx context.Context) error {
	_, err := c.client.Authenticate(ctx)
	return err
}

// TakeRequestCounts implements ingest.RequestCounter with the client's
// per-method, per-minute counts (Client.TakeRequestCounts).
func (c *Connector) TakeRequestCounts() []ingest.RequestCount {
	return c.client.TakeRequestCounts()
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
