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
	// which the channel allowlist never reads. DMs enter only
	// through the DM rule (dms.go), so an allowlisted ID that is also the
	// owner's 1:1 DM with a qualifying bot is still read, as a DM.
	DetailAllowlistedDM = "an allowlisted conversation is a DM or group DM and is never read through the allowlist; DMs enter only through the DM rule"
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
	// with defaults applied (D at most the horizon). With D shorter than
	// the horizon and the rescan on, the part of the horizon older than
	// D is re-read once per RescanPeriod (the older band, band.go); the
	// connector never changes either value.
	ThreadHorizon      time.Duration
	ThreadRereadWindow time.Duration

	// RescanWindow and RescanPeriod are rescan_window and rescan_period,
	// with defaults applied: the trailing rescan (rescan.go) re-reads the
	// newest RescanWindow of every included conversation once per
	// RescanPeriod. Both zero means the connector runs no rescan and no
	// band re-read (a caller that wants only the per-cycle path);
	// otherwise both must be positive. internal/config always supplies
	// positive values.
	RescanWindow time.Duration
	RescanPeriod time.Duration

	// DMInclude is dm_include: whether the token owner's 1:1 DMs with
	// bots are listed and selected at all. The zero value
	// includes no DM; internal/config's default is true. When false the
	// DM lists have no effect: no DM is listed and no DM-selection lookup
	// is made.
	DMInclude bool

	// DMBotsAdd is dm_bots_add: native user IDs whose DM meets the
	// membership condition whatever their channel membership. Nil or
	// empty adds no one.
	DMBotsAdd []string

	// DMBotsOnly is dm_bots_only: nil when unset (no restriction);
	// non-nil when set, and then only these IDs' DMs can be included, so
	// an empty, non-nil list admits no one.
	DMBotsOnly []string

	// Client configures the Web API client every call goes through. Its
	// AuthWindow is shared by pointer, including when observers are wrapped.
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
	// rescanWindow and rescanPeriod are the trailing rescan's settings;
	// both zero when the connector runs no rescan.
	rescanWindow time.Duration
	rescanPeriod time.Duration

	mu sync.Mutex
	// rescans is the trailing rescan's schedule (rescan.go).
	rescans *schedule
	// cycle counts StartCycle calls, and walked is the cycle in which
	// each conversation's last walk ended (rescan.go).
	cycle  uint64
	walked map[string]uint64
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

	// DM selection (dms.go). dmInclude, dmBotsAdd and dmBotsOnly are
	// fixed at New; dmBotsOnly is nil when dm_bots_only is unset.
	dmInclude  bool
	dmBotsAdd  map[string]bool
	dmBotsOnly map[string]bool
	// view is the runner's latest selection view (UseSelectionView).
	view ingest.SelectionView
	// dms maps each DM the last successful Conversations included to
	// its partner, for Membership.
	dms map[string]string
	// onlyExcluded is DMBotsOnlyExcluded's set, sorted.
	onlyExcluded []string
	// lookups are the DM-selection users.info answers, by user ID, and
	// epoch counts the full poster refreshes Posters has answered: an
	// answer from an earlier epoch is asked again (once).
	lookups map[string]selectionLookup
	epoch   int
}

var (
	_ ingest.Connector             = (*Connector)(nil)
	_ ingest.ThreadTracker         = (*Connector)(nil)
	_ ingest.MessageRenderer       = (*Connector)(nil)
	_ ingest.Reauthenticator       = (*Connector)(nil)
	_ ingest.RateLimitObserver     = (*Connector)(nil)
	_ ingest.ConditionReporter     = (*Connector)(nil)
	_ ingest.RequestCounter        = (*Connector)(nil)
	_ ingest.ConversationSelector  = (*Connector)(nil)
	_ ingest.ListExclusionReporter = (*Connector)(nil)
)

// New builds a connector. It sends nothing; the first StartCycle
// authenticates.
func New(cfg Config) (*Connector, error) {
	for _, id := range cfg.Channels {
		if err := ident.ValidateComposableNative(id); err != nil {
			return nil, errors.New("slackconn.New: malformed channel ID in the allowlist")
		}
	}
	for _, list := range [][]string{cfg.DMBotsAdd, cfg.DMBotsOnly} {
		for _, id := range list {
			if err := ident.ValidateComposableNative(id); err != nil {
				return nil, errors.New("slackconn.New: malformed user ID in a DM list")
			}
		}
	}
	if cfg.ThreadHorizon <= 0 || cfg.ThreadRereadWindow <= 0 || cfg.ThreadRereadWindow > cfg.ThreadHorizon {
		return nil, errors.New("slackconn.New: thread horizon and re-read window must be positive, the window no longer than the horizon")
	}
	if !(cfg.RescanWindow == 0 && cfg.RescanPeriod == 0) && (cfg.RescanWindow <= 0 || cfg.RescanPeriod <= 0) {
		return nil, errors.New("slackconn.New: rescan window and period must both be positive, or both zero for no rescan")
	}
	conn := &Connector{
		channels: append([]string(nil), cfg.Channels...),
		horizon:  cfg.ThreadHorizon,
		reread:   cfg.ThreadRereadWindow,
		listed:   map[string]ingest.Conversation{},
		dir:      newDirectory(),

		rescanWindow: cfg.RescanWindow,
		rescanPeriod: cfg.RescanPeriod,
		rescans:      newSchedule(cfg.RescanPeriod),
		walked:       map[string]uint64{},

		dmInclude: cfg.DMInclude,
		dmBotsAdd: idSet(cfg.DMBotsAdd),
		dms:       map[string]string{},
		lookups:   map[string]selectionLookup{},
	}
	if cfg.DMBotsOnly != nil {
		conn.dmBotsOnly = idSet(cfg.DMBotsOnly)
	}
	cc := cfg.Client // Preserve the supplied AuthWindow, never copy its state.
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

// idSet returns ids as a set (never nil).
func idSet(ids []string) map[string]bool {
	out := make(map[string]bool, len(ids))
	for _, id := range ids {
		out[id] = true
	}
	return out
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

// RescanWindow returns rescan_window (zero when the connector runs no
// rescan).
func (c *Connector) RescanWindow() time.Duration { return c.rescanWindow }

// RescanPeriod returns rescan_period (zero when the connector runs no
// rescan).
func (c *Connector) RescanPeriod() time.Duration { return c.rescanPeriod }

// StartCycle clears the previous cycle's report and failed lookups
// (posters.go) and authenticates when the client holds no accepted
// token (the first cycle after a start): auth.test is then the cycle's
// first request. A missing or wrong-shaped token, or one Slack refuses,
// fails as auth naming the token key. After an auth failure the cycle
// runner calls no StartCycle until Reauthenticate has succeeded, so the
// token is retried at the runner's pace (at most once every 5 minutes),
// never once per cycle.
func (c *Connector) StartCycle(ctx context.Context) error {
	c.mu.Lock()
	c.unavailable = nil
	c.cycle++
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
// listed only if it was listed before, with its last descriptor. Then,
// with dm_include on, it lists the token owner's 1:1 DMs that the DM
// rule selects (dms.go), after the channels. Any other failure is
// instance-wide.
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
	if !c.dmInclude {
		return out, nil
	}
	skip := make(map[string]bool, len(out))
	for _, conv := range out {
		skip[conv.ID] = true
	}
	c.mu.Lock()
	channels := make(map[string]bool, len(c.listed))
	for id := range c.listed {
		channels[id] = true
	}
	c.mu.Unlock()
	dms, err := c.selectDMs(ctx, skip, channels)
	if err != nil {
		return nil, err
	}
	return append(out, dms...), nil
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
// cycle (a failure in one conversation never stops the others).
func (c *Connector) EndCycle(_ context.Context) error {
	return nil
}

// CycleCondition implements ingest.ConditionReporter: the cycle's first
// unavailable allowlisted conversation, in allowlist order, as
// conversation_unavailable with a fixed detail that names no
// conversation (DetailAllowlistedDM for a DM or group DM, which the
// allowlist never lists; DetailAllowlistedUnavailable for one Slack reports unavailable,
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

// ExternalID composes a message's external ID, channelID:ts,
// with the shared mapping helper (slack.ExternalID), after checking
// that both parts are composable native IDs.
func (c *Connector) ExternalID(conversationID, messageID string) (string, error) {
	for _, id := range []string{conversationID, messageID} {
		if err := ident.ValidateComposableNative(id); err != nil {
			return "", &ingest.Error{Class: ingest.ClassMalformedSource, Detail: "malformed conversation or message ID", Err: err}
		}
	}
	return slack.ExternalID(conversationID, messageID), nil
}
