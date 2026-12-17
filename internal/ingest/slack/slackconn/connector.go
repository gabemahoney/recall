package slackconn

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// Config configures New.
type Config struct {
	// Readers are configured in priority order, with one provider per key.
	Readers []ReaderConfig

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

	// Client supplies common clock, base URL, transport and observer options.
	// Its Token and TokenKey are replaced by each Reader's configuration.
	Client ClientConfig
}

// Connector is the Slack connector for one instance (see the package
// comment). Construct with New. The cycle runner calls it from one
// goroutine at a time; its accessors are safe to call concurrently.
type Connector struct {
	readers []*reader
	clock   Clock
	bind    func(context.Context, string) (string, error)
	failure *ingest.Error
	// reauthRetryAt permits transient recovery after an earlier failed
	// Reauthenticate. The runner can stay auth-blocked without StartCycle.
	reauthRetryAt time.Time
	horizon       time.Duration
	reread        time.Duration
	// rescanWindow and rescanPeriod are the trailing rescan's settings;
	// both zero when the connector runs no rescan.
	rescanWindow time.Duration
	rescanPeriod time.Duration

	mu sync.Mutex
	// lastOwnerByIdentity remembers admitted owners across cycles and failures.
	// It holds at most one entry per configured Reader; identities still
	// remembered by any Reader are protected from eviction. Once an entry is
	// evicted, an unknown identity conservatively gets a full handoff wait.
	lastOwnerByIdentity    map[string]string
	ownerHistoryIncomplete bool
	// rescans is the trailing rescan's schedule (rescan.go).
	rescans *schedule
	// cycle counts StartCycle calls, and walked is the cycle in which
	// each conversation's last walk ended (rescan.go).
	cycle  uint64
	walked map[string]uint64
	// exhaustive snapshots the last successful listing's completion evidence;
	// later Reader failures or membership withdrawals do not rewrite it.
	exhaustive bool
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
	_ ingest.CredentialReporter = (*Connector)(nil)
	_ ingest.ExhaustiveLister   = (*Connector)(nil)
	_ ingest.TenantBinder       = (*Connector)(nil)
	_ ingest.Connector          = (*Connector)(nil)
	_ ingest.ThreadTracker      = (*Connector)(nil)
	_ ingest.MessageRenderer    = (*Connector)(nil)
	_ ingest.Reauthenticator    = (*Connector)(nil)
	_ ingest.RateLimitObserver  = (*Connector)(nil)
	_ ingest.RequestCounter     = (*Connector)(nil)
)

// New builds a connector. It sends nothing; the first StartCycle
// authenticates.
func New(cfg Config) (*Connector, error) {
	if len(cfg.Readers) == 0 {
		return nil, errors.New("slackconn.New: Readers are required")
	}
	if cfg.ThreadHorizon <= 0 || cfg.ThreadRereadWindow <= 0 || cfg.ThreadRereadWindow > cfg.ThreadHorizon {
		return nil, errors.New("slackconn.New: thread horizon and re-read window must be positive, the window no longer than the horizon")
	}
	if !(cfg.RescanWindow == 0 && cfg.RescanPeriod == 0) && (cfg.RescanWindow <= 0 || cfg.RescanPeriod <= 0) {
		return nil, errors.New("slackconn.New: rescan window and period must both be positive, or both zero for no rescan")
	}
	conn := &Connector{
		clock:               cfg.Client.Clock,
		horizon:             cfg.ThreadHorizon,
		reread:              cfg.ThreadRereadWindow,
		dir:                 newDirectory(),
		lastOwnerByIdentity: make(map[string]string, len(cfg.Readers)),

		rescanWindow: cfg.RescanWindow,
		rescanPeriod: cfg.RescanPeriod,
		rescans:      newSchedule(cfg.RescanPeriod),
		walked:       map[string]uint64{},
	}
	seen := map[string]bool{}
	for _, rc := range cfg.Readers {
		if !config.ValidSecretsKey(rc.Key) || rc.Key == config.AdminSecretKey || seen[rc.Key] {
			return nil, errors.New("slackconn.New: Reader keys must be valid, unique and non-admin")
		}
		seen[rc.Key] = true
		r := &reader{key: rc.Key, state: ingest.CredentialStateInternal}
		cc := cfg.Client // Keep the exact shared AuthWindow pointer.
		cc.TokenKey, cc.Token = rc.Key, rc.Token
		if rc.ConfigureClient != nil {
			rc.ConfigureClient(&cc)
		}
		cc.TokenKey, cc.Token = rc.Key, rc.Token
		cc.BaseURL, cc.Clock, cc.AuthWindow = cfg.Client.BaseURL, cfg.Client.Clock, cfg.Client.AuthWindow
		observer := cc.OnRateLimited
		cc.OnRateLimited = func(e *ingest.Error) {
			conn.mu.Lock()
			r.limited = true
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
		r.client = client
		conn.readers = append(conn.readers, r)
	}

	return conn, nil
}

// ReaderClient returns the client for a configured key, or nil. It exposes
// request observations; connector operations perform lifecycle-aware routing.
func (c *Connector) ReaderClient(key string) *Client {
	for _, r := range c.readers {
		if r.key == key {
			return r.client
		}
	}
	return nil
}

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

// StartCycle resets transient failures and evaluates Readers in order.
func (c *Connector) StartCycle(ctx context.Context) error {
	c.mu.Lock()
	c.exhaustive = false
	c.cycle++
	c.reauthRetryAt = time.Time{}
	c.mu.Unlock()
	c.dir.startCycle()
	return c.startReaders(ctx, true, false)
}

// ConversationsExhaustive reports whether the latest Conversations attempt
// succeeded with every non-duplicate Reader usable and fully listed. It is
// false until that happens in this cycle and connector startup.
func (c *Connector) ConversationsExhaustive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exhaustive
}

// EndCycle preserves an all-Reader failure discovered by any earlier call.
func (c *Connector) EndCycle(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failure != nil {
		return c.failure
	}
	return nil
}

// ObserveRateLimits implements ingest.RateLimitObserver: report is
// called on every HTTP 429 or ratelimited answer with the method and retry
// hint, before routing decides whether to fail over, wait or fail the step.
func (c *Connector) ObserveRateLimits(report func(*ingest.Error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onLimit = report
}

// Reauthenticate retries due Readers, then reevaluates duplicates. A failed
// attempt also makes its transient failures retryable after AuthRetryInterval:
// the runner cannot reach StartCycle until this method succeeds.
func (c *Connector) Reauthenticate(ctx context.Context) error {
	at := c.clock.Now()
	c.mu.Lock()
	retryAt := c.reauthRetryAt
	c.mu.Unlock()
	retryTransient := !retryAt.IsZero() && !at.Before(retryAt)
	err := c.startReaders(ctx, false, retryTransient)
	c.mu.Lock()
	if err == nil {
		c.reauthRetryAt = time.Time{}
	} else if retryAt.IsZero() || retryTransient {
		// Early calls must not postpone an already scheduled retry.
		c.reauthRetryAt = at.Add(ingest.AuthRetryInterval)
	}
	c.mu.Unlock()
	return err
}

// TakeRequestCounts drains each client's attributed minute buckets once.
func (c *Connector) TakeRequestCounts() []ingest.RequestCount {
	var out []ingest.RequestCount
	for _, r := range c.readers {
		out = append(out, r.client.TakeRequestCounts()...)
	}
	return out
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
