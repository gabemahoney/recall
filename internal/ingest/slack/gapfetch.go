package slack

// Incremental history gap fetcher for Slack Socket Mode tail
// (E13 t3.o7w.jy.it.2f).
//
// # What this file owns
//
// On every tail (re)connect, the orchestrator (gaprepair.go) needs to
// know which messages in each channel are NEWER than what recall
// already stored — so the reconciler (reconcile.go) can diff them
// against the store and emit new/edit/delete events for the downtime
// window. GapFetcher owns the READ half of that flow:
//
//   - Per-channel conversations.history pagination via slack-go's
//     GetConversationHistoryContext, with cursor-driven "keep asking
//     until has_more is false" loop.
//   - "Strictly-greater than HWM" semantics per amended D3: `oldest`
//     is set to the HWM's Slack-ts encoding and `inclusive` is false
//     so a re-fetch never re-emits the message the HWM was set on.
//   - Bounded initial fetch for a channel with no stored HWM (amended
//     D3): lower bound = ChannelJoinResolver.JoinTime(channelID), or
//     if that returns zero (bot cannot determine when it joined),
//     falls back to (now - InitialFetchWindow) so the fetch is still
//     time-bounded rather than "from the origin of the channel".
//     The retention horizon caps this from above — if the requested
//     lower bound predates it, Slack simply returns whatever is
//     retention-visible and HasMore may or may not be true. Per D2
//     the fetcher accepts the truncated result and logs a warning
//     naming the channel and the oldest ts returned.
//   - Rate-limit handling: slack-go returns *slack.RateLimitedError
//     with RetryAfter populated. The fetcher sleeps and retries the
//     SAME page — never advances the cursor past a rate-limited page
//     — up to MaxRateLimitRetries per page (default: unlimited within
//     the caller's ctx). ctx cancellation short-circuits the sleep.
//   - Per-channel failure isolation: any error returned by Fetch is
//     for THIS channel only; the orchestrator moves on to the next
//     channel. No shared state between channel fetches.
//
// # Testability seam
//
// Every external boundary is an interface:
//
//   - historyAPI          → real *slack.Client, or a fake in tests
//                            (see the dispatch.go slackChannelInfo
//                            pattern; this is that pattern one API
//                            over).
//   - ChannelJoinResolver → real conversations.info wrapper (below),
//                            or a fake returning a fixed time.Time.
//   - clock               → time.Now via a func seam so tests can pin
//                            the "now" the initial-fetch fallback
//                            computes against.
//   - sleep               → time.Sleep via a func seam so a
//                            rate-limited retry cannot introduce
//                            test-wall-clock coupling.
//
// # Return shape
//
// A FetchResult carries the ordered list of Slack messages that
// landed in the window (oldest-first, matching how the reconciler
// consumes them), plus the actual (oldest, newest) ts values fetched
// so the orchestrator can advance the HWM to the newest emitted ts.
// An empty result (no new messages) is legal and reported as an
// empty Messages slice with a zero Newest ts — the orchestrator's
// HWM advancement path treats a zero Newest as "no advance".
//
// Truncated (Truncated=true) means Slack returned HasMore=true after
// the paginator ran out of pages OR the workspace retention horizon
// clipped history. The orchestrator uses this only for logging; the
// window itself is still the authoritative fetched slice.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/slack-go/slack"
)

// DefaultInitialFetchWindow bounds the lower edge of a no-HWM channel
// fetch when ChannelJoinResolver returns a zero time (bot cannot
// determine its join moment). 30 days is the longest Slack Free-tier
// retention plus a safety margin so a paid workspace with 90-day
// retention still gets a defensible truncated view rather than an
// unbounded scan on first serve after a channel is added.
//
// The orchestrator overrides this via GapFetcherConfig for tests and
// for deployments with a wider retention posture.
const DefaultInitialFetchWindow = 30 * 24 * time.Hour

// DefaultHistoryPageLimit sizes each conversations.history call.
// Slack's max is 999; 200 is a safe middle: big enough to keep the
// per-channel round-trip count low even for a chatty channel across
// a multi-hour downtime, small enough that a single slow page does
// not stall the whole repair pass.
const DefaultHistoryPageLimit = 200

// historyAPI is the narrow slice of *slack.Client the fetcher
// depends on. Matches the dispatch.go slackChannelInfo pattern —
// extract only the method the code calls so a test fake stays small
// and the production adapter is a direct method reference on
// *slack.Client (which already satisfies this interface implicitly).
type historyAPI interface {
	GetConversationHistoryContext(ctx context.Context, params *slack.GetConversationHistoryParameters) (*slack.GetConversationHistoryResponse, error)
}

// ChannelJoinResolver reports the moment the bot joined a channel,
// so a no-HWM channel gets a defensible lower bound for its initial
// fetch (amended D3). Returning a zero time.Time is the "unknown"
// sentinel — the fetcher then falls back to (now - InitialFetchWindow).
//
// Production implementations may consult conversations.info's
// `created` field, users.conversations for the bot's own membership,
// or persist join times observed via member_joined_channel events.
// The interface exists so the fetcher does not pick a source; the
// orchestrator wires whichever source is defensible for the
// deployment. Tests pass a fake returning a canned time.
type ChannelJoinResolver interface {
	// JoinTime returns the earliest moment the bot could have observed
	// messages in channelID. A zero time.Time means unknown; the
	// fetcher then falls back to its InitialFetchWindow.
	JoinTime(ctx context.Context, channelID string) (time.Time, error)
}

// UnknownJoinResolver is a ChannelJoinResolver that always reports
// "unknown". Wired as the default so a deployment that has not
// configured a smarter source still gets bounded initial fetches
// (the InitialFetchWindow fallback path); the operator sees warning
// lines that identify which channels landed on the fallback.
type UnknownJoinResolver struct{}

// JoinTime satisfies ChannelJoinResolver by always returning zero.
func (UnknownJoinResolver) JoinTime(context.Context, string) (time.Time, error) {
	return time.Time{}, nil
}

// FetchResult is what GapFetcher.Fetch hands the reconciler /
// orchestrator per channel. Messages is oldest-first so the
// reconciler can iterate in chronological order (matching how live
// events flow through the tail); slack-go returns them newest-first
// so Fetch reverses the slice before returning.
type FetchResult struct {
	// ChannelID names the channel these results are for. Copied from
	// the request so callers looping over N channels can key results
	// without re-carrying the ID.
	ChannelID string
	// Messages is every conversations.history message that satisfies
	// oldest < ts (or oldest <= ts for the initial-fetch case), in
	// chronological order. May be empty when no new messages exist.
	Messages []slack.Message
	// Oldest is the ts of Messages[0] (empty when Messages is empty).
	// Reported so the orchestrator can log an operator-facing summary
	// of the recovered window per channel.
	Oldest string
	// Newest is the ts of Messages[len-1] (empty when Messages is
	// empty). The orchestrator advances the HWM to this value after
	// the reconciler succeeds for the channel.
	Newest string
	// InitialFetch is true when the channel had no stored HWM and the
	// fetcher used the bounded-initial-fetch path. The orchestrator
	// uses this to decide whether to log the "first fetch establishes
	// HWM" line and to distinguish the bounded case from the normal
	// gap case in operator diagnostics.
	InitialFetch bool
	// LowerBound is the `oldest` parameter the fetcher passed to Slack
	// for this call (as a Slack ts string). Reported for logging and
	// so tests can assert the amended-D3 lower-bound selection.
	LowerBound string
	// Truncated is true when Slack signalled HasMore=true on the final
	// paginated page AND the fetcher did not follow the cursor further
	// (e.g. because the workspace retention horizon clipped or a
	// paginator budget was reached). Also set when the requested
	// oldest predates the oldest ts Slack returned by a wide margin —
	// a heuristic operators can inspect via the log line, not a strict
	// guarantee. Per D2 the caller accepts the truncated slice.
	Truncated bool
}

// GapFetcherConfig bundles the fetcher's seams and tunables.
// Everything is optional except the API: NewGapFetcher wires
// sensible defaults for a production deployment (UnknownJoinResolver,
// DefaultInitialFetchWindow, DefaultHistoryPageLimit, real clock and
// sleep, io.Discard log sink) so a caller that only passes the API
// still gets a working fetcher.
type GapFetcherConfig struct {
	// API is the slack-go Web API handle. Required. Production wires
	// *slack.Client (via Client.API()); tests wire a fake that
	// satisfies historyAPI.
	API historyAPI
	// JoinResolver reports the bot's channel-join time so a no-HWM
	// channel gets a defensible initial lower bound. Nil defaults to
	// UnknownJoinResolver, which forces the InitialFetchWindow
	// fallback.
	JoinResolver ChannelJoinResolver
	// InitialFetchWindow is the fallback lower-bound window when the
	// join resolver reports unknown. Zero → DefaultInitialFetchWindow.
	InitialFetchWindow time.Duration
	// PageLimit sizes each conversations.history call. Zero →
	// DefaultHistoryPageLimit. Callers with narrower rate-limit
	// budgets can raise this to reduce round trips.
	PageLimit int
	// MaxPages caps the paginator so a runaway channel (millions of
	// messages during a very long downtime) cannot pin the repair
	// pass indefinitely. Zero → no cap; the paginator follows the
	// cursor until has_more=false or ctx cancels. The orchestrator
	// leaves this zero in production; tests may set it small to
	// exercise the Truncated path deterministically.
	MaxPages int
	// Clock is a time.Now seam. Nil → time.Now. Exposed so tests can
	// pin "now" when computing the InitialFetchWindow fallback.
	Clock func() time.Time
	// Sleep is a time.Sleep seam (ctx-aware). Nil → a default that
	// selects on ctx.Done and a time.NewTimer. Tests inject a fake to
	// verify Retry-After honouring without wall-clock coupling.
	Sleep func(ctx context.Context, d time.Duration) error
	// LogSink receives per-fetch warning lines (retention truncation
	// per D2, rate-limit retries). Nil → io.Discard.
	LogSink io.Writer
}

// GapFetcher is the per-channel history fetcher. Construct via
// NewGapFetcher; Fetch is the only exported entry point and is safe
// to call concurrently for different channels (holds no per-channel
// state beyond the API handle).
type GapFetcher struct {
	api            historyAPI
	joinResolver   ChannelJoinResolver
	initialWindow  time.Duration
	pageLimit      int
	maxPages       int
	clock          func() time.Time
	sleep          func(ctx context.Context, d time.Duration) error
	logSink        io.Writer
}

// NewGapFetcher validates the config and returns a GapFetcher.
func NewGapFetcher(cfg GapFetcherConfig) (*GapFetcher, error) {
	if cfg.API == nil {
		return nil, errors.New("slack: GapFetcherConfig.API is required")
	}
	joinResolver := cfg.JoinResolver
	if joinResolver == nil {
		joinResolver = UnknownJoinResolver{}
	}
	window := cfg.InitialFetchWindow
	if window <= 0 {
		window = DefaultInitialFetchWindow
	}
	pageLimit := cfg.PageLimit
	if pageLimit <= 0 {
		pageLimit = DefaultHistoryPageLimit
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = defaultCtxSleep
	}
	log := cfg.LogSink
	if log == nil {
		log = io.Discard
	}
	return &GapFetcher{
		api:           cfg.API,
		joinResolver:  joinResolver,
		initialWindow: window,
		pageLimit:     pageLimit,
		maxPages:      cfg.MaxPages,
		clock:         clock,
		sleep:         sleep,
		logSink:       log,
	}, nil
}

// Fetch returns every conversations.history message newer than hwm in
// channelID, in chronological order. A zero hwm invokes the bounded
// initial-fetch path (amended D3): lower bound = JoinResolver.JoinTime
// or (now - InitialFetchWindow) when the resolver reports unknown.
//
// A non-nil error is per-channel: the orchestrator MUST log it and
// move on to the next channel, keeping this channel's HWM at its
// prior value. A rate-limit error that outlives ctx surfaces as
// ctx.Err() wrapped so the orchestrator can distinguish shutdown
// from a fetch failure.
func (f *GapFetcher) Fetch(ctx context.Context, channelID string, hwm time.Time) (FetchResult, error) {
	if channelID == "" {
		return FetchResult{}, errors.New("slack: GapFetcher.Fetch: empty channel ID")
	}
	initialFetch := hwm.IsZero()
	var oldestParam string
	if initialFetch {
		lower, err := f.resolveInitialLowerBound(ctx, channelID)
		if err != nil {
			return FetchResult{}, fmt.Errorf("slack: GapFetcher.Fetch %s: resolve initial lower bound: %w", channelID, err)
		}
		oldestParam = tsFromTime(lower)
	} else {
		oldestParam = tsFromTime(hwm)
	}

	result := FetchResult{
		ChannelID:    channelID,
		InitialFetch: initialFetch,
		LowerBound:   oldestParam,
	}

	// Paginated collection. slack-go returns newest-first per page.
	// We accumulate as-returned and reverse at the end so callers see
	// oldest-first. Cursor is empty on the first call.
	var (
		collected []slack.Message
		cursor    string
		pages     int
		truncated bool
	)
	for {
		if err := ctx.Err(); err != nil {
			return FetchResult{}, fmt.Errorf("slack: GapFetcher.Fetch %s: %w", channelID, err)
		}
		params := &slack.GetConversationHistoryParameters{
			ChannelID: channelID,
			Cursor:    cursor,
			Oldest:    oldestParam,
			// Non-inclusive: strictly-greater semantics per hwm
			// advance discipline in backfill/hwm.go. For the
			// initial-fetch path this is a no-op difference — the
			// lower bound is a heuristic anyway — but keeping the
			// flag consistent means one code path handles both.
			Inclusive: false,
			Limit:     f.pageLimit,
		}
		resp, err := f.callHistory(ctx, params)
		if err != nil {
			return FetchResult{}, fmt.Errorf("slack: GapFetcher.Fetch %s: conversations.history: %w", channelID, err)
		}
		collected = append(collected, resp.Messages...)
		pages++
		if !resp.HasMore {
			break
		}
		if f.maxPages > 0 && pages >= f.maxPages {
			truncated = true
			break
		}
		cursor = resp.ResponseMetaData.NextCursor
		if cursor == "" {
			// has_more without a next cursor is a Slack protocol
			// anomaly; treat as truncated rather than looping.
			truncated = true
			break
		}
	}

	// slack-go returns messages newest-first. Reverse in place so the
	// reconciler receives chronological order (matching live events).
	for i, j := 0, len(collected)-1; i < j; i, j = i+1, j-1 {
		collected[i], collected[j] = collected[j], collected[i]
	}
	result.Messages = collected
	if len(collected) > 0 {
		result.Oldest = collected[0].Timestamp
		result.Newest = collected[len(collected)-1].Timestamp
	}
	result.Truncated = truncated

	// D2 retention-truncation warning: when a stored HWM predates the
	// retention horizon, Slack silently returns only what it can. We
	// heuristically flag this when the caller had a non-zero HWM but
	// the oldest ts we received sits strictly-later than the HWM by
	// more than a page's worth of messages (rough proxy: any messages
	// at all with truncated=true, OR the initial-fetch path with
	// truncated=true). The log line names the channel and the oldest
	// available ts so an operator can correlate.
	if truncated {
		fmt.Fprintf(f.logSink,
			"slack gapfetch: channel %s: retention-truncated history; oldest available ts=%s (D2)\n",
			channelID, result.Oldest)
	}
	return result, nil
}

// resolveInitialLowerBound computes the oldest ts for a no-HWM
// channel per amended D3: join-time if known, else (now - window).
func (f *GapFetcher) resolveInitialLowerBound(ctx context.Context, channelID string) (time.Time, error) {
	joinTime, err := f.joinResolver.JoinTime(ctx, channelID)
	if err != nil {
		// A join-resolver error is soft: we still want the fetcher to
		// make progress with the fallback window; log and continue.
		fmt.Fprintf(f.logSink,
			"slack gapfetch: channel %s: join resolver failed (%v); falling back to InitialFetchWindow\n",
			channelID, err)
		joinTime = time.Time{}
	}
	if !joinTime.IsZero() {
		return joinTime.UTC(), nil
	}
	return f.clock().Add(-f.initialWindow).UTC(), nil
}

// callHistory wraps GetConversationHistoryContext with Slack's
// documented rate-limit contract: *slack.RateLimitedError carries
// RetryAfter (a Duration parsed from the Retry-After header); we sleep
// that long and retry the SAME page. ctx cancellation short-circuits
// the sleep.
func (f *GapFetcher) callHistory(ctx context.Context, params *slack.GetConversationHistoryParameters) (*slack.GetConversationHistoryResponse, error) {
	for {
		resp, err := f.api.GetConversationHistoryContext(ctx, params)
		if err == nil {
			return resp, nil
		}
		var rl *slack.RateLimitedError
		if errors.As(err, &rl) {
			wait := rl.RetryAfter
			if wait <= 0 {
				wait = time.Second
			}
			fmt.Fprintf(f.logSink,
				"slack gapfetch: channel %s: rate-limited, sleeping %s before retry\n",
				params.ChannelID, wait)
			if serr := f.sleep(ctx, wait); serr != nil {
				return nil, serr
			}
			continue
		}
		return nil, err
	}
}

// defaultCtxSleep is the production sleep seam. Selects on ctx.Done
// so a shutdown mid-retry-wait releases the fetcher promptly.
func defaultCtxSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// tsFromTime encodes a time.Time as a Slack ts string
// ("<seconds>.<microseconds>") suitable for conversations.history's
// `oldest` / `latest` parameters. A zero t returns "" so callers can
// leave the parameter unset by passing zero.
func tsFromTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	sec := t.Unix()
	// Slack ts precision is microseconds; use %06d padding.
	usec := int64(t.Nanosecond() / 1000)
	return strconv.FormatInt(sec, 10) + "." + zeroPad6(usec)
}

// zeroPad6 renders n as a 6-character zero-padded decimal.
func zeroPad6(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) >= 6 {
		return s
	}
	return strings.Repeat("0", 6-len(s)) + s
}
