package slack

// Socket Mode dispatch layer (E13 t3.o7w.jy.75.bi).
//
// # What this file owns
//
// Dispatch sits between event.Classify and ingest.Sink. Given a raw
// socketmode.Event it:
//
//  1. Classifies the envelope (event.go). Non-message events, skipped
//     subtypes, DM/MPDM containers, and content-free messages become
//     a no-op — the tail's supervisor never learns about them.
//  2. Consults the disallow list. The DisallowFunc is provided by the
//     caller; production wires DisallowSource.DisallowFunc which
//     re-reads the file on every call (hot reload without restart, per
//     SR-2.4). A disallowed channel is dropped BEFORE the
//     conversations.info round trip so an operator's edit takes effect
//     without paying a Web API call for a channel already excluded.
//  3. Resolves the channel NAME via the ChannelResolver seam
//     (conversations.info under the covers, cached per channel-ID).
//     The resolver interface exists so tests inject a fake without
//     depending on *slack.Client. A resolver failure does NOT drop the
//     event: the mapping layer accepts an empty channel name and the
//     item is still ingested with author + permalink + subtype — SR-2.2
//     lists channel name as one required key, not the only one, and
//     silently losing a message because Slack's Web API is briefly
//     unhappy is worse than losing the display name for it. Callers
//     see the error via the LogSink.
//  4. Calls the correct mapping.go entry point (MapNewMessage /
//     MapEditedMessage / MapDeletedMessage) and forwards the resulting
//     ingest.Event to Sink.Emit.
//
// # Reuse beyond the tail (Task 3 of the epic, gap repair)
//
// The reconciler task will REPLAY events built from conversations.history
// pages through the same disallow → resolve → emit pipeline. That is
// why Dispatch takes deps at construction and exposes both
// DispatchEvent (raw socketmode.Event) and DispatchClassified
// (pre-classified). The reconciler builds Classified values directly
// from history pages and feeds them into DispatchClassified without
// touching the socketmode envelope shape.
//
// # Testability
//
// Every external boundary is a seam:
//
//   - Sink                 (ingest.Sink interface, prod = core.IngestSink).
//   - DisallowFunc         (function type, prod = DisallowSource.DisallowFunc()).
//   - ChannelResolver      (interface, prod = CachedChannelResolver wrapping *slack.Client).
//   - Permalinker          (function type, prod = NewPermalinker(auth.test URL)).
//   - LogSink              (io.Writer, prod = os.Stderr, tests = bytes.Buffer).
//
// dispatch_test.go can build a Dispatcher with a fake resolver +
// recording sink and drive DispatchClassified deterministically.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ChannelResolver resolves a channel ID to the minimal Channel context
// the mapping layer needs. The interface is intentionally narrow — one
// method, one value — so the production implementation and any test
// fake stay small. Callers do NOT distinguish "channel not found" from
// "resolver error"; a missing channel is a real ops event (Slack
// deleted a channel between the message being posted and dispatch
// running) that the log line captures.
type ChannelResolver interface {
	// Resolve returns the Channel for channelID or a non-nil error.
	// Implementations MAY cache; callers MAY call Resolve concurrently
	// for different IDs.
	Resolve(ctx context.Context, channelID string) (Channel, error)
}

// slackChannelInfo is the narrow slice of *slack.Client the resolver
// depends on. Extracting it as an interface lets tests wire a fake
// without importing socketmode or the full slack client surface. The
// production adapter is realChannelInfo (below).
type slackChannelInfo interface {
	GetConversationInfoContext(ctx context.Context, input *slack.GetConversationInfoInput) (*slack.Channel, error)
}

// CachedChannelResolver memoizes conversations.info responses by
// channel ID. Slack channel metadata (name, private/public, archived)
// changes rarely; a per-process cache with no expiration is the
// simplest thing that satisfies "acceptable staleness per process" from
// the ticket. An entry is stored on the first successful lookup and
// never evicted — a channel rename that lands mid-serve will not be
// reflected until the next restart, which is the same freshness window
// the rest of the tail already accepts for the workspace URL.
//
// The cache is safe for concurrent use. Errors are NOT cached: an
// intermittent Web API failure would otherwise poison every subsequent
// dispatch for that channel until restart. On a cache miss the caller
// pays the round trip; on a hit the resolver is lock-free after the
// initial sync.Map.Load hits.
type CachedChannelResolver struct {
	api   slackChannelInfo
	cache sync.Map // channelID string -> Channel
}

// NewCachedChannelResolver wraps a slack Web API client with the
// per-channel cache. A nil client is legal for tests that never expect
// a lookup — every Resolve call returns an error naming the missing
// dependency so the misconfiguration is obvious.
func NewCachedChannelResolver(api slackChannelInfo) *CachedChannelResolver {
	return &CachedChannelResolver{api: api}
}

// Resolve returns the cached Channel for channelID or fetches it via
// conversations.info. The ChannelKind is derived from Slack's boolean
// fields on the response (IsIM / IsMpIM / IsPrivate → group / channel).
func (r *CachedChannelResolver) Resolve(ctx context.Context, channelID string) (Channel, error) {
	if channelID == "" {
		return Channel{}, errors.New("slack: Resolve: empty channel ID")
	}
	if hit, ok := r.cache.Load(channelID); ok {
		return hit.(Channel), nil
	}
	if r.api == nil {
		return Channel{}, errors.New("slack: Resolve: no Web API client configured")
	}
	info, err := r.api.GetConversationInfoContext(ctx, &slack.GetConversationInfoInput{
		ChannelID: channelID,
	})
	if err != nil {
		return Channel{}, fmt.Errorf("slack: conversations.info %s: %w", channelID, err)
	}
	kind, err := channelKindFromInfo(info)
	if err != nil {
		return Channel{}, fmt.Errorf("slack: conversations.info %s: %w", channelID, err)
	}
	ch := Channel{
		ID:   info.ID,
		Name: info.Name,
		Kind: kind,
	}
	// LoadOrStore: if a concurrent goroutine already stored the entry,
	// keep theirs. Harmless — same channel, same fields.
	actual, _ := r.cache.LoadOrStore(channelID, ch)
	return actual.(Channel), nil
}

// channelKindFromInfo maps slack.Channel booleans to ChannelKind. The
// precedence mirrors mapping.go's IsDM check — DM containers first so
// the defense-in-depth guard trips before the private/public split.
//
// Returns an error rather than a silent KindPublicChannel default when
// the response is nil or carries none of the container-discriminating
// booleans. That is a MUST-FIX from PM review (MF2): an ambiguous
// info response must NEVER become "public" because a DM would then
// leak into the sink on any Slack shape change; a real public channel
// carries IsChannel=true and that IS the discriminator we accept as
// the definitive public signal.
func channelKindFromInfo(c *slack.Channel) (ChannelKind, error) {
	if c == nil {
		return "", errors.New("nil channel info")
	}
	if c.IsIM {
		return KindDM, nil
	}
	if c.IsMpIM {
		return KindGroupDM, nil
	}
	if c.IsPrivate || c.IsGroup {
		return KindPrivateChannel, nil
	}
	if c.IsChannel {
		return KindPublicChannel, nil
	}
	return "", errors.New("ambiguous channel info: no is_channel/is_group/is_private/is_im/is_mpim signal")
}

// Dispatcher fans classified events into ingest.Sink. Construct with
// NewDispatcher; use DispatchEvent for raw socketmode envelopes (the
// tail's consumer) or DispatchClassified for callers that already
// classified an event (the future gap-repair reconciler).
//
// Dispatcher holds no per-event state; it is safe for concurrent use as
// long as the injected Sink is. The tail feeds events serially, so
// dispatch is called from one goroutine in practice.
type Dispatcher struct {
	sink       ingest.Sink
	disallow   DisallowFunc
	resolver   ChannelResolver
	permalink  Permalinker
	logSink    io.Writer
}

// DispatcherConfig bundles the seams NewDispatcher requires. Each is
// individually optional in the strict compile sense (nil is legal for
// several), but the wiring is expected to provide all of them in
// production. See field docs for degradation semantics.
type DispatcherConfig struct {
	// Sink receives the emitted ingest.Event values. Required — a nil
	// Sink makes the whole component pointless.
	Sink ingest.Sink
	// Disallow is consulted per event; nil admits every channel. In
	// production this is DisallowSource.DisallowFunc() so an operator
	// edit takes effect without restart.
	Disallow DisallowFunc
	// Resolver maps channel ID → Channel (with human-readable name).
	// Required — nil turns every dispatch into an error log line.
	Resolver ChannelResolver
	// Permalink builds the message permalink from (channelID, ts) per
	// D1. nil is legal: the emitted item carries an empty SourceRef,
	// the same graceful-absence rule mapping.go applies elsewhere.
	Permalink Permalinker
	// LogSink receives per-event diagnostic lines (resolver errors,
	// sink errors that dispatch chose to swallow). Defaults to
	// io.Discard when nil so callers do not have to inject one in
	// tests that do not assert on the log.
	LogSink io.Writer
}

// NewDispatcher validates the config and returns a Dispatcher.
func NewDispatcher(cfg DispatcherConfig) (*Dispatcher, error) {
	if cfg.Sink == nil {
		return nil, errors.New("slack: DispatcherConfig.Sink is required")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("slack: DispatcherConfig.Resolver is required")
	}
	log := cfg.LogSink
	if log == nil {
		log = io.Discard
	}
	return &Dispatcher{
		sink:      cfg.Sink,
		disallow:  cfg.Disallow,
		resolver:  cfg.Resolver,
		permalink: cfg.Permalink,
		logSink:   log,
	}, nil
}

// DispatchEvent classifies a raw socketmode envelope and dispatches it.
// Non-message envelopes and skipped subtypes silently no-op — a Slack
// tail sees plenty of both and neither should generate log noise. A
// sink error is returned so the caller (tail) can decide whether to
// keep going; in practice the tail logs and continues so a transient
// sink hiccup does not disconnect the WebSocket.
func (d *Dispatcher) DispatchEvent(ctx context.Context, ev socketmode.Event) error {
	c := Classify(ev, d.permalink)
	return d.DispatchClassified(ctx, c)
}

// DispatchClassified is the reconciler-friendly entry point. It runs
// the disallow + resolve + emit pipeline on a pre-classified event.
// Kept exported so the gap-repair reconciler task can build Classified
// values from conversations.history pages and reuse the exact
// disallow/emit semantics without going through Classify's
// socketmode-envelope path.
func (d *Dispatcher) DispatchClassified(ctx context.Context, c Classified) error {
	if c.Class == ClassIgnore {
		return nil
	}
	// Defense in depth #1: DM/MPDM never dispatches. Classify already
	// filters this, but the reconciler path can hand us a Classified
	// value that skipped Classify entirely (e.g. constructed directly
	// from a history payload) — repeat the guard here so the reconciler
	// cannot introduce a DM leak by forgetting to set Channel.Kind.
	if c.Channel.Kind.IsDM() {
		return nil
	}
	// Defense in depth #2: refuse events with an empty channel ID. The
	// external ID composes channel + ts; without a channel ID the item
	// would land under a bogus scope key.
	if c.Channel.ID == "" {
		return nil
	}
	// Disallow list. Consulted BEFORE conversations.info so an operator
	// exclusion saves the round trip.
	if d.disallow != nil && d.disallow(c.Channel.ID) {
		return nil
	}
	// Channel-name resolution. The Kind returned by the resolver is
	// AUTHORITATIVE — conversations.info booleans (is_channel, is_im,
	// is_mpim, is_private, is_group) are the source of truth. On
	// resolver failure we CANNOT trust the classifier-defaulted Kind
	// (channel_type absent on the raw payload defaults to
	// KindPublicChannel with KindDefinite=false); admitting such an
	// event would create a DM-leak vector, which PM review flagged as
	// a must-fix (MF1). Rule: on resolver error, drop unless the
	// classifier had a DEFINITIVE non-DM Kind.
	ch := c.Channel
	resolved, err := d.resolver.Resolve(ctx, c.Channel.ID)
	if err != nil {
		if !c.KindDefinite {
			fmt.Fprintf(d.logSink, "slack dispatch: drop event on channel %s: resolver failed and payload channel_type was absent (would risk DM leak): %v\n", c.Channel.ID, err)
			return nil
		}
		// KindDefinite && !DM (we already returned for DM above). Log
		// the resolver miss so operators see why channel name is empty.
		fmt.Fprintf(d.logSink, "slack dispatch: resolve channel %s: %v (proceeding with empty channel name)\n", c.Channel.ID, err)
	} else {
		if resolved.Kind != "" {
			ch.Kind = resolved.Kind
		}
		ch.Name = resolved.Name
		// Post-resolution DM guard: an operator error or Slack anomaly
		// that surfaces a DM here still drops.
		if ch.Kind.IsDM() {
			fmt.Fprintf(d.logSink, "slack dispatch: drop event on channel %s: resolver reported DM/MPDM container\n", c.Channel.ID)
			return nil
		}
	}

	var (
		event ingest.Event
		ok    bool
		mapErr error
	)
	switch c.Class {
	case ClassNew:
		event, ok, mapErr = MapNewMessage(ch, c.Message)
	case ClassEdit:
		event, ok, mapErr = MapEditedMessage(ch, c.Message)
	case ClassDelete:
		event, ok, mapErr = MapDeletedMessage(ch, c.DeletedTs)
	default:
		return nil
	}
	if mapErr != nil {
		fmt.Fprintf(d.logSink, "slack dispatch: map %v: %v\n", c.Class, mapErr)
		return nil
	}
	if !ok {
		return nil
	}
	if err := d.sink.Emit(ctx, event); err != nil {
		return fmt.Errorf("slack dispatch: sink emit: %w", err)
	}
	return nil
}

// Run consumes a stream of socketmode.Event values and dispatches each
// until events closes or ctx is cancelled. It is the tail's consumer:
// serve wires Tail.Events() into this method as the placeholder-drain
// replacement. A sink error from DispatchEvent is logged but does not
// terminate Run — the tail must keep running so subsequent events are
// not lost while a transient sink hiccup clears. Terminates when the
// events channel closes (Tail.Run's exit) or ctx cancels.
func (d *Dispatcher) Run(ctx context.Context, events <-chan socketmode.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			if err := d.DispatchEvent(ctx, ev); err != nil {
				// Errors from DispatchEvent already carry the
				// "slack dispatch:" prefix (see DispatchClassified's
				// sink.Emit wrap); log them as-is so the operator does
				// not see a doubled prefix.
				fmt.Fprintln(d.logSink, err.Error())
			}
		}
	}
}
