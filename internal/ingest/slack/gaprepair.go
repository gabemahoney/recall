package slack

// Gap-repair orchestration for the Slack tail
// (E13 t3.o7w.jy.it.8x).
//
// # What this file owns
//
// The GapRepairer ties tail.go (connect events), gapfetch.go
// (per-channel history), reconcile.go (edit/delete/new diff), and
// backfill.Marks (per-channel HWM store) together on every Socket
// Mode (re)connect:
//
//   1. Tail.OnConnect fires → GapRepairer.OnConnect signals the
//      buffer gate to start buffering live events (D4) and launches
//      a repair goroutine.
//   2. Repair goroutine enumerates eligible channels: every channel
//      with a stored HWM UNION every bot-visible channel lacking one
//      (amended D3).
//   3. Per channel: fetch newer-than-HWM history via GapFetcher,
//      reconcile against the store via Reconciler, and — only on
//      success — advance the channel's HWM to the newest ts in the
//      window (or, for an empty initial fetch, to the fetch's
//      wall-clock moment so subsequent reconnects do not repeatedly
//      re-scan the same bounded window).
//   4. When every channel finishes: drain the buffered live-event
//      slice in arrival order through Dispatcher.DispatchEvent, then
//      flip GapRepairComplete() to true (only if EVERY channel
//      repaired successfully — a single failure keeps the composite
//      health signal red until the next (re)connect's repair
//      succeeds). If ctx is cancelled during the drain (shutdown),
//      the remaining buffered events are dropped, the flag is never
//      flipped true (not even when the cancel lands during the last
//      dispatch), and `repairing` is left set; the next serve start's
//      first connect runs a fresh repair from the stored HWMs.
//
// # Buffering (D4)
//
// GapRepairer.Run replaces the previous serve wiring of
// Dispatcher.Run(ctx, tail.Events()). Run drains tail.Events into a
// slice while `repairing` is true and hands it to Dispatcher.
// DispatchEvent otherwise. The lock is held only across the
// buffer-append / flag-read — never across a dispatch call — so the
// hot path stays uncontended.
//
// The drain (finishRepair) is a snapshot-and-clear loop. Under the
// lock it takes the buffered slice and clears it; it then RELEASES
// the lock and dispatches that batch, so Run keeps appending (with
// `repairing` still true) to a fresh buffer meanwhile; then it
// re-takes the lock and repeats. Only when a snapshot under the lock
// finds the buffer empty does it clear `repairing` (and, after a
// successful pass with ctx still live, set gapComplete), in that same
// critical section.
// So no event that arrived during repair is dispatched by Run ahead
// of an earlier buffered one, and no event can slip between the last
// empty check and `repairing` going false.
//
// # Per-channel isolation
//
// A failing channel does NOT abort the pass: it is logged, its HWM
// is left untouched, and the pass proceeds. gapComplete stays false
// until a later (re)connect's repair completes with zero failures.
// This matches the ticket's "GapRepairComplete stays false while any
// channel remains failed".

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/slack-go/slack/socketmode"
)

// MarkStore is the narrow view of a per-channel HWM store the
// repairer depends on. backfill.Marks satisfies it via Get / Set /
// Snapshot; extracting it as an interface here breaks the import
// cycle that would otherwise arise from slack → backfill → slack
// (backfill types already reference slack.Channel). Tests inject a
// map-backed fake.
type MarkStore interface {
	// Get returns the HWM for channelID, or the zero time.Time when
	// the channel has no mark.
	Get(channelID string) time.Time
	// Set atomically advances the HWM for channelID; a ts moving the
	// mark backwards is rejected by the production implementation,
	// which is the invariant the repair pass relies on (a failed
	// reconcile MUST NOT be able to silently roll the mark forward
	// via a later fetch).
	Set(channelID string, ts time.Time) error
	// Snapshot returns a copy of every (channelID, ts) pair so the
	// repairer can enumerate channels with a stored HWM without
	// exposing internal locking.
	Snapshot() map[string]time.Time
}

// EligibleChannelLister enumerates the channels the bot can see on
// the workspace so the repairer knows which no-HWM channels should
// get a bounded initial fetch (amended D3).
//
// Production wiring reuses backfill.ExecChannelLister (slackdump
// subprocess); tests inject a slice-backed fake. Kept as an interface
// so the repair code has one source of truth and cmd/recall can pick
// a different implementation later (users.conversations via slack-go,
// for example) without touching gap-repair internals.
type EligibleChannelLister interface {
	List(ctx context.Context) ([]Channel, error)
}

// StaticChannelLister is a slice-backed EligibleChannelLister for
// tests and simple deployments. The zero value is a legal "no
// channels visible" lister.
type StaticChannelLister struct{ Channels []Channel }

// List satisfies EligibleChannelLister.
func (s StaticChannelLister) List(context.Context) ([]Channel, error) {
	// Return a fresh slice so callers cannot mutate the source.
	out := make([]Channel, len(s.Channels))
	copy(out, s.Channels)
	return out, nil
}

// GapRepairerConfig bundles the orchestrator's seams. All fields are
// required except LogSink (defaults to io.Discard) and Clock
// (defaults to time.Now).
type GapRepairerConfig struct {
	// Fetcher performs per-channel history reads. Required.
	Fetcher *GapFetcher
	// Reconciler diffs each channel's fetched window against the
	// store and dispatches events. Required.
	Reconciler *Reconciler
	// Marks is the per-channel HWM store. Required — the amended D3
	// rule "channels WITH a stored HWM → fetch from that mark" reads
	// it, and successful reconciles advance it. Production wires
	// *backfill.Marks; tests inject a map-backed fake through the
	// MarkStore interface.
	Marks MarkStore
	// Lister enumerates bot-visible channels so the repairer can
	// discover no-HWM channels. Required.
	Lister EligibleChannelLister
	// Dispatcher is where live events flow post-buffer-drain and
	// during steady state. Required.
	Dispatcher *Dispatcher
	// Clock is the time.Now seam. Nil → time.Now. Used to synthesise
	// an HWM for an empty initial-fetch channel so subsequent
	// reconnects do not re-scan the same bounded window.
	Clock func() time.Time
	// LogSink receives operator-facing per-channel diagnostic lines.
	// Nil → io.Discard.
	LogSink io.Writer
}

// GapRepairer is the orchestrator. Construct via NewGapRepairer;
// install its OnConnect on Tail.OnConnect and its Run in place of
// Dispatcher.Run(ctx, tail.Events()); once Tail.Run has returned,
// call Wait before closing the store.
type GapRepairer struct {
	fetcher    *GapFetcher
	reconciler *Reconciler
	marks      MarkStore
	lister     EligibleChannelLister
	dispatcher *Dispatcher
	clock      func() time.Time
	logSink    io.Writer

	// gapComplete backs GapRepairComplete(). Initial false — until
	// the first repair pass finishes clean, the composite health
	// signal is red. atomic.Bool for lock-free reads on the E14 hot
	// polling path.
	gapComplete atomic.Bool

	// mu guards `repairing` and the `buffered` slice. Held only for
	// short critical sections: append-one-event on the Run hot path,
	// snapshot-and-clear on the drain path.
	mu        sync.Mutex
	repairing bool
	buffered  []socketmode.Event

	// passes counts the repair goroutines OnConnect started that have
	// not yet returned; Wait blocks on it.
	passes sync.WaitGroup
}

// NewGapRepairer validates the config and returns a GapRepairer.
func NewGapRepairer(cfg GapRepairerConfig) (*GapRepairer, error) {
	if cfg.Fetcher == nil {
		return nil, errors.New("slack: GapRepairerConfig.Fetcher is required")
	}
	if cfg.Reconciler == nil {
		return nil, errors.New("slack: GapRepairerConfig.Reconciler is required")
	}
	if cfg.Marks == nil {
		return nil, errors.New("slack: GapRepairerConfig.Marks is required")
	}
	if cfg.Lister == nil {
		return nil, errors.New("slack: GapRepairerConfig.Lister is required")
	}
	if cfg.Dispatcher == nil {
		return nil, errors.New("slack: GapRepairerConfig.Dispatcher is required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	log := cfg.LogSink
	if log == nil {
		log = io.Discard
	}
	return &GapRepairer{
		fetcher:    cfg.Fetcher,
		reconciler: cfg.Reconciler,
		marks:      cfg.Marks,
		lister:     cfg.Lister,
		dispatcher: cfg.Dispatcher,
		clock:      clock,
		logSink:    log,
	}, nil
}

// GapRepairComplete satisfies HealthSignals. See health.go for the
// composite semantics.
func (r *GapRepairer) GapRepairComplete() bool {
	if r == nil {
		return false
	}
	return r.gapComplete.Load()
}

// OnConnect is the hook to install on Tail.OnConnect. It flips the
// repairing flag and gapComplete=false, then launches the repair
// goroutine so the tail's event-consumer goroutine can return
// immediately (the tail runs OnConnect synchronously on its event
// goroutine).
//
// Concurrency: if OnConnect fires while a prior repair is still
// running (a rapid disconnect/reconnect cycle), the new call short-
// circuits — the outstanding repair continues; it will drain the
// buffer and flip gapComplete based on its own outcome. A subsequent
// reconnect will trigger a fresh repair.
func (r *GapRepairer) OnConnect(ctx context.Context) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.repairing {
		// A prior repair is still in flight — do not start a second
		// one. The in-flight repair's outcome will govern gapComplete
		// for this connect cycle too. This is the "rapid reconnect
		// window" defensive case; steady state is one OnConnect per
		// connect.
		r.mu.Unlock()
		return
	}
	r.repairing = true
	r.gapComplete.Store(false)
	r.mu.Unlock()
	r.passes.Add(1)
	go func() {
		defer r.passes.Done()
		r.runRepair(ctx)
	}()
}

// Wait blocks until every repair pass OnConnect started has returned.
// A pass writes into the store, so serve waits here before closing
// it. Call Wait only after Tail.Run has returned: the tail calls
// OnConnect only from inside Run, so no pass can start during the
// wait. A pass stops early once its ctx (the tail's connection
// context) is cancelled.
func (r *GapRepairer) Wait() {
	if r == nil {
		return
	}
	r.passes.Wait()
}

// Run consumes tail events, buffering while a repair is in flight
// and dispatching otherwise. Replaces the previous
// Dispatcher.Run(ctx, tail.Events()) wiring — the repairer owns event
// routing so the D4 "no live event dispatched during repair" rule
// can be enforced.
//
// Terminates when events closes (Tail.Run's exit) or ctx cancels.
func (r *GapRepairer) Run(ctx context.Context, events <-chan socketmode.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			r.mu.Lock()
			if r.repairing {
				r.buffered = append(r.buffered, ev)
				r.mu.Unlock()
				continue
			}
			r.mu.Unlock()
			if err := r.dispatcher.DispatchEvent(ctx, ev); err != nil {
				fmt.Fprintln(r.logSink, err.Error())
			}
		}
	}
}

// runRepair is the actual per-(re)connect worker. Enumerates
// eligible channels, fetches + reconciles each, advances HWMs on
// success, drains the buffer, and flips gapComplete.
//
// A successful pass only records succeeded=true here; the deferred
// finishRepair flips gapComplete after the buffered live events have
// been dispatched, so GapRepairComplete() never reads true while the
// drain is still running.
func (r *GapRepairer) runRepair(ctx context.Context) {
	succeeded := false
	defer func() { r.finishRepair(ctx, succeeded) }()

	eligible, err := r.buildEligible(ctx)
	if err != nil {
		fmt.Fprintf(r.logSink, "slack gaprepair: enumerate eligible channels: %v\n", err)
		// An enumeration failure means we cannot know which channels
		// to repair. Treat as a repair failure so gapComplete stays
		// false and the composite health signal reports unhealthy
		// until a retry succeeds.
		r.markFailed()
		return
	}
	if len(eligible) == 0 {
		// Vacuously successful repair: zero eligible channels means
		// there is nothing to fetch/reconcile, so there is no way for
		// the repair to have failed. Flip gapComplete true so the
		// composite ingest-health signal can go green on workspaces
		// where the bot sees no channels yet (fresh install, bot
		// invited nowhere, or every visible channel is on the
		// disallow list). Without this the signal would be stuck red
		// forever, blocking any downstream E14 readiness check.
		// finishRepair still runs via defer to drain buffered live
		// events, flip gapComplete, and clear the repairing flag.
		fmt.Fprintln(r.logSink, "slack gaprepair: no eligible channels")
		succeeded = true
		return
	}

	allOK := true
	for _, ch := range eligible {
		if err := ctx.Err(); err != nil {
			// Shutdown during repair — do NOT declare success. Leave
			// gapComplete false so the next serve start's first
			// connect drives repair to completion before health goes
			// green.
			fmt.Fprintf(r.logSink, "slack gaprepair: cancelled: %v\n", err)
			r.markFailed()
			return
		}
		if err := r.repairChannel(ctx, ch); err != nil {
			// Per-channel isolation: log and keep going. HWM is left
			// at its prior value (repairChannel returns before the
			// advance on error), so a subsequent (re)connect's repair
			// re-attempts the same window.
			fmt.Fprintf(r.logSink, "slack gaprepair: channel %s: %v\n", ch.ID, err)
			allOK = false
		}
	}
	if allOK {
		succeeded = true
	} else {
		r.markFailed()
	}
}

// repairChannel handles one channel end-to-end: fetch, reconcile,
// advance HWM on success.
func (r *GapRepairer) repairChannel(ctx context.Context, ch Channel) error {
	hwm := r.marks.Get(ch.ID)
	fetchStart := r.clock().UTC()
	fr, err := r.fetcher.Fetch(ctx, ch.ID, hwm)
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}

	// Window bounds for the reconciler's delete pass. windowStart:
	// - if there was a HWM: hwm (strictly-greater on the fetch side,
	//   but the delete pass uses [start, end] inclusive; a stored item
	//   exactly at hwm is by definition already reconciled so cannot
	//   be a downtime delete — the closed-interval boundary is a
	//   micro-safe conservative choice).
	// - if bounded initial fetch: parse LowerBound if we can, else use
	//   the fetch start (a strict upper bound for the fetch window in
	//   time). Either way the store is expected to be empty for a
	//   never-before-seen channel, so the delete pass is a no-op.
	var windowStart time.Time
	if !hwm.IsZero() {
		windowStart = hwm
	} else if fr.LowerBound != "" {
		if t, perr := parseTs(fr.LowerBound); perr == nil {
			windowStart = t
		}
	}
	windowEnd := fetchStart
	if fr.Newest != "" {
		if t, perr := parseTs(fr.Newest); perr == nil && t.After(windowEnd) {
			windowEnd = t
		}
	}

	stats, err := r.reconciler.Reconcile(ctx, ch, fr.Messages, windowStart, windowEnd)
	if err != nil {
		return fmt.Errorf("reconcile: %w", err)
	}
	fmt.Fprintf(r.logSink,
		"slack gaprepair: channel %s: initial=%v new=%d edit=%d delete=%d skipped=%d truncated=%v\n",
		ch.ID, fr.InitialFetch, stats.New, stats.Edit, stats.Delete, stats.Skipped, fr.Truncated)

	// HWM advancement. Only advance on success (this branch runs
	// after both fetch and reconcile returned nil error). Use the
	// newest fetched ts when there is one; otherwise fall back to
	// the reconcile-time clock for an empty initial fetch so
	// subsequent reconnects do not repeatedly re-scan the same
	// bounded window. Note: backfill.Marks.Set rejects a ts that
	// would move the mark backwards, so a fallback earlier than the
	// existing HWM is a soft error rather than a silent history
	// re-open — safe.
	var newMark time.Time
	if fr.Newest != "" {
		if t, perr := parseTs(fr.Newest); perr == nil {
			newMark = t
		}
	}
	if newMark.IsZero() && fr.InitialFetch {
		newMark = fetchStart
	}
	if !newMark.IsZero() {
		if err := r.marks.Set(ch.ID, newMark); err != nil {
			return fmt.Errorf("advance HWM: %w", err)
		}
	}
	return nil
}

// buildEligible enumerates channels for the repair pass: every
// channel with a stored HWM, unioned with every bot-visible channel
// that lacks one. Sorted by channel ID so a deterministic order is
// available to tests without them having to sort themselves.
func (r *GapRepairer) buildEligible(ctx context.Context) ([]Channel, error) {
	visible, err := r.lister.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("lister: %w", err)
	}
	visibleByID := make(map[string]Channel, len(visible))
	for _, ch := range visible {
		if ch.ID == "" || ch.Kind.IsDM() {
			continue
		}
		visibleByID[ch.ID] = ch
	}
	// HWM channels — include even those not in `visible` (the bot
	// may have been removed from a channel but the store still holds
	// items for it; the reconciler's delete pass could rightly
	// tombstone anything that disappears, but the safer posture is
	// to fetch what we can and let a failed fetch surface via the
	// per-channel failure path).
	marks := r.marks.Snapshot()
	seen := make(map[string]struct{}, len(visibleByID)+len(marks))
	out := make([]Channel, 0, len(visibleByID)+len(marks))
	for id := range marks {
		if id == "" {
			continue
		}
		ch, ok := visibleByID[id]
		if !ok {
			// No visible-channel metadata: build a Channel with the
			// ID but LEAVE Kind empty. An empty Kind flows through
			// the reconciler → Classified{KindDefinite=false}, so
			// DispatchClassified drops the event if the resolver
			// also fails (the same defense-in-depth rule
			// dispatch.go applies to Socket Mode events with an
			// absent channel_type). Getting this wrong would risk
			// a channel converted to private/DM since the HWM was
			// written being (re)ingested under a defaulted public
			// kind. See reconcile.go's Kind→KindDefinite bridge.
			ch = Channel{ID: id}
		}
		out = append(out, ch)
		seen[id] = struct{}{}
	}
	for id, ch := range visibleByID {
		if _, dup := seen[id]; dup {
			continue
		}
		out = append(out, ch)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// finishRepair is the deferred drain-and-flip run at the end of
// runRepair. Under the lock: snapshot the buffered slice, clear it,
// release the lock, dispatch the snapshot, re-acquire, and loop until
// the snapshot is empty inside the same lock — then, if the pass
// succeeded, flip gapComplete true, and flip repairing to false. This
// preserves the D4 invariant: no event that arrived during repair is
// dispatched before every earlier-arriving event, and no event
// dispatched by the caller's live Run() interleaves with the drain
// (Run.append and finishRepair.snapshot share the same mutex).
//
// gapComplete is set in the same critical section that clears
// repairing, so a following OnConnect (which takes the lock, sees
// repairing=false and stores gapComplete=false) cannot be overwritten
// by this pass's late success. A drain cut short by ctx cancellation
// drops the remaining buffered events, so it never marks success.
// Success is also withheld when ctx is cancelled during the final
// dispatch: that event may not have been stored even though the
// buffer is empty.
func (r *GapRepairer) finishRepair(ctx context.Context, succeeded bool) {
	for {
		r.mu.Lock()
		if len(r.buffered) == 0 {
			if succeeded && ctx.Err() == nil {
				r.markSuccess()
			}
			r.repairing = false
			r.mu.Unlock()
			return
		}
		batch := r.buffered
		r.buffered = nil
		r.mu.Unlock()
		for _, ev := range batch {
			if ctx.Err() != nil {
				// Drop remaining buffered events on shutdown; the
				// tail will disconnect and the next serve start's
				// first connect will drive a fresh repair from
				// current HWMs, catching whatever we dropped here.
				return
			}
			if err := r.dispatcher.DispatchEvent(ctx, ev); err != nil {
				fmt.Fprintln(r.logSink, err.Error())
			}
		}
	}
}

// markSuccess flips gapComplete true. Called only from finishRepair,
// under r.mu, after every eligible channel repaired successfully AND
// the buffered live events have been drained with ctx still live.
func (r *GapRepairer) markSuccess() { r.gapComplete.Store(true) }

// markFailed keeps gapComplete false. Named for symmetry with
// markSuccess so the intent is legible at the call site.
func (r *GapRepairer) markFailed() { r.gapComplete.Store(false) }
