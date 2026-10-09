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
//      a repair goroutine (or, with a pass already running, records
//      a pending reconnect; see Pass lifecycle).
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
//      succeeds).
//
// # Pass lifecycle
//
// The ctx a pass runs on is the one the tail hands OnConnect: the
// context of the tail's current SocketConnection. Shutdown cancels
// it, and so does a reconnect through the tail's supervisor (a new
// SocketConnection), but slack-go's own reconnects inside one
// SocketConnection (after a Slack `disconnect` request, a ping
// timeout or an unexpected close) do not: each fires OnConnect again
// with the same, still-live ctx. So a pass learns of a reconnect from
// the pending reconnect below, never from ctx alone. One repair
// goroutine runs at a time; under the lock (see GapRepairer.mu) a
// pass ends in one of three ways:
//
//   - Hand-over (b.xbc). An OnConnect that arrives while a pass runs,
//     during its repair or its drain, records its ctx as the pending
//     reconnect (the latest one wins; after a slack-go reconnect it
//     is the ctx the pass already runs on) and stores
//     gapComplete=false. The running pass never marks success while a
//     reconnect is pending: it checks once its repair is done and
//     before each drained event, and on seeing one it stops and the
//     same goroutine starts a fresh pass on the pending ctx. `repairing`
//     stays true and the undrained buffer stays in place, so the
//     fresh pass drains it, in arrival order, once it has repaired
//     the new gap.
//   - Connection gone (b.6eo). ctx is cancelled and no reconnect is
//     pending: a supervisor reconnect that has not connected yet, or
//     shutdown. The pass clears `repairing`, so the next
//     OnConnect starts a fresh pass, and does not mark
//     success (not even when the cancel lands during the last
//     dispatch, since the closed connection opened a gap no
//     pass has fetched yet). The undrained buffer is KEPT:
//     Run keeps appending behind it (see Buffering) and the next
//     pass drains all of it once it has repaired. Little is appended
//     meanwhile: the tail's backlog from the old connection and
//     connection-lifecycle events, since Slack events flow only on a
//     connection and every connection, slack-go's own redials
//     included, fires OnConnect (starting the next pass) before its
//     first Slack event reaches Run (see Tail.observeEvent). On
//     shutdown no next pass comes and the buffer is discarded with
//     the process; the next serve start's first pass refetches what
//     it can from the stored HWMs (live dispatch never advances an
//     HWM). Keeping it rather than dropping it matters for
//     reconnects: gap repair cannot recover an edit or delete of a
//     message older than the HWM (docs/architecture/ingester.md
//     §4.8).
//   - Done. ctx is live, no reconnect is pending, the buffer is
//     empty: clear `repairing` and, if every channel repaired, set
//     gapComplete. A pass can end this way while slack-go redials,
//     since that leaves ctx live: TailConnected stays false until the
//     redial connects, and the redial's OnConnect then clears
//     gapComplete and starts the pass that covers the new gap.
//
// The pass decides between these under the lock, before each drained
// event, never during one: a buffered event whose dispatch is under
// way when ctx is cancelled is not cut short but finishes, within
// drainDispatchTimeout, before the pass hands over or ends. So a
// reconnect during the drain loses none of the buffer, and a shutdown
// loses only the events not yet popped (see finishRepair).
//
// So gapComplete turns true only after a pass that started after the
// latest connect repaired every channel and drained the buffer with
// its ctx live.
//
// # Buffering (D4)
//
// GapRepairer.Run replaces the previous serve wiring of
// Dispatcher.Run(ctx, tail.Events()). Run appends each event from
// tail.Events to the buffered slice while a pass is running or the
// buffer is non-empty, and hands it to Dispatcher.DispatchEvent
// otherwise. The lock is held only across the buffer-append /
// flag-read — never across a dispatch call — so the hot path stays
// uncontended.
//
// The drain (finishRepair) takes one event at a time: under the lock
// it checks for a pending reconnect and a cancelled ctx, then pops
// the oldest buffered event; it RELEASES the lock and dispatches it
// (detached from ctx's cancellation, bounded by drainDispatchTimeout),
// so Run keeps appending meanwhile; then it re-takes the lock and
// repeats. Only when it finds the buffer empty under the lock does it
// clear `repairing` (and set gapComplete), in that same critical
// section. So no buffered event is dispatched ahead of an earlier
// one, by the drain or by Run, no event can slip between the last
// empty check and `repairing` going false, and Run's own dispatch
// never interleaves with a drain.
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

	// mu guards `repairing`, `pending` and the `buffered` slice. Held
	// only for short critical sections: append-one-event on the Run
	// hot path, start-or-record in OnConnect, and pop-one-event or
	// end-the-pass on the drain path. See the file comment, Pass
	// lifecycle.
	mu sync.Mutex
	// repairing is true while the repair goroutine runs a pass,
	// including the passes it runs after a hand-over.
	repairing bool
	// pending is the connection ctx of the latest OnConnect that
	// arrived while a pass was running; nil when none.
	pending context.Context
	// buffered holds, in arrival order, the live events Run received
	// while a pass was running or while earlier ones were still
	// buffered.
	buffered []socketmode.Event

	// passes counts the repair goroutines OnConnect started that have
	// not yet returned; Wait blocks on it. A goroutine runs every pass
	// handed over to it before it returns.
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

// OnConnect is the hook to install on Tail.OnConnect. ctx is the
// tail's connection context: a new one after a supervisor reconnect,
// the one already in use after a slack-go reconnect (see the file
// comment, Pass lifecycle). OnConnect stores gapComplete=false, since the
// gap before this connect is not repaired yet, and makes sure a pass
// that starts after this connect will run on ctx. It never blocks:
// the tail runs OnConnect synchronously on its event goroutine.
//
// With no pass running, it sets `repairing` and launches the repair
// goroutine on ctx. With a pass running (a reconnect during its
// repair or its drain), it records ctx as the pending reconnect,
// replacing any earlier one; the running pass then hands over to a
// fresh pass on ctx instead of marking success. One fresh pass covers
// every reconnect recorded meanwhile, since each pass fetches every
// channel from its stored HWM. See the file comment, Pass lifecycle.
func (r *GapRepairer) OnConnect(ctx context.Context) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gapComplete.Store(false)
	if r.repairing {
		r.pending = ctx
		return
	}
	r.repairing = true
	r.passes.Add(1)
	go r.repairLoop(ctx)
}

// repairLoop is the repair goroutine. It runs a pass on ctx (runRepair,
// then finishRepair), then, for as long as a pass ends by handing over
// to a pending reconnect, a fresh pass on that reconnect's ctx.
// Running the handed-over passes here keeps them inside the passes
// count OnConnect added, so Wait covers them without a passes.Add that
// could race Wait.
func (r *GapRepairer) repairLoop(ctx context.Context) {
	defer r.passes.Done()
	for {
		succeeded := r.runRepair(ctx)
		if ctx = r.finishRepair(ctx, succeeded); ctx == nil {
			return
		}
	}
}

// Wait blocks until every repair pass OnConnect started has returned,
// including the passes handed over to a reconnect. A pass writes into
// the store, so serve waits here before closing it. Call Wait only
// after Tail.Run has returned: the tail calls OnConnect only from
// inside Run, so no repair goroutine starts and no reconnect is
// recorded during the wait (a reconnect recorded earlier runs on the
// goroutine already counted). A pass stops early once its ctx (the
// tail's connection context) is cancelled, and Tail.Run cancels
// every connection context before it returns; a buffered event whose
// dispatch is under way then finishes first, within
// drainDispatchTimeout.
func (r *GapRepairer) Wait() {
	if r == nil {
		return
	}
	r.passes.Wait()
}

// Run consumes tail events, buffering while a repair is in flight or
// earlier events are still buffered, and dispatching otherwise.
// Replaces the previous Dispatcher.Run(ctx, tail.Events()) wiring —
// the repairer owns event routing so the D4 "no live event
// dispatched during repair" rule can be enforced.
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
			if r.repairing || len(r.buffered) > 0 {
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

// runRepair is the repair half of one pass: enumerates eligible
// channels, fetches + reconciles each, and advances HWMs on success.
// It reports whether every channel repaired.
//
// A successful pass only reports true here; finishRepair, which
// repairLoop runs next, flips gapComplete after the buffered live
// events have been dispatched, so GapRepairComplete() never reads
// true while the drain is still running.
func (r *GapRepairer) runRepair(ctx context.Context) bool {
	eligible, err := r.buildEligible(ctx)
	if err != nil {
		fmt.Fprintf(r.logSink, "slack gaprepair: enumerate eligible channels: %v\n", err)
		// An enumeration failure means we cannot know which channels
		// to repair. Treat as a repair failure so gapComplete stays
		// false and the composite health signal reports unhealthy
		// until a retry succeeds.
		r.markFailed()
		return false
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
		// finishRepair still runs next to drain buffered live events
		// and end the pass.
		fmt.Fprintln(r.logSink, "slack gaprepair: no eligible channels")
		return true
	}

	allOK := true
	for _, ch := range eligible {
		if err := ctx.Err(); err != nil {
			// The connection ended (a supervisor reconnect or shutdown)
			// during repair — do NOT declare success. gapComplete stays
			// false until the next connect's pass, here or after the
			// next serve start, repairs from the HWMs this pass left.
			fmt.Fprintf(r.logSink, "slack gaprepair: cancelled: %v\n", err)
			r.markFailed()
			return false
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
	if !allOK {
		r.markFailed()
	}
	return allOK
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

// finishRepair is the drain-and-end half of a pass, run after
// runRepair. It returns the ctx of the pass to run next, or nil. Each
// round takes the lock and, in this order:
//
//   - a reconnect is pending: take it (clear `pending`) and return its
//     ctx, leaving `repairing` set and the buffer in place for the
//     next pass. No success: this pass did not cover that connect.
//   - ctx is cancelled (the connection is gone and no reconnect is
//     pending yet, or shutdown): clear `repairing` and return nil,
//     leaving the buffer for the next pass. No success, not even with
//     the buffer empty when the cancel landed during the last
//     dispatch: the closed connection opened a gap no pass has
//     fetched yet.
//   - the buffer is empty: set gapComplete if the pass succeeded,
//     clear `repairing`, return nil.
//   - otherwise pop the oldest buffered event, release the lock,
//     dispatch it (dispatchBuffered), and go round again.
//
// This preserves the D4 invariant: no buffered event is dispatched
// before an earlier-arriving one, and no event dispatched by Run
// interleaves with the drain (Run's append and the drain's pop share
// the mutex, and Run buffers while `repairing` is set or the buffer
// is non-empty). The dispatch of a popped event is not cut short when
// ctx is cancelled: it runs to completion, bounded by
// drainDispatchTimeout, and the next round's checks then hand over or
// stop. So a reconnect or shutdown during the drain costs at most
// that bound in delay, not the event in flight.
//
// gapComplete is set in the same critical section that clears
// repairing, after seeing no pending reconnect, so an OnConnect
// (which takes the lock and stores gapComplete=false) cannot be
// overwritten by this pass's late success.
func (r *GapRepairer) finishRepair(ctx context.Context, succeeded bool) context.Context {
	for {
		r.mu.Lock()
		if next := r.pending; next != nil {
			r.pending = nil
			r.mu.Unlock()
			fmt.Fprintln(r.logSink, "slack gaprepair: reconnected during the repair pass; repairing again")
			return next
		}
		if ctx.Err() != nil {
			r.repairing = false
			left := len(r.buffered)
			r.mu.Unlock()
			if left > 0 {
				fmt.Fprintf(r.logSink, "slack gaprepair: connection closed during the repair pass; %d buffered live events wait for the next pass\n", left)
			}
			return nil
		}
		if len(r.buffered) == 0 {
			if succeeded {
				r.markSuccess()
			}
			r.repairing = false
			r.buffered = nil
			r.mu.Unlock()
			return nil
		}
		ev := r.buffered[0]
		r.buffered[0] = socketmode.Event{} // release the popped event's payload
		r.buffered = r.buffered[1:]
		r.mu.Unlock()
		r.dispatchBuffered(ctx, ev)
	}
}

// drainDispatchTimeout bounds the dispatch of one buffered live event
// by finishRepair (dispatchBuffered). The dispatch makes at most one
// Slack Web API call, a conversations.info lookup on a resolver cache
// miss, plus a local store write that waits at most store.BusyTimeout
// (5 s) for SQLite's write lock. 10 s matches SlackWorkspaceProbeTimeout
// in cmd/recall, the bound serve already puts on a single Web API call
// through the same bot-token client, and keeps the wait for a drain
// that a shutdown interrupts well inside serve's 30 s shutdown grace.
const drainDispatchTimeout = 10 * time.Second

// dispatchBuffered dispatches one event popped from the buffer, on a
// ctx detached from ctx's cancellation: the connection closing (a
// supervisor reconnect or shutdown) while the event is in flight does
// not cut it short. The buffer is kept across reconnects so that its
// events are not lost (file comment, Pass lifecycle); cutting short
// the one in flight would lose it all the same, since with a
// cancelled ctx the channel lookup fails, which drops an event whose
// payload lacks the channel type, or the store write fails.
//
// drainDispatchTimeout bounds the dispatch instead, from the moment it
// starts and whether or not ctx is cancelled meanwhile, so a hung
// Slack call cannot hold up the drain, a hand-over or Wait for longer
// than that. A dispatch that runs out of time fails like any other
// dispatch error: logged, not retried. finishRepair checks ctx under
// the lock once the dispatch returns, so a cancelled ctx still stops
// the drain before the next event.
func (r *GapRepairer) dispatchBuffered(ctx context.Context, ev socketmode.Event) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainDispatchTimeout)
	defer cancel()
	if err := r.dispatcher.DispatchEvent(dctx, ev); err != nil {
		fmt.Fprintln(r.logSink, err.Error())
	}
}

// markSuccess flips gapComplete true. Called only from finishRepair,
// under r.mu, after every eligible channel repaired successfully AND
// the buffered live events have been drained with ctx still live and
// no reconnect pending.
func (r *GapRepairer) markSuccess() { r.gapComplete.Store(true) }

// markFailed keeps gapComplete false. Named for symmetry with
// markSuccess so the intent is legible at the call site.
func (r *GapRepairer) markFailed() { r.gapComplete.Store(false) }
