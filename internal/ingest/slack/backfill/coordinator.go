package backfill

// Backfill coordinator: iterate channels, consult the disallow list,
// run the subprocess driver per channel, walk the export tree, and
// advance the HWM ONLY after a channel fully parses and enqueues.
//
// # Where this fits
//
// The coordinator is the top-level Run() for one backfill pass.
// cmd/recall/serve.go builds one during cold-start wiring (behind
// serve.Runtime.MaybeColdStartBackfill so no store import leaks into
// cmd/) and calls Run once. No other surface — CLI subcommand, MCP
// tool, REST route — reaches the coordinator, by design; the ticket's
// acceptance criterion is explicit that no runtime backfill API exists.
//
// # Seams (why every dependency is an interface / function)
//
//   - Runner (exec.go): so tests never spawn slackdump.
//   - ChannelLister: so tests hand a fixed slice and the real Slack
//     API client can be dropped in later without touching this file.
//     A minimal "no channels" stub is provided (StubChannelLister) so
//     cmd/recall can wire the coordinator today even before the API
//     client lands.
//   - DisallowSource (from internal/ingest/slack, Task 3 component):
//     the same authoritative operator disallow list the tail consults.
//   - Sink (ingest.Sink): the core-provided receiver — coordinator
//     never touches the store directly (SR-2.1).
//   - Marks: the persisted HWM.
//
// The construction seam matches the existing ingester.New shape: a
// Config struct with named fields, one constructor that validates.
//
// # Per-channel failure isolation
//
// A failure exporting or walking one channel does not stop the pass.
// The coordinator records the error, leaves that channel's mark alone,
// and moves on to the next. This matches the "partial failure leaves
// prior successful state untouched" invariant from Task 1 (staging is
// per-channel; marks advance per channel).
//
// The pass-level Run returns nil unless the CTX itself is done. Errors
// for individual channels are aggregated onto Result.ChannelErrors so
// the caller can log them — treating them as fatal would let one
// unhealthy channel (private-only, archived, permission mismatch) block
// backfill for every other channel indefinitely.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// ChannelLister is the seam the coordinator uses to discover which
// channels the bot token can see. A real implementation would call
// conversations.list; tests hand back a fixed slice; a Slack-API-less
// deployment can wire StubChannelLister to get a coordinator that
// exports nothing.
type ChannelLister interface {
	List(ctx context.Context) ([]slack.Channel, error)
}

// StubChannelLister returns a fixed slice. Two production uses:
//
//   - Cold-start wiring in cmd/recall/serve.go BEFORE a Slack API
//     client is landed. Wiring with an empty StubChannelLister makes
//     the coordinator a no-op so the rest of the cold-start plumbing
//     (zero-source-items check, IngestSink construction, mark file
//     creation) is still exercised on every fresh state directory.
//   - Operator-scoped backfill in tests where the caller wants to name
//     the exact channels to walk.
type StubChannelLister struct {
	Channels []slack.Channel
}

// List returns the configured slice. A nil slice returns a nil slice —
// the coordinator treats that as "no channels", which is the correct
// no-op behaviour.
func (s StubChannelLister) List(context.Context) ([]slack.Channel, error) {
	if s.Channels == nil {
		return nil, nil
	}
	out := make([]slack.Channel, len(s.Channels))
	copy(out, s.Channels)
	return out, nil
}

// Config wires the coordinator. All required fields are validated at
// construction; optional fields are documented per-field.
type Config struct {
	// Runner exports one channel per call. Required.
	Runner Runner
	// Lister enumerates channels visible to the bot. Required; use
	// StubChannelLister when no real API client is wired.
	Lister ChannelLister
	// Disallow, when non-nil, is consulted at the START of every pass
	// (Snapshot) to skip channels before slackdump is spawned. Nil
	// means "no disallow" — every listed channel is exported.
	Disallow *slack.DisallowSource
	// Marks is the persisted per-channel HWM store. Required.
	Marks *Marks
	// Sink receives ingest events. Required. The coordinator wraps it
	// as an EmitFunc per WalkExport call; the same sink is reused
	// across channels because event emission carries source+external_id
	// keys that never collide across channels.
	Sink ingest.Sink
}

// Coordinator drives one backfill pass.
type Coordinator struct {
	cfg Config
}

// NewCoordinator validates the config. Missing required fields fail at
// wiring time so the cold-start check does not surface a config bug on
// the first fresh state directory.
func NewCoordinator(cfg Config) (*Coordinator, error) {
	if cfg.Runner == nil {
		return nil, errors.New("backfill.NewCoordinator: Runner is required")
	}
	if cfg.Lister == nil {
		return nil, errors.New("backfill.NewCoordinator: Lister is required")
	}
	if cfg.Marks == nil {
		return nil, errors.New("backfill.NewCoordinator: Marks is required")
	}
	if cfg.Sink == nil {
		return nil, errors.New("backfill.NewCoordinator: Sink is required")
	}
	return &Coordinator{cfg: cfg}, nil
}

// ChannelOutcome is the per-channel bookkeeping the caller can log or
// assert on. Skipped and error outcomes are distinguished so a "channel
// on the disallow list" reads differently from "channel failed to
// export" in an operator's log stream.
type ChannelOutcome struct {
	ChannelID       string
	Skipped         bool // disallow-listed
	Exported        bool // slackdump ran to completion for this channel
	Walked          bool // WalkExport returned nil
	Advanced        bool // HWM advanced (LatestTs > prior mark)
	NewMark         time.Time
	MessagesEmitted int
	Err             error // non-nil ⇒ mark was NOT advanced
}

// Result summarises one Coordinator.Run.
type Result struct {
	ChannelsListed  int
	ChannelsSkipped int
	ChannelsWalked  int
	Outcomes        []ChannelOutcome
}

// Run performs one backfill pass. It:
//
//  1. Snapshots the disallow list ONCE at the top of the pass so a
//     mid-pass edit does not flip a channel from allowed to skipped
//     between two of its export chunks. (The disallow file is re-read
//     at the next pass; that is the entire freshness story per
//     internal/ingest/slack/disallow.go.)
//  2. Lists channels via the seam.
//  3. For each channel, in listing order:
//     a. If disallowed, record a skipped outcome and continue.
//     b. Otherwise run the exporter into its own per-channel staging.
//     c. Walk the export with the persisted mark as the lower bound.
//     d. On clean walk with non-zero LatestTs, advance the mark
//     atomically.
//  4. Returns nil unless ctx itself was cancelled. Per-channel errors
//     live on Result.Outcomes[i].Err.
func (c *Coordinator) Run(ctx context.Context) (Result, error) {
	if c == nil {
		return Result{}, errors.New("backfill.Coordinator.Run: nil coordinator")
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	var disallow *slack.Set
	if c.cfg.Disallow != nil {
		snap, err := c.cfg.Disallow.Snapshot()
		if err != nil {
			// Refuse the pass rather than silently admit every channel:
			// an unreadable disallow file is a real operator problem;
			// admitting everything could exfiltrate a channel the
			// operator explicitly named. The coordinator returning an
			// error propagates up to cmd/recall which logs via the
			// standard warn() path.
			return Result{}, fmt.Errorf("backfill.Coordinator.Run: disallow snapshot: %w", err)
		}
		disallow = snap
	}

	channels, err := c.cfg.Lister.List(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("backfill.Coordinator.Run: list channels: %w", err)
	}
	res := Result{ChannelsListed: len(channels)}

	for _, ch := range channels {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		outcome := ChannelOutcome{ChannelID: ch.ID}

		// Disallow check goes BEFORE the exporter. Spawning slackdump
		// for a channel we intend to discard would still fetch history
		// through the token — the operator's "recall must never see
		// this channel" instruction has to be honored at the earliest
		// possible seam.
		if disallow != nil && disallow.Contains(ch.ID) {
			outcome.Skipped = true
			res.ChannelsSkipped++
			res.Outcomes = append(res.Outcomes, outcome)
			continue
		}

		// DM/MPDM guard belt-and-suspenders: the mapping refuses to
		// emit for these anyway, but running a full slackdump export
		// for a DM would be wasted work.
		if ch.Kind.IsDM() {
			outcome.Skipped = true
			res.ChannelsSkipped++
			res.Outcomes = append(res.Outcomes, outcome)
			continue
		}

		exp, exErr := c.cfg.Runner.Export(ctx, ch.ID)
		if exErr != nil {
			outcome.Err = exErr
			res.Outcomes = append(res.Outcomes, outcome)
			continue
		}
		outcome.Exported = true

		mark := c.cfg.Marks.Get(ch.ID)
		emit := func(ctx context.Context, ev ingest.Event) error {
			return c.cfg.Sink.Emit(ctx, ev)
		}
		walkRes, walkErr := WalkExport(ctx, exp.Root, ch, mark, emit)
		outcome.MessagesEmitted = walkRes.MessagesEmitted
		if walkErr != nil {
			outcome.Err = walkErr
			res.Outcomes = append(res.Outcomes, outcome)
			continue
		}
		outcome.Walked = true
		res.ChannelsWalked++

		// Advance the mark ONLY after both export and walk succeeded.
		// A zero LatestTs (nothing emitted this pass) leaves the mark
		// untouched — see Marks.Set for the zero-ts / backwards-move
		// guards.
		if !walkRes.LatestTs.IsZero() && walkRes.LatestTs.After(mark) {
			if err := c.cfg.Marks.Set(ch.ID, walkRes.LatestTs); err != nil {
				outcome.Err = fmt.Errorf("advance mark: %w", err)
				res.Outcomes = append(res.Outcomes, outcome)
				continue
			}
			outcome.Advanced = true
			outcome.NewMark = walkRes.LatestTs
		}
		res.Outcomes = append(res.Outcomes, outcome)
	}
	return res, nil
}
