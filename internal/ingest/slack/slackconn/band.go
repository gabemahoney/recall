package slackconn

// The older band fallback: when thread_reread_window (D) is
// shorter than thread_horizon, the part of the horizon older than D,
// the band, is re-read the same way as the per-cycle pass re-reads the
// newest D, once per rescan_period. See the package comment's "Older band
// fallback" section for the rules; this file holds the band's steps.
//
// # Schedule
//
// The band rides the trailing rescan's per-conversation schedule
// (rescan.go): when a steady-state pass ends and the rescan is due, the
// band re-read is attached to the cursor (cursorState.Band) together
// with the rescan, and its steps run first, as further Fetch steps of
// the same cycle; the rescan's steps follow, and the rescan's last step
// reports CaughtUp and records the run in the schedule. A band re-read
// is therefore due exactly when the rescan is, and the connector runs
// none when it runs no rescan (both rescan settings zero) or when D is
// the whole horizon, so it then sends no request at all.
//
// Running the band before the rescan matters when D is shorter than
// rescan_window: the rescan re-delivers a new reply inside its window
// but moves no thread mark, so a band run after it would fetch that
// reply again. Run first, the band moves the mark, and the rescan's
// re-delivery is the only one, as it is for every message it reads.
//
// # Steps
//
// The band is a walk (walkState, of which it uses Oldest, Before, Done,
// TrackSince and Pending) over history in (Oldest, Before): Oldest is
// the start of the thread horizon when the band began and Before starts
// at the start of D, both exclusive like every walk's bounds, so the
// band and the steady-state pass of D == horizon read the same range
// between them. Each step is one history page, newest first, bounded by
// explicit `oldest` and `latest` (the next page's `latest` is the
// oldest ts of the page before), or one queued thread's replies (every
// conversations.replies page of it), as in history.go:
//
//   - a history page emits no message. Every top-level message in the
//     band is at or before the high-water mark once the pass that
//     precedes the band has ended (a pass reads back to the mark), so
//     recall has fetched it; a reply also sent to the channel is
//     delivered with its thread. The page queues each parent whose
//     latest_reply moved past its thread mark (replies after the mark),
//     or that has replies and no mark (all its replies: a message that
//     gained its first reply after it was fetched), exactly as the pass
//     queues a parent inside D. A parent whose latest_reply has not
//     moved costs no conversations.replies request;
//   - a thread step is the pass's (fetchThread): it emits the replies
//     newer than the mark and returns the root's new mark, so per-root
//     thread state moves as it does on the per-cycle path, after the
//     step's replies are stored.
//
// The band sends no presence report and promises no general edit detection.
// Channel-broadcast replies and threads revisited by a resumed band can be
// re-delivered; changed text is then applied as an edit. Reply-findability
// timings assume cycles fit their interval; see
// docs/architecture/ingester-slack-history.md#older-band-fallback.
// Its history paging ends when Slack says it has no more by both
// has_more and next_cursor (T1's completeness rule), or when a page
// with more to read holds no message inside its bounds, so the walk
// always moves.
//
// A step that still fails after permitted Reader failover, or whose page
// core could not store, leaves the stored cursor where it was, so the step
// is done again in a later
// cycle, after that cycle's pass, whatever the schedule says; the
// runner's per-conversation isolation keeps it from blocking any other
// conversation. Every request goes through the counted, paced Client.

import (
	"context"
	"net/url"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// bandEnabled reports whether the connector re-reads the band: it runs
// a trailing rescan, whose schedule the band rides, and D is shorter
// than the horizon.
func (c *Connector) bandEnabled() bool {
	return c.rescanEnabled() && c.reread < c.horizon
}

// startBand begins a band re-read at now (see the file comment), or
// returns nil when the connector re-reads no band.
func (c *Connector) startBand(now time.Time) *walkState {
	if !c.bandEnabled() {
		return nil
	}
	track := formatTS(now.Add(-c.horizon))
	return &walkState{
		Oldest:     track,
		Before:     formatTS(now.Add(-c.reread)),
		TrackSince: track,
	}
}

// bandStep runs the next step of the band re-read in st (see the file
// comment) and returns its page. When the band is done it leaves the
// cursor; the step reports CaughtUp only when no rescan follows it.
func (c *Connector) bandStep(ctx context.Context, route *conversationRoute, conversationID string, st cursorState, now time.Time) (ingest.FetchResult, error) {
	b := st.Band
	var res ingest.FetchResult
	switch {
	case len(b.Pending) > 0:
		msgs, mark, err := c.fetchThread(ctx, route, conversationID, b, b.Pending[0], now)
		if err != nil {
			return ingest.FetchResult{}, err
		}
		b.Pending = b.Pending[1:]
		res.Messages = msgs
		if mark != nil {
			res.ThreadMarks = []ingest.ThreadMark{*mark}
		}
	case !b.Done:
		if err := c.bandHistoryPage(ctx, route, conversationID, b); err != nil {
			return ingest.FetchResult{}, err
		}
	}
	if b.Done && len(b.Pending) == 0 {
		st.Band = nil
		res.CaughtUp = st.Rescan == nil
	}
	var err error
	if res.Cursor, err = encodeCursor(st); err != nil {
		return ingest.FetchResult{}, err
	}
	return res, nil
}

// bandHistoryPage reads the band's next history page, queues the
// threads whose replies it must fetch and moves the band's bound past
// the page, or sets Done. It emits nothing (see the file comment).
func (c *Connector) bandHistoryPage(ctx context.Context, route *conversationRoute, conversationID string, b *walkState) error {
	params := url.Values{
		"channel": {conversationID},
		"oldest":  {b.Oldest},
		"latest":  {b.Before},
		"limit":   {strconv.Itoa(historyPageLimit)},
	}
	var ans historyAnswer
	if err := c.exchange(ctx, route, MethodConversationsHistory, func(r *reader) error {
		ans = historyAnswer{}
		return c.callReader(ctx, r, MethodConversationsHistory, params, &ans)
	}); err != nil {
		return err
	}
	oldest, before := tsMicros(b.Oldest), tsMicros(b.Before)

	// Parse and bound the page first: a ts that does not parse fails the
	// page before anything is queued, and a message outside the requested
	// bounds (which Slack does not send) is ignored, so the walk always
	// moves.
	var (
		parents []apiMessage
		minTS   = before
		lo, hi  int64
	)
	for _, m := range ans.Messages {
		ts, ok := parseSlackTS(m.TS)
		if !ok {
			return malformedTS(MethodConversationsHistory)
		}
		if ts.micros <= oldest || ts.micros >= before {
			continue
		}
		if ts.micros < minTS {
			minTS = ts.micros
		}
		if !m.isParent() {
			continue
		}
		parents = append(parents, m)
		if lo == 0 || ts.micros < lo {
			lo = ts.micros
		}
		if ts.micros > hi {
			hi = ts.micros
		}
	}

	if len(parents) > 0 {
		marks, err := c.marks(ctx, conversationID, time.UnixMicro(lo), time.UnixMicro(hi))
		if err != nil {
			return err
		}
		for _, m := range parents {
			mark, ok := marks[m.TS]
			if !ok {
				// Replies and no mark: all its replies.
				b.Pending = append(b.Pending, pendingThread{Root: m.TS, LatestReply: m.LatestReply})
				continue
			}
			latest, known := parseSlackTS(m.LatestReply)
			if known && latest.micros <= mark.LatestReplyTime.UnixMicro() {
				continue // no new reply: no replies request
			}
			b.Pending = append(b.Pending, pendingThread{Root: m.TS, After: mark.LatestReplyID, LatestReply: m.LatestReply})
		}
	}

	// Slack says it has more to send when either signal says so.
	more := ans.HasMore || ans.ResponseMetadata.NextCursor != ""
	if !more || minTS >= before {
		b.Done = true
	} else {
		b.Before = formatTS(time.UnixMicro(minTS))
	}
	return nil
}
