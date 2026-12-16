package slackconn

// The trailing rescan: edits and deletes of messages
// and thread replies inside rescan_window. See the package comment's
// "Trailing rescan" section for the rules; this file holds the schedule,
// the rescan's part of the cursor and its steps.
//
// # Steps
//
// A rescan is part of a conversation's walk sequence (history.go): it
// is attached to the cursor when a steady-state pass ends and the
// rescan is due, and every later Fetch of the same cycle is one step of
// it, until it is done and Fetch reports CaughtUp. With D shorter than
// the thread horizon, the band re-read (band.go) is attached with
// it and its steps run first; the rescan's own steps are unchanged. A
// step is one rescan history page, or one tracked thread's replies
// (every conversations.replies page of it). Each step re-delivers every
// message it read that the connector does not skip, so core's raw-text
// hash rule decides edits, and reports presence (ingest.PresenceReport)
// for the range it read completely, so core deletes what is gone:
//
//   - history pages read [From, Until) newest first, bounded by explicit
//     `oldest` and `latest` like every walk, never depending on the
//     order of the messages in a page. A page that leaves more to read
//     covers [its oldest ts, its `latest`) completely; it reports the
//     whole seconds of that span as a top-level range (the next page
//     re-reads the part second below them), so every reported bound
//     sits on a whole second, as core's precision rule asks
//     (ingest.PresenceReport). The last page (has_more false and no
//     next_cursor) reports down to From. A page that says there is more
//     but holds no message inside its bounds ends the history pass and
//     reports nothing: [From, its `latest`) was not read, so it is left
//     for the next rescan, and its deletes wait until then;
//   - when the history is read, the threads to rescan are listed: every
//     root with thread state whose latest fetched reply is at or after
//     From (parents older than the window included), and every thread
//     parent the history pages found, each only when the root is inside
//     the thread horizon. Each thread's replies in [From, Until) are
//     read whole and reported as that root's thread range; a thread
//     Slack no longer has (thread_not_found) is an empty range. A
//     thread whose paging ends early (more to read, by has_more or
//     next_cursor, but no fresh cursor) reports nothing.
//
// Until is the rescan's start minus rescanLag, on a whole second, so a
// message posted after a page was read (Slack's clock a little behind
// recall's, or a message reaching history late) is never inside a range
// the page reports. Every range is the bound the rescan asked Slack for,
// fixed when the rescan began, never the time a report is applied.
//
// A step that fails (an error, a gate refusal, a page core could not
// store) leaves the stored cursor where it was, so that step reports
// nothing and is done again in a later cycle; the rescan is done only
// when its last step's page is stored. Its schedule is in memory: a
// rescan is due once per rescan_period per conversation, measured from
// the start of the last rescan that ended, and the first after the
// process starts is due at the first steady-state pass.

import (
	"context"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// rescanLag is how far before the rescan's start its ranges end (see the
// file comment). Messages newer than that are recall's newest, which
// the per-cycle pass reads, and the next rescan covers them.
const rescanLag = time.Minute

// rescanState is the rescan in progress, in the conversation's cursor.
// Every time is a ts with six fractional digits (formatTS).
type rescanState struct {
	// Started is the clock's reading when the rescan began: the
	// schedule's mark once it ends.
	Started string `json:"started"`
	// From is the first instant of the rescan's ranges: the start of
	// rescan_window, rounded up to a whole second.
	From string `json:"from"`
	// Until is the exclusive end of the rescan's ranges, on a whole
	// second (see rescanLag).
	Until string `json:"until"`
	// TrackSince is the start of the thread horizon when the rescan
	// began: only roots at or after it are rescanned.
	TrackSince string `json:"track_since"`
	// Before is the exclusive upper bound of the next history page.
	Before string `json:"before"`
	// HistoryDone reports that history down to From has been read and
	// the threads to rescan are listed in Threads.
	HistoryDone bool `json:"history_done,omitempty"`
	// Threads are roots (ts): while the history is read, the thread
	// parents it found; once it is done, every root still to rescan, in
	// ascending ts order.
	Threads []string `json:"threads,omitempty"`
}

// schedule is a periodic schedule per conversation, in memory: the
// start of the last run of each conversation that ended. It is not
// safe for concurrent use; the connector guards it with its mutex.
type schedule struct {
	period time.Duration
	last   map[string]time.Time
}

func newSchedule(period time.Duration) *schedule {
	return &schedule{period: period, last: map[string]time.Time{}}
}

// due reports whether a run of id is due at now: none has ended since
// the schedule was made, or the last one started at least a period ago.
// A schedule with no period is never due.
func (s *schedule) due(id string, now time.Time) bool {
	if s.period <= 0 {
		return false
	}
	last, ok := s.last[id]
	return !ok || now.Sub(last) >= s.period
}

// ran records a run of id that started at started and has ended.
func (s *schedule) ran(id string, started time.Time) {
	if prev, ok := s.last[id]; !ok || started.After(prev) {
		s.last[id] = started
	}
}

// rescanEnabled reports whether the connector runs a trailing rescan.
func (c *Connector) rescanEnabled() bool { return c.rescanWindow > 0 && c.rescanPeriod > 0 }

// rescanDue reports whether conversationID's rescan is due at now.
func (c *Connector) rescanDue(conversationID string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rescans.due(conversationID, now)
}

// rescanRan records that conversationID's rescan begun at started has
// ended.
func (c *Connector) rescanRan(conversationID string, started time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rescans.ran(conversationID, started)
}

// walkEnded records that conversationID's walk ended in this cycle.
func (c *Connector) walkEnded(conversationID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.walked[conversationID] = c.cycle
}

// walkedThisCycle reports whether conversationID's walk ended in this
// cycle, so its next Fetch of the cycle continues a rescan in progress
// rather than starting another walk.
func (c *Connector) walkedThisCycle(conversationID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.walked[conversationID]
	return ok && at == c.cycle
}

// startRescan begins a rescan at now (see rescanState).
func (c *Connector) startRescan(now time.Time) *rescanState {
	from := ceilSecond(now.Add(-c.rescanWindow))
	until := now.Add(-rescanLag).Truncate(time.Second)
	rs := &rescanState{
		Started:    formatTS(now),
		From:       formatTS(from),
		Until:      formatTS(until),
		TrackSince: formatTS(now.Add(-c.horizon)),
		Before:     formatTS(until),
	}
	if !until.After(from) {
		// A window shorter than the lag: nothing to read.
		rs.HistoryDone = true
	}
	return rs
}

// ceilSecond rounds t up to a whole second.
func ceilSecond(t time.Time) time.Time {
	f := t.Truncate(time.Second)
	if f.Before(t) {
		f = f.Add(time.Second)
	}
	return f
}

// microsTime is the UTC time of a unix microsecond count.
func microsTime(us int64) time.Time { return time.UnixMicro(us).UTC() }

// rescanStep runs the next step of the rescan in st (see the file
// comment) and returns its page. The rescan's last step reports
// CaughtUp and ends it.
func (c *Connector) rescanStep(ctx context.Context, route *conversationRoute, conversationID string, st cursorState) (ingest.FetchResult, error) {
	rs := st.Rescan
	var res ingest.FetchResult
	switch {
	case !rs.HistoryDone:
		msgs, report, err := c.rescanHistoryPage(ctx, route, conversationID, rs)
		if err != nil {
			return ingest.FetchResult{}, err
		}
		res.Messages = msgs
		if report != nil {
			res.Presence = append(res.Presence, *report)
		}
		if rs.HistoryDone {
			if err := c.listRescanThreads(ctx, conversationID, rs); err != nil {
				return ingest.FetchResult{}, err
			}
		}
	case len(rs.Threads) > 0:
		msgs, report, err := c.rescanThread(ctx, route, conversationID, rs, rs.Threads[0])
		if err != nil {
			return ingest.FetchResult{}, err
		}
		rs.Threads = rs.Threads[1:]
		res.Messages = msgs
		if report != nil {
			res.Presence = append(res.Presence, *report)
		}
	}
	if rs.HistoryDone && len(rs.Threads) == 0 {
		// Recorded now, before the page is stored: should the page fail,
		// the stored cursor still holds the rescan, which a later cycle
		// finishes whatever the schedule says.
		c.rescanRan(conversationID, microsTime(tsMicros(rs.Started)))
		st.Rescan = nil
		res.CaughtUp = true
	}
	var err error
	if res.Cursor, err = encodeCursor(st); err != nil {
		return ingest.FetchResult{}, err
	}
	return res, nil
}

// rescanHistoryPage reads the rescan's next history page, returns every
// message it does not skip (re-delivered whether or not recall holds
// it), queues the thread parents inside the horizon and returns the
// top-level presence of the whole seconds it read completely (nil when
// it read none). It moves Before past the page, or sets HistoryDone:
// when Slack has no more to send (reported down to From), or when it
// has more but the page holds no message inside the bounds (nothing
// reported, see the file comment).
func (c *Connector) rescanHistoryPage(ctx context.Context, route *conversationRoute, conversationID string, rs *rescanState) ([]ingest.Message, *ingest.PresenceReport, error) {
	from, before := tsMicros(rs.From), tsMicros(rs.Before)
	params := url.Values{
		"channel": {conversationID},
		"oldest":  {formatTS(microsTime(from - 1))},
		"latest":  {rs.Before},
		"limit":   {strconv.Itoa(historyPageLimit)},
	}
	var ans historyAnswer
	if err := c.exchange(ctx, route, MethodConversationsHistory, func(r *reader) error {
		ans = historyAnswer{}
		return c.callReader(ctx, r, MethodConversationsHistory, params, &ans)
	}); err != nil {
		return nil, nil, err
	}
	trackSince := tsMicros(rs.TrackSince)
	var (
		out     []ingest.Message
		present []string
		minTS   = before
	)
	for _, m := range ans.Messages {
		ts, ok := parseSlackTS(m.TS)
		if !ok {
			return nil, nil, malformedTS(MethodConversationsHistory)
		}
		if ts.micros < from || ts.micros >= before {
			continue // outside the bounds asked for: Slack sends none
		}
		if ts.micros < minTS {
			minTS = ts.micros
		}
		msg, ok, err := c.mapMessage(ctx, MethodConversationsHistory, conversationID, m)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			out = append(out, msg)
			if !m.isReply() {
				present = append(present, msg.ID)
			}
		}
		// A parent's replies are rescanned whether or not the parent
		// itself is skipped (a deleted parent Slack keeps as a
		// tombstone for its replies).
		if m.isParent() && ts.micros >= trackSince {
			rs.Threads = append(rs.Threads, m.TS)
		}
	}

	// Slack says it has more to send when either signal says so; only an
	// answer with neither proves [From, Before) was read whole.
	more := ans.HasMore || ans.ResponseMetadata.NextCursor != ""
	var lo int64
	switch {
	case !more:
		rs.HistoryDone = true
		lo = from
	case minTS >= before:
		// More to read, but no message of the page lies inside the
		// bounds, so there is nothing to move Before to. The history pass
		// ends here and [From, Before) is left unreported: it was not
		// read, so none of its items may be deleted. The next rescan
		// reads it again. Ending the pass, not failing the step, keeps
		// the rescan from sticking on this page.
		rs.HistoryDone = true
		lo = before
	default:
		// [minTS, before) was read completely. Report its whole seconds;
		// the next page re-reads the part second below them. A page
		// whose messages all share Before's last second reports nothing
		// and the walk moves to minTS, so it always moves.
		if s := ceilSecond(microsTime(minTS)).UnixMicro(); s < before {
			lo = s
			rs.Before = formatTS(microsTime(s))
		} else {
			lo = before
			rs.Before = formatTS(microsTime(minTS))
		}
	}
	if lo >= before {
		return out, nil, nil
	}
	return out, &ingest.PresenceReport{
		ConversationID: conversationID,
		From:           microsTime(lo),
		To:             microsTime(before).Add(-time.Nanosecond),
		Present:        present,
	}, nil
}

// listRescanThreads replaces rs.Threads, once the history is read, with
// every root to rescan: the parents the history pages found and every
// root with thread state, inside the horizon, whose latest fetched reply
// is at or after From; without repeats, in ascending ts order.
func (c *Connector) listRescanThreads(ctx context.Context, conversationID string, rs *rescanState) error {
	from, until := tsMicros(rs.From), tsMicros(rs.Until)
	roots := map[int64]string{}
	for _, r := range rs.Threads {
		if ts, ok := parseSlackTS(r); ok {
			roots[ts.micros] = r
		}
	}
	if until > from {
		marks, err := c.marks(ctx, conversationID, microsTime(tsMicros(rs.TrackSince)), microsTime(until))
		if err != nil {
			return err
		}
		for _, m := range marks {
			if m.LatestReplyTime.UnixMicro() < from {
				continue // no reply inside the window
			}
			ts, ok := parseSlackTS(m.RootID)
			if !ok || ts.micros < tsMicros(rs.TrackSince) {
				continue
			}
			if _, dup := roots[ts.micros]; !dup {
				roots[ts.micros] = m.RootID
			}
		}
	}
	keys := make([]int64, 0, len(roots))
	for k := range roots {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	rs.Threads = rs.Threads[:0]
	for _, k := range keys {
		rs.Threads = append(rs.Threads, roots[k])
	}
	return nil
}

// rescanThread reads the replies of one root inside [From, Until), every
// conversations.replies page of it (the root, which heads every page,
// dropped; a reply repeated across pages counted once), and returns
// every reply it does not skip and the thread's presence: nil when the
// paging ended before the last page. A thread Slack no longer has
// (thread_not_found) is read whole and empty.
func (c *Connector) rescanThread(ctx context.Context, route *conversationRoute, conversationID string, rs *rescanState, rootRaw string) ([]ingest.Message, *ingest.PresenceReport, error) {
	var messages []ingest.Message
	var presence *ingest.PresenceReport
	err := c.exchange(ctx, route, MethodConversationsReplies, func(r *reader) error {
		var err error
		messages, presence, err = c.rescanThreadAttempt(ctx, r, conversationID, rs, rootRaw)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return messages, presence, nil
}

// A restarted exchange starts with no partial replies or presence evidence.
func (c *Connector) rescanThreadAttempt(ctx context.Context, r *reader, conversationID string, rs *rescanState, rootRaw string) ([]ingest.Message, *ingest.PresenceReport, error) {
	root, ok := parseSlackTS(rootRaw)
	if !ok {
		return nil, nil, &ingest.Error{Class: ingest.ClassInternal, Detail: "stored cursor names a malformed thread root"}
	}
	from, until := tsMicros(rs.From), tsMicros(rs.Until)
	params := url.Values{
		"channel": {conversationID},
		"ts":      {root.raw},
		"oldest":  {formatTS(microsTime(from - 1))},
		"latest":  {rs.Until},
		"limit":   {strconv.Itoa(repliesPageLimit)},
	}
	var (
		out     []ingest.Message
		present []string
		seen    = map[int64]bool{}
		prev    string
		whole   bool
	)
	for {
		var ans historyAnswer
		if err := c.callReader(ctx, r, MethodConversationsReplies, params, &ans); err != nil {
			var api *APIError
			if errors.As(err, &api) && api.Code == codeThreadNotFound {
				out, present, whole = nil, nil, true
				break
			}
			return nil, nil, err
		}
		for _, m := range ans.Messages {
			ts, ok := parseSlackTS(m.TS)
			if !ok {
				return nil, nil, malformedTS(MethodConversationsReplies)
			}
			if ts.micros == root.micros || ts.micros < from || ts.micros >= until || seen[ts.micros] {
				continue
			}
			seen[ts.micros] = true
			if m.ThreadTS == "" || m.ThreadTS == m.TS {
				m.ThreadTS = root.raw
			}
			msg, ok, err := c.mapMessage(ctx, MethodConversationsReplies, conversationID, m)
			if err != nil {
				return nil, nil, err
			}
			if ok {
				out = append(out, msg)
				present = append(present, msg.ID)
			}
		}
		// The thread is read whole only when Slack signals no more by
		// both has_more and next_cursor; more without a fresh cursor
		// ends the paging early, and the thread reports nothing.
		next := ans.ResponseMetadata.NextCursor
		if !ans.HasMore && next == "" {
			whole = true
			break
		}
		if next == "" || next == prev {
			break
		}
		prev = next
		params.Set("cursor", next)
	}
	if !whole {
		return out, nil, nil
	}
	return out, &ingest.PresenceReport{
		ConversationID: conversationID,
		ThreadRootID:   root.raw,
		From:           microsTime(from),
		To:             microsTime(until).Add(-time.Nanosecond),
		Present:        present,
	}, nil
}
