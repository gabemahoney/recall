package slackconn

// Channel history: the full-history backfill, the per-cycle re-read of
// the newest D, per-root thread state and the horizon gap. See the
// package comment's "History and threads" section for
// the rules; this file holds the cursor and the walk.
//
// # The walk
//
// Both the backfill and every steady-state pass are one walk: history
// pages over a time range, newest first, each bounded by explicit
// `oldest` and `latest` (never Slack's paging cursor, which need not
// survive a restart): the next page's `latest` is the oldest ts of the
// page before. The walk never depends on the order of the messages in a
// page. Each history message is mapped and emitted by the rules below;
// each thread parent that needs its replies fetched is queued, and each
// queued thread is fetched whole by one later Fetch (all its
// conversations.replies pages, whose root heads every page and is
// dropped). Every Fetch is therefore one history page or one thread.
// The walk's state (range, next bound, queued threads, the newest ts it
// saw) is the conversation's cursor, stored by the runner after the
// page's messages, so a restart resumes the walk with no gap; a page
// that was stored but whose cursor was not is fetched again, and core's
// idempotency stores nothing twice.

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// Page sizes the connector asks for. Slack recommends at most 200; the
// server may return fewer.
const (
	historyPageLimit = 200
	repliesPageLimit = 200
)

// latestMargin is added to the clock's reading for a request's `latest`
// bound, so a message posted at the current instant (or a little ahead
// of recall's clock) is inside it. Nothing is lost either way: what is
// not read this cycle is newer than the high-water mark and the marks,
// so the next cycle reads it.
const latestMargin = time.Minute

// cursorVersion is the version of the cursor's JSON.
const cursorVersion = 1

// cursorState is the opaque per-conversation cursor (JSON).
type cursorState struct {
	V int `json:"v"`
	// Steady reports that the backfill is complete: every walk from now
	// on is a steady-state pass.
	Steady bool `json:"steady,omitempty"`
	// HWM is the conversation's high-water mark: the newest ts of a
	// history message (a top-level message or a reply also sent to the
	// channel, skipped ones included) recall has fetched, committed when
	// a walk ends. Empty: none yet.
	HWM string `json:"hwm,omitempty"`
	// Walk is the walk in progress, or nil.
	Walk *walkState `json:"walk,omitempty"`
	// Rescan is the trailing rescan in progress (rescan.go), or nil.
	// It is set only on a conversation whose backfill is complete, when
	// a steady-state pass ends.
	Rescan *rescanState `json:"rescan,omitempty"`
	// Band is the band re-read in progress (band.go), or nil: a walk
	// over the part of the thread horizon older than D, set with Rescan
	// when D is shorter than the horizon and run before it.
	Band *walkState `json:"band,omitempty"`
}

// walkState is one walk in progress.
type walkState struct {
	// Oldest is the exclusive lower ts bound of every history page:
	// "0" for full history.
	Oldest string `json:"oldest"`
	// Before is the exclusive upper ts bound of the next history page.
	Before string `json:"before"`
	// Done reports that history down to Oldest has been read.
	Done bool `json:"done,omitempty"`
	// NewHWM is the newest history ts this walk fetched that is newer
	// than HWM; it becomes HWM when the walk ends.
	NewHWM string `json:"new_hwm,omitempty"`
	// ThreadsSince (steady passes only) is the start of the re-read
	// window D: an already-fetched parent at or after it whose latest
	// reply moved past its mark has its new replies fetched.
	ThreadsSince string `json:"threads_since,omitempty"`
	// TrackSince is the start of the thread-reply horizon when the walk
	// began: only roots at or after it get a thread mark, and the marks
	// of older roots are pruned when the walk ends.
	TrackSince string `json:"track_since"`
	// Pending are the threads whose replies are still to fetch, in
	// order.
	Pending []pendingThread `json:"pending,omitempty"`
}

// pendingThread is one queued thread fetch.
type pendingThread struct {
	// Root is the root's ts.
	Root string `json:"root"`
	// After is the ts after which replies are fetched: the root's mark,
	// or "" for every reply.
	After string `json:"after,omitempty"`
	// LatestReply is the parent's latest_reply as history reported it
	// when the thread was queued, or "" when it reported none. A thread
	// whose fetch returns no reply up to it (the replies were deleted,
	// or the thread is gone) is marked at it, so it is fetched again
	// only when latest_reply moves (see fetchThread).
	LatestReply string `json:"latest_reply,omitempty"`
}

func decodeCursor(raw string) (cursorState, error) {
	if raw == "" {
		return cursorState{V: cursorVersion}, nil
	}
	var st cursorState
	if err := json.Unmarshal([]byte(raw), &st); err != nil || st.V != cursorVersion {
		return cursorState{}, &ingest.Error{Class: ingest.ClassInternal, Detail: "stored cursor is not this connector's"}
	}
	return st, nil
}

func encodeCursor(st cursorState) (string, error) {
	b, err := json.Marshal(st)
	if err != nil {
		return "", &ingest.Error{Class: ingest.ClassInternal, Detail: "encoding the cursor failed", Err: err}
	}
	return string(b), nil
}

// historyAnswer is the part of a conversations.history or
// conversations.replies answer the connector reads.
type historyAnswer struct {
	Messages         []apiMessage `json:"messages"`
	HasMore          bool         `json:"has_more"`
	ResponseMetadata struct {
		NextCursor string `json:"next_cursor"`
	} `json:"response_metadata"`
}

// Fetch returns the next step of a conversation's walk: one history
// page, or one queued thread's replies (see the package comment). An
// empty cursor starts the full-history backfill; a cursor whose
// backfill is complete starts a steady-state pass when no walk is in
// progress. CaughtUp is reported when a walk ends, unless a trailing
// rescan follows it (rescan.go): a steady-state pass that ends while a
// rescan is due, or while the cursor holds one in progress, hands over
// to the rescan, whose steps the following Fetch calls of the cycle
// run, and the rescan's last step reports CaughtUp. With D shorter than
// the horizon the rescan is preceded by the band re-read (band.go),
// started with it and run the same way.
func (c *Connector) Fetch(ctx context.Context, conversationID, cursor string) (ingest.FetchResult, error) {
	r, err := c.selectReader(ctx, conversationID, true, "", nil, nil, false)
	if err != nil {
		return ingest.FetchResult{}, err
	}
	route := &conversationRoute{subject: conversationID, current: r}
	st, err := decodeCursor(cursor)
	if err != nil {
		return ingest.FetchResult{}, err
	}
	now := c.clock.Now()
	if st.Walk == nil && (st.Band != nil || st.Rescan != nil) && c.walkedThisCycle(conversationID) {
		if st.Band != nil {
			return c.bandStep(ctx, route, conversationID, st, now)
		}
		return c.rescanStep(ctx, route, conversationID, st)
	}
	if st.Walk == nil {
		if st.Steady && c.threadState() == nil {
			return ingest.FetchResult{}, &ingest.Error{Class: ingest.ClassInternal, Detail: "thread state is not available"}
		}
		st.Walk = c.startWalk(st, now)
	}
	var res ingest.FetchResult
	w := st.Walk
	switch {
	case len(w.Pending) > 0:
		msgs, mark, err := c.fetchThread(ctx, route, conversationID, w, w.Pending[0], now)
		if err != nil {
			return ingest.FetchResult{}, err
		}
		w.Pending = w.Pending[1:]
		res.Messages = msgs
		if mark != nil {
			res.ThreadMarks = []ingest.ThreadMark{*mark}
		}
	case !w.Done:
		msgs, err := c.historyPage(ctx, route, conversationID, &st)
		if err != nil {
			return ingest.FetchResult{}, err
		}
		res.Messages = msgs
	}
	if w.Done && len(w.Pending) == 0 {
		if tsMicros(w.NewHWM) > tsMicros(st.HWM) {
			st.HWM = w.NewHWM
		}
		res.PruneThreadsBefore = time.UnixMicro(tsMicros(w.TrackSince)).UTC()
		steadyPass := st.Steady
		st.Walk = nil
		st.Steady = true
		res.CaughtUp = true
		c.walkEnded(conversationID)
		switch {
		case !steadyPass:
			// The backfill's end: CaughtUp ends the backfill, and the
			// first rescan follows the first steady-state pass.
		case !c.rescanEnabled():
			st.Rescan, st.Band = nil, nil
		default:
			if !c.bandEnabled() {
				// D is the whole horizon: no band, even one a cursor
				// written under a shorter D still holds.
				st.Band = nil
			}
			if st.Rescan == nil && st.Band == nil && c.rescanDue(conversationID, now) {
				st.Rescan = c.startRescan(now)
				st.Band = c.startBand(now)
			}
			if st.Rescan != nil || st.Band != nil {
				res.CaughtUp = false
			}
		}
	}
	if res.Cursor, err = encodeCursor(st); err != nil {
		return ingest.FetchResult{}, err
	}
	return res, nil
}

// startWalk begins a walk at now: the full history for a backfill; for
// a steady-state pass, the newest D, extended back to the high-water
// mark when that is older (catch-up after downtime), so every message
// newer than the mark is read.
func (c *Connector) startWalk(st cursorState, now time.Time) *walkState {
	w := &walkState{
		Oldest:     "0",
		Before:     formatTS(now.Add(latestMargin)),
		TrackSince: formatTS(now.Add(-c.horizon)),
	}
	if st.Steady {
		since := now.Add(-c.reread)
		w.ThreadsSince = formatTS(since)
		w.Oldest = w.ThreadsSince
		if st.HWM == "" {
			w.Oldest = "0"
		} else if tsMicros(st.HWM) < since.UnixMicro() {
			w.Oldest = st.HWM
		}
	}
	return w
}

// historyPage reads the walk's next history page, maps and returns the
// messages it emits, queues the threads whose replies it must fetch and
// moves the walk's bound past the page.
func (c *Connector) historyPage(ctx context.Context, route *conversationRoute, conversationID string, st *cursorState) ([]ingest.Message, error) {
	w := st.Walk
	params := url.Values{
		"channel": {conversationID},
		"oldest":  {w.Oldest},
		"latest":  {w.Before},
		"limit":   {strconv.Itoa(historyPageLimit)},
	}
	var ans historyAnswer
	if err := c.exchange(ctx, route, MethodConversationsHistory, func(r *reader) error {
		ans = historyAnswer{}
		return c.callReader(ctx, r, MethodConversationsHistory, params, &ans)
	}); err != nil {
		return nil, err
	}
	oldest, before := tsMicros(w.Oldest), tsMicros(w.Before)
	hwm := tsMicros(st.HWM)
	threadsSince := tsMicros(w.ThreadsSince)

	// Parse and bound the page first: a ts that does not parse fails
	// the page before anything is emitted, and a message outside the
	// requested bounds (which Slack does not send) is ignored, so the
	// walk always moves.
	type entry struct {
		m  apiMessage
		ts slackTS
	}
	page := make([]entry, 0, len(ans.Messages))
	minTS := before
	for _, m := range ans.Messages {
		ts, ok := parseSlackTS(m.TS)
		if !ok {
			return nil, malformedTS(MethodConversationsHistory)
		}
		if ts.micros <= oldest || ts.micros >= before {
			continue
		}
		page = append(page, entry{m, ts})
		if ts.micros < minTS {
			minTS = ts.micros
		}
	}

	// The marks of the already-fetched parents in the window whose
	// replies may have moved.
	var marks map[string]ingest.ThreadMark
	if st.Steady {
		var lo, hi int64
		for _, e := range page {
			if e.m.isParent() && e.ts.micros <= hwm && e.ts.micros >= threadsSince {
				if lo == 0 || e.ts.micros < lo {
					lo = e.ts.micros
				}
				if e.ts.micros > hi {
					hi = e.ts.micros
				}
			}
		}
		if hi > 0 {
			var err error
			if marks, err = c.marks(ctx, conversationID, time.UnixMicro(lo), time.UnixMicro(hi)); err != nil {
				return nil, err
			}
		}
	}

	var out []ingest.Message
	for _, e := range page {
		m, ts := e.m, e.ts
		isNew := ts.micros > hwm
		if isNew && ts.micros > tsMicros(w.NewHWM) {
			w.NewHWM = m.TS
		}
		if m.isReply() {
			// A reply also sent to the channel. A backfill emits it here
			// as well as with its thread (core stores it once). A pass
			// emits it here only when it is new and its root is not in
			// the window, whose threads the pass follows itself.
			emit := !st.Steady
			if st.Steady && isNew {
				root, ok := parseSlackTS(m.ThreadTS)
				if !ok {
					return nil, malformedTS(MethodConversationsHistory)
				}
				if root.micros < threadsSince {
					fetched, err := c.replyFetched(ctx, conversationID, root, ts)
					if err != nil {
						return nil, err
					}
					emit = !fetched
				}
			}
			if emit {
				msg, ok, err := c.mapMessage(ctx, MethodConversationsHistory, conversationID, m)
				if err != nil {
					return nil, err
				}
				if ok {
					out = append(out, msg)
				}
			}
			continue
		}
		if isNew {
			msg, ok, err := c.mapMessage(ctx, MethodConversationsHistory, conversationID, m)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, msg)
			}
		}
		if !m.isParent() {
			continue
		}
		switch {
		case isNew:
			// A parent recall had not fetched (every parent during the
			// backfill): all its replies, whatever its age.
			w.Pending = append(w.Pending, pendingThread{Root: m.TS, LatestReply: m.LatestReply})
		case ts.micros >= threadsSince:
			// An already-fetched parent inside D (which New keeps inside
			// the horizon, both bounds taken from one clock reading): only
			// replies newer than its mark, and only when its latest reply
			// moved past it.
			mark, ok := marks[m.TS]
			if !ok {
				w.Pending = append(w.Pending, pendingThread{Root: m.TS, LatestReply: m.LatestReply})
				continue
			}
			latest, known := parseSlackTS(m.LatestReply)
			if known && latest.micros <= mark.LatestReplyTime.UnixMicro() {
				continue // no new reply: no replies request
			}
			w.Pending = append(w.Pending, pendingThread{Root: m.TS, After: mark.LatestReplyID, LatestReply: m.LatestReply})
		}
		// An already-fetched parent older than D is not followed here:
		// inside the horizon the band re-read follows it once per
		// rescan_period (band.go); beyond it, the horizon gap.
	}
	if !ans.HasMore || minTS >= before {
		w.Done = true
	} else {
		w.Before = formatTS(time.UnixMicro(minTS))
	}
	return out, nil
}

// fetchThread fetches the replies of one queued thread newer than its
// After, every conversations.replies page of it, and returns the
// replies to emit and the root's new mark, for a root inside the
// horizon (nil otherwise, or when the mark would not move): the newest
// reply fetched, skipped ones included. Slack's paging cursor is used
// only within one Reader attempt; failover restarts the whole exchange.
//
// When the fetch read the whole thread and found no reply as new as
// the parent's latest_reply (the replies after the mark were deleted
// while history still reports latest_reply), or Slack no longer has the
// thread (thread_not_found), the mark is latest_reply instead, so the
// parent is fetched again only when latest_reply moves rather than on
// every pass. No reply up to latest_reply exists to be stored, so the
// mark still passes no reply recall could store. A latest_reply after
// the request's `latest` bound (recall's clock behind Slack's) is not
// used: replies up to it were not asked for.
func (c *Connector) fetchThread(ctx context.Context, route *conversationRoute, conversationID string, w *walkState, p pendingThread, now time.Time) ([]ingest.Message, *ingest.ThreadMark, error) {
	var messages []ingest.Message
	var mark *ingest.ThreadMark
	err := c.exchange(ctx, route, MethodConversationsReplies, func(r *reader) error {
		var err error
		messages, mark, err = c.fetchThreadAttempt(ctx, r, conversationID, w, p, now)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return messages, mark, nil
}

// Every attempt owns its paging cursor, replies, deduplication and mark.
func (c *Connector) fetchThreadAttempt(ctx context.Context, r *reader, conversationID string, w *walkState, p pendingThread, now time.Time) ([]ingest.Message, *ingest.ThreadMark, error) {
	root, ok := parseSlackTS(p.Root)
	if !ok {
		return nil, nil, &ingest.Error{Class: ingest.ClassInternal, Detail: "stored cursor names a malformed thread root"}
	}
	after := root
	if p.After != "" {
		if after, ok = parseSlackTS(p.After); !ok {
			return nil, nil, &ingest.Error{Class: ingest.ClassInternal, Detail: "stored cursor names a malformed thread mark"}
		}
	}
	latestBound := now.Add(latestMargin)
	params := url.Values{
		"channel": {conversationID},
		"ts":      {p.Root},
		"oldest":  {after.raw},
		"latest":  {formatTS(latestBound)},
		"limit":   {strconv.Itoa(repliesPageLimit)},
	}
	var (
		out    []ingest.Message
		newest = after
		seen   = map[int64]bool{}
		prev   string
		// whole reports that every reply in (after, latestBound] was
		// read: the last page said there is no more, or the thread is
		// gone.
		whole bool
	)
	for {
		var ans historyAnswer
		if err := c.callReader(ctx, r, MethodConversationsReplies, params, &ans); err != nil {
			var api *APIError
			if errors.As(err, &api) && api.Code == codeThreadNotFound {
				out, newest, whole = nil, after, true
				break
			}
			return nil, nil, err
		}
		for _, m := range ans.Messages {
			ts, ok := parseSlackTS(m.TS)
			if !ok {
				return nil, nil, malformedTS(MethodConversationsReplies)
			}
			// The root heads every page; replies at or before the mark
			// were fetched before.
			if ts.micros == root.micros || ts.micros <= after.micros || seen[ts.micros] {
				continue
			}
			seen[ts.micros] = true
			if ts.micros > newest.micros {
				newest = ts
			}
			if m.ThreadTS == "" || m.ThreadTS == m.TS {
				m.ThreadTS = p.Root
			}
			msg, ok, err := c.mapMessage(ctx, MethodConversationsReplies, conversationID, m)
			if err != nil {
				return nil, nil, err
			}
			if ok {
				out = append(out, msg)
			}
		}
		next := ans.ResponseMetadata.NextCursor
		if !ans.HasMore {
			whole = true
			break
		}
		if next == "" || next == prev {
			break
		}
		prev = next
		params.Set("cursor", next)
	}
	if root.micros < tsMicros(w.TrackSince) {
		return out, nil, nil
	}
	if whole {
		if lr, ok := parseSlackTS(p.LatestReply); ok && lr.micros > newest.micros && lr.micros <= latestBound.UnixMicro() {
			newest = lr
		}
	}
	if newest.micros == after.micros {
		return out, nil, nil
	}
	return out, &ingest.ThreadMark{
		RootID:          p.Root,
		RootTime:        root.time(),
		LatestReplyID:   newest.raw,
		LatestReplyTime: newest.time(),
	}, nil
}

// codeThreadNotFound is Slack's answer for a thread that no longer
// exists (its root was deleted).
const codeThreadNotFound = "thread_not_found"

// marks returns the stored marks of the conversation's roots in [from,
// to], by root ts.
func (c *Connector) marks(ctx context.Context, conversationID string, from, to time.Time) (map[string]ingest.ThreadMark, error) {
	ts := c.threadState()
	if ts == nil {
		return nil, &ingest.Error{Class: ingest.ClassInternal, Detail: "thread state is not available"}
	}
	list, err := ts.ThreadMarks(ctx, conversationID, from, to)
	if err != nil {
		return nil, &ingest.Error{Class: ingest.ClassInternal, Detail: "reading thread state failed", Err: err}
	}
	out := make(map[string]ingest.ThreadMark, len(list))
	for _, m := range list {
		out[m.RootID] = m
	}
	return out, nil
}

// replyFetched reports whether the reply at ts of the thread rooted at
// root is at or before the root's mark, so recall fetched it with its
// thread already.
func (c *Connector) replyFetched(ctx context.Context, conversationID string, root, ts slackTS) (bool, error) {
	marks, err := c.marks(ctx, conversationID, root.time(), root.time())
	if err != nil {
		return false, err
	}
	m, ok := marks[root.raw]
	return ok && ts.micros <= m.LatestReplyTime.UnixMicro(), nil
}

// UseThreadState receives core's read side of the instance's per-root
// thread state (ingest.ThreadTracker). The runner calls it once.
func (c *Connector) UseThreadState(ts ingest.ThreadState) {
	c.mu.Lock()
	c.threads = ts
	c.mu.Unlock()
}

func (c *Connector) threadState() ingest.ThreadState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.threads
}
