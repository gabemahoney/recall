// Package connector is the generic connector cycle runner (SR-4.2,
// SR-4.3). It drives any ingest.Connector the same way, whatever the
// source: scheduling, backfill, cursors, catch-up and health live
// here and in internal/core, never in a connector.
//
// # Cycle
//
// Each cycle of one instance does, in this order:
//
//  1. StartCycle, then Conversations: the listed conversations become
//     the instance's included set. Then, for every included
//     conversation (ascending ID), a membership refresh; then a poster
//     refresh: a full refresh (ingest.PosterRequest with All set and
//     every poster recall knows for the instance) when the poster
//     refresh period has elapsed (and always on the first cycle after
//     a start), otherwise the posters observed since the last refresh
//     together with the posters the connector reports changed, when it
//     implements ingest.PosterChangeReporter. Neither is gated, so both
//     run during an upgrade window (SR-4.4).
//  2. Polling: every included conversation whose backfill is complete
//     is fetched from its stored cursor until the connector reports
//     it has caught up or a page leaves the cursor unchanged.
//  3. Backfill: conversations still backfilling (a conversation with
//     no stored state starts at the beginning of its history) are
//     fetched a page at a time, round-robin in ascending ID, until all
//     have caught up, made no progress, or the backfill budget is
//     spent (see Settings.BackfillBudget). Backfill and polling share
//     one path and one cursor.
//  4. EndCycle, then the instance's health is recorded.
//
// A page whose cursor equals the one it was fetched from is no
// progress, whatever it holds: its messages are stored, and that
// conversation is fetched no further this cycle.
//
// # Cursors and catch-up
//
// A page's cursor is stored, durably, only after every message in the
// page is stored, so after any outage the next cycles resume from the
// stored cursors; re-delivery is idempotent in core, so nothing is
// duplicated.
//
// # Thread state
//
// A connector that implements ingest.ThreadTracker is handed, when the
// runner is built, core's read side of its per-root thread state
// (ingest.ThreadState). The marks it returns with a page
// (FetchResult.ThreadMarks) and the page's pruning
// (FetchResult.PruneThreadsBefore) are recorded in the same transaction
// as the page's cursor, after every message of the page is stored: a
// mark never passes a reply that is not stored, and a page that fails
// or that the ingest gate refuses moves no mark.
//
// # Ingest gate
//
// Message emission passes through core.IngestSink's gate. While it
// refuses (an upgrade window), steps 2 and 3 do nothing: no message is
// stored and no cursor moves, and the connectors catch up afterwards.
// A refusal is not a connector error class and does not change health.
//
// # Errors and isolation
//
// A per-conversation failure (Membership, Fetch, a message) is recorded
// against that conversation and the others continue. A Membership
// failure that comes with a partial report applies the report's rows
// and records the snapshot attempt as failed (see ingest.Connector).
// An instance-wide failure (StartCycle, Conversations, the poster
// refresh, EndCycle) is recorded as the instance's health; the first
// one in a cycle wins. A StartCycle or Conversations failure also
// records a failed membership snapshot for every included
// conversation, leaves membership rows unchanged and ends the cycle.
// Instances are independent: each has its own Runner, and one
// instance's failure never reaches another.
//
// # Package rules
//
// The package imports internal/ingest and internal/core and nothing
// from internal/store: all persistence goes through core. It reads no
// file and no environment variable; its settings are passed in.
package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
)

// Settings are one instance's cycle settings, supplied by the caller
// (connector configuration is not read here).
type Settings struct {
	// BackfillBudget bounds one cycle's backfill step, measured on the
	// core's clock from the start of that step. Before each backfill
	// page the runner checks the time spent: once it has reached the
	// budget, no further backfill page starts this cycle. A page
	// already in flight when the budget runs out is fetched and stored
	// to the end, so the step may end past the budget by up to one
	// page. Zero means no backfill page starts. Must not be negative.
	BackfillBudget time.Duration
	// PosterRefreshPeriod is how often a full poster refresh runs.
	// Zero means every cycle. Must not be negative.
	PosterRefreshPeriod time.Duration
}

// Option tunes NewRunner.
type Option func(*Runner)

// WithCycleHook installs a function called with every cycle's report,
// after the cycle's health is recorded.
func WithCycleHook(f func(CycleReport)) Option {
	return func(r *Runner) { r.hook = f }
}

// WithLog installs a writer that receives one line per failed health
// write (a store failure: the health of that cycle is lost, and the
// next cycle writes health again). The line names the instance and the
// store error, never source data. Nil, the default, discards them.
func WithLog(w io.Writer) Option {
	return func(r *Runner) { r.log = w }
}

// Runner runs the cycles of one connector instance. Construct with
// NewRunner. Cycle and Run must not be called concurrently on one
// Runner.
type Runner struct {
	cc       *core.ConnectorCore
	ci       *core.ConnectorInstance
	conn     ingest.Connector
	settings Settings
	hook     func(CycleReport)
	log      io.Writer

	// lastFullRefresh is when the last full poster refresh succeeded,
	// on the core clock. Zero after a start, so the first cycle does a
	// full refresh.
	lastFullRefresh time.Time
}

// NewRunner builds the runner of one instance. instance must be a
// valid instance name (SR-1.1). The runner's clock is cc.Clock().
func NewRunner(cc *core.ConnectorCore, instance string, conn ingest.Connector, s Settings, opts ...Option) (*Runner, error) {
	if cc == nil {
		return nil, errors.New("connector.NewRunner: nil connector core")
	}
	if conn == nil {
		return nil, errors.New("connector.NewRunner: nil connector")
	}
	if s.BackfillBudget < 0 || s.PosterRefreshPeriod < 0 {
		return nil, errors.New("connector.NewRunner: backfill budget and poster refresh period must not be negative")
	}
	// The instance composes external IDs as the connector does, so the
	// message path finds a reply's stored thread root (SR-4.5).
	// A connector with a render step has core render each message it
	// stores, only when the message is new or its raw text changed.
	instOpts := []core.InstanceOption{core.WithExternalIDs(conn.ExternalID)}
	if mr, ok := conn.(ingest.MessageRenderer); ok {
		instOpts = append(instOpts, core.WithRenderer(mr))
	}
	ci, err := cc.Instance(instance, instOpts...)
	if err != nil {
		return nil, fmt.Errorf("connector.NewRunner: %w", err)
	}
	r := &Runner{cc: cc, ci: ci, conn: conn, settings: s}
	for _, o := range opts {
		o(r)
	}
	// A connector that tracks threads reads its per-root thread state
	// through core; it writes marks only with a page (see page).
	if tt, ok := conn.(ingest.ThreadTracker); ok {
		tt.UseThreadState(ci)
	}
	return r, nil
}

// Instance returns the core handle of the runner's instance.
func (r *Runner) Instance() *core.ConnectorInstance { return r.ci }

// CycleReport describes one cycle of one instance.
type CycleReport struct {
	Instance string
	// Started is the cycle's start on the core clock.
	Started time.Time
	// InstanceError is the first instance-wide failure of the cycle, or
	// nil. It decides the recorded health state.
	InstanceError error
	// Aborted reports that the cycle ended early: an instance-wide
	// failure of StartCycle or Conversations, or the context ending.
	Aborted bool
	// Conversations are the included conversations' IDs, ascending.
	Conversations []string
	// MembershipRefreshed are the conversations whose membership
	// snapshot succeeded.
	MembershipRefreshed []string
	// PosterRefresh is "full", "observed" or "" (none ran or it
	// failed).
	PosterRefresh string
	// PostersReported is the number of poster reports applied.
	PostersReported int
	// Gated reports that the ingest gate refused message emission.
	Gated bool
	// Polled are the conversations fetched in step 2.
	Polled []string
	// BackfillPages counts the pages successfully fetched and stored
	// in step 3 (failed or gated pages are not counted), and
	// BackfillSpent is the clock time step 3 took.
	BackfillPages int
	BackfillSpent time.Duration
	// Messages counts message outcomes.
	Messages map[core.MessageOutcome]int
	// ConversationErrors are per-conversation failures, by ID.
	ConversationErrors map[string]error
	// State is the recorded health state.
	State string
}

// Poster refresh kinds in CycleReport.PosterRefresh.
const (
	PosterRefreshFull     = "full"
	PosterRefreshObserved = "observed"
)

// Cycle runs one cycle and returns its report. Failures are recorded,
// not returned; see the package comment.
func (r *Runner) Cycle(ctx context.Context) CycleReport {
	clk := r.cc.Clock()
	rep := CycleReport{
		Instance:           r.ci.Name(),
		Started:            clk.Now(),
		Messages:           make(map[core.MessageOutcome]int),
		ConversationErrors: make(map[string]error),
	}
	defer func() {
		if r.hook != nil {
			r.hook(rep)
		}
	}()

	if err := r.conn.StartCycle(ctx); err != nil {
		r.abort(ctx, &rep, err)
		return rep
	}
	convs, err := r.conn.Conversations(ctx)
	if err == nil {
		err = r.ci.SyncConversations(ctx, convs)
	}
	if err != nil {
		r.abort(ctx, &rep, err)
		r.endCycle(ctx, &rep)
		return rep
	}
	ids := make([]string, 0, len(convs))
	for _, c := range convs {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	rep.Conversations = ids

	// Step 1: membership, then posters. Not gated.
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		r.refreshMembership(ctx, &rep, id)
	}
	if ctx.Err() == nil {
		r.refreshPosters(ctx, &rep)
	}

	// Steps 2 and 3: messages, behind the ingest gate.
	backfillDone := make(map[string]bool, len(ids))
	cursors := make(map[string]string, len(ids))
	for _, id := range ids {
		st, err := r.ci.IngestState(ctx, id)
		if err != nil {
			r.conversationError(ctx, &rep, id, err)
			continue
		}
		backfillDone[id] = st.BackfillComplete
		cursors[id] = st.Cursor
	}
	if ctx.Err() == nil {
		if err := r.cc.MessageGate(ctx); err != nil {
			rep.Gated = true
		}
	}
	if !rep.Gated && ctx.Err() == nil {
		r.poll(ctx, &rep, ids, backfillDone, cursors)
	}
	if !rep.Gated && ctx.Err() == nil {
		r.backfill(ctx, &rep, ids, backfillDone, cursors)
	}

	r.endCycle(ctx, &rep)
	if ctx.Err() != nil {
		rep.Aborted = true
		return rep
	}
	state := core.ConnectorStateOK
	for _, id := range ids {
		if done, ok := backfillDone[id]; ok && !done {
			state = core.ConnectorStateBackfilling
			break
		}
	}
	r.recordHealth(ctx, &rep, state)
	return rep
}

// Run runs cycles until ctx ends, starting one every interval on the
// core clock (start to start; a cycle that overruns the interval is
// followed at once by the next). It returns nil when ctx ends.
func (r *Runner) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("connector.Runner.Run: interval must be positive")
	}
	clk := r.cc.Clock()
	for ctx.Err() == nil {
		start := clk.Now()
		r.Cycle(ctx)
		if wait := interval - clk.Now().Sub(start); wait > 0 {
			clk.Sleep(ctx, wait)
		}
	}
	return nil
}

// RunAll runs every runner's loop concurrently, each on its own
// schedule, until ctx ends, and returns nil once all have stopped.
// The runners are independent: one instance's failures never stop
// another.
func RunAll(ctx context.Context, interval time.Duration, runners ...*Runner) error {
	if interval <= 0 {
		return errors.New("connector.RunAll: interval must be positive")
	}
	var wg sync.WaitGroup
	for _, r := range runners {
		wg.Add(1)
		go func(r *Runner) {
			defer wg.Done()
			// Run fails only on a non-positive interval, checked above.
			_ = r.Run(ctx, interval)
		}(r)
	}
	wg.Wait()
	return nil
}

// CycleAll runs one cycle of every runner, in order, and returns their
// reports. Each instance's failures stay its own.
func CycleAll(ctx context.Context, runners ...*Runner) []CycleReport {
	out := make([]CycleReport, 0, len(runners))
	for _, r := range runners {
		out = append(out, r.Cycle(ctx))
	}
	return out
}

// abort handles an instance-wide failure that ends the cycle: health
// records the class and detail, and every included conversation gets a
// failed membership snapshot (rows unchanged).
func (r *Runner) abort(ctx context.Context, rep *CycleReport, err error) {
	rep.Aborted = true
	if rep.InstanceError == nil {
		rep.InstanceError = err
	}
	if ctx.Err() != nil {
		return
	}
	class := ingest.ClassOf(err)
	if convs, lerr := r.ci.IncludedConversations(ctx); lerr == nil {
		for _, c := range convs {
			// Recording is best effort: the cycle has already failed.
			_ = r.ci.RecordMembershipFailure(ctx, c.NativeID, class)
		}
	}
	r.recordHealth(ctx, rep, "")
}

// endCycle calls EndCycle and records its failure as instance-wide.
func (r *Runner) endCycle(ctx context.Context, rep *CycleReport) {
	if err := r.conn.EndCycle(ctx); err != nil && rep.InstanceError == nil {
		rep.InstanceError = err
	}
}

// recordHealth writes the instance's health: the first instance-wide
// failure's class and detail if any, otherwise state. A cycle with no
// instance-wide failure is a successful cycle.
func (r *Runner) recordHealth(ctx context.Context, rep *CycleReport, state string) {
	h := core.HealthReport{State: state, FullPosterRefresh: rep.PosterRefresh == PosterRefreshFull}
	if rep.InstanceError != nil {
		h.State = string(ingest.ClassOf(rep.InstanceError))
		h.Detail = ingest.HealthDetailOf(rep.InstanceError)
	} else {
		h.CycleSucceeded = true
	}
	rep.State = h.State
	// A health write failure is a store failure; the next cycle writes
	// health again. It is logged when a log is installed (WithLog).
	if err := r.ci.RecordHealth(ctx, h); err != nil && r.log != nil {
		// One Write per line; a failed write has nowhere else to go.
		_, _ = fmt.Fprintf(r.log, "recall connector: instance %q: %v\n", r.ci.Name(), err)
	}
}

// refreshMembership applies one conversation's membership report. A
// report returned with an error is partial: its rows are applied and
// the snapshot attempt is recorded as failed, in one transaction.
func (r *Runner) refreshMembership(ctx context.Context, rep *CycleReport, id string) {
	report, err := r.conn.Membership(ctx, id)
	switch {
	case err == nil:
		_, err = r.ci.ApplyMembership(ctx, id, report)
	case !report.IsZero():
		if _, perr := r.ci.ApplyPartialMembership(ctx, id, report, ingest.ClassOf(err)); perr == nil {
			rep.ConversationErrors[id] = err
			return
		}
		// The partial report could not be applied: record the failed
		// attempt alone, with the connector's class.
	}
	if err != nil {
		rep.ConversationErrors[id] = err
		// Best effort: a store failure here is reported through the
		// conversation error already recorded in the report.
		_ = r.ci.RecordMembershipFailure(ctx, id, ingest.ClassOf(err))
		return
	}
	rep.MembershipRefreshed = append(rep.MembershipRefreshed, id)
}

func (r *Runner) refreshPosters(ctx context.Context, rep *CycleReport) {
	clk := r.cc.Clock()
	full := r.lastFullRefresh.IsZero() || clk.Now().Sub(r.lastFullRefresh) >= r.settings.PosterRefreshPeriod
	observed := r.ci.ObservedPosters()
	var req ingest.PosterRequest
	if full {
		known, err := r.ci.KnownPosters(ctx)
		if err != nil {
			if rep.InstanceError == nil {
				rep.InstanceError = err
			}
			return
		}
		req = ingest.PosterRequest{All: true, IDs: known}
	} else {
		ids := r.withChangedPosters(ctx, observed)
		if len(ids) == 0 {
			return
		}
		req = ingest.PosterRequest{IDs: ids}
	}
	at := clk.Now()
	reports, err := r.conn.Posters(ctx, req)
	if err == nil {
		err = r.ci.ApplyPosterReports(ctx, reports)
	}
	if err != nil {
		if rep.InstanceError == nil {
			rep.InstanceError = err
		}
		return
	}
	r.ci.ForgetObservedPosters(observed)
	rep.PostersReported = len(reports)
	if full {
		r.lastFullRefresh = at
		rep.PosterRefresh = PosterRefreshFull
	} else {
		rep.PosterRefresh = PosterRefreshObserved
	}
}

// withChangedPosters returns observed together with the posters the
// connector reports changed (ingest.PosterChangeReporter), ascending
// and without duplicates. observed is returned as is when the
// connector does not implement the interface.
func (r *Runner) withChangedPosters(ctx context.Context, observed []string) []string {
	pcr, ok := r.conn.(ingest.PosterChangeReporter)
	if !ok {
		return observed
	}
	changed := pcr.ChangedPosters(ctx)
	if len(changed) == 0 {
		return observed
	}
	seen := make(map[string]struct{}, len(observed)+len(changed))
	out := make([]string, 0, len(observed)+len(changed))
	for _, ids := range [][]string{observed, changed} {
		for _, id := range ids {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				out = append(out, id)
			}
		}
	}
	sort.Strings(out)
	return out
}

// poll fetches every caught-up conversation until it is caught up
// again or a page leaves its cursor unchanged (no progress).
func (r *Runner) poll(ctx context.Context, rep *CycleReport, ids []string, done map[string]bool, cursors map[string]string) {
	for _, id := range ids {
		if d, ok := done[id]; !ok || !d {
			continue
		}
		rep.Polled = append(rep.Polled, id)
		for {
			if ctx.Err() != nil || rep.Gated {
				return
			}
			before := cursors[id]
			res, ok := r.page(ctx, rep, id, before)
			if !ok {
				break
			}
			cursors[id] = res.Cursor
			if res.CaughtUp || res.Cursor == before {
				break
			}
		}
	}
}

// backfill fetches pages for conversations still backfilling, one page
// per conversation per round, starting no page once the budget is
// spent (Settings.BackfillBudget). A conversation that catches up or
// makes no progress (an unchanged cursor) leaves the rounds.
func (r *Runner) backfill(ctx context.Context, rep *CycleReport, ids []string, done map[string]bool, cursors map[string]string) {
	clk := r.cc.Clock()
	start := clk.Now()
	defer func() { rep.BackfillSpent = clk.Now().Sub(start) }()
	var pending []string
	for _, id := range ids {
		if d, ok := done[id]; ok && !d {
			pending = append(pending, id)
		}
	}
	for len(pending) > 0 {
		var next []string
		for _, id := range pending {
			if ctx.Err() != nil || rep.Gated || clk.Now().Sub(start) >= r.settings.BackfillBudget {
				return
			}
			before := cursors[id]
			res, ok := r.page(ctx, rep, id, before)
			if !ok {
				continue // failed this cycle; retried next cycle
			}
			rep.BackfillPages++
			cursors[id] = res.Cursor
			if res.CaughtUp {
				done[id] = true
				continue
			}
			if res.Cursor == before {
				continue // no progress; retried next cycle
			}
			next = append(next, id)
		}
		pending = next
	}
}

// page fetches and stores one page of a conversation. ok is false when
// the page failed or the gate refused; the cursor and the page's
// thread marks are then not recorded.
func (r *Runner) page(ctx context.Context, rep *CycleReport, id, cursor string) (ingest.FetchResult, bool) {
	res, err := r.conn.Fetch(ctx, id, cursor)
	if err != nil {
		r.conversationError(ctx, rep, id, err)
		return ingest.FetchResult{}, false
	}
	for _, m := range res.Messages {
		if m.ConversationID != id {
			r.conversationError(ctx, rep, id, ingest.NewError(ingest.ClassMalformedSource, "message belongs to another conversation"))
			return ingest.FetchResult{}, false
		}
		ext, err := r.conn.ExternalID(m.ConversationID, m.ID)
		if err != nil {
			r.conversationError(ctx, rep, id, err)
			return ingest.FetchResult{}, false
		}
		outcome, err := r.ci.ApplyMessage(ctx, ext, m)
		if errors.Is(err, core.ErrIngestRefused) {
			rep.Gated = true
			return ingest.FetchResult{}, false
		}
		if err != nil {
			r.conversationError(ctx, rep, id, err)
			return ingest.FetchResult{}, false
		}
		rep.Messages[outcome]++
	}
	// The cursor, the page's thread marks and its thread-state pruning
	// are recorded together, only now that every message is stored.
	if err := r.ci.RecordPageProgress(ctx, id, res); err != nil {
		r.conversationError(ctx, rep, id, err)
		return ingest.FetchResult{}, false
	}
	return res, true
}

// conversationError records a per-conversation failure.
func (r *Runner) conversationError(ctx context.Context, rep *CycleReport, id string, err error) {
	rep.ConversationErrors[id] = err
	if ctx.Err() != nil {
		return
	}
	// Best effort: the failure is already in the report.
	_ = r.ci.RecordConversationError(ctx, id, ingest.ClassOf(err))
}
