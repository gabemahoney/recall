// Package connector is the generic connector cycle runner. It drives any
// ingest.Connector the same way, whatever the
// source: scheduling, backfill, cursors, catch-up and health live
// here and in internal/core, never in a connector.
//
// # Cycle
//
// Each cycle of one instance does, in this order:
//
// Before any source work or authentication wait, an ExhaustiveLister's
// pending purge population is initialized once and any running purge finishes.
//
//  1. StartCycle, then Conversations: the listed conversations become
//     the instance's included set (see "Selection"). A successfully recorded
//     exhaustive listing fixes or refuses a pending Cutover Purge, and any
//     fixed set is purged before membership. Then, for every included
//     conversation (ascending ID), a membership refresh; then a poster
//     refresh: a full refresh (ingest.PosterRequest with All set and
//     every poster recall knows for the instance) when the poster
//     refresh period has elapsed (and always on the first cycle after
//     a start), otherwise the posters observed since the last refresh
//     together with the posters the connector reports changed, when it
//     implements ingest.PosterChangeReporter. Neither is gated, so both
//     run during an upgrade window.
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
//     A CredentialReporter is sampled after the last connector call, and its
//     reports replace the stored set atomically with this health write.
//
// A page whose cursor equals the one it was fetched from is no
// progress, whatever it holds: its messages are stored, and that
// conversation is fetched no further this cycle.
//
// # Selection
//
// A connector that implements ingest.ConversationSelector is handed,
// each cycle between StartCycle and Conversations, the selection view
// (ingest.SelectionView): core's read of the instance's fresh current
// members and their stored bot flags, judged on the core clock under
// Settings.MembershipMaxAge. A view that cannot be built fails the cycle
// as a failed Conversations does.
//
// A successful listing is the instance's included set exactly
// (core.ConnectorInstance.SyncConversations): a conversation it omits is
// no longer included, so it gets no membership refresh, poll or
// backfill, and nothing of it is deleted (items, posters, names,
// membership rows, snapshot state, cursor, thread state); its snapshot
// ages out. Listed again, it is included again and resumes from its
// stored cursor. A failed listing changes no included flag.
// The one-time Cutover Purge is the exception: an opted-in connector's first
// eligible listing may purge absent members of its saved initial population.
// A whole-population refusal keeps the purge pending and normal ingest runs.
// Once done, ordinary deselection retains data as above; a purged conversation
// that reappears starts fresh storage and backfill.
//
// # Cursors and catch-up
//
// A page's cursor is stored, durably, only after every message in the
// page is stored, so after any outage retained conversations resume from
// their stored cursors; re-delivery is idempotent in core, so nothing is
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
// # Presence reports
//
// A page may carry presence reports (ingest.FetchResult.Presence): the
// connector's statement of every message present in a range it has
// just re-read completely. The runner hands each to core
// (core.ConnectorInstance.ApplyPresence), which deletes the stored
// items of that range the report does not name, after every message of
// the page is stored and before the page's cursor is recorded. A report
// that fails, or that the ingest gate refuses, fails the page as a
// message does: its cursor and marks are not recorded and it is fetched
// again. A report naming another conversation fails the page as
// malformed_source.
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
// An instance-wide failure (StartCycle, the selection view's build,
// Conversations, the poster refresh, EndCycle) is recorded as the
// instance's health; the first one in a cycle wins. A StartCycle,
// selection view or Conversations failure also records a failed
// membership snapshot for every included conversation, leaves
// membership rows and included flags unchanged and ends the cycle. A
// selection view that cannot be built (core's read of it failed) is
// class internal.
// A purge persistence failure also ends the cycle, as internal, without
// recording membership snapshots: recovery must finish before any such write.
// Its report and health stay internal even if finalization discovers auth;
// final Credential reports are still sampled and auth still schedules a retry.
// Instances are independent: each has its own Runner, and one
// instance's failure never reaches another.
//
// A connector that implements ingest.ConditionReporter may end a cycle
// with a condition that is not a failure of it (for example a
// configured conversation the source reports unavailable): it is
// recorded as the instance's health state, below any instance-wide
// failure and below backfilling (see "Health state"), and the cycle
// still counts as successful, so it never makes the ingest path not
// operational (a failure in one conversation never stops the
// others).
//
// # List warning
//
// A connector that implements ingest.ListExclusionReporter is asked,
// after EndCycle of a cycle whose listing succeeded and was recorded,
// for the partners its listing left out only because an
// operator-configured list does not name them. The cycle's health write
// replaces the instance's stored list warning with them (as poster IDs
// composed by core; none clears it). A cycle whose listing failed, or
// that did not list (a StartCycle failure, a selection view that could
// not be built, a wait to retry authentication), keeps the stored
// warning. The partners are never logged and never reach health detail.
//
// # Health state
//
// The state recorded at the end of a cycle is, in this order of
// precedence: the cycle's instance-wide failure (its class); then, for
// a successful cycle, degraded when a Credential report is Failing; then
// backfilling while any included conversation is
// still backfilling (while any of an instance's conversations
// is backfilling, the instance reports backfilling); the connector's
// cycle condition (its class); rate_limited when the cycle met a rate
// limit; and ok. Under backfilling, the cycle condition's detail is
// still recorded as the health detail, so the condition is kept and is
// reported as the state by the first cycle in which no conversation is
// backfilling. The health's rate-limited flag is recorded separately,
// so a rate limit stays visible under a state that outranks it.
//
// # Authentication failures
//
// Any call of a cycle that fails with ingest.ClassAuth ends the cycle's
// work: no further membership, poster refresh, polling or backfill.
// It makes the instance's health auth unless a purge persistence failure
// keeps the cycle internal. The auth detail names where the credentials
// come from, never a value. From then on the runner calls none of the
// connector's cycle methods until the retry. Each cycle first finishes any
// running Cutover Purge, before either the authentication wait or retry.
// While it waits, it records a failed membership snapshot attempt for every
// included conversation (rows unchanged, so membership ages out) and the
// instance's health again. Once ingest.AuthRetryInterval has passed on the core clock
// since the last attempt, the cycle retries authentication: through
// ingest.Reauthenticator when the connector implements it, else by
// running a full cycle. A retry that succeeds runs the cycle at once;
// retained conversations resume from their stored cursors, so nothing is
// missed or duplicated. A failed retry waits another ingest.AuthRetryInterval.
// Retained items stay queryable throughout.
//
// # Rate limits
//
// A connector that implements ingest.RateLimitObserver reports every
// rate limit it meets and waits out itself. The first report of a cycle
// sets the instance's rate-limited flag at once (and a state of ok
// becomes rate_limited), so status shows the limit while the connector
// waits. A call that fails with ingest.ClassRateLimited counts the same,
// whatever the connector: an instance-wide failure, and also one
// conversation's failure, which marks the instance at once (the same
// mid-cycle mark) while staying that conversation's error, because a
// source limits the instance and request counts are never per
// conversation. The cycle's health keeps the flag, and the
// first cycle that meets no rate limit clears it. A page that fails is not recorded, so
// no cursor or thread mark moves past data that was not fetched.
//
// # Request accounting
//
// A connector that implements ingest.RequestCounter has its request
// counts taken at the end of every cycle, whatever its outcome, and once
// more when Run returns, and recorded durably through core (per
// instance, Credential, method and minute; never per conversation). When the
// context has ended (shutdown) the record is written on a detached
// context bounded by shutdownFlushTimeout. Counts the store could not
// record are kept and recorded with the next ones.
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
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// shutdownFlushTimeout bounds the request-count record written after
// the cycle's context has ended.
const shutdownFlushTimeout = 5 * time.Second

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
	// MembershipMaxAge is the deployment's effective membership_max_age:
	// how old a conversation's last successful membership snapshot may
	// be, on the core clock, for the selection view
	// (ingest.SelectionView) to count its members. It is used only for a
	// connector that implements ingest.ConversationSelector. Zero means
	// core.DefaultMembershipMaxAge. Must not be negative.
	MembershipMaxAge time.Duration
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

	// authBlocked reports that the instance waits to retry
	// authentication; authErr is the failure it waits on (the last
	// attempt's), and lastAuthAttempt when that attempt was made, on the
	// core clock.
	authBlocked     bool
	authErr         error
	lastAuthAttempt time.Time

	// pendingCounts are request counts taken from the connector that
	// the store has not recorded yet.
	pendingCounts []ingest.RequestCount

	// limitMu guards the cycle's rate-limit state, which the connector's
	// rate-limit reports (onRateLimited) write.
	limitMu sync.Mutex
	// cycleCtx is the running cycle's context, nil between cycles.
	cycleCtx context.Context
	// limited reports that the running cycle met a rate limit, and
	// limit is the last one reported (nil when only a failed call said
	// so).
	limited bool
	limit   *ingest.Error
	// markDue reports that the running cycle's rate limit was reported
	// (onRateLimited) but not yet recorded in health: the first report's
	// write failed, so a later report of the cycle tries again.
	markDue bool
	// cycleSeq numbers the cycles, so a mark finished after its cycle
	// ended does not settle the next cycle's.
	cycleSeq uint64
	// markMu serialises the mid-cycle health writes of rate-limit
	// reports, so a cycle records at most one successfully.
	markMu sync.Mutex

	// warnedBadCounts reports that request counts the store would refuse
	// have been dropped and logged once.
	warnedBadCounts bool
}

// NewRunner builds the runner of one instance. instance must be a
// valid instance name. The runner's clock is cc.Clock().
func NewRunner(cc *core.ConnectorCore, instance string, conn ingest.Connector, s Settings, opts ...Option) (*Runner, error) {
	if cc == nil {
		return nil, errors.New("connector.NewRunner: nil connector core")
	}
	if conn == nil {
		return nil, errors.New("connector.NewRunner: nil connector")
	}
	if s.BackfillBudget < 0 || s.PosterRefreshPeriod < 0 || s.MembershipMaxAge < 0 {
		return nil, errors.New("connector.NewRunner: backfill budget, poster refresh period and membership maximum age must not be negative")
	}
	if s.MembershipMaxAge == 0 {
		s.MembershipMaxAge = core.DefaultMembershipMaxAge
	}
	// The instance composes external IDs as the connector does, so the
	// message path finds a reply's stored thread root.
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
	if tb, ok := conn.(ingest.TenantBinder); ok {
		tb.UseTenantBinder(ci.BindTenant)
	}
	// A connector that tracks threads reads its per-root thread state
	// through core; it writes marks only with a page (see page).
	if tt, ok := conn.(ingest.ThreadTracker); ok {
		tt.UseThreadState(ci)
	}
	// A connector that waits out its source's rate limits reports each
	// one, so health shows the limit at once.
	if ro, ok := conn.(ingest.RateLimitObserver); ok {
		ro.ObserveRateLimits(r.onRateLimited)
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
	// nil, except that a ClassAuth failure of any call (instance-wide or
	// one conversation's) replaces it: refused credentials stop the
	// cycle. A purge persistence failure always remains ClassInternal,
	// including when finalization discovers auth. InstanceError decides
	// the recorded health state.
	InstanceError error
	// Aborted reports that the cycle ended early: an instance-wide
	// failure of StartCycle or Conversations, a selection view that
	// could not be built (class internal; no included flag changes), an
	// auth failure (or a cycle waiting to retry authentication), or the
	// context ending, or a purge persistence failure.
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
	// PresenceDeleted counts the items deleted by the connector's
	// presence reports (ingest.FetchResult.Presence) in stored pages.
	PresenceDeleted int
	// ConversationErrors are per-conversation failures, by ID.
	ConversationErrors map[string]error
	// Condition is the connector's cycle condition
	// (ingest.ConditionReporter), or nil. It does not fail the cycle.
	Condition error
	// ListExclusionsTaken reports that the cycle took the connector's
	// list exclusions (ingest.ListExclusionReporter): the connector
	// implements it and the cycle's listing succeeded. The cycle's health
	// then replaces the stored list warning with ListExcluded, the native
	// poster IDs the connector reported; otherwise the stored warning is
	// kept and ListExcluded is nil.
	ListExclusionsTaken bool
	ListExcluded        []string
	// CredentialsTaken reports that the cycle sampled CredentialReporter
	// after its last cycle method or Reauthenticate. Authentication-only
	// waits leave it false, preserving the stored reports.
	CredentialsTaken bool
	Credentials      []ingest.CredentialReport
	// RateLimited reports that the cycle met a rate limit.
	RateLimited bool
	// AuthWaiting reports that the cycle did not reach the connector's
	// cycle methods: the instance waits to retry authentication
	// (InstanceError is the failure it waits on).
	AuthWaiting bool
	// AuthRetried reports that the cycle retried authentication after an
	// earlier auth failure.
	AuthRetried bool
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
	r.beginLimits(ctx)
	defer func() {
		r.endLimits()
		r.flushRequestCounts(ctx)
		if r.hook != nil {
			r.hook(rep)
		}
	}()

	exhaustive, hasPurge := r.conn.(ingest.ExhaustiveLister)
	if hasPurge {
		p, err := r.ci.EnsurePurge(ctx)
		if err == nil && p.State == core.ConnectorPurgeRunning {
			err = r.ci.ResumePurge(ctx)
		}
		if err != nil {
			// No connector call has run, so keep its stored reports and
			// listing warning; do not EndCycle or touch membership.
			r.abortPurge(ctx, &rep, err, false)
			return rep
		}
	}

	if r.authBlocked {
		if clk.Now().Sub(r.lastAuthAttempt) < ingest.AuthRetryInterval {
			r.waitAuth(ctx, &rep)
			return rep
		}
		rep.AuthRetried = true
		r.lastAuthAttempt = clk.Now()
		if ra, ok := r.conn.(ingest.Reauthenticator); ok {
			if err := ra.Reauthenticate(ctx); err != nil {
				r.authErr = err
				r.takeCredentialReports(&rep)
				r.waitAuth(ctx, &rep)
				return rep
			}
		}
		// Authenticated again (or, without a Reauthenticator, the full
		// cycle below is the retry): run the cycle; retained conversations
		// resume from their stored cursors.
		r.authBlocked, r.authErr = false, nil
	}

	if err := r.conn.StartCycle(ctx); err != nil {
		r.takeCredentialReports(&rep)
		r.abort(ctx, &rep, err)
		return rep
	}
	convs, err := r.listConversations(ctx)
	// Keep only this successful call's answer, before another connector
	// call can change its evidence. A failed listing supplies no evidence.
	eligible := err == nil && hasPurge && exhaustive.ConversationsExhaustive()
	if err == nil {
		err = r.ci.SyncConversations(ctx, convs)
	}
	if err != nil {
		// Finalize the connector before writing health: EndCycle can
		// update its reports or discover an authentication failure.
		r.instanceError(&rep, err)
		r.endCycle(ctx, &rep, false)
		r.abort(ctx, &rep, err)
		return rep
	}
	ids := make([]string, 0, len(convs))
	for _, c := range convs {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	rep.Conversations = ids

	if eligible {
		p, err := r.ci.FixPurge(ctx, ids)
		if err == nil && p.State == core.ConnectorPurgeRunning {
			err = r.ci.ResumePurge(ctx)
		}
		if err != nil {
			r.abortPurge(ctx, &rep, err, true)
			return rep
		}
	}

	// Step 1: membership, then posters. Not gated.
	for i, id := range ids {
		if r.stopped(ctx, &rep) {
			// Credentials refused: the conversations not reached this
			// cycle get a failed snapshot attempt, rows unchanged.
			if ctx.Err() == nil {
				r.failSnapshots(ctx, ids[i:], ingest.ClassOf(rep.InstanceError))
			}
			break
		}
		r.refreshMembership(ctx, &rep, id)
	}
	if !r.stopped(ctx, &rep) {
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
	if !r.stopped(ctx, &rep) {
		if err := r.cc.MessageGate(ctx); err != nil {
			rep.Gated = true
		}
	}
	if !rep.Gated && !r.stopped(ctx, &rep) {
		r.poll(ctx, &rep, ids, backfillDone, cursors)
	}
	if !rep.Gated && !r.stopped(ctx, &rep) {
		r.backfill(ctx, &rep, ids, backfillDone, cursors)
	}

	r.endCycle(ctx, &rep, true)
	if ctx.Err() != nil {
		rep.Aborted = true
		return rep
	}
	if rep.InstanceError != nil && ingest.ClassOf(rep.InstanceError) == ingest.ClassAuth {
		rep.Aborted = true
		r.blockAuth(rep.InstanceError)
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

// listConversations asks the connector for its included conversations.
// A connector that implements ingest.ConversationSelector is first
// handed this cycle's selection view, built at the core clock's now
// under Settings.MembershipMaxAge; when the view cannot be built,
// neither is called and the error is the listing's.
func (r *Runner) listConversations(ctx context.Context) ([]ingest.Conversation, error) {
	if sel, ok := r.conn.(ingest.ConversationSelector); ok {
		view, err := r.ci.SelectionView(ctx, r.settings.MembershipMaxAge)
		if err != nil {
			return nil, err
		}
		sel.UseSelectionView(view)
	}
	return r.conn.Conversations(ctx)
}

// stopped reports that the cycle's work must stop: its context ended,
// or a call failed with ClassAuth (the credentials were refused).
func (r *Runner) stopped(ctx context.Context, rep *CycleReport) bool {
	return ctx.Err() != nil || (rep.InstanceError != nil && ingest.ClassOf(rep.InstanceError) == ingest.ClassAuth)
}

// noteError records what any failed call says about the instance as a
// whole: a ClassAuth failure (of an instance-wide call or of one
// conversation's) becomes the cycle's instance-wide failure, replacing
// any earlier one during ordinary error handling, because refused credentials
// are why the cycle stops. abortPurge uses this auth result for retry handling
// but restores the purge failure before publishing the report and health.
// Any other failure of one conversation stays that conversation's (a
// ClassRateLimited one also marks the instance rate limited; see
// noteConversationError).
func (r *Runner) noteError(rep *CycleReport, err error) {
	if ingest.ClassOf(err) != ingest.ClassAuth {
		return
	}
	if rep.InstanceError == nil || ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth {
		rep.InstanceError = err
	}
}

// noteConversationError records what one conversation's failure says
// about the instance as a whole (the failure itself stays that
// conversation's): ClassAuth as for noteError, and ClassRateLimited
// marks the instance rate limited at once, through the same mid-cycle
// mark as a connector's rate-limit report (onRateLimited), because a
// source limits the instance, not one conversation.
func (r *Runner) noteConversationError(rep *CycleReport, err error) {
	r.noteError(rep, err)
	if ingest.ClassOf(err) == ingest.ClassRateLimited {
		var ie *ingest.Error
		errors.As(err, &ie)
		r.onRateLimited(ie)
	}
}

// instanceError records an instance-wide failure: the first one of the
// cycle, unless a later one is ClassAuth (noteError). An instance-wide
// ClassRateLimited failure also marks the cycle rate limited.
func (r *Runner) instanceError(rep *CycleReport, err error) {
	if rep.InstanceError == nil {
		rep.InstanceError = err
	}
	r.noteError(rep, err)
	if ingest.ClassOf(err) == ingest.ClassRateLimited {
		var ie *ingest.Error
		errors.As(err, &ie)
		r.noteLimited(ie)
	}
}

// blockAuth starts (or continues) waiting to retry authentication after
// err, a ClassAuth failure met now.
func (r *Runner) blockAuth(err error) {
	r.authBlocked = true
	r.authErr = err
	r.lastAuthAttempt = r.cc.Clock().Now()
}

// waitAuth is a cycle of an instance that waits to retry
// authentication (or whose retry just failed): it calls none of the
// connector's cycle methods, records a failed membership snapshot
// attempt for every included conversation (rows unchanged, so
// membership ages out) and records the instance's health with the
// failure it waits on.
func (r *Runner) waitAuth(ctx context.Context, rep *CycleReport) {
	rep.AuthWaiting = true
	rep.Aborted = true
	rep.InstanceError = r.authErr
	if ctx.Err() != nil {
		return
	}
	if convs, err := r.ci.IncludedConversations(ctx); err == nil {
		ids := make([]string, 0, len(convs))
		for _, c := range convs {
			ids = append(ids, c.NativeID)
		}
		r.failSnapshots(ctx, ids, ingest.ClassOf(r.authErr))
	}
	r.recordHealth(ctx, rep, "")
}

// failSnapshots records a failed membership snapshot attempt with class
// for every conversation in ids, leaving their rows unchanged. Best
// effort: the cycle has already failed.
func (r *Runner) failSnapshots(ctx context.Context, ids []string, class ingest.ErrorClass) {
	for _, id := range ids {
		_ = r.ci.RecordMembershipFailure(ctx, id, class)
	}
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
	// Shutdown: record any request counts still held (every cycle
	// records its own, so this is usually nothing).
	r.flushRequestCounts(ctx)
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

// abortPurge stops without even failed membership writes while recovery may
// remain unfinished. Only a started cycle is finalized and sampled. A later
// auth failure schedules the usual retry but cannot replace the purge's
// internal failure in the report or recorded health.
func (r *Runner) abortPurge(ctx context.Context, rep *CycleReport, err error, listed bool) {
	rep.Aborted = true
	purgeErr := &ingest.Error{Class: ingest.ClassInternal, Detail: "cutover purge failed", Err: err}
	r.instanceError(rep, purgeErr)
	if listed {
		r.endCycle(ctx, rep, true)
	}
	// Finalization still detects auth for subsequent cycles and samples the
	// final reports, but this cycle must expose the purge persistence failure.
	finalErr := rep.InstanceError
	rep.InstanceError = purgeErr
	if ctx.Err() != nil {
		return
	}
	if ingest.ClassOf(finalErr) == ingest.ClassAuth {
		r.blockAuth(finalErr)
	}
	r.recordHealth(ctx, rep, "")
}

// abort handles an instance-wide failure that ends the cycle: health
// records the class and detail, and every included conversation gets a
// failed membership snapshot (rows unchanged).
func (r *Runner) abort(ctx context.Context, rep *CycleReport, err error) {
	rep.Aborted = true
	r.instanceError(rep, err)
	if ctx.Err() != nil {
		return
	}
	if ingest.ClassOf(rep.InstanceError) == ingest.ClassAuth {
		r.blockAuth(rep.InstanceError)
	}
	class := ingest.ClassOf(rep.InstanceError)
	if convs, lerr := r.ci.IncludedConversations(ctx); lerr == nil {
		for _, c := range convs {
			// Recording is best effort: the cycle has already failed.
			_ = r.ci.RecordMembershipFailure(ctx, c.NativeID, class)
		}
	}
	r.recordHealth(ctx, rep, "")
}

// endCycle calls EndCycle and records its failure as instance-wide,
// then takes the connector's cycle condition (ingest.ConditionReporter)
// and, when listed reports that the cycle's listing succeeded and was
// recorded, its list exclusions (ingest.ListExclusionReporter), which
// recordHealth writes.
func (r *Runner) endCycle(ctx context.Context, rep *CycleReport, listed bool) {
	if err := r.conn.EndCycle(ctx); err != nil {
		r.instanceError(rep, err)
	}
	if cr, ok := r.conn.(ingest.ConditionReporter); ok {
		if c := cr.CycleCondition(); c != nil {
			rep.Condition = c
			r.noteError(rep, c)
		}
	}
	if lr, ok := r.conn.(ingest.ListExclusionReporter); ok && listed {
		rep.ListExclusionsTaken = true
		rep.ListExcluded = lr.ListExcluded()
	}
	r.takeCredentialReports(rep)
}

func (r *Runner) takeCredentialReports(rep *CycleReport) {
	if cr, ok := r.conn.(ingest.CredentialReporter); ok {
		rep.CredentialsTaken = true
		rep.Credentials = append([]ingest.CredentialReport(nil), cr.CredentialReports()...)
	}
}

func hasFailingCredential(reports []ingest.CredentialReport) bool {
	for _, report := range reports {
		if report.State.Failing() {
			return true
		}
	}
	return false
}

// recordHealth writes the instance's health (see "Health state" in the
// package comment): the instance-wide failure's class and detail if
// any; else degraded when a reported Credential is Failing, with no detail;
// else backfilling when state is backfilling, with the cycle
// condition's detail when there is one; else the cycle condition's
// class and detail; else state, or rate_limited in place of ok when the
// cycle met a rate limit. A cycle with no instance-wide failure is a
// successful cycle. The rate-limited flag is the cycle's, whatever the
// state. The list warning is replaced only when the cycle took the
// connector's list exclusions (CycleReport.ListExclusionsTaken), whatever
// the state; otherwise the stored one is kept.
func (r *Runner) recordHealth(ctx context.Context, rep *CycleReport, state string) {
	limited, limit := r.limitState()
	rep.RateLimited = limited
	h := core.HealthReport{
		State:               state,
		FullPosterRefresh:   rep.PosterRefresh == PosterRefreshFull,
		RateLimited:         limited,
		ReplaceListExcluded: rep.ListExclusionsTaken,
		ListExcluded:        rep.ListExcluded,
		ReplaceCredentials:  rep.CredentialsTaken,
		Credentials:         rep.Credentials,
	}
	switch {
	case rep.InstanceError != nil:
		h.State = string(ingest.ClassOf(rep.InstanceError))
		h.Detail = ingest.HealthDetailOf(rep.InstanceError)
	case hasFailingCredential(rep.Credentials):
		// All non-duplicate Credentials failing is the connector's own
		// instance-wide error, handled above; never infer its class here.
		h.State = core.ConnectorStateDegraded
		h.CycleSucceeded = true
	case state == core.ConnectorStateBackfilling:
		// Backfilling outranks the cycle condition, whose detail
		// is kept so the condition stays recorded.
		h.CycleSucceeded = true
		if rep.Condition != nil {
			h.Detail = ingest.HealthDetailOf(rep.Condition)
		}
	case rep.Condition != nil:
		h.State = string(ingest.ClassOf(rep.Condition))
		h.Detail = ingest.HealthDetailOf(rep.Condition)
		h.CycleSucceeded = true
	default:
		h.CycleSucceeded = true
		if limited && state == core.ConnectorStateOK {
			h.State = string(ingest.ClassRateLimited)
			if limit != nil {
				h.Detail = limit.HealthDetail()
			}
		}
	}
	rep.State = h.State
	// A health write failure is a store failure; the next cycle writes
	// health again. It is logged when a log is installed (WithLog).
	if err := r.ci.RecordHealth(ctx, h); err != nil {
		r.logf("%v", err)
	}
}

// logf writes one line to the runner's log, when one is installed
// (WithLog). One Write per line; a failed write has nowhere else to go.
func (r *Runner) logf(format string, args ...any) {
	if r.log == nil {
		return
	}
	_, _ = fmt.Fprintf(r.log, "recall connector: instance %q: "+format+"\n", append([]any{r.ci.Name()}, args...)...)
}

// beginLimits starts a cycle's rate-limit state: not limited, with ctx
// as the context a mid-cycle mark is written under.
func (r *Runner) beginLimits(ctx context.Context) {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	r.cycleSeq++
	r.cycleCtx, r.limited, r.limit, r.markDue = ctx, false, nil, false
}

// endLimits ends the cycle's rate-limit state: a report arriving
// between cycles is ignored.
func (r *Runner) endLimits() {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	r.cycleCtx = nil
}

// limitState returns whether the running cycle met a rate limit, and
// the last one reported.
func (r *Runner) limitState() (bool, *ingest.Error) {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	return r.limited, r.limit
}

// noteLimited marks the running cycle rate limited; limit may be nil.
// Between cycles it does nothing.
func (r *Runner) noteLimited(limit *ingest.Error) {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	r.noteLimitedLocked(limit)
}

// noteLimitedLocked is noteLimited with limitMu held. It reports whether
// a cycle is running and this is its first rate limit.
func (r *Runner) noteLimitedLocked(limit *ingest.Error) (first bool) {
	if r.cycleCtx == nil {
		return false
	}
	first = !r.limited
	r.limited = true
	if limit != nil {
		r.limit = limit
	}
	return first
}

// reportLimited notes a rate-limit report (noteLimited) and reports
// whether health still owes the running cycle's mark: true for the
// cycle's first rate limit and, while that mark's write has not
// succeeded, for every later report of the cycle. ctx and seq identify
// the cycle (ctx nil between cycles, when nothing is owed).
func (r *Runner) reportLimited(limit *ingest.Error) (due bool, ctx context.Context, seq uint64) {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	if r.noteLimitedLocked(limit) {
		r.markDue = true
	}
	if r.cycleCtx == nil {
		return false, nil, 0
	}
	return r.markDue, r.cycleCtx, r.cycleSeq
}

// markedLimited records that the mark owed by cycle seq is in health;
// it does nothing once that cycle has ended.
func (r *Runner) markedLimited(seq uint64) {
	r.limitMu.Lock()
	defer r.limitMu.Unlock()
	if r.cycleCtx != nil && r.cycleSeq == seq {
		r.markDue = false
	}
}

// onRateLimited is the rate-limit report handed to an
// ingest.RateLimitObserver connector. The cycle's first report records
// the limit in health at once (core.ConnectorInstance.MarkRateLimited),
// so status shows it while the connector waits. When that write fails,
// the cycle's next report tries again; a cycle writes the mark
// successfully at most once.
func (r *Runner) onRateLimited(limit *ingest.Error) {
	r.markMu.Lock()
	defer r.markMu.Unlock()
	due, ctx, seq := r.reportLimited(limit)
	if !due || ctx.Err() != nil {
		return
	}
	if err := r.ci.MarkRateLimited(ctx, limit); err != nil {
		r.logf("%v", err)
		return
	}
	r.markedLimited(seq)
}

// flushRequestCounts takes the connector's request counts
// (ingest.RequestCounter) and records them with any still held. After
// ctx has ended (shutdown) the record is written on a detached context
// bounded by shutdownFlushTimeout. Counts the store refuses to record
// are kept for the next flush, apart from minutes already outside the
// accounting window. Counts the store refuses whatever its state (an
// invalid Credential, empty method, no minute, a count below 1) are dropped
// before the write, logged once per runner, so they never hold back valid ones.
func (r *Runner) flushRequestCounts(ctx context.Context) {
	rc, ok := r.conn.(ingest.RequestCounter)
	if !ok {
		return
	}
	taken, dropped := validRequestCounts(rc.TakeRequestCounts())
	if dropped > 0 && !r.warnedBadCounts {
		// Submitted values are never echoed, including Credential names.
		r.warnedBadCounts = true
		r.logf("dropped invalid request counts: invalid credential name, empty method, no minute or count below 1; further ones are dropped silently")
	}
	r.pendingCounts = mergeRequestCounts(r.pendingCounts, taken)
	if len(r.pendingCounts) == 0 {
		return
	}
	wctx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		wctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), shutdownFlushTimeout)
		defer cancel()
	}
	if err := r.ci.RecordRequestCounts(wctx, r.pendingCounts); err != nil {
		r.logf("%v", err)
		start := core.RequestWindowStart(r.cc.Clock().Now())
		kept := r.pendingCounts[:0]
		for _, c := range r.pendingCounts {
			if !c.Minute.Before(start) {
				kept = append(kept, c)
			}
		}
		r.pendingCounts = kept
		return
	}
	r.pendingCounts = nil
}

// validRequestCounts returns the counts the store accepts
// (store.AddRequestCounts: a valid Credential name, a method that is not
// blank, a minute, a count of at least 1), and how many it dropped.
func validRequestCounts(counts []ingest.RequestCount) ([]ingest.RequestCount, int) {
	valid := make([]ingest.RequestCount, 0, len(counts))
	for _, c := range counts {
		if !ident.ValidCredentialName(c.Credential) || strings.TrimSpace(c.Method) == "" || c.Minute.IsZero() || c.Count < 1 {
			continue
		}
		valid = append(valid, c)
	}
	return valid, len(counts) - len(valid)
}

// mergeRequestCounts adds more to held, summing the counts of the same
// Credential, method and minute, so held counts stay one entry per key.
func mergeRequestCounts(held, more []ingest.RequestCount) []ingest.RequestCount {
	if len(more) == 0 {
		return held
	}
	type key struct {
		credential string
		method     string
		minute     int64
	}
	at := make(map[key]int, len(held)+len(more))
	for i, c := range held {
		at[key{c.Credential, c.Method, c.Minute.Unix()}] = i
	}
	for _, c := range more {
		k := key{c.Credential, c.Method, c.Minute.Unix()}
		if i, ok := at[k]; ok {
			held[i].Count += c.Count
			continue
		}
		at[k] = len(held)
		held = append(held, c)
	}
	return held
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
			r.noteConversationError(rep, err)
			return
		}
		// The partial report could not be applied: record the failed
		// attempt alone, with the connector's class.
	}
	if err != nil {
		rep.ConversationErrors[id] = err
		r.noteConversationError(rep, err)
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
			r.instanceError(rep, err)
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
		r.instanceError(rep, err)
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
		if r.stopped(ctx, rep) {
			return
		}
		rep.Polled = append(rep.Polled, id)
		for {
			if r.stopped(ctx, rep) || rep.Gated {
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
			if r.stopped(ctx, rep) || rep.Gated || clk.Now().Sub(start) >= r.settings.BackfillBudget {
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
	// Presence reports, once every message of the page is stored and
	// before the cursor: a report applied but whose page is not recorded
	// is applied again with the page (a repeat deletes nothing more).
	for _, p := range res.Presence {
		if p.ConversationID != id {
			r.conversationError(ctx, rep, id, ingest.NewError(ingest.ClassMalformedSource, "presence report belongs to another conversation"))
			return ingest.FetchResult{}, false
		}
		n, err := r.ci.ApplyPresence(ctx, p)
		rep.PresenceDeleted += n
		if errors.Is(err, core.ErrIngestRefused) {
			rep.Gated = true
			return ingest.FetchResult{}, false
		}
		if err != nil {
			r.conversationError(ctx, rep, id, err)
			return ingest.FetchResult{}, false
		}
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
	r.noteConversationError(rep, err)
	if ctx.Err() != nil {
		return
	}
	// Best effort: the failure is already in the report.
	_ = r.ci.RecordConversationError(ctx, id, ingest.ClassOf(err))
}
