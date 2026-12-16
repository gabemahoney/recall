package testkit

// The scripted fake connector and its rig: the hermetic source every
// connector-core test drives.
//
// FakeConnector implements ingest.Connector over a mutable script of
// what the source holds NOW: the conversations it includes, each
// conversation's membership, the poster reports it can give, and each
// conversation's message log. A test changes the script between
// cycles, the way a real source changes between polls; the connector
// never keeps history.
//
//   - Messages are an append-only log per conversation (new, edited and
//     deleted messages, in source order). Fetch pages through it from
//     an opaque cursor, FakePageSize messages at a time, and reports
//     CaughtUp at the end of the log, so a long log backfills across
//     several pages and cycles and later appends are what polling sees.
//     SetStalled makes a conversation's pages leave the cursor where it
//     was (a source making no progress).
//   - Any contract method can be made to fail, per conversation
//     (Membership, Fetch) or per instance (the rest), with any error.
//     SetMembershipFailure scripts a Membership read that fails
//     part-way: a partial report returned together with the error.
//   - Every contract call is logged in order (TakeCalls), so a test
//     asserts the cycle order from the calls, not from timing.
//   - WithFakeFetchClock advances a TestClock on every Fetch, so a
//     budget test gets exactly one page per step of budget.
//   - WithFakeExternalIDs swaps the external-ID composition, so a test
//     can tell the connector's composition from the core's default.
//   - The optional runner hooks of the contract: SetRateLimit makes a
//     method report a rate limit to the runner's observer
//     (ingest.RateLimitObserver) as it is called, SetCondition scripts
//     the cycle's condition (ingest.ConditionReporter), and
//     WithFakeRequestCounts counts every contract call as one request of
//     its Credential and method in the clock's minute (ingest.RequestCounter;
//     AddRequests adds more). Unscripted, each is a no-op, so the fake
//     behaves as a connector without them. WithFakeCredentialReports and
//     SetCredentialReports script copied reports in configuration order,
//     observed through FakeOpCredentialReports without counting a request.
//     Unscripted, reports are empty and sampling leaves the call log unchanged.
//     WithFakeTenant and SetTenant script a candidate to bind at StartCycle
//     through the runner's callback. TakeTenantBindings observes results;
//     unscripted, the fake never binds a Tenant.
//     FakeReauthConnector adds the
//     re-authentication hook (ingest.Reauthenticator), whose absence the
//     runner also tells apart. FakeSelectingConnector adds the selection
//     view hook (ingest.ConversationSelector): it logs each hand-over
//     and keeps the view (TakeViews); the plain fake has no such hook,
//     so the runner builds no view for it.
//     FakeExhaustiveConnector explicitly opts into the Cutover Purge;
//     WithFakeExhaustiveListing and SetExhaustiveListing script its answer.
//     FakeExhaustiveReauthConnector adds that capability to the existing
//     reauthentication fake. The plain fake never implements ExhaustiveLister.
//   - SetCallHook runs a test function after each contract call is
//     logged (and any rate limit reported), so a test can read state in
//     the middle of a cycle.
//
// FakeConnector has no render step (ingest.MessageRenderer), so the
// runner stores its messages' default text. FakeRenderer is a scripted
// render step that logs every call; pass it to core.WithRenderer, or
// wrap a FakeConnector with it in a FakeRenderingConnector, which the
// runner wires as a connector with a render step.
//
// ConnectorRig bundles the store, the test clock, a switchable ingest
// gate and the connector core over them, so tests share one setup.
//
// Everything is built from Go values and the contract constants; there
// is no inline JSON.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// FakeOp names one ingest.Connector method in the fake's call log and
// in SetError.
type FakeOp string

// The contract methods the fake logs.
const (
	FakeOpStartCycle    FakeOp = "StartCycle"
	FakeOpConversations FakeOp = "Conversations"
	FakeOpMembership    FakeOp = "Membership"
	FakeOpPosters       FakeOp = "Posters"
	FakeOpFetch         FakeOp = "Fetch"
	FakeOpEndCycle      FakeOp = "EndCycle"
	// FakeOpReauthenticate is FakeReauthConnector's Reauthenticate.
	FakeOpReauthenticate FakeOp = "Reauthenticate"
	// FakeOpUseSelectionView is FakeSelectingConnector's
	// UseSelectionView.
	FakeOpUseSelectionView FakeOp = "UseSelectionView"
	// FakeOpCredentialReports is logged only after reports are scripted.
	FakeOpCredentialReports FakeOp = "CredentialReports"
	// FakeOpBindTenant observes a completed callback without counting a request.
	FakeOpBindTenant FakeOp = "BindTenant"
	// FakeOpConversationsExhaustive observes the opted-in listing answer,
	// without counting a source request.
	FakeOpConversationsExhaustive FakeOp = "ConversationsExhaustive"
)

// FakeCall is one logged contract call.
type FakeCall struct {
	Op FakeOp
	// ConversationID is set for Membership and Fetch.
	ConversationID string
	// Cursor is the cursor a Fetch was called with.
	Cursor string
	// Request is the request a Posters call was made with.
	Request ingest.PosterRequest
}

// FakeTenantBinding is one callback result. No candidate is copied into the
// call log; tests already know the candidate they scripted.
type FakeTenantBinding struct {
	TenantID string
	Err      error
}

// FakePageSize is the most messages one Fetch page holds.
const FakePageSize = 2

// FakeConnector is the scripted ingest.Connector. Safe for concurrent
// use. Construct with NewFakeConnector.
type FakeConnector struct {
	mu sync.Mutex

	clock      *TestClock
	fetchStep  time.Duration
	externalID func(conversationID, messageID string) (string, error)

	conversations []ingest.Conversation
	membership    map[string]ingest.MembershipReport
	partial       map[string]ingest.MembershipReport
	posters       []ingest.PosterReport
	logs          map[string][]ingest.Message
	stalled       map[string]bool
	errs          map[fakeErrKey]error
	limits        map[fakeErrKey]*ingest.Error
	condition     *ingest.Error
	credentials   []ingest.CredentialReport
	// reportCredentials enables report-call observations without changing
	// the default fake's call log or source request accounting.
	reportCredentials bool
	bindTenant        func(context.Context, string) (string, error)
	tenantCandidate   string
	tenantScripted    bool
	tenantBindings    []FakeTenantBinding
	// The listing answer is captured with each Conversations call, even a
	// failed one, so tests can prove that success is independently required.
	exhaustiveListing bool
	lastExhaustive    bool

	// observer is the runner's rate-limit report (ObserveRateLimits).
	observer func(*ingest.Error)
	// callHook runs after each logged call (SetCallHook).
	callHook func(FakeCall)

	// countClock, when set (WithFakeRequestCounts), dates the requests
	// counted in requests (taken by TakeRequestCounts) and totals (kept).
	countClock      *TestClock
	countCredential string
	requests        []ingest.RequestCount
	totals          map[string]int

	calls []FakeCall
}

type fakeErrKey struct {
	op             FakeOp
	conversationID string
}

var (
	_ ingest.Connector          = (*FakeConnector)(nil)
	_ ingest.RateLimitObserver  = (*FakeConnector)(nil)
	_ ingest.ConditionReporter  = (*FakeConnector)(nil)
	_ ingest.RequestCounter     = (*FakeConnector)(nil)
	_ ingest.CredentialReporter = (*FakeConnector)(nil)
	_ ingest.TenantBinder       = (*FakeConnector)(nil)
)

// FakeConnectorOption tunes NewFakeConnector.
type FakeConnectorOption func(*FakeConnector)

// WithFakeFetchClock advances clock by step on every Fetch call, before
// it returns: one page costs step of clock time.
func WithFakeFetchClock(clock *TestClock, step time.Duration) FakeConnectorOption {
	return func(f *FakeConnector) {
		f.clock = clock
		f.fetchStep = step
	}
}

// WithFakeExternalIDs makes ExternalID compose with f instead of
// FakeExternalID.
func WithFakeExternalIDs(f func(conversationID, messageID string) (string, error)) FakeConnectorOption {
	return func(c *FakeConnector) { c.externalID = f }
}

// WithFakeRequestCounts makes the fake count requests
// (ingest.RequestCounter): every contract call is one request whose
// Credential is credential and whose method is the call's FakeOp, in the UTC
// minute clock reads when it is made. Without it the fake counts only what
// AddRequests adds. Names are not validated, so tests can script invalid counts.
func WithFakeRequestCounts(clock *TestClock, credential string) FakeConnectorOption {
	return func(f *FakeConnector) {
		f.countClock = clock
		f.countCredential = credential
	}
}

// WithFakeCredentialReports scripts reports in supplied configuration order.
// It copies reports and enables FakeOpCredentialReports in the call log and
// call hook. Sampling is not a source request, so it adds no request count.
// The reauthentication/selection wrappers inherit this option and interface.
func WithFakeCredentialReports(reports ...ingest.CredentialReport) FakeConnectorOption {
	return func(f *FakeConnector) { f.SetCredentialReports(reports...) }
}

// WithFakeTenant scripts a Tenant candidate for every successful StartCycle.
// Candidates are intentionally not validated here, so tests can exercise the
// callback's validation. The reauthentication/selection wrappers inherit it.
func WithFakeTenant(tenantID string) FakeConnectorOption {
	return func(f *FakeConnector) { f.SetTenant(tenantID) }
}

// WithFakeExhaustiveListing scripts the answer captured by Conversations.
// Only an explicit exhaustive wrapper exposes the capability; this option
// alone never opts a plain FakeConnector into the Cutover Purge.
func WithFakeExhaustiveListing(exhaustive bool) FakeConnectorOption {
	return func(f *FakeConnector) { f.SetExhaustiveListing(exhaustive) }
}

// SetExhaustiveListing changes the answer for subsequent Conversations calls.
// It does not change the evidence captured by a call that has already returned.
func (f *FakeConnector) SetExhaustiveListing(exhaustive bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exhaustiveListing = exhaustive
}

// FakeExternalIDReversed is a composition other than the core's
// default (`<message-id>@<conversation-id>`), for WithFakeExternalIDs.
func FakeExternalIDReversed(conversationID, messageID string) (string, error) {
	return messageID + "@" + conversationID, nil
}

// NewFakeConnector returns a fake that includes no conversation, knows
// no poster and holds no message.
func NewFakeConnector(opts ...FakeConnectorOption) *FakeConnector {
	f := &FakeConnector{
		membership: make(map[string]ingest.MembershipReport),
		partial:    make(map[string]ingest.MembershipReport),
		logs:       make(map[string][]ingest.Message),
		stalled:    make(map[string]bool),
		errs:       make(map[fakeErrKey]error),
		limits:     make(map[fakeErrKey]*ingest.Error),
		totals:     make(map[string]int),
	}
	for _, o := range opts {
		o(f)
	}
	return f
}

// ---------------------------------------------------------------------
// Script
// ---------------------------------------------------------------------

// SetConversations replaces the included conversations.
func (f *FakeConnector) SetConversations(convs ...ingest.Conversation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conversations = append([]ingest.Conversation(nil), convs...)
}

// SetMembership replaces one conversation's membership report. A
// conversation with none reports an empty, incomplete membership.
func (f *FakeConnector) SetMembership(conversationID string, r ingest.MembershipReport) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.membership[conversationID] = r
}

// SetPosterReports replaces the poster reports, in the order the
// source observed them. Posters returns them in this order.
func (f *FakeConnector) SetPosterReports(reports ...ingest.PosterReport) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.posters = append([]ingest.PosterReport(nil), reports...)
}

// Append adds messages to the end of their conversations' logs, in
// order. Each message goes to the log of its ConversationID.
func (f *FakeConnector) Append(msgs ...ingest.Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range msgs {
		f.logs[m.ConversationID] = append(f.logs[m.ConversationID], m)
	}
}

// SetStalled makes Fetch of one conversation make no progress while
// stalled is true: each page holds the messages after the cursor it was
// fetched from, as usual, but returns that same cursor and never
// reports CaughtUp.
func (f *FakeConnector) SetStalled(conversationID string, stalled bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stalled[conversationID] = stalled
}

// SetError makes op fail with err until cleared with a nil err.
// conversationID scopes Membership and Fetch failures to one
// conversation and is ignored (use "") for the instance-wide methods.
// A failing Membership returns the zero report (no report) unless
// SetMembershipFailure scripted a partial one.
func (f *FakeConnector) SetError(op FakeOp, conversationID string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if op != FakeOpMembership && op != FakeOpFetch {
		conversationID = ""
	}
	k := fakeErrKey{op: op, conversationID: conversationID}
	if err == nil {
		delete(f.errs, k)
		if op == FakeOpMembership {
			delete(f.partial, conversationID)
		}
		return
	}
	f.errs[k] = err
}

// SetRateLimit makes every call of op report limit to the runner's
// rate-limit observer (ingest.RateLimitObserver) before it returns, as a
// connector that waits out its source's limit does, until cleared with
// a nil limit. The call itself still answers as scripted (SetError
// decides whether it fails). conversationID scopes it as in SetError.
func (f *FakeConnector) SetRateLimit(op FakeOp, conversationID string, limit *ingest.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if op != FakeOpMembership && op != FakeOpFetch {
		conversationID = ""
	}
	k := fakeErrKey{op: op, conversationID: conversationID}
	if limit == nil {
		delete(f.limits, k)
		return
	}
	f.limits[k] = limit
}

// SetCondition makes CycleCondition return c (nil: none) until changed.
func (f *FakeConnector) SetCondition(c *ingest.Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.condition = c
}

// SetCredentialReports replaces the reports, preserving their supplied order.
// A call hook can use it at EndCycle or Reauthenticate to test final sampling.
// Inputs are intentionally not validated, to exercise the persistence boundary.
func (f *FakeConnector) SetCredentialReports(reports ...ingest.CredentialReport) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reportCredentials = true
	f.credentials = append([]ingest.CredentialReport(nil), reports...)
}

// CredentialReports returns a copy of the script. Unscripted it returns nil
// without logging a call, preserving existing fake behavior. When scripted,
// the hook runs outside the lock, as for other observed calls.
func (f *FakeConnector) CredentialReports() []ingest.CredentialReport {
	c := FakeCall{Op: FakeOpCredentialReports}
	f.mu.Lock()
	if !f.reportCredentials {
		f.mu.Unlock()
		return nil
	}
	f.calls = append(f.calls, c)
	hook := f.callHook
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ingest.CredentialReport(nil), f.credentials...)
}

// SetTenant replaces the candidate to bind at StartCycle, even if it is empty
// or malformed. Before any scripting, StartCycle makes no binding call.
func (f *FakeConnector) SetTenant(tenantID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tenantCandidate = tenantID
	f.tenantScripted = true
}

// UseTenantBinder stores the runner's callback without calling it or changing
// the call log, so an unscripted fake keeps its existing behavior.
func (f *FakeConnector) UseTenantBinder(bind func(context.Context, string) (string, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bindTenant = bind
}

// BindTenant invokes the installed callback with ctx and candidate. StartCycle
// uses it for the scripted candidate; a test may also call it directly to
// exercise binding before any cycle. Results are recorded before the call hook
// runs, outside the lock, and binding never counts as a source request.
func (f *FakeConnector) BindTenant(ctx context.Context, candidate string) (string, error) {
	f.mu.Lock()
	bind := f.bindTenant
	f.mu.Unlock()
	var result FakeTenantBinding
	if bind == nil {
		result.Err = errors.New("fake connector: tenant binder is not installed")
	} else {
		result.TenantID, result.Err = bind(ctx, candidate)
	}
	c := FakeCall{Op: FakeOpBindTenant}
	f.mu.Lock()
	f.tenantBindings = append(f.tenantBindings, result)
	f.calls = append(f.calls, c)
	hook := f.callHook
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	return result.TenantID, result.Err
}

// TakeTenantBindings returns the callback results since its previous call,
// then clears them. The returned slice is independent of the fake.
func (f *FakeConnector) TakeTenantBindings() []FakeTenantBinding {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]FakeTenantBinding(nil), f.tenantBindings...)
	f.tenantBindings = nil
	return out
}

// SetCallHook makes the fake call hook with each contract call after
// logging it (and after reporting any scripted rate limit), outside the
// fake's lock, from the goroutine making the call. Nil removes it.
func (f *FakeConnector) SetCallHook(hook func(FakeCall)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callHook = hook
}

// AddRequests counts n more requests of credential and method in the UTC
// minute of at, as if the connector had sent them. An empty or invalid
// credential is preserved for runner rejection tests.
func (f *FakeConnector) AddRequests(credential, method string, at time.Time, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countLocked(credential, method, at, n)
}

func (f *FakeConnector) countLocked(credential, method string, at time.Time, n int) {
	f.requests = append(f.requests, ingest.RequestCount{Credential: credential, Method: method, Minute: at.UTC().Truncate(time.Minute), Count: n})
	f.totals[method] += n
}

// CountedRequests returns every request the fake has counted since it
// was built, totaled across Credentials by method, whether or not
// TakeRequestCounts took it. TakeRequestCounts retains Credential identity.
func (f *FakeConnector) CountedRequests() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.totals))
	for m, n := range f.totals {
		out[m] = n
	}
	return out
}

// SetMembershipFailure makes Membership of one conversation fail
// part-way: it returns partial together with err, until cleared with
// SetError(FakeOpMembership, conversationID, nil).
func (f *FakeConnector) SetMembershipFailure(conversationID string, partial ingest.MembershipReport, err error) {
	f.SetError(FakeOpMembership, conversationID, err)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		f.partial[conversationID] = copyMembership(partial)
	}
}

// TakeCalls returns the calls logged since the last TakeCalls, in
// order, and clears the log.
func (f *FakeConnector) TakeCalls() []FakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.calls
	f.calls = nil
	return out
}

// ---------------------------------------------------------------------
// ingest.Connector
// ---------------------------------------------------------------------

// StartCycle logs the call and, if scripted, binds its Tenant. A callback
// failure fails the cycle and is also available through TakeTenantBindings.
func (f *FakeConnector) StartCycle(ctx context.Context) error {
	if err := f.record(FakeCall{Op: FakeOpStartCycle}); err != nil {
		return err
	}
	f.mu.Lock()
	candidate, scripted := f.tenantCandidate, f.tenantScripted
	f.mu.Unlock()
	if scripted {
		_, err := f.BindTenant(ctx, candidate)
		return err
	}
	return nil
}

// Conversations returns the scripted conversations.
func (f *FakeConnector) Conversations(context.Context) ([]ingest.Conversation, error) {
	err := f.record(FakeCall{Op: FakeOpConversations})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastExhaustive = f.exhaustiveListing
	if err != nil {
		return nil, err
	}
	return append([]ingest.Conversation(nil), f.conversations...), nil
}

// Membership returns the conversation's scripted report, or its
// scripted failure with the partial report scripted for it, if any.
func (f *FakeConnector) Membership(_ context.Context, conversationID string) (ingest.MembershipReport, error) {
	err := f.record(FakeCall{Op: FakeOpMembership, ConversationID: conversationID})
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		return copyMembership(f.partial[conversationID]), err
	}
	return copyMembership(f.membership[conversationID]), nil
}

func copyMembership(r ingest.MembershipReport) ingest.MembershipReport {
	return ingest.MembershipReport{
		Members:    append([]string(nil), r.Members...),
		Complete:   r.Complete,
		NonMembers: append([]string(nil), r.NonMembers...),
	}
}

// Posters returns the scripted reports the request selects, in script
// order. Requested posters with no report are omitted.
func (f *FakeConnector) Posters(_ context.Context, req ingest.PosterRequest) ([]ingest.PosterReport, error) {
	logged := ingest.PosterRequest{All: req.All, IDs: append([]string(nil), req.IDs...)}
	if err := f.record(FakeCall{Op: FakeOpPosters, Request: logged}); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	want := make(map[string]struct{}, len(req.IDs))
	for _, id := range req.IDs {
		want[id] = struct{}{}
	}
	out := make([]ingest.PosterReport, 0, len(f.posters))
	for _, p := range f.posters {
		if _, ok := want[p.ID]; req.All || ok {
			out = append(out, p)
		}
	}
	return out, nil
}

// Fetch returns the next page of the conversation's log after cursor.
func (f *FakeConnector) Fetch(_ context.Context, conversationID, cursor string) (ingest.FetchResult, error) {
	err := f.record(FakeCall{Op: FakeOpFetch, ConversationID: conversationID, Cursor: cursor})
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.clock != nil {
		f.clock.Advance(f.fetchStep)
	}
	if err != nil {
		return ingest.FetchResult{}, err
	}
	pos, perr := parseFakeCursor(cursor)
	log := f.logs[conversationID]
	if perr != nil || pos > len(log) {
		return ingest.FetchResult{}, ingest.NewError(ingest.ClassMalformedSource, "fake connector: unknown cursor")
	}
	end := pos + FakePageSize
	if end > len(log) {
		end = len(log)
	}
	res := ingest.FetchResult{
		Messages: append([]ingest.Message(nil), log[pos:end]...),
		Cursor:   fakeCursor(end),
		CaughtUp: end == len(log),
	}
	if f.stalled[conversationID] {
		res.Cursor, res.CaughtUp = cursor, false
	}
	return res, nil
}

// EndCycle logs the call.
func (f *FakeConnector) EndCycle(context.Context) error {
	return f.record(FakeCall{Op: FakeOpEndCycle})
}

// ExternalID composes `<conversation-id>:<message-id>`, the JSONL
// composition, or with the WithFakeExternalIDs function.
func (f *FakeConnector) ExternalID(conversationID, messageID string) (string, error) {
	if f.externalID != nil {
		return f.externalID(conversationID, messageID)
	}
	return FakeExternalID(conversationID, messageID), nil
}

// FakeExternalID is the external ID FakeConnector composes for a
// message.
func FakeExternalID(conversationID, messageID string) string {
	return conversationID + ":" + messageID
}

// ObserveRateLimits implements ingest.RateLimitObserver: report
// receives the limits SetRateLimit scripts.
func (f *FakeConnector) ObserveRateLimits(report func(*ingest.Error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observer = report
}

// CycleCondition implements ingest.ConditionReporter: the condition
// SetCondition scripted, or nil.
func (f *FakeConnector) CycleCondition() *ingest.Error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.condition
}

// TakeRequestCounts implements ingest.RequestCounter: the requests
// counted since the last call, one entry per count, and forgets them.
func (f *FakeConnector) TakeRequestCounts() []ingest.RequestCount {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.requests
	f.requests = nil
	return out
}

// record logs c, counts it as a request (WithFakeRequestCounts),
// reports its scripted rate limit and runs the call hook, then returns
// the scripted error of its method, if any.
func (f *FakeConnector) record(c FakeCall) error {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	if f.countClock != nil {
		f.countLocked(f.countCredential, string(c.Op), f.countClock.Now(), 1)
	}
	k := fakeErrKey{op: c.Op, conversationID: c.ConversationID}
	err, limit, observer, hook := f.errs[k], f.limits[k], f.observer, f.callHook
	f.mu.Unlock()
	if limit != nil && observer != nil {
		observer(limit)
	}
	if hook != nil {
		hook(c)
	}
	return err
}

const fakeCursorPrefix = "fake-pos-"

// FakeCursor is the cursor FakeConnector returns after the first pos
// messages of a conversation's log (pos >= 1). The start of the log is
// the empty cursor.
func FakeCursor(pos int) string { return fakeCursor(pos) }

func fakeCursor(pos int) string { return fakeCursorPrefix + strconv.Itoa(pos) }

func parseFakeCursor(c string) (int, error) {
	if c == "" {
		return 0, nil
	}
	if !strings.HasPrefix(c, fakeCursorPrefix) {
		return 0, fmt.Errorf("fake connector: cursor %q", c)
	}
	return strconv.Atoi(strings.TrimPrefix(c, fakeCursorPrefix))
}

// ---------------------------------------------------------------------
// Exhaustive listing
// ---------------------------------------------------------------------

// FakeExhaustiveConnector opts into ingest.ExhaustiveLister without adding
// optional methods to the base fake. Its default answer is false; script it
// with WithFakeExhaustiveListing or SetExhaustiveListing. All other fake
// options, errors, clocks and call hooks retain their existing behavior.
type FakeExhaustiveConnector struct {
	*FakeConnector
}

var _ ingest.ExhaustiveLister = (*FakeExhaustiveConnector)(nil)

// NewFakeExhaustiveConnector constructs an explicitly opted-in fake.
func NewFakeExhaustiveConnector(opts ...FakeConnectorOption) *FakeExhaustiveConnector {
	return &FakeExhaustiveConnector{FakeConnector: NewFakeConnector(opts...)}
}

// ConversationsExhaustive returns the answer captured by the latest listing
// call, logs the observation and runs SetCallHook without counting a request.
func (f *FakeExhaustiveConnector) ConversationsExhaustive() bool {
	return f.exhaustiveAnswer()
}

func (f *FakeConnector) exhaustiveAnswer() bool {
	c := FakeCall{Op: FakeOpConversationsExhaustive}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	answer, hook := f.lastExhaustive, f.callHook
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	return answer
}

// FakeExhaustiveReauthConnector retains FakeReauthConnector's behavior and
// adds only ExhaustiveLister. Neither capability is added to the base fake.
type FakeExhaustiveReauthConnector struct {
	*FakeReauthConnector
}

var (
	_ ingest.ExhaustiveLister = (*FakeExhaustiveReauthConnector)(nil)
	_ ingest.Reauthenticator  = (*FakeExhaustiveReauthConnector)(nil)
)

// NewFakeExhaustiveReauthConnector builds an opted-in reauthentication fake.
func NewFakeExhaustiveReauthConnector(opts ...FakeConnectorOption) *FakeExhaustiveReauthConnector {
	return &FakeExhaustiveReauthConnector{FakeReauthConnector: NewFakeReauthConnector(opts...)}
}

// ConversationsExhaustive shares the exhaustive fake's captured answer and
// observation hook; Reauthenticate keeps its normal script and call logging.
func (f *FakeExhaustiveReauthConnector) ConversationsExhaustive() bool {
	return f.exhaustiveAnswer()
}

// ---------------------------------------------------------------------
// Re-authentication
// ---------------------------------------------------------------------

// FakeReauthConnector is a FakeConnector with the optional
// re-authentication hook (ingest.Reauthenticator). Reauthenticate is
// logged as FakeOpReauthenticate (and counted as a request under
// WithFakeRequestCounts) and fails with the error
// SetError(FakeOpReauthenticate, "", err) scripts, else succeeds. The
// plain FakeConnector has no such hook.
type FakeReauthConnector struct {
	*FakeConnector
}

var _ ingest.Reauthenticator = (*FakeReauthConnector)(nil)

// NewFakeReauthConnector returns a FakeConnector built with opts, with
// the re-authentication hook.
func NewFakeReauthConnector(opts ...FakeConnectorOption) *FakeReauthConnector {
	return &FakeReauthConnector{FakeConnector: NewFakeConnector(opts...)}
}

// Reauthenticate implements ingest.Reauthenticator.
func (f *FakeReauthConnector) Reauthenticate(context.Context) error {
	return f.record(FakeCall{Op: FakeOpReauthenticate})
}

// ---------------------------------------------------------------------
// Selection view
// ---------------------------------------------------------------------

// FakeSelectingConnector is a FakeConnector with the optional
// selection view hook (ingest.ConversationSelector). UseSelectionView
// is logged as FakeOpUseSelectionView, in order with the other calls,
// and runs the call hook; it is not a source request, so it is never
// counted under WithFakeRequestCounts. Every view it is handed is kept
// for TakeViews. What the fake lists stays scripted (SetConversations):
// the view does not change it.
type FakeSelectingConnector struct {
	*FakeConnector
	// views are guarded by FakeConnector.mu.
	views []ingest.SelectionView
}

var _ ingest.ConversationSelector = (*FakeSelectingConnector)(nil)

// NewFakeSelectingConnector returns a FakeConnector built with opts,
// with the selection view hook.
func NewFakeSelectingConnector(opts ...FakeConnectorOption) *FakeSelectingConnector {
	return &FakeSelectingConnector{FakeConnector: NewFakeConnector(opts...)}
}

// UseSelectionView implements ingest.ConversationSelector: it logs the
// call and keeps v.
func (f *FakeSelectingConnector) UseSelectionView(v ingest.SelectionView) {
	c := FakeCall{Op: FakeOpUseSelectionView}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.views = append(f.views, v)
	hook := f.callHook
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
}

// TakeViews returns the views handed over since the last TakeViews, in
// order, and clears them.
func (f *FakeSelectingConnector) TakeViews() []ingest.SelectionView {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.views
	f.views = nil
	return out
}

// ---------------------------------------------------------------------
// Render step
// ---------------------------------------------------------------------

// FakeRenderFunc is what a FakeRenderer returns for a message.
type FakeRenderFunc func(m ingest.Message) (string, error)

// FakeRenderer is a scripted ingest.MessageRenderer: it logs every
// message it is asked to render, then returns what its render function
// returns for it. Safe for concurrent use. Construct with
// NewFakeRenderer.
type FakeRenderer struct {
	mu      sync.Mutex
	render  FakeRenderFunc
	renders []ingest.Message
}

var _ ingest.MessageRenderer = (*FakeRenderer)(nil)

// NewFakeRenderer returns a render step that renders with f. A nil f
// renders every message as "" (the default text).
func NewFakeRenderer(f FakeRenderFunc) *FakeRenderer {
	return &FakeRenderer{render: f}
}

// SetRender replaces the render function, as a source change that the
// render step would see (a referenced poster's rename) does. Nil
// renders every message as "".
func (r *FakeRenderer) SetRender(f FakeRenderFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.render = f
}

// RenderMessage logs m and returns the render function's result.
func (r *FakeRenderer) RenderMessage(_ context.Context, m ingest.Message) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.renders = append(r.renders, m)
	if r.render == nil {
		return "", nil
	}
	return r.render(m)
}

// TakeRenders returns the messages rendered since the last
// TakeRenders, in call order, and clears the log.
func (r *FakeRenderer) TakeRenders() []ingest.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.renders
	r.renders = nil
	return out
}

// FakeRenderMention returns a render function that appends a mention
// of the poster named name to the raw text (FakeRenderedText).
// SetRender(FakeRenderMention(other)) is then a rename of the mentioned
// poster that only the render step sees: the raw text stays as it was.
func FakeRenderMention(name string) FakeRenderFunc {
	return func(m ingest.Message) (string, error) {
		return FakeRenderedText(m.Text, name), nil
	}
}

// FakeRenderedText is the text FakeRenderMention renders for raw text
// mentioning the poster named name.
func FakeRenderedText(raw, name string) string {
	return raw + " @" + name
}

// FakeRenderingConnector is a FakeConnector with a render step: the
// scripted connector plus the FakeRenderer the runner hands to core.
type FakeRenderingConnector struct {
	*FakeConnector
	*FakeRenderer
}

var _ ingest.MessageRenderer = (*FakeRenderingConnector)(nil)

// NewFakeRenderingConnector returns a FakeConnector built with opts
// whose render step is r.
func NewFakeRenderingConnector(r *FakeRenderer, opts ...FakeConnectorOption) *FakeRenderingConnector {
	return &FakeRenderingConnector{FakeConnector: NewFakeConnector(opts...), FakeRenderer: r}
}

// ---------------------------------------------------------------------
// Contract value builders
// ---------------------------------------------------------------------

// FakeConversation is an included public channel with no name.
func FakeConversation(id string) ingest.Conversation {
	return ingest.Conversation{ID: id, Kind: ingest.ConversationPublicChannel}
}

// FakeNewMessage is a MessageNew in conversationID with id, author and
// raw text, posted at ContractEpoch. Optional fields (thread root,
// mentions, author name) are set on the returned value.
func FakeNewMessage(conversationID, id, authorID, text string) ingest.Message {
	return ingest.Message{
		Kind:           ingest.MessageNew,
		ConversationID: conversationID,
		ID:             id,
		AuthorID:       authorID,
		Timestamp:      ContractEpoch,
		Text:           text,
	}
}

// FakeEditMessage is a MessageEdit carrying a message's new raw text.
func FakeEditMessage(conversationID, id, text string) ingest.Message {
	return ingest.Message{Kind: ingest.MessageEdit, ConversationID: conversationID, ID: id, Text: text}
}

// FakeDeleteMessage is a MessageDelete of a message.
func FakeDeleteMessage(conversationID, id string) ingest.Message {
	return ingest.Message{Kind: ingest.MessageDelete, ConversationID: conversationID, ID: id}
}

// ---------------------------------------------------------------------
// Ingest gate
// ---------------------------------------------------------------------

// FakeIngestGateReason is the refusal reason FakeIngestGate reports.
const FakeIngestGateReason = "test ingest gate: upgrade window"

// FakeIngestGate is a switchable core.IngestChecker: it refuses while
// closed (an upgrade window) and admits while open. It starts open.
type FakeIngestGate struct {
	mu     sync.Mutex
	closed bool
}

var _ core.IngestChecker = (*FakeIngestGate)(nil)

// Close makes the gate refuse.
func (g *FakeIngestGate) Close() { g.set(true) }

// Open makes the gate admit.
func (g *FakeIngestGate) Open() { g.set(false) }

func (g *FakeIngestGate) set(closed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = closed
}

// IngestRefusalReason implements core.IngestChecker.
func (g *FakeIngestGate) IngestRefusalReason(context.Context) (string, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return FakeIngestGateReason, true
	}
	return "", false
}

// ---------------------------------------------------------------------
// Store and rig
// ---------------------------------------------------------------------

// OpenEmptyStore opens a fresh store with no items in a temp state
// directory and returns it as a Handle (Store, Sink, StateDir), so
// Restart works on it. Cleanup closes the store.
func OpenEmptyStore(tb testing.TB) *Handle {
	tb.Helper()
	dir := tb.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		tb.Fatalf("testkit.OpenEmptyStore: open store at %q: %v", dir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return &Handle{Store: s, Sink: core.NewIngestSink(s), StateDir: dir}
}

// ConnectorRig is the connector core over an empty store, with the
// test clock and a switchable ingest gate wired in.
type ConnectorRig struct {
	Handle *Handle
	Clock  *TestClock
	Gate   *FakeIngestGate
	Core   *core.ConnectorCore
}

// NewConnectorRig opens an empty store and builds the connector core
// over its sink, with a TestClock at ContractEpoch and an open gate.
func NewConnectorRig(tb testing.TB) *ConnectorRig {
	tb.Helper()
	r := &ConnectorRig{
		Handle: OpenEmptyStore(tb),
		Clock:  NewTestClock(time.Time{}),
		Gate:   &FakeIngestGate{},
	}
	r.buildCore(tb)
	return r
}

// Restart closes and reopens the store (testkit.Restart) and rebuilds
// the connector core over the new sink with the same clock and gate.
// Handles from the old core (instances, runners) must be rebuilt: the
// in-memory state they kept is gone, as after a process restart.
func (r *ConnectorRig) Restart(tb testing.TB) {
	tb.Helper()
	Restart(tb, r.Handle)
	r.buildCore(tb)
}

// Instance returns the core handle of one instance, fataling on error.
func (r *ConnectorRig) Instance(tb testing.TB, name string) *core.ConnectorInstance {
	tb.Helper()
	ci, err := r.Core.Instance(name)
	if err != nil {
		tb.Fatalf("testkit.ConnectorRig.Instance(%q): %v", name, err)
	}
	return ci
}

// MemberRows returns a conversation's membership rows as native poster
// ID -> current, fataling on error.
func MemberRows(tb testing.TB, ci *core.ConnectorInstance, conversationID string) map[string]bool {
	tb.Helper()
	ms, err := ci.Memberships(context.Background(), conversationID)
	if err != nil {
		tb.Fatalf("testkit.MemberRows(%q): %v", conversationID, err)
	}
	out := make(map[string]bool, len(ms))
	for _, m := range ms {
		out[strings.TrimPrefix(m.PosterID, ci.Name()+":")] = m.IsCurrent
	}
	return out
}

func (r *ConnectorRig) buildCore(tb testing.TB) {
	tb.Helper()
	r.Handle.Sink.SetIngestAvailability(r.Gate)
	cc, err := core.NewConnectorCore(r.Handle.Sink, core.WithConnectorClock(r.Clock))
	if err != nil {
		tb.Fatalf("testkit.ConnectorRig: %v", err)
	}
	r.Core = cc
}
