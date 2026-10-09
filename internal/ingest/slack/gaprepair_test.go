package slack

// Tests: gap-repair orchestration + composite health signals
// (ticket t3.o7w.jy.it.98).
//
// # Scope
//
// gaprepair.go stitches Tail → GapFetcher → Reconciler → MarkStore
// together on every Socket-Mode (re)connect and exposes
// GapRepairComplete() for the composite health signal. The tests
// below drive a real *GapRepairer (built via NewGapRepairer over the
// same narrow-interface fakes established for gapfetch_test.go /
// reconcile_test.go) through the acceptance clauses:
//
//   - HWMs are passed as fetch lower bounds: fakeHistoryAPI records
//     the `oldest` param per channel; asserted equal to tsFromTime(hwm).
//   - All eligible channels processed: the union of "has HWM" and
//     "bot-visible without HWM" is traversed.
//   - HWM advanced to newest reconciled ts on success.
//   - HWM NOT advanced on failure (fetch or reconcile error).
//   - HWM unchanged when nothing was fetched AND the channel already
//     had an HWM (idempotent no-op reconnect).
//   - GapRepairComplete: false at reconnect start; true only after
//     every channel succeeded AND every live event buffered during the
//     pass has been dispatched (b.1dy); stays false if any channel
//     fails or the pass's connection closes mid-drain; a reconnect
//     re-arms it to false and the new pass's outcome governs.
//   - A reconnect during a running pass, in its repair or its drain,
//     is not ignored: the running pass does not mark complete, and one
//     fresh pass on the latest reconnect's ctx fetches the gap again
//     before the still-buffered live events are dispatched (b.xbc). A
//     reconnect during that fresh pass hands over again.
//   - slack-go's own redial inside one tail connection (Connecting,
//     then Connected, on the same SocketConnection) after a pass has
//     completed, driven through a real Tail wired to the repairer as
//     serve wires it, is a reconnect like any other: the composite
//     health signal reads false from its Connecting, its Connected
//     clears GapRepairComplete and starts a fresh pass that fetches the
//     gap again, and both read true only once that pass has completed
//     (b.taw). A redial during a pass reaches the repairer as a
//     reconnect on the pass's own ctx, a case of the b.xbc tests.
//   - A connection that closes during the drain does not cut short the
//     dispatch in flight, which finishes or runs out of time
//     (drainDispatchTimeout), and does not wedge the repairer: the next
//     connect starts a fresh pass, which dispatches the undrained and
//     later live events in arrival order (b.6eo).
//   - Composite health (slack.Health): true iff TailConnected AND
//     GapRepairComplete.
//   - Live events arriving during a repair pass are buffered and
//     dispatched IN ORDER after the repair completes.
//   - Wait (which serve calls before closing the store, b.6d6) blocks
//     until every repair pass OnConnect started has returned, including
//     a pass handed over to a reconnect.
//   - Config validation.
//
// # Waiting
//
// OnConnect's only completion signal is Wait, which is itself under
// test, and a pass that a closed connection ends early, or that hands
// over to a reconnect, leaves no other trace. Tests that must know a repair
// pass has returned, that must observe the drain mid-way, or that must
// observe Wait still blocked, therefore run in a testing/synctest
// bubble and step with synctest.Wait, which returns once every other
// goroutine in the bubble is blocked on a bubble channel or has exited
// (Run idle on its event channel, the pass parked in a held lister or
// sink, or returned). No step in them waits on wall-clock time; a step
// that needs a bound to elapse (a buffered dispatch running out of
// time) sleeps on the bubble's fake clock, which jumps ahead once every
// goroutine in the bubble is blocked. The other tests poll an
// observable condition with waitForOrch under a wall-clock deadline.
//
// # No-literals discipline
//
// Fixture strings are `orch*`-prefixed constants at the top of the
// file, disjoint from every other test file's family.

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ---------------------------------------------------------------------
// Orchestration-only fixture constants.
// ---------------------------------------------------------------------

const (
	orchChanIDA = "C0ORCHAAAA1"
	orchChanIDB = "C0ORCHBBBB2"
	orchChanIDC = "C0ORCHCCCC3"

	orchChanNameA = "orch-alpha"
	orchChanNameB = "orch-beta"
	orchChanNameC = "orch-gamma"

	// Timestamps for the multi-channel + advance-HWM cases. Values
	// chosen so tsFromTime round-trips cleanly (microsecond precision).
	orchTsHWMA    = "1700000000.000100" // stored HWM for channel A
	orchTsNewA    = "1700000500.000100" // newest fetched ts for channel A
	orchTsHWMB    = "1700000100.000100" // stored HWM for channel B
	orchTextA     = "orch fixture body A"
	orchTextB     = "orch fixture body B"
	orchLiveTextX = "orch live event X"
	orchLiveTextY = "orch live event Y"
	orchLiveTextZ = "orch live event Z"
	orchLiveTextW = "orch live event W"
)

// ---------------------------------------------------------------------
// fakeMarks — MarkStore with Get / Set / Snapshot, records Set calls
// so a test can assert HWM advancement per channel.
// ---------------------------------------------------------------------

type orchSetCall struct {
	channelID string
	ts        time.Time
}

type fakeMarks struct {
	mu       sync.Mutex
	hwm      map[string]time.Time
	sets     []orchSetCall
	setErrOn map[string]error // channelID → err
}

func newFakeMarks() *fakeMarks {
	return &fakeMarks{hwm: map[string]time.Time{}, setErrOn: map[string]error{}}
}

func (f *fakeMarks) seed(id string, t time.Time) *fakeMarks {
	f.hwm[id] = t
	return f
}

func (f *fakeMarks) Get(id string) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hwm[id]
}

func (f *fakeMarks) Set(id string, ts time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sets = append(f.sets, orchSetCall{id, ts})
	if err, ok := f.setErrOn[id]; ok {
		return err
	}
	f.hwm[id] = ts
	return nil
}

func (f *fakeMarks) Snapshot() map[string]time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]time.Time, len(f.hwm))
	for k, v := range f.hwm {
		out[k] = v
	}
	return out
}

func (f *fakeMarks) setCalls() []orchSetCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]orchSetCall, len(f.sets))
	copy(out, f.sets)
	return out
}

// ---------------------------------------------------------------------
// fakeTailSignal — narrow tailConnectedSource for composite-health
// tests. atomic bool via mutex (test-only; no perf concern).
// ---------------------------------------------------------------------

type fakeTailSignal struct {
	mu        sync.Mutex
	connected bool
}

func (f *fakeTailSignal) set(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = v
}

func (f *fakeTailSignal) TailConnected() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connected
}

// ---------------------------------------------------------------------
// Wiring helper — builds a real GapRepairer with all dependencies fake.
//
// The returned struct exposes every seam so a test can prod any layer.
// ---------------------------------------------------------------------

type orchRig struct {
	repairer   *GapRepairer
	fetcher    *GapFetcher
	reconciler *Reconciler
	dispatcher *Dispatcher
	sink       *recordingSink // what the dispatcher stored
	held       *heldSink      // set by withHeldSink; sits in front of sink
	marks      *fakeMarks
	histAPI    *fakeHistoryAPI
	lister     *fakeEligibleLister
	stored     *fakeLister // reconciler's stored-items lister
	log        *bytes.Buffer
}

// fakeEligibleLister is the EligibleChannelLister seam. It records
// call count so a test can assert enumerate-once-per-connect.
// holds[i], when non-nil, parks the i-th List call until it is closed
// (or ctx is cancelled), so a test can keep a repair pass in flight.
type fakeEligibleLister struct {
	mu       sync.Mutex
	channels []Channel
	err      error
	calls    int
	holds    []chan struct{}
}

func newFakeEligibleLister(chs ...Channel) *fakeEligibleLister {
	return &fakeEligibleLister{channels: chs}
}

func (f *fakeEligibleLister) List(ctx context.Context) ([]Channel, error) {
	f.mu.Lock()
	var hold chan struct{}
	if f.calls < len(f.holds) {
		hold = f.holds[f.calls]
	}
	f.calls++
	err := f.err
	out := make([]Channel, len(f.channels))
	copy(out, f.channels)
	f.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// listCalls returns how many List calls were made, parked or finished:
// one per repair pass.
func (f *fakeEligibleLister) listCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// heldSink is the dispatcher's ingest.Sink under withHeldSink. Every
// Emit parks until release is closed, then stores the event in the
// rig's recordingSink; an Emit whose ctx is cancelled first returns
// ctx.Err() and stores nothing. attempts counts every Emit, parked or
// finished, so a test can tell where a drain stopped.
type heldSink struct {
	inner   *recordingSink
	release chan struct{}

	mu       sync.Mutex
	attempts int
}

func (s *heldSink) Emit(ctx context.Context, ev ingest.Event) error {
	s.mu.Lock()
	s.attempts++
	s.mu.Unlock()
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.inner.Emit(ctx, ev)
}

func (s *heldSink) attemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

// pushLiveText sends one live channel message carrying text into the
// repairer's event stream.
func pushLiveText(events chan<- socketmode.Event, text string) {
	m := plainInnerMessage()
	m.Text = text
	events <- wrapEvent(m)
}

// storedTexts returns the text of every event the sink stored, in
// order, failing the test on any event that is not a new item.
func storedTexts(t *testing.T, sink *recordingSink) []string {
	t.Helper()
	var out []string
	for i, ev := range sink.snapshot() {
		if ev.Kind != ingest.KindNewItem || ev.NewItem == nil {
			t.Fatalf("stored event %d: Kind=%q NewItem=%v; want a new item", i, ev.Kind, ev.NewItem)
		}
		out = append(out, ev.NewItem.Text)
	}
	return out
}

func buildOrchRig(t *testing.T, opts ...func(*orchRigOpts)) *orchRig {
	t.Helper()
	o := &orchRigOpts{}
	for _, opt := range opts {
		opt(o)
	}

	histAPI := newFakeHistoryAPI()
	fetcher, err := NewGapFetcher(GapFetcherConfig{API: histAPI})
	if err != nil {
		t.Fatalf("NewGapFetcher: %v", err)
	}

	// The reconciler needs a Dispatcher + a StoredItemsLister. The
	// Dispatcher needs a Resolver preloaded with every channel we test
	// against. Preload all three orch channels — tests that only use
	// two still get a valid resolver.
	resolver := newFakeResolver().
		with(orchChanIDA, orchChanNameA, KindPublicChannel).
		with(orchChanIDB, orchChanNameB, KindPublicChannel).
		with(orchChanIDC, orchChanNameC, KindPublicChannel)
	log := &bytes.Buffer{}
	sink := &recordingSink{}
	var held *heldSink
	var dispatchSink ingest.Sink = sink
	if o.holdSink {
		held = &heldSink{inner: sink, release: make(chan struct{})}
		dispatchSink = held
	}
	dispatcher, err := NewDispatcher(DispatcherConfig{
		Sink:      dispatchSink,
		Resolver:  resolver,
		Permalink: NewPermalinker(fixWorkspaceBaseURL),
		LogSink:   log,
	})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	stored := newFakeLister(o.storedItems...)
	reconciler, err := NewReconciler(ReconcilerConfig{
		Dispatcher: dispatcher,
		Lister:     stored,
		LogSink:    log,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	marks := newFakeMarks()
	for _, s := range o.markSeeds {
		marks.seed(s.id, s.ts)
	}
	lister := newFakeEligibleLister(o.eligible...)
	lister.holds = o.listerHolds

	cfg := GapRepairerConfig{
		Fetcher:    fetcher,
		Reconciler: reconciler,
		Marks:      marks,
		Lister:     lister,
		Dispatcher: dispatcher,
		LogSink:    log,
	}
	if o.clock != nil {
		cfg.Clock = o.clock
	}
	r, err := NewGapRepairer(cfg)
	if err != nil {
		t.Fatalf("NewGapRepairer: %v", err)
	}
	return &orchRig{
		repairer:   r,
		fetcher:    fetcher,
		reconciler: reconciler,
		dispatcher: dispatcher,
		sink:       sink,
		held:       held,
		marks:      marks,
		histAPI:    histAPI,
		lister:     lister,
		stored:     stored,
		log:        log,
	}
}

type orchMarkSeed struct {
	id string
	ts time.Time
}

type orchRigOpts struct {
	eligible    []Channel
	markSeeds   []orchMarkSeed
	storedItems []StoredItem
	clock       func() time.Time
	listerHolds []chan struct{}
	holdSink    bool
}

func withEligible(chs ...Channel) func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.eligible = chs }
}
func withMarks(seeds ...orchMarkSeed) func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.markSeeds = seeds }
}
func withStored(items ...StoredItem) func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.storedItems = items }
}
func withClock(clk func() time.Time) func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.clock = clk }
}

// withListerHolds parks the i-th eligible-channel List call on
// holds[i] (nil: that call is not held).
func withListerHolds(holds ...chan struct{}) func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.listerHolds = holds }
}

// withHeldSink puts a heldSink in front of the rig's recordingSink.
func withHeldSink() func(*orchRigOpts) {
	return func(o *orchRigOpts) { o.holdSink = true }
}

// waitForOrch polls until check() returns true or the timeout elapses. Used
// to await goroutine-driven state transitions (repair completion,
// buffer drain) without a fixed sleep.
func waitForOrch(t *testing.T, timeout time.Duration, msg string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, msg)
}

// ---------------------------------------------------------------------
// TestGapRepairer_NewValidation — every required seam is enforced.
// ---------------------------------------------------------------------

func TestGapRepairer_NewValidation(t *testing.T) {
	t.Parallel()

	histAPI := newFakeHistoryAPI()
	fetcher, err := NewGapFetcher(GapFetcherConfig{API: histAPI})
	if err != nil {
		t.Fatalf("NewGapFetcher: %v", err)
	}
	resolver := newFakeResolver()
	d, _ := buildDispatcher(t, resolver, nil, nil)
	reconciler, err := NewReconciler(ReconcilerConfig{Dispatcher: d, Lister: newFakeLister()})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	marks := newFakeMarks()
	lister := newFakeEligibleLister()

	base := GapRepairerConfig{
		Fetcher: fetcher, Reconciler: reconciler, Marks: marks,
		Lister: lister, Dispatcher: d,
	}
	// Sanity: the full config works.
	if _, err := NewGapRepairer(base); err != nil {
		t.Fatalf("expected valid config to succeed: %v", err)
	}

	nilChecks := []struct {
		name   string
		mutate func(GapRepairerConfig) GapRepairerConfig
	}{
		{"Fetcher", func(c GapRepairerConfig) GapRepairerConfig { c.Fetcher = nil; return c }},
		{"Reconciler", func(c GapRepairerConfig) GapRepairerConfig { c.Reconciler = nil; return c }},
		{"Marks", func(c GapRepairerConfig) GapRepairerConfig { c.Marks = nil; return c }},
		{"Lister", func(c GapRepairerConfig) GapRepairerConfig { c.Lister = nil; return c }},
		{"Dispatcher", func(c GapRepairerConfig) GapRepairerConfig { c.Dispatcher = nil; return c }},
	}
	for _, tc := range nilChecks {
		tc := tc
		t.Run("nil "+tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewGapRepairer(tc.mutate(base)); err == nil {
				t.Errorf("expected error for nil %s", tc.name)
			}
		})
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_HWMPassedAsFetchLowerBound — the HWM stored for a
// channel becomes the `oldest` param on the fetcher's history call.
// ---------------------------------------------------------------------

func TestGapRepairer_HWMPassedAsFetchLowerBound(t *testing.T) {
	t.Parallel()

	hwmA, err := parseTs(orchTsHWMA)
	if err != nil {
		t.Fatalf("parseTs: %v", err)
	}
	rig := buildOrchRig(t,
		withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
		withMarks(orchMarkSeed{orchChanIDA, hwmA}),
	)
	// Empty page → repair completes cleanly.
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

	ctx := context.Background()
	rig.repairer.OnConnect(ctx)
	waitForOrch(t, 2*time.Second, "gapComplete true", rig.repairer.GapRepairComplete)

	calls := rig.histAPI.callsFor(orchChanIDA)
	if len(calls) != 1 {
		t.Fatalf("history calls = %d, want 1", len(calls))
	}
	wantOldest := tsFromTime(hwmA)
	if calls[0].oldest != wantOldest {
		t.Errorf("oldest param = %q, want %q (stored HWM)", calls[0].oldest, wantOldest)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_AllEligibleProcessed — the union of "has HWM" and
// "bot-visible without HWM" is traversed.
// ---------------------------------------------------------------------

func TestGapRepairer_AllEligibleProcessed(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	// A is in the marks store only; B is bot-visible only (no HWM); C
	// is both. All three should be fetched exactly once.
	hwmC, _ := parseTs(orchTsHWMB)
	rig := buildOrchRig(t,
		withEligible(
			Channel{ID: orchChanIDB, Name: orchChanNameB, Kind: KindPublicChannel},
			Channel{ID: orchChanIDC, Name: orchChanNameC, Kind: KindPublicChannel},
		),
		withMarks(
			orchMarkSeed{orchChanIDA, hwmA},
			orchMarkSeed{orchChanIDC, hwmC},
		),
	)
	// Empty fetch for all — the point is enumeration, not payload.
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
	rig.histAPI.push(orchChanIDB, gapAPIStep{resp: gapResp(nil, false, "")})
	rig.histAPI.push(orchChanIDC, gapAPIStep{resp: gapResp(nil, false, "")})

	rig.repairer.OnConnect(context.Background())
	waitForOrch(t, 2*time.Second, "gapComplete true", rig.repairer.GapRepairComplete)

	for _, id := range []string{orchChanIDA, orchChanIDB, orchChanIDC} {
		if got := len(rig.histAPI.callsFor(id)); got != 1 {
			t.Errorf("history calls for %s = %d, want 1", id, got)
		}
	}
	if rig.lister.calls != 1 {
		t.Errorf("eligible lister called %d times, want 1", rig.lister.calls)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_HWMAdvancedToNewestFetched — success advances the
// channel's HWM to the newest reconciled ts.
// ---------------------------------------------------------------------

func TestGapRepairer_HWMAdvancedToNewestFetched(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	newestA, _ := parseTs(orchTsNewA)
	rig := buildOrchRig(t,
		withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
		withMarks(orchMarkSeed{orchChanIDA, hwmA}),
	)
	page := []slack.Message{gapMsg(orchTsNewA, orchTextA)}
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})

	rig.repairer.OnConnect(context.Background())
	waitForOrch(t, 2*time.Second, "gapComplete true", rig.repairer.GapRepairComplete)

	sets := rig.marks.setCalls()
	if len(sets) != 1 {
		t.Fatalf("marks.Set calls = %d, want 1", len(sets))
	}
	if sets[0].channelID != orchChanIDA {
		t.Errorf("set channel = %q, want %q", sets[0].channelID, orchChanIDA)
	}
	if !sets[0].ts.Equal(newestA) {
		t.Errorf("set ts = %v, want %v (newest fetched)", sets[0].ts, newestA)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_HWMUnchangedOnIdempotentEmptyReconnect — a channel
// with an existing HWM and no new messages sees NO Set call; the HWM
// stays put.
// ---------------------------------------------------------------------

func TestGapRepairer_HWMUnchangedOnIdempotentEmptyReconnect(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	rig := buildOrchRig(t,
		withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
		withMarks(orchMarkSeed{orchChanIDA, hwmA}),
	)
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

	rig.repairer.OnConnect(context.Background())
	waitForOrch(t, 2*time.Second, "gapComplete true", rig.repairer.GapRepairComplete)

	if got := rig.marks.setCalls(); len(got) != 0 {
		t.Errorf("marks.Set calls = %d, want 0 on empty reconnect (idempotent)", len(got))
	}
	if !rig.marks.Get(orchChanIDA).Equal(hwmA) {
		t.Errorf("HWM after no-op reconnect = %v, want unchanged %v", rig.marks.Get(orchChanIDA), hwmA)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_HWMNotAdvancedOnFailure — a fetch failure on
// channel A leaves A's HWM untouched; a sibling channel B still
// advances normally.
// ---------------------------------------------------------------------

func TestGapRepairer_HWMNotAdvancedOnFailure(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	hwmB, _ := parseTs(orchTsHWMB)
	rig := buildOrchRig(t,
		withEligible(
			Channel{ID: orchChanIDA, Kind: KindPublicChannel},
			Channel{ID: orchChanIDB, Kind: KindPublicChannel},
		),
		withMarks(orchMarkSeed{orchChanIDA, hwmA}, orchMarkSeed{orchChanIDB, hwmB}),
	)
	// A fails; B succeeds with a new message.
	rig.histAPI.push(orchChanIDA, gapAPIStep{err: errors.New("channel A history down")})
	newestForB, _ := parseTs(orchTsNewA) // reuse orchTsNewA as B's newest
	rig.histAPI.push(orchChanIDB, gapAPIStep{resp: gapResp([]slack.Message{gapMsg(orchTsNewA, orchTextB)}, false, "")})

	rig.repairer.OnConnect(context.Background())
	// Wait for repair to finish. Since A failed, gapComplete stays
	// false — poll until every eligible channel was seen instead.
	waitForOrch(t, 2*time.Second, "channel B fetched", func() bool {
		return len(rig.histAPI.callsFor(orchChanIDB)) > 0
	})
	// Give the finishRepair defer a moment to run (repair goroutine has
	// to exit runRepair before markSuccess/markFailed observe).
	waitForOrch(t, 2*time.Second, "at least one Set for B", func() bool {
		for _, s := range rig.marks.setCalls() {
			if s.channelID == orchChanIDB {
				return true
			}
		}
		return false
	})

	sets := rig.marks.setCalls()
	// Channel A must NOT appear in the Set log.
	for _, s := range sets {
		if s.channelID == orchChanIDA {
			t.Errorf("marks.Set called for failed channel A: %+v; want no advance", s)
		}
	}
	// Channel B must have exactly one advance to orchTsNewA.
	var bSets []orchSetCall
	for _, s := range sets {
		if s.channelID == orchChanIDB {
			bSets = append(bSets, s)
		}
	}
	if len(bSets) != 1 || !bSets[0].ts.Equal(newestForB) {
		t.Errorf("channel B sets = %+v, want single set to %v", bSets, newestForB)
	}
	// A's HWM stays at its seeded value.
	if !rig.marks.Get(orchChanIDA).Equal(hwmA) {
		t.Errorf("channel A HWM = %v, want unchanged %v", rig.marks.Get(orchChanIDA), hwmA)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_GapCompleteTransitions — the edges required by the
// AC: false before and at reconnect start, true after a clean pass,
// and false again from a new OnConnect until the new pass's own
// outcome. The "stays false when any channel fails" edge, with live
// events buffered, is a case of
// TestGapRepairer_CompleteOnlyAfterBufferedEventsDrained.
// ---------------------------------------------------------------------

func TestGapRepairer_GapCompleteTransitions(t *testing.T) {
	t.Parallel()

	t.Run("false at reconnect start, true after all succeed", func(t *testing.T) {
		t.Parallel()

		hwmA, _ := parseTs(orchTsHWMA)
		rig := buildOrchRig(t,
			withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
			withMarks(orchMarkSeed{orchChanIDA, hwmA}),
		)
		// Initial state (before any connect): defensively false.
		if rig.repairer.GapRepairComplete() {
			t.Fatalf("GapRepairComplete = true before OnConnect; want false")
		}
		rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

		rig.repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "gapComplete true after clean pass", rig.repairer.GapRepairComplete)
	})

	t.Run("re-flips false on a new OnConnect after prior success", func(t *testing.T) {
		t.Parallel()

		// Pass 1 succeeds and returns. The reconnect's pass 2 is held at
		// the lister, buffers a live event, then fails on channel A: the
		// flag reads false from the reconnect on, through pass 2's drain
		// and after it, so pass 1's success never shows through. Runs in
		// a synctest bubble (see the file comment, Waiting).
		synctest.Test(t, func(t *testing.T) {
			hold := make(chan struct{})
			rig := buildOrchRig(t,
				withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
				withListerHolds(nil, hold),
			)
			rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
			rig.histAPI.push(orchChanIDA, gapAPIStep{err: errors.New("channel A history down")})

			events := make(chan socketmode.Event)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go rig.repairer.Run(ctx, events)

			rig.repairer.OnConnect(ctx)
			synctest.Wait() // pass 1 returned
			if !rig.repairer.GapRepairComplete() {
				t.Fatalf("GapRepairComplete = false after a clean first pass; want true")
			}

			rig.repairer.OnConnect(ctx)
			if rig.repairer.GapRepairComplete() {
				t.Fatalf("GapRepairComplete = true right after a reconnect; want false")
			}
			synctest.Wait() // pass 2 parked in the lister
			pushLiveText(events, orchLiveTextX)
			synctest.Wait() // Run buffered the event
			if rig.repairer.GapRepairComplete() {
				t.Fatalf("GapRepairComplete = true while the reconnect's pass is in flight; want false")
			}

			close(hold)
			synctest.Wait() // pass 2 returned
			if rig.repairer.GapRepairComplete() {
				t.Errorf("GapRepairComplete = true after the reconnect's pass failed; want false (the earlier success must not show through)")
			}
			if got, want := storedTexts(t, rig.sink), []string{orchLiveTextX}; !slices.Equal(got, want) {
				t.Errorf("stored live events = %q, want %q (pass 2 drains its buffer even on failure)", got, want)
			}
		})
	})
}

// ---------------------------------------------------------------------
// TestHealth_Composite — TailConnected && GapRepairComplete, all four
// combinations.
// ---------------------------------------------------------------------

func TestHealth_Composite(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	rig := buildOrchRig(t,
		withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
		withMarks(orchMarkSeed{orchChanIDA, hwmA}),
	)
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

	tail := &fakeTailSignal{}
	h := NewHealth(tail, rig.repairer)

	// Neither → false.
	if h.IngestHealthy() {
		t.Errorf("initial IngestHealthy = true, want false (both signals red)")
	}
	// Tail only → false.
	tail.set(true)
	if h.IngestHealthy() {
		t.Errorf("IngestHealthy = true with only tail up; want false (gap repair not complete)")
	}
	// Repair only → false.
	tail.set(false)
	rig.repairer.OnConnect(context.Background())
	waitForOrch(t, 2*time.Second, "gapComplete true", rig.repairer.GapRepairComplete)
	if h.IngestHealthy() {
		t.Errorf("IngestHealthy = true with tail down; want false")
	}
	// Both → true.
	tail.set(true)
	if !h.IngestHealthy() {
		t.Errorf("IngestHealthy = false with both signals green; want true")
	}
	// Independent accessors still return their own signals.
	if !h.TailConnected() || !h.GapRepairComplete() {
		t.Errorf("component signals disagree: tail=%v gap=%v", h.TailConnected(), h.GapRepairComplete())
	}
}

func TestHealth_NilSources(t *testing.T) {
	t.Parallel()

	h := NewHealth(nil, nil)
	if h.TailConnected() || h.GapRepairComplete() || h.IngestHealthy() {
		t.Errorf("nil-source Health returned a true signal; all must be false")
	}
	// A nil *Health receiver also returns false rather than panicking.
	var nh *Health
	if nh.TailConnected() || nh.GapRepairComplete() || nh.IngestHealthy() {
		t.Errorf("nil *Health receiver returned true")
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_CompleteOnlyAfterBufferedEventsDrained — the D4 rule
// and b.1dy. Live events that arrive while a repair pass is in flight
// are buffered, not dispatched; once the pass ends they are dispatched
// in arrival order; and GapRepairComplete turns true only after the
// last of them has been stored, and only if every channel repaired.
//
// Each case holds the pass at the eligible-channel lister, pushes its
// live events (two, or one), releases the pass, and lets the drain park
// in the first Sink.Emit, where the flag must still read false. The
// case then releases the sink, in the cancel case only after cancelling
// the repair ctx (the pass's connection closes, on a reconnect or at
// shutdown, during the last buffered dispatch), and checks the flag and
// the stored events once the pass has returned. The cancel does not cut
// that dispatch short, so the event is stored and the buffer ends
// empty, yet the flag must stay false: the closed connection opened a
// gap no pass has fetched. A cancel with events still buffered is
// TestGapRepairer_ConnectionClosedMidDrainNextConnectRepairs. Runs in a
// synctest bubble (see the file comment, Waiting).
// ---------------------------------------------------------------------

func TestGapRepairer_CompleteOnlyAfterBufferedEventsDrained(t *testing.T) {
	t.Parallel()

	chA := Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}
	chB := Channel{ID: orchChanIDB, Name: orchChanNameB, Kind: KindPublicChannel}
	emptyPage := gapAPIStep{resp: gapResp(nil, false, "")}
	bothLive := []string{orchLiveTextX, orchLiveTextY}

	cases := []struct {
		name     string
		eligible []Channel
		history  map[string]gapAPIStep
		// live is the live events pushed while the pass is in flight.
		live []string
		// cancelDrain cancels the repair ctx while the first buffered
		// event is parked in Sink.Emit, before releasing the sink.
		cancelDrain  bool
		wantComplete bool
		wantStored   []string
		wantAttempts int // Sink.Emit calls, parked or finished
	}{
		{
			name:         "every channel repaired: complete once both buffered events are stored",
			eligible:     []Channel{chA},
			history:      map[string]gapAPIStep{orchChanIDA: emptyPage},
			live:         bothLive,
			wantComplete: true,
			wantStored:   bothLive,
			wantAttempts: 2,
		},
		{
			name:         "no eligible channels (vacuous success): complete once both buffered events are stored",
			live:         bothLive,
			wantComplete: true,
			wantStored:   bothLive,
			wantAttempts: 2,
		},
		{
			name:     "one channel failed: buffered events still stored, never complete",
			eligible: []Channel{chA, chB},
			history: map[string]gapAPIStep{
				orchChanIDA: emptyPage,
				orchChanIDB: {err: errors.New("channel B history down")},
			},
			live:         bothLive,
			wantComplete: false,
			wantStored:   bothLive,
			wantAttempts: 2,
		},
		{
			name:         "repair ctx cancelled during the last buffered dispatch: the dispatch finishes and the buffer ends empty, but never complete",
			eligible:     []Channel{chA},
			history:      map[string]gapAPIStep{orchChanIDA: emptyPage},
			live:         []string{orchLiveTextX},
			cancelDrain:  true,
			wantComplete: false,
			wantStored:   []string{orchLiveTextX},
			wantAttempts: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				hold := make(chan struct{})
				rig := buildOrchRig(t, withEligible(tc.eligible...), withListerHolds(hold), withHeldSink())
				for id, step := range tc.history {
					rig.histAPI.push(id, step)
				}

				events := make(chan socketmode.Event)
				runCtx, stopRun := context.WithCancel(context.Background())
				defer stopRun()
				repairCtx, cancelRepair := context.WithCancel(context.Background())
				defer cancelRepair()
				go rig.repairer.Run(runCtx, events)

				rig.repairer.OnConnect(repairCtx)
				synctest.Wait() // pass parked in the lister
				for _, text := range tc.live {
					pushLiveText(events, text)
				}
				synctest.Wait() // Run handled every event
				if n := rig.held.attemptCount(); n != 0 {
					t.Fatalf("Sink.Emit called %d times while the repair pass was in flight; want 0 (live events must buffer)", n)
				}

				close(hold)
				synctest.Wait() // pass repaired; drain parked in the first Emit
				if n := rig.held.attemptCount(); n != 1 {
					t.Fatalf("drain made %d Sink.Emit calls before parking; want 1", n)
				}
				if rig.repairer.GapRepairComplete() {
					t.Fatalf("GapRepairComplete = true while buffered live events are still dispatching; want false")
				}

				if tc.cancelDrain {
					cancelRepair()
					synctest.Wait() // the drain is still in the dispatch: the cancel does not cut it short
				}
				close(rig.held.release)
				synctest.Wait() // pass returned

				if got := rig.repairer.GapRepairComplete(); got != tc.wantComplete {
					t.Errorf("GapRepairComplete after the pass = %v, want %v", got, tc.wantComplete)
				}
				if got := storedTexts(t, rig.sink); !slices.Equal(got, tc.wantStored) {
					t.Errorf("stored live events = %q, want %q (arrival order)", got, tc.wantStored)
				}
				if n := rig.held.attemptCount(); n != tc.wantAttempts {
					t.Errorf("Sink.Emit calls = %d, want %d", n, tc.wantAttempts)
				}
			})
		})
	}
}

// ---------------------------------------------------------------------
// bufferedPass — the setup shared by the tests of a reconnect or a
// closed connection during a pass that has live events buffered.
// ---------------------------------------------------------------------

type bufferedPass struct {
	*orchRig
	events chan<- socketmode.Event
	// hold1 and hold2 hold pass 1's and the next pass's eligible-channel
	// List calls.
	hold1, hold2 chan struct{}
}

// startBufferedPass builds a rig with channel A eligible, an empty
// history page for each of two passes, both passes' List calls held
// and the sink held. It starts Run (on t.Context) and pass 1 (on conn),
// and returns once pass 1 is parked in the lister with live events X
// and Y buffered. Call it inside a synctest bubble.
func startBufferedPass(t *testing.T, conn context.Context) *bufferedPass {
	t.Helper()
	hold1, hold2 := make(chan struct{}), make(chan struct{})
	rig := buildOrchRig(t,
		withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
		withListerHolds(hold1, hold2),
		withHeldSink(),
	)
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
	rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

	events := make(chan socketmode.Event)
	go rig.repairer.Run(t.Context(), events)
	rig.repairer.OnConnect(conn)
	synctest.Wait() // pass 1 parked in the lister
	pushLiveText(events, orchLiveTextX)
	pushLiveText(events, orchLiveTextY)
	synctest.Wait() // Run buffered both events
	return &bufferedPass{orchRig: rig, events: events, hold1: hold1, hold2: hold2}
}

// parkDrain lets pass 1 repair and returns once its drain is parked in
// X's Sink.Emit.
func (p *bufferedPass) parkDrain(t *testing.T) {
	t.Helper()
	close(p.hold1)
	synctest.Wait() // pass 1 repaired; drain parked in X's Emit
	if n := p.held.attemptCount(); n != 1 {
		t.Fatalf("test-setup: drain made %d Sink.Emit calls before parking; want 1", n)
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_ReconnectDuringPassRepairsAgain — b.xbc. A reconnect
// (OnConnect) that arrives while a repair pass is in flight, in its
// repair or its drain, is not ignored: the running pass does not mark
// GapRepairComplete, one fresh pass runs on the latest reconnect's
// connection ctx and fetches the gap again, and only its outcome sets
// the flag. Live events stay buffered while the fresh pass repairs and
// are dispatched in arrival order once it has.
//
// Each case parks pass 1 in the eligible-channel lister, with two live
// events buffered, or (duringDrain) lets it repair and parks its drain
// in the first buffered event's Sink.Emit. It then reconnects, on pass
// 1's own connection ctx (slack-go reconnected inside one tail
// connection) or on new connection ctxs. With new ones it cancels every
// earlier connection ctx, as the tail does when a connection ends: pass
// 1 gives up its repair, or its drain stays in the dispatch in flight,
// which the cancel does not cut short. It then releases the sink (and,
// on pass 1's own ctx, the lister), and pass 1 hands over. It checks
// the flag and the stored events while the fresh pass is parked in the
// lister, with a third live event pushed, and again once that pass has
// returned. A fresh pass on a cancelled ctx would give up at once, and
// the flag would stay false. Runs in a synctest bubble (see the file
// comment, Waiting).
// ---------------------------------------------------------------------

func TestGapRepairer_ReconnectDuringPassRepairsAgain(t *testing.T) {
	t.Parallel()

	xyz := []string{orchLiveTextX, orchLiveTextY, orchLiveTextZ}
	cases := []struct {
		name string
		// duringDrain reconnects while pass 1 drains its buffer instead
		// of while it repairs.
		duringDrain bool
		// newConns is how many new connection ctxs OnConnect fires
		// with, in turn; 0 reconnects on pass 1's own ctx.
		newConns int
		// Stored live events while the fresh pass repairs, and after it.
		wantMid, wantFinal []string
	}{
		{
			name:      "reconnect on the same connection during the repair",
			wantFinal: xyz,
		},
		{
			name:      "reconnect on a new connection during the repair, then the old one closes",
			newConns:  1,
			wantFinal: xyz,
		},
		{
			name:        "reconnect on the same connection during the drain",
			duringDrain: true,
			wantMid:     []string{orchLiveTextX},
			wantFinal:   xyz,
		},
		{
			name:        "reconnect on a new connection during the drain, then the old one closes: the dispatch in flight finishes",
			duringDrain: true,
			newConns:    1,
			wantMid:     []string{orchLiveTextX},
			wantFinal:   xyz,
		},
		{
			name:      "two reconnects during the repair, then the earlier connections close: one fresh pass, on the latest",
			newConns:  2,
			wantFinal: xyz,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				// conns[0] is pass 1's connection; conns[1:] the new ones.
				conns := make([]context.Context, 1+tc.newConns)
				closeConns := make([]context.CancelFunc, len(conns))
				for i := range conns {
					conns[i], closeConns[i] = context.WithCancel(context.Background())
					defer closeConns[i]()
				}
				p := startBufferedPass(t, conns[0])
				if tc.duringDrain {
					p.parkDrain(t)
				}

				reconnects := conns[1:]
				if tc.newConns == 0 {
					reconnects = conns[:1]
				}
				for _, c := range reconnects {
					p.repairer.OnConnect(c)
				}
				if p.repairer.GapRepairComplete() {
					t.Errorf("GapRepairComplete = true right after a reconnect; want false")
				}

				if tc.newConns > 0 {
					for _, closeConn := range closeConns[:tc.newConns] {
						closeConn()
					}
					synctest.Wait() // pass 1 gave up its repair, or its drain is still in the dispatch
				} else if !tc.duringDrain {
					close(p.hold1)
				}
				close(p.held.release)
				synctest.Wait() // pass 1 ended; the fresh pass parked in the lister

				if n := p.lister.listCalls(); n != 2 {
					t.Errorf("eligible-channel List calls = %d, want 2 (the reconnect during pass 1 must start one fresh pass)", n)
				}
				if p.repairer.GapRepairComplete() {
					t.Errorf("GapRepairComplete = true while the fresh pass is repairing; want false (pass 1 did not cover the reconnect's gap)")
				}
				fetchedBefore := len(p.histAPI.callsFor(orchChanIDA))
				pushLiveText(p.events, orchLiveTextZ)
				synctest.Wait() // Run handled the event
				if got := storedTexts(t, p.sink); !slices.Equal(got, tc.wantMid) {
					t.Errorf("stored live events while the fresh pass repairs = %q, want %q (live events stay buffered during a repair; a dispatch in flight when its connection closed finishes)", got, tc.wantMid)
				}

				close(p.hold2)
				synctest.Wait() // fresh pass returned
				if got := len(p.histAPI.callsFor(orchChanIDA)) - fetchedBefore; got != 1 {
					t.Errorf("channel A history calls by the fresh pass = %d, want 1 (the reconnect's gap must be fetched)", got)
				}
				if n := p.lister.listCalls(); n != 2 {
					t.Errorf("eligible-channel List calls after the fresh pass = %d, want 2 (one fresh pass covers every reconnect)", n)
				}
				if !p.repairer.GapRepairComplete() {
					t.Errorf("GapRepairComplete = false after the fresh pass repaired every channel and drained; want true")
				}
				if got := storedTexts(t, p.sink); !slices.Equal(got, tc.wantFinal) {
					t.Errorf("stored live events after the fresh pass = %q, want %q (arrival order)", got, tc.wantFinal)
				}
			})
		})
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_ConnectionClosedMidDrainNextConnectRepairs — b.6eo.
// A pass runs on the tail's per-connection ctx, so an ordinary
// reconnect cancels it. When the connection closes while the pass
// drains its buffered live events, the dispatch in flight is not cut
// short: it finishes, or fails once it has run for
// drainDispatchTimeout (logged, not retried), and Wait returns once it
// has. The pass then ends without success, keeping the rest of the
// buffer, and must not wedge the repairer: a live event that arrives
// before the next connect queues behind the undrained ones instead of
// overtaking them, the next OnConnect starts a fresh pass that fetches
// the gap, and once that pass has repaired, the undrained and later
// live events are dispatched in arrival order and GapRepairComplete
// turns true. Runs in a synctest bubble (see the file comment,
// Waiting); the time-out case moves the bubble's fake clock by
// drainDispatchTimeout.
// ---------------------------------------------------------------------

func TestGapRepairer_ConnectionClosedMidDrainNextConnectRepairs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// timeout leaves the sink held until the dispatch in flight has
		// run out of time, instead of releasing it.
		timeout bool
		// Stored live events once pass 1 has returned, and after pass 2.
		wantPass1, wantFinal []string
	}{
		{
			name:      "the dispatch in flight finishes",
			wantPass1: []string{orchLiveTextX},
			wantFinal: []string{orchLiveTextX, orchLiveTextY, orchLiveTextW, orchLiveTextZ},
		},
		{
			name:      "the dispatch in flight runs out of time: logged, not retried",
			timeout:   true,
			wantFinal: []string{orchLiveTextY, orchLiveTextW, orchLiveTextZ},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				conn1, closeConn1 := context.WithCancel(context.Background())
				defer closeConn1()
				conn2, closeConn2 := context.WithCancel(context.Background())
				defer closeConn2()
				p := startBufferedPass(t, conn1)
				p.parkDrain(t)
				waited := make(chan struct{})
				go func() {
					p.repairer.Wait()
					close(waited)
				}()
				waitReturned := func() bool {
					select {
					case <-waited:
						return true
					default:
						return false
					}
				}

				closeConn1()
				synctest.Wait() // the drain is still in X's dispatch: the close does not cut it short
				if waitReturned() {
					t.Errorf("Wait returned right after the connection closed mid-drain; want it to block while the dispatch in flight runs")
				}
				if tc.timeout {
					time.Sleep(drainDispatchTimeout)
				} else {
					close(p.held.release)
				}
				synctest.Wait() // pass 1 returned, then Wait
				if !waitReturned() {
					t.Errorf("Wait still blocked once the dispatch in flight finished or ran out of time; want it to return")
				}
				if tc.timeout && !bytes.Contains(p.log.Bytes(), []byte(context.DeadlineExceeded.Error())) {
					t.Errorf("log does not report the dispatch that ran out of time (%q); got %q", context.DeadlineExceeded, p.log.String())
				}
				if p.repairer.GapRepairComplete() {
					t.Errorf("GapRepairComplete = true after the connection closed mid-drain; want false")
				}
				if got := storedTexts(t, p.sink); !slices.Equal(got, tc.wantPass1) {
					t.Errorf("stored live events once pass 1 returned = %q, want %q", got, tc.wantPass1)
				}

				if tc.timeout {
					close(p.held.release) // let the later dispatches through
				}
				pushLiveText(p.events, orchLiveTextW)
				synctest.Wait() // Run handled the event
				if n := p.held.attemptCount(); n != 1 {
					t.Errorf("Sink.Emit calls = %d after pass 1 returned and a live event arrived, want 1 (the closed pass must drain no further, and the event must queue behind the undrained one, not overtake it)", n)
				}

				p.repairer.OnConnect(conn2)
				synctest.Wait() // pass 2 parked in the lister
				if n := p.lister.listCalls(); n != 2 {
					t.Errorf("eligible-channel List calls = %d, want 2 (the next connect must start a fresh pass)", n)
				}
				pushLiveText(p.events, orchLiveTextZ)
				synctest.Wait() // Run handled the event
				if got := storedTexts(t, p.sink); !slices.Equal(got, tc.wantPass1) {
					t.Errorf("stored live events while pass 2 repairs = %q, want %q (live events stay buffered during a repair)", got, tc.wantPass1)
				}

				close(p.hold2)
				synctest.Wait() // pass 2 returned
				if got := len(p.histAPI.callsFor(orchChanIDA)); got != 2 {
					t.Errorf("channel A history calls = %d, want 2 (pass 2 must fetch the gap)", got)
				}
				if !p.repairer.GapRepairComplete() {
					t.Errorf("GapRepairComplete = false after the next connect's pass repaired every channel and drained; want true")
				}
				if got := storedTexts(t, p.sink); !slices.Equal(got, tc.wantFinal) {
					t.Errorf("stored live events after pass 2 = %q, want %q (arrival order)", got, tc.wantFinal)
				}
			})
		})
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_ReconnectDuringHandedOverPassRepairsAgain — b.xbc,
// b.6eo. A pass handed over to a reconnect runs like a pass OnConnect
// started: a live event that arrives while it repairs stays buffered,
// even when the pass before it left nothing buffered, and a further
// reconnect during it hands over again, rather than starting a second
// repair goroutine or being lost with `repairing` left set. Pass 1 has
// no live events; a reconnect while it repairs hands over to pass 2
// with an empty buffer; a live event pushed while pass 2 repairs is not
// stored; a second reconnect while pass 2 repairs hands over to pass 3,
// which repairs, dispatches the event and sets GapRepairComplete. Runs
// in a synctest bubble (see the file comment, Waiting).
// ---------------------------------------------------------------------

func TestGapRepairer_ReconnectDuringHandedOverPassRepairsAgain(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hold1, hold2 := make(chan struct{}), make(chan struct{})
		rig := buildOrchRig(t,
			withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
			withListerHolds(hold1, hold2),
		)
		for range 3 {
			rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
		}
		events := make(chan socketmode.Event)
		go rig.repairer.Run(t.Context(), events)
		conn, closeConn := context.WithCancel(context.Background())
		defer closeConn()

		rig.repairer.OnConnect(conn)
		synctest.Wait() // pass 1 parked in the lister, nothing buffered
		rig.repairer.OnConnect(conn)
		close(hold1)
		synctest.Wait() // pass 1 repaired and handed over; pass 2 parked in the lister
		if n := rig.lister.listCalls(); n != 2 {
			t.Errorf("eligible-channel List calls = %d, want 2 (the reconnect during pass 1 must start one fresh pass)", n)
		}
		pushLiveText(events, orchLiveTextX)
		synctest.Wait() // Run handled the event
		if got := storedTexts(t, rig.sink); len(got) != 0 {
			t.Errorf("stored live events while the handed-over pass repairs = %q, want none (live events stay buffered during a repair, even with nothing buffered before)", got)
		}

		rig.repairer.OnConnect(conn)
		synctest.Wait() // the reconnect is recorded; pass 2 still parked
		if n := rig.lister.listCalls(); n != 2 {
			t.Errorf("eligible-channel List calls = %d while pass 2 repairs, want 2 (a reconnect during it must not start a second repair goroutine)", n)
		}
		close(hold2)
		synctest.Wait() // pass 2 handed over; pass 3 repaired, drained and returned
		if n := rig.lister.listCalls(); n != 3 {
			t.Errorf("eligible-channel List calls = %d, want 3 (the reconnect during the handed-over pass must start one more fresh pass)", n)
		}
		if got := len(rig.histAPI.callsFor(orchChanIDA)); got != 3 {
			t.Errorf("channel A history calls = %d, want 3 (one per pass)", got)
		}
		if got, want := storedTexts(t, rig.sink), []string{orchLiveTextX}; !slices.Equal(got, want) {
			t.Errorf("stored live events after the last pass = %q, want %q", got, want)
		}
		if !rig.repairer.GapRepairComplete() {
			t.Errorf("GapRepairComplete = false after the last pass repaired every channel and drained; want true")
		}
	})
}

// ---------------------------------------------------------------------
// TestGapRepairer_SlackGoRedialAfterPassRepairsAgain — b.taw. slack-go
// redials on its own inside one SocketConnection (after a Slack
// `disconnect` request, a ping timeout or an unexpected close) and
// emits only Connecting and then Connected for it, on the same
// connection ctx. The repairer is wired to a real Tail over a fake
// SocketConnection as serve wires them (Tail.OnConnect is the
// repairer's OnConnect, and the repairer's Run consumes Tail.Events).
// The redial comes in steady state: the first connect's pass has
// completed and the composite health signal reads true. From the
// redial's Connecting the health signal reads false; its Connected
// clears GapRepairComplete and starts a fresh pass, which fetches the
// gap again and buffers a live event that arrives meanwhile; only once
// that pass has returned do GapRepairComplete and the health signal
// read true again, with the event stored. A redial that skipped
// OnConnect would leave both reading true over the unfetched gap. A
// redial during a pass reaches the repairer as a reconnect on the
// pass's own ctx, a case of
// TestGapRepairer_ReconnectDuringPassRepairsAgain. Runs in a synctest
// bubble (see the file comment, Waiting).
// ---------------------------------------------------------------------

func TestGapRepairer_SlackGoRedialAfterPassRepairsAgain(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{}) // holds the redial's pass in the lister
		rig := buildOrchRig(t,
			withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
			withListerHolds(nil, hold),
		)
		for range 2 {
			rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
		}
		fake := newFakeSocket()
		tail, err := NewTail(scriptedFactory(fake), tinyBackoffOptions(rig.repairer.OnConnect, 0))
		if err != nil {
			t.Fatalf("NewTail: %v", err)
		}
		health := NewHealth(tail, rig.repairer)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tailDone := make(chan error, 1)
		go func() { tailDone <- tail.Run(ctx) }()
		go rig.repairer.Run(ctx, tail.Events())

		fake.send(t, connectingEvent())
		fake.send(t, connectedEvent())
		synctest.Wait() // the first connect's pass repaired and returned
		if n := rig.lister.listCalls(); n != 1 || !health.IngestHealthy() {
			t.Fatalf("test-setup: eligible-channel List calls = %d, IngestHealthy = %v once the first connect's pass returned; want 1, true", n, health.IngestHealthy())
		}

		// slack-go redials on the same SocketConnection.
		fake.send(t, connectingEvent())
		synctest.Wait() // the tail handled the Connecting
		if tail.TailConnected() || health.IngestHealthy() {
			t.Errorf("TailConnected = %v, IngestHealthy = %v while slack-go redials; want both false", tail.TailConnected(), health.IngestHealthy())
		}

		fake.send(t, connectedEvent())
		synctest.Wait() // the redial's pass parked in the lister
		if !tail.TailConnected() {
			t.Errorf("TailConnected = false once slack-go's redial connected; want true")
		}
		if rig.repairer.GapRepairComplete() || health.IngestHealthy() {
			t.Errorf("GapRepairComplete = %v, IngestHealthy = %v once slack-go's redial connected; want both false (the redial's gap is not fetched yet)", rig.repairer.GapRepairComplete(), health.IngestHealthy())
		}
		if n := rig.lister.listCalls(); n != 2 {
			t.Errorf("eligible-channel List calls = %d once slack-go's redial connected, want 2 (the redial must start a fresh pass)", n)
		}
		pushLiveText(fake.events, orchLiveTextX)
		synctest.Wait() // Run handled the event
		if got := storedTexts(t, rig.sink); len(got) != 0 {
			t.Errorf("stored live events while the redial's pass repairs = %q, want none (live events stay buffered during a repair)", got)
		}

		close(hold)
		synctest.Wait() // the redial's pass repaired, drained and returned
		if got := len(rig.histAPI.callsFor(orchChanIDA)); got != 2 {
			t.Errorf("channel A history calls = %d, want 2 (the redial's gap must be fetched)", got)
		}
		if !rig.repairer.GapRepairComplete() || !health.IngestHealthy() {
			t.Errorf("GapRepairComplete = %v, IngestHealthy = %v after the redial's pass repaired every channel and drained; want both true", rig.repairer.GapRepairComplete(), health.IngestHealthy())
		}
		if got, want := storedTexts(t, rig.sink), []string{orchLiveTextX}; !slices.Equal(got, want) {
			t.Errorf("stored live events after the redial's pass = %q, want %q", got, want)
		}

		cancel()
		if err := <-tailDone; err != nil {
			t.Errorf("Tail.Run returned %v, want nil on shutdown", err)
		}
		rig.repairer.Wait()
	})
}

// ---------------------------------------------------------------------
// TestGapRepairer_WaitBlocksUntilPassReturns — b.6d6. A repair pass
// writes into the store, so serve calls Wait before closing it. With a
// pass parked in its store write (the Sink.Emit of a gap-repaired
// message), Wait blocks; it returns only once the pass has returned,
// after the write landed and the pass's outcome is final, or after the
// pass gave up on its cancelled connection ctx. After a reconnect while
// the pass is parked (b.xbc), it also blocks while the fresh pass the
// parked one handed over to is in flight. With no pass started it
// returns at once. Runs in a synctest bubble (see the file comment,
// Waiting).
// ---------------------------------------------------------------------

func TestGapRepairer_WaitBlocksUntilPassReturns(t *testing.T) {
	t.Parallel()

	page := []slack.Message{gapMsg(orchTsNewA, orchTextA)}
	cases := []struct {
		name string
		// connect starts a repair pass, which parks in its store write.
		connect bool
		// cancelPass ends the parked pass by cancelling its connection
		// ctx instead of letting its store write through.
		cancelPass bool
		// reconnect fires OnConnect again on the same connection ctx
		// while the pass is parked, so once its write lands it hands
		// over to a fresh pass, which parks in the lister.
		reconnect bool
		// What Wait's caller sees right after Wait returns.
		wantStored   int
		wantComplete bool
	}{
		{
			name: "no pass started: returns at once",
		},
		{
			name:         "pass parked in its store write: returns once the write landed and the pass returned",
			connect:      true,
			wantStored:   1,
			wantComplete: true,
		},
		{
			name:       "pass parked in its store write, connection ctx cancelled: returns once the pass gave up",
			connect:    true,
			cancelPass: true,
		},
		{
			name:         "reconnect while the pass is parked in its store write: returns once the fresh pass it handed over to returned",
			connect:      true,
			reconnect:    true,
			wantStored:   1,
			wantComplete: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				freshPassHold := make(chan struct{})
				rig := buildOrchRig(t,
					withEligible(Channel{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}),
					withHeldSink(),
					withListerHolds(nil, freshPassHold),
				)
				rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})
				// Nothing new for a fresh pass after a reconnect.
				rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
				connCtx, cancelConn := context.WithCancel(context.Background())
				defer cancelConn()

				if tc.connect {
					rig.repairer.OnConnect(connCtx)
					synctest.Wait() // pass parked in its store write
					if n := rig.held.attemptCount(); n != 1 {
						t.Fatalf("test-setup: the repair pass made %d Sink.Emit calls before parking; want 1 (its gap-repaired message)", n)
					}
					if tc.reconnect {
						rig.repairer.OnConnect(connCtx)
					}
				}

				type atReturn struct {
					stored   int
					complete bool
				}
				returned := make(chan atReturn, 1)
				go func() {
					rig.repairer.Wait()
					returned <- atReturn{stored: rig.sink.callCount(), complete: rig.repairer.GapRepairComplete()}
				}()
				synctest.Wait() // Wait returned, or is blocked

				if tc.connect {
					select {
					case <-returned:
						t.Fatalf("Wait returned while a repair pass was parked in its store write; want it to block until the pass returns")
					default:
					}
					if tc.cancelPass {
						cancelConn()
					} else {
						close(rig.held.release)
					}
					synctest.Wait() // pass returned, then Wait; after a reconnect, the fresh pass parked in the lister
					if tc.reconnect {
						select {
						case <-returned:
							t.Fatalf("Wait returned while the fresh pass a reconnect handed over to was parked in the lister; want it to block until that pass returns")
						default:
						}
						close(freshPassHold)
						synctest.Wait() // fresh pass returned, then Wait
					}
				}

				var got atReturn
				select {
				case got = <-returned:
				default:
					t.Fatalf("Wait still blocked after every repair pass returned")
				}
				if got.stored != tc.wantStored {
					t.Errorf("gap-repaired messages stored when Wait returned = %d, want %d", got.stored, tc.wantStored)
				}
				if got.complete != tc.wantComplete {
					t.Errorf("GapRepairComplete when Wait returned = %v, want %v (the pass's outcome must be final)", got.complete, tc.wantComplete)
				}
			})
		})
	}
}

// ---------------------------------------------------------------------
// TestGapRepairer_HWMOnlyKindDefinitenessMatrix — PM guard for the
// final KindDefinite semantics.
//
// buildEligible synthesises HWM-only channels with Kind:"" and
// reconcile.go emits Classified{KindDefinite: ch.Kind != ""}. That
// bridge combines with dispatch.go's DM-leak guard into a four-cell
// matrix the PM asked pinned:
//
//   HWM-only (Kind:"" → KindDefinite=false):
//     - resolver reports DM        → dropped (post-resolution guard)
//     - resolver reports PUBLIC OK → emitted with resolved metadata
//                                    (the resolver's Kind and Name
//                                    override the reconciler-side blank)
//     - resolver FAILS             → dropped (MF1 "would risk DM leak")
//
//   Visible-lister channel (real Kind → KindDefinite=true):
//     - resolver FAILS             → still emitted (MF1 admits when
//                                    KindDefinite is true and the
//                                    Kind is non-DM)
// ---------------------------------------------------------------------

// orchRigDMMatrix wires a rig with a caller-controlled resolver so
// each cell can dictate its own Kind/error behaviour.
func orchRigDMMatrix(t *testing.T, resolver *fakeResolver) (*GapRepairer, *fakeHistoryAPI, *fakeMarks, *fakeEligibleLister, *recordingSink, *bytes.Buffer) {
	t.Helper()
	histAPI := newFakeHistoryAPI()
	fetcher, err := NewGapFetcher(GapFetcherConfig{API: histAPI})
	if err != nil {
		t.Fatalf("NewGapFetcher: %v", err)
	}
	log := &bytes.Buffer{}
	dispatcher, sink := buildDispatcher(t, resolver, nil, log)
	stored := newFakeLister()
	reconciler, err := NewReconciler(ReconcilerConfig{Dispatcher: dispatcher, Lister: stored, LogSink: log})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	marks := newFakeMarks()
	lister := newFakeEligibleLister()
	repairer, err := NewGapRepairer(GapRepairerConfig{
		Fetcher: fetcher, Reconciler: reconciler, Marks: marks,
		Lister: lister, Dispatcher: dispatcher, LogSink: log,
	})
	if err != nil {
		t.Fatalf("NewGapRepairer: %v", err)
	}
	return repairer, histAPI, marks, lister, sink, log
}

func TestGapRepairer_HWMOnlyKindDefinitenessMatrix(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	page := []slack.Message{gapMsg(orchTsNewA, orchTextA)}

	t.Run("HWM-only + resolver DM → dropped", func(t *testing.T) {
		t.Parallel()
		resolver := newFakeResolver().with(orchChanIDA, orchChanNameA, KindDM)
		repairer, histAPI, marks, _, sink, log := orchRigDMMatrix(t, resolver)
		marks.seed(orchChanIDA, hwmA)
		histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})

		repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "gapComplete true", repairer.GapRepairComplete)

		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit = %d, want 0 (DM-flip must not leak)", sink.callCount())
		}
		if !bytes.Contains(log.Bytes(), []byte("resolver reported DM/MPDM")) {
			t.Errorf("log missing resolver-DM guard line; got %q", log.String())
		}
	})

	t.Run("HWM-only + resolver success → emitted with resolved metadata", func(t *testing.T) {
		t.Parallel()
		// Resolver reports a real public channel: this simulates the
		// bot regaining conversations.info visibility for a channel
		// whose HWM was written previously. The reconciler-side Kind
		// is blank; the resolver's Kind must override before mapping.
		resolver := newFakeResolver().with(orchChanIDA, orchChanNameA, KindPublicChannel)
		repairer, histAPI, marks, _, sink, _ := orchRigDMMatrix(t, resolver)
		marks.seed(orchChanIDA, hwmA)
		histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})

		repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "gapComplete true", repairer.GapRepairComplete)

		if sink.callCount() != 1 {
			t.Fatalf("Sink.Emit = %d, want 1 (resolver success admits)", sink.callCount())
		}
		ev := sink.snapshot()[0]
		if ev.Kind != ingest.KindNewItem || ev.NewItem == nil {
			t.Fatalf("Kind=%q NewItem=%v; want KindNewItem", ev.Kind, ev.NewItem)
		}
		// metadata.channel comes from the resolver — proves the
		// resolved Kind/Name overrode the reconciler-side blank.
		meta := mustParseMeta(t, ev.NewItem.MetadataJSON)
		if got := meta["channel"]; got != orchChanNameA {
			t.Errorf("metadata.channel = %v, want %q (resolver-provided)", got, orchChanNameA)
		}
	})

	t.Run("HWM-only + resolver failure → dropped (MF1)", func(t *testing.T) {
		t.Parallel()
		resolver := newFakeResolver().withErr(orchChanIDA, errors.New("web api blip"))
		repairer, histAPI, marks, _, sink, log := orchRigDMMatrix(t, resolver)
		marks.seed(orchChanIDA, hwmA)
		histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})

		repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "gapComplete true", repairer.GapRepairComplete)

		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit = %d, want 0 (KindDefinite=false + resolver fail must drop)", sink.callCount())
		}
		if !bytes.Contains(log.Bytes(), []byte("would risk DM leak")) {
			t.Errorf("log missing MF1 drop line; got %q", log.String())
		}
	})

	t.Run("visible channel (real Kind) + resolver failure → still emitted", func(t *testing.T) {
		t.Parallel()
		// Visible lister carries a real Kind → reconciler passes it
		// through → KindDefinite=true. MF1 admits on non-DM Kind even
		// when the resolver blips.
		resolver := newFakeResolver().withErr(orchChanIDA, errors.New("web api blip"))
		repairer, histAPI, marks, lister, sink, log := orchRigDMMatrix(t, resolver)
		marks.seed(orchChanIDA, hwmA)
		lister.channels = []Channel{{ID: orchChanIDA, Name: orchChanNameA, Kind: KindPublicChannel}}
		histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(page, false, "")})

		repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "gapComplete true", repairer.GapRepairComplete)

		if sink.callCount() != 1 {
			t.Fatalf("Sink.Emit = %d, want 1 (KindDefinite=true admits despite resolver fail)", sink.callCount())
		}
		// Emitted event carries empty channel name (resolver failed)
		// but everything else is populated — MF1's "proceed" path.
		if !bytes.Contains(log.Bytes(), []byte("proceeding with empty channel name")) {
			t.Errorf("log missing MF1 proceed line; got %q", log.String())
		}
	})
}

// ---------------------------------------------------------------------
// TestGapRepairer_RunPassesThroughWhenIdle — with no repair in flight,
// Run dispatches live events directly.
// ---------------------------------------------------------------------

func TestGapRepairer_RunPassesThroughWhenIdle(t *testing.T) {
	t.Parallel()

	rig := buildOrchRig(t) // no eligible channels, no seeded marks

	events := make(chan socketmode.Event, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go rig.repairer.Run(ctx, events)

	events <- wrapEvent(plainInnerMessage())
	waitForOrch(t, 2*time.Second, "event dispatched idle", func() bool { return rig.sink.callCount() == 1 })
}
