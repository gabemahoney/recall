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
//   - GapRepairComplete: false at reconnect start, true after all
//     channels succeed, stays false if any channel fails.
//   - Composite health (slack.Health): true iff TailConnected AND
//     GapRepairComplete.
//   - Live events arriving during a slow repair are buffered and
//     dispatched IN ORDER after the repair completes.
//   - Config validation.
//
// # No-literals discipline
//
// Fixture strings are `orch*`-prefixed constants at the top of the
// file, disjoint from every other test file's family.

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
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
	sink       *recordingSink
	marks      *fakeMarks
	histAPI    *fakeHistoryAPI
	lister     *fakeEligibleLister
	stored     *fakeLister // reconciler's stored-items lister
	log        *bytes.Buffer
}

// fakeEligibleLister is the EligibleChannelLister seam. It records
// call count so a test can assert enumerate-once-per-connect.
type fakeEligibleLister struct {
	mu       sync.Mutex
	channels []Channel
	err      error
	calls    int
}

func newFakeEligibleLister(chs ...Channel) *fakeEligibleLister {
	return &fakeEligibleLister{channels: chs}
}

func (f *fakeEligibleLister) List(ctx context.Context) ([]Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	out := make([]Channel, len(f.channels))
	copy(out, f.channels)
	return out, nil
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
	dispatcher, sink := buildDispatcher(t, resolver, nil, log)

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
// TestGapRepairer_GapCompleteTransitions — the three edges required
// by the AC.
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

	t.Run("stays false when any channel fails", func(t *testing.T) {
		t.Parallel()

		hwmA, _ := parseTs(orchTsHWMA)
		rig := buildOrchRig(t,
			withEligible(
				Channel{ID: orchChanIDA, Kind: KindPublicChannel},
				Channel{ID: orchChanIDB, Kind: KindPublicChannel},
			),
			withMarks(orchMarkSeed{orchChanIDA, hwmA}),
		)
		// A succeeds, B fails.
		rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
		rig.histAPI.push(orchChanIDB, gapAPIStep{err: errors.New("B on fire")})

		rig.repairer.OnConnect(context.Background())
		// Wait until both channels have been attempted; gapComplete must
		// then be false.
		waitForOrch(t, 2*time.Second, "B attempted", func() bool {
			return len(rig.histAPI.callsFor(orchChanIDB)) > 0
		})
		// Poll for a short window to confirm gapComplete does NOT flip
		// on: repair-goroutine scheduling can lag behind the last fetch.
		time.Sleep(50 * time.Millisecond)
		if rig.repairer.GapRepairComplete() {
			t.Errorf("GapRepairComplete = true after a channel failure; want false")
		}
	})

	t.Run("re-flips false on a new OnConnect after prior success", func(t *testing.T) {
		t.Parallel()

		hwmA, _ := parseTs(orchTsHWMA)
		rig := buildOrchRig(t,
			withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
			withMarks(orchMarkSeed{orchChanIDA, hwmA}),
		)
		// Two connect cycles: script two empty responses.
		rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
		rig.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

		rig.repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "first pass done", rig.repairer.GapRepairComplete)
		// A second OnConnect should transition gapComplete back to false
		// briefly. Because runRepair may race the assertion, we assert
		// via a signal: gate the second fetch on a blocking API step
		// so we can observe the "false" window deterministically.

		// Rebuild with a gated fetch for the second cycle.
		gate := make(chan struct{})
		rig2 := buildOrchRig(t,
			withEligible(Channel{ID: orchChanIDA, Kind: KindPublicChannel}),
			withMarks(orchMarkSeed{orchChanIDA, hwmA}),
		)
		rig2.histAPI.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})
		rig2.repairer.OnConnect(context.Background())
		waitForOrch(t, 2*time.Second, "first pass complete", rig2.repairer.GapRepairComplete)

		// Now install a blocking step for the second call and connect.
		rig2.histAPI.script[orchChanIDA] = []gapAPIStep{
			{resp: gapResp(nil, false, "")},
		}
		// Replace the API's step for A with a gated one: wrap by
		// intercepting through a small helper. Simpler: push a second
		// step that is empty; OnConnect flips gapComplete false at the
		// atomic Store call BEFORE runRepair runs.
		_ = gate
		rig2.repairer.OnConnect(context.Background())
		// Observe the momentary false — poll briefly.
		flippedFalse := false
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			if !rig2.repairer.GapRepairComplete() {
				flippedFalse = true
				break
			}
			time.Sleep(1 * time.Millisecond)
		}
		if !flippedFalse {
			t.Errorf("GapRepairComplete never re-flipped false on second OnConnect")
		}
		waitForOrch(t, 2*time.Second, "second pass complete", rig2.repairer.GapRepairComplete)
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
// TestGapRepairer_LiveEventsBufferedThenDrainedInOrder — the D4 rule.
//
// Setup: a slow repair (fetcher blocked on a gate channel). We push
// three live events through the events chan while repair is in flight,
// assert they do NOT reach the sink, release the gate, and assert they
// arrive in exact order after the repair completes.
// ---------------------------------------------------------------------

func TestGapRepairer_LiveEventsBufferedThenDrainedInOrder(t *testing.T) {
	t.Parallel()

	hwmA, _ := parseTs(orchTsHWMA)
	// The fake historyAPI does not natively block; wrap it in a shim
	// via a gated custom step. Simplest: replace the fetcher's API with
	// a blocking wrapper. buildOrchRig owns the api; extract and reuse.
	gate := make(chan struct{})
	blockingAPI := &gatedHistoryAPI{inner: newFakeHistoryAPI(), gate: gate}
	blockingAPI.inner.push(orchChanIDA, gapAPIStep{resp: gapResp(nil, false, "")})

	// Build repairer manually to inject the gated API.
	fetcher, err := NewGapFetcher(GapFetcherConfig{API: blockingAPI})
	if err != nil {
		t.Fatalf("NewGapFetcher: %v", err)
	}
	resolver := newFakeResolver().with(orchChanIDA, orchChanNameA, KindPublicChannel)
	log := &bytes.Buffer{}
	dispatcher, sink := buildDispatcher(t, resolver, nil, log)
	stored := newFakeLister()
	reconciler, err := NewReconciler(ReconcilerConfig{Dispatcher: dispatcher, Lister: stored, LogSink: log})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	marks := newFakeMarks().seed(orchChanIDA, hwmA)
	lister := newFakeEligibleLister(Channel{ID: orchChanIDA, Kind: KindPublicChannel})
	repairer, err := NewGapRepairer(GapRepairerConfig{
		Fetcher: fetcher, Reconciler: reconciler, Marks: marks,
		Lister: lister, Dispatcher: dispatcher, LogSink: log,
	})
	if err != nil {
		t.Fatalf("NewGapRepairer: %v", err)
	}

	// Run the repairer's event loop.
	events := make(chan socketmode.Event, 8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go repairer.Run(ctx, events)

	// Start the repair; fetch blocks on the gate.
	repairer.OnConnect(ctx)

	// Push three live events while repair is in flight. Give the
	// repair goroutine a moment to flip `repairing` first.
	waitForOrch(t, 2*time.Second, "gate reached (repair in flight)", func() bool {
		return blockingAPI.reached()
	})
	// Sanity: gapComplete is false while repair is in flight.
	if repairer.GapRepairComplete() {
		t.Fatalf("GapRepairComplete = true during repair; want false")
	}

	pushLive := func(text string) {
		m := plainInnerMessage()
		m.Text = text
		events <- wrapEvent(m)
	}
	pushLive(orchLiveTextX)
	pushLive(orchLiveTextY)
	pushLive(orchLiveTextZ)

	// Sleep briefly and assert nothing dispatched yet.
	time.Sleep(50 * time.Millisecond)
	if sink.callCount() != 0 {
		t.Fatalf("Sink.Emit = %d during repair; want 0 (events must buffer)", sink.callCount())
	}

	// Release the gate → repair completes → buffer drains.
	close(gate)
	waitForOrch(t, 2*time.Second, "gapComplete true", repairer.GapRepairComplete)
	waitForOrch(t, 2*time.Second, "3 events dispatched", func() bool { return sink.callCount() == 3 })

	// Order preservation: the three NewItem events carry the exact
	// texts in the exact order they were queued.
	got := sink.snapshot()
	wantOrder := []string{orchLiveTextX, orchLiveTextY, orchLiveTextZ}
	for i, want := range wantOrder {
		if got[i].NewItem == nil || got[i].NewItem.Text != want {
			t.Errorf("event %d text = %+v, want %q", i, got[i].NewItem, want)
		}
		if got[i].Kind != ingest.KindNewItem {
			t.Errorf("event %d kind = %q, want KindNewItem", i, got[i].Kind)
		}
	}
}

// gatedHistoryAPI wraps a fakeHistoryAPI and blocks on `gate` for the
// first call so a test can observe the "repair in flight" window.
type gatedHistoryAPI struct {
	inner   *fakeHistoryAPI
	gate    chan struct{}
	once    sync.Once
	entered chan struct{}
	mu      sync.Mutex
	hit     bool
}

func (g *gatedHistoryAPI) reached() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hit
}

func (g *gatedHistoryAPI) GetConversationHistoryContext(ctx context.Context, params *slack.GetConversationHistoryParameters) (*slack.GetConversationHistoryResponse, error) {
	g.mu.Lock()
	g.hit = true
	g.mu.Unlock()
	// Block on gate then delegate. Only the first call blocks (once).
	first := false
	g.once.Do(func() { first = true })
	if first {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.inner.GetConversationHistoryContext(ctx, params)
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
// TestGapRepairer_EmptyEligibleSet_VacuousSuccessAndDrain — pins the
// engineer's empty-set fix: OnConnect with zero eligible channels
// flips GapRepairComplete true (vacuous success) AND still drains
// live events buffered during the (instantaneous) repair.
// ---------------------------------------------------------------------

func TestGapRepairer_EmptyEligibleSet_VacuousSuccessAndDrain(t *testing.T) {
	t.Parallel()

	rig := buildOrchRig(t) // no eligible channels, no seeded marks

	// Start Run first so live events can arrive during the repair
	// window. finishRepair drains through the same dispatcher.
	events := make(chan socketmode.Event, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go rig.repairer.Run(ctx, events)

	// Push a live event AFTER OnConnect so it lands in the buffer if
	// repair is still flagged in-flight, or is dispatched immediately
	// otherwise. Either path must terminate with the event delivered.
	rig.repairer.OnConnect(ctx)
	m1 := plainInnerMessage()
	m1.Text = orchLiveTextX
	m2 := plainInnerMessage()
	m2.Text = orchLiveTextY
	events <- wrapEvent(m1)
	events <- wrapEvent(m2)

	// Vacuous success: gapComplete flips true even with zero channels.
	waitForOrch(t, 2*time.Second, "gapComplete true (empty eligible)", rig.repairer.GapRepairComplete)

	// Live events arrive in order — the drain path AND the passthrough
	// path both preserve order because both share the same mutex-guarded
	// buffered slice.
	waitForOrch(t, 2*time.Second, "2 events dispatched", func() bool { return rig.sink.callCount() == 2 })
	got := rig.sink.snapshot()
	if got[0].NewItem == nil || got[0].NewItem.Text != orchLiveTextX {
		t.Errorf("event 0 = %+v, want text %q", got[0].NewItem, orchLiveTextX)
	}
	if got[1].NewItem == nil || got[1].NewItem.Text != orchLiveTextY {
		t.Errorf("event 1 = %+v, want text %q", got[1].NewItem, orchLiveTextY)
	}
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
