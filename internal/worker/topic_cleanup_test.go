package worker_test

// Scope: the Topic clean-up worker (Epic 8 Task 3; SR-8.3, SR-8.4 part) in
// topic_cleanup.go: the loop that finds and runs clean-up batches one at a
// time, its two holds, the expired-lease sweep's schedule, the handling of
// failures and Stop, including vector-space deletion, compaction and idle discovery.
//
// Covered: from states covering every clean-up kind across two owners, the
// loop drains everything outstanding, one spaced batch at a time, with every
// read equal to what it was before and the state consistent at the end;
// the pause seam (RECALL_TOPIC_CLEANUP_PAUSE) and the upgrade hold each
// holding batches, and not the sweep, until released, and read at each pass;
// a stop after some batches have committed, a new loop over the same store
// finishing from the committed state; a stage still staging left whole until
// its lease expires and the sweep abandons it, its rows then cleaned up; the
// sweep's schedule (once at start, then each interval of the worker's clock,
// the interval following the lease period and an explicit option); a batch
// failing on a lock wait beyond store.BusyTimeout, retried once the lock is
// released and logged once, with fixed text; a failing store logged once per
// streak, fixed text, for batches and for the sweep; Stop returning once the
// in-flight batch ends, with no batch beginning after it. Every transaction
// recorded passes the limit and spacing checks; write-lock holds are observed.
//
// Not here: what one batch does to the rows, the budget, the vector cap and
// the spacing rule (internal/store topic_purge_test.go), the sweep function
// (internal/store topic_lease_test.go), the Runtime method that starts the
// worker and the upgrade hold's source (internal/serve), the serve.go wiring
// (test/acceptance). Batch effects and the churn matrices belong in the store
// tests; these cases cover scheduling and lifecycle over small partitions.
//
// Time is a fake shared by the worker and the store (tcwClock): the worker's
// waits block until the test steps the clock, the store's 150 ms spacing
// advances it at once. Waits on the loop poll, under testkit's deadline, for
// a state or for the loop to be asleep, never sleeping a fixed time. The
// pause seam is process-wide: these tests do not run in parallel.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// tcwWork is how many values a seeded stage or remove carries, tcwKept how
	// many stay live beside them.
	tcwWork = 3
	tcwKept = 2
	// tcwLongPoll is a poll interval longer than any other wait here, so the
	// loop's idle wait is the sweep's due time.
	tcwLongPoll = time.Hour
	// tcwExplicitSweep is a sweep interval given as an option.
	tcwExplicitSweep = 7 * time.Second
	// tcwStopAfter is how many clean-up batches the first loop of the
	// resumption test commits before its context ends.
	tcwStopAfter = 2
	// tcwKinds is how many clean-up kinds the seeded state holds work of, at
	// least one batch each.
	tcwKinds = 8
)

var (
	tcwOwnerA = testkit.JSONLPosterID(testkit.JSONLBotOne)
	tcwOwnerB = testkit.JSONLPosterID(testkit.JSONLBotTwo)
)

// --- the fake clock ---------------------------------------------------

// tcwClock is the one clock of the worker (worker.Clock) and the store (Now
// and StoreSleep). The worker's Sleep blocks until Advance passes its due
// time or its context ends; the store's sleep advances the clock at once.
type tcwClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters map[*tcwWaiter]struct{}
	sleeps  []time.Duration
	hook    func(ctx context.Context)
}

type tcwWaiter struct {
	due  time.Time
	wake chan struct{}
}

func (c *tcwClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Sleep is the worker's wait.
func (c *tcwClock) Sleep(ctx context.Context, d time.Duration) {
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	if d <= 0 {
		c.mu.Unlock()
		return
	}
	wt := &tcwWaiter{due: c.now.Add(d), wake: make(chan struct{})}
	c.waiters[wt] = struct{}{}
	c.mu.Unlock()
	select {
	case <-wt.wake:
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.waiters, wt)
		c.mu.Unlock()
	}
}

// StoreSleep is the store's spacing wait (store.SetTopicSleep).
func (c *tcwClock) StoreSleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	hook := c.hook
	c.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.Advance(d)
	return nil
}

// Advance steps the clock and wakes every wait now due.
func (c *tcwClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for wt := range c.waiters {
		if !c.now.Before(wt.due) {
			delete(c.waiters, wt)
			close(wt.wake)
		}
	}
}

// Sleeping is how many worker waits are open.
func (c *tcwClock) Sleeping() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiters)
}

// Sleeps is every wait the worker asked for, in order.
func (c *tcwClock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

func (c *tcwClock) setHook(f func(ctx context.Context)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hook = f
}

// tcwLog is the worker's log, safe for the loop goroutine and the test.
type tcwLog struct {
	mu sync.Mutex
	sb strings.Builder
}

func (l *tcwLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sb.Write(p)
}

// Lines is the lines written so far.
func (l *tcwLog) Lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	text := strings.TrimSuffix(l.sb.String(), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

// --- the world --------------------------------------------------------

type tcwWorld struct {
	t     *testing.T
	dir   string
	s     *store.Store
	rec   *testkit.TopicTxRecorder
	clock *tcwClock
	log   *tcwLog
}

// tcwNew opens a recorded store on a fresh directory whose clock and spacing
// waits are the world's fake. Set the lease period seam before calling it.
func tcwNew(t *testing.T) *tcwWorld {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	clock := &tcwClock{now: testkit.TopicStoreClockBase, waiters: map[*tcwWaiter]struct{}{}}
	s.SetClock(clock.Now)
	s.SetTopicSleep(clock.StoreSleep)
	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		if err := s.ApplyPosterReport(context.Background(), owner, "", testkit.JSONLBool(true), nil, clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	return &tcwWorld{t: t, dir: dir, s: s, rec: testkit.RecordTopicTx(t, s), clock: clock, log: &tcwLog{}}
}

// worker builds a worker over the world's store, clock and log.
func (w *tcwWorld) worker(opts worker.TopicCleanupOptions) *worker.TopicCleanup {
	w.t.Helper()
	opts.Store, opts.Clock, opts.Log = w.s, w.clock, w.log
	wk, err := worker.NewTopicCleanup(opts)
	if err != nil {
		w.t.Fatalf("NewTopicCleanup: %v", err)
	}
	return wk
}

// start runs wk's loop under a context the test can cancel; cleanup cancels
// it and stops the loop.
func (w *tcwWorld) start(wk *worker.TopicCleanup) context.CancelFunc {
	w.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if err := wk.Start(ctx); err != nil {
		w.t.Fatalf("Start: %v", err)
	}
	w.t.Cleanup(func() {
		cancel()
		_ = wk.Stop(context.Background())
	})
	return cancel
}

// waitIdle waits until the loop is asleep: it has finished a pass.
func (w *tcwWorld) waitIdle() {
	w.t.Helper()
	testkit.WaitTopicCondition(w.t, "the loop asleep", func() (bool, string) {
		n := w.clock.Sleeping()
		return n == 1, fmt.Sprintf("%d waits open", n)
	})
}

// waitDone waits until nothing is outstanding and the loop is asleep.
func (w *tcwWorld) waitDone() {
	w.t.Helper()
	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		testkit.WaitTopicCleanupDoneForOwner(w.t, w.dir, owner)
	}
	testkit.WaitTopicCleanupDone(w.t, w.dir)
	w.waitIdle()
}

// waitNoStaging waits until no stage is still staging.
func (w *tcwWorld) waitNoStaging() {
	w.t.Helper()
	testkit.WaitTopicCondition(w.t, "no stage staging", func() (bool, string) {
		stages := testkit.TopicStageStates(w.t, w.dir)
		for _, st := range stages {
			if st.State == store.TopicStageStaging {
				return false, fmt.Sprint(stages)
			}
		}
		return true, ""
	})
}

func (w *tcwWorld) staging() bool {
	w.t.Helper()
	for _, st := range testkit.TopicStageStates(w.t, w.dir) {
		if st.State == store.TopicStageStaging {
			return true
		}
	}
	return false
}

func (w *tcwWorld) outstanding() bool {
	w.t.Helper()
	_, ok := testkit.TopicCleanupOutstanding(w.t, w.dir)
	return ok
}

// count is how many committed transactions of kind the store has recorded.
func (w *tcwWorld) count(kind store.TopicTxKind) int {
	n := 0
	for _, r := range w.rec.Records() {
		if r.Kind == kind && r.Committed && !r.EarlyAttempt {
			n++
		}
	}
	return n
}

// reads is what every read returns for both owners, as one string.
func (w *tcwWorld) reads() string {
	w.t.Helper()
	ctx := context.Background()
	var out []string
	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		page, err := w.s.ReadTopicList(ctx, store.TopicListQuery{Owner: owner, Limit: store.TopicValueReadBound})
		if err != nil {
			w.t.Fatalf("list: %v", err)
		}
		status, err := w.s.ReadTopicOwnerStatus(ctx, owner)
		if err != nil {
			w.t.Fatalf("status: %v", err)
		}
		usage, err := w.s.TopicUsage(ctx, owner)
		if err != nil {
			w.t.Fatalf("usage: %v", err)
		}
		out = append(out, fmt.Sprintf("%+v|%+v|%+v", page, status, usage))
		deployment := core.Deployment{Kind: core.DeploymentConnector, Config: core.DeploymentConfig{Connectors: config.ConnectorsConfig{Instances: []config.ConnectorInstanceConfig{{Name: testkit.JSONLInstance}}}}}
		opts := core.WithTopicDeployment(deployment)
		request := core.TopicRequest{Caller: core.DeclareCaller(owner)}
		list, err := core.TopicList(ctx, w.s, core.TopicListRequest{TopicRequest: request}, opts)
		if err != nil {
			w.t.Fatal(err)
		}
		liveUsage, err := core.TopicUsage(ctx, w.s, request, opts)
		if err != nil {
			w.t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%+v|%+v", list, liveUsage))

		for _, row := range page.Topics {
			get, err := core.TopicGet(ctx, w.s, core.TopicGetRequest{TopicRequest: request, Key: row.FoldedKey, KeySupplied: true}, opts)
			if err != nil {
				w.t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%+v", get))
			for after := int64(-1); ; {
				got, err := w.s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: row.FoldedKey, AfterPosition: after, Limit: store.TopicValueReadBound})
				if err != nil {
					w.t.Fatal(err)
				}
				out = append(out, fmt.Sprintf("%+v", got))
				if !got.More || len(got.Values) == 0 {
					break
				}
				after = got.Values[len(got.Values)-1].Position
			}
		}
	}
	return strings.Join(out, "\n")
}

func (w *tcwWorld) wantReads(want, when string) {
	w.t.Helper()
	if got := w.reads(); got != want {
		w.t.Errorf("reads %s differ from before:\n got %s\nwant %s", when, got, want)
	}
}

// finish checks the state and the transaction record at the end of a test.
func (w *tcwWorld) finish() {
	w.t.Helper()
	testkit.CheckTopicConsistency(w.t, w.dir)
	testkit.CheckTopicTxUntagged(w.t, w.rec.Records())
}

// --- seeding ----------------------------------------------------------

func tcwVals(n int) [][]byte { return testkit.TopicStoreValues(n, testkit.TopicStoreValueMinSize) }

func tcwSeedTopic(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vals [][]byte) {
	t.Helper()
	seed := make([]store.TopicSeedValue, len(vals))
	for i, v := range vals {
		seed[i] = store.TopicSeedValue{Bytes: v}
	}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{key}, Values: seed}); err != nil {
		t.Fatalf("seed: %v", err)
	}
}

// tcwStageAdd stages an add of vals under key for owner, leaving it staging.
func tcwStageAdd(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vals [][]byte) *store.StagedTopicAdd {
	t.Helper()
	ctx := context.Background()
	a, err := s.BeginStagedTopicAdd(ctx, store.TopicAddRequest{Owner: owner, Key: store.TopicAddKey(key), Values: vals})
	if err != nil {
		t.Fatalf("begin the staged add: %v", err)
	}
	if err := a.Check(ctx, func(store.TopicAddFacts) bool { return true }); err != nil {
		t.Fatalf("check: %v", err)
	}
	if err := a.Stage(ctx); err != nil {
		t.Fatalf("stage: %v", err)
	}
	return a
}

// seed leaves clean-up of every kind outstanding across both owners: for
// owner A an abandoned remove stage (its marks), an abandoned add stage
// (values, the stage, the Topic it created) and a published add (the stage
// and its references); for owner B an abandoned add stage. Both owners keep
// live Topics clean-up never touches.
func (w *tcwWorld) seed() {
	t := w.t
	ctx := context.Background()
	keys := testkit.TopicStoreKeys
	tcwSeedTopic(t, w.s, tcwOwnerA, keys[0], tcwVals(tcwKept))
	tcwSeedTopic(t, w.s, tcwOwnerA, keys[1], tcwVals(tcwWork+tcwKept))
	tcwSeedTopic(t, w.s, tcwOwnerB, keys[0], tcwVals(tcwKept))

	r, err := w.s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: tcwOwnerA, FoldedKey: keys[1].Folded, Values: tcwVals(tcwWork)})
	if err != nil {
		t.Fatalf("begin the staged remove: %v", err)
	}
	if err := r.Check(ctx); err != nil || r.Nothing() {
		t.Fatalf("check the remove: %v, nothing %v", err, r.Nothing())
	}
	if err := r.Stage(ctx); err != nil {
		t.Fatalf("stage the remove: %v", err)
	}
	if err := r.Release(ctx); err != nil {
		t.Fatalf("release the remove: %v", err)
	}

	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		if err := tcwStageAdd(t, w.s, owner, keys[2], tcwVals(tcwWork)).Release(ctx); err != nil {
			t.Fatalf("release the add: %v", err)
		}
	}
	if _, err := tcwStageAdd(t, w.s, tcwOwnerA, keys[0], tcwVals(tcwKept + tcwWork)[tcwKept:]).Publish(ctx); err != nil {
		t.Fatalf("publish: %v", err)
	}

	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicMergeDeferredCount, tcwWork)
		mergeKeys := testkit.TopicCleanupMergeKeys
		testkit.SeedTopicOutstandingMergeKeys(t, w.s, owner, [2]store.TopicSeedKey{mergeKeys[0], mergeKeys[1]}, into, from)
		// A separate empty source exercises record deletion independently of moves.
		testkit.SeedTopicOutstandingMergeKeys(t, w.s, owner, [2]store.TopicSeedKey{mergeKeys[4], mergeKeys[5]}, tcwVals(tcwKept), nil)
		if err := testkit.SeedTopicCleanupMergeStage(t, w.s, owner).Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// expiredStage leaves owner's merge stage staging with its lease recorded
// expired, for the sweep to abandon.
func (w *tcwWorld) expiredStage(owner string) {
	w.t.Helper()
	testkit.SeedTopicCleanupMergeStage(w.t, w.s, owner)
	gone := w.clock.Now().Add(-w.s.TopicLeasePeriod()).UnixMilli()
	if _, err := w.s.DB().Exec(`UPDATE topic_owners SET lease_expires_ms = ? WHERE owner = ?`, gone, owner); err != nil {
		w.t.Fatalf("expire the lease: %v", err)
	}
}

// --- the tests --------------------------------------------------------

func TestTopicCleanup_ANilStoreIsRefused(t *testing.T) {
	if wk, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{}); err == nil || wk != nil {
		t.Errorf("NewTopicCleanup with no store = %v, %v; want an error", wk, err)
	}
}

// TestTopicCleanup_HeldFollowsTheHoldsEachTimeItIsRead: the pause seam holds
// when it names a file that does not exist and releases when the file does;
// unset or empty it holds nothing; the upgrade hold holds whatever the seam
// says; each is read afresh at every call.
func TestTopicCleanup_HeldFollowsTheHoldsEachTimeItIsRead(t *testing.T) {
	w := tcwNew(t)
	var upgrade atomic.Bool
	wk := w.worker(worker.TopicCleanupOptions{UpgradeHold: upgrade.Load})
	pause := testkit.TopicCleanupHoldFile(t)

	for _, tc := range []struct {
		name    string
		env     string
		upgrade bool
		release bool
		want    bool
	}{
		{"no seam, no upgrade", "", false, false, false},
		{"seam names an absent file", pause, false, false, true},
		{"seam names a file that exists", pause, false, true, false},
		{"upgrade hold with the seam released", pause, true, true, true},
		{"upgrade hold with no seam", "", true, false, true},
		{"upgrade released again", "", false, false, false},
	} {
		t.Setenv(worker.TopicCleanupPauseEnvVar, tc.env)
		upgrade.Store(tc.upgrade)
		if tc.release {
			testkit.ReleaseTopicCleanupHold(t, pause)
		}
		if got := wk.Held(); got != tc.want {
			t.Errorf("%s: Held = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestTopicCleanup_TheLoopDrainsEveryKindAcrossOwnersOneSpacedBatchAtATime:
// from work of every kind for two owners, the loop runs batches until nothing
// is outstanding, each committed before the next begins and at least the
// spacing after the last, no read changing at any point, the failure log empty
// and the loop asleep on its poll interval at the end.
func TestTopicCleanup_TheLoopDrainsEveryKindAcrossOwnersOneSpacedBatchAtATime(t *testing.T) {
	w := tcwNew(t)
	w.seedVectorMix()
	w.seed()
	before := w.reads()
	if !w.outstanding() {
		t.Fatal("premise: the seeded state has clean-up outstanding")
	}

	wk := w.worker(worker.TopicCleanupOptions{})
	// Both classes have work: each progress-making Step must yield to the
	// other. The row-only and owner-scoped reads keep their distinct meanings.
	for i, want := range []store.TopicTxKind{store.TopicTxCleanup, store.TopicTxChunkDeletion, store.TopicTxCleanup, store.TopicTxCompaction} {
		if _, pending := testkit.TopicRowCleanupOutstanding(t, w.dir); !pending || !testkit.TopicVectorSpaceOutstanding(t, w.dir, "") {
			t.Fatalf("fairness step %d lost its two-class premise", i)
		}
		at := len(w.rec.Records())
		if ran, err := wk.Step(context.Background()); !ran || err != nil {
			t.Fatalf("fairness step %d: ran=%t err=%v", i, ran, err)
		}
		got := tcwBatches(w.rec.Records()[at:])
		if len(got) != 1 || got[0].Kind != want {
			t.Fatalf("fairness step %d: kinds=%v, want one %s", i, tcwBatchKinds(got), want)
		}
	}
	w.start(wk)
	w.waitDone()

	if got := w.count(store.TopicTxCleanup); got < tcwKinds {
		t.Errorf("%d clean-up batches committed, want at least one of each of %d kinds", got, tcwKinds)
	}
	var cleanup []store.TopicTxStats
	for _, r := range w.rec.Records() {
		if r.Kind == store.TopicTxCleanup && r.Committed {
			cleanup = append(cleanup, r)
		}
	}
	for i, gap := range testkit.TopicTxCommitGaps(cleanup) {
		if gap < store.TopicBatchSpacing {
			t.Errorf("batch %d began %v after the last ended, want at least %v", i+1, gap, store.TopicBatchSpacing)
		}
	}
	w.wantReads(before, "after the drain")
	w.checkVectorBound()
	if w.count(store.TopicTxChunkDeletion) == 0 || w.count(store.TopicTxCompaction) == 0 {
		t.Fatal("mixed drain omitted a vector batch kind")
	}
	if lines := w.log.Lines(); len(lines) != 0 {
		t.Errorf("the worker logged %q with nothing failing", lines)
	}
	if sleeps := w.clock.Sleeps(); len(sleeps) == 0 || sleeps[len(sleeps)-1] != worker.DefaultTopicCleanupPollInterval {
		t.Errorf("waits %v, want the last the default poll interval", sleeps)
	}
	w.finish()
}

// TestTopicCleanup_AHoldKeepsBatchesBackButNotTheSweep: while the pause seam's
// file is absent, or the upgrade hold reports an upgrade, the loop waits its
// hold's interval, runs no batch and changes no read, yet the sweep abandons
// an expired lease at once; released, clean-up completes.
func TestTopicCleanup_AHoldKeepsBatchesBackButNotTheSweep(t *testing.T) {
	for _, tc := range []struct {
		name string
		// hold arms the hold, returning the release and the wait a held pass
		// is expected to ask for.
		hold func(t *testing.T) (opts worker.TopicCleanupOptions, release func(), wait time.Duration)
	}{
		{"the pause seam", func(t *testing.T) (worker.TopicCleanupOptions, func(), time.Duration) {
			path := testkit.TopicCleanupHoldFile(t)
			t.Setenv(worker.TopicCleanupPauseEnvVar, path)
			return worker.TopicCleanupOptions{}, func() { testkit.ReleaseTopicCleanupHold(t, path) }, worker.TopicCleanupPausePollInterval
		}},
		{"the upgrade hold", func(t *testing.T) (worker.TopicCleanupOptions, func(), time.Duration) {
			var held atomic.Bool
			held.Store(true)
			return worker.TopicCleanupOptions{UpgradeHold: held.Load}, func() { held.Store(false) }, worker.DefaultTopicCleanupPollInterval
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := tcwNew(t)
			w.seedVectorMix()
			w.seed()
			w.expiredStage(tcwOwnerA)
			before := w.reads()
			opts, release, wait := tc.hold(t)
			wk := w.worker(opts)
			if !wk.Held() {
				t.Fatal("premise: the worker is held")
			}
			batches := len(tcwBatches(w.rec.Records()))

			w.start(wk)
			w.waitNoStaging() // the sweep ran at start, though held
			w.waitIdle()
			if got := len(tcwBatches(w.rec.Records())); got != batches {
				t.Errorf("%d row/vector batches ran while held", got-batches)
			}
			if got := w.count(store.TopicTxLeaseSweep); got != 1 {
				t.Errorf("%d sweep transactions while held, want the one abandoning the expired lease", got)
			}
			if sleeps := w.clock.Sleeps(); sleeps[len(sleeps)-1] != wait {
				t.Errorf("a held pass waited %v, want %v", sleeps[len(sleeps)-1], wait)
			}
			if !w.outstanding() {
				t.Error("nothing outstanding while held")
			}
			w.wantReads(before, "while held")

			release()
			w.clock.Advance(wait)
			w.waitDone()
			if w.count(store.TopicTxCleanup) == batches {
				t.Error("no batch ran once released")
			}
			w.wantReads(before, "after release")
			w.checkVectorBound()
			w.finish()
		})
	}
}

// TestTopicCleanup_ALoopStoppedMidDrainIsFinishedByANewOneFromTheCommittedState:
// a loop whose context ends after some batches have committed leaves work
// outstanding and every read as it was; a new loop over the same store
// finishes it.
func TestTopicCleanup_ALoopStoppedMidDrainIsFinishedByANewOneFromTheCommittedState(t *testing.T) {
	w := tcwNew(t)
	w.seed()
	before := w.reads()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.clock.setHook(func(context.Context) {
		if w.count(store.TopicTxCleanup) >= tcwStopAfter {
			cancel()
		}
	})
	first := w.worker(worker.TopicCleanupOptions{})
	if err := first.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	testkit.WaitTopicCondition(t, "the first loop's context ended", func() (bool, string) {
		return ctx.Err() != nil, "context live"
	})
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	w.clock.setHook(nil)

	done := w.count(store.TopicTxCleanup)
	if done == 0 || !w.outstanding() {
		t.Fatalf("after the stop: %d batches committed, outstanding %v; want some done and some left", done, w.outstanding())
	}
	w.wantReads(before, "after the stop")

	w.start(w.worker(worker.TopicCleanupOptions{}))
	w.waitDone()
	if w.count(store.TopicTxCleanup) <= done {
		t.Error("the new loop ran no batch")
	}
	w.wantReads(before, "after the new loop")
	w.finish()
}

// TestTopicCleanup_AStageStillStagingIsLeftWholeUntilTheSweepAbandonsIt: a
// stage whose lease has not expired keeps its rows through the loop's passes;
// once the lease has expired and the sweep abandons it, its rows are cleaned
// up.
func TestTopicCleanup_AStageStillStagingIsLeftWholeUntilTheSweepAbandonsIt(t *testing.T) {
	w := tcwNew(t)
	w.seed()
	tcwStageAdd(t, w.s, tcwOwnerA, testkit.TopicStoreKeys[2], tcwVals(tcwWork))
	before := w.reads()
	count := func(query string) int {
		var n int
		if err := w.s.DB().QueryRow(query).Scan(&n); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		return n
	}
	stagedRows := func() int {
		return count(`SELECT COUNT(*) FROM topic_values WHERE staged_by IN (SELECT stage_id FROM topic_stages WHERE state = 'staging')`)
	}
	held := stagedRows()
	if held == 0 {
		t.Fatal("premise: the stage has rows")
	}

	w.start(w.worker(worker.TopicCleanupOptions{}))
	w.waitDone()
	if !w.staging() || stagedRows() != held {
		t.Errorf("the staging stage changed while its lease was unexpired: staging %v, rows %d, was %d", w.staging(), stagedRows(), held)
	}

	w.clock.Advance(w.s.TopicLeasePeriod())
	w.waitNoStaging()
	w.waitDone()
	if got := count(`SELECT COUNT(*) FROM topic_values WHERE staged_by IS NOT NULL`); got != 0 {
		t.Errorf("%d staged rows left after the sweep and the clean-up", got)
	}
	w.wantReads(before, "after the sweep")
	w.finish()
}

// TestTopicCleanup_TheSweepRunsAtStartThenEachInterval: the sweep runs once
// when the loop starts, whatever the clock; a lease that expires after is
// left until the clock has stepped a whole interval (a third of the lease
// period), and abandoned then.
func TestTopicCleanup_TheSweepRunsAtStartThenEachInterval(t *testing.T) {
	w := tcwNew(t)
	interval := w.s.TopicLeaseSweepInterval()
	w.expiredStage(tcwOwnerA)

	w.start(w.worker(worker.TopicCleanupOptions{PollInterval: tcwLongPoll}))
	w.waitNoStaging()
	w.waitDone()
	if got := w.count(store.TopicTxLeaseSweep); got != 1 {
		t.Fatalf("%d sweep transactions after the start, want 1", got)
	}

	w.expiredStage(tcwOwnerB)
	w.clock.Advance(interval / 2)
	w.waitIdle()
	if !w.staging() || w.count(store.TopicTxLeaseSweep) != 1 {
		t.Errorf("a lease was swept half an interval on: staging %v, sweeps %d", w.staging(), w.count(store.TopicTxLeaseSweep))
	}
	w.clock.Advance(interval)
	w.waitNoStaging()
	w.waitDone()
	if got := w.count(store.TopicTxLeaseSweep); got != 2 {
		t.Errorf("%d sweep transactions after a whole interval, want 2", got)
	}
	w.finish()
}

// TestTopicCleanup_TheSweepIntervalFollowsTheLeasePeriodOrTheOption: with the
// poll interval beyond it, an idle loop waits until the next sweep, so its
// first wait is the interval: a third of the default period, a third of a
// replaced period, or the option's.
func TestTopicCleanup_TheSweepIntervalFollowsTheLeasePeriodOrTheOption(t *testing.T) {
	for _, tc := range []struct {
		name   string
		period time.Duration // zero leaves the default
		option time.Duration
		want   func(period time.Duration) time.Duration
	}{
		{"the default period", 0, 0, func(p time.Duration) time.Duration { return p / testkit.TopicStoreLeaseIntervalDivisor }},
		{"a replaced period", testkit.TopicStoreShortLeasePeriod, 0, func(p time.Duration) time.Duration { return p / testkit.TopicStoreLeaseIntervalDivisor }},
		{"an explicit interval", 0, tcwExplicitSweep, func(time.Duration) time.Duration { return tcwExplicitSweep }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.period != 0 {
				t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(tc.period))
			}
			w := tcwNew(t)
			w.start(w.worker(worker.TopicCleanupOptions{PollInterval: tcwLongPoll, SweepInterval: tc.option}))
			w.waitIdle()
			want := tc.want(w.s.TopicLeasePeriod())
			if sleeps := w.clock.Sleeps(); len(sleeps) != 1 || sleeps[0] != want {
				t.Errorf("waits %v, want one of %v", sleeps, want)
			}
		})
	}
}

// TestTopicCleanup_ABatchFailingOnALockWaitIsRetriedAndLoggedOnce: with the
// write lock held by another handle past store.BusyTimeout, the first batch
// fails and is logged once with fixed text naming its kind only; once the lock
// is released the loop retries on its next pass and clean-up completes with
// nothing more logged.
func TestTopicCleanup_ABatchFailingOnALockWaitIsRetriedAndLoggedOnce(t *testing.T) {
	w := tcwNew(t)
	w.seed()
	before := w.reads()
	holder, err := store.Open(w.dir)
	if err != nil {
		t.Fatalf("open the lock holder: %v", err)
	}
	t.Cleanup(func() { _ = holder.Close() })
	tx, err := holder.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("hold the write lock: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })

	w.start(w.worker(worker.TopicCleanupOptions{}))
	want := fmt.Sprintf("topic clean-up: %s batch failed, retrying", store.TopicCleanupMoves)
	testkit.WaitTopicCondition(t, "the failure logged", func() (bool, string) {
		return len(w.log.Lines()) > 0, "nothing logged"
	})
	if err := tx.Rollback(); err != nil {
		t.Fatalf("release the write lock: %v", err)
	}
	w.waitIdle()
	if got := w.count(store.TopicTxCleanup); got != 0 {
		t.Fatalf("%d batches committed while the lock was held", got)
	}
	w.clock.Advance(worker.DefaultTopicCleanupPollInterval)
	w.waitDone()

	if lines := w.log.Lines(); len(lines) != 1 || lines[0] != want {
		t.Errorf("log = %q, want the one line %q", lines, want)
	}
	w.wantReads(before, "after the retry")
	w.finish()
}

// TestTopicCleanup_AFailingStoreIsLoggedOncePerStreakWithFixedText: a pass that
// cannot find work, and a sweep that fails, each log one fixed line however
// often they repeat, and return the error.
func TestTopicCleanup_AFailingStoreIsLoggedOncePerStreakWithFixedText(t *testing.T) {
	w := tcwNew(t)
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	wk, err := worker.NewTopicCleanup(worker.TopicCleanupOptions{Store: s, Clock: w.clock, Log: w.log})
	if err != nil {
		t.Fatalf("NewTopicCleanup: %v", err)
	}
	ctx := context.Background()
	for range 2 {
		if ran, err := wk.Step(ctx); ran || err == nil {
			t.Errorf("Step on a closed store = %v, %v; want not run and an error", ran, err)
		}
		if n, err := wk.Sweep(ctx); n != 0 || err == nil {
			t.Errorf("Sweep on a closed store = %d, %v; want none and an error", n, err)
		}
	}
	want := []string{"topic clean-up: finding work failed, retrying", "topic clean-up: lease sweep failed, retrying"}
	if lines := w.log.Lines(); fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Errorf("log = %q, want %q", lines, want)
	}
}

// TestTopicCleanup_StopReturnsOnceTheInFlightBatchEndsAndNoBatchBeginsAfter: a
// Stop whose context has ended returns that error while a batch is in flight
// (it waits for the batch); once the batch is let go it commits, Stop
// returns, and no batch begins after, though work remains. A second Start
// after Start is refused and a Stop with no Start does nothing.
func TestTopicCleanup_StopReturnsOnceTheInFlightBatchEndsAndNoBatchBeginsAfter(t *testing.T) {
	w := tcwNew(t)
	w.seed()
	if err := w.worker(worker.TopicCleanupOptions{}).Stop(context.Background()); err != nil {
		t.Errorf("Stop before Start = %v, want nil", err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.clock.setHook(func(ctx context.Context) {
		once.Do(func() {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		})
	})
	wk := w.worker(worker.TopicCleanupOptions{})
	w.start(wk)
	if err := wk.Start(context.Background()); err == nil {
		t.Error("a second Start succeeded")
	}
	testkit.WaitTopicCondition(t, "a batch in flight", func() (bool, string) {
		select {
		case <-entered:
			return true, ""
		default:
			return false, "no batch waiting on its spacing"
		}
	})
	committed := w.count(store.TopicTxCleanup)

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := wk.Stop(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("Stop with its context ended = %v, want context.Canceled while a batch is in flight", err)
	}
	close(release)
	if err := wk.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := w.count(store.TopicTxCleanup); got != committed+1 {
		t.Errorf("%d batches committed, want the in-flight one to finish: %d", got, committed+1)
	}
	if !w.outstanding() {
		t.Fatal("premise: work remains after the stop")
	}
	w.clock.Advance(worker.DefaultTopicCleanupPollInterval)
	if got := w.count(store.TopicTxCleanup); got != committed+1 {
		t.Errorf("a batch ran after Stop: %d, want %d", got, committed+1)
	}
	testkit.CheckTopicTxUntagged(t, w.rec.Records())
}

// tcwVectorSeed uses the smallest named population spanning two chunks.
// Skip the small row fixture's values so both can share the same Topic.
func (w *tcwWorld) vectorSeed(owner, model string) store.TopicVectorSeed {
	w.t.Helper()
	values := tcwVals(testkit.TopicVectorSpaceJustOverChunk + tcwWork + tcwKept)[tcwWork+tcwKept:]
	seed := make([]store.TopicSeedValue, len(values))
	for i, v := range values {
		seed[i] = store.TopicSeedValue{Bytes: v}
	}
	rows, err := w.s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: seed})
	if err != nil {
		w.t.Fatal(err)
	}
	in := store.TopicVectorSeed{Owner: owner, Model: model, ValueNumbers: rows.ValueNumbers, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}
	if _, err := w.s.TestOnlySeedTopicVectors(context.Background(), in); err != nil {
		w.t.Fatal(err)
	}
	return in
}

func (w *tcwWorld) reembed(in store.TopicVectorSeed) {
	w.t.Helper()
	if _, err := w.s.TestOnlyReseedTopicVectors(context.Background(), in); err != nil {
		w.t.Fatal(err)
	}
}

// sparseVectors reaches a qualifying partition through a real remove and
// row purge, leaving only vector-space work for the lifecycle cases.
func (w *tcwWorld) sparseVectors(owner string) {
	w.t.Helper()
	ctx := context.Background()
	model := testkit.UpgradeFakeModelIDAlpha
	if err := w.s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
		w.t.Fatal(err)
	}
	w.vectorSeed(owner, model)
	var remove [][]byte
	for i, v := range tcwVals(testkit.TopicVectorSpaceJustOverChunk + tcwWork + tcwKept)[tcwWork+tcwKept:] {
		if testkit.TopicVectorSpaceRemoveIndex(i) {
			remove = append(remove, v)
		}
	}
	r, err := w.s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: owner, FoldedKey: testkit.TopicStoreKeys[0].Folded, Values: remove})
	if err != nil {
		w.t.Fatal(err)
	}
	if err := r.Check(ctx); err != nil {
		w.t.Fatal(err)
	}
	if err := r.Stage(ctx); err != nil {
		w.t.Fatal(err)
	}
	if _, err := r.Publish(ctx); err != nil {
		w.t.Fatal(err)
	}
	deadline := time.Now().Add(testkit.TopicPauseWaitDeadline)
	for {
		work, found, err := w.s.FindTopicCleanup(ctx)
		if err != nil {
			w.t.Fatal(err)
		}
		if !found {
			break
		}
		if time.Now().After(deadline) {
			w.t.Fatal("row setup did not drain before vector test")
		}
		if _, err := w.s.RunTopicCleanupBatch(ctx, work); err != nil {
			w.t.Fatal(err)
		}
	}
	parts := testkit.TopicVectorPartitions(w.t, w.dir, owner)
	if len(parts) != 1 || !parts[0].OverThreshold || parts[0].EmptyOlderChunks != 0 {
		w.t.Fatalf("sparse partition premise: %+v", parts)
	}
	if kind, found := testkit.TopicCleanupOutstandingForOwner(w.t, w.dir, owner); !found || kind != store.TopicCleanupKind(store.TopicTxCompaction) {
		w.t.Fatalf("combined read missed compaction: kind=%s outstanding=%t", kind, found)
	}
}

func (w *tcwWorld) seedVectorMix() {
	w.t.Helper()
	w.sparseVectors(tcwOwnerB)
	w.reembed(w.vectorSeed(tcwOwnerA, testkit.UpgradeFakeModelIDBeta))
	for _, owner := range []string{tcwOwnerA, tcwOwnerB} {
		if _, outstanding := testkit.TopicCleanupOutstandingForOwner(w.t, w.dir, owner); !outstanding {
			w.t.Fatal("combined owner read missed vector-space work")
		}
	}
	for _, absent := range []string{testkit.CallerUnknownPosterID, ""} {
		if _, outstanding := testkit.TopicCleanupOutstandingForOwner(w.t, w.dir, absent); outstanding {
			w.t.Fatal("combined owner read included another owner's partitions")
		}
	}
}

func (w *tcwWorld) checkVectorBound() {
	w.t.Helper()
	if err := testkit.CheckTopicChunkBound(testkit.TopicVectorPartitions(w.t, w.dir, "")); err != nil {
		w.t.Fatal(err)
	}
}

func tcwBatches(recs []store.TopicTxStats) []store.TopicTxStats {
	var batches []store.TopicTxStats
	for _, r := range recs {
		if r.Committed && !r.EarlyAttempt && (r.Kind == store.TopicTxCleanup || r.Kind == store.TopicTxChunkDeletion || r.Kind == store.TopicTxCompaction) {
			batches = append(batches, r)
		}
	}
	return batches
}

func tcwBatchKinds(recs []store.TopicTxStats) []store.TopicTxKind {
	var kinds []store.TopicTxKind
	for _, r := range recs {
		kinds = append(kinds, r.Kind)
	}
	return kinds
}

// Idle discovery needs neither row work nor a wake notification from a writer.
// The custom poll and sweep intervals exceed the named vector-poll ceiling.
func TestTopicCleanup_IdleVectorChurnIsDiscoveredByTheClockInterval(t *testing.T) {
	w := tcwNew(t)
	in := w.vectorSeed(tcwOwnerA, testkit.UpgradeFakeModelIDAlpha)
	w.start(w.worker(worker.TopicCleanupOptions{PollInterval: tcwLongPoll, SweepInterval: tcwLongPoll}))
	w.waitDone()
	if sleeps := w.clock.Sleeps(); len(sleeps) == 0 || sleeps[len(sleeps)-1] > worker.TopicCleanupVectorPollInterval {
		t.Fatalf("idle waits=%v exceed vector poll interval", sleeps)
	}
	w.reembed(in)
	if _, rows := testkit.TopicRowCleanupOutstanding(t, w.dir); rows {
		t.Fatal("idle churn unexpectedly created a row-work trigger")
	}
	if kind, outstanding := testkit.TopicCleanupOutstanding(t, w.dir); !outstanding || kind != store.TopicCleanupKind(store.TopicTxChunkDeletion) {
		t.Fatalf("combined read missed idle deletion: %s %t", kind, outstanding)
	}
	w.clock.Advance(worker.TopicCleanupVectorPollInterval)
	w.waitDone()
	if w.count(store.TopicTxChunkDeletion) == 0 {
		t.Fatal("idle loop did not reclaim new churn")
	}
	w.checkVectorBound()
	w.finish()
}

// Stop after one committed compaction leaves a partly emptied source. A new
// worker discovers it afresh, preserving exact vectors and complete KNN pages.
func TestTopicCleanup_CompactionStopAndNewWorkerPreserveVectorsAndKNN(t *testing.T) {
	w := tcwNew(t)
	w.sparseVectors(tcwOwnerA)
	vectors := testkit.ReadTopicDataSnapshot(t, w.s)["topic_vectors"]
	knn := func() store.TopicKNNPage {
		page, err := w.s.ReadTopicKNN(context.Background(), store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: tcwOwnerA, AllTopics: true, Depth: testkit.TopicVectorSpaceJustOverChunk, Take: testkit.TopicVectorSpaceJustOverChunk}, Vector: testkit.TopicStoreVector(1)})
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	before := knn()
	if len(before.Hits) == 0 {
		t.Fatal("KNN preservation premise is empty")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.clock.setHook(func(ctx context.Context) {
		if w.count(store.TopicTxCompaction) > 0 {
			once.Do(func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	})
	first := w.worker(worker.TopicCleanupOptions{})
	w.start(first)
	testkit.WaitTopicCondition(t, "the next compaction waiting before its transaction", func() (bool, string) {
		select {
		case <-entered:
			return true, ""
		default:
			return false, fmt.Sprintf("compactions=%d", w.count(store.TopicTxCompaction))
		}
	})
	// Stop closes admission immediately, then waits for the spacing waiter.
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := first.Stop(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop with a batch in flight: %v", err)
	}
	close(release)
	if err := first.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.clock.setHook(nil)
	committed := w.count(store.TopicTxCompaction)
	if committed == 0 || !testkit.TopicVectorSpaceOutstanding(t, w.dir, tcwOwnerA) {
		t.Fatalf("stop must leave compaction to resume: committed=%d", committed)
	}
	check := func(when string) {
		if got := testkit.ReadTopicDataSnapshot(t, w.s)["topic_vectors"]; got != vectors {
			t.Fatalf("vector bytes/keys changed %s", when)
		}
		if !reflect.DeepEqual(before, knn()) {
			t.Fatalf("KNN page/distances changed %s", when)
		}
	}
	check("after Stop")
	w.clock.Advance(worker.TopicCleanupVectorPollInterval)
	if w.count(store.TopicTxCompaction) != committed {
		t.Fatal("compaction began after Stop")
	}
	w.start(w.worker(worker.TopicCleanupOptions{}))
	w.waitDone()
	if w.count(store.TopicTxCompaction) <= committed {
		t.Fatal("replacement loop did not resume compaction")
	}
	check("after replacement")
	w.checkVectorBound()
	w.finish()
}

// A real SQLite busy timeout must produce only the fixed vector-kind log,
// then succeed after the other handle releases its lock and polling resumes.
func TestTopicCleanup_VectorBatchLockTimeoutIsLoggedAndRetried(t *testing.T) {
	w := tcwNew(t)
	w.reembed(w.vectorSeed(tcwOwnerA, testkit.UpgradeFakeModelIDAlpha))
	release := testkit.HoldStoreWriteLock(t, w.dir)
	if kind, outstanding := testkit.TopicCleanupOutstanding(t, w.dir); !outstanding || kind != store.TopicCleanupKind(store.TopicTxChunkDeletion) {
		t.Fatalf("combined read under the write lock missed deletion: %s %t", kind, outstanding)
	}
	// The other owner's wait finishes even while this owner's vector work
	// and another handle's write lock remain outstanding.
	testkit.WaitTopicCleanupDoneForOwner(t, w.dir, tcwOwnerB)
	wk := w.worker(worker.TopicCleanupOptions{})
	if ran, err := wk.Step(context.Background()); ran || err == nil {
		t.Fatalf("locked vector Step: ran=%t err=%v", ran, err)
	}
	if got := tcwBatches(w.rec.Records()); len(got) != 0 {
		t.Fatalf("locked vector batch committed: kinds=%v", tcwBatchKinds(got))
	}
	want := "topic clean-up: chunk_deletion batch failed, retrying"
	if lines := w.log.Lines(); len(lines) != 1 || lines[0] != want {
		t.Fatalf("vector failure log=%q; want only %q", lines, want)
	}
	release()
	w.start(wk)
	w.waitDone()
	if w.count(store.TopicTxChunkDeletion) == 0 {
		t.Fatal("chunk batch was not retried after the lock was released")
	}
	if lines := w.log.Lines(); len(lines) != 1 || lines[0] != want {
		t.Fatalf("successful retry changed fixed log=%q", lines)
	}
	w.checkVectorBound()
	w.finish()
}
