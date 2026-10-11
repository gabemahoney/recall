package core_test

// Scope: the staged Topic add in core (Epic 6b, SR-7.1, SR-7.2, SR-7.5,
// SR-8.2, SR-8.3 and SR-17.3; internal/core/topics_staged.go).
//
// Covered:
//   - the threshold is invisible: an add of 500 distinct values (one
//     transaction), one of 501 (staged), and one whose by-bytes reads would
//     pass the read bound (the visible commit's fallback to staging) give the
//     same outcomes, stored positions, usage and refusals, in the same error
//     order (tier 7 before tier 9, Topic cap before value cap), on both the
//     open-store and state-directory forms;
//   - a refusal under the lease leaves no stage staging and no lease held;
//   - a paused stage (the pause seam) is invisible to every read, which never
//     wait, until the publish, which makes it all visible at once; the owner's
//     other write waits and then runs against the published state; another
//     owner never waits;
//   - the holder renews its lease through a hold longer than the lease
//     period, and through a long checks step (the checks-step hook, SR-8.3),
//     after which the add succeeds with its values visible;
//   - a holder that loses its lease (expired, cleared, abandoned by the
//     owner's next write after it expired or was recorded more than two
//     periods ahead) or whose stage is abandoned fails with exactly the
//     tier-2 error, with nothing it staged visible and its created key free;
//   - a call cancelled before the publish, held at the pause gate or in the
//     checks step, abandons its stage and releases its lease at once.
//
// Not here: the store's staging, publish and lease primitives and their
// transaction records (internal/store/topics_test.go, topic_lease_test.go);
// the single-transaction add's own semantics (topics_ops_test.go); the
// staged step of the isolation script (topics_isolation_test.go); the
// subprocess forms (the acceptance tests).
//
// The pause seam is a process environment variable and the lease clock is the
// fixture handle's (testkit.TopicOffsetClock), so these tests do not run in
// parallel. Every wait polls under a deadline; none sleeps a fixed time.
// Helpers use the TS suffix; the fixture and forms are topics_ops_test.go's.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// stCallTS is an add running on its own goroutine.
type stCallTS struct {
	done chan struct{}
	res  core.TopicAddResult
	err  error
}

// startTS runs an add by admin for owner on the open-store form.
func (e *addEnvTO) startTS(ctx context.Context, owner, key string, items [][]byte) *stCallTS {
	c := &stCallTS{done: make(chan struct{})}
	req := e.adminReqTO(owner, key, items...)
	go func() {
		defer close(c.done)
		c.res, c.err = core.TopicAdd(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	}()
	return c
}

// finished is whether the call has returned.
func (c *stCallTS) finished() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// wait blocks until the call returns, up to the testkit's wait deadline.
func (c *stCallTS) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(testkit.TopicPauseWaitDeadline):
		t.Fatalf("%s: the call did not return within %s", what, testkit.TopicPauseWaitDeadline)
	}
}

// stEnvTS is an add fixture whose store handle follows an offset clock the
// test steps. A period above zero sets the lease period for the fixture's
// handle (the variable is read when the store opens).
func stEnvTS(t *testing.T, period time.Duration) (*addEnvTO, *testkit.TopicOffsetClock) {
	t.Helper()
	if period > 0 {
		t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(period))
	}
	e := newAddEnvTO(t)
	clock := &testkit.TopicOffsetClock{}
	e.fx.h.Store.SetClock(clock.Clock())
	return e, clock
}

// queryIntTS is one integer read with raw SQL on the fixture's database.
func (e *addEnvTO) queryIntTS(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := e.fx.h.Store.DB().QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// valueRowsTS is how many value rows owner has, staged or not.
func (e *addEnvTO) valueRowsTS(t *testing.T, owner string) int64 {
	t.Helper()
	return e.queryIntTS(t, `SELECT COUNT(*) FROM topic_values v JOIN topic_owners o ON o.owner_id = v.owner_id WHERE o.owner = ?`, owner)
}

// stagesTS is how many stages, of any owner, are in state, read through the
// testkit's read-only stage reader. A test that needs one owner's reads the
// count before and after, as every owner here is fresh to its own stage.
func stagesTS(t *testing.T, e *addEnvTO, state store.TopicStageState) int {
	t.Helper()
	n := 0
	for _, s := range testkit.TopicStageStates(t, e.fx.h.StateDir) {
		if s.State == state {
			n++
		}
	}
	return n
}

// storedTS is owner's stored values in position order, leaving out the rows
// of a stage that is not published.
func (e *addEnvTO) storedTS(t *testing.T, owner string) [][]byte {
	t.Helper()
	rows, err := e.fx.h.Store.DB().Query(`SELECT v.bytes FROM topic_values v
		JOIN topic_owners o ON o.owner_id = v.owner_id
		LEFT JOIN topic_stages s ON s.stage_id = v.staged_by
		WHERE o.owner = ? AND v.removed = 0 AND (v.staged_by IS NULL OR s.state = 'published')
		ORDER BY v.position`, owner)
	if err != nil {
		t.Fatalf("read the stored values: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out [][]byte
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// waitHeldTS waits until owner has rows value rows and a stage in staging:
// the staged call has written everything and is at its pause gate.
func (e *addEnvTO) waitHeldTS(t *testing.T, owner string, rows int64) {
	t.Helper()
	testkit.WaitTopicCondition(t, "the staged call held at its gate", func() (bool, string) {
		n, staged := e.valueRowsTS(t, owner), testkit.TopicStagedWrite(t, e.fx.h.StateDir)
		return n == rows && staged, fmt.Sprintf("value rows and staging: %d rows, staging %v", n, staged)
	})
}

// outcomesTS is the outcomes a call's items must get when live are the
// Topic's live values: already_present for a live value, else added at a
// value's first position and duplicate_in_call at its repeats.
func outcomesTS(items, live [][]byte) []string {
	seen := map[string]bool{}
	out := make([]string, len(items))
	for i, it := range items {
		switch {
		case slices.ContainsFunc(live, func(l []byte) bool { return string(l) == string(it) }):
			out[i] = core.TopicOutcomeAlreadyPresent
		case seen[string(it)]:
			out[i] = core.TopicOutcomeDuplicateInCall
		default:
			out[i] = core.TopicOutcomeAdded
			seen[string(it)] = true
		}
	}
	return out
}

// stRouteTS is one way an add of distinct values reaches the store.
type stRouteTS struct {
	name     string
	distinct int
	// seedSplit seeds the Topic's values (and buckets that pass the read
	// bound together) in place of adding them, so the single-transaction add
	// reports it must stage although its distinct values are within the
	// inline limit.
	seedSplit bool
	// staged is whether the call is staged.
	staged bool
	// repeated gives the call testkit.TopicStoreRepeatedItems: more items
	// than the inline limit, exactly that many distinct values, none of them
	// the Topic's.
	repeated bool
}

var stRoutesTS = []stRouteTS{
	{"inline limit", testkit.TopicStoreAtThreshold, false, false, false},
	{"over the inline limit", testkit.TopicStoreOverThreshold, false, true, false},
	{"read-bound fallback", testkit.TopicStoreAtThreshold, true, true, false},
	{"items over the limit, distinct values within it", testkit.TopicStoreAtThreshold, false, false, true},
}

// TestTopicsStaging_ThresholdIsInvisible: whichever way a call reaches the
// store (500 distinct values in one transaction; 501, staged; 500 whose reads
// pass the read bound, falling back to staging) it gets the same outcomes
// from the one oracle, stores the new values at the positions after the
// Topic's in first-occurrence order, moves usage by the new values, and is
// refused with the same error in the same order: the value-size cap (tier 7)
// before the Topic cap before the value cap (tier 9). A refusal leaves no
// stage staging and no lease held. Both forms.
func TestTopicsStaging_ThresholdIsInvisible(t *testing.T) {
	e := newAddEnvTO(t)
	key, otherKey := testkit.TopicStoreKeys[0], testkit.TopicStoreKeys[1]
	have := testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
	over := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+1)[0]
	sizeCap := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValueBytes, int64(testkit.TopicStoreBulkValueSize))
	valuesCap := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxValues, 1)
	for _, f := range addFormsTO {
		for _, r := range stRoutesTS {
			t.Run(f.name+"/"+r.name, func(t *testing.T) {
				owner := distinctPosterTE(t)
				if r.seedSplit {
					testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, key, have)
				} else {
					e.okTO(t, "create the Topic", f, owner, key.Written, have)
				}
				before := e.usageTO(t, owner)
				var fresh, items [][]byte
				if r.repeated {
					items = testkit.TopicStoreRepeatedItems()
					fresh = items[:r.distinct]
				} else {
					fresh = testkit.TopicStoreBulkValues(r.distinct - len(have))
					items = slices.Concat([][]byte{have[0], fresh[0], fresh[0], fresh[1], have[1]}, fresh[2:])
				}
				publishedBefore := stagesTS(t, e, store.TopicStagePublished)

				// The refusals, in order, change nothing.
				withOver := slices.Concat(fresh[:3], [][]byte{over}, fresh[3:])
				e.refuseTO(t, "tier 7 before tier 9", f, owner, key.Written, withOver,
					core.TopicValueTooLargeError(3, int64(len(over)), int64(testkit.TopicStoreBulkValueSize)),
					capOptTO(sizeCap.With(testkit.TopicsConfigKeyMaxValues, 1)))
				e.refuseTO(t, "the Topic cap before the value cap", f, owner, otherKey.Written, fresh,
					core.TopicCapTopicsError(before.TopicsUsed, before.TopicsUsed),
					capOptTO(valuesCap.With(testkit.TopicsConfigKeyMaxTopics, before.TopicsUsed)))
				e.refuseTO(t, "the value cap", f, owner, key.Written, fresh,
					core.TopicCapValuesError(before.ValuesUsed, 1), capOptTO(valuesCap))
				if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
					t.Errorf("a refused add left a stage staging or a lease held")
				}
				if got := stagesTS(t, e, store.TopicStagePublished); got != publishedBefore {
					t.Errorf("published stages after refusals = %d, want %d", got, publishedBefore)
				}

				res := e.okTO(t, "the add", f, owner, key.Written, items)
				if res.Created || !slices.Equal(res.Outcomes, outcomesTS(items, have)) {
					t.Errorf("created %v outcomes %v, want an existing Topic and %v", res.Created, res.Outcomes, outcomesTS(items, have))
				}
				stored := e.storedTS(t, owner)
				if tail := stored[len(stored)-len(fresh):]; !slices.EqualFunc(tail, fresh, func(a, b []byte) bool { return string(a) == string(b) }) {
					t.Errorf("the new values are not the last stored, at the next positions, in first-occurrence order")
				}
				var freshBytes int64
				for _, v := range fresh {
					freshBytes += int64(len(v))
				}
				want := store.TopicUsage{
					TopicsUsed: before.TopicsUsed, ValuesUsed: before.ValuesUsed + int64(len(fresh)), BytesUsed: before.BytesUsed + freshBytes,
				}
				if got := e.usageTO(t, owner); got != want {
					t.Errorf("usage %+v, want %+v", got, want)
				}
				wantStages := publishedBefore
				if r.staged {
					wantStages++
				}
				if got := stagesTS(t, e, store.TopicStagePublished); got != wantStages {
					t.Errorf("published stages = %d, want %d (staged: %v)", got, wantStages, r.staged)
				}
				if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
					t.Errorf("a stage is still staging after the add returned")
				}
				again := e.okTO(t, "the same add again", f, owner, key.Written, items)
				if again.Created || !slices.Equal(again.Outcomes, outcomesTS(items, slices.Concat(have, fresh))) {
					t.Errorf("repeat: created %v outcomes %v, want every value already present", again.Created, again.Outcomes)
				}
			})
		}
	}
}

// stPausedTS is stPausedOwnerTS for a fresh owner.
func stPausedTS(t *testing.T, e *addEnvTO, ctx context.Context) (owner, key string, vals [][]byte, call *stCallTS, release func()) {
	t.Helper()
	return stPausedOwnerTS(t, e, ctx, distinctPosterTE(t))
}

// stPausedOwnerTS starts a staged add (more distinct values than the inline
// limit) by admin for owner's created Topic, held at the pause gate with its
// stage fully written. It returns the owner, the key, the values and the held
// call; release lets it publish.
func stPausedOwnerTS(t *testing.T, e *addEnvTO, ctx context.Context, owner string) (_, key string, vals [][]byte, call *stCallTS, release func()) {
	t.Helper()
	pause := testkit.SetTopicPause(t)
	key = testkit.TopicStoreKeys[0].Written
	vals = testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
	call = e.startTS(ctx, owner, key, vals)
	e.waitHeldTS(t, owner, int64(len(vals)))
	return owner, key, vals, call, func() { testkit.ReleaseTopicPause(t, pause) }
}

// TestTopicsStaging_PausedStageIsInvisibleUntilPublishAllAtOnce: while a
// staged add is held before its publish with every value written, usage,
// served by reads that never wait, shows nothing of it; the lease is held and
// the stage is staging. After the pause is released, polled reads see either
// nothing or all of it, never a part, and the end state is every value live.
func TestTopicsStaging_PausedStageIsInvisibleUntilPublishAllAtOnce(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, _, vals, call, release := stPausedTS(t, e, ctx)

	readCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	defer cancel()
	u, err := e.fx.h.Store.TopicUsage(readCtx, owner)
	if err != nil || u != (store.TopicUsage{}) {
		t.Fatalf("usage while held = (%+v, %v), want zero from a read that did not wait", u, err)
	}
	if call.finished() {
		t.Fatalf("the call returned while held at its gate")
	}
	if !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("the holder's lease is not held")
	}

	var mu sync.Mutex
	var seen []int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if u, err := e.fx.h.Store.TopicUsage(ctx, owner); err == nil {
				mu.Lock()
				seen = append(seen, u.ValuesUsed)
				mu.Unlock()
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	release()
	call.wait(t, "publish")
	close(stop)
	wg.Wait()

	if call.err != nil || !call.res.Created || len(call.res.Outcomes) != len(vals) {
		t.Fatalf("staged add = (%+v, %v), want it created with %d outcomes", call.res, call.err, len(vals))
	}
	for _, n := range seen {
		if n != 0 && n != int64(len(vals)) {
			t.Fatalf("a read saw %d of %d values, want none or all", n, len(vals))
		}
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(vals)) {
		t.Errorf("values after the publish = %d, want %d", got, len(vals))
	}
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("a stage or lease remains after the publish")
	}
}

// TestTopicsStaging_OwnersOtherWriteWaitsOthersNever: while a stage is held,
// another write by the same owner does not return (it polls: the store's
// transaction record shows its attempt rolled back on the held lease), and
// once the stage publishes it runs against the published state, a value the
// stage stored being already present; another owner's write is not delayed.
// The owner is a bot and is waited on both as admin and as itself (the owner
// caller).
func TestTopicsStaging_OwnersOtherWriteWaitsOthersNever(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, key, vals, call, release := stPausedOwnerTS(t, e, ctx, testkit.TopicUsageBotOne.Owner)
	extra := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+2)[0]
	extraOwn := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+4)[0]

	other := distinctPosterTE(t)
	freeCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	res, err := core.TopicAdd(freeCtx, e.fx.h.Store, e.adminReqTO(other, key, extra), core.WithTopicDeployment(e.d))
	cancel()
	if err != nil || !res.Created {
		t.Fatalf("another owner's add while held = (%+v, %v), want it created without waiting", res, err)
	}

	waiter := e.startTS(ctx, owner, key, [][]byte{vals[0], extra})
	ownWaiter := &stCallTS{done: make(chan struct{})}
	ownReq := testkit.CoreTopicAddRequest(core.DeclareCaller(owner), key, vals[1], extraOwn)
	go func() {
		defer close(ownWaiter.done)
		ownWaiter.res, ownWaiter.err = core.TopicAdd(ctx, e.fx.h.Store, ownReq, core.WithTopicDeployment(e.d))
	}()
	testkit.WaitTopicCondition(t, "the owner's second write polling the held lease", func() (bool, string) {
		n := 0
		for _, r := range e.rec.Records() {
			if r.Kind == store.TopicTxVisibleCommit && !r.Committed {
				n++
			}
		}
		return n >= 2, fmt.Sprintf("%d rolled-back attempts recorded", n)
	})
	if waiter.finished() || ownWaiter.finished() {
		t.Fatalf("the owner's second write returned while its stage was held: (%+v, %v), (%+v, %v)", waiter.res, waiter.err, ownWaiter.res, ownWaiter.err)
	}

	release()
	call.wait(t, "the staged add")
	waiter.wait(t, "the waiting write")
	ownWaiter.wait(t, "the owner caller's waiting write")
	if call.err != nil || waiter.err != nil || ownWaiter.err != nil {
		t.Fatalf("errors: staged %v, waiting %v, waiting as the owner %v", call.err, waiter.err, ownWaiter.err)
	}
	if ownWaiter.res.Created || !slices.Equal(ownWaiter.res.Outcomes, []string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAdded}) {
		t.Errorf("the owner caller's waiting write = %+v, want an existing Topic, its first value present", ownWaiter.res)
	}
	want := []string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAdded}
	if waiter.res.Created || !slices.Equal(waiter.res.Outcomes, want) {
		t.Errorf("waiting write = %+v, want an existing Topic and %v: it ran against the published state", waiter.res, want)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(vals))+2 {
		t.Errorf("values = %d, want %d", got, len(vals)+2)
	}
}

// TestTopicsStaging_HolderRenewsThroughAHoldLongerThanThePeriod: with a short
// lease period, a staged add held before its publish past the time its lease
// would have expired still holds an unexpired lease (renewed), and publishes
// when released. The stage's first expiry is no later than one period after
// the call was first seen held, so the lease is read as unexpired once the
// wall clock is past that bound.
func TestTopicsStaging_HolderRenewsThroughAHoldLongerThanThePeriod(t *testing.T) {
	const period = testkit.TopicStoreShortLeasePeriod
	e, _ := stEnvTS(t, period)
	ctx := context.Background()
	owner, _, vals, call, release := stPausedTS(t, e, ctx)

	firstExpiryBound := time.Now().Add(period)
	testkit.WaitTopicCondition(t, "the wall clock past the lease's first expiry", func() (bool, string) {
		return time.Now().After(firstExpiryBound), "not yet"
	})
	if call.finished() {
		t.Fatalf("the call returned while held: (%+v, %v)", call.res, call.err)
	}
	if !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), period) {
		t.Errorf("the lease expired during the hold, past its first expiry")
	}
	release()
	call.wait(t, "publish")
	if call.err != nil || !call.res.Created {
		t.Fatalf("add after a long hold = (%+v, %v), want it created", call.res, call.err)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(vals)) {
		t.Errorf("values = %d, want %d", got, len(vals))
	}
}

// stCheckHookTS installs a checks-step hook that reports the call has reached
// it and holds it there until release is called or the call's context is
// done. The hook is restored and released at cleanup.
func stCheckHookTS(t *testing.T) (entered <-chan struct{}, release func()) {
	t.Helper()
	ent, rel := make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	t.Cleanup(core.SetTopicStagedCheckHook(func(ctx context.Context) {
		enterOnce.Do(func() { close(ent) })
		select {
		case <-rel:
		case <-ctx.Done():
		}
	}))
	release = func() { releaseOnce.Do(func() { close(rel) }) }
	t.Cleanup(release)
	return ent, release
}

// waitEnteredTS waits until the held call has reached the checks-step hook.
func waitEnteredTS(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(testkit.TopicPauseWaitDeadline):
		t.Fatalf("the call did not reach the checks step within %s", testkit.TopicPauseWaitDeadline)
	}
}

// TestTopicsStaging_HolderRenewsThroughALongChecksStep (SR-8.3): with a short
// lease period, a staged add held in its checks step past the lease's first
// expiry still holds an unexpired lease (renewed) with its stage staging and
// nothing of it visible, and once the step proceeds the add succeeds with
// every value visible.
func TestTopicsStaging_HolderRenewsThroughALongChecksStep(t *testing.T) {
	const period = testkit.TopicStoreShortLeasePeriod
	e, _ := stEnvTS(t, period)
	entered, release := stCheckHookTS(t)
	owner, key := distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
	call := e.startTS(context.Background(), owner, key, vals)
	waitEnteredTS(t, entered)

	// The lease was taken before the call reached the step, so it expires no
	// later than one period from now unless renewed.
	firstExpiryBound := time.Now().Add(period)
	testkit.WaitTopicCondition(t, "the wall clock past the lease's first expiry", func() (bool, string) {
		return time.Now().After(firstExpiryBound), "not yet"
	})
	if call.finished() {
		t.Fatalf("the call returned while held in its checks step: (%+v, %v)", call.res, call.err)
	}
	if !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), period) {
		t.Errorf("the lease expired during the checks step")
	}
	if !testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
		t.Errorf("the stage is not staging during the checks step")
	}
	if u := e.usageTO(t, owner); u != (store.TopicUsage{}) {
		t.Errorf("usage during the checks step = %+v, want zero", u)
	}

	release()
	call.wait(t, "the add")
	if call.err != nil || !call.res.Created || len(call.res.Outcomes) != len(vals) {
		t.Fatalf("add after a long checks step = (%+v, %v), want it created with %d outcomes", call.res, call.err, len(vals))
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(vals)) {
		t.Errorf("values = %d, want %d", got, len(vals))
	}
	if stored := e.storedTS(t, owner); len(stored) != len(vals) {
		t.Errorf("visible stored values = %d, want %d", len(stored), len(vals))
	}
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), period) {
		t.Errorf("a stage or lease remains after the publish")
	}
}

// TestTopicsStaging_CancelledInTheChecksStepAbandonsItsStage: a call
// cancelled while held in its checks step returns exactly the tier-2 error,
// abandons its stage, releases its lease (the period is the default, so it
// was released, not expired) and shows nothing of it.
func TestTopicsStaging_CancelledInTheChecksStepAbandonsItsStage(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	entered, _ := stCheckHookTS(t)
	callCtx, cancelCall := context.WithCancel(context.Background())
	defer cancelCall()
	owner, key := distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
	call := e.startTS(callCtx, owner, key, vals)
	waitEnteredTS(t, entered)

	cancelCall()
	call.wait(t, "the cancelled call")
	assertAddErrorTO(t, "the call cancelled in its checks step", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
		t.Errorf("the cancelled call left a stage staging")
	}
	if testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("the cancelled call left its lease held")
	}
	if got := stagesTS(t, e, store.TopicStageAbandoned); got != 1 {
		t.Errorf("abandoned stages = %d, want 1", got)
	}
	if u := e.usageTO(t, owner); u != (store.TopicUsage{}) {
		t.Errorf("usage after the cancelled call = %+v, want zero", u)
	}
	if stored := e.storedTS(t, owner); len(stored) != 0 {
		t.Errorf("visible stored values = %d, want none", len(stored))
	}
}

// stLossTS is one way a held stage's owner loses it before the publish.
type stLossTS struct {
	name string
	// cause makes the loss; nextWrite is whether the owner's next write comes
	// before the holder's publish (and so is the one that abandons the stage).
	cause     func(t *testing.T, e *addEnvTO, clock *testkit.TopicOffsetClock, owner string)
	nextWrite bool
}

var stLossesTS = []stLossTS{
	{"lease expired", func(t *testing.T, e *addEnvTO, c *testkit.TopicOffsetClock, _ string) {
		c.Step(e.fx.h.Store.TopicLeasePeriod())
	}, false},
	{"lease expired, abandoned by the owner's next write", func(t *testing.T, e *addEnvTO, c *testkit.TopicOffsetClock, _ string) {
		c.Step(e.fx.h.Store.TopicLeasePeriod())
	}, true},
	{"lease recorded more than two periods ahead, abandoned by the owner's next write", func(t *testing.T, e *addEnvTO, c *testkit.TopicOffsetClock, _ string) {
		c.Step(-2 * store.TopicLeaseExpiryAheadFactor * e.fx.h.Store.TopicLeasePeriod())
	}, true},
	{"lease cleared", func(t *testing.T, e *addEnvTO, _ *testkit.TopicOffsetClock, owner string) {
		if _, err := e.fx.h.Store.DB().Exec(`UPDATE topic_owners SET lease_stage_id = NULL, lease_expires_ms = NULL WHERE owner = ?`, owner); err != nil {
			t.Fatalf("clear the lease: %v", err)
		}
	}, false},
	{"stage abandoned", func(t *testing.T, e *addEnvTO, _ *testkit.TopicOffsetClock, owner string) {
		if _, err := e.fx.h.Store.DB().Exec(`UPDATE topic_stages SET state = 'abandoned' WHERE owner_id = (SELECT owner_id FROM topic_owners WHERE owner = ?)`, owner); err != nil {
			t.Fatalf("abandon the stage: %v", err)
		}
	}, false},
}

// TestTopicsStaging_HolderThatLosesItsStageFailsDatabaseUnavailable: a
// holder whose lease expired, was cleared, or was abandoned (by the owner's
// next write, once expired or recorded more than two periods ahead, which
// frees its created key at once; or the stage itself) fails with exactly the
// tier-2 error, nothing it staged is visible, and the owner's next add
// creates the key afresh with every value new and does not wait.
func TestTopicsStaging_HolderThatLosesItsStageFailsDatabaseUnavailable(t *testing.T) {
	for _, loss := range stLossesTS {
		t.Run(loss.name, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			ctx := context.Background()
			owner, key, vals, call, release := stPausedTS(t, e, ctx)
			loss.cause(t, e, clock, owner)

			var between core.TopicAddResult
			if loss.nextWrite {
				extra := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+3)[0]
				nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
				var err error
				between, err = core.TopicAdd(nextCtx, e.fx.h.Store, e.adminReqTO(owner, key, extra), core.WithTopicDeployment(e.d))
				cancel()
				if err != nil || !between.Created {
					t.Fatalf("the owner's next write = (%+v, %v), want it to abandon the stage and create the freed key", between, err)
				}
			}
			release()
			call.wait(t, "the holder")
			assertAddErrorTO(t, "the holder that lost its stage", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)

			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
				t.Errorf("a stage is still staging")
			}
			stored := e.storedTS(t, owner)
			wantStored := 0
			if loss.nextWrite {
				wantStored = 1
			}
			if len(stored) != wantStored {
				t.Errorf("visible stored values = %d, want %d: nothing the holder staged", len(stored), wantStored)
			}
			if got := e.usageTO(t, owner).ValuesUsed; got != int64(wantStored) {
				t.Errorf("usage values = %d, want %d", got, wantStored)
			}
			if loss.nextWrite {
				return
			}
			next := e.okTO(t, "the next add", addFormsTO[0], owner, key, vals[:2])
			if !next.Created || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded}) {
				t.Errorf("next add = %+v, want the key created afresh with both values new", next)
			}
		})
	}
}

// TestTopicsStaging_CancelledCallAbandonsItsStageAtOnce: a call cancelled
// while held before its publish returns exactly the tier-2 error, leaves no
// stage staging and no lease held (the lease period is the default, so it was
// released, not expired), shows nothing it staged, and the owner's next add
// runs at once and creates the freed key.
func TestTopicsStaging_CancelledCallAbandonsItsStageAtOnce(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	callCtx, cancelCall := context.WithCancel(context.Background())
	defer cancelCall()
	owner, key, vals, call, _ := stPausedTS(t, e, callCtx)

	cancelCall()
	call.wait(t, "the cancelled call")
	assertAddErrorTO(t, "the cancelled call", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
		t.Errorf("the cancelled call left a stage staging")
	}
	if testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("the cancelled call left its lease held")
	}
	if got := stagesTS(t, e, store.TopicStageAbandoned); got != 1 {
		t.Errorf("abandoned stages = %d, want 1", got)
	}
	if u := e.usageTO(t, owner); u != (store.TopicUsage{}) {
		t.Errorf("usage after the cancelled call = %+v, want zero", u)
	}
	nextCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
	defer cancel()
	next, err := core.TopicAdd(nextCtx, e.fx.h.Store, e.adminReqTO(owner, key, vals[0]), core.WithTopicDeployment(e.d))
	if err != nil || !next.Created || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeAdded}) {
		t.Errorf("next add = (%+v, %v), want the freed key created with the value new", next, err)
	}
}
