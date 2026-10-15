package core_test

// Scope: the staged Topic add in core (Epic 6b, SR-7.1, SR-7.2, SR-7.5,
// SR-8.2, SR-8.3 and SR-17.3; internal/core/topics_staged.go).
//
// Semantic and hybrid readers also poll a paused add: existing vectors stay
// visible and pending counts and hybrid matches change only at publish.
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
//     checks step, abandons its stage and releases its lease at once;
//   - Epic 12: status joins the readers of a held stage: the Topic block's
//     owner figures and admin's totals, polled through a held stage, show
//     none of it until the publish, then all of it in one step, and show
//     none of an abandoned stage's values. Epics 8 and 11 (removed, deleted
//     and collapsed values) are not on this branch, so status joins no
//     liveness row of theirs here; the store's liveness rule is exercised
//     by status in internal/store/topics_test.go.
//
//   - Epic 8: remove and delete are writes of the owner: a held lease makes
//     them wait (and run against the published state), another owner's never
//     wait, and an expired lease is abandoned in their own transaction.
//
//   - Epic 8 (the staged remove, topics_staged.go topicRemoveStaged): a remove of
//     999, 1,000 and 1,001 distinct values, of every value (which deletes the
//     Topic) and one whose by-bytes reads pass the read bound gives the same
//     results, outcomes and usage on both forms, staging only above the
//     threshold; the refusals come first, in the same order, with nothing
//     staged; a held stage is invisible to every read, which never wait,
//     until the publish makes it all visible at once, while the owner's other
//     write waits and another owner's never does; a lost lease or abandoned
//     stage, and a call cancelled at the pause gate or in the checks step,
//     fail with exactly the tier-2 error, nothing taking effect and the
//     lease released at once; every transaction is within the row budget and
//     the batch spacing.
//
//   - Epic 4 (the staged alias add, topics_staged.go topicAliasAddStaged, which
//     stages nothing): an alias add of 1,000 and 1,001 distinct keys, of
//     1,000 whose reads would pass the read bound, and of more items than 1,000
//     over 1,000 distinct keys gives the same results, outcomes, key order, key
//     version and document, and usage on both forms, staging only above the
//     threshold, with the refusals the same and in the same order on every
//     route; a not-found staged call releases its lease; a held one is
//     invisible to get, list and search, which never wait, until the publish
//     makes every key visible at once, while the owner's other write waits and
//     another owner's never does; a lost lease or abandoned stage, and a call
//     cancelled at the pause gate or in the checks step, fail with exactly the
//     tier-2 error, nothing taking effect; the holder renews its lease through
//     a long hold; the 2,668-key set is reached through a staged call and one
//     key past it is refused with the bound's error. The staged add and remove
//     tests above run through the flow the alias add now shares
//     (runTopicStaged), and so keep their behaviour pinned.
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
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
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

// ---------------------------------------------------------------------------
// Reads beside a staged add (Part 7): get, list and owners never see a stage
// that is not published, and never wait for it.
// ---------------------------------------------------------------------------

// stViewTS is what get, list and owners show of one owner and Topic.
type stViewTS struct {
	found  bool
	values []string
	rows   []core.TopicListRow
	usage  core.TopicUsageResult
	// owner is the owner's owners row, nil when the owner is not listed.
	owner *core.TopicOwnerRow
}

// stFullTS asks for every row of a Topic in one page.
func stFullTS() core.TopicPageParams {
	return core.TopicPageParams{K: store.TopicRowBudget, KSupplied: true, MaxTotal: 2 * store.TopicRowBudget, MaxTotalSupplied: true}
}

// adminReadTS is the common request of admin reading owner's data.
func (e *addEnvTO) adminReadTS(owner string) core.TopicRequest {
	return core.TopicRequest{Caller: core.DeclareCaller(e.fx.secrets.admin.Reveal()), Owner: owner, OwnerSupplied: owner != ""}
}

// readCtxTS bounds a read: a read that waited on the held writer would run
// out of it and fail.
func readCtxTS() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
}

// getPageTS is one get page of owner's Topic key, a fresh call with pg or the
// page pg's cursor names.
func (e *addEnvTO) getPageTS(owner, key string, pg core.TopicPageParams) (core.TopicGetResult, error) {
	ctx, cancel := readCtxTS()
	defer cancel()
	req := core.TopicGetRequest{TopicRequest: e.adminReadTS(owner), TopicPageParams: pg}
	if pg.CursorSupplied {
		req.Owner, req.OwnerSupplied = "", false
	} else {
		req.Key, req.KeySupplied = key, true
	}
	return core.TopicGet(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
}

// listPageTS is one list page of owner's Topics.
func (e *addEnvTO) listPageTS(owner string, pg core.TopicPageParams) (core.TopicListResult, error) {
	ctx, cancel := readCtxTS()
	defer cancel()
	req := core.TopicListRequest{TopicRequest: e.adminReadTS(owner), TopicPageParams: pg}
	if pg.CursorSupplied {
		req.Owner, req.OwnerSupplied = "", false
	}
	return core.TopicList(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
}

// ownersPageTS is one owners page.
func (e *addEnvTO) ownersPageTS(pg core.TopicPageParams) (core.TopicOwnersResult, error) {
	ctx, cancel := readCtxTS()
	defer cancel()
	req := core.TopicOwnersRequest{TopicRequest: e.adminReadTS(""), TopicPageParams: pg}
	return core.TopicOwners(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
}

// viewErrTS reads owner's Topic key through all three reads, each to its last
// page, and reports the first error.
func (e *addEnvTO) viewErrTS(owner, key string) (v stViewTS, err error) {
	for pg := stFullTS(); ; {
		res, err := e.getPageTS(owner, key, pg)
		if err != nil {
			return v, fmt.Errorf("get: %w", err)
		}
		v.found = res.Found
		for _, r := range res.Results {
			v.values = append(v.values, r.Value)
		}
		if !res.HasMore {
			break
		}
		pg = core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}
	}
	for pg, first := stFullTS(), true; ; {
		res, err := e.listPageTS(owner, pg)
		if err != nil {
			return v, fmt.Errorf("list: %w", err)
		}
		if first {
			v.usage = res.Usage
		}
		v.rows = append(v.rows, res.Results...)
		if first = false; !res.HasMore {
			break
		}
		pg = core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}
	}
	for pg := stFullTS(); ; {
		res, err := e.ownersPageTS(pg)
		if err != nil {
			return v, fmt.Errorf("owners: %w", err)
		}
		for i := range res.Results {
			if res.Results[i].Owner == owner {
				v.owner = &res.Results[i]
			}
		}
		if !res.HasMore {
			break
		}
		pg = core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}
	}
	return v, nil
}

// viewTS is viewErrTS failing the test on an error.
func (e *addEnvTO) viewTS(t *testing.T, owner, key string) stViewTS {
	t.Helper()
	v, err := e.viewErrTS(owner, key)
	if err != nil {
		t.Fatalf("reads beside a held stage: %v", err)
	}
	return v
}

// stringsTS is vals as strings.
func stringsTS(vals [][]byte) []string {
	out := make([]string, len(vals))
	for i, v := range vals {
		out[i] = string(v)
	}
	return out
}

// checkViewTS fails unless v is the view of an owner holding exactly the one
// Topic key with the values want (none: the owner holds no Topic).
func checkViewTS(t *testing.T, what string, v stViewTS, key string, want []string) {
	t.Helper()
	if len(want) == 0 {
		if v.found || len(v.values) != 0 || len(v.rows) != 0 || v.usage.TopicsUsed != 0 || v.usage.ValuesUsed != 0 || v.usage.BytesUsed != 0 || v.owner != nil {
			t.Errorf("%s: view = %+v, want nothing of the Topic in get, list, usage or owners", what, v)
		}
		return
	}
	if !v.found || !slices.Equal(v.values, want) {
		t.Errorf("%s: get = (found %v, %d values), want found with the %d values in order", what, v.found, len(v.values), len(want))
	}
	if len(v.rows) != 1 || v.rows[0].Values != int64(len(want)) {
		t.Errorf("%s: list rows = %+v, want one Topic of %d values", what, v.rows, len(want))
	}
	if v.usage.TopicsUsed != 1 || v.usage.ValuesUsed != int64(len(want)) {
		t.Errorf("%s: list usage = %+v, want one Topic of %d values", what, v.usage, len(want))
	}
	if v.owner == nil || v.owner.Topics != 1 || v.owner.ValuesUsed != int64(len(want)) {
		t.Errorf("%s: owners row = %+v, want one Topic of %d values", what, v.owner, len(want))
	}
}

// stPausedExistingTS is stPausedOwnerTS for an owner whose Topic key already
// holds seed (stored through core): the held add stages more values to it.
func stPausedExistingTS(t *testing.T, e *addEnvTO, owner string, seed [][]byte) (key string, vals [][]byte, call *stCallTS, release func()) {
	t.Helper()
	key = testkit.TopicStoreKeys[0].Written
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, []testkit.TopicCoreSeed{{Key: key, Values: seed}})
	pause := testkit.SetTopicPause(t)
	vals = testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
	call = e.startTS(context.Background(), owner, key, vals)
	e.waitHeldTS(t, owner, int64(len(seed)+len(vals)))
	return key, vals, call, func() { testkit.ReleaseTopicPause(t, pause) }
}

// stSeedTS is n small seed values from index from up.
func stSeedTS(from, n int) [][]byte {
	var out [][]byte
	for i := range n {
		out = append(out, testkit.TopicAddValueOfSize(from+i, testkit.TopicStoreValueMinSize))
	}
	return out
}

// TestTopicsStaging_ReadsDoNotSeeAHeldNewTopicAndSeeItWholeAfterPublish:
// while a staged add that creates its Topic is held with every value
// written, get finds nothing, list and the usage in it hold nothing, and
// owners does not list the owner (its first Topic), each read returning
// within its deadline. Reads polled across the publish see either nothing or
// all of the Topic, and after it every value is in call order.
func TestTopicsStaging_ReadsDoNotSeeAHeldNewTopicAndSeeItWholeAfterPublish(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner, key, vals, call, release := stPausedTS(t, e, context.Background())
	checkViewTS(t, "held", e.viewTS(t, owner, key), key, nil)
	if call.finished() {
		t.Fatalf("the call returned while held at its gate")
	}

	var mu sync.Mutex
	var seen []stViewTS
	var errs []error
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			v, err := e.viewErrTS(owner, key)
			mu.Lock()
			seen, errs = append(seen, v), append(errs, err)
			mu.Unlock()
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

	if call.err != nil || !call.res.Created {
		t.Fatalf("staged add = (%+v, %v), want it created", call.res, call.err)
	}
	n := len(vals)
	for i, v := range seen {
		if errs[i] != nil {
			t.Fatalf("a read beside the publish failed: %v", errs[i])
		}
		if c := len(v.values); c != 0 && c != n {
			t.Fatalf("get saw %d of %d values, want none or all", c, n)
		}
		if len(v.rows) > 1 || (len(v.rows) == 1 && v.rows[0].Values != int64(n)) {
			t.Fatalf("list saw %+v, want no Topic or one of %d values", v.rows, n)
		}
		if v.owner != nil && (v.owner.Topics != 1 || v.owner.ValuesUsed != int64(n)) {
			t.Fatalf("owners saw %+v, want no row or one Topic of %d values", v.owner, n)
		}
	}
	checkViewTS(t, "after the publish", e.viewTS(t, owner, key), key, stringsTS(vals))
}

// TestTopicsStaging_ReadsOfAnExistingTopicSeeOnlyPublishedValuesWhileHeld:
// a staged add to a Topic that already holds values leaves get at the
// published values and list's count, usage and owners' row unchanged while
// held; after the publish get has the old values then the new in call order
// and the counts cover them all.
func TestTopicsStaging_ReadsOfAnExistingTopicSeeOnlyPublishedValuesWhileHeld(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner := distinctPosterTE(t)
	seed := stSeedTS(0, 2)
	key, vals, call, release := stPausedExistingTS(t, e, owner, seed)
	checkViewTS(t, "held", e.viewTS(t, owner, key), key, stringsTS(seed))
	release()
	call.wait(t, "publish")
	if call.err != nil || call.res.Created {
		t.Fatalf("staged add = (%+v, %v), want it into the existing Topic", call.res, call.err)
	}
	checkViewTS(t, "after the publish", e.viewTS(t, owner, key), key, append(stringsTS(seed), stringsTS(vals)...))
}

// stWalkListTS reads list pages from first (k=1) to the last, calling
// between after each page that has more, and returns the Topics read in order.
func stWalkListTS(t *testing.T, e *addEnvTO, owner string, between func(page int)) []string {
	t.Helper()
	var keys []string
	pg := core.TopicPageParams{K: 1, KSupplied: true}
	for page := 1; page <= 2*len(testkit.TopicReadOrderKeys)+2; page++ {
		res, err := e.listPageTS(owner, pg)
		if err != nil {
			t.Fatalf("list page %d: %v", page, err)
		}
		for _, r := range res.Results {
			keys = append(keys, r.DisplayKey)
		}
		if !res.HasMore {
			return keys
		}
		if between != nil {
			between(page)
		}
		pg = core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}
	}
	t.Fatalf("the list chain does not end")
	return nil
}

// TestTopicsStaging_ListChainAcrossAPublish: a list chain begun while a
// staged add to a new Topic is held reads every Topic that existed exactly
// once, in read order, across the publish. The staged Topic reads once when
// its place in the order is after the cursor the publish found, and not at
// all when it is before: its page was read before it was published.
func TestTopicsStaging_ListChainAcrossAPublish(t *testing.T) {
	staged := testkit.TopicStoreKeys[0].Written
	for _, tc := range []struct {
		name string
		// publishAfter is the page after which the stage publishes.
		publishAfter int
		want         []string
	}{
		{"staged Topic after the cursor", 1, []string{
			testkit.TopicReadOrderKeys[0].Written, testkit.TopicReadOrderKeys[1].Written, staged,
			testkit.TopicReadOrderKeys[2].Written, testkit.TopicReadOrderKeys[3].Written}},
		{"staged Topic before the cursor", 3, []string{
			testkit.TopicReadOrderKeys[0].Written, testkit.TopicReadOrderKeys[1].Written,
			testkit.TopicReadOrderKeys[2].Written, testkit.TopicReadOrderKeys[3].Written}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			var seeds []testkit.TopicCoreSeed
			for i, k := range testkit.TopicReadOrderKeyWritten() {
				seeds = append(seeds, testkit.TopicCoreSeed{Key: k, Values: stSeedTS(i, 1)})
			}
			testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, seeds)
			pause := testkit.SetTopicPause(t)
			vals := testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
			call := e.startTS(context.Background(), owner, staged, vals)
			e.waitHeldTS(t, owner, int64(len(seeds)+len(vals)))

			got := stWalkListTS(t, e, owner, func(page int) {
				if page == tc.publishAfter {
					testkit.ReleaseTopicPause(t, pause)
					call.wait(t, "publish")
				}
			})
			if call.err != nil || !call.res.Created {
				t.Fatalf("staged add = (%+v, %v), want it created", call.res, call.err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("chain read %q, want %q", got, tc.want)
			}
			if rows := e.viewTS(t, owner, staged).rows; len(rows) != len(seeds)+1 {
				t.Errorf("a fresh list after the publish holds %d Topics, want %d", len(rows), len(seeds)+1)
			}
		})
	}
}

// TestTopicsStaging_GetChainAcrossAPublish: a get chain begun on a Topic
// while a staged add to it is held reads the values it held exactly once and
// in order, then the staged values in call order, as the publish put them
// after the cursor.
func TestTopicsStaging_GetChainAcrossAPublish(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner := distinctPosterTE(t)
	seed := stSeedTS(0, 2)
	key, vals, call, release := stPausedExistingTS(t, e, owner, seed)

	var got []string
	pg := stFullTS()
	pg.K = 1
	for page := 1; ; page++ {
		res, err := e.getPageTS(owner, key, pg)
		if err != nil {
			t.Fatalf("get page %d: %v", page, err)
		}
		for _, r := range res.Results {
			got = append(got, r.Value)
		}
		if !res.HasMore {
			break
		}
		if page == 1 {
			release()
			call.wait(t, "publish")
		}
		pg = core.TopicPageParams{Cursor: res.Cursor, CursorSupplied: true}
	}
	if call.err != nil || call.res.Created {
		t.Fatalf("staged add = (%+v, %v), want it into the existing Topic", call.res, call.err)
	}
	if want := append(stringsTS(seed), stringsTS(vals)...); !slices.Equal(got, want) {
		t.Errorf("chain read %d values, want the %d published in order, each once", len(got), len(want))
	}
}

// TestTopicsStaging_AbandonedStageIsAbsentFromReads: once the held stage's
// lease expires and the owner's next write (a value into another Topic)
// abandons it, get, list and owners show only that write, and still only that
// after the holder is released and fails.
func TestTopicsStaging_AbandonedStageIsAbsentFromReads(t *testing.T) {
	e, clock := stEnvTS(t, 0)
	owner, key, _, call, release := stPausedTS(t, e, context.Background())
	clock.Step(e.fx.h.Store.TopicLeasePeriod())

	otherKey := testkit.TopicStoreKeys[1].Written
	extra := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+3)
	ctx, cancel := readCtxTS()
	defer cancel()
	if res, err := core.TopicAdd(ctx, e.fx.h.Store, e.adminReqTO(owner, otherKey, extra...), core.WithTopicDeployment(e.d)); err != nil || !res.Created {
		t.Fatalf("the owner's next write = (%+v, %v), want it to abandon the stage and run", res, err)
	}
	if got := stagesTS(t, e, store.TopicStageAbandoned); got != 1 {
		t.Fatalf("abandoned stages = %d, want 1", got)
	}
	check := func(what string) {
		t.Helper()
		v := e.viewTS(t, owner, key)
		if v.found || len(v.values) != 0 {
			t.Errorf("%s: get of the stage's Topic = (found %v, %d values), want not found", what, v.found, len(v.values))
		}
		if len(v.rows) != 1 || v.rows[0].DisplayKey != otherKey || v.rows[0].Values != 1 || v.usage.TopicsUsed != 1 || v.usage.ValuesUsed != 1 {
			t.Errorf("%s: list = %+v with usage %+v, want only the written Topic of one value", what, v.rows, v.usage)
		}
		if v.owner == nil || v.owner.Topics != 1 || v.owner.ValuesUsed != 1 {
			t.Errorf("%s: owners row = %+v, want one Topic of one value", what, v.owner)
		}
	}
	check("abandoned, holder held")
	release()
	call.wait(t, "the holder")
	assertAddErrorTO(t, "the holder that lost its stage", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
	check("abandoned, holder failed")
}

// ---------------------------------------------------------------------------
// Status beside a staged add (Epic 12): the Topic block's owner figures and
// admin's totals never count a stage that is not published.
// ---------------------------------------------------------------------------

// stFiguresTS is the Topic block of status as the owner and admin read it.
type stFiguresTS struct {
	owner availability.TopicsOwnerStatus
	admin availability.TopicsAdminStatus
}

// stFiguresOfTS is the figures of the only owner with values, holding usage u
// with every value pending (no embedding model is recorded here): the usage
// counters the add keeps, every value not yet searchable, and admin's pending
// total over that owner alone.
func stFiguresOfTS(u store.TopicUsage) stFiguresTS {
	return stFiguresTS{
		owner: availability.TopicsOwnerStatus{TopicsUsed: u.TopicsUsed, ValuesUsed: u.ValuesUsed, BytesUsed: u.BytesUsed, NotYetSearchable: u.ValuesUsed},
		admin: availability.TopicsAdminStatus{Pending: u.ValuesUsed},
	}
}

// statusErrTS reads owner's own block as the accepted owner and admin's block
// through core's status, each under the read bound, and reports a block that
// is absent.
func (e *addEnvTO) statusErrTS(owner string) (f stFiguresTS, err error) {
	ctx, cancel := readCtxTS()
	defer cancel()
	own := core.Status(ctx, nil, e.d.StatusAudience(ctx, e.fx.h.Store, core.DeclareCaller(owner))).Topics
	adm := core.Status(ctx, nil, e.d.StatusAudience(ctx, e.fx.h.Store, core.DeclareCaller(e.fx.secrets.admin.Reveal()))).Topics
	if own == nil || own.Owner == nil || adm == nil || adm.Admin == nil {
		return f, fmt.Errorf("status blocks: owner %+v, admin %+v, want the owner's and admin's", own, adm)
	}
	return stFiguresTS{owner: *own.Owner, admin: *adm.Admin}, nil
}

// statusTS is statusErrTS failing the test on an error.
func (e *addEnvTO) statusTS(t *testing.T, owner string) stFiguresTS {
	t.Helper()
	f, err := e.statusErrTS(owner)
	if err != nil {
		t.Fatalf("status beside a held stage: %v", err)
	}
	return f
}

// TestTopicsStaging_StatusSeesNoPartOfAHeldStageAndAllOfItAtPublish: while a
// staged add that creates its Topic is held with every value written, the
// owner's figures and admin's totals are the empty state, from reads that did
// not wait (a status read that waited would omit its block). Reads of each
// block polled across the publish see either that or every value, never a part, and after
// it the figures equal the usage the add kept, every value pending.
func TestTopicsStaging_StatusSeesNoPartOfAHeldStageAndAllOfItAtPublish(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner, _, vals, call, release := stPausedOwnerTS(t, e, context.Background(), testkit.TopicUsageBotOne.Owner)
	if got := e.statusTS(t, owner); got != (stFiguresTS{}) {
		t.Fatalf("held: figures %+v, want none of the stage", got)
	}
	if call.finished() {
		t.Fatalf("the call returned while held at its gate")
	}

	var mu sync.Mutex
	var seen []stFiguresTS
	var errs []error
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			f, err := e.statusErrTS(owner)
			mu.Lock()
			seen, errs = append(seen, f), append(errs, err)
			mu.Unlock()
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

	if call.err != nil || !call.res.Created {
		t.Fatalf("staged add = (%+v, %v), want it created", call.res, call.err)
	}
	after := stFiguresOfTS(e.usageTO(t, owner))
	if after.owner.ValuesUsed != int64(len(vals)) || after.owner.TopicsUsed != 1 {
		t.Fatalf("premise: usage after the publish %+v, want one Topic of %d values", after.owner, len(vals))
	}
	for i, f := range seen {
		if errs[i] != nil {
			t.Fatalf("a status read beside the publish failed: %v", errs[i])
		}
		// The owner's block and admin's are two reads, so each is checked
		// alone against the empty state and the whole.
		if f.owner != (availability.TopicsOwnerStatus{}) && f.owner != after.owner {
			t.Fatalf("an owner block read %+v, want the empty state or every value (%+v)", f.owner, after.owner)
		}
		if f.admin != (availability.TopicsAdminStatus{}) && f.admin != after.admin {
			t.Fatalf("an admin block read %+v, want the empty state or every value (%+v)", f.admin, after.admin)
		}
	}
	if got := e.statusTS(t, owner); got != after {
		t.Errorf("after the publish: figures %+v, want %+v", got, after)
	}
}

// TestTopicsStaging_StatusOfAnExistingTopicCountsOnlyPublishedValuesWhileHeld:
// a staged add to a Topic that already holds values leaves the owner's
// figures and admin's totals at the published values while held; after the
// publish they cover every value.
func TestTopicsStaging_StatusOfAnExistingTopicCountsOnlyPublishedValuesWhileHeld(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner := testkit.TopicUsageBotOne.Owner
	seed := stSeedTS(0, 2)
	_, vals, call, release := stPausedExistingTS(t, e, owner, seed)
	held := stFiguresOfTS(e.usageTO(t, owner))
	if held.owner.ValuesUsed != int64(len(seed)) || held.owner.TopicsUsed != 1 {
		t.Fatalf("premise: usage while held %+v, want one Topic of the %d seeded values", held.owner, len(seed))
	}
	if got := e.statusTS(t, owner); got != held {
		t.Errorf("held: figures %+v, want the published values' %+v", got, held)
	}
	release()
	call.wait(t, "publish")
	if call.err != nil || call.res.Created {
		t.Fatalf("staged add = (%+v, %v), want it into the existing Topic", call.res, call.err)
	}
	after := stFiguresOfTS(e.usageTO(t, owner))
	if after.owner.ValuesUsed != int64(len(seed)+len(vals)) {
		t.Fatalf("premise: usage after the publish %+v, want %d values", after.owner, len(seed)+len(vals))
	}
	if got := e.statusTS(t, owner); got != after {
		t.Errorf("after the publish: figures %+v, want %+v", got, after)
	}
}

// TestTopicsStaging_AbandonedStageIsAbsentFromStatus: once the held stage's
// lease expires and the owner's next write (a value into another Topic)
// abandons it, the owner's figures and admin's totals cover only that write,
// and still only that after the holder is released and fails.
func TestTopicsStaging_AbandonedStageIsAbsentFromStatus(t *testing.T) {
	e, clock := stEnvTS(t, 0)
	owner, _, _, call, release := stPausedOwnerTS(t, e, context.Background(), testkit.TopicUsageBotOne.Owner)
	clock.Step(e.fx.h.Store.TopicLeasePeriod())

	otherKey := testkit.TopicStoreKeys[1].Written
	extra := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+3)
	ctx, cancel := readCtxTS()
	defer cancel()
	if res, err := core.TopicAdd(ctx, e.fx.h.Store, e.adminReqTO(owner, otherKey, extra...), core.WithTopicDeployment(e.d)); err != nil || !res.Created {
		t.Fatalf("the owner's next write = (%+v, %v), want it to abandon the stage and run", res, err)
	}
	want := stFiguresOfTS(e.usageTO(t, owner))
	if want.owner.TopicsUsed != 1 || want.owner.ValuesUsed != int64(len(extra)) {
		t.Fatalf("premise: usage %+v, want only the written Topic of %d value(s)", want.owner, len(extra))
	}
	if got := e.statusTS(t, owner); got != want {
		t.Errorf("abandoned, holder held: figures %+v, want only the written Topic's %+v", got, want)
	}
	release()
	call.wait(t, "the holder")
	assertAddErrorTO(t, "the holder that lost its stage", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
	if got := e.statusTS(t, owner); got != want {
		t.Errorf("abandoned, holder failed: figures %+v, want only the written Topic's %+v", got, want)
	}
}

// ---------------------------------------------------------------------------
// Remove and delete beside a staged add (Epic 8): the owner's lease makes
// them wait, as every write of the owner does; an expired lease is abandoned
// in their own transaction; another owner never waits.
// ---------------------------------------------------------------------------

// stRmCallTS is a remove or a delete running on its own goroutine.
type stRmCallTS struct {
	done chan struct{}
	res  any
	err  error
}

func (c *stRmCallTS) finished() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *stRmCallTS) wait(t *testing.T, what string) {
	t.Helper()
	testkit.WaitTopicCondition(t, what+" to return", func() (bool, string) { return c.finished(), "not returned" })
}

// startRmTS runs op ("remove" of item, or "delete") by admin for owner's key
// on the open-store form, on its own goroutine under ctx.
func (e *addEnvTO) startRmTS(ctx context.Context, op, owner, key string, item []byte) *stRmCallTS {
	c := &stRmCallTS{done: make(chan struct{})}
	go func() {
		defer close(c.done)
		if op == "remove" {
			c.res, c.err = core.TopicRemove(ctx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, item), core.WithTopicDeployment(e.d))
		} else {
			c.res, c.err = core.TopicDelete(ctx, e.fx.h.Store, e.rmDeleteReqTO(owner, key), core.WithTopicDeployment(e.d))
		}
	}()
	return c
}

// stWantRmTS checks a remove's or delete's result: a remove of item that
// found the Topic and removed it (and did not delete the Topic), or a delete
// that found it with values live values.
func stWantRmTS(t *testing.T, what, op string, res any, err error, values int64) {
	t.Helper()
	switch r := res.(type) {
	case core.TopicRemoveResult:
		if op != "remove" || err != nil || !r.Found || r.Deleted || !slices.Equal(r.Outcomes, []string{core.TopicOutcomeRemoved}) {
			t.Errorf("%s: (%+v, %v), want the value removed from a found Topic that stays", what, r, err)
		}
	case core.TopicDeleteResult:
		if op != "delete" || err != nil || r != (core.TopicDeleteResult{Found: true, ValuesRemoved: values}) {
			t.Errorf("%s: (%+v, %v), want found with %d values removed", what, r, err, values)
		}
	default:
		t.Errorf("%s: result %T, error %v", what, res, err)
	}
}

// TestTopicsStaging_RemoveAndDeleteWaitOnTheOwnersHeldLease: while a staged
// add of an existing Topic is held with every value written, the same owner's
// remove and delete of that Topic do not return (they poll: the store's
// transaction record shows their attempts rolled back on the held lease); once
// the stage publishes they run against the published state (delete counts the
// stage's values). Another owner's remove and delete, under the same key, are
// not delayed.
func TestTopicsStaging_RemoveAndDeleteWaitOnTheOwnersHeldLease(t *testing.T) {
	for _, op := range []string{"remove", "delete"} {
		t.Run(op, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			ctx := context.Background()
			owner, other := testkit.TopicUsageBotOne.Owner, distinctPosterTE(t)
			seed := stSeedTS(0, 3)
			otherSeed := stSeedTS(10, 2)
			key := testkit.TopicStoreKeys[0].Written
			testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), other, []testkit.TopicCoreSeed{{Key: key, Values: otherSeed}})
			_, vals, call, release := stPausedExistingTS(t, e, owner, seed)

			freeCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
			free := e.startRmTS(freeCtx, op, other, key, otherSeed[0])
			free.wait(t, "another owner's call while held")
			cancel()
			stWantRmTS(t, "another owner's call while held", op, free.res, free.err, int64(len(otherSeed)))

			waiter := e.startRmTS(ctx, op, owner, key, seed[0])
			testkit.WaitTopicCondition(t, "the owner's call polling the held lease", func() (bool, string) {
				n := 0
				for _, r := range e.rec.Records() {
					if r.Kind == store.TopicTxVisibleCommit && !r.Committed {
						n++
					}
				}
				return n >= 1, fmt.Sprintf("%d rolled-back attempts recorded", n)
			})
			if waiter.finished() {
				t.Fatalf("the owner's %s returned while its stage was held: (%+v, %v)", op, waiter.res, waiter.err)
			}
			if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(seed)) {
				t.Errorf("values while held = %d, want %d: nothing of the stage and nothing removed", got, len(seed))
			}

			release()
			call.wait(t, "the staged add")
			waiter.wait(t, "the waiting "+op)
			if call.err != nil {
				t.Fatalf("staged add: %v", call.err)
			}
			total := int64(len(seed) + len(vals))
			stWantRmTS(t, "the waiting "+op, op, waiter.res, waiter.err, total)
			want := store.TopicUsage{}
			if op == "remove" {
				want = e.usageTO(t, owner)
				if want.ValuesUsed != total-1 || want.TopicsUsed != 1 {
					t.Errorf("usage after the waiting remove = %+v, want one Topic of %d values", want, total-1)
				}
			} else if got := e.usageTO(t, owner); got != want {
				t.Errorf("usage after the waiting delete = %+v, want none", got)
			}
		})
	}
}

func TestTopicsStaging_MergeWaitsForOwnersPublishedState(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner, other := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			seed := stSeedTS(0, 3)
			keys := testkit.TopicStoreKeys
			for _, who := range []string{owner, other} {
				testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), who, []testkit.TopicCoreSeed{{Key: keys[1].Written, Values: [][]byte{[]byte(testkit.TopicAddValueThird)}}})
			}
			testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), other, []testkit.TopicCoreSeed{{Key: keys[0].Written, Values: seed}})
			_, vals, holder, release := stPausedExistingTS(t, e, owner, seed)
			defer release()
			free := testkit.CoreTopicMergeRequest(core.DeclareCaller(other), keys[1].Written, keys[0].Written)
			if res, err := mergeCallTO(t, e, form, free); err != nil || res.Outcome != core.TopicOutcomeMerged {
				t.Fatalf("other owner blocked/refused: %+v %v", res, err)
			}
			base := len(e.rec.Records())
			done := make(chan struct{})
			var res core.TopicMergeResult
			var err error
			req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), keys[1].Written, keys[0].Written)
			go func() {
				opts := []core.TopicOption{core.WithTopicDeployment(e.d)}
				if form == 0 {
					res, err = core.TopicMerge(ctx, e.fx.h.Store, req, opts...)
				} else {
					res, err = core.TopicMergeStateDir(ctx, e.fx.h.StateDir, req, opts...)
				}
				close(done)
			}()
			testkit.WaitTopicCondition(t, "merge polls owner's held lease", func() (bool, string) {
				recs := e.rec.Records()[base:]
				if form == 1 {
					recs, _ = testkit.ReadTopicTxLog(e.txLog)
				}
				for _, r := range recs {
					if r.Kind == store.TopicTxVisibleCommit && !r.Committed {
						return true, "rolled back"
					}
				}
				return false, "no rolled-back writer yet"
			})
			select {
			case <-done:
				t.Fatalf("merge returned while stage held: %+v %v", res, err)
			default:
			}
			release()
			holder.wait(t, "staged add publish")
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("merge did not resume after publish")
			}
			if err != nil || res.ValuesMoved != int64(len(seed)+len(vals)) {
				t.Fatalf("merge did not see published state: %+v %v", res, err)
			}
		})
	}
}

func TestTopicsStaging_MergeAbandonsExpiredLeaseInOwnCommit(t *testing.T) {
	e, clock := stEnvTS(t, 0)
	owner := testkit.TopicUsageBotOne.Owner
	key := testkit.TopicStoreKeys[1].Written
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, []testkit.TopicCoreSeed{{Key: key, Values: [][]byte{[]byte(testkit.TopicAddValueThird)}}})
	_, _, holder, release := stPausedExistingTS(t, e, owner, stSeedTS(0, 3))
	defer release()
	clock.Step(e.fx.h.Store.TopicLeasePeriod())
	base := len(e.rec.Records())
	res, err := mergeCallTO(t, e, 0, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), key, testkit.TopicStoreKeys[0].Written))
	if err != nil || res.ValuesMoved != 3 {
		t.Fatalf("expired lease merge %+v %v", res, err)
	}
	if stagesTS(t, e, store.TopicStageAbandoned) != 1 {
		t.Fatal("expired stage not abandoned")
	}
	for _, tx := range e.rec.Records()[base:] {
		if tx.Committed && tx.Kind != store.TopicTxVisibleCommit {
			t.Fatal("abandonment used a separate transaction")
		}
	}
	release()
	holder.wait(t, "holder whose lease expired")
	if !errorsIsTopicTIS(holder.err, core.ErrTopicDatabaseUnavailable) {
		t.Fatalf("expired holder: %v", holder.err)
	}
}

// TestTopicsStaging_RemoveAndDeleteAbandonAnExpiredLeaseInTheirOwnTransaction:
// once the held stage's lease has expired, the owner's remove or delete runs
// without waiting, abandons the stage, and sees only the values published
// before it; the holder, released afterwards, fails with exactly the tier-2
// error, and nothing it staged is ever visible.
func TestTopicsStaging_RemoveAndDeleteAbandonAnExpiredLeaseInTheirOwnTransaction(t *testing.T) {
	for _, op := range []string{"remove", "delete"} {
		t.Run(op, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			seed := stSeedTS(0, 3)
			key, _, call, release := stPausedExistingTS(t, e, owner, seed)
			clock.Step(e.fx.h.Store.TopicLeasePeriod())

			callCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			c := e.startRmTS(callCtx, op, owner, key, seed[0])
			c.wait(t, "the call over an expired lease")
			stWantRmTS(t, "the call over an expired lease", op, c.res, c.err, int64(len(seed)))
			if got := stagesTS(t, e, store.TopicStageAbandoned); got != 1 {
				t.Errorf("abandoned stages = %d, want 1", got)
			}

			release()
			call.wait(t, "the holder")
			assertAddErrorTO(t, "the holder that lost its stage", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
			if op == "remove" {
				if got, want := e.usageTO(t, owner), rmUsageWantTO(key, seed[1], seed[2]); got != want {
					t.Errorf("usage after the holder failed = %+v, want %+v", got, want)
				}
			} else if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
				t.Errorf("usage after the holder failed = %+v, want none", got)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// The staged remove (Epic 8): the same flow as the staged add, with marks in
// place of rows. A remove stages above store.TopicInlineRemoveValues distinct
// values, or when its by-bytes reads would pass the read bound.
// ---------------------------------------------------------------------------

// startRmItemsTS runs a remove of items by admin for owner's key on the
// open-store form, on its own goroutine under ctx.
func (e *addEnvTO) startRmItemsTS(ctx context.Context, owner, key string, items [][]byte) *stRmCallTS {
	c := &stRmCallTS{done: make(chan struct{})}
	req := e.rmRemoveReqTO(owner, key, items...)
	go func() {
		defer close(c.done)
		c.res, c.err = core.TopicRemove(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	}()
	return c
}

// rmOutcomesTS is the outcomes a remove of items must get when held are the
// values the Topic holds live: removed at a held value's first position,
// not_present at every other.
func rmOutcomesTS(items, held [][]byte) []string {
	seen := map[string]bool{}
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = core.TopicOutcomeNotPresent
		if !seen[string(it)] && slices.ContainsFunc(held, func(h []byte) bool { return string(h) == string(it) }) {
			out[i] = core.TopicOutcomeRemoved
		}
		seen[string(it)] = true
	}
	return out
}

// assertRmErrorTS checks a refused or failed remove: exactly want, with the
// zero result.
func assertRmErrorTS(t *testing.T, what string, res core.TopicRemoveResult, err error, want *core.TopicError) {
	t.Helper()
	if err == nil || !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %v, want exactly %q", what, err, want.Error())
	}
	if res.Found || res.Deleted || res.Outcomes != nil {
		t.Errorf("%s: result %+v, want the zero result", what, res)
	}
}

// txSinceTS is the Topic transactions the call under test recorded since base
// (see txBaseTS): the fixture handle's for the open-store form, the log
// file's, which holds only the state-directory form's handles, for the other.
// It fails on a transaction over the row budget or a spacing violation.
func (e *addEnvTO) txSinceTS(t *testing.T, form, base int) []store.TopicTxStats {
	t.Helper()
	recs := e.rec.Records()
	if form == 1 {
		var err error
		if recs, err = testkit.ReadTopicTxLog(e.txLog); err != nil {
			t.Fatalf("the state-directory form's transaction log: %v", err)
		}
	}
	recs = recs[base:]
	for _, r := range recs {
		if r.BudgetRows() > store.TopicRowBudget {
			t.Errorf("a %s transaction budgeted %d rows, want at most %d", r.Kind, r.BudgetRows(), store.TopicRowBudget)
		}
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("batch spacing: %v", err)
	}
	return recs
}

// txBaseTS is how many records txSinceTS must skip for form: the seed's.
func (e *addEnvTO) txBaseTS(form int) int {
	if form == 1 {
		return 0
	}
	return len(e.rec.Records())
}

// committedOfTS is how many of recs are committed transactions of kind.
func committedOfTS(recs []store.TopicTxStats, kind store.TopicTxKind) int {
	n := 0
	for _, r := range recs {
		if r.Kind == kind && r.Committed {
			n++
		}
	}
	return n
}

// rolledBackTS is how many visible commits the fixture handle has rolled back
// (a write that found the owner's lease held and polls).
func (e *addEnvTO) rolledBackTS() int {
	n := 0
	for _, r := range e.rec.Records() {
		if r.Kind == store.TopicTxVisibleCommit && !r.Committed {
			n++
		}
	}
	return n
}

// stRmRouteTS is one way a remove of distinct values reaches the store.
type stRmRouteTS struct {
	name     string
	distinct int
	// every removes every live value, so the Topic is deleted; else two stay.
	every bool
	// split seeds the Topic's two values removed with buckets that pass the
	// read bound together, so the single-transaction remove must stage
	// although its distinct values are within the inline limit.
	split bool
	// staged is whether the call is staged.
	staged bool
}

var stRmRoutesTS = []stRmRouteTS{
	{"under the threshold", testkit.TopicStoreRemoveUnderLimit, false, false, false},
	{"at the threshold", testkit.TopicStoreRemoveAtLimit, false, false, false},
	{"over the threshold", testkit.TopicStoreRemoveOverLimit, false, false, true},
	{"every value, at the threshold", testkit.TopicStoreRemoveAtLimit, true, false, false},
	{"every value, over the threshold", testkit.TopicStoreRemoveOverLimit, true, false, true},
	{"read-bound fallback", 3, false, true, true},
}

// TestTopicsStagedRemove_ThresholdIsInvisible: whichever way a remove reaches
// the store (999 or 1,000 distinct values in one transaction; 1,001, staged;
// a few whose reads pass the read bound, falling back to staging; every value,
// deleting the Topic, on each side) it gets the same outcomes from the one
// oracle (removed at a held value's first position, not_present at its repeats
// and at the value the Topic lacks), the same result, the same usage and the
// same reads, repeated, a second time, the same not_present everywhere. A
// staged call records one staging batch and one publish, and a call
// that does not stage records neither, every transaction within the row
// budget and the spacing. Both forms.
func TestTopicsStagedRemove_ThresholdIsInvisible(t *testing.T) {
	key := testkit.TopicStoreKeys[0]
	missing := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+2)[0]
	for form, f := range rmFormsTO {
		for _, r := range stRmRoutesTS {
			t.Run(f.name+"/"+r.name, func(t *testing.T) {
				e, _ := stEnvTS(t, 0)
				owner := distinctPosterTE(t)
				var matched, held [][]byte // held is what the Topic holds, matched what the call removes
				if r.split {
					matched = testkit.TopicStoreValues(r.distinct-1, testkit.TopicStoreValueMinSize)
					testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, key, matched)
				} else {
					held = testkit.TopicStoreBulkValues(r.distinct + 1)
					if r.every {
						held = held[:r.distinct-1]
					}
					matched = held[:r.distinct-1]
					stSeedStoreTS(t, e, owner, held)
				}
				before := e.viewTS(t, owner, key.Written)
				usage := e.usageTO(t, owner)
				items := slices.Concat([][]byte{matched[0], missing, matched[0]}, matched[1:])
				publishedBefore, base := stagesTS(t, e, store.TopicStagePublished), e.txBaseTS(form)

				res, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key.Written, items...))
				if err != nil {
					t.Fatalf("remove: %v", err)
				}
				deleted := r.every
				if res.Found != true || res.Deleted != deleted || !slices.Equal(res.Outcomes, rmOutcomesTS(items, matched)) {
					t.Errorf("result %+v, want found, deleted %v and outcomes %v", res, deleted, rmOutcomesTS(items, matched))
				}
				var matchedBytes int64
				for _, v := range matched {
					matchedBytes += int64(len(v))
				}
				want := store.TopicUsage{TopicsUsed: usage.TopicsUsed, ValuesUsed: usage.ValuesUsed - int64(len(matched)), BytesUsed: usage.BytesUsed - matchedBytes}
				if deleted {
					want = store.TopicUsage{}
				}
				if got := e.usageTO(t, owner); got != want {
					t.Errorf("usage %+v, want %+v", got, want)
				}
				after := e.viewTS(t, owner, key.Written)
				remaining := slices.DeleteFunc(slices.Clone(before.values), func(v string) bool {
					return slices.ContainsFunc(matched, func(m []byte) bool { return string(m) == v })
				})
				if deleted {
					checkViewTS(t, "after the remove", after, key.Written, nil)
				} else {
					slices.Sort(after.values)
					slices.Sort(remaining)
					if !after.found || !slices.Equal(after.values, remaining) || len(after.rows) != 1 || after.rows[0].Values != int64(len(remaining)) {
						t.Errorf("reads after the remove: found %v, %d values, rows %+v, want the %d values the call left", after.found, len(after.values), after.rows, len(remaining))
					}
				}
				wantStages := publishedBefore
				if r.staged {
					wantStages++
				}
				if got := stagesTS(t, e, store.TopicStagePublished); got != wantStages {
					t.Errorf("published stages = %d, want %d (staged: %v)", got, wantStages, r.staged)
				}
				recs := e.txSinceTS(t, form, base)
				wantBatches, wantPublishes := 0, 0
				if r.staged {
					wantBatches, wantPublishes = 1, 1
				}
				if got, pub := committedOfTS(recs, store.TopicTxStaging), committedOfTS(recs, store.TopicTxPublish); got != wantBatches || pub != wantPublishes {
					t.Errorf("staging batches %d, publishes %d, want %d and %d", got, pub, wantBatches, wantPublishes)
				}
				if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
					t.Errorf("a stage or a lease remains after the remove returned")
				}
				again, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key.Written, items...))
				if err != nil || again.Deleted || again.Found == deleted || slices.Contains(again.Outcomes, core.TopicOutcomeRemoved) {
					t.Errorf("the same remove again = (%+v, %v), want nothing removed and found %v", again, err, !deleted)
				}
			})
		}
	}
}

// TestTopicsStagedRemove_RefusalsComeFirstWithNothingStaged: a remove of more
// distinct values than the threshold is refused at tier 5 (the key) before
// tier 7 (the per-call limit, counted on every item), with the same error as
// a small call would get, and leaves usage unchanged, no stage staging and no
// lease held. Both forms.
func TestTopicsStagedRemove_RefusalsComeFirstWithNothingStaged(t *testing.T) {
	key := testkit.TopicStoreKeys[0].Written
	const bigSize = 1100
	big := testkit.TopicStoreValues(testkit.TopicStoreRemoveOverLimit+1, bigSize)
	bigTotal := int64(len(big) * bigSize)
	if bigTotal <= core.TopicPerCallLimit {
		t.Fatalf("premise: %d bytes is not over the per-call limit %d", bigTotal, core.TopicPerCallLimit)
	}
	for _, f := range rmFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, big[:3]...)
			usage, published := e.usageTO(t, owner), stagesTS(t, e, store.TopicStagePublished)
			unkeyed := e.rmRemoveReqTO(owner, key, big...)
			unkeyed.KeySupplied = false
			res, err := f.remove(context.Background(), e.fx, e.d, unkeyed)
			assertRmErrorTS(t, "no key, over the limit and the threshold", res, err, core.ErrTopicKeyRequired)
			res, err = f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key, big...))
			assertRmErrorTS(t, "over the per-call limit and the threshold", res, err, core.TopicValuesOverCallLimitError(bigTotal))
			if got := e.usageTO(t, owner); got != usage {
				t.Errorf("usage %+v after the refusals, want %+v", got, usage)
			}
			if got := stagesTS(t, e, store.TopicStagePublished); got != published {
				t.Errorf("published stages = %d, want %d", got, published)
			}
			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
				t.Errorf("a refused remove left a stage staging or a lease held")
			}
		})
	}
}

// stSeedStoreTS seeds owner's Topic of the first fixture key with vals straight
// into the store, leaving no stage of its own behind (a seed through core's
// staged add would leave a published one).
func stSeedStoreTS(t *testing.T, e *addEnvTO, owner string, vals [][]byte) {
	t.Helper()
	seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}}
	for _, v := range vals {
		seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: v})
	}
	if _, err := e.fx.h.Store.TestOnlySeedTopicValues(context.Background(), seed); err != nil {
		t.Fatalf("seed the Topic: %v", err)
	}
}

// stHeldRmTS seeds owner's Topic of key with removing and two more values, then starts a remove of removing (more than the threshold, so
// staged) held at the pause gate with every batch committed. It returns the
// Topic's values, the call and the release; the recorded transactions from
// base are the call's.
func stHeldRmTS(t *testing.T, e *addEnvTO, ctx context.Context, owner, key string) (seed, removing [][]byte, base int, call *stRmCallTS, release func()) {
	t.Helper()
	seed = testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveOverLimit + 2)
	removing = seed[:testkit.TopicStoreRemoveOverLimit]
	stSeedStoreTS(t, e, owner, seed)
	base = len(e.rec.Records())
	pause := testkit.SetTopicPause(t)
	call = e.startRmItemsTS(ctx, owner, key, removing)
	testkit.WaitTopicCondition(t, "the staged remove held at its gate", func() (bool, string) {
		n, staged := committedOfTS(e.rec.Records()[base:], store.TopicTxStaging), testkit.TopicStagedWrite(t, e.fx.h.StateDir)
		return n == 2 && staged, fmt.Sprintf("%d staging batches committed, staging %v", n, staged)
	})
	return seed, removing, base, call, func() { testkit.ReleaseTopicPause(t, pause) }
}

// TestTopicsStagedRemove_HeldStageIsInvisibleUntilPublishAllAtOnce: while a
// staged remove of 1,001 values is held before its publish with every mark
// written (two batches, of 1,000 and 1, within the row budget and spacing),
// get, list and owners show the Topic whole (its values, count and usage), the
// reads never waiting; reads polled across the publish see either all of
// it or none of the removed values, never a part, with the count and usage of
// one view agreeing, and after it get has only the values the call left.
func TestTopicsStagedRemove_HeldStageIsInvisibleUntilPublishAllAtOnce(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, key := distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
	seed, removing, base, call, release := stHeldRmTS(t, e, ctx, owner, key)
	checkViewTS(t, "held", e.viewTS(t, owner, key), key, stringsTS(seed))
	if call.finished() {
		t.Fatalf("the call returned while held at its gate")
	}
	if !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("the holder's lease is not held")
	}

	oldValues, newValues := int64(len(seed)), int64(len(seed)-len(removing))
	var mu sync.Mutex
	var bad []string
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			list, err := e.listPageTS(owner, stFullTS())
			u := list.Usage
			mu.Lock()
			switch {
			case err != nil:
				bad = append(bad, fmt.Sprintf("list: %v", err))
			case len(list.Results) != 1 || list.Results[0].Values != u.ValuesUsed || (u.ValuesUsed != oldValues && u.ValuesUsed != newValues):
				bad = append(bad, fmt.Sprintf("rows %+v with usage %+v, want one Topic of %d or %d values agreeing with its usage", list.Results, u, oldValues, newValues))
			}
			mu.Unlock()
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

	stWantRmManyTS(t, call, removing)
	if len(bad) > 0 {
		t.Fatalf("a read beside the publish saw %d bad views, the first: %s", len(bad), bad[0])
	}
	checkViewTS(t, "after the publish", e.viewTS(t, owner, key), key, stringsTS(seed[len(removing):]))
	recs := e.txSinceTS(t, 0, base)
	var marks []int64
	for _, r := range recs {
		if r.Kind == store.TopicTxStaging && r.Committed {
			marks = append(marks, r.BudgetRows())
		}
	}
	if !slices.Equal(marks, []int64{store.TopicRowBudget, 1}) || committedOfTS(recs, store.TopicTxPublish) != 1 {
		t.Errorf("staging batches' budgeted rows %v, publishes %d, want [%d 1] and 1", marks, committedOfTS(recs, store.TopicTxPublish), store.TopicRowBudget)
	}
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("a stage or lease remains after the publish")
	}
}

// stWantRmManyTS checks a finished staged remove of removing, which left the
// Topic its two other values.
func stWantRmManyTS(t *testing.T, call *stRmCallTS, removing [][]byte) {
	t.Helper()
	res, _ := call.res.(core.TopicRemoveResult)
	if call.err != nil || !res.Found || res.Deleted || !slices.Equal(res.Outcomes, rmOutcomesTS(removing, removing)) {
		t.Fatalf("staged remove = (%+v, %v), want every value removed from a Topic that stays", call.res, call.err)
	}
}

// TestTopicsStagedRemove_OwnersOtherWriteWaitsOthersNever: while a staged
// remove is held, another write by the same owner does not return (it polls:
// the transaction record shows its attempt rolled back on the held lease), and
// once the stage publishes it runs against the published state, a removed
// value being new to it and a kept one already present; another owner's
// write, under the same key, is not delayed.
func TestTopicsStagedRemove_OwnersOtherWriteWaitsOthersNever(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, other, key := distinctPosterTE(t), distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
	otherSeed := stSeedTS(10, 2)
	testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), other, []testkit.TopicCoreSeed{{Key: key, Values: otherSeed}})
	seed, removing, _, call, release := stHeldRmTS(t, e, ctx, owner, key)

	freeCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	free := e.startRmTS(freeCtx, "remove", other, key, otherSeed[0])
	free.wait(t, "another owner's remove while held")
	cancel()
	stWantRmTS(t, "another owner's remove while held", "remove", free.res, free.err, int64(len(otherSeed)))

	rolledBack := e.rolledBackTS()
	waiter := e.startTS(ctx, owner, key, [][]byte{removing[0], seed[len(removing)]})
	testkit.WaitTopicCondition(t, "the owner's add polling the held lease", func() (bool, string) {
		n := e.rolledBackTS()
		return n > rolledBack, fmt.Sprintf("%d rolled-back attempts recorded, was %d", n, rolledBack)
	})
	if waiter.finished() {
		t.Fatalf("the owner's add returned while its remove was held: (%+v, %v)", waiter.res, waiter.err)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(seed)) {
		t.Errorf("values while held = %d, want %d: nothing removed", got, len(seed))
	}

	release()
	call.wait(t, "the staged remove")
	waiter.wait(t, "the waiting add")
	stWantRmManyTS(t, call, removing)
	if want := []string{core.TopicOutcomeAdded, core.TopicOutcomeAlreadyPresent}; waiter.err != nil || waiter.res.Created || !slices.Equal(waiter.res.Outcomes, want) {
		t.Errorf("waiting add = (%+v, %v), want an existing Topic and %v: it ran against the published state", waiter.res, waiter.err, want)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != 3 {
		t.Errorf("values = %d, want the two kept and the one added again", got)
	}
}

// TestTopicsStagedRemove_HolderThatLosesItsStageFailsDatabaseUnavailable: a
// staged remove whose lease expired, was cleared, or was abandoned (by the
// owner's next write, or the stage itself) before its publish fails with
// exactly the tier-2 error and the zero result, nothing it marked takes
// effect (every value is still in every read and in the usage), and the owner's
// next remove runs, without waiting, against the whole Topic.
func TestTopicsStagedRemove_HolderThatLosesItsStageFailsDatabaseUnavailable(t *testing.T) {
	for _, loss := range stLossesTS {
		t.Run(loss.name, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			ctx := context.Background()
			owner, key := distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
			seed, removing, _, call, release := stHeldRmTS(t, e, ctx, owner, key)
			loss.cause(t, e, clock, owner)

			wantValues := stringsTS(seed)
			if loss.nextWrite {
				extra := testkit.TopicStoreValues(1, testkit.TopicStoreBulkValueSize+3)[0]
				nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
				between, err := core.TopicAdd(nextCtx, e.fx.h.Store, e.adminReqTO(owner, key, extra), core.WithTopicDeployment(e.d))
				cancel()
				if err != nil || between.Created || !slices.Equal(between.Outcomes, []string{core.TopicOutcomeAdded}) {
					t.Fatalf("the owner's next write = (%+v, %v), want it to abandon the stage and add the value", between, err)
				}
				wantValues = append(wantValues, string(extra))
			}
			release()
			call.wait(t, "the holder")
			res, _ := call.res.(core.TopicRemoveResult)
			assertRmErrorTS(t, "the holder that lost its stage", res, call.err, core.ErrTopicDatabaseUnavailable)

			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
				t.Errorf("a stage is still staging")
			}
			checkViewTS(t, "after the loss", e.viewTS(t, owner, key), key, wantValues)
			next, err := core.TopicRemove(ctx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, removing[0]), core.WithTopicDeployment(e.d))
			rmWantRemoveTO(t, "the next remove", next, err, true, false, core.TopicOutcomeRemoved)
		})
	}
}

// TestTopicsStagedRemove_CancelledCallAbandonsItsStageAtOnce: a staged remove
// cancelled while held before its publish, or in its checks step, returns
// exactly the tier-2 error, leaves no stage staging and no lease held (the
// period is the default, so it was released, not expired), changes nothing any
// read shows, and the owner's next remove runs at once.
func TestTopicsStagedRemove_CancelledCallAbandonsItsStageAtOnce(t *testing.T) {
	for _, where := range []string{"at the pause gate", "in the checks step"} {
		t.Run(where, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			callCtx, cancelCall := context.WithCancel(context.Background())
			defer cancelCall()
			owner, key := distinctPosterTE(t), testkit.TopicStoreKeys[0].Written
			var seed, removing [][]byte
			var call *stRmCallTS
			if where == "at the pause gate" {
				seed, removing, _, call, _ = stHeldRmTS(t, e, callCtx, owner, key)
			} else {
				seed = testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveOverLimit + 2)
				removing = seed[:testkit.TopicStoreRemoveOverLimit]
				stSeedStoreTS(t, e, owner, seed)
				entered, _ := stCheckHookTS(t)
				call = e.startRmItemsTS(callCtx, owner, key, removing)
				waitEnteredTS(t, entered)
			}
			abandoned := stagesTS(t, e, store.TopicStageAbandoned)

			cancelCall()
			call.wait(t, "the cancelled call")
			res, _ := call.res.(core.TopicRemoveResult)
			assertRmErrorTS(t, "the cancelled call", res, call.err, core.ErrTopicDatabaseUnavailable)
			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
				t.Errorf("the cancelled call left a stage staging or its lease held")
			}
			if got := stagesTS(t, e, store.TopicStageAbandoned); got != abandoned+1 {
				t.Errorf("abandoned stages = %d, want %d", got, abandoned+1)
			}
			checkViewTS(t, "after the cancelled call", e.viewTS(t, owner, key), key, stringsTS(seed))
			nextCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			next, err := core.TopicRemove(nextCtx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, removing[0]), core.WithTopicDeployment(e.d))
			rmWantRemoveTO(t, "the next remove", next, err, true, false, core.TopicOutcomeRemoved)
		})
	}
}

// ---------------------------------------------------------------------------
// The staged alias add (Epic 4, Part 10): an alias add naming more distinct
// folded keys than store.TopicInlineAliasKeys, or whose reads pass the read
// bound, stages nothing: it holds the owner's lease, reads in snapshots and
// publishes the key rows, the key version and the key document in one
// transaction.
// ---------------------------------------------------------------------------

// stAliasCallTS is an alias add running on its own goroutine.
type stAliasCallTS struct {
	done chan struct{}
	res  core.TopicAliasAddResult
	err  error
}

// finished is whether the call has returned.
func (c *stAliasCallTS) finished() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// wait blocks until the call returns, up to the testkit's wait deadline.
func (c *stAliasCallTS) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(testkit.TopicPauseWaitDeadline):
		t.Fatalf("%s: the call did not return within %s", what, testkit.TopicPauseWaitDeadline)
	}
}

// startAliasTS runs an alias add of aliases by admin for owner's key on the
// open-store form, on its own goroutine under ctx.
func (e *addEnvTO) startAliasTS(ctx context.Context, owner, key string, aliases []string) *stAliasCallTS {
	c := &stAliasCallTS{done: make(chan struct{})}
	req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, aliases...)
	req.Owner, req.OwnerSupplied = owner, true
	go func() {
		defer close(c.done)
		c.res, c.err = core.TopicAliasAdd(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	}()
	return c
}

// stAliasWorldTS seeds owner with the Topic keyed key holding the alias
// fixture's value, and another Topic keyed testkit.TopicAliasWombat (the key of
// another Topic that the refusals use). With readBound the first Topic is the
// read-bound scenario's instead (testkit.SeedTopicAliasReadBound): the same
// live value under removed ones, so an alias add of any count must stage.
func (e *addEnvTO) stAliasWorldTS(t *testing.T, owner, key string, readBound bool) {
	t.Helper()
	if readBound {
		testkit.SeedTopicAliasReadBound(t, e.fx.h.Store, owner, key)
	} else {
		e.rmSeedTO(t, owner, key, []byte(testkit.TopicAliasValue))
	}
	e.rmSeedTO(t, owner, testkit.TopicAliasWombat, []byte(testkit.TopicAliasValue))
}

// stAliasHeldItemsTS is an alias list over the staging threshold that ends in
// the alias the reads look for (testkit.TopicAliasPlatypus), every key new to
// a Topic that holds none of them.
func stAliasHeldItemsTS() []string {
	return append(testkit.TopicAliasKeys(testkit.TopicAliasOverThreshold-1), testkit.TopicAliasPlatypus)
}

// stAliasHeldTS starts a staged alias add of stAliasHeldItemsTS to owner's key
// with the pause seam armed and waits until it holds its lease, its stage
// staging. release lets it publish. Nothing of the call is visible until then.
func stAliasHeldTS(t *testing.T, e *addEnvTO, ctx context.Context, owner, key string) (aliases []string, call *stAliasCallTS, release func()) {
	t.Helper()
	pause := testkit.SetTopicPause(t)
	aliases = stAliasHeldItemsTS()
	call = e.startAliasTS(ctx, owner, key, aliases)
	testkit.WaitTopicCondition(t, "the staged alias add holding its lease", func() (bool, string) {
		staged := testkit.TopicStagedWrite(t, e.fx.h.StateDir)
		return staged, fmt.Sprintf("a stage staging: %v", staged)
	})
	return aliases, call, func() { testkit.ReleaseTopicPause(t, pause) }
}

// stAliasRouteTS is one way an alias add reaches the store.
type stAliasRouteTS struct {
	name string
	// distinct is the distinct folded keys of the call (the Topic's own key
	// among them).
	distinct int
	// readBound seeds the Topic as the read-bound scenario, so the
	// single-transaction add reports it must stage although its distinct keys
	// are within the inline limit.
	readBound bool
	// staged is whether the call is staged.
	staged bool
	// repeated gives the call testkit.TopicAliasRepeatedItems: more items than
	// the inline limit, exactly that many distinct keys, none of the Topic's.
	repeated bool
}

var stAliasRoutesTS = []stAliasRouteTS{
	{"inline limit", testkit.TopicAliasAtThreshold, false, false, false},
	{"over the inline limit", testkit.TopicAliasOverThreshold, false, true, false},
	{"read-bound fallback", testkit.TopicAliasAtThreshold, true, true, false},
	{"items over the limit, distinct keys within it", testkit.TopicAliasAtThreshold, false, false, true},
}

// stAliasShapeTS is the items of a route's call to key, the outcomes they must
// get against a Topic of key alone, and the keys the call adds, in order.
func stAliasShapeTS(r stAliasRouteTS, key string) (items, outcomes, added []string) {
	if r.repeated {
		rep := testkit.TopicAliasRepeatedItems()
		outcomes = slices.Repeat([]string{core.TopicOutcomeAdded}, rep.Distinct)
		outcomes = append(outcomes, slices.Repeat([]string{core.TopicOutcomeDuplicateInCall}, len(rep.Items)-rep.Distinct)...)
		return rep.Items, outcomes, rep.Items[:rep.Distinct]
	}
	items = testkit.TopicAliasRouteItems(key, r.distinct, testkit.TopicAliasRouteKeySize)
	return items, testkit.TopicAliasRouteOutcomes(r.distinct), items[1:r.distinct]
}

// stAliasNoStageLeftTS fails t when a stage is staging or a lease is held.
func (e *addEnvTO) stAliasNoStageLeftTS(t *testing.T, what string) {
	t.Helper()
	if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("a stage is staging or a lease is held %s", what)
	}
}

// stCleanBatchesTS bounds the clean-up batches stAliasConsistentTS runs.
const stCleanBatchesTS = 20

// stAliasConsistentTS runs the clean-up the call left (its published or
// abandoned stage's record, the purge of removed values) to the end on the
// fixture's handle, and then fails t unless the database is consistent: the
// consistency check is of a database once clean-up is done.
func (e *addEnvTO) stAliasConsistentTS(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	for range stCleanBatchesTS {
		work, found, err := e.fx.h.Store.FindTopicCleanup(ctx)
		if err != nil {
			t.Fatalf("find clean-up: %v", err)
		}
		if !found {
			break
		}
		if _, err := e.fx.h.Store.RunTopicCleanupBatch(ctx, work); err != nil {
			t.Fatalf("run a %s clean-up batch: %v", work.Kind, err)
		}
	}
	testkit.CheckTopicConsistency(t, e.fx.h.StateDir)
}

// assertAliasErrorTS checks a refused or failed alias add: exactly want, with
// the zero result.
func assertAliasErrorTS(t *testing.T, what string, res core.TopicAliasAddResult, err error, want *core.TopicError) {
	t.Helper()
	if err == nil || !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %v, want exactly %q", what, err, want.Error())
	}
	if res.Found || res.Outcomes != nil {
		t.Errorf("%s: result %+v, want the zero result", what, res)
	}
}

// TestTopicsStagedAliasAdd_ThresholdIsInvisible: whichever way an alias add
// reaches the store (1,000 distinct keys in one transaction; 1,001, staged; 1,000
// whose reads would pass the read bound, falling back to staging; more items
// than that over 1,000 distinct keys, one transaction) it gets the same
// outcomes (already_key for the Topic's own key, added at a key's first
// position, duplicate_in_call at its repeats), stores the new keys in call order
// with one fresh key version and one rewritten key document, moves usage by the
// new keys' bytes only and leaves the values alone. A staged call records one
// lease transaction and one publish and no staging batch, a call that does not
// stage none of them, every transaction within the row budget and the batch
// spacing. Both forms.
func TestTopicsStagedAliasAdd_ThresholdIsInvisible(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	for form, f := range talFormsTO {
		for _, r := range stAliasRoutesTS {
			t.Run(f.name+"/"+r.name, func(t *testing.T) {
				e, _ := stEnvTS(t, 0)
				owner := distinctPosterTE(t)
				e.stAliasWorldTS(t, owner, key, r.readBound)
				items, outcomes, added := stAliasShapeTS(r, key)
				before := e.talSnap(t, owner, key)
				publishedBefore, base := stagesTS(t, e, store.TopicStagePublished), e.txBaseTS(form)

				res, err := e.talAddCall(f, owner, key, items)
				if err != nil || !res.Found || !slices.Equal(res.Outcomes, outcomes) {
					t.Fatalf("alias add = (found %v, %d outcomes, %v), want found with the %d outcomes of the oracle", res.Found, len(res.Outcomes), err, len(outcomes))
				}
				after := e.talSnap(t, owner, key)
				wantKeys := slices.Concat(before.state.Written, added)
				if !slices.Equal(after.state.Written, wantKeys) {
					t.Fatalf("%d keys after the call, want the Topic's %d then the %d new keys in call order", len(after.state.Written), len(before.state.Written), len(added))
				}
				if want := strings.Join(wantKeys, "\n"); !after.state.HasDocument || after.state.Document != want {
					t.Errorf("key document differs from the %d keys joined", len(wantKeys))
				}
				if after.state.Version != before.counter+1 || after.counter != before.counter+1 {
					t.Errorf("key version %d, counter %d, want one fresh draw %d", after.state.Version, after.counter, before.counter+1)
				}
				var addedBytes int64
				for _, k := range added {
					addedBytes += int64(len(k))
				}
				wantUsage := before.usage
				wantUsage.BytesUsed += addedBytes
				if after.usage != wantUsage || !slices.Equal(after.values, before.values) {
					t.Errorf("usage %+v, want %+v with the value rows unchanged", after.usage, wantUsage)
				}

				wantStages := publishedBefore
				wantTx := 0
				if r.staged {
					wantStages++
					wantTx = 1
				}
				if got := stagesTS(t, e, store.TopicStagePublished); got != wantStages {
					t.Errorf("published stages = %d, want %d (staged: %v)", got, wantStages, r.staged)
				}
				recs := e.txSinceTS(t, form, base)
				if lease, pub, batches := committedOfTS(recs, store.TopicTxLease), committedOfTS(recs, store.TopicTxPublish), committedOfTS(recs, store.TopicTxStaging); lease != wantTx || pub != wantTx || batches != 0 {
					t.Errorf("lease transactions %d, publishes %d, staging batches %d, want %d, %d and 0", lease, pub, batches, wantTx, wantTx)
				}
				e.stAliasNoStageLeftTS(t, "after the alias add returned")
				e.stAliasConsistentTS(t)
			})
		}
	}
}

// TestTopicsStagedAliasAdd_RefusalsAreTheSameOnEveryRoute: a call that the
// checks refuse gets the same error whichever way it reaches the store (1,000
// distinct keys, 1,001, and 1,000 whose reads would pass the read bound), in the
// error order of the tiers: the key cap by lowest position, the embedding bound,
// the conflict with another Topic's key, the storage cap. A refusal changes
// nothing, leaves no stage staging and no lease held. Both forms.
func TestTopicsStagedAliasAdd_RefusalsAreTheSameOnEveryRoute(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		for _, r := range stAliasRoutesTS[:3] {
			for _, refusal := range testkit.TopicAliasRefusals(key, r.distinct) {
				t.Run(f.name+"/"+r.name+"/"+refusal.Name, func(t *testing.T) {
					e, _ := stEnvTS(t, 0)
					owner := distinctPosterTE(t)
					e.stAliasWorldTS(t, owner, key, r.readBound)
					before, other := e.talSnap(t, owner, key), e.talSnap(t, owner, testkit.TopicAliasWombat)
					published := stagesTS(t, e, store.TopicStagePublished)

					res, err := e.talAddCall(f, owner, key, refusal.Items, capOptTO(refusal.Caps))
					want := refusal.Want(before.usage.BytesUsed)
					assertAliasErrorTS(t, refusal.Name, res, err, want)
					if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
						t.Errorf("tier (%d, %v), want %d", tier, ok, want.Tier())
					}
					e.talWantUnchanged(t, "a refused alias add", before, owner, key)
					e.talWantUnchanged(t, "a refused alias add (the other Topic)", other, owner, testkit.TopicAliasWombat)
					if got := stagesTS(t, e, store.TopicStagePublished); got != published {
						t.Errorf("published stages = %d, want %d", got, published)
					}
					e.stAliasNoStageLeftTS(t, "after the refusal")
				})
			}
		}
	}
}

// TestTopicsStagedAliasAdd_NotFoundReleasesTheLease: a staged alias add to a
// key that is no live Topic's (of an owner with Topics, and of an owner with
// none) gives found false and empty (not null) outcomes, as the single
// transaction does, changes nothing, abandons its stage and releases its
// lease, so the owner's next write runs at once. Both forms.
func TestTopicsStagedAliasAdd_NotFoundReleasesTheLease(t *testing.T) {
	key, missing := testkit.TopicKeyPlaceholder, testkit.TopicAliasCapybara
	items := testkit.TopicAliasKeys(testkit.TopicAliasOverThreshold)
	for _, f := range talFormsTO {
		for _, withTopics := range []bool{true, false} {
			name := f.name + "/an owner with no Topic"
			if withTopics {
				name = f.name + "/an owner with Topics"
			}
			t.Run(name, func(t *testing.T) {
				e, _ := stEnvTS(t, 0)
				owner := distinctPosterTE(t)
				var before talSnapshot
				if withTopics {
					e.stAliasWorldTS(t, owner, key, false)
					before = e.talSnap(t, owner, key)
				}
				abandoned, published := stagesTS(t, e, store.TopicStageAbandoned), stagesTS(t, e, store.TopicStagePublished)

				res, err := e.talAddCall(f, owner, missing, items)
				if err != nil || res.Found || res.Outcomes == nil || len(res.Outcomes) != 0 {
					t.Fatalf("alias add to a missing Topic = (%+v, %v), want found false and empty outcomes", res, err)
				}
				if got := stagesTS(t, e, store.TopicStageAbandoned); got != abandoned+1 {
					t.Errorf("abandoned stages = %d, want %d: the stage taken for the lease", got, abandoned+1)
				}
				if got := stagesTS(t, e, store.TopicStagePublished); got != published {
					t.Errorf("published stages = %d, want %d", got, published)
				}
				e.stAliasNoStageLeftTS(t, "after the call returned")
				if withTopics {
					e.talWantUnchanged(t, "an alias add to a missing Topic", before, owner, key)
				}
				if g := e.talGet(t, owner, missing); g.Found {
					t.Errorf("get of the missing key = %+v: the call created the Topic", g)
				}
				if !withTopics {
					// The call created the owner's record; it reads as an owner with
					// no Topics.
					list, err := e.listPageTS(owner, stFullTS())
					if err != nil || len(list.Results) != 0 {
						t.Errorf("list of the owner with no Topic = (%d rows, %v), want none", len(list.Results), err)
					}
					if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
						t.Errorf("usage of the owner with no Topic = %+v, want zero", got)
					}
				}
				nextCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
				defer cancel()
				if withTopics {
					req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
					req.Owner, req.OwnerSupplied = owner, true
					next, err := f.add(nextCtx, e, req)
					if err != nil || !next.Found || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeAdded}) {
						t.Errorf("the owner's next alias add = (%+v, %v), want it to run at once and add", next, err)
					}
				}
				e.stAliasConsistentTS(t)
			})
		}
	}
}

// stAliasSearchTS is a lexical search of text as admin for owner under a
// deadline: a search that waited on the held writer would run out of it.
func (e *addEnvTO) stAliasSearchTS(owner, text string) (core.TopicSearchResult, error) {
	ctx, cancel := readCtxTS()
	defer cancel()
	req := core.TopicSearchRequest{
		TopicRequest: e.adminReadTS(owner),
		Text:         text, TextSupplied: true,
		Mode: core.TopicSearchModeLexical, ModeSupplied: true,
	}
	return core.TopicSearch(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
}

// stAliasViewTS is what get (by the held alias and by the display key), search
// (of the held alias's word) and list show of owner's Topic key: how many
// aliases the Topic has by each read, whether get finds the held alias, and how
// many Topics search returns for its word.
type stAliasViewTS struct {
	foundByAlias bool
	getAliases   int
	listAliases  int
	listRows     int
	searchRows   int
}

func (e *addEnvTO) stAliasViewTS(t *testing.T, owner, key string) stAliasViewTS {
	t.Helper()
	v, err := e.stAliasViewErrTS(owner, key)
	if err != nil {
		t.Fatalf("reads beside a held staged alias add: %v", err)
	}
	return v
}

func (e *addEnvTO) stAliasViewErrTS(owner, key string) (v stAliasViewTS, err error) {
	byAlias, err := e.getPageTS(owner, testkit.TopicAliasPlatypus, stFullTS())
	if err != nil {
		return v, fmt.Errorf("get by the alias: %w", err)
	}
	v.foundByAlias = byAlias.Found
	byKey, err := e.getPageTS(owner, key, stFullTS())
	if err != nil {
		return v, fmt.Errorf("get by the display key: %w", err)
	}
	v.getAliases = len(byKey.Aliases)
	list, err := e.listPageTS(owner, stFullTS())
	if err != nil {
		return v, fmt.Errorf("list: %w", err)
	}
	v.listRows = len(list.Results)
	for _, row := range list.Results {
		if row.DisplayKey == key {
			v.listAliases = len(row.Aliases)
		}
	}
	found, err := e.stAliasSearchTS(owner, testkit.TopicAliasWordPlatypus)
	if err != nil {
		return v, fmt.Errorf("search: %w", err)
	}
	v.searchRows = len(found.Results)
	return v, nil
}

// TestTopicsStagedAliasAdd_HeldStageIsInvisibleUntilPublishAllAtOnce: while a
// staged alias add of 1,001 keys is held with its lease, get (by the new alias
// and by the display key), list and search show none of its keys and never
// wait; reads polled across the publish see either none of the keys or all of
// them (each read atomic on its own), and after it every read
// has all of them, search finding the Topic by the new alias's word.
func TestTopicsStagedAliasAdd_HeldStageIsInvisibleUntilPublishAllAtOnce(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
	e.stAliasWorldTS(t, owner, key, false)
	aliases, call, release := stAliasHeldTS(t, e, ctx, owner, key)

	if got := e.stAliasViewTS(t, owner, key); got != (stAliasViewTS{listRows: 2}) {
		t.Fatalf("view while held = %+v, want no alias in get, list or search over the owner's two Topics", got)
	}
	if call.finished() {
		t.Fatalf("the call returned while held at its gate")
	}
	if !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), 0) {
		t.Errorf("the holder's lease is not held")
	}

	var mu sync.Mutex
	var bad []string
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			v, err := e.stAliasViewErrTS(owner, key)
			mu.Lock()
			switch {
			case err != nil:
				bad = append(bad, err.Error())
			case (v.getAliases != 0 && v.getAliases != len(aliases)) || (v.listAliases != 0 && v.listAliases != len(aliases)):
				bad = append(bad, fmt.Sprintf("view %+v, want none of the %d aliases or all of them", v, len(aliases)))
			}
			mu.Unlock()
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

	if call.err != nil || !call.res.Found || !slices.Equal(call.res.Outcomes, slices.Repeat([]string{core.TopicOutcomeAdded}, len(aliases))) {
		t.Fatalf("staged alias add = (%+v, %v), want every alias added", call.res, call.err)
	}
	if len(bad) > 0 {
		t.Fatalf("a read beside the publish saw %d bad views, the first: %s", len(bad), bad[0])
	}
	want := stAliasViewTS{foundByAlias: true, getAliases: len(aliases), listAliases: len(aliases), listRows: 2, searchRows: 1}
	if got := e.stAliasViewTS(t, owner, key); got != want {
		t.Errorf("view after the publish = %+v, want %+v", got, want)
	}
	e.stAliasNoStageLeftTS(t, "after the publish")
	e.stAliasConsistentTS(t)
}

// TestTopicsStagedAliasAdd_OwnersOtherWriteWaitsOthersNever: while a staged
// alias add is held, another write by the same owner (an alias add, and a value
// add under one of the aliases being added) does not return (the transaction
// record shows its attempt rolled back on the held lease), and once the stage
// publishes it runs against the published state, the held alias being a key of
// the Topic already: the value lands in that Topic, no Topic is created for the
// alias, and the value reads through the display key; another owner's write,
// under the same keys, is not delayed, and nor is a read of the owner's.
func TestTopicsStagedAliasAdd_OwnersOtherWriteWaitsOthersNever(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, other, key := distinctPosterTE(t), distinctPosterTE(t), testkit.TopicKeyPlaceholder
	e.stAliasWorldTS(t, owner, key, false)
	e.stAliasWorldTS(t, other, key, false)
	aliases, call, release := stAliasHeldTS(t, e, ctx, owner, key)

	freeCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	freeReq := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
	freeReq.Owner, freeReq.OwnerSupplied = other, true
	free, err := core.TopicAliasAdd(freeCtx, e.fx.h.Store, freeReq, core.WithTopicDeployment(e.d))
	cancel()
	if err != nil || !free.Found || !slices.Equal(free.Outcomes, []string{core.TopicOutcomeAdded}) {
		t.Fatalf("another owner's alias add while held = (%+v, %v), want it added without waiting", free, err)
	}
	if got := e.stAliasViewTS(t, owner, key); got.foundByAlias || got.getAliases != 0 {
		t.Errorf("the owner's reads while held = %+v, want none of the held aliases, and no wait", got)
	}

	// A value add under one of the aliases being added waits as well: the alias
	// is no key of any Topic yet, so it must not create a Topic of its own.
	newValue := stSeedTS(10, 1)
	rolledBack := e.rolledBackTS()
	valueWaiter := e.startTS(ctx, owner, testkit.TopicAliasPlatypus, newValue)
	testkit.WaitTopicCondition(t, "the owner's value add under a held alias polling the held lease", func() (bool, string) {
		n := e.rolledBackTS()
		return n > rolledBack, fmt.Sprintf("%d rolled-back attempts recorded, was %d", n, rolledBack)
	})
	if valueWaiter.finished() {
		t.Fatalf("the owner's value add under a held alias returned while the staged alias add was held: (%+v, %v)", valueWaiter.res, valueWaiter.err)
	}

	rolledBack = e.rolledBackTS()
	waiter := e.startAliasTS(ctx, owner, key, []string{testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara})
	testkit.WaitTopicCondition(t, "the owner's alias add polling the held lease", func() (bool, string) {
		n := e.rolledBackTS()
		return n > rolledBack, fmt.Sprintf("%d rolled-back attempts recorded, was %d", n, rolledBack)
	})
	if waiter.finished() {
		t.Fatalf("the owner's alias add returned while its staged one was held: (%+v, %v)", waiter.res, waiter.err)
	}
	if valueWaiter.finished() {
		t.Fatalf("the owner's value add under a held alias returned while the staged alias add was held: (%+v, %v)", valueWaiter.res, valueWaiter.err)
	}
	if got := len(e.talSnap(t, owner, key).state.Written); got != 1 {
		t.Errorf("%d keys while held, want the Topic's own alone", got)
	}

	release()
	call.wait(t, "the staged alias add")
	waiter.wait(t, "the waiting alias add")
	valueWaiter.wait(t, "the waiting value add")
	if call.err != nil || !call.res.Found || len(call.res.Outcomes) != len(aliases) {
		t.Fatalf("staged alias add = (%+v, %v), want it found with %d outcomes", call.res, call.err, len(aliases))
	}
	if want := []string{core.TopicOutcomeAdded}; valueWaiter.err != nil || valueWaiter.res.Created || !slices.Equal(valueWaiter.res.Outcomes, want) {
		t.Errorf("waiting value add = (%+v, %v), want an existing Topic and %v: it ran against the published state, the alias being its key", valueWaiter.res, valueWaiter.err, want)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != 3 {
		t.Errorf("values = %d, want the Topic's two and the Wombat Topic's one: no Topic created for the alias", got)
	}
	if got := e.stAliasViewTS(t, owner, key); got.listRows != 2 || !got.foundByAlias {
		t.Errorf("view after the waiting value add = %+v, want the owner's two Topics and the alias reading the first", got)
	}
	byKey, err := e.getPageTS(owner, key, stFullTS())
	if err != nil || len(byKey.Results) != 2 || byKey.Results[1].Value != string(newValue[0]) {
		t.Errorf("get by the display key = (%+v, %v), want the seeded value then the one added under the alias", byKey, err)
	}
	if want := []string{core.TopicOutcomeAlreadyKey, core.TopicOutcomeAdded}; waiter.err != nil || !waiter.res.Found || !slices.Equal(waiter.res.Outcomes, want) {
		t.Errorf("waiting alias add = (%+v, %v), want %v: it ran against the published state", waiter.res, waiter.err, want)
	}
	if got, want := len(e.talSnap(t, owner, key).state.Written), 1+len(aliases)+1; got != want {
		t.Errorf("%d keys, want the Topic's own, the staged aliases and the waiting one: %d", got, want)
	}
	e.stAliasConsistentTS(t)
}

// TestTopicsStagedAliasAdd_HolderThatLosesItsStageFailsDatabaseUnavailable: a
// staged alias add whose lease expired, was cleared, or was abandoned (by the
// owner's next write, once expired or recorded more than two periods ahead; or
// the stage itself) before its publish fails with exactly the tier-2 error and
// the zero result; none of its keys takes effect (the owner's next write, when
// it came first, is the only change) and the owner's next alias add runs at
// once.
func TestTopicsStagedAliasAdd_HolderThatLosesItsStageFailsDatabaseUnavailable(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	for _, loss := range stLossesTS {
		t.Run(loss.name, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			ctx := context.Background()
			owner := distinctPosterTE(t)
			e.stAliasWorldTS(t, owner, key, false)
			before := e.talSnap(t, owner, key)
			_, call, release := stAliasHeldTS(t, e, ctx, owner, key)
			loss.cause(t, e, clock, owner)

			wantKeys := before.state.Written
			if loss.nextWrite {
				nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
				req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasCapybara)
				req.Owner, req.OwnerSupplied = owner, true
				between, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
				cancel()
				if err != nil || !between.Found || !slices.Equal(between.Outcomes, []string{core.TopicOutcomeAdded}) {
					t.Fatalf("the owner's next write = (%+v, %v), want it to abandon the stage and add the alias", between, err)
				}
				wantKeys = append(slices.Clone(wantKeys), testkit.TopicAliasCapybara)
			}
			release()
			call.wait(t, "the holder")
			assertAliasErrorTS(t, "the holder that lost its stage", call.res, call.err, core.ErrTopicDatabaseUnavailable)

			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
				t.Errorf("a stage is still staging")
			}
			if got := e.talSnap(t, owner, key); !slices.Equal(got.state.Written, wantKeys) || !slices.Equal(got.values, before.values) {
				t.Errorf("%d keys after the loss, want %d: nothing the holder staged", len(got.state.Written), len(wantKeys))
			}
			if got := stagesTS(t, e, store.TopicStagePublished); got != 0 {
				t.Errorf("published stages = %d, want none", got)
			}
			nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
			defer cancel()
			req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
			req.Owner, req.OwnerSupplied = owner, true
			next, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
			if err != nil || !next.Found || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Errorf("the owner's next alias add = (%+v, %v), want it to run at once and add", next, err)
			}
			e.stAliasConsistentTS(t)
		})
	}
}

// TestTopicsStagedAliasAdd_CancelledCallAbandonsItsStageAtOnce: a staged alias
// add cancelled while held before its publish, or in its checks step, returns
// exactly the tier-2 error, leaves no stage staging and no lease held (the
// period is the default, so it was released, not expired), changes nothing any
// read shows, and the owner's next alias add runs at once.
func TestTopicsStagedAliasAdd_CancelledCallAbandonsItsStageAtOnce(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	for _, where := range []string{"while held", "in the checks step"} {
		t.Run(where, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			callCtx, cancelCall := context.WithCancel(context.Background())
			defer cancelCall()
			owner := distinctPosterTE(t)
			e.stAliasWorldTS(t, owner, key, false)
			before := e.talSnap(t, owner, key)
			var call *stAliasCallTS
			if where == "while held" {
				_, call, _ = stAliasHeldTS(t, e, callCtx, owner, key)
			} else {
				entered, _ := stCheckHookTS(t)
				call = e.startAliasTS(callCtx, owner, key, stAliasHeldItemsTS())
				waitEnteredTS(t, entered)
			}
			abandoned := stagesTS(t, e, store.TopicStageAbandoned)

			cancelCall()
			call.wait(t, "the cancelled call")
			assertAliasErrorTS(t, "the cancelled call", call.res, call.err, core.ErrTopicDatabaseUnavailable)
			e.stAliasNoStageLeftTS(t, "after the cancelled call")
			if got := stagesTS(t, e, store.TopicStageAbandoned); got != abandoned+1 {
				t.Errorf("abandoned stages = %d, want %d", got, abandoned+1)
			}
			e.talWantUnchanged(t, "a cancelled staged alias add", before, owner, key)
			nextCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
			req.Owner, req.OwnerSupplied = owner, true
			next, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
			if err != nil || !next.Found || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Errorf("the owner's next alias add = (%+v, %v), want it to run at once and add", next, err)
			}
		})
	}
}

// TestTopicsStagedAliasAdd_HolderRenewsThroughALongHold: with a short lease
// period, a staged alias add held past the lease's first expiry, in its checks
// step or before its publish, still holds an unexpired lease (renewed) with
// its stage staging and none of its keys visible, and once released it
// succeeds with every key visible.
func TestTopicsStagedAliasAdd_HolderRenewsThroughALongHold(t *testing.T) {
	const period = testkit.TopicStoreShortLeasePeriod
	key := testkit.TopicKeyPlaceholder
	for _, where := range []string{"while held", "in the checks step"} {
		t.Run(where, func(t *testing.T) {
			e, _ := stEnvTS(t, period)
			ctx := context.Background()
			owner := distinctPosterTE(t)
			e.stAliasWorldTS(t, owner, key, false)
			before := e.talSnap(t, owner, key)
			var aliases []string
			var call *stAliasCallTS
			var release func()
			if where == "while held" {
				aliases, call, release = stAliasHeldTS(t, e, ctx, owner, key)
			} else {
				var entered <-chan struct{}
				entered, release = stCheckHookTS(t)
				aliases = stAliasHeldItemsTS()
				call = e.startAliasTS(ctx, owner, key, aliases)
				waitEnteredTS(t, entered)
			}

			// The lease was taken before this point, so it expires no later than
			// one period from now unless renewed.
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
			if !testkit.TopicStagedWrite(t, e.fx.h.StateDir) {
				t.Errorf("the stage is not staging during the hold")
			}
			e.talWantUnchanged(t, "a held staged alias add", before, owner, key)

			release()
			call.wait(t, "the alias add")
			if call.err != nil || !call.res.Found || len(call.res.Outcomes) != len(aliases) || slices.Contains(call.res.Outcomes, core.TopicOutcomeAlreadyKey) {
				t.Fatalf("alias add after a long hold = (%+v, %v), want every alias added", call.res, call.err)
			}
			if got := e.talSnap(t, owner, key).state.Written; !slices.Equal(got, slices.Concat(before.state.Written, aliases)) {
				t.Errorf("%d keys after the publish, want the Topic's and the %d aliases in order", len(got), len(aliases))
			}
			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, time.Now(), period) {
				t.Errorf("a stage or lease remains after the publish")
			}
		})
	}
}

// TestTopicsStagedAliasAdd_TheFullKeySetAtTheBound: a Topic seeded with only
// its display key reaches the full key set of 2,668 keys
// (testkit.TopicAliasFullSetOf), the edge of the embedding bound, through one
// staged alias add of all the set's 2,667 aliases, and holds every key in order
// with its document; with the display key and the first batch of aliases
// seeded, one more key than the set is refused with the bound's error, computed
// over the whole set, through a staged call as well, and changes nothing. Both
// forms.
func TestTopicsStagedAliasAdd_TheFullKeySetAtTheBound(t *testing.T) {
	set := testkit.TopicAliasFullSetOf()
	seeded := len(set.Batches[0])
	rest := set.Aliases[seeded:]
	if len(set.Aliases) <= testkit.TopicAliasAtThreshold || len(rest) <= testkit.TopicAliasAtThreshold {
		t.Fatalf("premise: %d aliases, %d after the seeded batch, are no staged call", len(set.Aliases), len(rest))
	}
	for _, f := range talFormsTO {
		t.Run(f.name+"/the last key to fit", func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, set.Display, set.Value)
			res, err := e.talAddCall(f, owner, set.Display, set.Aliases)
			if err != nil || !res.Found || !slices.Equal(res.Outcomes, slices.Repeat([]string{core.TopicOutcomeAdded}, len(set.Aliases))) {
				t.Fatalf("alias add of %d keys to the bound = (found %v, %d outcomes, %v), want every key added", len(set.Aliases), res.Found, len(res.Outcomes), err)
			}
			state := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, set.Display)
			if !slices.Equal(state.Written, set.Keys) || state.Document != strings.Join(set.Keys, "\n") {
				t.Errorf("the Topic holds %d keys, want the set's %d in order with their document", len(state.Written), len(set.Keys))
			}
			e.stAliasConsistentTS(t)
		})
		t.Run(f.name+"/one key past it", func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, set.Display, set.Value)
			e.talAdded(t, f, owner, set.Display, set.Batches[0]...)
			before := e.talSnap(t, owner, set.Display)
			res, err := e.talAddCall(f, owner, set.Display, append(slices.Clone(rest), set.Extra))
			assertAliasErrorTS(t, "an alias add past the bound", res, err, core.TopicAliasesBoundError(set.OverSize))
			e.talWantUnchanged(t, "an alias add past the bound", before, owner, set.Display)
			e.stAliasNoStageLeftTS(t, "after the refusal")
		})
	}
}

// Merge uses the same held-stage flow as add/remove/alias add. These tests
// cover its routing, visible reads and owner serialization; mark semantics
// and physical row/vector limits are checked in store's merge tests.
type stMergeCallTS struct {
	done chan struct{}
	res  core.TopicMergeResult
	err  error
}

func (c *stMergeCallTS) wait(t *testing.T) {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(testkit.TopicPauseWaitDeadline):
		t.Fatal("merge did not finish")
	}
}

func (e *addEnvTO) startMergeTS(ctx context.Context, owner, into, from string) *stMergeCallTS {
	c := &stMergeCallTS{done: make(chan struct{})}
	req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), into, from)
	go func() {
		defer close(c.done)
		c.res, c.err = core.TopicMerge(ctx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	}()
	return c
}

func stHeldMergeTS(t *testing.T, e *addEnvTO, ctx context.Context, owner string) (*stMergeCallTS, func()) {
	t.Helper()
	pause := testkit.SetTopicPause(t)
	base := len(e.rec.Records())
	heldCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	c := e.startMergeTS(heldCtx, owner, testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
	var once sync.Once
	release := func() { once.Do(func() { testkit.ReleaseTopicPause(t, pause) }) }
	t.Cleanup(func() { cancel(); release(); c.wait(t) })
	testkit.WaitTopicCondition(t, "merge has finished its staging batch", func() (bool, string) {
		select {
		case <-c.done:
			t.Fatalf("merge returned before hold: %+v %v", c.res, c.err)
		default:
		}
		n := committedOfTS(e.rec.Records()[base:], store.TopicTxStaging)
		return n > 0 && testkit.TopicStagedWrite(t, e.fx.h.StateDir), fmt.Sprintf("staging batches %d", n)
	})
	return c, release
}

func TestTopicsStagedMerge_ThresholdAndReadBoundRoutes(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			for _, tc := range []struct {
				name             string
				count, collapsed int
				staged           bool
			}{
				{"under without collapse", testkit.TopicMergeUnderLimit, 0, false},
				{"at without collapse", testkit.TopicMergeAtLimit, 0, false},
				{"over without collapse", testkit.TopicMergeOverLimit, 0, true},
				{"under with collapse", testkit.TopicMergeUnderLimit, 1, false},
				{"at with collapse exceeds shared reads", testkit.TopicMergeAtLimit, 1, true},
				{"over with collapse", testkit.TopicMergeOverLimit, 1, true},
				{"read-bound fallback", testkit.TopicMergeCollapseOverBudget, testkit.TopicMergeCollapseOverBudget, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					e := newAddEnvTO(t)
					owner := testkit.TopicUsageBotOne.Owner
					into, from, want := testkit.TopicMergeCollapseSet(tc.count-tc.collapsed, tc.collapsed)
					testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
					before := e.usageTO(t, owner)
					stages, base := stagesTS(t, e, store.TopicStagePublished), e.txBaseTS(form)
					req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
					res, err := mergeCallTO(t, e, form, req)
					expected := core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesMoved: int64(tc.count - tc.collapsed), ValuesCollapsed: int64(tc.collapsed), KeysMoved: 1}
					if err != nil || res != expected {
						t.Fatalf("merge %+v %v want %+v", res, err, expected)
					}
					view := e.viewTS(t, owner, testkit.TopicStoreKeys[1].Written)
					if !slices.Equal(view.values, stringsTS(want)) || len(view.rows) != 1 || view.owner == nil || view.owner.Topics != 1 || view.owner.ValuesUsed != int64(len(want)) {
						t.Fatalf("merged view: %d values %d topics owner %+v", len(view.values), len(view.rows), view.owner)
					}
					after := e.usageTO(t, owner)
					if after.TopicsUsed != before.TopicsUsed-1 || after.ValuesUsed != before.ValuesUsed-int64(tc.collapsed) || after.BytesUsed != before.BytesUsed-int64(tc.collapsed*testkit.TopicStoreBulkValueSize) {
						t.Fatalf("usage %+v -> %+v", before, after)
					}
					records := e.txSinceTS(t, form, base)
					n := 0
					if tc.staged {
						n = 1
					}
					if got := stagesTS(t, e, store.TopicStagePublished) - stages; got != n || committedOfTS(records, store.TopicTxPublish) != n {
						t.Fatalf("staging route: stages %d publish %d want %d", got, committedOfTS(records, store.TopicTxPublish), n)
					}
					e.stAliasNoStageLeftTS(t, "merged")
				})
			}
		})
	}
}

func TestTopicsStagedMerge_BoundRefusalsMatchAndRelease(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			for _, count := range []int{testkit.TopicMergeUnderLimit, testkit.TopicMergeOverLimit} {
				t.Run(fmt.Sprint(count), func(t *testing.T) {
					e := newAddEnvTO(t)
					owner := testkit.TopicUsageBotOne.Owner
					into, from := testkit.TopicMergeBoundSet(count)
					testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
					before, keys := e.viewTS(t, owner, testkit.TopicStoreKeys[0].Written), testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0].Written)
					req := testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
					res, err := mergeCallTO(t, e, form, req)
					want := core.TopicMergeBoundError(core.TopicEmbeddingBound + 1)
					if res != (core.TopicMergeResult{}) || err == nil || err.Error() != want.Error() {
						t.Fatalf("bound refusal %+v %v want %v", res, err, want)
					}
					if !reflect.DeepEqual(before, e.viewTS(t, owner, testkit.TopicStoreKeys[0].Written)) || !reflect.DeepEqual(keys, testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0].Written)) {
						t.Fatal("bound refusal changed visible state")
					}
					e.stAliasNoStageLeftTS(t, "refusal")
					// Key validation still precedes the embedding bound on the staged route.
					req.IntoKeySupplied = false
					res, err = mergeCallTO(t, e, form, req)
					if res != (core.TopicMergeResult{}) || err != core.ErrTopicIntoKeyRequired {
						t.Fatalf("key-before-bound ordering %+v %v", res, err)
					}
				})
			}
		})
	}
}

// While held, all read families and status retain the old whole state.
// Across publish each independent snapshot has either the old or new state.
func TestTopicsStagedMerge_HeldPublishIsInvisibleToReaders(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner := testkit.TopicUsageBotOne.Owner
	into, from, want := testkit.TopicMergeCollapseSet(testkit.TopicMergeAtLimit, 1)
	testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
	key := testkit.TopicStoreKeys[0].Written
	before, status := e.viewTS(t, owner, key), e.statusTS(t, owner)
	call, release := stHeldMergeTS(t, e, context.Background(), owner)
	if !reflect.DeepEqual(e.viewTS(t, owner, key), before) || e.statusTS(t, owner) != status {
		t.Fatal("held merge changed get/list/owners/usage/status")
	}
	if got := e.viewTS(t, owner, testkit.TopicStoreKeys[1].Written); !slices.Equal(got.values, stringsTS(from)) {
		t.Fatal("held source changed")
	}
	select {
	case <-call.done:
		t.Fatal("merge returned while held")
	default:
	}
	// A background reader checks each atomic list snapshot across the publish.
	done, stop := make(chan error, 1), make(chan struct{})
	go func() {
		for {
			page, err := e.listPageTS(owner, stFullTS())
			if err != nil {
				done <- err
				return
			}
			n := len(page.Results)
			if (n != 2 && n != 1) || (n == 1 && page.Results[0].Values != int64(len(want))) {
				done <- fmt.Errorf("partial merged list %+v", page)
				return
			}
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
		}
	}()
	release()
	call.wait(t)
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if call.err != nil || call.res.ValuesCollapsed != 1 {
		t.Fatalf("publish %+v %v", call.res, call.err)
	}
	after := e.viewTS(t, owner, key)
	if !slices.Equal(after.values, stringsTS(want)) || len(after.rows) != 1 || after.owner == nil || after.owner.ValuesUsed != int64(len(want)) {
		t.Fatal("published merge not visible whole")
	}
	if e.statusTS(t, owner) != stFiguresOfTS(e.usageTO(t, owner)) {
		t.Fatal("published status differs from usage")
	}
	e.stAliasNoStageLeftTS(t, "published")
}

func TestTopicsStagedMerge_WaitingWritesAndDeferredMoveCompletion(t *testing.T) {
	for _, op := range []string{"add", "remove", "alias", "merge into", "merge from"} {
		t.Run(op, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			owner, other := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
			into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicMergeAtLimit, 1)
			testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
			e.rmSeedTO(t, owner, testkit.TopicStoreKeys[2].Written, []byte(testkit.TopicAddValueThird))
			first, release := stHeldMergeTS(t, e, ctx, owner)
			free, err := e.addCallTO(addFormsTO[0], other, testkit.TopicStoreKeys[1].Written, [][]byte{[]byte(testkit.TopicAddValueThird)})
			if err != nil || !free.Created {
				t.Fatalf("other owner blocked %+v %v", free, err)
			}
			base := len(e.rec.Records())
			done := make(chan struct{})
			var result any
			var writeErr error
			go func() {
				defer close(done)
				key := testkit.TopicStoreKeys[1].Written
				opts := core.WithTopicDeployment(e.d)
				switch op {
				case "add":
					result, writeErr = core.TopicAdd(ctx, e.fx.h.Store, e.adminReqTO(owner, key, []byte(testkit.TopicAddValueThird)), opts)
				case "remove":
					result, writeErr = core.TopicRemove(ctx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, from[0]), opts)
				case "alias":
					req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), key, testkit.TopicAliasPlatypus)
					result, writeErr = core.TopicAliasAdd(ctx, e.fx.h.Store, req, opts)
				default:
					intoKey, fromKey := key, testkit.TopicStoreKeys[2].Written
					if op == "merge from" {
						intoKey, fromKey = fromKey, key
					}
					result, writeErr = core.TopicMerge(ctx, e.fx.h.Store, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), intoKey, fromKey), opts)
				}
			}()
			testkit.WaitTopicCondition(t, "owner write polls merge lease", func() (bool, string) {
				for _, r := range e.rec.Records()[base:] {
					if !r.Committed && !r.EarlyAttempt && (r.Kind == store.TopicTxVisibleCommit || r.Kind == store.TopicTxLease) {
						return true, "write rolled back on held lease"
					}
				}
				return false, "no blocked write attempt"
			})
			select {
			case <-done:
				t.Fatalf("write returned while held %+v %v", result, writeErr)
			default:
			}
			release()
			first.wait(t)
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("owner write did not resume")
			}
			if first.err != nil || writeErr != nil {
				t.Fatalf("held %v waiter %v", first.err, writeErr)
			}
			switch got := result.(type) {
			case core.TopicAddResult:
				if got.Created || !slices.Equal(got.Outcomes, []string{core.TopicOutcomeAdded}) {
					t.Fatalf("add %+v", got)
				}
			case core.TopicRemoveResult:
				if !got.Found || !slices.Equal(got.Outcomes, []string{core.TopicOutcomeRemoved}) {
					t.Fatalf("remove %+v", got)
				}
			case core.TopicAliasAddResult:
				if !got.Found || !slices.Equal(got.Outcomes, []string{core.TopicOutcomeAdded}) {
					t.Fatalf("alias %+v", got)
				}
			case core.TopicMergeResult:
				if got.Outcome != core.TopicOutcomeMerged || committedOfTS(e.rec.Records()[base:], store.TopicTxMergeEnd) == 0 {
					t.Fatalf("second merge did not complete deferred move %+v", got)
				}
			}
		})
	}
}

func TestTopicsStagedMerge_LostLeaseAndCancellationRelease(t *testing.T) {
	for _, where := range []string{"cancel held", "cancel checks", "expired abandoned by next write"} {
		t.Run(where, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			owner, key := testkit.TopicUsageBotOne.Owner, testkit.TopicStoreKeys[0].Written
			into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicMergeAtLimit, 1)
			testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
			before := e.viewTS(t, owner, key)
			var call *stMergeCallTS
			release := func() {}
			if where == "cancel checks" {
				entered, unlock := stCheckHookTS(t)
				release = unlock
				call = e.startMergeTS(ctx, owner, key, testkit.TopicStoreKeys[1].Written)
				waitEnteredTS(t, entered)
			} else {
				call, release = stHeldMergeTS(t, e, ctx, owner)
			}
			if where == "expired abandoned by next write" {
				clock.Step(e.fx.h.Store.TopicLeasePeriod())
				req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), key, testkit.TopicAliasPlatypus)
				nextCtx, nextCancel := readCtxTS()
				res, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
				nextCancel()
				if err != nil || !res.Found {
					t.Fatalf("next write %+v %v", res, err)
				}
			} else {
				cancel()
			}
			release()
			call.wait(t)
			if call.res != (core.TopicMergeResult{}) || call.err != core.ErrTopicDatabaseUnavailable {
				t.Fatalf("lost caller %+v %v", call.res, call.err)
			}
			e.stAliasNoStageLeftTS(t, "abandoned merge")
			after := e.viewTS(t, owner, key)
			if !slices.Equal(before.values, after.values) || len(after.rows) != len(before.rows) || !slices.Equal(e.viewTS(t, owner, testkit.TopicStoreKeys[1].Written).values, stringsTS(from)) {
				t.Fatal("abandoned merge affected values")
			}
			if where != "expired abandoned by next write" && !reflect.DeepEqual(before, after) {
				t.Fatal("cancelled merge changed visible state")
			}
			req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), key, testkit.TopicAliasCapybara)
			nextCtx, nextCancel := readCtxTS()
			defer nextCancel()
			if next, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d)); err != nil || !next.Found {
				t.Fatalf("write after abandonment %+v %v", next, err)
			}
		})
	}
}

// Semantic and hybrid readers join the held staged-add visibility table:
// every individual snapshot sees the complete before or after state.
func TestTopicsStaging_EmbeddingReadersSeePublishAllAtOnce(t *testing.T) {
	for _, form := range searchFormsTQ {
		t.Run(form.name, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := testkit.TopicUsageBotOne.Owner
			fake := testkit.TopicSemanticEmbedder(t)
			probe, _ := fake.Probe(context.Background())
			if err := e.fx.h.Store.RecordTopicModelAtNormalStart(context.Background(), probe.ModelID); err != nil {
				t.Fatal(err)
			}
			testkit.SeedTopicsThroughCore(t, e.fx.h.Store, e.d, e.fx.secrets.admin.Reveal(), owner, []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticMeaning)}}})
			testkit.SeedTopicVectors(t, e.fx.h.Store, owner, fake, nil)
			_, _, values, call, release := stPausedOwnerTS(t, e, context.Background(), owner)
			defer release()
			searchEnv := &searchEnvTQ{addEnvTO: e, owner: owner}
			read := func(mode string) int64 {
				t.Helper()
				ctx, cancel := readCtxTS()
				defer cancel()
				req := reqTQ(owner, testkit.TopicStoreValueWord(), modeTQ(mode), pagingTQ(int64(len(values)+1), int64(len(values)+1)))
				var res core.TopicSearchResult
				var err error
				opts := []core.TopicOption{core.WithTopicDeployment(e.d), core.WithTopicSearchEmbedder(fake, nil)}
				if form.name == searchFormsTQ[0].name {
					res, err = core.TopicSearch(ctx, searchEnv.fx.h.Store, req, opts...)
				} else {
					res, err = core.TopicSearchStateDir(ctx, searchEnv.fx.h.StateDir, req, opts...)
				}
				if err != nil || res.NotYetSearchable == nil {
					t.Fatalf("staged embedding read %+v, %v", res, err)
				}
				n := *res.NotYetSearchable
				if n != 0 && n != int64(len(values)) {
					t.Fatalf("partial staged count %d of %d", n, len(values))
				}
				staged := 0
				for _, row := range res.Results {
					if row.Value != testkit.TopicSemanticMeaning {
						staged++
					}
				}
				if mode == core.TopicSearchModeSemantic && staged != 0 {
					t.Fatal("never-embedded staged value ranked semantically")
				}
				if mode == core.TopicSearchModeHybrid && ((n == 0 && staged != 0) || (n > 0 && staged != len(values))) {
					t.Fatalf("hybrid snapshot count=%d staged matches=%d, want none or all", n, staged)
				}
				return n
			}
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				if n := read(mode); n != 0 {
					t.Fatal("held stage visible")
				}
			}
			release()
			testkit.WaitTopicCondition(t, "embedding readers see complete published add", func() (bool, string) {
				a := read(core.TopicSearchModeSemantic)
				b := read(core.TopicSearchModeHybrid)
				return a == int64(len(values)) && b == int64(len(values)), fmt.Sprintf("counts %d/%d", a, b)
			})
			call.wait(t, "semantic readers publish")
			if call.err != nil {
				t.Fatal(call.err)
			}
		})
	}
}
