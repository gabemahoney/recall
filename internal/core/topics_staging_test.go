package core_test

// Scope: permitted Topic staged mutations through read-bound fallback. Add,
// remove and alias add retain the same outcomes and publication semantics as
// inline writes while respecting the public supplied-item limit. Store tests
// retain the lower-level count thresholds independently.
//
// Covered: complete before/after get, list, owners, usage and status views;
// cursor continuation; semantic/hybrid visibility; same-owner serialization
// and other-owner progress; cancellation at publish and in checks; lease
// renewal, expiry, loss, abandonment and successful subsequent writes; alias
// key/version/document publication; and large staged/deferred merges.
// Real process death, disconnection, recovery and resident sweep are exercised
// in test/acceptance/topics_bulk_test.go. All recorded transaction limits and
// spacing remain strict; untagged lock durations are observational.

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

// outcomesTS is stored for every supplied position, including repeats.
func outcomesTS(items [][]byte) []string { return testkit.TopicStoredOutcomes(len(items)) }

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
}

var stRoutesTS = []stRouteTS{
	{"bounded inline", core.TopicPerCallItemLimit - 3, false, false},
	{"read-bound fallback", core.TopicPerCallItemLimit - 3, true, true},
}

// TestTopicsStaging_ThresholdIsInvisible: whichever way a permitted call
// reaches the store (inline or falling back to staging for its reads), it
// gets the same outcomes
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
				fresh := testkit.TopicStoreBulkValues(r.distinct - len(have))
				items := slices.Concat([][]byte{have[0], fresh[0], fresh[0], fresh[1], have[1]}, fresh[2:])
				if r.seedSplit {
					testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, key, have, fresh[0], fresh[1])
				} else {
					e.okTO(t, "create the Topic", f, owner, key.Written, have)
				}
				before := e.usageTO(t, owner)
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
				if !slices.Equal(res.Outcomes, outcomesTS(items)) {
					t.Errorf("outcomes %v, want %v", res.Outcomes, outcomesTS(items))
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
				repeatedBefore := e.viewTS(t, owner, key.Written)
				again := e.okTO(t, "the same add again", f, owner, key.Written, items)
				if !slices.Equal(again.Outcomes, outcomesTS(items)) {
					t.Errorf("repeat: outcomes %v, want every value stored", again.Outcomes)
				}
				if !reflect.DeepEqual(e.viewTS(t, owner, key.Written), repeatedBefore) || e.usageTO(t, owner) != want {
					t.Error("repeated add changed persisted values or usage")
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

// stPausedOwnerTS starts a permitted read-bound staged add by admin for
// owner's existing Topic, held at the pause gate with its
// stage fully written. It returns the owner, the key, the values and the held
// call; release lets it publish. Optional seed values are added through core
// before the stage starts, alongside the read-bound collision padding.
func stPausedOwnerTS(t *testing.T, e *addEnvTO, ctx context.Context, owner string, seed ...[]byte) (_, key string, vals [][]byte, call *stCallTS, release func()) {
	t.Helper()
	key = testkit.TopicStoreKeys[0].Written
	vals = testkit.TopicStoreBulkValues(2)
	testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], nil, vals...)
	if len(seed) != 0 {
		e.okTO(t, "seed existing Topic", addFormsTO[0], owner, key, seed)
	}
	pause := testkit.SetTopicPause(t)
	before := e.valueRowsTS(t, owner)
	call = e.startTS(ctx, owner, key, vals)
	e.waitHeldTS(t, owner, before+int64(len(vals)))
	return owner, key, vals, call, func() { testkit.ReleaseTopicPause(t, pause) }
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

// stSeedTS is n small seed values from index from up.
func stSeedTS(from, n int) [][]byte {
	var out [][]byte
	for i := range n {
		out = append(out, testkit.TopicAddValueOfSize(from+i, testkit.TopicStoreValueMinSize))
	}
	return out
}

// stWalkListTS reads list pages from first (k=1) to the last, calling
// between after each page that has more, and returns the Topics read in order.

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

// stWantRmTS checks not_stored for the supplied remove item or state absent
// for delete.
func stWantRmTS(t *testing.T, what, op string, res any, err error, values int64) {
	t.Helper()
	switch r := res.(type) {
	case core.TopicRemoveResult:
		if op != "remove" || err != nil || !slices.Equal(r.Outcomes, []string{core.TopicOutcomeNotStored}) {
			t.Errorf("%s: (%+v, %v), want not_stored", what, r, err)
		}
	case core.TopicDeleteResult:
		if op != "delete" || err != nil || r != (core.TopicDeleteResult{State: core.TopicStateAbsent}) {
			t.Errorf("%s: (%+v, %v), want state absent (fixture values %d)", what, r, err, values)
		}
	default:
		t.Errorf("%s: result %T, error %v", what, res, err)
	}
}

func TestTopicsStaging_RemoveAndDeleteWaitOnTheOwnersHeldLease(t *testing.T) {
	for _, op := range []string{"remove", "delete"} {
		t.Run(op, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			ctx, cancel := readCtxTS()
			defer cancel()
			owner, other := testkit.TopicUsageBotOne.Owner, distinctPosterTE(t)
			key := testkit.TopicStoreKeys[0].Written
			otherSeed := stSeedTS(10, 2)
			e.rmSeedTO(t, other, key, otherSeed...)
			_, _, vals, holder, release := stPausedOwnerTS(t, e, ctx, owner)
			defer release()
			before := e.viewTS(t, owner, key)
			beforeUsage := e.usageTO(t, owner)

			free := e.startRmTS(ctx, op, other, key, otherSeed[0])
			free.wait(t, "another owner's call while held")
			stWantRmTS(t, "another owner's call while held", op, free.res, free.err, int64(len(otherSeed)))
			otherWant := otherSeed[1:]
			if op == "delete" {
				otherWant = nil
			}
			checkViewTS(t, "other owner", e.viewTS(t, other, key), key, stringsTS(otherWant))

			base := e.rolledBackTS()
			// Remove a staged value: success proves the waiter reads the
			// published state, rather than the state before the held add.
			waiter := e.startRmTS(ctx, op, owner, key, vals[0])
			testkit.WaitTopicCondition(t, "the owner's call polling the held lease", func() (bool, string) {
				n := e.rolledBackTS()
				return n > base, fmt.Sprintf("%d rolled-back attempts after %d", n, base)
			})
			if waiter.finished() || !reflect.DeepEqual(e.viewTS(t, owner, key), before) {
				t.Fatal("remove/delete escaped the held lease or changed visible state")
			}
			release()
			holder.wait(t, "the staged add")
			waiter.wait(t, "the waiting "+op)
			if holder.err != nil || !slices.Equal(holder.res.Outcomes, testkit.TopicStoredOutcomes(len(vals))) {
				t.Fatalf("staged add = (%+v, %v)", holder.res, holder.err)
			}
			stWantRmTS(t, "the waiting "+op, op, waiter.res, waiter.err, int64(len(before.values)+len(vals)))
			var want []string
			if op == "remove" {
				want = append(slices.Clone(before.values), stringsTS(vals[1:])...)
			}
			checkViewTS(t, "after the waiting "+op, e.viewTS(t, owner, key), key, want)
			wantUsage := store.TopicUsage{}
			if op == "remove" {
				wantUsage = beforeUsage
				wantUsage.ValuesUsed += int64(len(vals) - 1)
				for _, v := range vals[1:] {
					wantUsage.BytesUsed += int64(len(v))
				}
			}
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Fatalf("usage after waiting %s = %+v, want %+v", op, got, wantUsage)
			}
			e.stAliasNoStageLeftTS(t, "after the waiting "+op)
		})
	}
}

func TestTopicsStaging_RemoveAndDeleteAbandonAnExpiredLeaseInTheirOwnTransaction(t *testing.T) {
	for _, op := range []string{"remove", "delete"} {
		t.Run(op, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			ctx, cancel := readCtxTS()
			defer cancel()
			owner := testkit.TopicUsageBotOne.Owner
			seed := stSeedTS(0, 3)
			_, key, _, holder, release := stPausedOwnerTS(t, e, ctx, owner, seed...)
			defer release()
			before := e.viewTS(t, owner, key)
			beforeUsage := e.usageTO(t, owner)
			clock.Step(e.fx.h.Store.TopicLeasePeriod())
			base := e.txBaseTS(0)
			successor := e.startRmTS(ctx, op, owner, key, seed[0])
			successor.wait(t, "the call over an expired lease")
			stWantRmTS(t, "the call over an expired lease", op, successor.res, successor.err, int64(len(before.values)))
			if stagesTS(t, e, store.TopicStageAbandoned) != 1 {
				t.Fatal("successor did not abandon the held stage")
			}
			e.stAliasNoStageLeftTS(t, "before releasing the expired holder")
			recs := e.txSinceTS(t, 0, base)
			if committedOfTS(recs, store.TopicTxVisibleCommit) != 1 {
				t.Fatal("successor did not perform exactly one visible commit")
			}
			for _, tx := range recs {
				if tx.Committed && tx.Kind != store.TopicTxVisibleCommit {
					t.Fatalf("abandonment used a separate %s transaction", tx.Kind)
				}
			}
			var want []string
			if op == "remove" {
				want = slices.DeleteFunc(slices.Clone(before.values), func(v string) bool { return v == string(seed[0]) })
			}
			checkViewTS(t, "successor while holder is paused", e.viewTS(t, owner, key), key, want)
			release()
			holder.wait(t, "the holder whose lease expired")
			assertAddErrorTO(t, "the holder that lost its stage", holder.res, holder.err, core.ErrTopicDatabaseUnavailable, nil)
			checkViewTS(t, "after the holder failed", e.viewTS(t, owner, key), key, want)
			wantUsage := store.TopicUsage{}
			if op == "remove" {
				wantUsage = beforeUsage
				wantUsage.ValuesUsed--
				wantUsage.BytesUsed -= int64(len(seed[0]))
			}
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Fatalf("usage after expired holder = %+v, want %+v", got, wantUsage)
			}
			if stagesTS(t, e, store.TopicStagePublished) != 0 {
				t.Fatal("expired holder published its values")
			}
		})
	}
}

func TestTopicsStaging_MergeAbandonsExpiredLeaseInOwnCommit(t *testing.T) {
	e, clock := stEnvTS(t, 0)
	ctx, cancel := readCtxTS()
	defer cancel()
	owner := testkit.TopicUsageBotOne.Owner
	from := testkit.TopicStoreKeys[1].Written
	source := []byte(testkit.TopicAddValueThird)
	e.rmSeedTO(t, owner, from, source)
	_, into, _, holder, release := stPausedOwnerTS(t, e, ctx, owner)
	defer release()
	before := e.viewTS(t, owner, into)
	beforeUsage := e.usageTO(t, owner)
	clock.Step(e.fx.h.Store.TopicLeasePeriod())
	base := e.txBaseTS(0)
	// Keep the source small so the successor and its abandonment fit one
	// visible transaction, even though the held target has read-bound padding.
	res, err := mergeCallTO(t, e, 0, testkit.CoreTopicMergeRequest(core.DeclareCaller(owner), into, from))
	if err != nil || res.Outcome != core.TopicOutcomeMerged {
		t.Fatalf("expired lease merge = (%+v, %v)", res, err)
	}
	if stagesTS(t, e, store.TopicStageAbandoned) != 1 {
		t.Fatal("merge did not abandon the expired stage")
	}
	e.stAliasNoStageLeftTS(t, "before releasing the expired merge holder")
	recs := e.txSinceTS(t, 0, base)
	if committedOfTS(recs, store.TopicTxVisibleCommit) != 1 {
		t.Fatal("merge did not perform exactly one visible commit")
	}
	for _, tx := range recs {
		if tx.Committed && tx.Kind != store.TopicTxVisibleCommit {
			t.Fatalf("merge abandonment used a separate %s transaction", tx.Kind)
		}
	}
	want := append(slices.Clone(before.values), string(source))
	checkViewTS(t, "merged target", e.viewTS(t, owner, into), into, want)
	if got := e.viewTS(t, owner, from); !slices.Equal(got.values, want) {
		t.Fatal("transferred source key does not resolve to the complete merged target")
	}
	after := e.viewTS(t, owner, into)
	wantUsage := beforeUsage
	wantUsage.TopicsUsed--
	if got := e.usageTO(t, owner); got != wantUsage {
		t.Fatalf("merged usage = %+v, want %+v", got, wantUsage)
	}
	release()
	holder.wait(t, "holder whose lease expired")
	assertAddErrorTO(t, "the expired merge holder", holder.res, holder.err, core.ErrTopicDatabaseUnavailable, nil)
	if !reflect.DeepEqual(e.viewTS(t, owner, into), after) || stagesTS(t, e, store.TopicStagePublished) != 0 {
		t.Fatal("expired holder changed the merged state")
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

// rmOutcomesTS is not_stored for every supplied position, including repeats.
func rmOutcomesTS(items [][]byte) []string { return testkit.TopicNotStoredOutcomes(len(items)) }

// assertRmErrorTS checks a refused or failed remove: exactly want, with the
// zero result.
func assertRmErrorTS(t *testing.T, what string, res core.TopicRemoveResult, err error, want *core.TopicError) {
	t.Helper()
	if err == nil || !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %v, want exactly %q", what, err, want.Error())
	}
	if res.Outcomes != nil {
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
	{"below supplied limit", core.TopicPerCallItemLimit - 2, false, false, false},
	{"at supplied limit", core.TopicPerCallItemLimit - 1, false, false, false},
	{"every value", core.TopicPerCallItemLimit - 1, true, false, false},
	{"read-bound fallback", 3, false, true, true},
}

// TestTopicsStagedRemove_ThresholdIsInvisible: a permitted remove, inline
// or falling back to staging for its reads, gets the same outcomes from the one
// oracle (not_stored at every supplied position), the same result, usage and
// reads. A repeat confirms the same not_stored outcomes without further
// changes. A staged call records one staging batch and one publish, and a call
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
				if !slices.Equal(res.Outcomes, rmOutcomesTS(items)) {
					t.Errorf("result %+v, last-value case %v, want outcomes %v", res, deleted, rmOutcomesTS(items))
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
				repeatedBefore := e.viewTS(t, owner, key.Written)
				again, err := f.remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, key.Written, items...))
				if err != nil || !slices.Equal(again.Outcomes, testkit.TopicNotStoredOutcomes(len(items))) {
					t.Errorf("the same remove again = (%+v, %v), want not_stored at every position (Topic remains %v)", again, err, !deleted)
				}
				if !reflect.DeepEqual(e.viewTS(t, owner, key.Written), repeatedBefore) {
					t.Error("repeated remove changed persisted values or usage")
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

// stHeldRmTS seeds requested present values and collision buckets, then
// starts a permitted read-bound remove held at the publish gate. It returns the
// Topic's values, the call and the release; the recorded transactions from
// base are the call's.
func stHeldRmTS(t *testing.T, e *addEnvTO, ctx context.Context, owner, key string) (seed, removing [][]byte, base int, call *stRmCallTS, release func()) {
	t.Helper()
	removing = testkit.TopicStoreBulkValues(2)
	seed = testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], removing)
	kept := stSeedTS(200, 2)
	stSeedStoreTS(t, e, owner, kept)
	seed = append(seed, kept...)
	base = len(e.rec.Records())
	pause := testkit.SetTopicPause(t)
	call = e.startRmItemsTS(ctx, owner, key, removing)
	testkit.WaitTopicCondition(t, "the staged remove held at its gate", func() (bool, string) {
		n, staged := committedOfTS(e.rec.Records()[base:], store.TopicTxStaging), testkit.TopicStagedWrite(t, e.fx.h.StateDir)
		return n == 1 && staged, fmt.Sprintf("%d staging batches committed, staging %v", n, staged)
	})
	return seed, removing, base, call, func() { testkit.ReleaseTopicPause(t, pause) }
}

// TestTopicsStagedRemove_HeldStageIsInvisibleUntilPublishAllAtOnce: while a
// permitted read-bound remove is held before its publish with every mark
// written within the row budget and spacing,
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
	if !slices.Equal(marks, []int64{int64(len(removing))}) || committedOfTS(recs, store.TopicTxPublish) != 1 {
		t.Errorf("staging batches' budgeted rows %v, publishes %d, want [%d] and 1", marks, committedOfTS(recs, store.TopicTxPublish), len(removing))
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
	if call.err != nil || !slices.Equal(res.Outcomes, rmOutcomesTS(removing)) {
		t.Fatalf("staged remove = (%+v, %v), want not_stored at every position", call.res, call.err)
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
	waiter := e.startTS(ctx, owner, key, [][]byte{removing[0], seed[len(seed)-1]})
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
	if want := []string{core.TopicOutcomeStored, core.TopicOutcomeStored}; waiter.err != nil || !slices.Equal(waiter.res.Outcomes, want) {
		t.Errorf("waiting add = (%+v, %v), want an existing Topic and %v: it ran against the published state", waiter.res, waiter.err, want)
	}
	if got := e.usageTO(t, owner).ValuesUsed; got != int64(len(seed)-len(removing)+1) {
		t.Errorf("values = %d, want the kept values and the one added again", got)
	}
	wantValues := slices.Concat(seed[len(removing):], removing[:1])
	checkViewTS(t, "remove then waiting add", e.viewTS(t, owner, key), key, stringsTS(wantValues))
	if got, want := e.usageTO(t, owner), rmUsageWantTO(key, wantValues...); got != want {
		t.Errorf("remove then waiting add usage %+v, want %+v", got, want)
	}
	checkViewTS(t, "other owner's remove persisted", e.viewTS(t, other, key), key, stringsTS(otherSeed[1:]))
	if got, want := e.usageTO(t, other), rmUsageWantTO(key, otherSeed[1:]...); got != want {
		t.Errorf("other owner usage %+v, want %+v", got, want)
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
				if err != nil || !slices.Equal(between.Outcomes, []string{core.TopicOutcomeStored}) {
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
			wantUsage := e.usageTO(t, owner)
			next, err := core.TopicRemove(ctx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, removing[0]), core.WithTopicDeployment(e.d))
			rmWantRemoveTO(t, "the next remove", next, err, core.TopicOutcomeNotStored)
			wantValues = slices.DeleteFunc(wantValues, func(v string) bool { return v == string(removing[0]) })
			checkViewTS(t, "remove after lease loss", e.viewTS(t, owner, key), key, wantValues)
			wantUsage.ValuesUsed--
			wantUsage.BytesUsed -= int64(len(removing[0]))
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Errorf("remove after lease loss usage %+v, want %+v", got, wantUsage)
			}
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
				removing = testkit.TopicStoreBulkValues(2)
				seed = testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], removing)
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
			wantUsage := e.usageTO(t, owner)
			nextCtx, cancel := context.WithTimeout(context.Background(), testkit.TopicPauseWaitDeadline)
			defer cancel()
			next, err := core.TopicRemove(nextCtx, e.fx.h.Store, e.rmRemoveReqTO(owner, key, removing[0]), core.WithTopicDeployment(e.d))
			rmWantRemoveTO(t, "the next remove", next, err, core.TopicOutcomeNotStored)
			wantValues := slices.DeleteFunc(stringsTS(seed), func(v string) bool { return v == string(removing[0]) })
			checkViewTS(t, "remove after cancellation", e.viewTS(t, owner, key), key, wantValues)
			wantUsage.ValuesUsed--
			wantUsage.BytesUsed -= int64(len(removing[0]))
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Errorf("remove after cancellation usage %+v, want %+v", got, wantUsage)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// The staged alias add: a permitted call whose checks exceed the read
// bound stages no values: it holds the owner's lease, reads in snapshots and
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
	return append(testkit.TopicAliasKeys(2), testkit.TopicAliasPlatypus)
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
}

var stAliasRoutesTS = []stAliasRouteTS{
	{"bounded inline", core.TopicPerCallItemLimit - 2, false, false},
	{"read-bound fallback", core.TopicPerCallItemLimit - 2, true, true},
}

// stAliasShapeTS is the items of a route's call to key, the outcomes they must
// get against a Topic of key alone, and the keys the call adds, in order.
func stAliasShapeTS(r stAliasRouteTS, key string) (items, outcomes, added []string) {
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
	if res.Outcomes != nil {
		t.Errorf("%s: result %+v, want the zero result", what, res)
	}
}

// TestTopicsStagedAliasAdd_ThresholdIsInvisible: a permitted alias add, inline
// or falling back to staging for its reads, gets the same
// outcomes (set at every supplied position), stores the new keys in call order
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
				if err != nil || !slices.Equal(res.Outcomes, outcomes) {
					t.Fatalf("alias add = (%d outcomes, %v), want %d outcomes", len(res.Outcomes), err, len(outcomes))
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
// checks refuse gets the same error on the inline and read-bound routes, in the
// error order of the tiers: the key cap by lowest position, the embedding bound,
// the conflict with another Topic's key, the storage cap. A refusal changes
// nothing, leaves no stage staging and no lease held. Both forms.
func TestTopicsStagedAliasAdd_RefusalsAreTheSameOnEveryRoute(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		for _, r := range stAliasRoutesTS {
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

// TestTopicsAlias_MissingTargetTakesNoLease: a permitted alias add to a
// key that is no live Topic's (of an owner with Topics, and of an owner with
// none) gives not_set at every supplied position, as the single
// transaction does, changes nothing and takes no stage or lease, so the
// owner's next write runs at once. Both forms.
func TestTopicsAlias_MissingTargetTakesNoLease(t *testing.T) {
	key, missing := testkit.TopicKeyPlaceholder, testkit.TopicAliasCapybara
	items := testkit.TopicAliasCallLimitCases().ItemAt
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
					e.stAliasWorldTS(t, owner, key, true)
					before = e.talSnap(t, owner, key)
				}
				abandoned, published := stagesTS(t, e, store.TopicStageAbandoned), stagesTS(t, e, store.TopicStagePublished)

				res, err := e.talAddCall(f, owner, missing, items)
				if err != nil || !slices.Equal(res.Outcomes, testkit.TopicOutcomes(core.TopicOutcomeNotSet, len(items))) {
					t.Fatalf("alias add to a missing Topic = (%+v, %v), want not_set at every supplied position", res, err)
				}
				if got := stagesTS(t, e, store.TopicStageAbandoned); got != abandoned {
					t.Errorf("abandoned stages = %d, want %d: missing targets take no lease", got, abandoned)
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
					if err != nil || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeSet}) {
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
// permitted read-bound staged alias add is held with its lease, get (by the new alias
// and by the display key), list and search show none of its keys and never
// wait; reads polled across the publish see either none of the keys or all of
// them (each read atomic on its own), and after it every read
// has all of them, search finding the Topic by the new alias's word.
func TestTopicsStagedAliasAdd_HeldStageIsInvisibleUntilPublishAllAtOnce(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, key := distinctPosterTE(t), testkit.TopicKeyPlaceholder
	e.stAliasWorldTS(t, owner, key, true)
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

	if call.err != nil || !slices.Equal(call.res.Outcomes, slices.Repeat([]string{core.TopicOutcomeSet}, len(aliases))) {
		t.Fatalf("staged alias add = (%+v, %v), want set at every position", call.res, call.err)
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
	e.stAliasWorldTS(t, owner, key, true)
	e.stAliasWorldTS(t, other, key, false)
	aliases, call, release := stAliasHeldTS(t, e, ctx, owner, key)

	freeCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
	freeReq := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
	freeReq.Owner, freeReq.OwnerSupplied = other, true
	free, err := core.TopicAliasAdd(freeCtx, e.fx.h.Store, freeReq, core.WithTopicDeployment(e.d))
	cancel()
	if err != nil || !slices.Equal(free.Outcomes, []string{core.TopicOutcomeSet}) {
		t.Fatalf("another owner's alias add while held = (%+v, %v), want set without waiting", free, err)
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
	if call.err != nil || len(call.res.Outcomes) != len(aliases) {
		t.Fatalf("staged alias add = (%+v, %v), want %d set outcomes", call.res, call.err, len(aliases))
	}
	if want := []string{core.TopicOutcomeStored}; valueWaiter.err != nil || !slices.Equal(valueWaiter.res.Outcomes, want) {
		t.Errorf("waiting value add = (%+v, %v), want outcomes %v for the value addressed through the published alias", valueWaiter.res, valueWaiter.err, want)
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
	if want := []string{core.TopicOutcomeSet, core.TopicOutcomeSet}; waiter.err != nil || !slices.Equal(waiter.res.Outcomes, want) {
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
			e.stAliasWorldTS(t, owner, key, true)
			before := e.talSnap(t, owner, key)
			_, call, release := stAliasHeldTS(t, e, ctx, owner, key)
			loss.cause(t, e, clock, owner)

			wantKeys := before.state.Written
			if loss.nextWrite {
				release()
				nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
				req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasCapybara)
				req.Owner, req.OwnerSupplied = owner, true
				between, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
				cancel()
				if err != nil || !slices.Equal(between.Outcomes, []string{core.TopicOutcomeSet}) {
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
			wantPublished := 0
			if loss.nextWrite {
				wantPublished = 1
			}
			if got := stagesTS(t, e, store.TopicStagePublished); got != wantPublished {
				t.Errorf("published stages = %d, want none", got)
			}
			nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
			defer cancel()
			req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
			req.Owner, req.OwnerSupplied = owner, true
			next, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
			if err != nil || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeSet}) {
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
			e.stAliasWorldTS(t, owner, key, true)
			before := e.talSnap(t, owner, key)
			var call *stAliasCallTS
			var release func()
			if where == "while held" {
				_, call, release = stAliasHeldTS(t, e, callCtx, owner, key)
			} else {
				var entered <-chan struct{}
				entered, release = stCheckHookTS(t)
				call = e.startAliasTS(callCtx, owner, key, stAliasHeldItemsTS())
				waitEnteredTS(t, entered)
			}
			abandoned := stagesTS(t, e, store.TopicStageAbandoned)

			cancelCall()
			call.wait(t, "the cancelled call")
			release()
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
			if err != nil || !slices.Equal(next.Outcomes, []string{core.TopicOutcomeSet}) {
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
			e.stAliasWorldTS(t, owner, key, true)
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
			if call.err != nil || len(call.res.Outcomes) != len(aliases) || !slices.Equal(call.res.Outcomes, testkit.TopicSetOutcomes(len(aliases))) {
				t.Fatalf("alias add after a long hold = (%+v, %v), want set at every position", call.res, call.err)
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

// TestTopicsStagedAliasAdd_TheFullKeySetAtTheBound: explicit bounded calls
// reach the unchanged maximum keyset and embedding bound. The original
// oversized call refuses, as does one more key after the full set is stored.
func TestTopicsStagedAliasAdd_TheFullKeySetAtTheBound(t *testing.T) {
	set := testkit.TopicAliasFullSetOf()
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e, _ := stEnvTS(t, 0)
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, set.Display, set.Value)
			before := e.talSnap(t, owner, set.Display)
			res, err := e.talAddCall(f, owner, set.Display, set.Aliases)
			assertAliasErrorTS(t, "oversized original", res, err, core.TopicAliasesOverItemLimitError(int64(len(set.Aliases))))
			e.talWantUnchanged(t, "oversized original", before, owner, set.Display)
			for _, batch := range set.Batches {
				e.talAdded(t, f, owner, set.Display, batch...)
			}
			state := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, set.Display)
			if !slices.Equal(state.Written, set.Keys) || state.Document != strings.Join(set.Keys, "\n") {
				t.Fatal("bounded calls did not retain full keyset")
			}
			before = e.talSnap(t, owner, set.Display)
			res, err = e.talAddCall(f, owner, set.Display, []string{set.Extra})
			assertAliasErrorTS(t, "one key past bound", res, err, core.TopicAliasesBoundError(set.OverSize))
			e.talWantUnchanged(t, "bound refusal", before, owner, set.Display)
			e.stAliasConsistentTS(t)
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
					expected := core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}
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
	if call.err != nil {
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
			into, from, merged := testkit.TopicMergeCollapseSet(testkit.TopicMergeAtLimit, 1)
			testkit.SeedTopicMergeValues(t, e.fx.h.Store, owner, into, from)
			e.rmSeedTO(t, owner, testkit.TopicStoreKeys[2].Written, []byte(testkit.TopicAddValueThird))
			first, release := stHeldMergeTS(t, e, ctx, owner)
			free, err := e.addCallTO(addFormsTO[0], other, testkit.TopicStoreKeys[1].Written, [][]byte{[]byte(testkit.TopicAddValueThird)})
			if err != nil {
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
				if !slices.Equal(got.Outcomes, []string{core.TopicOutcomeStored}) {
					t.Fatalf("add %+v", got)
				}
			case core.TopicRemoveResult:
				if !slices.Equal(got.Outcomes, []string{core.TopicOutcomeNotStored}) {
					t.Fatalf("remove %+v", got)
				}
			case core.TopicAliasAddResult:
				if !slices.Equal(got.Outcomes, []string{core.TopicOutcomeSet}) {
					t.Fatalf("alias %+v", got)
				}
			case core.TopicMergeResult:
				if got.Outcome != core.TopicOutcomeMerged || committedOfTS(e.rec.Records()[base:], store.TopicTxMergeEnd) == 0 {
					t.Fatalf("second merge did not complete deferred move %+v", got)
				}
			default:
				t.Fatalf("unexpected waiting result %T", result)
			}
			// State outcomes do not prove the waiting write took effect. Check
			// every surviving value and addressing key independently after it ran.
			keys := []string{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written}
			thirdKey := testkit.TopicStoreKeys[2].Written
			third := []byte(testkit.TopicAddValueThird)
			wantValues := slices.Clone(merged)
			wantUsage := rmUsageWantTO(keys[0], merged...)
			wantUsage.BytesUsed += int64(len(keys[1]) + len(thirdKey) + len(third))
			wantUsage.TopicsUsed++
			wantUsage.ValuesUsed++
			switch op {
			case "add":
				wantValues = append(wantValues, third)
				wantUsage.ValuesUsed++
				wantUsage.BytesUsed += int64(len(third))
			case "remove":
				wantValues = slices.DeleteFunc(wantValues, func(v []byte) bool { return string(v) == string(from[0]) })
				wantUsage.ValuesUsed--
				wantUsage.BytesUsed -= int64(len(from[0]))
			case "alias":
				keys = append(keys, testkit.TopicAliasPlatypus)
				wantUsage.BytesUsed += int64(len(testkit.TopicAliasPlatypus))
			case "merge into", "merge from":
				wantUsage.TopicsUsed--
				if op == "merge into" {
					keys = append(keys, thirdKey)
					wantValues = append(wantValues, third)
				} else {
					keys = append([]string{thirdKey}, keys...)
					wantValues = slices.Concat([][]byte{third}, wantValues)
				}
			}
			for _, key := range keys {
				if view := e.viewTS(t, owner, key); !view.found || !slices.Equal(view.values, stringsTS(wantValues)) {
					t.Errorf("waiting %s: get by %q has %d values, want all %d in order", op, key, len(view.values), len(wantValues))
				}
				if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, key).Written; !slices.Equal(got, keys) {
					t.Errorf("waiting %s: keys %q, want %q", op, got, keys)
				}
			}
			if op != "merge into" && op != "merge from" {
				view := e.viewTS(t, owner, thirdKey)
				if !view.found || !slices.Equal(view.values, []string{string(third)}) {
					t.Errorf("waiting %s changed the independent Topic: %+v", op, view)
				}
				if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, thirdKey).Written; !slices.Equal(got, []string{thirdKey}) {
					t.Errorf("independent Topic keys %q, want %q", got, thirdKey)
				}
			}
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Errorf("waiting %s: usage %+v, want %+v", op, got, wantUsage)
			}
			otherKey := testkit.TopicStoreKeys[1].Written
			checkViewTS(t, "other owner after waiting "+op, e.viewTS(t, other, otherKey), otherKey, []string{string(third)})
			if got, want := e.usageTO(t, other), rmUsageWantTO(otherKey, third); got != want {
				t.Errorf("other owner usage %+v, want %+v", got, want)
			}
			if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, other, otherKey).Written; !slices.Equal(got, []string{otherKey}) {
				t.Errorf("other owner keys %q, want %q", got, otherKey)
			}
			e.stAliasNoStageLeftTS(t, "after waiting "+op)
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
			wantKeys := []string{key}
			wantUsage := e.usageTO(t, owner)
			if where == "expired abandoned by next write" {
				clock.Step(e.fx.h.Store.TopicLeasePeriod())
				req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), key, testkit.TopicAliasPlatypus)
				nextCtx, nextCancel := readCtxTS()
				res, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d))
				nextCancel()
				if err != nil {
					t.Fatalf("next write %+v %v", res, err)
				}
				wantKeys = append(wantKeys, testkit.TopicAliasPlatypus)
				wantUsage.BytesUsed += int64(len(testkit.TopicAliasPlatypus))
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
			if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, key).Written; !slices.Equal(got, wantKeys) || e.usageTO(t, owner) != wantUsage {
				t.Fatalf("write abandoning merge: keys %q, want %q; usage %+v, want %+v", got, wantKeys, e.usageTO(t, owner), wantUsage)
			}
			req := testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), key, testkit.TopicAliasCapybara)
			nextCtx, nextCancel := readCtxTS()
			defer nextCancel()
			if next, err := core.TopicAliasAdd(nextCtx, e.fx.h.Store, req, core.WithTopicDeployment(e.d)); err != nil {
				t.Fatalf("write after abandonment %+v %v", next, err)
			}
			wantKeys = append(wantKeys, testkit.TopicAliasCapybara)
			wantUsage.BytesUsed += int64(len(testkit.TopicAliasCapybara))
			if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, key).Written; !slices.Equal(got, wantKeys) || e.usageTO(t, owner) != wantUsage {
				t.Errorf("write after merge abandonment: keys %q, want %q; usage %+v, want %+v", got, wantKeys, e.usageTO(t, owner), wantUsage)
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
			values := [][]byte{[]byte(testkit.TopicSemanticMeaning + testkit.TopicAddValueFirst), []byte(testkit.TopicSemanticMeaning + testkit.TopicAddValueSecond)}
			seed := testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, testkit.TopicStoreKeys[0], nil, values...)
			pause := testkit.SetTopicPause(t)
			release := func() { testkit.ReleaseTopicPause(t, pause) }
			call := e.startTS(context.Background(), owner, testkit.TopicStoreKeys[0].Written, values)
			e.waitHeldTS(t, owner, int64(len(seed)+len(values)+1))
			defer release()
			searchEnv := &searchEnvTQ{addEnvTO: e, owner: owner}
			read := func(mode string) int64 {
				t.Helper()
				ctx, cancel := readCtxTS()
				defer cancel()
				req := reqTQ(owner, testkit.TopicSemanticMeaning, modeTQ(mode), pagingTQ(int64(len(values)+1), int64(len(values)+1)))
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
				n := *res.NotYetSearchable - int64(len(seed))
				if n != 0 && n != int64(len(values)) {
					t.Fatalf("partial staged count %d of %d", n, len(values))
				}
				staged := 0
				for _, row := range res.Results {
					if slices.Contains(stringsTS(values), row.Value) {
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

// A permitted add can stage only against an existing Topic. These cases use
// two absent requested values whose collision buckets exceed one read snapshot.
func TestTopicsStaging_ReadBoundAddLifecycle(t *testing.T) {
	for _, where := range []string{"publish", "cancel at publish", "cancel in checks", "renew at publish", "renew in checks"} {
		t.Run(where, func(t *testing.T) {
			e, clock := stEnvTS(t, testkit.TopicStoreShortLeasePeriod)
			owner := testkit.TopicUsageBotOne.Owner
			key := testkit.TopicStoreKeys[0]
			vals := testkit.TopicStoreBulkValues(2)
			seed := testkit.SeedTopicReadBoundSplit(t, e.fx.h.Store, owner, key, nil, vals...)
			before := e.viewTS(t, owner, key.Written)
			status := e.statusTS(t, owner)
			if want := stFiguresOfTS(rmUsageWantTO(key.Written, seed...)); status != want {
				t.Fatalf("seed status = %+v, want %+v", status, want)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var release func()
			var entered <-chan struct{}
			checks := strings.Contains(where, "checks")
			if checks {
				entered, release = stCheckHookTS(t)
			} else {
				pause := testkit.SetTopicPause(t)
				release = func() { testkit.ReleaseTopicPause(t, pause) }
			}
			defer release()
			call := e.startTS(ctx, owner, key.Written, vals)
			if checks {
				waitEnteredTS(t, entered)
			} else {
				e.waitHeldTS(t, owner, int64(len(seed)+len(vals)))
			}
			if !reflect.DeepEqual(e.viewTS(t, owner, key.Written), before) || e.statusTS(t, owner) != status {
				t.Fatal("held add changed get/list/owners/usage/status")
			}
			if call.finished() || !testkit.TopicStagedWrite(t, e.fx.h.StateDir) || !testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, clock.Now(), 0) {
				t.Fatal("add did not hold a real stage and lease")
			}
			if strings.HasPrefix(where, "cancel") {
				cancel()
				call.wait(t, "cancelled add")
				assertAddErrorTO(t, "cancelled", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
				if !reflect.DeepEqual(e.viewTS(t, owner, key.Written), before) || e.statusTS(t, owner) != status {
					t.Fatal("abandoned add changed visible state")
				}
				if stagesTS(t, e, store.TopicStageAbandoned) != 1 || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, clock.Now(), 0) {
					t.Fatal("cancel did not abandon and release")
				}
				return
			}
			if strings.HasPrefix(where, "renew") {
				// Move the store clock past the initial expiry; the real renewal loop
				// must renew on that clock before the holder is allowed to publish.
				period := e.fx.h.Store.TopicLeasePeriod()
				horizon := clock.Now().Add(period + period/4)
				clock.Step(period / 2)
				testkit.WaitTopicCondition(t, "renewed lease beyond original expiry", func() (bool, string) {
					ok := testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, horizon, period)
					return ok, fmt.Sprint(ok)
				})
			}
			if where == "publish" {
				after := stFiguresOfTS(rmUsageWantTO(key.Written, slices.Concat(seed, vals)...))
				ready, stop, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				go func() {
					first := true
					for {
						figures, err := e.statusErrTS(owner)
						if err != nil {
							done <- err
							return
						}
						// Owner and admin are independent snapshots. Each must
						// show its complete old or new figures, never a partial add.
						if figures.owner != status.owner && figures.owner != after.owner {
							done <- fmt.Errorf("partial owner status %+v, want %+v or %+v", figures.owner, status.owner, after.owner)
							return
						}
						if figures.admin != status.admin && figures.admin != after.admin {
							done <- fmt.Errorf("partial admin status %+v, want %+v or %+v", figures.admin, status.admin, after.admin)
							return
						}
						if first {
							close(ready)
							first = false
						}
						select {
						case <-stop:
							done <- nil
							return
						default:
						}
					}
				}()
				defer func() {
					close(stop)
					if err := <-done; err != nil {
						t.Errorf("status across staged publish: %v", err)
					}
				}()
				waitEnteredTS(t, ready)
			}
			release()
			call.wait(t, "published add")
			if call.err != nil || !slices.Equal(call.res.Outcomes, testkit.TopicStoredOutcomes(len(vals))) {
				t.Fatalf("add %+v %v", call.res, call.err)
			}
			checkViewTS(t, "published", e.viewTS(t, owner, key.Written), key.Written, stringsTS(slices.Concat(seed, vals)))
			if got, want := e.statusTS(t, owner), stFiguresOfTS(rmUsageWantTO(key.Written, slices.Concat(seed, vals)...)); got != want {
				t.Fatalf("published status = %+v, want %+v", got, want)
			}
			if testkit.TopicStagedWrite(t, e.fx.h.StateDir) || testkit.TopicLeaseUnexpired(t, e.fx.h.StateDir, clock.Now(), 0) {
				t.Fatal("published add retained stage/lease")
			}
		})
	}
}

func TestTopicsStaging_ReadBoundAddLeaseLoss(t *testing.T) {
	for _, loss := range stLossesTS {
		t.Run(loss.name, func(t *testing.T) {
			e, clock := stEnvTS(t, 0)
			owner, key, vals, call, release := stPausedTS(t, e, context.Background())
			defer release()
			before := e.viewTS(t, owner, key)
			wantUsage := e.usageTO(t, owner)
			loss.cause(t, e, clock, owner)
			if loss.nextWrite {
				extra := stSeedTS(100, 1)
				res, err := core.TopicAdd(context.Background(), e.fx.h.Store, e.adminReqTO(owner, key, extra...), core.WithTopicDeployment(e.d))
				if err != nil || !slices.Equal(res.Outcomes, testkit.TopicStoredOutcomes(1)) {
					t.Fatalf("waiting add %+v %v", res, err)
				}
				checkViewTS(t, "write abandoning held add", e.viewTS(t, owner, key), key, slices.Concat(before.values, stringsTS(extra)))
				wantUsage.ValuesUsed++
				wantUsage.BytesUsed += int64(len(extra[0]))
				before = e.viewTS(t, owner, key)
			}
			release()
			call.wait(t, "lost lease")
			assertAddErrorTO(t, "lost lease", call.res, call.err, core.ErrTopicDatabaseUnavailable, nil)
			if !reflect.DeepEqual(e.viewTS(t, owner, key), before) {
				t.Fatal("lost stage published values")
			}
			next, err := core.TopicAdd(context.Background(), e.fx.h.Store, e.adminReqTO(owner, key, vals...), core.WithTopicDeployment(e.d))
			if err != nil || !slices.Equal(next.Outcomes, testkit.TopicStoredOutcomes(len(vals))) {
				t.Fatalf("retry %+v %v", next, err)
			}
			checkViewTS(t, "retry after add lease loss", e.viewTS(t, owner, key), key, slices.Concat(before.values, stringsTS(vals)))
			wantUsage.ValuesUsed += int64(len(vals))
			for _, v := range vals {
				wantUsage.BytesUsed += int64(len(v))
			}
			if got := e.usageTO(t, owner); got != wantUsage {
				t.Errorf("retry usage %+v, want %+v", got, wantUsage)
			}
		})
	}
}

func TestTopicsStaging_ReadBoundAddSerializesOwner(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	ctx := context.Background()
	owner, key, vals, call, release := stPausedTS(t, e, ctx)
	defer release()
	before := e.viewTS(t, owner, key)
	other := distinctPosterTE(t)
	otherValues := stSeedTS(100, 1)
	free := e.startTS(ctx, other, key, otherValues)
	free.wait(t, "other owner")
	if free.err != nil {
		t.Fatalf("other owner %+v %v", free.res, free.err)
	}
	base := e.rolledBackTS()
	extra := stSeedTS(200, 1)
	waiter := e.startTS(ctx, owner, key, [][]byte{vals[0], extra[0]})
	testkit.WaitTopicCondition(t, "same-owner write polls held lease", func() (bool, string) { n := e.rolledBackTS(); return n > base, fmt.Sprint(n) })
	if waiter.finished() || !reflect.DeepEqual(e.viewTS(t, owner, key), before) {
		t.Fatal("waiting write escaped lease")
	}
	release()
	call.wait(t, "held add")
	waiter.wait(t, "waiting add")
	if call.err != nil || waiter.err != nil || !slices.Equal(waiter.res.Outcomes, []string{core.TopicOutcomeStored, core.TopicOutcomeStored}) {
		t.Fatalf("held %v waiting %+v %v", call.err, waiter.res, waiter.err)
	}
	want := slices.Concat(before.values, stringsTS(vals), stringsTS(extra))
	checkViewTS(t, "holder and waiter published", e.viewTS(t, owner, key), key, want)
	wantUsage := rmUsageWantTO(key)
	wantUsage.ValuesUsed = int64(len(want))
	for _, v := range want {
		wantUsage.BytesUsed += int64(len(v))
	}
	if got := e.usageTO(t, owner); got != wantUsage {
		t.Errorf("holder and waiter usage %+v, want %+v", got, wantUsage)
	}
	checkViewTS(t, "other owner persisted", e.viewTS(t, other, key), key, stringsTS(otherValues))
	if got, want := e.usageTO(t, other), rmUsageWantTO(key, otherValues...); got != want {
		t.Errorf("other owner usage %+v, want %+v", got, want)
	}
	for _, heldOwner := range []string{owner, other} {
		if got := testkit.ReadTopicKeyState(t, e.fx.h.Store, heldOwner, key).Written; !slices.Equal(got, []string{key}) {
			t.Errorf("published keys %q, want %q", got, key)
		}
	}
	e.stAliasNoStageLeftTS(t, "after waiting add")
}

// A cursor opened on the existing Topic before publish still walks every
// original value once, followed by the newly published values in call order.
func TestTopicsStaging_ReadBoundGetChainAcrossPublish(t *testing.T) {
	e, _ := stEnvTS(t, 0)
	owner, key, values, call, release := stPausedTS(t, e, context.Background())
	defer release()
	before := e.viewTS(t, owner, key).values
	pg := stFullTS()
	pg.K = 1
	first, err := e.getPageTS(owner, key, pg)
	if err != nil || len(first.Results) != 1 || !first.HasMore {
		t.Fatalf("first page %+v %v", first, err)
	}
	got := []string{first.Results[0].Value}
	cursor := first.Cursor
	release()
	call.wait(t, "cursor publish")
	if call.err != nil {
		t.Fatal(call.err)
	}
	for cursor != "" {
		page, err := e.getPageTS(owner, key, core.TopicPageParams{Cursor: cursor, CursorSupplied: true})
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range page.Results {
			got = append(got, row.Value)
		}
		if !page.HasMore {
			break
		}
		cursor = page.Cursor
	}
	if want := append(slices.Clone(before), stringsTS(values)...); !slices.Equal(got, want) {
		t.Fatalf("cursor read %d values, want %d without loss or repeats", len(got), len(want))
	}
}
