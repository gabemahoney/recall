package store_test

// Scope: the Topic owner write lease (Epic 6a; SR-8.3 part, SR-2.3, SR-17.3
// and SR-17.4 parts, Resolution 53) in topic_lease.go: take with its stage,
// renew, confirm, release, check and abandon, the lease read, the
// RECALL_TOPIC_LEASE_TTL_MS seam, and the read-only state readers of
// testkit/topic_state.go.
//
// Covered: a take (stage, holder, expiry, the owner and its indexes
// created, bookkeeping only); a second taker refused with nothing changed;
// another owner's take, renew, confirm and release unaffected and never
// waiting on the first owner's lease; renewal; confirmation against each
// way a lease is lost; release; the expiry rule at both sides of each of
// its boundaries, read by every consumer of the rule; abandonment (the next
// taker, a check, every stage kind, an add's staged Topic and its key row,
// an unexpired lease never abandoned, owner scoping); two handles on one
// state directory; the readers while another connection holds the write
// lock and on a directory with no database; and the seam (the period and
// both derived intervals, each invalid form, read once per store); and the
// expired-lease sweep function (SweepExpiredTopicLeases, Epic 8): every
// expired lease across owners abandoned, including one recorded more than
// two periods ahead, an add's Topic recorded deleted and its key freed,
// unexpired leases and a lease renewed after the snapshot left alone, one
// spaced transaction per abandoned owner, nothing written when none is
// expired, and a cancelled context abandoning nothing.
//
// Not here: the staged-write flow and waiting writers (Epic 6b), the sweep's
// schedule (internal/worker), the owner indexes' details (topics_test.go),
// the statements' plans (schema_plan_test.go).
//
// Time moves only on the store's Clock (tpFakeTime): there is no real wait.
// Boundaries are probed through unspaced reads and seeding-kind
// transactions, so the batch spacing never moves the clock under a probe.
// Periods come from the store's constants and testkit.

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	tlTopicStaged  = "staged"
	tlTopicDeleted = "deleted"
)

var tlAllKinds = []store.TopicStageKind{
	store.TopicStageAdd, store.TopicStageRemove, store.TopicStageMerge, store.TopicStageAliasAdd,
}

// tlOpen opens a recorded store on a fresh state directory with a fake
// clock and waits, and returns the directory.
func tlOpen(t *testing.T) (string, *store.Store, *testkit.TopicTxRecorder, *tpFakeTime) {
	t.Helper()
	dir := t.TempDir()
	s, rec, clock := tpTimedIn(t, dir)
	return dir, s, rec, clock
}

// tlTake takes owner's lease or fails the test.
func tlTake(t *testing.T, s *store.Store, owner string, kind store.TopicStageKind) store.TopicLease {
	t.Helper()
	lease, err := s.TakeTopicLease(context.Background(), owner, kind)
	if err != nil {
		t.Fatalf("take lease: %v", err)
	}
	return lease
}

// tlSeedTx runs fn in one unspaced transaction (the seeding kind), so a
// probe never moves the clock.
func tlSeedTx(s *store.Store, fn func(*store.TopicTx) error) error {
	_, err := s.RunTopicTx(context.Background(), store.TopicTxSeeding, fn)
	return err
}

func tlConfirm(s *store.Store, lease store.TopicLease) error {
	return tlSeedTx(s, func(x *store.TopicTx) error { return s.ConfirmTopicLease(context.Background(), x, lease) })
}

func tlConfirmAndRenew(s *store.Store, lease store.TopicLease) error {
	return tlSeedTx(s, func(x *store.TopicTx) error { return s.ConfirmAndRenewTopicLease(context.Background(), x, lease) })
}

// tlCheck runs a lease check in one seeding transaction.
func tlCheck(t *testing.T, s *store.Store, ownerID int64) store.TopicLeaseState {
	t.Helper()
	var state store.TopicLeaseState
	err := tlSeedTx(s, func(x *store.TopicTx) error {
		var err error
		state, err = s.CheckTopicLease(context.Background(), x, ownerID)
		return err
	})
	if err != nil {
		t.Fatalf("check lease: %v", err)
	}
	return state
}

// tlLeaseRow returns the owner's recorded holder and expiry.
func tlLeaseRow(t *testing.T, s *store.Store, owner string) (holder, expiry sql.NullInt64) {
	t.Helper()
	rec, found, err := s.LookupTopicOwner(context.Background(), owner)
	if err != nil || !found {
		t.Fatalf("owner record lookup: found %v, err %v", found, err)
	}
	return rec.LeaseStageID, rec.LeaseExpiresMs
}

// tlWantLease fails unless owner's lease row names holder and expires at
// expiryMs.
func tlWantLease(t *testing.T, s *store.Store, owner string, holder int64, expiryMs int64) {
	t.Helper()
	h, e := tlLeaseRow(t, s, owner)
	if !h.Valid || h.Int64 != holder || !e.Valid || e.Int64 != expiryMs {
		t.Errorf("lease row holder %v, expiry %v; want holder %d, expiry %d", h, e, holder, expiryMs)
	}
}

// tlWantNoLease fails unless owner's lease row is empty.
func tlWantNoLease(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	if h, e := tlLeaseRow(t, s, owner); h.Valid || e.Valid {
		t.Errorf("lease row holder %v, expiry %v; want none", h, e)
	}
}

// tlExpiryAfter is the expiry recorded for a take or renewal at now.
func tlExpiryAfter(now time.Time, period time.Duration) int64 { return now.Add(period).UnixMilli() }

// tlStageState returns the stored state of a stage.
func tlStageState(t *testing.T, db *sql.DB, stageID int64) store.TopicStageState {
	t.Helper()
	var state store.TopicStageState
	if err := db.QueryRow(`SELECT state FROM topic_stages WHERE stage_id = ?`, stageID).Scan(&state); err != nil {
		t.Fatalf("stage %d state: %v", stageID, err)
	}
	return state
}

// tlTopicState returns the stored state of a Topic.
func tlTopicState(t *testing.T, db *sql.DB, topicID int64) string {
	t.Helper()
	var state string
	if err := db.QueryRow(`SELECT state FROM topics WHERE topic_id = ?`, topicID).Scan(&state); err != nil {
		t.Fatalf("topic %d state: %v", topicID, err)
	}
	return state
}

func tlKeyRows(t *testing.T, db *sql.DB, topicID int64) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COUNT(*) FROM topic_keys WHERE topic_id = ?`, topicID)
}

func tlStageCount(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	return tpInt(t, db, `SELECT COUNT(*) FROM topic_stages`)
}

// tlStageTopic stages a Topic with the placeholder key on lease's stage.
func tlStageTopic(t *testing.T, s *store.Store, lease store.TopicLease) int64 {
	t.Helper()
	id, err := s.StageTopicForAdd(context.Background(), lease, tpKeyOne)
	if err != nil {
		t.Fatalf("stage a topic for the add: %v", err)
	}
	return id
}

// tlWantStages fails unless testkit's stage reader reports exactly want.
func tlWantStages(t *testing.T, dir string, want ...store.TopicStageRecord) {
	t.Helper()
	if got := testkit.TopicStageStates(t, dir); !slices.Equal(got, want) {
		t.Errorf("stage states %+v, want %+v", got, want)
	}
}

// tlLast returns the handle's latest transaction record.
func tlLast(t *testing.T, rec *testkit.TopicTxRecorder) store.TopicTxStats {
	t.Helper()
	recs := rec.Records()
	if len(recs) == 0 {
		t.Fatal("no transaction records")
	}
	return recs[len(recs)-1]
}

// ---------------------------------------------------------------------
// Take
// ---------------------------------------------------------------------

func TestTopicLease_TakeRecordsStageHolderAndExpiry(t *testing.T) {
	for _, kind := range tlAllKinds {
		t.Run(string(kind), func(t *testing.T) {
			dir, s, rec, clock := tlOpen(t)
			if _, found, _ := s.LookupTopicOwner(context.Background(), tpOwnerA); found {
				t.Fatal("the owner has a record before the take")
			}
			lease := tlTake(t, s, tpOwnerA, kind)

			// The owner record and its two indexes were created in the take.
			if len(tpIndexTables(t, s.DB())) != 2 {
				t.Errorf("index tables %v, want the new owner's pair", tpIndexTables(t, s.DB()))
			}
			if got := store.TopicLeaseOwnerID(lease); got != tpOwnerID(t, s, tpOwnerA) {
				t.Errorf("the token names owner %d, want %d", got, tpOwnerID(t, s, tpOwnerA))
			}
			tlWantLease(t, s, tpOwnerA, lease.StageID(), tlExpiryAfter(clock.Now(), store.TopicLeasePeriod))
			tlWantStages(t, dir, store.TopicStageRecord{StageID: lease.StageID(), Kind: kind, State: store.TopicStageStaging})
			if !testkit.TopicStagedWrite(t, dir) || !testkit.TopicLeaseUnexpired(t, dir, clock.Now(), 0) {
				t.Error("topic_state does not report a staged write and an unexpired lease")
			}
			if got, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || got != store.TopicLeaseHeld {
				t.Errorf("lease read %q, %v; want held", got, err)
			}

			// A spaced lease-kind batch, all bookkeeping: outside the row budget.
			last := tlLast(t, rec)
			if last.Kind != store.TopicTxLease || !last.Batch || !last.Committed || last.BudgetRows() != 0 {
				t.Errorf("record %+v, want a committed lease batch with no budgeted rows", last)
			}
		})
	}
}

func TestTopicLease_TakeRefusesAnUnknownKind(t *testing.T) {
	_, s, _, _ := tlOpen(t)
	_, err := s.TakeTopicLease(context.Background(), tpOwnerA, store.TopicStageKind(""))
	if err == nil || errors.Is(err, store.ErrTopicLeaseHeld) {
		t.Errorf("err %v, want a refusal of the kind", err)
	}
	if _, found, _ := s.LookupTopicOwner(context.Background(), tpOwnerA); found || tlStageCount(t, s.DB()) != 0 {
		t.Error("a refused kind created an owner or a stage")
	}
}

func TestTopicLease_SecondTakerFindsItHeldAndNothingChanges(t *testing.T) {
	dir, s, rec, clock := tlOpen(t)
	first := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	topicID := tlStageTopic(t, s, first)
	_, expiryBefore := tlLeaseRow(t, s, tpOwnerA)

	got, err := s.TakeTopicLease(context.Background(), tpOwnerA, store.TopicStageRemove)
	if !errors.Is(err, store.ErrTopicLeaseHeld) || got != (store.TopicLease{}) {
		t.Fatalf("second take: lease %+v, err %v; want the zero lease and ErrTopicLeaseHeld", got, err)
	}
	if last := tlLast(t, rec); last.Kind != store.TopicTxLease || last.Committed {
		t.Errorf("record %+v, want the lease take rolled back", last)
	}
	tlWantLease(t, s, tpOwnerA, first.StageID(), expiryBefore.Int64)
	if tlStageCount(t, s.DB()) != 1 || tlTopicState(t, s.DB(), topicID) != tlTopicStaged || tlKeyRows(t, s.DB(), topicID) == 0 {
		t.Error("a refused take changed a stage, the staged Topic or its key row")
	}
	tlWantStages(t, dir, store.TopicStageRecord{StageID: first.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
	if got, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || got != store.TopicLeaseHeld {
		t.Errorf("lease read %q, %v; want held", got, err)
	}
	_ = clock
}

func TestTopicLease_AnotherOwnerNeverWaitsOnIt(t *testing.T) {
	ctx := context.Background()
	_, s, rec, clock := tlOpen(t)
	a := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	_, aExpiry := tlLeaseRow(t, s, tpOwnerA)

	// A take under the other owner proceeds: the only wait is the batch
	// spacing every batch keeps, never the first owner's lease.
	b := tlTake(t, s, tpOwnerB, store.TopicStageAdd)
	if want := []time.Duration{store.TopicBatchSpacing}; !slices.Equal(clock.Waits(), want) {
		t.Errorf("waits %v, want only the spacing %v", clock.Waits(), want)
	}
	if err := s.RenewTopicLease(ctx, b); err != nil {
		t.Errorf("renew under the other owner: %v", err)
	}
	if err := tlConfirm(s, b); err != nil {
		t.Errorf("confirm under the other owner: %v", err)
	}
	if err := s.ReleaseTopicLease(ctx, b); err != nil {
		t.Errorf("release under the other owner: %v", err)
	}
	tlWantNoLease(t, s, tpOwnerB)
	tlWantLease(t, s, tpOwnerA, a.StageID(), aExpiry.Int64)
	if got, err := s.ReadTopicLease(ctx, tpOwnerA); err != nil || got != store.TopicLeaseHeld {
		t.Errorf("first owner's lease read %q, %v; want still held", got, err)
	}
	if err := testkit.CheckTopicTxSpacing(rec.Records()); err != nil {
		t.Errorf("spacing check: %v", err)
	}
}

// ---------------------------------------------------------------------
// Renew, confirm and release
// ---------------------------------------------------------------------

func TestTopicLease_RenewMovesTheExpiryAndOnlyTheHolderMay(t *testing.T) {
	ctx := context.Background()
	t.Run("the holder's renewal is one period after now", func(t *testing.T) {
		_, s, rec, clock := tlOpen(t)
		lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		taken := clock.Now()
		clock.Advance(store.TopicLeasePeriod / 2)
		if err := s.RenewTopicLease(ctx, lease); err != nil {
			t.Fatalf("renew: %v", err)
		}
		renewed := clock.Now()
		tlWantLease(t, s, tpOwnerA, lease.StageID(), tlExpiryAfter(renewed, store.TopicLeasePeriod))
		if last := tlLast(t, rec); last.Kind != store.TopicTxRenewal || !last.Batch || !last.Committed {
			t.Errorf("record %+v, want a committed renewal batch", last)
		}
		// The lease outlives its first expiry, and ends one period after the
		// last renewal, with both sides of that boundary.
		for _, tc := range []struct {
			name string
			at   time.Time
			want store.TopicLeaseState
		}{
			{"past the first expiry, inside the renewed one", taken.Add(store.TopicLeasePeriod), store.TopicLeaseHeld},
			{"a millisecond before the renewed expiry", renewed.Add(store.TopicLeasePeriod - time.Millisecond), store.TopicLeaseHeld},
			{"at the renewed expiry", renewed.Add(store.TopicLeasePeriod), store.TopicLeaseExpired},
		} {
			clock.Set(tc.at)
			if got, err := s.ReadTopicLease(ctx, tpOwnerA); err != nil || got != tc.want {
				t.Errorf("%s: lease read %q, %v; want %q", tc.name, got, err, tc.want)
			}
		}
	})
	t.Run("a non-holder cannot renew", func(t *testing.T) {
		_, s, _, _ := tlOpen(t)
		old := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		if err := s.ReleaseTopicLease(ctx, old); err != nil {
			t.Fatalf("release: %v", err)
		}
		current := tlTake(t, s, tpOwnerA, store.TopicStageRemove)
		_, expiry := tlLeaseRow(t, s, tpOwnerA)
		if err := s.RenewTopicLease(ctx, old); !errors.Is(err, store.ErrTopicLeaseLost) {
			t.Errorf("renew by a former holder: %v, want ErrTopicLeaseLost", err)
		}
		tlWantLease(t, s, tpOwnerA, current.StageID(), expiry.Int64)
	})
}

func TestTopicLease_ConfirmAndConfirmAndRenewAgainstEachLoss(t *testing.T) {
	clearIt := func(s *store.Store, l store.TopicLease) {
		if err := tlSeedTx(s, func(x *store.TopicTx) error { return store.ClearTopicLease(context.Background(), x, l) }); err != nil {
			t.Fatalf("clear lease: %v", err)
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, s *store.Store, clock *tpFakeTime) store.TopicLease // returns the confirmed lease
		lost  bool
	}{
		{"the holder of an unexpired lease with a staging stage", func(t *testing.T, s *store.Store, _ *tpFakeTime) store.TopicLease {
			return tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		}, false},
		{"expired", func(t *testing.T, s *store.Store, clock *tpFakeTime) store.TopicLease {
			l := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			clock.Advance(store.TopicLeasePeriod)
			return l
		}, true},
		{"cleared", func(t *testing.T, s *store.Store, _ *tpFakeTime) store.TopicLease {
			l := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			clearIt(s, l)
			return l
		}, true},
		{"passed to another write", func(t *testing.T, s *store.Store, _ *tpFakeTime) store.TopicLease {
			l := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			clearIt(s, l)
			tlTake(t, s, tpOwnerA, store.TopicStageRemove)
			return l
		}, true},
		{"stage abandoned while the lease is still held", func(t *testing.T, s *store.Store, _ *tpFakeTime) store.TopicLease {
			l := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			if _, err := s.DB().Exec(`UPDATE topic_stages SET state = ? WHERE stage_id = ?`, store.TopicStageAbandoned, l.StageID()); err != nil {
				t.Fatalf("abandon the stage: %v", err)
			}
			return l
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, s, _, clock := tlOpen(t)
			lease := tc.setup(t, s, clock)
			holderBefore, expiryBefore := tlLeaseRow(t, s, tpOwnerA)

			err := tlConfirm(s, lease)
			if tc.lost != errors.Is(err, store.ErrTopicLeaseLost) || (!tc.lost && err != nil) {
				t.Errorf("confirm: %v, want lost=%v", err, tc.lost)
			}
			// Confirming changes nothing.
			if h, e := tlLeaseRow(t, s, tpOwnerA); h != holderBefore || e != expiryBefore {
				t.Errorf("confirm changed the lease row: %v %v to %v %v", holderBefore, expiryBefore, h, e)
			}

			err = tlConfirmAndRenew(s, lease)
			if tc.lost != errors.Is(err, store.ErrTopicLeaseLost) || (!tc.lost && err != nil) {
				t.Errorf("confirm and renew: %v, want lost=%v", err, tc.lost)
			}
			h, e := tlLeaseRow(t, s, tpOwnerA)
			if tc.lost && (h != holderBefore || e != expiryBefore) {
				t.Errorf("a lost confirm-and-renew changed the lease row: %v %v to %v %v", holderBefore, expiryBefore, h, e)
			}
			if !tc.lost && e.Int64 != tlExpiryAfter(clock.Now(), store.TopicLeasePeriod) {
				t.Errorf("confirm and renew left expiry %d, want one period after now", e.Int64)
			}
		})
	}
}

func TestTopicLease_ReleaseClearsTheLeaseAndAbandonsTheStage(t *testing.T) {
	ctx := context.Background()
	t.Run("the holder's release", func(t *testing.T) {
		dir, s, rec, clock := tlOpen(t)
		lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		topicID := tlStageTopic(t, s, lease)
		if err := s.ReleaseTopicLease(ctx, lease); err != nil {
			t.Fatalf("release: %v", err)
		}
		tlWantNoLease(t, s, tpOwnerA)
		tlWantStages(t, dir, store.TopicStageRecord{StageID: lease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageAbandoned})
		if testkit.TopicStagedWrite(t, dir) || testkit.TopicLeaseUnexpired(t, dir, clock.Now(), 0) {
			t.Error("topic_state still reports a staged write or a lease")
		}
		// The release is its own unspaced transaction within the row budget.
		if last := tlLast(t, rec); last.Kind != store.TopicTxRelease || last.Batch || !last.Committed || last.BudgetRows() > store.TopicRowBudget {
			t.Errorf("record %+v, want a committed unspaced release within the row budget", last)
		}
		// Like an expiry abandonment, it deletes the add's staged Topic and
		// frees its key.
		if got := tlTopicState(t, s.DB(), topicID); got != tlTopicDeleted {
			t.Errorf("topic state %q after the release, want deleted", got)
		}
		if got := tlKeyRows(t, s.DB(), topicID); got != 0 {
			t.Errorf("%d key rows after the release, want 0", got)
		}
		if got, err := s.ReadTopicLease(ctx, tpOwnerA); err != nil || got != store.TopicLeaseFree {
			t.Errorf("lease read %q, %v; want free", got, err)
		}
		// A take succeeds at once, and the freed key can be staged again.
		next := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		if next.StageID() == lease.StageID() {
			t.Error("a new stage reused the released stage's id")
		}
		if _, err := s.StageTopicForAdd(ctx, next, tpKeyOne); err != nil {
			t.Errorf("staging the released add's key again: %v", err)
		}
	})
	t.Run("a release of a non-add kind leaves its Topics alone", func(t *testing.T) {
		for _, kind := range []store.TopicStageKind{store.TopicStageRemove, store.TopicStageMerge, store.TopicStageAliasAdd} {
			dir, s, _, _ := tlOpen(t)
			lease := tlTake(t, s, tpOwnerA, kind)
			topicID := tlStageTopic(t, s, lease)
			if err := s.ReleaseTopicLease(ctx, lease); err != nil {
				t.Fatalf("%s: release: %v", kind, err)
			}
			tlWantNoLease(t, s, tpOwnerA)
			tlWantStages(t, dir, store.TopicStageRecord{StageID: lease.StageID(), Kind: kind, State: store.TopicStageAbandoned})
			if got := tlTopicState(t, s.DB(), topicID); got != tlTopicStaged {
				t.Errorf("%s: topic state %q after the release, want staged", kind, got)
			}
			if got := tlKeyRows(t, s.DB(), topicID); got != 1 {
				t.Errorf("%s: %d key rows after the release, want 1", kind, got)
			}
		}
	})
	t.Run("a holder that lost its lease releases without error and changes nothing", func(t *testing.T) {
		_, s, _, clock := tlOpen(t)
		old := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		clock.Advance(store.TopicLeasePeriod)
		current := tlTake(t, s, tpOwnerA, store.TopicStageAdd) // abandons the old lease
		currentTopic := tlStageTopic(t, s, current)
		_, expiry := tlLeaseRow(t, s, tpOwnerA)
		if err := s.ReleaseTopicLease(ctx, old); err != nil {
			t.Fatalf("release by the old holder: %v", err)
		}
		tlWantLease(t, s, tpOwnerA, current.StageID(), expiry.Int64)
		if tlStageState(t, s.DB(), current.StageID()) != store.TopicStageStaging {
			t.Error("the old holder's release abandoned the new stage")
		}
		if got := tlTopicState(t, s.DB(), currentTopic); got != tlTopicStaged {
			t.Errorf("the new holder's Topic is %q after the old holder's release, want staged", got)
		}
		if got := tlKeyRows(t, s.DB(), currentTopic); got != 1 {
			t.Errorf("the new holder's Topic has %d key rows after the old holder's release, want 1", got)
		}
	})
}

// ---------------------------------------------------------------------
// Expiry
// ---------------------------------------------------------------------

// TestTopicLease_ExpiryRuleAtItsBoundaries probes one rule through every
// consumer of it: the lease read, the confirm, the testkit reader and the
// check. The recorded expiry is one period after the take; "ahead" is how
// far past now it stands when the clock was stepped back.
func TestTopicLease_ExpiryRuleAtItsBoundaries(t *testing.T) {
	period := store.TopicLeasePeriod
	for _, tc := range []struct {
		name string
		at   time.Duration // the clock's offset from the take
		want store.TopicLeaseState
	}{
		{"unchanged", 0, store.TopicLeaseHeld},
		{"a millisecond before one period", period - time.Millisecond, store.TopicLeaseHeld},
		{"exactly one period", period, store.TopicLeaseExpired},
		{"a millisecond past one period", period + time.Millisecond, store.TopicLeaseExpired},
		{"stepped far forward", 10 * period, store.TopicLeaseExpired},
		{"stepped back until the expiry is exactly two periods ahead", -period, store.TopicLeaseHeld},
		{"stepped back until the expiry is a millisecond more than two periods ahead", -period - time.Millisecond, store.TopicLeaseExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, s, _, clock := tlOpen(t)
			taken := clock.Now()
			lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			now := taken.Add(tc.at)
			clock.Set(now)
			held := tc.want == store.TopicLeaseHeld

			if got, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || got != tc.want {
				t.Errorf("lease read %q, %v; want %q", got, err, tc.want)
			}
			if got := testkit.TopicLeaseUnexpired(t, dir, now, period); got != held {
				t.Errorf("topic_state reports an unexpired lease: %v, want %v", got, held)
			}
			if err := tlConfirm(s, lease); held != (err == nil) || (!held && !errors.Is(err, store.ErrTopicLeaseLost)) {
				t.Errorf("confirm: %v, held lease %v", err, held)
			}
			wantCheck := store.TopicLeaseHeld
			if !held {
				wantCheck = store.TopicLeaseAbandoned
			}
			if got := tlCheck(t, s, store.TopicLeaseOwnerID(lease)); got != wantCheck {
				t.Errorf("check %q, want %q", got, wantCheck)
			}
		})
	}
}

// ---------------------------------------------------------------------
// Abandonment
// ---------------------------------------------------------------------

func TestTopicLease_AbandonmentOfAnExpiredLease(t *testing.T) {
	ctx := context.Background()
	for _, kind := range tlAllKinds {
		for _, path := range []string{"the next taker", "a check"} {
			t.Run(string(kind)+" found by "+path, func(t *testing.T) {
				dir, s, _, clock := tlOpen(t)
				old := tlTake(t, s, tpOwnerA, kind)
				topicID := tlStageTopic(t, s, old)
				clock.Advance(store.TopicLeasePeriod)

				var next store.TopicLease
				if path == "the next taker" {
					next = tlTake(t, s, tpOwnerA, store.TopicStageAdd)
				} else if got := tlCheck(t, s, store.TopicLeaseOwnerID(old)); got != store.TopicLeaseAbandoned {
					t.Fatalf("check %q, want abandoned", got)
				}

				// The old stage is abandoned. An add's staged Topic is deleted and
				// its key row freed; any other kind's Topic is left alone.
				if got := tlStageState(t, s.DB(), old.StageID()); got != store.TopicStageAbandoned {
					t.Errorf("old stage state %q, want abandoned", got)
				}
				wantTopic, wantKeys := tlTopicStaged, int64(1)
				if kind == store.TopicStageAdd {
					wantTopic, wantKeys = tlTopicDeleted, 0
				}
				if got := tlTopicState(t, s.DB(), topicID); got != wantTopic {
					t.Errorf("topic state %q, want %q", got, wantTopic)
				}
				if got := tlKeyRows(t, s.DB(), topicID); got != wantKeys {
					t.Errorf("%d key rows, want %d", got, wantKeys)
				}
				if got := len(tpIndexTables(t, s.DB())); got != 2 {
					t.Errorf("%d index tables, want the owner's pair kept", got)
				}

				// The lease: the taker holds its own, a check leaves it cleared.
				if path == "the next taker" {
					tlWantLease(t, s, tpOwnerA, next.StageID(), tlExpiryAfter(clock.Now(), store.TopicLeasePeriod))
					tlWantStages(t, dir,
						store.TopicStageRecord{StageID: old.StageID(), Kind: kind, State: store.TopicStageAbandoned},
						store.TopicStageRecord{StageID: next.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
				} else {
					tlWantNoLease(t, s, tpOwnerA)
					if got := tlCheck(t, s, store.TopicLeaseOwnerID(old)); got != store.TopicLeaseFree {
						t.Errorf("a second check %q, want free", got)
					}
					tlWantStages(t, dir, store.TopicStageRecord{StageID: old.StageID(), Kind: kind, State: store.TopicStageAbandoned})
					next = tlTake(t, s, tpOwnerA, store.TopicStageAdd)
				}

				// The old holder's next confirm and renewal find the lease gone.
				if err := tlConfirm(s, old); !errors.Is(err, store.ErrTopicLeaseLost) {
					t.Errorf("old holder's confirm: %v, want ErrTopicLeaseLost", err)
				}
				if err := s.RenewTopicLease(ctx, old); !errors.Is(err, store.ErrTopicLeaseLost) {
					t.Errorf("old holder's renewal: %v, want ErrTopicLeaseLost", err)
				}

				// A freed add key can be staged again by the new holder; any other
				// kind's Topic still holds it.
				_, err := s.StageTopicForAdd(ctx, next, tpKeyOne)
				if (kind == store.TopicStageAdd) != (err == nil) {
					t.Errorf("staging the same key again: %v; the key should be free exactly after an abandoned add", err)
				}
			})
		}
	}
}

func TestTopicLease_AnUnexpiredLeaseIsNeverAbandoned(t *testing.T) {
	for _, path := range []string{"a taker", "a check"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			dir, s, _, clock := tlOpen(t)
			lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			topicID := tlStageTopic(t, s, lease)
			_, expiry := tlLeaseRow(t, s, tpOwnerA)
			clock.Advance(store.TopicLeasePeriod - time.Millisecond)

			if path == "a taker" {
				if _, err := s.TakeTopicLease(ctx, tpOwnerA, store.TopicStageAdd); !errors.Is(err, store.ErrTopicLeaseHeld) {
					t.Fatalf("take: %v, want ErrTopicLeaseHeld", err)
				}
			} else if got := tlCheck(t, s, store.TopicLeaseOwnerID(lease)); got != store.TopicLeaseHeld {
				t.Fatalf("check %q, want held", got)
			}
			tlWantLease(t, s, tpOwnerA, lease.StageID(), expiry.Int64)
			tlWantStages(t, dir, store.TopicStageRecord{StageID: lease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
			if tlTopicState(t, s.DB(), topicID) != tlTopicStaged || tlKeyRows(t, s.DB(), topicID) != 1 {
				t.Error("an unexpired lease's staged Topic or key row was touched")
			}
			if err := tlConfirm(s, lease); err != nil {
				t.Errorf("the holder's confirm failed: %v", err)
			}
		})
	}
	t.Run("a check of an owner with no lease is free", func(t *testing.T) {
		_, s, _, _ := tlOpen(t)
		lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
		if err := s.ReleaseTopicLease(context.Background(), lease); err != nil {
			t.Fatalf("release: %v", err)
		}
		if got := tlCheck(t, s, store.TopicLeaseOwnerID(lease)); got != store.TopicLeaseFree {
			t.Errorf("check %q, want free", got)
		}
	})
}

// TestTopicLease_PrimitivesAreScopedToTheirOwner: a clear or an abandonment
// naming another owner's stage changes nothing of that stage's owner or of
// the owner it names.
func TestTopicLease_PrimitivesAreScopedToTheirOwner(t *testing.T) {
	ctx := context.Background()
	_, s, _, _ := tlOpen(t)
	a := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	topicA := tlStageTopic(t, s, a)
	b := tlTake(t, s, tpOwnerB, store.TopicStageAdd)
	_, aExpiry := tlLeaseRow(t, s, tpOwnerA)
	_, bExpiry := tlLeaseRow(t, s, tpOwnerB)

	err := tlSeedTx(s, func(x *store.TopicTx) error {
		// B's number with A's stage: nothing of A's, nothing of B's.
		if err := store.AbandonTopicLease(ctx, x, store.TopicLeaseOwnerID(b), a.StageID()); err != nil {
			return err
		}
		return store.ClearTopicLease(ctx, x, store.TopicLease{}) // the zero lease holds nothing
	})
	if err != nil {
		t.Fatalf("primitives: %v", err)
	}
	tlWantLease(t, s, tpOwnerA, a.StageID(), aExpiry.Int64)
	tlWantLease(t, s, tpOwnerB, b.StageID(), bExpiry.Int64)
	if tlStageState(t, s.DB(), a.StageID()) != store.TopicStageStaging ||
		tlStageState(t, s.DB(), b.StageID()) != store.TopicStageStaging ||
		tlTopicState(t, s.DB(), topicA) != tlTopicStaged || tlKeyRows(t, s.DB(), topicA) != 1 {
		t.Error("a primitive acted on a stage or Topic of an owner it did not name")
	}
}

// ---------------------------------------------------------------------
// Two handles, and the read-only readers
// ---------------------------------------------------------------------

func TestTopicLease_TwoHandlesSeeOneLease(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s1, _, c1 := tpTimedIn(t, dir)
	s2, _, c2 := tpTimedIn(t, dir)
	c2.Set(c1.Now()) // both clocks at one time
	taken := c1.Now()

	first := tlTake(t, s1, tpOwnerA, store.TopicStageAdd)
	if got, err := s2.ReadTopicLease(ctx, tpOwnerA); err != nil || got != store.TopicLeaseHeld {
		t.Fatalf("second handle's read %q, %v; want held", got, err)
	}
	if _, err := s2.TakeTopicLease(ctx, tpOwnerA, store.TopicStageAdd); !errors.Is(err, store.ErrTopicLeaseHeld) {
		t.Fatalf("second handle's take: %v, want ErrTopicLeaseHeld", err)
	}

	// Both clocks step past the expiry: the second handle takes over, and the
	// first handle's holder finds its lease gone.
	c1.Set(taken.Add(store.TopicLeasePeriod))
	c2.Set(taken.Add(store.TopicLeasePeriod))
	second := tlTake(t, s2, tpOwnerA, store.TopicStageAdd)
	if err := s1.RenewTopicLease(ctx, first); !errors.Is(err, store.ErrTopicLeaseLost) {
		t.Errorf("first handle's renewal: %v, want ErrTopicLeaseLost", err)
	}
	if got, err := s1.ReadTopicLease(ctx, tpOwnerA); err != nil || got != store.TopicLeaseHeld {
		t.Errorf("first handle's read %q, %v; want the second holder's lease held", got, err)
	}
	tlWantStages(t, dir,
		store.TopicStageRecord{StageID: first.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageAbandoned},
		store.TopicStageRecord{StageID: second.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
}

func TestTopicState_ReadsNeverWaitOnTheWriteLock(t *testing.T) {
	dir, s, _, clock := tlOpen(t)
	lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	testkit.HoldStoreWriteLock(t, dir)

	start := time.Now()
	if !testkit.TopicStagedWrite(t, dir) {
		t.Error("no staged write reported")
	}
	if !testkit.TopicLeaseUnexpired(t, dir, clock.Now(), 0) {
		t.Error("no unexpired lease reported")
	}
	tlWantStages(t, dir, store.TopicStageRecord{StageID: lease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
	if got, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || got != store.TopicLeaseHeld {
		t.Errorf("lease read %q, %v; want held", got, err)
	}
	if elapsed := time.Since(start); elapsed >= store.BusyTimeout/2 {
		t.Errorf("the reads took %v with the write lock held, so they waited on it", elapsed)
	}
}

func TestTopicState_NoDatabaseReadsAsNothingAndCreatesNothing(t *testing.T) {
	dir := t.TempDir()
	if testkit.TopicStagedWrite(t, dir) || testkit.TopicLeaseUnexpired(t, dir, testkit.TopicStoreClockBase, 0) {
		t.Error("a directory with no database reports a staged write or a lease")
	}
	if got := testkit.TopicStageStates(t, dir); got == nil || len(got) != 0 {
		t.Errorf("stage states %#v, want empty and not nil", got)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("the directory holds %v (err %v) after the reads, want nothing created", entries, err)
	}
}

func TestTopicState_LeaseReadUsesThePeriodItIsGiven(t *testing.T) {
	dir, s, _, clock := tlOpen(t)
	tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	now := clock.Now()
	// The recorded expiry is one period ahead: inside two periods of the
	// default, but past two periods of a third of it.
	for _, tc := range []struct {
		name   string
		period time.Duration
		want   bool
	}{
		{"the default (zero)", 0, true},
		{"the lease's own period", store.TopicLeasePeriod, true},
		{"a third of it", store.TopicLeasePeriod / testkit.TopicStoreLeaseIntervalDivisor, false},
	} {
		if got := testkit.TopicLeaseUnexpired(t, dir, now, tc.period); got != tc.want {
			t.Errorf("%s: unexpired %v, want %v", tc.name, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------------
// The RECALL_TOPIC_LEASE_TTL_MS seam
// ---------------------------------------------------------------------

// tlWantPeriod fails unless s's period and both derived intervals are those
// of period.
func tlWantPeriod(t *testing.T, s *store.Store, period time.Duration) {
	t.Helper()
	interval := period / testkit.TopicStoreLeaseIntervalDivisor
	if s.TopicLeasePeriod() != period || s.TopicLeaseRenewalInterval() != interval || s.TopicLeaseSweepInterval() != interval {
		t.Errorf("period %v, renewal %v, sweep %v; want %v, %v, %v", s.TopicLeasePeriod(),
			s.TopicLeaseRenewalInterval(), s.TopicLeaseSweepInterval(), period, interval, interval)
	}
}

func TestTopicLeaseSeam_ShortPeriodReplacesThePeriodAndBothIntervals(t *testing.T) {
	ctx := context.Background()
	const short = testkit.TopicStoreShortLeasePeriod
	t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(short))
	dir, s, _, clock := tlOpen(t)
	tlWantPeriod(t, s, short)

	taken := clock.Now()
	lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	tlWantLease(t, s, tpOwnerA, lease.StageID(), tlExpiryAfter(taken, short))

	// The lease ends on the store's clock one short period on, far short of
	// the default period, with both sides of the boundary.
	for _, tc := range []struct {
		name string
		at   time.Duration
		want store.TopicLeaseState
	}{
		{"a millisecond before the short period", short - time.Millisecond, store.TopicLeaseHeld},
		{"at the short period", short, store.TopicLeaseExpired},
	} {
		clock.Set(taken.Add(tc.at))
		if got, err := s.ReadTopicLease(ctx, tpOwnerA); err != nil || got != tc.want {
			t.Errorf("%s: lease read %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
	if err := tlConfirm(s, lease); !errors.Is(err, store.ErrTopicLeaseLost) {
		t.Errorf("confirm after the short period: %v, want ErrTopicLeaseLost", err)
	}

	// A renewal extends by the short period.
	next := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
	clock.Advance(short / testkit.TopicStoreLeaseIntervalDivisor)
	if err := s.RenewTopicLease(ctx, next); err != nil {
		t.Fatalf("renew: %v", err)
	}
	tlWantLease(t, s, tpOwnerA, next.StageID(), tlExpiryAfter(clock.Now(), short))

	// The test-support reader, given no period, reads this process's seam: at a
	// clock stepped back two periods and a millisecond, the expiry is more than
	// two short periods ahead, though it is far inside two default periods.
	_, expiry := tlLeaseRow(t, s, tpOwnerA)
	back := time.UnixMilli(expiry.Int64).Add(-2*short - time.Millisecond)
	if got := testkit.TopicLeaseUnexpired(t, dir, back, 0); got {
		t.Error("the reader with no period did not use the seam's period")
	}
	if got := testkit.TopicLeaseUnexpired(t, dir, back, store.TopicLeasePeriod); !got {
		t.Error("the reader with the default period reports the lease expired")
	}
}

func TestTopicLeaseSeam_UnsetAndInvalidFormsGiveTheDefaults(t *testing.T) {
	type form struct{ name, value string }
	forms := []form{{"unset", ""}}
	for _, f := range testkit.TopicStoreLeaseTTLInvalid {
		forms = append(forms, form{f.Name, f.Value})
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			t.Setenv(store.TopicLeaseTTLEnvVar, f.value)
			if f.name == "unset" {
				if err := os.Unsetenv(store.TopicLeaseTTLEnvVar); err != nil {
					t.Fatalf("unset: %v", err)
				}
			}
			stderr := tpCaptureStderr(t)
			_, s, _, clock := tlOpen(t)
			tlWantPeriod(t, s, store.TopicLeasePeriod)
			lease := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
			tlWantLease(t, s, tpOwnerA, lease.StageID(), tlExpiryAfter(clock.Now(), store.TopicLeasePeriod))
			if out := stderr(); out != "" {
				t.Errorf("an invalid seam value printed %q, want nothing", out)
			}
		})
	}
}

func TestTopicLeaseSeam_GreatestValidValueIsAccepted(t *testing.T) {
	t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(time.Duration(testkit.TopicStoreLeaseTTLMaxMs)*time.Millisecond))
	_, s, _, _ := tlOpen(t)
	tlWantPeriod(t, s, time.Duration(testkit.TopicStoreLeaseTTLMaxMs)*time.Millisecond)
}

func TestTopicLeaseSeam_IsReadOnceAtOpenAndNotByReadOnlyStores(t *testing.T) {
	const short = testkit.TopicStoreShortLeasePeriod
	t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(short))
	dir, s, _, _ := tlOpen(t)

	// Later changes of the variable do not reach an open store, a store opened
	// afterwards reads them, and a read-only store uses the default.
	t.Setenv(store.TopicLeaseTTLEnvVar, testkit.TopicStoreLeaseTTLValue(2*short))
	tlWantPeriod(t, s, short)
	later, _ := tpOpenIn(t, dir)
	tlWantPeriod(t, later, 2*short)
	ro, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	t.Cleanup(func() { _ = ro.Close() })
	tlWantPeriod(t, ro, store.TopicLeasePeriod)
}

// ---------------------------------------------------------------------
// The expired-lease sweep
// ---------------------------------------------------------------------

// tlSweepStaged takes owner's lease and stages an add Topic under it.
func tlSweepStaged(t *testing.T, s *store.Store, owner string) (store.TopicLease, int64) {
	t.Helper()
	lease := tlTake(t, s, owner, store.TopicStageAdd)
	return lease, tlStageTopic(t, s, lease)
}

// tlSweepRecords is the committed expired-lease sweep transactions recorded.
func tlSweepRecords(rec *testkit.TopicTxRecorder) int {
	n := 0
	for _, r := range rec.Records() {
		if r.Kind == store.TopicTxLeaseSweep && r.Committed {
			n++
		}
	}
	return n
}

// TestTopicLeaseSweep_AbandonsEveryExpiredLeaseAcrossOwnersAndOnlyThose: of
// three owners with a staged add, the one whose lease period has passed and
// the one whose lease is recorded more than two periods ahead are abandoned
// (stage abandoned, Topic recorded deleted, key freed, lease cleared) in one
// spaced sweep transaction each, and the owner whose lease is unexpired is
// left whole. A second sweep finds nothing, runs no transaction and changes
// nothing. The abandoned stages' records stay for clean-up.
func TestTopicLeaseSweep_AbandonsEveryExpiredLeaseAcrossOwnersAndOnlyThose(t *testing.T) {
	ctx := context.Background()
	dir, s, rec, clock := tlOpen(t)
	period := store.TopicLeasePeriod
	expired, ahead, live := tpOwnerA, tpOwnerB, testkit.CallerUnconfiguredInstancePosterID

	expiredLease, expiredTopic := tlSweepStaged(t, s, expired)
	aheadLease, aheadTopic := tlSweepStaged(t, s, ahead)
	clock.Advance(period)
	farAhead := clock.Now().Add(store.TopicLeaseExpiryAheadFactor*period + period).UnixMilli()
	if _, err := s.DB().Exec(`UPDATE topic_owners SET lease_expires_ms = ? WHERE owner = ?`, farAhead, ahead); err != nil {
		t.Fatalf("record the far-ahead expiry: %v", err)
	}
	liveLease, liveTopic := tlSweepStaged(t, s, live)
	_, liveExpiry := tlLeaseRow(t, s, live)

	abandoned, err := s.SweepExpiredTopicLeases(ctx)
	if err != nil || abandoned != 2 {
		t.Fatalf("sweep = %d abandoned, err %v, want the two expired leases", abandoned, err)
	}
	for name, c := range map[string]struct {
		owner string
		lease store.TopicLease
		topic int64
	}{"the expired lease": {expired, expiredLease, expiredTopic}, "the lease recorded far ahead": {ahead, aheadLease, aheadTopic}} {
		if got := tlStageState(t, s.DB(), c.lease.StageID()); got != store.TopicStageAbandoned {
			t.Errorf("%s: stage state %q, want abandoned", name, got)
		}
		if got := tlTopicState(t, s.DB(), c.topic); got != tlTopicDeleted {
			t.Errorf("%s: Topic state %q, want deleted", name, got)
		}
		if got := tlKeyRows(t, s.DB(), c.topic); got != 0 {
			t.Errorf("%s: %d key rows, want the key freed", name, got)
		}
		tlWantNoLease(t, s, c.owner)
	}
	if got := tlStageState(t, s.DB(), liveLease.StageID()); got != store.TopicStageStaging {
		t.Errorf("unexpired lease: stage state %q, want staging", got)
	}
	if tlTopicState(t, s.DB(), liveTopic) != tlTopicStaged || tlKeyRows(t, s.DB(), liveTopic) != 1 {
		t.Errorf("unexpired lease: its staged Topic or key row was touched")
	}
	tlWantLease(t, s, live, liveLease.StageID(), liveExpiry.Int64)
	tlWantStages(t, dir,
		store.TopicStageRecord{StageID: expiredLease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageAbandoned},
		store.TopicStageRecord{StageID: aheadLease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageAbandoned},
		store.TopicStageRecord{StageID: liveLease.StageID(), Kind: store.TopicStageAdd, State: store.TopicStageStaging})
	if n := tlSweepRecords(rec); n != 2 {
		t.Errorf("%d sweep transactions, want one per abandoned owner", n)
	}

	again, err := s.SweepExpiredTopicLeases(ctx)
	if err != nil || again != 0 || tlSweepRecords(rec) != 2 {
		t.Errorf("second sweep = %d abandoned (err %v), %d sweep transactions; want none and no new transaction", again, err, tlSweepRecords(rec))
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// TestTopicLeaseSweep_LeavesALeaseRenewedAfterItsSnapshot: an owner found
// expired in the sweep's read snapshot whose lease is renewed before the
// sweep's own transaction reads it again is left alone: its stage still
// staging, its lease the renewed one.
func TestTopicLeaseSweep_LeavesALeaseRenewedAfterItsSnapshot(t *testing.T) {
	ctx := context.Background()
	_, s, _, clock := tlOpen(t)
	lease, topic := tlSweepStaged(t, s, tpOwnerA)
	clock.Advance(store.TopicLeasePeriod)
	// A spaced batch just ended, so the sweep's transaction waits out the
	// spacing, after its snapshot has found the lease expired.
	if _, err := tpBatch(ctx, s, store.TopicTxCleanup, nil); err != nil {
		t.Fatalf("batch: %v", err)
	}
	var renewed int64
	clock.onSleep = func(context.Context, time.Duration) {
		renewed = tlExpiryAfter(clock.Now(), store.TopicLeasePeriod)
		if _, err := s.DB().Exec(`UPDATE topic_owners SET lease_expires_ms = ? WHERE owner = ?`, renewed, tpOwnerA); err != nil {
			t.Errorf("renew the lease: %v", err)
		}
	}

	abandoned, err := s.SweepExpiredTopicLeases(ctx)
	if err != nil || abandoned != 0 {
		t.Fatalf("sweep = %d abandoned, err %v, want none", abandoned, err)
	}
	if renewed == 0 {
		t.Fatalf("the renewal never ran: the sweep did not wait out the spacing after its snapshot")
	}
	if got := tlStageState(t, s.DB(), lease.StageID()); got != store.TopicStageStaging {
		t.Errorf("stage state %q, want staging", got)
	}
	if tlTopicState(t, s.DB(), topic) != tlTopicStaged || tlKeyRows(t, s.DB(), topic) != 1 {
		t.Errorf("the renewed lease's staged Topic or key row was touched")
	}
	tlWantLease(t, s, tpOwnerA, lease.StageID(), renewed)
}

// TestTopicLeaseSweep_ACancelledContextAbandonsNothing: a sweep whose
// context is done returns an error and leaves the expired lease as it was.
func TestTopicLeaseSweep_ACancelledContextAbandonsNothing(t *testing.T) {
	_, s, _, clock := tlOpen(t)
	lease, _ := tlSweepStaged(t, s, tpOwnerA)
	clock.Advance(store.TopicLeasePeriod)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if abandoned, err := s.SweepExpiredTopicLeases(ctx); err == nil || abandoned != 0 {
		t.Errorf("sweep = %d abandoned, err %v, want an error and none abandoned", abandoned, err)
	}
	if got := tlStageState(t, s.DB(), lease.StageID()); got != store.TopicStageStaging {
		t.Errorf("stage state %q, want staging", got)
	}
}
