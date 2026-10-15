package store_test

// Scope: the staged alias add (topic_keys_staged.go; SR-7.1, SR-8.1, SR-8.2,
// SR-8.3, SR-8.5; Resolutions 53 and 61).
//
// Covered:
//   - the lease transaction records a stage of kind alias add, and between it
//     and the publish no transaction writes a value, value-index or key row;
//     the check reads in snapshots, so nothing changes before the publish;
//   - the publish writes every key, the key version and the key document in one
//     spaced transaction within the row budget, in call order, the key set of
//     2,668 keys among them; the facts, classes and refusals of the check are
//     the single-transaction alias add's for the same call;
//   - the largest-live-value walk never passes the read bound in any snapshot,
//     reads each entry once and ends at the answer of an unbounded walk, on
//     both sides of the bound and across a length boundary;
//   - a lost lease, an abandoned stage and a released one give
//     ErrTopicLeaseLost with nothing visible; an expired stage is abandoned by
//     the owner's next write and clean-up deletes its record;
//   - every read is scoped to the owner.
//
// Not here: the statement plans (schema_plan_test.go); the single-transaction
// alias add (topic_keys_test.go); the core flow and its identity with the
// single-transaction add (internal/core's topics_staging_test.go).
//
// Time moves only on the store's Clock (tpFakeTime). Every key, size and
// count comes from testkit or the store's exported constants.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// tksWorld is tkNewWorld on a fake clock: the batches' spacing and the lease's
// expiry cost no wait. base is how many transactions were recorded before the
// call under test.
func tksWorld(t *testing.T) (*tkWorld, *tpFakeTime, int) {
	t.Helper()
	w := tkNewWorld(t)
	clock := &tpFakeTime{now: testkit.TopicStoreClockBase}
	w.s.SetClock(clock.Now)
	w.s.SetSleep(clock.Sleep)
	return w, clock, len(w.rec.Records())
}

// tksBegin begins a staged alias add of aliases to the Topic of key, failing
// the test on an error.
func tksBegin(t *testing.T, s *store.Store, owner, key string, aliases []store.TopicAddKey) *store.StagedTopicAliasAdd {
	t.Helper()
	a, err := s.BeginStagedTopicAliasAdd(context.Background(), store.TopicAliasAddRequest{
		Owner: owner, FoldedKey: tkKey(t, key).Folded, Aliases: aliases,
	})
	if err != nil {
		t.Fatalf("begin the staged alias add: %v", err)
	}
	return a
}

// tksCheck runs the check of a, recording the facts and answering proceed.
func tksCheck(a *store.StagedTopicAliasAdd, proceed bool) ([]store.TopicAliasAddFacts, error) {
	var seen []store.TopicAliasAddFacts
	err := a.Check(context.Background(), func(f store.TopicAliasAddFacts) bool {
		seen = append(seen, f)
		return proceed
	})
	return seen, err
}

// tksStages returns the stages as "kind:state", in order.
func tksStages(t *testing.T, s *store.Store) []string {
	t.Helper()
	return tpStrings(t, s.DB(), `SELECT kind || ':' || state FROM topic_stages ORDER BY stage_id`)
}

// tksWant is the stage list of one alias add stage in state.
func tksWant(state store.TopicStageState) []string {
	return []string{fmt.Sprintf("%s:%s", store.TopicStageAliasAdd, state)}
}

// tksFresh is the key rows, version and document an alias add of the keys
// leaves a Topic of before's keys with.
func tksWantKeys(before testkit.TopicKeyState, keys []store.TopicAddKey) []string {
	out := slices.Clone(before.Written)
	for _, k := range keys {
		out = append(out, k.Written)
	}
	return out
}

func tksBytes(keys []store.TopicAddKey) int64 {
	var n int64
	for _, k := range keys {
		n += int64(len(k.Written))
	}
	return n
}

func TestStagedTopicAliasAdd_LeaseRecordsTheStageAndNothingIsWrittenUntilThePublish(t *testing.T) {
	w, _, base := tksWorld(t)
	display := w.keys[0].Written
	aliases := tkKeys(t, testkit.TopicAliasKeys(testkit.TopicAliasOverThreshold)...)
	before := tkSnap(t, w.s, w.owner, display)

	a := tksBegin(t, w.s, w.owner, display, aliases)
	recs := w.rec.Records()[base:]
	if len(recs) != 1 || recs[0].Kind != store.TopicTxLease || !recs[0].Committed {
		t.Fatalf("records after the take: %+v, want one committed lease transaction", recs)
	}
	if got := tksStages(t, w.s); !slices.Equal(got, tksWant(store.TopicStageStaging)) {
		t.Errorf("stages %v, want one alias add stage staging", got)
	}
	if got, err := w.s.ReadTopicLease(context.Background(), w.owner); err != nil || got != store.TopicLeaseHeld {
		t.Errorf("lease %q, %v, want held", got, err)
	}

	facts, err := tksCheck(a, true)
	if err != nil || len(facts) != 1 || a.Nothing() {
		t.Fatalf("check = (%d facts, %v), nothing %v, want one fact set and something to publish", len(facts), err, a.Nothing())
	}
	if want := slices.Repeat([]store.TopicAliasClass{store.TopicAliasFree}, len(aliases)); !reflect.DeepEqual(facts[0].Class, want) {
		t.Errorf("classes %v..., want every alias free", facts[0].Class[:1])
	}
	// The lease and the check wrote no value, value-index or key row, and the
	// check ran in read snapshots, so it left no record and changed nothing.
	if got := w.rec.Records()[base:]; len(got) != 1 {
		t.Errorf("%d transactions recorded after the check, want the lease alone", len(got))
	}
	for _, r := range w.rec.Records()[base:] {
		if r.Rows(store.TopicTableValues) != 0 || r.Rows(store.TopicTableValueIndex) != 0 || r.Rows(store.TopicTableKeyIndex) != 0 || r.BookkeepingRows(store.TopicBookKey) != 0 {
			t.Errorf("a %s transaction wrote a value, value-index or key row: %+v", r.Kind, r.Statements)
		}
	}
	tkSame(t, "a held staged alias add", before, tkSnap(t, w.s, w.owner, display))

	res, err := a.Publish(context.Background())
	if err != nil || !res.Found {
		t.Fatalf("publish = (%+v, %v)", res, err)
	}
	// The publish may first be recorded as an early attempt that waited out the
	// batch spacing; the committed records are the lease and the one publish.
	recs = w.rec.Records()[base:]
	var committed []store.TopicTxStats
	for _, r := range recs {
		if r.Committed {
			committed = append(committed, r)
		}
	}
	if len(committed) != 2 || committed[1].Kind != store.TopicTxPublish || !reflect.DeepEqual(committed[1], res.Tx) {
		t.Fatalf("committed records after the publish: %+v, want the lease and one publish, the second returned", committed)
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("batch spacing: %v", err)
	}
	if res.Tx.BudgetRows() > store.TopicRowBudget || res.Tx.BookkeepingRows(store.TopicBookKey) < int64(len(aliases)) {
		t.Errorf("publish budgeted %d rows and wrote %d key rows, want within %d and at least %d keys",
			res.Tx.BudgetRows(), res.Tx.BookkeepingRows(store.TopicBookKey), store.TopicRowBudget, len(aliases))
	}

	after := tkSnap(t, w.s, w.owner, display)
	wantWritten := tksWantKeys(before.State, aliases)
	if !reflect.DeepEqual(after.State.Written, wantWritten) {
		t.Fatalf("%d keys after the publish, want the Topic's %d then the aliases in call order", len(after.State.Written), len(before.State.Written))
	}
	for i, p := range after.State.Places {
		if p != int64(i) {
			t.Fatalf("place %d at row %d, want the places in sequence", p, i)
		}
	}
	if want := strings.Join(wantWritten, "\n"); !after.State.HasDocument || after.State.Document != want {
		t.Errorf("key document differs from the %d keys joined", len(wantWritten))
	}
	if after.State.Version != before.Counter+1 || after.Counter != before.Counter+1 {
		t.Errorf("key version %d, counter %d, want one fresh draw %d", after.State.Version, after.Counter, before.Counter+1)
	}
	wantUsage := before.Usage
	wantUsage.BytesUsed += tksBytes(aliases)
	if after.Usage != wantUsage || !reflect.DeepEqual(after.Values, before.Values) {
		t.Errorf("usage %+v, want %+v with the value rows unchanged", after.Usage, wantUsage)
	}
	tpCheckCounters(t, w.s, w.owner)
	if got := tksStages(t, w.s); !slices.Equal(got, tksWant(store.TopicStagePublished)) {
		t.Errorf("stages %v, want one alias add stage published", got)
	}
	if got, err := w.s.ReadTopicLease(context.Background(), w.owner); err != nil || got != store.TopicLeaseFree {
		t.Errorf("lease %q, %v after the publish, want free", got, err)
	}
	if err := a.Release(context.Background()); err != nil {
		t.Errorf("release after the publish: %v", err)
	}
}

func TestStagedTopicAliasAdd_TheFullKeySetPublishesWithinTheRowBudget(t *testing.T) {
	w, _, base := tksWorld(t)
	set := testkit.TopicAliasFullSetOf()
	display := tkKey(t, set.Display)
	tkSeed(t, w.s, tpOwnerA+"-full", []store.TopicSeedKey{store.TopicSeedKey(display)}, [][]byte{set.Value})
	owner := tpOwnerA + "-full"

	a := tksBegin(t, w.s, owner, set.Display, tkKeys(t, set.Aliases...))
	if _, err := tksCheck(a, true); err != nil {
		t.Fatalf("check of %d aliases: %v", len(set.Aliases), err)
	}
	res, err := a.Publish(context.Background())
	if err != nil || !res.Found {
		t.Fatalf("publish of %d aliases = (%+v, %v)", len(set.Aliases), res, err)
	}
	if res.Tx.Kind != store.TopicTxPublish || res.Tx.BudgetRows() > store.TopicRowBudget {
		t.Errorf("publish %s with %d budgeted rows, want a publish within %d", res.Tx.Kind, res.Tx.BudgetRows(), store.TopicRowBudget)
	}
	if err := testkit.CheckTopicTxSpacing(w.rec.Records()[base:]); err != nil {
		t.Errorf("batch spacing: %v", err)
	}
	state := testkit.ReadTopicKeyState(t, w.s, owner, set.Display)
	if !reflect.DeepEqual(state.Written, set.Keys) || state.Document != strings.Join(set.Keys, "\n") {
		t.Errorf("the Topic holds %d keys, want the set's %d in order with their document", len(state.Written), len(set.Keys))
	}
	tpCheckCounters(t, w.s, owner)
}

func TestStagedTopicAliasAdd_ChecksAndRefusalsAreTheSingleTransactionAddsForTheSameCall(t *testing.T) {
	cases := []struct {
		name    string
		key     string
		aliases func(w *tkWorld) []string
		proceed bool
	}{
		{"every class, proceeding", "", func(w *tkWorld) []string {
			return []string{w.keys[1].Written, w.otherKey, testkit.TopicAliasCapybara, strings.ToUpper(w.keys[2].Written), testkit.TopicAliasPlatypus}
		}, true},
		{"every class, refused", "", func(w *tkWorld) []string {
			return []string{w.keys[1].Written, w.otherKey, testkit.TopicAliasCapybara}
		}, false},
		{"nothing free", "", func(w *tkWorld) []string { return []string{w.keys[1].Written, w.keys[2].Written} }, true},
		{"no such Topic", testkit.TopicAliasCapybara, func(*tkWorld) []string { return []string{testkit.TopicAliasPlatypus} }, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			single, staged := tkNewWorld(t), tkNewWorld(t)
			key := c.key
			if key == "" {
				key = single.keys[0].Written
			}
			aliases := tkKeys(t, c.aliases(single)...)

			wantRes, wantFacts, wantErr := tkAddAliases(t, single.s, single.owner, key, aliases, c.proceed)

			before := tkSnap(t, staged.s, staged.owner, staged.keys[0].Written)
			a := tksBegin(t, staged.s, staged.owner, key, aliases)
			gotFacts, err := tksCheck(a, c.proceed)
			if !errors.Is(err, wantErr) && (err != nil || wantErr != nil) {
				t.Fatalf("staged check error %v, single-transaction %v", err, wantErr)
			}
			if !reflect.DeepEqual(gotFacts, wantFacts) {
				t.Errorf("staged facts %+v, single-transaction %+v", gotFacts, wantFacts)
			}
			if err != nil {
				tkSame(t, "a refused staged check", before, tkSnap(t, staged.s, staged.owner, staged.keys[0].Written))
				if err := a.Release(context.Background()); err != nil {
					t.Errorf("release: %v", err)
				}
				if got := tksStages(t, staged.s); !slices.Equal(got, tksWant(store.TopicStageAbandoned)) {
					t.Errorf("stages %v after a refusal, want one abandoned", got)
				}
				return
			}
			got := a.Result()
			if got.Found != wantRes.Found || !reflect.DeepEqual(got.Class, wantRes.Class) {
				t.Errorf("staged result (%v, %v), single-transaction (%v, %v)", got.Found, got.Class, wantRes.Found, wantRes.Class)
			}
			if !wantRes.Found || slices.Equal(wantRes.Class, slices.Repeat([]store.TopicAliasClass{store.TopicAliasOwnKey}, len(aliases))) {
				if !a.Nothing() {
					t.Errorf("a call with nothing to add: Nothing false")
				}
				if err := a.Release(context.Background()); err != nil {
					t.Errorf("release: %v", err)
				}
				tkSame(t, "a staged call that adds nothing", before, tkSnap(t, staged.s, staged.owner, staged.keys[0].Written))
				return
			}
			pub, err := a.Publish(context.Background())
			if err != nil || !pub.Found || !reflect.DeepEqual(pub.Class, wantRes.Class) {
				t.Fatalf("publish = (%+v, %v), want the single-transaction add's classes %v", pub, err, wantRes.Class)
			}
			// The same keys, places and bytes as the single-transaction add left.
			if g, w := tkNoCounter(tkSnap(t, staged.s, staged.owner, staged.keys[0].Written)), tkNoCounter(tkSnap(t, single.s, single.owner, key)); !reflect.DeepEqual(g.State.Written, w.State.Written) ||
				!reflect.DeepEqual(g.State.Places, w.State.Places) || g.State.Document != w.State.Document || g.Usage != w.Usage {
				t.Errorf("staged keys %q usage %+v, single-transaction keys %q usage %+v", g.State.Written, g.Usage, w.State.Written, w.Usage)
			}
		})
	}
}

func TestStagedTopicAliasAdd_ReadsAreScopedToTheOwner(t *testing.T) {
	w, _, _ := tksWorld(t)
	display := w.keys[0].Written
	ownerB := tkSnap(t, w.s, w.otherOwn, display)

	// Owner B holds a Topic with the same display key and A's other Topic's key
	// is B's to use: for A, the display key is A's own and B's Topic is not seen.
	a := tksBegin(t, w.s, w.owner, display, tkKeys(t, display, w.otherKey, testkit.TopicAliasPlatypus))
	facts, err := tksCheck(a, true)
	want := []store.TopicAliasClass{store.TopicAliasOwnKey, store.TopicAliasOtherTopic, store.TopicAliasFree}
	if err != nil || len(facts) != 1 || !reflect.DeepEqual(facts[0].Class, want) {
		t.Fatalf("check = (%+v, %v), want classes %v", facts, err, want)
	}
	if _, err := a.Publish(context.Background()); err != nil {
		t.Fatalf("publish: %v", err)
	}
	tkSame(t, "owner A's staged alias add (owner B's Topic)", tkNoCounter(ownerB), tkNoCounter(tkSnap(t, w.s, w.otherOwn, display)))
	tpCheckCounters(t, w.s, w.otherOwn)

	// An owner's key is found only in that owner's Topics: owner B's staged add of
	// A's added alias finds it free, and A's key of B's display key is A's own.
	b := tksBegin(t, w.s, w.otherOwn, display, tkKeys(t, testkit.TopicAliasPlatypus, w.otherKey))
	facts, err = tksCheck(b, true)
	want = []store.TopicAliasClass{store.TopicAliasFree, store.TopicAliasFree}
	if err != nil || len(facts) != 1 || !reflect.DeepEqual(facts[0].Class, want) {
		t.Errorf("owner B's check = (%+v, %v), want classes %v: owner A's keys are not B's", facts, err, want)
	}
	if err := b.Release(context.Background()); err != nil {
		t.Errorf("release: %v", err)
	}

	// An owner with no record is given one by the lease, finds no Topic and
	// has nothing to publish.
	c := tksBegin(t, w.s, tkNoRecordOwner, display, tkKeys(t, testkit.TopicAliasPlatypus))
	if facts, err := tksCheck(c, true); err != nil || len(facts) != 0 || !c.Nothing() || c.Result().Found {
		t.Errorf("check of an owner with no Topic = (%+v, %v), nothing %v, found %v, want found false and no check", facts, err, c.Nothing(), c.Result().Found)
	}
	if err := c.Release(context.Background()); err != nil {
		t.Errorf("release: %v", err)
	}
}

// tksLoss is one way a staged alias add loses its lease or stage before its
// publish.
type tksLoss struct {
	name  string
	cause func(t *testing.T, w *tkWorld, clock *tpFakeTime, a *store.StagedTopicAliasAdd)
}

var tksLosses = []tksLoss{
	{"released (abandoned by its holder)", func(t *testing.T, _ *tkWorld, _ *tpFakeTime, a *store.StagedTopicAliasAdd) {
		if err := a.Release(context.Background()); err != nil {
			t.Fatalf("release: %v", err)
		}
	}},
	{"lease expired", func(_ *testing.T, _ *tkWorld, c *tpFakeTime, _ *store.StagedTopicAliasAdd) {
		c.Advance(store.TopicLeasePeriod)
	}},
	{"lease expired and abandoned by the owner's next lease", func(t *testing.T, w *tkWorld, c *tpFakeTime, _ *store.StagedTopicAliasAdd) {
		c.Advance(store.TopicLeasePeriod)
		next, err := w.s.TakeTopicLease(context.Background(), w.owner, store.TopicStageAliasAdd)
		if err != nil {
			t.Fatalf("the owner's next lease: %v", err)
		}
		t.Cleanup(func() { _ = w.s.ReleaseTopicLease(context.Background(), next) })
	}},
	{"lease cleared", func(t *testing.T, w *tkWorld, _ *tpFakeTime, _ *store.StagedTopicAliasAdd) {
		if _, err := w.s.DB().Exec(`UPDATE topic_owners SET lease_stage_id = NULL, lease_expires_ms = NULL WHERE owner = ?`, w.owner); err != nil {
			t.Fatalf("clear the lease: %v", err)
		}
	}},
	{"stage abandoned", func(t *testing.T, w *tkWorld, _ *tpFakeTime, _ *store.StagedTopicAliasAdd) {
		if _, err := w.s.DB().Exec(`UPDATE topic_stages SET state = ?`, store.TopicStageAbandoned); err != nil {
			t.Fatalf("abandon the stage: %v", err)
		}
	}},
}

func TestStagedTopicAliasAdd_ALostLeaseOrAbandonedStageIsLeaseLostWithNothingVisible(t *testing.T) {
	for _, loss := range tksLosses {
		t.Run(loss.name, func(t *testing.T) {
			w, clock, _ := tksWorld(t)
			display := w.keys[0].Written
			aliases := tkKeys(t, testkit.TopicAliasKeys(testkit.TopicAliasOverThreshold)...)
			a := tksBegin(t, w.s, w.owner, display, aliases)
			if _, err := tksCheck(a, true); err != nil {
				t.Fatalf("check: %v", err)
			}
			before := tkSnap(t, w.s, w.owner, display)
			loss.cause(t, w, clock, a)

			res, err := a.Publish(context.Background())
			if !errors.Is(err, store.ErrTopicLeaseLost) {
				t.Fatalf("publish = (%+v, %v), want ErrTopicLeaseLost", res, err)
			}
			tkSame(t, "a publish that lost its lease", before, tkSnap(t, w.s, w.owner, display))
			tpCheckCounters(t, w.s, w.owner)
			if got := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_stages WHERE state = ?`, store.TopicStagePublished); got != 0 {
				t.Errorf("%d published stages, want none", got)
			}
			if err := a.Release(context.Background()); err != nil {
				t.Errorf("a holder that lost its lease releases without error: %v", err)
			}
		})
	}
}

func TestStagedTopicAliasAdd_AnExpiredStageIsAbandonedByTheNextWriteAndCleanUpDeletesItsRecord(t *testing.T) {
	w, clock, _ := tksWorld(t)
	display := w.keys[0].Written
	a := tksBegin(t, w.s, w.owner, display, tkKeys(t, testkit.TopicAliasKeys(testkit.TopicAliasOverThreshold)...))
	if _, err := tksCheck(a, true); err != nil {
		t.Fatalf("check: %v", err)
	}
	clock.Advance(store.TopicLeasePeriod)

	// The owner's next write runs at once, abandoning the expired stage in its own
	// transaction.
	res, _, err := tkAddAliases(t, w.s, w.owner, display, tkKeys(t, testkit.TopicAliasPlatypus), true)
	if err != nil || !res.Found {
		t.Fatalf("the owner's next write = (%+v, %v)", res, err)
	}
	if got := tksStages(t, w.s); !slices.Equal(got, tksWant(store.TopicStageAbandoned)) {
		t.Fatalf("stages %v after the next write, want the alias add stage abandoned", got)
	}
	if _, err := a.Publish(context.Background()); !errors.Is(err, store.ErrTopicLeaseLost) {
		t.Errorf("publish after the abandonment = %v, want ErrTopicLeaseLost", err)
	}
	if got := testkit.ReadTopicKeyState(t, w.s, w.owner, display).Written; len(got) != len(w.keys)+1 {
		t.Errorf("%d keys, want the Topic's and the next write's one alias only", len(got))
	}

	for range tcuMaxBatches {
		if _, _, found := tcuStep(t, w.s); !found {
			break
		}
	}
	if got := tksStages(t, w.s); len(got) != 0 {
		t.Errorf("stages %v after clean-up, want the abandoned record deleted", got)
	}
	tpCheckCounters(t, w.s, w.owner)
}

// tksWalkWorld is a store whose owner holds one Topic with a live value of
// the least size, and dead of a larger size, removed by a mark: the rows a walk
// from the largest down must read past.
func tksWalkWorld(t *testing.T, dead int) (*tkWorld, store.TopicSeedKey, []byte) {
	t.Helper()
	s, rec := tpOpenRecorded(t)
	w := &tkWorld{s: s, rec: rec, owner: tpOwnerA, keys: [3]store.TopicSeedKey(testkit.TopicStoreKeys)}
	live := testkit.TopicAddValueOfSize(0, testkit.TopicStoreValueMinSize)
	vals := append([][]byte{live}, testkit.TopicStoreValues(dead, 2*testkit.TopicStoreValueMinSize)...)
	tkSeed(t, s, w.owner, w.keys[:1], vals)
	if _, err := s.DB().Exec(`UPDATE topic_values SET removed = 1 WHERE byte_length > ?`, len(live)); err != nil {
		t.Fatalf("mark the dead values removed: %v", err)
	}
	return w, w.keys[0], live
}

// tksUnboundedLargest is the largest live value of the Topic by one statement
// over every row, the walk's answer without a bound.
func tksUnboundedLargest(t *testing.T, s *store.Store, topicID int64) int64 {
	t.Helper()
	return tpInt(t, s.DB(), `SELECT COALESCE(MAX(v.byte_length), 0)
		FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.topic_id = ? AND `+store.TopicValueLiveSQL, topicID)
}

// tksCheckWalk walks the Topic's largest live value in snapshots, and fails
// unless every snapshot stays within the read bound, each entry is read once
// (entries is how many there are down to the live one) and the answer is the
// unbounded walk's and the staged check's.
func tksCheckWalk(t *testing.T, w *tkWorld, key store.TopicSeedKey, entries int64) []store.TopicLargestSnapshot {
	t.Helper()
	topicID := tpTopicID(t, w.s, w.owner, key)
	ownerID := tpOwnerID(t, w.s, w.owner)
	snaps, err := w.s.WalkLargestLive(context.Background(), ownerID, topicID)
	if err != nil || len(snaps) == 0 {
		t.Fatalf("walk: %d snapshots, %v", len(snaps), err)
	}
	var total int64
	for i, sn := range snaps {
		total += sn.Read
		if sn.Read > store.TopicValueReadBound {
			t.Errorf("snapshot %d read %d entries, want at most the read bound %d", i, sn.Read, store.TopicValueReadBound)
		}
		if last := i == len(snaps)-1; sn.Decided != last || (!last && sn.Read != store.TopicValueReadBound) {
			t.Errorf("snapshot %d: decided %v, read %d, want decided only at the last and the bound read before it", i, sn.Decided, sn.Read)
		}
	}
	want := tksUnboundedLargest(t, w.s, topicID)
	if got := snaps[len(snaps)-1].Length; got != want {
		t.Errorf("the continued walk found %d, the unbounded walk %d", got, want)
	}
	if total != entries {
		t.Errorf("the walk read %d entries in %d snapshots, want each of the %d once", total, len(snaps), entries)
	}

	a := tksBegin(t, w.s, w.owner, key.Written, tkKeys(t, testkit.TopicAliasPlatypus))
	facts, err := tksCheck(a, true)
	if err != nil || len(facts) != 1 || facts[0].LargestValue != want {
		t.Errorf("staged check = (%+v, %v), want the largest live value %d", facts, err, want)
	}
	if err := a.Release(context.Background()); err != nil {
		t.Errorf("release: %v", err)
	}
	return snaps
}

func TestStagedTopicAliasAdd_LargestValueWalkNeverPassesTheReadBoundAndEqualsAnUnboundedWalk(t *testing.T) {
	bound := store.TopicValueReadBound
	for _, dead := range []int{0, bound - 1, bound, bound + 1, 2*bound + bound/2} {
		t.Run(fmt.Sprintf("%d dead entries above the live one in one length", dead), func(t *testing.T) {
			w, key, live := tksWalkWorld(t, dead)
			snaps := tksCheckWalk(t, w, key, int64(dead+1))
			if want := (dead + bound) / bound; len(snaps) != want {
				t.Errorf("%d snapshots, want %d", len(snaps), want)
			}
			if got := snaps[len(snaps)-1].Length; got != int64(len(live)) {
				t.Errorf("the walk found %d, want the live value's %d", got, len(live))
			}
			// Beyond the read bound a single transaction cannot answer.
			_, _, err := tkAddAliases(t, w.s, w.owner, key.Written, tkKeys(t, testkit.TopicAliasPlatypus), true)
			if wantStage := dead >= bound; errors.Is(err, store.ErrTopicMustStage) != wantStage || (!wantStage && err != nil) {
				t.Errorf("single-transaction alias add over %d dead entries: %v, want ErrTopicMustStage %v", dead, err, wantStage)
			}
		})
	}

	t.Run("the read-bound scenario: two dead lengths, a walk resumed mid-length", func(t *testing.T) {
		s, _ := tpOpenRecorded(t)
		key := testkit.TopicStoreKeys[0]
		sc := testkit.SeedTopicAliasReadBound(t, s, tpOwnerA, key.Written)
		dead := int64(len(sc.DeadLarge) + len(sc.DeadMid))
		if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE removed = 1`); got != dead || dead <= int64(bound) {
			t.Fatalf("premise: %d value rows marked removed, want the %d dead values (more than the read bound %d), kept", got, dead, bound)
		}
		w := &tkWorld{s: s, owner: tpOwnerA}
		snaps := tksCheckWalk(t, w, key, dead+1)
		if want := []int64{int64(bound), dead + 1 - int64(bound)}; len(snaps) != 2 || snaps[0].Read != want[0] || snaps[1].Read != want[1] {
			t.Errorf("snapshots %+v, want reads %v", snaps, want)
		}
		if got := snaps[len(snaps)-1].Length; got != int64(len(sc.Live)) {
			t.Errorf("the walk found %d, want the live value's %d", got, len(sc.Live))
		}
		before := tkSnap(t, s, tpOwnerA, key.Written)
		if _, _, err := tkAddAliases(t, s, tpOwnerA, key.Written, tkKeys(t, testkit.TopicAliasPlatypus), true); !errors.Is(err, store.ErrTopicMustStage) {
			t.Errorf("single-transaction alias add = %v, want ErrTopicMustStage", err)
		}
		tkSame(t, "a single-transaction alias add that must stage", before, tkSnap(t, s, tpOwnerA, key.Written))
	})
}
