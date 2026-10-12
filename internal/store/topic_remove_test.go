package store_test

// Scope: the Topic remove and delete visible commits (Epic 8 Task 15;
// SR-2.5, SR-3.3, SR-5.4, SR-5.5, SR-8.1, SR-8.2, Resolutions 42, 52 and 61)
// in topic_remove.go, topic_purge.go and topic_embedstate.go.
//
// Covered: the remove's rows deleted inline at exactly the row budget and
// marked, with no row deleted, one value over it and at the single-transaction
// limit; the last-value remove deleting the Topic, leaving its rows to
// clean-up when the inline read would pass the read bound; a visible commit's
// mark replacing an abandoned remove stage's; the delete inline at the
// budget, one over it, and with stored rows (live and removed but not yet
// purged) passing it, and always one transaction with no stage or lease; the
// read-bound signal through hash collisions; removed values and deleted Topics
// invisible to every read, count and presence check, whether their rows were
// deleted or left; a removed value re-added and a deleted Topic's key
// re-created in its new written form; malformed requests; and the statement
// plans of every new statement are in schema_plan_test.go. After each case usage and Topic counts equal
// totals recomputed from the live rows, and a second owner's identical Topic
// is untouched; the record hook (tpOpen) fails the test on any limit
// violation of a recorded transaction.
//
// Not here: results and tiers (internal/core), waiting on a held lease
// (core's topics_staging_test.go), vectors (none exists before Epic 15a).
// Helpers are trm-prefixed.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// trmSnapshot is what a second owner's rows and counters hold.
type trmSnapshot struct {
	Usage                                store.TopicUsage
	Values, Index, Removed, Topics, Keys int64
	TopicCountSums                       int64
}

func trmSnap(t *testing.T, s *store.Store, owner string) trmSnapshot {
	t.Helper()
	db, id := s.DB(), tpOwnerID(t, s, owner)
	usage, err := s.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	values, index := trmRowCounts(t, s, owner)
	return trmSnapshot{
		Usage: usage, Values: values, Index: index,
		Removed: tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE owner_id = ? AND removed = 1`, id),
		Topics:  tpInt(t, db, `SELECT COUNT(*) FROM topics WHERE owner_id = ? AND state = 'live'`, id),
		Keys:    tpInt(t, db, `SELECT COUNT(*) FROM topic_keys WHERE owner_id = ?`, id),
		TopicCountSums: tpInt(t, db, `SELECT COALESCE(SUM(live_values + live_bytes + position_counter), 0)
			FROM topics WHERE owner_id = ?`, id),
	}
}

// trmRowCounts is the owner's stored value rows and value-index rows.
func trmRowCounts(t *testing.T, s *store.Store, owner string) (values, index int64) {
	t.Helper()
	id := tpOwnerID(t, s, owner)
	valueIdx, _ := store.TopicIndexNames(id)
	return tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE owner_id = ?`, id),
		tpInt(t, s.DB(), `SELECT COUNT(*) FROM `+valueIdx)
}

// trmKeyDocs is how many key-document rows the owner's key index holds for the Topic.
func trmKeyDocs(t *testing.T, s *store.Store, owner string, topicID int64) int64 {
	t.Helper()
	_, keyIdx := store.TopicIndexNames(tpOwnerID(t, s, owner))
	return tpInt(t, s.DB(), `SELECT COUNT(*) FROM `+keyIdx+` WHERE rowid = ?`, topicID)
}

// trmCheckCounters recomputes the owner's usage and each of its Topics' counts
// from the rows the shared liveness rule keeps live (stage-aware: a staging or
// abandoned stage's marks have no effect) and compares them with what the
// records hold.
func trmCheckCounters(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	db, id := s.DB(), tpOwnerID(t, s, owner)
	usage, err := s.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	const liveRow = store.TopicValueLiveSQL + ` AND tp.state = 'live'`
	want := store.TopicUsage{
		TopicsUsed: tpInt(t, db, `SELECT COUNT(*) FROM topics WHERE owner_id = ? AND state = 'live'`, id),
		ValuesUsed: tpInt(t, db, `SELECT COUNT(*) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id
			WHERE v.owner_id = ? AND `+liveRow, id),
	}
	want.BytesUsed = tpInt(t, db, `SELECT COALESCE(SUM(v.byte_length), 0) FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id
			WHERE v.owner_id = ? AND `+liveRow, id) +
		tpInt(t, db, `SELECT COALESCE(SUM(k.key_bytes), 0) FROM topic_keys k JOIN topics tp ON tp.topic_id = k.topic_id
			WHERE tp.owner_id = ? AND tp.state = 'live'`, id)
	if usage != want {
		t.Errorf("usage = %+v, recomputed %+v", usage, want)
	}
	rows, err := db.Query(`SELECT tp.topic_id, tp.state, tp.live_values, tp.live_bytes,
			(SELECT COUNT(*) FROM topic_values v WHERE v.topic_id = tp.topic_id AND `+liveRow+`),
			(SELECT COALESCE(SUM(v.byte_length), 0) FROM topic_values v WHERE v.topic_id = tp.topic_id AND `+liveRow+`),
			(SELECT COUNT(*) FROM topic_keys k WHERE k.topic_id = tp.topic_id)
		FROM topics tp WHERE tp.owner_id = ?`, id)
	if err != nil {
		t.Fatalf("read topics: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var topic, liveValues, liveBytes, n, sum, keys int64
		var state string
		if err := rows.Scan(&topic, &state, &liveValues, &liveBytes, &n, &sum, &keys); err != nil {
			t.Fatalf("scan topic: %v", err)
		}
		if state == "live" && (liveValues != n || liveBytes != sum || keys == 0) {
			t.Errorf("live topic %d counts (values, bytes, keys) = (%d, %d, %d), recomputed (%d, %d, >0)", topic, liveValues, liveBytes, keys, n, sum)
		}
		if state == "deleted" && (liveValues != 0 || liveBytes != 0 || keys != 0 || trmKeyDocs(t, s, owner, topic) != 0) {
			t.Errorf("deleted topic %d counts (values, bytes, keys) = (%d, %d, %d), want zeros and no key document", topic, liveValues, liveBytes, keys)
		}
	}
}

// trmDeletedRows is the rows the transaction's delete statements removed from
// one table class.
func trmDeletedRows(tx store.TopicTxStats, table store.TopicTable) int64 {
	var n int64
	for _, st := range tx.Statements {
		if st.Table == table && st.Kind == store.TopicStmtDelete {
			n += st.Rows
		}
	}
	return n
}

func trmRemove(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey, vals [][]byte) store.TopicRemoveResult {
	t.Helper()
	res, err := s.RemoveTopicValues(context.Background(), store.TopicRemoveRequest{Owner: owner, FoldedKey: key.Folded, Values: vals})
	if err != nil {
		t.Fatalf("remove: %v", err)
	}
	if !res.Tx.Committed || res.Tx.Kind != store.TopicTxVisibleCommit {
		t.Errorf("remove transaction = kind %q, committed %v, want a committed visible commit", res.Tx.Kind, res.Tx.Committed)
	}
	return res
}

func trmDelete(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey) store.TopicDeleteResult {
	t.Helper()
	res, err := s.DeleteTopic(context.Background(), store.TopicDeleteRequest{Owner: owner, FoldedKey: key.Folded})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	return res
}

func trmUsage(t *testing.T, s *store.Store, owner string) store.TopicUsage {
	t.Helper()
	u, err := s.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	return u
}

// trmGet reads every live value of the Topic of key, in order.
func trmGet(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey) ([][]byte, bool) {
	t.Helper()
	q := store.TopicGetQuery{Owner: owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: int64(testkit.TopicStoreRemoveAtLimit) * 2}
	page, err := s.ReadTopicGet(context.Background(), q)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	var out [][]byte
	for _, v := range page.Values {
		out = append(out, v.Bytes)
	}
	return out, page.Found
}

// trmWantReads fails unless every read of the owner's Topic of key shows
// exactly want: get (by key and by number), list, owners, usage and status.
func trmWantReads(t *testing.T, what string, s *store.Store, owner string, key store.TopicSeedKey, number int64, want [][]byte) {
	t.Helper()
	ctx := context.Background()
	got, found := trmGet(t, s, owner, key)
	if len(want) == 0 {
		if found {
			t.Errorf("%s: get by key found the Topic", what)
		}
		if page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, ByNumber: true, TopicNumber: number, AfterPosition: -1, Limit: 1}); err != nil || page.Found {
			t.Errorf("%s: get by number = found %v, err %v, want not found", what, page.Found, err)
		}
		for _, r := range tqListAll(t, s, owner, 2) {
			if r.FoldedKey == key.Folded {
				t.Errorf("%s: list shows the Topic", what)
			}
		}
		return
	}
	if !found || !slices.EqualFunc(got, want, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Errorf("%s: get = %d values (found %v), want the %d remaining in order", what, len(got), found, len(want))
	}
	var listed int64 = -1
	for _, r := range tqListAll(t, s, owner, 2) {
		if r.FoldedKey == key.Folded {
			listed = r.Values
		}
	}
	if listed != int64(len(want)) {
		t.Errorf("%s: list count = %d, want %d", what, listed, len(want))
	}
}

// trmWorld is what trmWorld seeds besides the Topic under test.
type trmWorldInfo struct {
	// Number is the Topic under test's owner-local number.
	Number int64
	// Base is owner A's usage with only its other Topic (tpKeyTwo, two
	// minimum-size values), which stays beside the Topic under test: the
	// usage once that Topic is gone.
	Base store.TopicUsage
	// Other is owner B's rows and counters, which no call here may change.
	Other trmSnapshot
}

// trmWorld seeds owner A's other Topic, then the owner-A Topic under test
// (tpKeyOne, vals, plus a second key when withAlias), then owner B's Topic
// under the same key and some of the same values.
func trmWorld(t *testing.T, s *store.Store, vals [][]byte, withAlias bool) trmWorldInfo {
	t.Helper()
	tpDistinct(t, s, tpOwnerA, tpKeyTwo, 2)
	base := trmUsage(t, s, tpOwnerA)
	keys := []store.TopicSeedKey{tpKeyOne}
	if withAlias {
		keys = append(keys, tpKeys3)
	}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: tpOwnerA, Keys: keys, Values: tpSeedValues(vals)}); err != nil {
		t.Fatalf("seed the Topic: %v", err)
	}
	tpSeed(t, s, tpOwnerB, tpKeyOne, tpSeedValues(vals[:min(len(vals), 3)]))
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	return trmWorldInfo{Number: tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, topic), Base: base, Other: trmSnap(t, s, tpOwnerB)}
}

// trmWantNoLease fails if the owner holds a lease.
func trmWantNoLease(t *testing.T, s *store.Store, owner string) {
	t.Helper()
	if n := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_owners WHERE owner_id = ? AND lease_stage_id IS NOT NULL`, tpOwnerID(t, s, owner)); n != 0 {
		t.Errorf("the owner holds a lease: a remove or delete never takes one")
	}
}

// trmWantStatus fails unless the owner's status usage equals its counters.
func trmWantStatus(t *testing.T, what string, s *store.Store, owner string) {
	t.Helper()
	if got, want := tstRead(t, s, owner).Usage, trmUsage(t, s, owner); got != want {
		t.Errorf("%s: status usage = %+v, want the counters %+v", what, got, want)
	}
}

// trmWantOther fails unless owner B is as it was and both owners' counters
// equal their recomputed totals.
func trmWantOther(t *testing.T, s *store.Store, before trmSnapshot) {
	t.Helper()
	if got := trmSnap(t, s, tpOwnerB); got != before {
		t.Errorf("the second owner's rows and counters = %+v, want %+v", got, before)
	}
	trmCheckCounters(t, s, tpOwnerA)
	trmCheckCounters(t, s, tpOwnerB)
}

// TestTopicRemove_VisibleCommitDeletesInlineOnlyWithinTheRowBudget: removing
// values from a Topic that keeps one live value deletes their value rows and
// value-index rows (one set statement each) when they land at most at the row
// budget, and otherwise deletes none and marks the values removed (a visible
// commit's mark, no removing stage); either way the values are not live at
// once and usage and the Topic's counts fall by exactly the removed values.
func TestTopicRemove_VisibleCommitDeletesInlineOnlyWithinTheRowBudget(t *testing.T) {
	cases := []struct {
		name   string
		remove int
		inline bool
	}{
		{"at the inline count", testkit.TopicStoreRemoveInlineValues, true},
		{"one value over it", testkit.TopicStoreRemoveDeferredValues, false},
		{"at the single-transaction limit", testkit.TopicStoreRemoveAtLimit, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tpOpen(t)
			vals := testkit.TopicStoreBulkValues(tc.remove + 1)
			w := trmWorld(t, s, vals, false)
			before := trmUsage(t, s, tpOwnerA)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			res := trmRemove(t, s, tpOwnerA, tpKeyOne, vals[:tc.remove])

			if !res.Found || res.Deleted || res.RowsDeleted != tc.inline {
				t.Errorf("result = found %v, deleted %v, rows deleted %v, want found, not deleted, rows deleted %v", res.Found, res.Deleted, res.RowsDeleted, tc.inline)
			}
			for i, r := range res.Removed {
				if !r {
					t.Fatalf("value %d reported not removed", i)
				}
			}
			after := trmUsage(t, s, tpOwnerA)
			if want := before.ValuesUsed - int64(tc.remove); after.ValuesUsed != want || after.TopicsUsed != before.TopicsUsed ||
				after.BytesUsed != before.BytesUsed-tpBytesOf(vals[:tc.remove]) {
				t.Errorf("usage = %+v from %+v, want it down by exactly %d values and %d bytes", after, before, tc.remove, tpBytesOf(vals[:tc.remove]))
			}
			if state, _, live, liveBytes := tsTopicCounts(t, s.DB(), topic); state != "live" || live != 1 || liveBytes != int64(len(vals[tc.remove])) {
				t.Errorf("Topic = %q with %d values, %d bytes, want live with the one value left", state, live, liveBytes)
			}
			valueRows, indexRows := trmRowCounts(t, s, tpOwnerA)
			deleted, marked := trmDeletedRows(res.Tx, store.TopicTableValues), tpInt(t, s.DB(),
				`SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND removed = 1 AND removed_by IS NULL`, topic)
			if tc.inline {
				if valueRows != rowsBefore-int64(tc.remove) || indexRows != valueRows || deleted != int64(tc.remove) || marked != 0 ||
					trmDeletedRows(res.Tx, store.TopicTableValueIndex) != int64(tc.remove) {
					t.Errorf("rows after = %d values, %d index; deleted %d, marked %d; want %d rows left and the removed rows deleted, none marked",
						valueRows, indexRows, deleted, marked, rowsBefore-int64(tc.remove))
				}
				if got := res.Tx.BudgetRows(); got != store.TopicRowBudget {
					t.Errorf("budgeted rows = %d, want exactly the budget %d", got, store.TopicRowBudget)
				}
				if res.Tx.StatementCount(store.TopicTableValues) != 1 || res.Tx.StatementCount(store.TopicTableValueIndex) != 1 {
					t.Errorf("statements on values %d, value index %d, want one set statement each",
						res.Tx.StatementCount(store.TopicTableValues), res.Tx.StatementCount(store.TopicTableValueIndex))
				}
			} else {
				if valueRows != rowsBefore || indexRows != rowsBefore || deleted != 0 || marked != int64(tc.remove) ||
					res.Tx.StatementCount(store.TopicTableValueIndex) != 0 {
					t.Errorf("rows after = %d values, %d index; deleted %d, marked %d; want every row left and %d marked removed",
						valueRows, indexRows, deleted, marked, tc.remove)
				}
				if res.Tx.BudgetRows() > store.TopicRowBudget {
					t.Errorf("budgeted rows = %d, want within the budget", res.Tx.BudgetRows())
				}
			}
			trmWantReads(t, "after the remove", s, tpOwnerA, tpKeyOne, w.Number, vals[tc.remove:])
			for i := 0; i < tc.remove; i += max(1, tc.remove/3) {
				if n, live := tsLive(t, s, tpOwnerA, topic, vals[i]); live || (!tc.inline && n != 1) || (tc.inline && n != 0) {
					t.Errorf("removed value %d: by-bytes lookup finds %d rows, live %v", i, n, live)
				}
			}
			trmWantStatus(t, "after the remove", s, tpOwnerA)
			trmWantOther(t, s, w.Other)
		})
	}
}

// TestTopicRemove_ReportsEachValueAndChangesNothingWhenNothingMatches: the
// outcome is per value by exact bytes; a repeat call, a key no live Topic has
// and an owner with no record all find nothing and write nothing.
func TestTopicRemove_ReportsEachValueAndChangesNothingWhenNothingMatches(t *testing.T) {
	s := tpOpen(t)
	vals := testkit.TopicStoreValues(4, testkit.TopicStoreValueMinSize)
	w := trmWorld(t, s, vals, false)
	absent := []byte(testkit.TopicAddValueFirst)

	res := trmRemove(t, s, tpOwnerA, tpKeyOne, [][]byte{vals[0], absent, vals[1]})
	if !res.Found || res.Deleted || !slices.Equal(res.Removed, []bool{true, false, true}) {
		t.Fatalf("remove = %+v, want found, not deleted, [removed, absent, removed]", res)
	}
	state := tpState(t, s.DB())
	for name, req := range map[string]store.TopicRemoveRequest{
		"the same values again":  {Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: [][]byte{vals[0], vals[1]}},
		"a key no Topic has":     {Owner: tpOwnerA, FoldedKey: tpKeys3.Folded, Values: [][]byte{vals[2]}},
		"values the Topic lacks": {Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: [][]byte{absent}},
	} {
		got, err := s.RemoveTopicValues(context.Background(), req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.Deleted || got.RowsDeleted || slices.Contains(got.Removed, true) {
			t.Errorf("%s: result %+v, want nothing removed", name, got)
		}
		if got.Found != (name == "the same values again" || name == "values the Topic lacks") {
			t.Errorf("%s: found = %v", name, got.Found)
		}
		if after := tpState(t, s.DB()); after != state {
			t.Errorf("%s: changed the database: %+v, was %+v", name, after, state)
		}
	}
	trmWantOther(t, s, w.Other)

	// An owner with no record has no Topics: nothing is found and no record is created.
	empty := tpOpen(t)
	got, err := empty.RemoveTopicValues(context.Background(), store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: vals[:1]})
	if err != nil || got.Found || slices.Contains(got.Removed, true) || tpState(t, empty.DB()) != (tpDBState{}) {
		t.Errorf("remove for an owner with no record = %+v, err %v, state %+v, want nothing found and nothing written", got, err, tpState(t, empty.DB()))
	}
}

// TestTopicRemove_LastValueDeletesTheTopic: removing the Topic's last live
// value, in one call or the rest after a partial remove, records the Topic
// deleted, deletes its key rows and key document and frees its usage whole, and
// the key resolves to nothing; the rows go inline within the budget and are
// left, invisible, past it.
func TestTopicRemove_LastValueDeletesTheTopic(t *testing.T) {
	cases := []struct {
		name   string
		count  int
		first  int // values removed by a first, partial call
		inline bool
	}{
		{"every value in one call", 3, 0, true},
		{"the rest after a partial remove", 4, 2, true},
		{"rows over the budget are left", 2*testkit.TopicStoreRemoveDeferredValues - 1, testkit.TopicStoreRemoveDeferredValues + 99, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tpOpen(t)
			vals := testkit.TopicStoreBulkValues(tc.count)
			w := trmWorld(t, s, vals, true)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			if tc.first > 0 {
				trmRemove(t, s, tpOwnerA, tpKeyOne, vals[:tc.first])
			}
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			res := trmRemove(t, s, tpOwnerA, tpKeyOne, vals[tc.first:])
			if !res.Found || !res.Deleted || res.RowsDeleted != tc.inline {
				t.Errorf("result = found %v, deleted %v, rows deleted %v, want a deleted Topic, rows deleted %v", res.Found, res.Deleted, res.RowsDeleted, tc.inline)
			}
			if state, _, live, liveBytes := tsTopicCounts(t, s.DB(), topic); state != "deleted" || live != 0 || liveBytes != 0 {
				t.Errorf("Topic = %q with %d values, %d bytes, want deleted with zeros", state, live, liveBytes)
			}
			if got := trmUsage(t, s, tpOwnerA); got != w.Base {
				t.Errorf("usage = %+v, want only the other Topic's %+v", got, w.Base)
			}
			for _, key := range []store.TopicSeedKey{tpKeyOne, tpKeys3} {
				if tsKeyAddressed(t, s, key) {
					t.Errorf("key %q still resolves to a live Topic", key.Folded)
				}
			}
			valueRows, indexRows := trmRowCounts(t, s, tpOwnerA)
			if tc.inline && (valueRows != 2 || indexRows != 2) {
				t.Errorf("rows left = %d values, %d index, want only the other Topic's two", valueRows, indexRows)
			}
			if !tc.inline && (valueRows != rowsBefore || indexRows != rowsBefore || trmDeletedRows(res.Tx, store.TopicTableValues) != 0 ||
				trmDeletedRows(res.Tx, store.TopicTableValueIndex) != 0) {
				t.Errorf("rows = %d values, %d index, was %d; want every row left to clean-up", valueRows, indexRows, rowsBefore)
			}
			trmWantReads(t, "after the last value", s, tpOwnerA, tpKeyOne, w.Number, nil)
			trmWantOther(t, s, w.Other)
		})
	}
}

// TestTopicRemove_LastValueRemoveOverTheInlineReadLeavesTheRowsToCleanUp: the
// by-bytes lookups of a remove of all of a Topic's 501 to 1,000 live values
// stay within the read bound, but the inline deletion's read of the stored
// values would pass it (SR-8.1, SR-5.4), so the remove never asks for
// staging: it commits one visible commit that records the Topic deleted and
// leaves every row to clean-up. The rows are still stored yet invisible to
// every read, usage is freed exactly and the recorded reads stay within the bound.
func TestTopicRemove_LastValueRemoveOverTheInlineReadLeavesTheRowsToCleanUp(t *testing.T) {
	for _, count := range []int{testkit.TopicStoreRemoveDeferredValues, testkit.TopicStoreRemoveAtLimit} {
		t.Run(fmt.Sprintf("%d values", count), func(t *testing.T) {
			s := tpOpen(t)
			vals := testkit.TopicStoreBulkValues(count)
			w := trmWorld(t, s, vals, false)
			topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)

			res := trmRemove(t, s, tpOwnerA, tpKeyOne, vals)
			if !res.Found || !res.Deleted || res.RowsDeleted {
				t.Errorf("result = found %v, deleted %v, rows deleted %v, want a deleted Topic with its rows left", res.Found, res.Deleted, res.RowsDeleted)
			}
			for i, r := range res.Removed {
				if !r {
					t.Fatalf("value %d reported not removed", i)
				}
			}
			if res.Tx.ValueRowsRead > store.TopicValueReadBound || res.Tx.BudgetRows() > store.TopicRowBudget {
				t.Errorf("transaction read %d entries and budgeted %d rows, want both within the bounds", res.Tx.ValueRowsRead, res.Tx.BudgetRows())
			}
			if trmDeletedRows(res.Tx, store.TopicTableValues) != 0 || trmDeletedRows(res.Tx, store.TopicTableValueIndex) != 0 {
				t.Errorf("the commit deleted value rows, want none")
			}
			if valueRows, indexRows := trmRowCounts(t, s, tpOwnerA); valueRows != rowsBefore || indexRows != rowsBefore {
				t.Errorf("rows = %d values, %d index, was %d; want every row left", valueRows, indexRows, rowsBefore)
			}
			if state, _, live, liveBytes := tsTopicCounts(t, s.DB(), topic); state != "deleted" || live != 0 || liveBytes != 0 {
				t.Errorf("Topic = %q with %d values, %d bytes, want deleted with zeros", state, live, liveBytes)
			}
			if got := trmUsage(t, s, tpOwnerA); got != w.Base {
				t.Errorf("usage = %+v, want only the other Topic's %+v", got, w.Base)
			}
			if tsKeyAddressed(t, s, tpKeyOne) {
				t.Errorf("the key still resolves to a live Topic")
			}
			trmWantReads(t, "after the last-value remove", s, tpOwnerA, tpKeyOne, w.Number, nil)
			trmWantStatus(t, "after the last-value remove", s, tpOwnerA)
			trmWantOther(t, s, w.Other)
		})
	}
}

// TestTopicRemove_VisibleCommitMarkClearsAnAbandonedRemoveStagesMark: a value
// carrying an abandoned remove stage's mark (removed = 1 with that stage as
// removed_by) is still live; a visible-commit remove that leaves values behind
// (more than the inline limit) marks it removed with no removing stage, so it
// is not live, and the Topic and owner counters equal the recomputed totals.
func TestTopicRemove_VisibleCommitMarkClearsAnAbandonedRemoveStagesMark(t *testing.T) {
	s := tpOpen(t)
	db := s.DB()
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
	w := trmWorld(t, s, vals, false)
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	res, err := db.Exec(`INSERT INTO topic_stages (owner_id, kind, state) VALUES (?, 'remove', 'abandoned')`, tpOwnerID(t, s, tpOwnerA))
	if err != nil {
		t.Fatalf("insert the abandoned stage: %v", err)
	}
	stage, _ := res.LastInsertId()
	if _, err := db.Exec(`UPDATE topic_values SET removed = 1, removed_by = ? WHERE topic_id = ? AND position = 0`, stage, topic); err != nil {
		t.Fatalf("mark the value: %v", err)
	}
	if n, live := tsLive(t, s, tpOwnerA, topic, vals[0]); n != 1 || !live {
		t.Fatalf("premise: the value is found %d times, live %v, want one live row", n, live)
	}

	got := trmRemove(t, s, tpOwnerA, tpKeyOne, vals[:testkit.TopicStoreRemoveDeferredValues])
	if !got.Found || got.Deleted || got.RowsDeleted {
		t.Fatalf("result = found %v, deleted %v, rows deleted %v, want rows left and the Topic kept", got.Found, got.Deleted, got.RowsDeleted)
	}
	if n, live := tsLive(t, s, tpOwnerA, topic, vals[0]); n != 1 || live {
		t.Errorf("after the remove the value is found %d times, live %v, want one row, not live", n, live)
	}
	if n := tpInt(t, db, `SELECT COUNT(*) FROM topic_values WHERE topic_id = ? AND position = 0 AND removed = 1 AND removed_by IS NULL`, topic); n != 1 {
		t.Errorf("the value's mark was not replaced by a visible commit's mark")
	}
	trmWantReads(t, "after the remove", s, tpOwnerA, tpKeyOne, w.Number, vals[testkit.TopicStoreRemoveDeferredValues:])
	trmWantOther(t, s, w.Other)
}

// TestTopicDelete_DeletesInlineOnlyWithinTheLimitsAndIsOneTransaction: a
// delete records the Topic deleted, frees its keys and key document and its
// usage (the Topic record's live values, their bytes and every key's bytes)
// from counters alone, and deletes the stored rows inline only when they fit
// the row budget and the read bound: at the budget they go, one stored value
// over it, or with removed-but-unpurged rows pushing the stored count past it,
// none does. It is always one visible commit that takes no stage or lease.
func TestTopicDelete_DeletesInlineOnlyWithinTheLimitsAndIsOneTransaction(t *testing.T) {
	cases := []struct {
		name    string
		stored  int
		removed int // removed (and left marked) before the delete
		alias   bool
		inline  bool
	}{
		{"a small Topic through its second key", 3, 0, true, true},
		{"at the inline count", testkit.TopicStoreDeleteInlineValues, 0, false, true},
		{"one stored value over it", testkit.TopicStoreDeleteDeferredValues, 0, false, false},
		{"live values within the budget, stored rows past it", testkit.TopicStoreRemoveAtLimit + 1, testkit.TopicStoreRemoveAtLimit - 100, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tpOpen(t)
			vals := testkit.TopicStoreBulkValues(tc.stored)
			w := trmWorld(t, s, vals, tc.alias)
			if tc.removed > 0 {
				if r := trmRemove(t, s, tpOwnerA, tpKeyOne, vals[:tc.removed]); r.RowsDeleted || r.Deleted {
					t.Fatalf("premise: the remove deleted rows or the Topic: %+v", r)
				}
			}
			live := tc.stored - tc.removed
			rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)
			key := tpKeyOne
			if tc.alias {
				key = tpKeys3
			}

			res := trmDelete(t, s, tpOwnerA, key)
			if !res.Found || res.ValuesRemoved != int64(live) || res.RowsDeleted != tc.inline {
				t.Errorf("result = found %v, values removed %d, rows deleted %v, want found, %d, %v", res.Found, res.ValuesRemoved, res.RowsDeleted, live, tc.inline)
			}
			if got := trmUsage(t, s, tpOwnerA); got != w.Base {
				t.Errorf("usage = %+v, want only the other Topic's %+v: the Topic's values, value bytes and key bytes freed exactly", got, w.Base)
			}
			if tx := res.Tx; !tx.Committed || tx.Kind != store.TopicTxVisibleCommit || tx.BudgetRows() > store.TopicRowBudget ||
				tx.ValueRowsRead > store.TopicValueReadBound {
				t.Errorf("transaction = %+v, want one committed visible commit within the budget and the read bound", tx)
			}
			if stages := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages`); stages != 0 {
				t.Errorf("stages = %d, want none: a delete never stages", stages)
			}
			trmWantNoLease(t, s, tpOwnerA)
			valueRows, indexRows := trmRowCounts(t, s, tpOwnerA)
			if tc.inline {
				if valueRows != 2 || indexRows != 2 || trmDeletedRows(res.Tx, store.TopicTableValues) != int64(tc.stored) {
					t.Errorf("rows = %d values, %d index, %d value rows deleted; want the Topic's %d rows deleted and the other Topic's two left",
						valueRows, indexRows, trmDeletedRows(res.Tx, store.TopicTableValues), tc.stored)
				}
				if tc.stored == testkit.TopicStoreDeleteInlineValues && res.Tx.BudgetRows() != store.TopicRowBudget {
					t.Errorf("budgeted rows = %d, want exactly the budget", res.Tx.BudgetRows())
				}
			} else {
				if valueRows != rowsBefore || indexRows != rowsBefore || trmDeletedRows(res.Tx, store.TopicTableValues) != 0 ||
					trmDeletedRows(res.Tx, store.TopicTableValueIndex) != 0 || res.Tx.VectorsRemoved != 0 {
					t.Errorf("rows = %d values, %d index, was %d; want no value, index or vector row deleted", valueRows, indexRows, rowsBefore)
				}
				// The decision reads at most one entry over the inline count and no value.
				if res.Tx.ValueRowsRead != testkit.TopicStoreDeleteDeferredValues {
					t.Errorf("stored entries read = %d, want %d: no more than one past the inline count", res.Tx.ValueRowsRead, testkit.TopicStoreDeleteDeferredValues)
				}
			}
			if tsKeyAddressed(t, s, tpKeyOne) || tsKeyAddressed(t, s, tpKeys3) {
				t.Errorf("a key of the deleted Topic still resolves")
			}
			trmWantReads(t, "after the delete", s, tpOwnerA, tpKeyOne, w.Number, nil)
			trmWantOther(t, s, w.Other)

			// Deleting twice gives the same end state.
			state := tpState(t, s.DB())
			if again := trmDelete(t, s, tpOwnerA, key); again.Found || again.ValuesRemoved != 0 || again.RowsDeleted {
				t.Errorf("second delete = %+v, want not found", again)
			}
			if after := tpState(t, s.DB()); after != state {
				t.Errorf("second delete changed the database: %+v, was %+v", after, state)
			}
		})
	}
}

// TestTopicDelete_OfAnOwnerOrKeyWithNothingWritesNothing: an owner with no
// record has no Topics, so a delete finds nothing and creates nothing.
func TestTopicDelete_OfAnOwnerOrKeyWithNothingWritesNothing(t *testing.T) {
	s := tpOpen(t)
	if res := trmDelete(t, s, tpOwnerA, tpKeyOne); res.Found || res.ValuesRemoved != 0 {
		t.Errorf("delete for an owner with no record = %+v, want not found", res)
	}
	if got := tpState(t, s.DB()); got != (tpDBState{}) {
		t.Errorf("state = %+v, want empty: no owner record is created", got)
	}
	tpDistinct(t, s, tpOwnerA, tpKeyOne, 2)
	before := tpState(t, s.DB())
	if res := trmDelete(t, s, tpOwnerA, tpKeyTwo); res.Found {
		t.Errorf("delete of a key no Topic has = %+v, want not found", res)
	}
	if after := tpState(t, s.DB()); after != before {
		t.Errorf("state = %+v, want %+v", after, before)
	}
}

// TestTopicDelete_FarOverEveryThresholdIsStillOneTransaction: a Topic whose
// stored values reach the read bound through hash collisions is deleted in
// one visible commit that reads no more than the inline decision needs, takes
// no stage or lease, leaves every row, and frees usage at once.
func TestTopicDelete_FarOverEveryThresholdIsStillOneTransaction(t *testing.T) {
	s, rec := tpOpenRecorded(t)
	c := testkit.TopicStoreHashCollisions()
	tpDistinct(t, s, tpOwnerA, tpKeyTwo, 2)
	base := trmUsage(t, s, tpOwnerA)
	testkit.SeedTopicHashCollisions(t, s, tpOwnerA, tpKeyOne, c)
	number := tpInt(t, s.DB(), `SELECT topic_number FROM topics WHERE topic_id = ?`, tpTopicID(t, s, tpOwnerA, tpKeyOne))
	rowsBefore, _ := trmRowCounts(t, s, tpOwnerA)
	n := len(rec.Records())

	res := trmDelete(t, s, tpOwnerA, tpKeyOne)
	if !res.Found || res.ValuesRemoved != int64(len(c.Values)) || res.RowsDeleted {
		t.Errorf("result = %+v, want found, %d values removed, rows left", res, len(c.Values))
	}
	if recs := rec.Records()[n:]; len(recs) != 1 || recs[0].Kind != store.TopicTxVisibleCommit || !recs[0].Committed {
		t.Errorf("transactions = %+v, want the one visible commit", recs)
	}
	if res.Tx.ValueRowsRead != testkit.TopicStoreDeleteDeferredValues {
		t.Errorf("entries read = %d, want %d (never the Topic's %d)", res.Tx.ValueRowsRead, testkit.TopicStoreDeleteDeferredValues, len(c.Values))
	}
	if valueRows, _ := trmRowCounts(t, s, tpOwnerA); valueRows != rowsBefore {
		t.Errorf("value rows = %d, was %d", valueRows, rowsBefore)
	}
	if stages := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages`); stages != 0 {
		t.Errorf("stages = %d, want none", stages)
	}
	trmWantNoLease(t, s, tpOwnerA)
	if got := trmUsage(t, s, tpOwnerA); got != base {
		t.Errorf("usage = %+v, want %+v", got, base)
	}
	trmWantReads(t, "after the delete", s, tpOwnerA, tpKeyOne, number, nil)
	trmCheckCounters(t, s, tpOwnerA)
}

// TestTopicRemove_ReadBoundSignalRollsBackAndChangesNothing: a remove whose
// by-bytes lookup would read past the read bound returns ErrTopicMustStage,
// rolls back and changes nothing, even beside a value that could be removed;
// a bucket of exactly the bound's entries is still read and removed.
func TestTopicRemove_ReadBoundSignalRollsBackAndChangesNothing(t *testing.T) {
	t.Run("one entry past the bound must stage", func(t *testing.T) {
		s := tpOpen(t)
		c := testkit.TopicStoreHashCollisions()
		testkit.SeedTopicHashCollisions(t, s, tpOwnerA, tpKeyOne, c)
		extra := []byte(testkit.TopicAddValueSecond)
		tpSeed(t, s, tpOwnerA, tpKeyOne, []store.TopicSeedValue{{Bytes: extra}})
		tpDistinct(t, s, tpOwnerB, tpKeyOne, 2)
		before, usage, other := tpState(t, s.DB()), trmUsage(t, s, tpOwnerA), trmSnap(t, s, tpOwnerB)

		for name, vals := range map[string][][]byte{"the colliding value": {c.Target}, "beside a removable value": {extra, c.Target}} {
			res, err := s.RemoveTopicValues(context.Background(), store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: vals})
			if !errors.Is(err, store.ErrTopicMustStage) {
				t.Fatalf("%s: err = %v, want ErrTopicMustStage", name, err)
			}
			if res.Tx.Committed || res.Tx.ValueRowsRead > store.TopicValueReadBound {
				t.Errorf("%s: transaction committed %v, read %d entries, want a rollback within the bound", name, res.Tx.Committed, res.Tx.ValueRowsRead)
			}
			if after := tpState(t, s.DB()); after != before {
				t.Errorf("%s: changed the database: %+v, was %+v", name, after, before)
			}
			if got := trmUsage(t, s, tpOwnerA); got != usage {
				t.Errorf("%s: usage = %+v, want %+v", name, got, usage)
			}
		}
		if n, live := tsLive(t, s, tpOwnerA, tpTopicID(t, s, tpOwnerA, tpKeyOne), extra); n != 1 || !live {
			t.Errorf("the removable value is found %d times, live %v, want still live", n, live)
		}
		trmWantOther(t, s, other)
	})
	t.Run("exactly the bound is read", func(t *testing.T) {
		s := tpOpen(t)
		target := []byte(testkit.TopicAddValueFirst)
		testkit.SeedTopicReadBoundBucket(t, s, tpOwnerA, tpKeyOne, target, 0)
		res := trmRemove(t, s, tpOwnerA, tpKeyOne, [][]byte{target})
		if !res.Removed[0] || res.Tx.ValueRowsRead != store.TopicValueReadBound {
			t.Errorf("remove = %+v, want the value removed after reading exactly %d entries", res, store.TopicValueReadBound)
		}
		trmCheckCounters(t, s, tpOwnerA)
	})
}

// TestTopicLiveness_RemovedValuesVanishFromEveryReadAndCanBeAddedAgain: values
// removed by a visible commit whose rows were left (marked) are in no read,
// count or presence check; an add of one reports it new and stores it at the
// Topic's next position beside the old row.
func TestTopicLiveness_RemovedValuesVanishFromEveryReadAndCanBeAddedAgain(t *testing.T) {
	s := tpOpen(t)
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
	w := trmWorld(t, s, vals, false)
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	removed, kept := vals[:testkit.TopicStoreRemoveDeferredValues], vals[testkit.TopicStoreRemoveDeferredValues:]
	if res := trmRemove(t, s, tpOwnerA, tpKeyOne, removed); res.RowsDeleted {
		t.Fatalf("premise: the rows were deleted inline")
	}

	trmWantReads(t, "after the remove", s, tpOwnerA, tpKeyOne, w.Number, kept)
	trmWantStatus(t, "after the remove", s, tpOwnerA)
	for _, r := range tqOwnersAll(t, s, 100) {
		if r.Owner == tpOwnerA && r.Usage.ValuesUsed != w.Base.ValuesUsed+int64(len(kept)) {
			t.Errorf("owners lists %d values for the owner, want the live ones", r.Usage.ValuesUsed)
		}
	}
	if n, live := tsLive(t, s, tpOwnerA, topic, removed[0]); n != 1 || live {
		t.Errorf("removed value: %d rows by bytes, live %v, want one row, not live", n, live)
	}
	positionsBefore := tpInt(t, s.DB(), `SELECT position_counter FROM topics WHERE topic_id = ?`, topic)

	res := tpAdd(t, s, tpOwnerA, tpKeyOne, [][]byte{removed[0], kept[0]})
	if !slices.Equal(res.Present, []bool{false, true}) || res.Created {
		t.Fatalf("add = present %v, created %v, want the removed value new and the kept one present", res.Present, res.Created)
	}
	rows := tpValueRows(t, s.DB(), topic)
	if last := rows[len(rows)-1]; last.Position != positionsBefore || string(last.Bytes) != string(removed[0]) {
		t.Errorf("the re-added value is at position %d, want the next position %d", last.Position, positionsBefore)
	}
	if n, live := tsLive(t, s, tpOwnerA, topic, removed[0]); n != 2 || !live {
		t.Errorf("re-added value: %d rows by bytes, live %v, want the old row and the new live one", n, live)
	}
	trmWantOther(t, s, w.Other)
}

// TestTopicLiveness_DeletedTopicVanishesAndItsKeyIsFreeToCreateAnew: a Topic
// deleted with its rows left is in no read, count or presence check; its key
// is free, and an add under another casing of it creates a new Topic that
// takes that written form and does not find the old values present.
func TestTopicLiveness_DeletedTopicVanishesAndItsKeyIsFreeToCreateAnew(t *testing.T) {
	s := tpOpen(t)
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreDeleteDeferredValues)
	w := trmWorld(t, s, vals, false)
	topic := tpTopicID(t, s, tpOwnerA, tpKeyOne)
	if res := trmDelete(t, s, tpOwnerA, tpKeyOne); res.RowsDeleted {
		t.Fatalf("premise: the rows were deleted inline")
	}
	trmWantReads(t, "after the delete", s, tpOwnerA, tpKeyOne, w.Number, nil)
	trmWantStatus(t, "after the delete", s, tpOwnerA)
	if got := trmUsage(t, s, tpOwnerA); got != w.Base {
		t.Errorf("usage = %+v, want %+v", got, w.Base)
	}

	upper := store.TopicSeedKey{Written: testkit.TopicKeyPlaceholderUpper, Folded: tpKeyOne.Folded}
	res := tpAdd(t, s, tpOwnerA, upper, vals[:2])
	if !res.Created || slices.Contains(res.Present, true) {
		t.Fatalf("add under the freed key = created %v, present %v, want a new Topic with nothing present", res.Created, res.Present)
	}
	fresh := tpTopicID(t, s, tpOwnerA, upper)
	if fresh == topic {
		t.Errorf("the re-created Topic reuses the deleted Topic's record")
	}
	var shown string
	for _, r := range tqListAll(t, s, tpOwnerA, 2) {
		if r.FoldedKey == tpKeyOne.Folded {
			shown = r.DisplayKey
		}
	}
	if shown != testkit.TopicKeyPlaceholderUpper {
		t.Errorf("display key = %q, want the new first add's written form %q", shown, testkit.TopicKeyPlaceholderUpper)
	}
	if got, found := trmGet(t, s, tpOwnerA, tpKeyOne); !found || len(got) != 2 {
		t.Errorf("get of the re-created Topic = %d values, found %v, want its two", len(got), found)
	}
	trmWantOther(t, s, w.Other)
}

// TestTopicRemoveDelete_MalformedRequestsAreProgrammerErrors: a request no core
// caller builds is refused before any transaction, writes nothing and names no
// owner, key or value in its error.
func TestTopicRemoveDelete_MalformedRequestsAreProgrammerErrors(t *testing.T) {
	s, rec := tpOpenRecorded(t)
	vals := testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
	good := store.TopicRemoveRequest{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded, Values: vals}
	cases := []struct {
		name string
		edit func(r *store.TopicRemoveRequest)
		want error
	}{
		{"over the single-transaction limit", func(r *store.TopicRemoveRequest) {
			r.Values = testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveOverLimit)
		}, store.ErrTopicRemoveTooManyValues},
		{"no owner", func(r *store.TopicRemoveRequest) { r.Owner = "" }, nil},
		{"no key", func(r *store.TopicRemoveRequest) { r.FoldedKey = "" }, nil},
		{"no values", func(r *store.TopicRemoveRequest) { r.Values = nil }, nil},
		{"an empty value", func(r *store.TopicRemoveRequest) { r.Values = [][]byte{vals[0], {}} }, nil},
		{"a repeated value", func(r *store.TopicRemoveRequest) { r.Values = [][]byte{vals[0], vals[0]} }, nil},
	}
	check := func(name string, err error, want error) {
		t.Helper()
		if err == nil || (want != nil && !errors.Is(err, want)) {
			t.Errorf("%s: err = %v, want a refusal %v", name, err, want)
			return
		}
		for _, secret := range []string{tpOwnerA, tpKeyOne.Folded, string(vals[0])} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s: the error text holds submitted text: %q", name, err.Error())
			}
		}
	}
	for _, tc := range cases {
		req := good
		tc.edit(&req)
		_, err := s.RemoveTopicValues(context.Background(), req)
		check(tc.name, err, tc.want)
	}
	for name, req := range map[string]store.TopicDeleteRequest{"delete without an owner": {FoldedKey: tpKeyOne.Folded}, "delete without a key": {Owner: tpOwnerA}} {
		_, err := s.DeleteTopic(context.Background(), req)
		check(name, err, nil)
	}
	if n := len(rec.Records()); n != 0 {
		t.Errorf("transactions = %d, want none", n)
	}
	if got := tpState(t, s.DB()); got != (tpDBState{}) {
		t.Errorf("state = %+v, want empty", got)
	}
}
