package store_test

// Scope: the Topic clean-up batches (Epic 8 Task 3; SR-8.4 part, SR-8.1
// part, SR-2.3, SR-2.4, Resolutions 46 and 63) in topic_purge.go:
// FindTopicCleanup and RunTopicCleanupBatch, one batch at a time.
//
// Covered: one batch of each kind, the five kinds in discovery order, each
// reached through the state a real commit or stage leaves (values removed by a
// visible commit, by a published remove stage, stored under a deleted Topic
// or staged by an abandoned add; the marks of an abandoned remove stage; the
// stage references of a published add; finished stages; a deleted Topic
// describing nothing); a backlog bigger than one batch drained batch by
// batch with no partial state to any read; every batch committed as one
// spaced clean-up transaction within the row budget, with one set statement
// per table and writes only in its kind's tables; the purge batch under two
// models held to the vector cap; idempotence (a batch of finished work
// commits and changes nothing); a stage still staging never touched, its
// rows, marks and record surviving until the sweep abandons it; discovery
// across owners with each batch writing one owner's rows only. After every
// batch every read (get, list, usage, status) equals what it was, usage and
// Topic counts equal totals recomputed from the live rows, and at the end the
// state passes testkit.CheckTopicConsistency and every recorded transaction
// passes the testkit checks (limits, holds, spacing).
// Merge regressions also bound examined candidates (protected and duplicate
// rows included), measure linked SQLite VM work as live sources grow, retain
// sparse finished-stage candidates, and recheck discovery's progress hint.
//
// Not here: the loop, its pauses and its intervals (internal/worker), the
// sweep function (topic_lease_test.go), the statements' plans
// (schema_plan_test.go), results and tiers (internal/core).
//
// Time moves only on the store's Clock (tpFakeTime): the 150 ms spacing
// between batches advances it, there is no real wait. Helpers are tcu-prefixed.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// tcuPurgeRead runs the production SQL in the store's linked SQLite runtime.
// VM steps measure actual statement work, including candidates discarded before
// returning a row; a row count alone cannot detect an eager whole-source walk.
func tcuPurgeRead(t *testing.T, s *store.Store, query string, args ...int64) (numbers []int64, purge []bool, steps, scans int) {
	t.Helper()
	conn, err := s.DB().Conn(tmContext(t))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(dc any) error {
		stmt, _, err := dc.(sqlite3driver.Conn).Raw().Prepare(query)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i, arg := range args {
			if err := stmt.BindInt64(i+1, arg); err != nil {
				return err
			}
		}
		for stmt.Step() {
			numbers = append(numbers, stmt.ColumnInt64(0))
			purge = append(purge, stmt.ColumnBool(1))
		}
		steps = stmt.Status(sqlite3.STMTSTATUS_VM_STEP, false)
		scans = stmt.Status(sqlite3.STMTSTATUS_FULLSCAN_STEP, false)
		return stmt.Err()
	})
	if err != nil {
		t.Fatalf("production purge read: %v", err)
	}
	return
}

func tcuCandidates(t *testing.T, s *store.Store, owner, seed int64) ([]int64, []bool, int, int) {
	t.Helper()
	return tcuPurgeRead(t, s, store.TopicPurgeCandidatesSQL,
		owner, seed, owner, owner, owner, owner, owner, owner, store.TopicValueReadBound)
}

// Generic mark cleanup charges the raw stream before filtering protection.
// A qualifying discovery seed makes progress past a protected prefix; a seed
// which acquires protection is rechecked without changing any persisted row.
func TestTopicCleanup_GenericMarksBoundProtectedPrefixesAndRecheckSeeds(t *testing.T) {
	for _, tc := range []struct {
		kind               store.TopicCleanupKind
		column, state, sql string
	}{
		{store.TopicCleanupRemoveMarks, "removed_by", "abandoned", store.TopicRemoveMarksSQL},
		{store.TopicCleanupStageRefs, "staged_by", "published", store.TopicStageRefsSQL},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			var firstSteps int
			for _, prefix := range []int{testkit.TopicPurgeProtectedPrefix, testkit.TopicPurgeLargeMergedValues} {
				dir, s, rec, _ := tlOpen(t)
				nums := tpDistinct(t, s, tpOwnerA, tpKeyOne, prefix+tcuWork).ValueNumbers
				finished := tlTake(t, s, tpOwnerA, store.TopicStageAdd)
				if err := s.ReleaseTopicLease(tmContext(t), finished); err != nil {
					t.Fatal(err)
				}
				if _, err := s.DB().Exec(`UPDATE topic_stages SET state=? WHERE stage_id=?`, tc.state, finished.StageID()); err != nil {
					t.Fatal(err)
				}
				flag := ""
				if tc.kind == store.TopicCleanupRemoveMarks {
					flag = ",removed=1"
				}
				if _, err := s.DB().Exec(`UPDATE topic_values SET `+tc.column+`=?`+flag+` WHERE topic_id=?`, finished.StageID(), tpTopicID(t, s, tpOwnerA, tpKeyOne)); err != nil {
					t.Fatal(err)
				}
				held := tlTake(t, s, tpOwnerA, store.TopicStageMerge)
				defer s.ReleaseTopicLease(tmContext(t), held)
				if _, err := s.DB().Exec(`UPDATE topic_values SET collapsed=1,collapsed_by=? WHERE value_number IN (SELECT value_number FROM topic_values WHERE owner_id=? ORDER BY value_number LIMIT ?)`, held.StageID(), tpOwnerID(t, s, tpOwnerA), prefix); err != nil {
					t.Fatal(err)
				}
				before := tcuReads(t, s, tpOwnerA)
				stages := testkit.TopicStageStates(t, dir)
				lease, err := s.ReadTopicLease(tmContext(t), tpOwnerA)
				if err != nil {
					t.Fatal(err)
				}
				work, found, err := s.FindTopicCleanup(tmContext(t))
				if err != nil || !found || work.Kind != tc.kind {
					t.Fatalf("discovery: %+v %v %v", work, found, err)
				}
				seed := nums[prefix]
				numbers, safe, steps, scans := tcuPurgeRead(t, s, tc.sql, tpOwnerID(t, s, tpOwnerA), seed, store.TopicValueReadBound)
				if len(numbers) != store.TopicValueReadBound || numbers[0] != seed || !safe[0] || slices.Contains(safe[1:], true) || scans != 0 || steps == 0 {
					t.Fatalf("raw stream rows=%d vm=%d scans=%d", len(numbers), steps, scans)
				}
				if firstSteps == 0 {
					firstSteps = steps
				} else if steps > firstSteps {
					t.Fatalf("prefix growth expanded VM work: %d -> %d", firstSteps, steps)
				}
				// Protection arrives after discovery, including an anomalously
				// finished stage whose lease still protects its references.
				if _, err := s.DB().Exec(`UPDATE topic_stages SET state='abandoned' WHERE stage_id=?`, held.StageID()); err != nil {
					t.Fatal(err)
				}
				if _, err := s.DB().Exec(`UPDATE topic_values SET collapsed=1,collapsed_by=? WHERE value_number=?`, held.StageID(), seed); err != nil {
					t.Fatal(err)
				}
				digest := tcuDigest(t, s)
				batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
				if err != nil || batch.Rows != 0 || batch.Tx.ValueRowsRead != store.TopicValueReadBound || tcuDigest(t, s) != digest {
					t.Fatalf("stale protected seed: %+v %v", batch, err)
				}
				for range tcuWork - 1 {
					work, found, err = s.FindTopicCleanup(tmContext(t))
					if err != nil || !found || work.Kind != tc.kind {
						t.Fatalf("prefix hid eligible mark: %+v %v", work, err)
					}
					batch, err = s.RunTopicCleanupBatch(tmContext(t), work)
					if err != nil || batch.Rows != 1 || batch.Tx.ValueRowsRead != store.TopicValueReadBound {
						t.Fatalf("seeded batch: %+v %v", batch, err)
					}
				}
				if _, found, err := s.FindTopicCleanup(tmContext(t)); err != nil || found {
					t.Fatalf("protected rows rediscovered: %v %v", found, err)
				}
				if !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
					t.Fatal("mark cleanup changed live reads")
				}
				stages[len(stages)-1].State = store.TopicStageAbandoned
				if !reflect.DeepEqual(testkit.TopicStageStates(t, dir), stages) {
					t.Fatal("cleanup changed stages")
				}
				if got, err := s.ReadTopicLease(tmContext(t), tpOwnerA); err != nil || !reflect.DeepEqual(got, lease) {
					t.Fatal("cleanup changed lease")
				}
				tmCounters(t, s)
				testkit.CheckTopicTxUntagged(t, rec.Records())
			}
		})
	}
}

// Seed duplication is charged twice while each eligible value is updated once.
func TestTopicCleanup_GenericMarksChargeDuplicateCandidates(t *testing.T) {
	for _, kind := range []store.TopicCleanupKind{store.TopicCleanupRemoveMarks, store.TopicCleanupStageRefs} {
		t.Run(string(kind), func(t *testing.T) {
			_, s, rec, _ := tlOpen(t)
			if kind == store.TopicCleanupRemoveMarks {
				r := tcuStagedRemove(t, s)
				if err := r.Release(tmContext(t)); err != nil {
					t.Fatal(err)
				}
			} else {
				tcuBase(t, s)
				tcuPublishedAdd(t, s, tpKeyOne, false)
			}
			work, found, err := s.FindTopicCleanup(tmContext(t))
			if err != nil || !found || work.Kind != kind {
				t.Fatalf("discovery: %+v %v", work, err)
			}
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil || batch.Rows == 0 || batch.Tx.ValueRowsRead != batch.Rows+1 {
				t.Fatalf("duplicate candidates: %+v %v", batch, err)
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestTopicCleanup_LiveMergedSourceDoesNotExpandCandidateWork compares actual
// VM work at two source sizes. Only a sparse removed row (also the discovery
// seed) is examined; duplicate candidates cost reads but are deleted once.
func TestTopicCleanup_LiveMergedSourceDoesNotExpandCandidateWork(t *testing.T) {
	var smallBatchSteps, smallDiscoverySteps int
	for _, count := range []int{testkit.TopicPurgeSmallMergedValues, testkit.TopicPurgeLargeMergedValues} {
		t.Run(fmt.Sprintf("live=%d", count), func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			into, from, want := testkit.TopicMergeCollapseSet(count, 1)
			_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
			// Replace the fixture's final collapse with an equivalent final
			// removal, leaving its already-adjusted live counters unchanged.
			if _, err := s.DB().ExecContext(tmContext(t), `UPDATE topic_values SET removed = 1, collapsed = 0 WHERE topic_id = ? AND collapsed = 1`, source); err != nil {
				t.Fatal(err)
			}
			owner := tpOwnerID(t, s, tpOwnerA)
			seed := tpInt(t, s.DB(), `SELECT value_number FROM topic_values WHERE topic_id = ? AND removed = 1`, source)
			numbers, verdicts, batchSteps, scans := tcuCandidates(t, s, owner, seed)
			if !slices.Equal(numbers, []int64{seed, seed}) || !slices.Equal(verdicts, []bool{true, true}) || scans != 0 {
				t.Fatalf("candidate walk = %v, verdicts %v, full-scan steps %d; want only the two indexed copies of the removed row", numbers, verdicts, scans)
			}
			owners, _, discoverySteps, discoveryScans := tcuPurgeRead(t, s, store.FindTopicPurgeSQL)
			if !slices.Equal(owners, []int64{owner}) || discoveryScans != 0 {
				t.Fatalf("discovery owners %v, full-scan steps %d", owners, discoveryScans)
			}
			if count == testkit.TopicPurgeSmallMergedValues {
				smallBatchSteps, smallDiscoverySteps = batchSteps, discoverySteps
			} else if batchSteps > smallBatchSteps || discoverySteps > smallDiscoverySteps {
				t.Fatalf("live-source growth increased VM work: batch %d -> %d, discovery %d -> %d", smallBatchSteps, batchSteps, smallDiscoverySteps, discoverySteps)
			}
			if batchSteps == 0 || discoverySteps == 0 {
				t.Fatal("linked SQLite did not report VM-step measurements")
			}
			t.Logf("live source=%d: candidate VM steps=%d, discovery VM steps=%d", count, batchSteps, discoverySteps)
			before := tcuReads(t, s, tpOwnerA)
			get := store.TopicGetQuery{Owner: tpOwnerA, FoldedKey: tpKeyOne.Folded}
			if values, _ := tqGetAll(t, s, get, store.TopicValueReadBound); !reflect.DeepEqual(values, want) {
				t.Fatal("merged fixture did not expose the exact live ordered values")
			}
			work, found, err := s.FindTopicPurgeWork(tmContext(t))
			if err != nil {
				t.Fatal(err)
			}
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil {
				t.Fatal(err)
			}
			if !found || batch.Kind != store.TopicCleanupPurge || batch.Rows != 1 || batch.Tx.ValueRowsRead < batch.Rows || batch.Tx.ValueRowsRead > int64(len(numbers)) || trmDeletedRows(batch.Tx, store.TopicTableValueIndex) != 1 {
				t.Fatalf("duplicate candidate batch = %+v, found %v", batch, found)
			}
			if got := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ?`, source); got != int64(count) {
				t.Fatalf("retained %d source rows, want %d live rows", got, count)
			}
			if after := tcuReads(t, s, tpOwnerA); !reflect.DeepEqual(after, before) {
				t.Fatal("purge changed a merged live read")
			}
			if values, _ := tqGetAll(t, s, get, store.TopicValueReadBound); !reflect.DeepEqual(values, want) {
				t.Fatal("purge changed the full merged keyset")
			}
			if work, found, err := s.FindTopicPurgeWork(tmContext(t)); err != nil || found {
				t.Fatalf("cleanup after sparse purge = %+v, %v, %v", work, found, err)
			}
			if got := trmUsage(t, s, tpOwnerA).ValuesUsed; got != int64(len(want)) {
				t.Fatalf("live values=%d, want %d", got, len(want))
			}
			tmCounters(t, s)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestTopicCleanup_ProtectedPrefixIsBoundedAndDiscoverySeedMakesProgress keeps
// several read windows of active marks ahead of final collapse rows. Every
// transaction examines at most one window, purges its rechecked seed, and
// preserves the active stage, lease and marks while draining the final rows.
func TestTopicCleanup_ProtectedPrefixIsBoundedAndDiscoverySeedMakesProgress(t *testing.T) {
	dir, s, rec, _ := tlOpen(t)
	into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicPurgeProtectedPrefix, tcuWork)
	_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
	r, stage := tsrReady(t, s, tpKeyOne, from[:testkit.TopicPurgeProtectedPrefix])
	defer r.Release(tmContext(t))
	before := tcuReads(t, s, tpOwnerA)
	stages := testkit.TopicStageStates(t, dir)
	lease, err := s.ReadTopicLease(tmContext(t), tpOwnerA)
	if err != nil {
		t.Fatal(err)
	}
	for range tcuWork {
		seed := tpInt(t, s.DB(), `SELECT min(value_number) FROM topic_values WHERE topic_id = ? AND collapsed = 1`, source)
		numbers, verdicts, _, _ := tcuCandidates(t, s, tpOwnerID(t, s, tpOwnerA), seed)
		if len(numbers) != store.TopicValueReadBound {
			t.Fatalf("candidate window=%d rows, want exactly the read bound %d", len(numbers), store.TopicValueReadBound)
		}
		if numbers[0] != seed || !verdicts[0] || slices.Contains(verdicts[1:], true) {
			t.Fatalf("candidate window: %d rows, first=%d, first verdict=%v; want seed then only protected rows within the read bound", len(numbers), numbers[0], verdicts[0])
		}
		work, found, err := s.FindTopicPurgeWork(tmContext(t))
		if err != nil {
			t.Fatal(err)
		}
		batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
		if err != nil {
			t.Fatal(err)
		}
		if !found || batch.Kind != store.TopicCleanupPurge || batch.Rows != 1 || batch.Tx.ValueRowsRead < batch.Rows || batch.Tx.ValueRowsRead > store.TopicValueReadBound {
			t.Fatalf("protected-prefix batch = %+v, found %v", batch, found)
		}
		if got := tsrMarks(t, s.DB(), source, stage); got != testkit.TopicPurgeProtectedPrefix {
			t.Fatalf("active remove marks=%d, want %d", got, testkit.TopicPurgeProtectedPrefix)
		}
		if after := tcuReads(t, s, tpOwnerA); !reflect.DeepEqual(after, before) {
			t.Fatal("cleanup changed reads through active remove marks")
		}
		tmCounters(t, s)
	}
	if got := testkit.TopicStageStates(t, dir); !reflect.DeepEqual(got, stages) {
		t.Fatal("cleanup changed the active stage")
	}
	if got, err := s.ReadTopicLease(tmContext(t), tpOwnerA); err != nil || !reflect.DeepEqual(got, lease) {
		t.Fatalf("cleanup changed lease: %+v, %v; was %+v", got, err, lease)
	}
	if work, found, err := s.FindTopicPurgeWork(tmContext(t)); err != nil || found {
		t.Fatalf("cleanup did not finish final rows: %+v, %v, %v", work, found, err)
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// An elapsed admission budget still admits the safe discovery seed, then
// stops before reading duplicate/protected candidates. SQLite's statement trace
// advances only the synctest clock; no wall-clock delay or source seam is used.
func TestTopicCleanup_ExpiredPurgeHoldStopsAfterSafeSeed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, s, rec, _ := tlOpen(t)
		into, from, _ := testkit.TopicMergeCollapseSet(testkit.TopicPurgeProtectedPrefix, tcuWork)
		_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
		r, stage := tsrReady(t, s, tpKeyOne, from[:testkit.TopicPurgeProtectedPrefix])
		defer r.Release(tmContext(t))
		before := tcuReads(t, s, tpOwnerA)
		stages := testkit.TopicStageStates(t, dir)
		lease, err := s.ReadTopicLease(tmContext(t), tpOwnerA)
		if err != nil {
			t.Fatal(err)
		}
		s.DB().SetMaxOpenConns(1)
		conn, err := s.DB().Conn(tmContext(t))
		if err != nil {
			t.Fatal(err)
		}
		var traced int
		err = conn.Raw(func(dc any) error {
			return dc.(sqlite3driver.Conn).Raw().Trace(sqlite3.TRACE_STMT, func(_ sqlite3.TraceEvent, stmt, _ any) error {
				if stmt, ok := stmt.(*sqlite3.Stmt); ok && strings.HasPrefix(stmt.ExpandedSQL(), strings.Split(store.TopicPurgeCandidatesSQL, "?")[0]) {
					traced++
					// Fake time advances only while the bubble is durably blocked.
					time.Sleep(store.TopicHoldLimit / 2)
				}
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		var total int64
		for range tcuWork {
			work, found, err := s.FindTopicPurgeWork(tmContext(t))
			if err != nil || !found {
				t.Fatalf("discover guarded purge: found=%v err=%v", found, err)
			}
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil || !batch.Tx.Committed || batch.Rows != 1 || batch.Tx.ValueRowsRead != 1 || trmDeletedRows(batch.Tx, store.TopicTableValueIndex) != 1 {
				t.Fatalf("expired purge hold batch=%+v err=%v; want one safe seed read and deleted", batch, err)
			}
			total += batch.Rows
			if tsrMarks(t, s.DB(), source, stage) != testkit.TopicPurgeProtectedPrefix || !reflect.DeepEqual(tcuReads(t, s, tpOwnerA), before) {
				t.Fatal("guarded purge changed protected marks or live reads")
			}
			tmCounters(t, s)
		}
		if total != tcuWork || traced != tcuWork {
			t.Fatalf("guarded purge deleted=%d traces=%d want=%d each", total, traced, tcuWork)
		}
		if _, found, err := s.FindTopicPurgeWork(tmContext(t)); err != nil || found {
			t.Fatalf("guarded purge did not finish: found=%v err=%v", found, err)
		}
		if got := testkit.TopicStageStates(t, dir); !reflect.DeepEqual(got, stages) {
			t.Fatal("guarded purge changed active stage")
		}
		if got, err := s.ReadTopicLease(tmContext(t), tpOwnerA); err != nil || !reflect.DeepEqual(got, lease) {
			t.Fatal("guarded purge changed active lease")
		}
		testkit.CheckTopicTxUntagged(t, rec.Records())
	})
}

// TestTopicCleanup_RechecksSeedAndKeepsSparseStageCandidates changes a
// discovered seed before its transaction. Active stage protection is rechecked,
// a deleted seed is harmless, and final stage rows remain discoverable under a
// live merge target through the sparse finished-stage branches.
func TestTopicCleanup_RechecksSeedAndKeepsSparseStageCandidates(t *testing.T) {
	for _, tc := range []struct {
		name, state, mark string
		gone              bool
		wantRows          int64
	}{
		{name: "seed acquired active stage protection", state: "staging", mark: "staged_by"},
		{name: "seed already purged", gone: true},
		{name: "abandoned staging rows", state: "abandoned", mark: "staged_by", wantRows: 1},
		{name: "published remove rows", state: "published", mark: "removed_by", wantRows: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			into, from, want := testkit.TopicMergeCollapseSet(tcuKept, 1)
			_, source := testkit.SeedTopicOutstandingMerge(t, s, tpOwnerA, into, from)
			owner := tpOwnerID(t, s, tpOwnerA)
			seed := tpInt(t, s.DB(), `SELECT value_number FROM topic_values WHERE topic_id = ? AND collapsed = 1`, source)
			work, found, err := s.FindTopicPurgeWork(tmContext(t))
			if err != nil || !found || work.Kind != store.TopicCleanupPurge {
				t.Fatalf("discover seed: %+v, %v, %v", work, found, err)
			}
			if tc.gone {
				if batch, err := s.RunTopicCleanupBatch(tmContext(t), work); err != nil || batch.Rows != 1 {
					t.Fatalf("purge seed before stale work: %+v, %v", batch, err)
				}
			} else {
				kind := store.TopicStageRemove
				if tc.mark == "staged_by" {
					kind = store.TopicStageAdd
				}
				lease := tlTake(t, s, tpOwnerA, kind)
				defer s.ReleaseTopicLease(tmContext(t), lease)
				if tc.state != "staging" {
					if err := s.ReleaseTopicLease(tmContext(t), lease); err != nil {
						t.Fatal(err)
					}
					if _, err := s.DB().ExecContext(tmContext(t), `UPDATE topic_stages SET state = ? WHERE stage_id = ?`, tc.state, lease.StageID()); err != nil {
						t.Fatal(err)
					}
				}
				mark := `UPDATE topic_values SET ` + tc.mark + ` = ?`
				if tc.state != "staging" {
					mark += `, collapsed = 0`
				}
				if tc.mark == "removed_by" {
					mark += `, removed = 1`
				}
				if _, err := s.DB().ExecContext(tmContext(t), mark+` WHERE owner_id = ? AND value_number = ?`, lease.StageID(), owner, seed); err != nil {
					t.Fatal(err)
				}
				if _, err := s.TestOnlyReconcileTopicAwaitingPurge(tmContext(t), tpOwnerA); err != nil {
					t.Fatal(err)
				}
				if tc.wantRows != 0 {
					// Discover again after removing the collapse flag: the
					// old hint must not hide a missing sparse candidate path.
					work, found, err = s.FindTopicPurgeWork(tmContext(t))
					if err != nil || !found || work.Kind != store.TopicCleanupPurge {
						t.Fatalf("discover final stage row under live merged target: %+v, %v, %v", work, found, err)
					}
				}
			}
			numbers, verdicts, _, _ := tcuCandidates(t, s, owner, seed)
			if slices.Contains(verdicts, true) != (tc.wantRows != 0) || (tc.gone && len(numbers) != 0) {
				t.Fatalf("rechecked seed candidates=%v, verdicts=%v, want purge=%v", numbers, verdicts, tc.wantRows != 0)
			}
			before := tcuReads(t, s, tpOwnerA)
			digest := tcuDigest(t, s)
			batch, err := s.RunTopicCleanupBatch(tmContext(t), work)
			if err != nil || !batch.Tx.Committed || batch.Rows != tc.wantRows || batch.Tx.ValueRowsRead < batch.Rows || batch.Tx.ValueRowsRead > int64(len(numbers)) || (tc.wantRows == 0 && batch.Tx.ValueRowsRead != int64(len(numbers))) {
				t.Fatalf("rechecked seed batch = %+v, %v; want rows=%d, reads=%d", batch, err, tc.wantRows, len(numbers))
			}
			if tc.wantRows == 0 && tcuDigest(t, s) != digest {
				t.Fatal("stale/protected seed changed persistent state")
			}
			if after := tcuReads(t, s, tpOwnerA); !reflect.DeepEqual(after, before) {
				t.Fatal("rechecked seed changed live reads")
			}
			if got := trmUsage(t, s, tpOwnerA).ValuesUsed; got != int64(len(want)) {
				t.Fatalf("live count=%d, want %d", got, len(want))
			}
			tmCounters(t, s)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestTopicCleanup_MergedSourceWithNoLiveOwnedTarget remains a purge path
// when the target was deleted or cannot be resolved under the source owner.
// The latter uses another owner's valid Topic ID to exercise the missing
// owner-scoped lookup without disabling foreign keys or creating orphan rows.
func TestTopicCleanup_MergedSourceWithNoLiveOwnedTarget(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing-owned-target=%v", missing), func(t *testing.T) {
			s, rec, _ := tpOpenTimed(t)
			into, source, _ := tmOutstanding(t, s, testkit.TopicMergeDeferredCount)
			owner := tpOwnerID(t, s, tpOwnerA)
			tpDistinct(t, s, tpOwnerB, tpKeyOne, tcuKept)
			if missing {
				other := tpInt(t, s.DB(), `SELECT topic_id FROM topics WHERE owner_id = ?`, tpOwnerID(t, s, tpOwnerB))
				bytes := tpInt(t, s.DB(), `SELECT sum(byte_length) FROM topic_values WHERE topic_id = ?`, source)
				if _, err := s.DB().ExecContext(tmContext(t), `UPDATE topics SET merged_into = ? WHERE topic_id = ?`, other, source); err != nil {
					t.Fatal(err)
				}
				// Those source rows now have no live owned destination. Keep
				// the fixture's visible counters consistent with that state.
				if _, err := s.DB().ExecContext(tmContext(t), `UPDATE topics SET live_values = live_values - ?, live_bytes = live_bytes - ? WHERE topic_id = ?`, testkit.TopicMergeDeferredCount, bytes, into); err != nil {
					t.Fatal(err)
				}
				if _, err := s.DB().ExecContext(tmContext(t), `UPDATE topic_owners SET values_used = values_used - ?, bytes_used = bytes_used - ? WHERE owner_id = ?`, testkit.TopicMergeDeferredCount, bytes, owner); err != nil {
					t.Fatal(err)
				}
			} else {
				trmDelete(t, s, tpOwnerA, tpKeyOne)
				if got := tpInt(t, s.DB(), `SELECT count(*) FROM topics WHERE topic_id = ? AND state = 'deleted'`, into); got != 1 {
					t.Fatal("premise: target was not recorded deleted")
				}
			}
			if missing {
				if _, err := s.TestOnlyReconcileTopicAwaitingPurge(tmContext(t), tpOwnerA); err != nil {
					t.Fatal(err)
				}
			}
			seed := tpInt(t, s.DB(), `SELECT min(value_number) FROM topic_values WHERE topic_id = ?`, source)
			numbers, verdicts, _, _ := tcuCandidates(t, s, owner, seed)
			if len(numbers) != store.TopicValueReadBound || slices.Contains(verdicts, false) {
				t.Fatalf("non-live target candidates: rows=%d, verdicts=%v", len(numbers), verdicts)
			}
			otherBefore := trmSnap(t, s, tpOwnerB)
			ctx := tmContext(t)
			purge, err := s.ReadTopicAwaitingPurge(ctx, tpOwnerA)
			if err != nil || purge.Count != purge.Recomputed || purge.Count < testkit.TopicMergeDeferredCount {
				t.Fatalf("premise: purge backlog=%+v, err=%v", purge, err)
			}
			remaining := purge.Count
			rows := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE owner_id = ?`, owner)
			for remaining > 0 {
				work, found, err := s.FindTopicPurgeWork(ctx)
				if err != nil || !found {
					t.Fatalf("discover purge with %d rows remaining: found=%v, err=%v", remaining, found, err)
				}
				batch, err := s.RunTopicCleanupBatch(ctx, work)
				if err != nil || !batch.Tx.Committed || batch.Rows <= 0 || batch.Rows > remaining {
					t.Fatalf("purge with %d rows remaining: batch=%+v, err=%v", remaining, batch, err)
				}
				remaining -= batch.Rows
				rows -= batch.Rows
				if got := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE owner_id = ?`, owner); got != rows {
					t.Fatalf("owner rows=%d, want %d after committed purge", got, rows)
				}
				tmCounters(t, s)
			}
			if work, found, err := s.FindTopicPurgeWork(ctx); err != nil || found {
				t.Fatalf("purge remains after exact backlog drained: work=%+v, found=%v, err=%v", work, found, err)
			}
			if got := tpInt(t, s.DB(), `SELECT count(*) FROM topic_values WHERE topic_id = ?`, source); got != 0 {
				t.Fatalf("%d rows remain under the merged source", got)
			}
			if got := trmSnap(t, s, tpOwnerB); got != otherBefore {
				t.Fatal("cleanup changed the other owner's rows or counters")
			}
			tmCounters(t, s)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

const (
	// tcuWork is how many values the small cases stage, remove or abandon,
	// and tcuKept how many stay live beside them.
	tcuWork = 3
	tcuKept = 2
	// tcuMaxBatches bounds a drain: a loop that never ends fails the test.
	tcuMaxBatches = 20
)

// tcuBatch is one expected batch: its kind and the rows it changes.
type tcuBatch struct {
	kind store.TopicCleanupKind
	rows int64
}

// tcuWrites is the table classes a clean-up transaction wrote, other than
// its spacing record, sorted.
func tcuWrites(tx store.TopicTxStats) []string {
	var out []string
	for _, st := range tx.Statements {
		name := string(st.Table)
		if st.Table == store.TopicTableBookkeeping {
			if st.Bookkeeping == store.TopicBookBatchSpacing {
				continue
			}
			name += ":" + string(st.Bookkeeping)
		}
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// tcuWantWrites is where each kind's batch may write.
var tcuWantWrites = map[store.TopicCleanupKind][]string{
	store.TopicCleanupPurge:       {string(store.TopicTableValueIndex), string(store.TopicTableValues)},
	store.TopicCleanupRemoveMarks: {string(store.TopicTableValues)},
	store.TopicCleanupStageRefs:   {string(store.TopicTableValues)},
	store.TopicCleanupStages:      {string(store.TopicTableBookkeeping) + ":" + string(store.TopicBookStage)},
	store.TopicCleanupTopics:      {string(store.TopicTableBookkeeping) + ":" + string(store.TopicBookTopic)},
}

// tcuStep runs the next batch of outstanding work, or reports none.
func tcuStep(t *testing.T, s *store.Store) (store.TopicCleanupWork, store.TopicCleanupBatch, bool) {
	t.Helper()
	ctx := context.Background()
	work, found, err := s.FindTopicCleanup(ctx)
	if err != nil {
		t.Fatalf("find clean-up: %v", err)
	}
	if !found {
		return work, store.TopicCleanupBatch{}, false
	}
	b, err := s.RunTopicCleanupBatch(ctx, work)
	if err != nil {
		t.Fatalf("run a %s batch: %v", work.Kind, err)
	}
	if b.Kind != work.Kind {
		t.Fatalf("a %s batch reported kind %s", work.Kind, b.Kind)
	}
	return work, b, true
}

// tcuRunKind runs batches while the next outstanding work is of kind.
func tcuRunKind(t *testing.T, s *store.Store, kind store.TopicCleanupKind) {
	t.Helper()
	for range tcuMaxBatches {
		work, found, err := s.FindTopicCleanup(context.Background())
		if err != nil || !found || work.Kind != kind {
			if err != nil {
				t.Fatalf("find clean-up: %v", err)
			}
			return
		}
		tcuStep(t, s)
	}
	t.Fatalf("%s work did not finish in %d batches", kind, tcuMaxBatches)
}

// tcuOwnerReads is what every read returns for one owner.
type tcuOwnerReads struct {
	Usage  store.TopicUsage
	Status store.TopicOwnerStatus
	List   []store.TopicListRow
	Gets   map[string][][]byte
}

// tcuReads reads, for each owner with a record, usage, status, the whole list
// and the whole content of every listed Topic.
func tcuReads(t *testing.T, s *store.Store, owners ...string) []tcuOwnerReads {
	t.Helper()
	var out []tcuOwnerReads
	for _, owner := range owners {
		if _, found, err := s.LookupTopicOwner(context.Background(), owner); err != nil || !found {
			continue
		}
		r := tcuOwnerReads{Usage: trmUsage(t, s, owner), Status: tstRead(t, s, owner),
			List: tqListAll(t, s, owner, 2), Gets: map[string][][]byte{}}
		for _, row := range r.List {
			vals, found := trmGet(t, s, owner, store.TopicSeedKey{Folded: row.FoldedKey})
			if !found {
				t.Fatalf("a listed Topic is not found by get")
			}
			r.Gets[row.FoldedKey] = vals
		}
		out = append(out, r)
	}
	return out
}

// tcuDigest is a digest of every Topic table's rows, marks and states, so a
// batch that changed nothing can be told from one that changed a mark.
func tcuDigest(t *testing.T, s *store.Store) string {
	t.Helper()
	db := s.DB()
	var out []int64
	for _, q := range []string{
		`SELECT COUNT(*), COALESCE(SUM(removed), 0), COALESCE(SUM(removed_by), 0), COALESCE(SUM(staged_by), 0), COALESCE(SUM(value_number), 0), COALESCE(SUM(collapsed), 0), COALESCE(SUM(collapsed_by), 0) FROM topic_values`,
		`SELECT COUNT(*), COALESCE(SUM(stage_id), 0), COALESCE(SUM(state = 'staging'), 0), COALESCE(SUM(state = 'published'), 0) FROM topic_stages`,
		`SELECT COUNT(*), COALESCE(SUM(topic_id), 0), COALESCE(SUM(state = 'deleted'), 0), COALESCE(SUM(live_values), 0) FROM topics`,
		`SELECT COUNT(*) FROM topic_keys`,
		`SELECT COALESCE(SUM(topics_used + values_used + bytes_used + COALESCE(lease_stage_id, 0)), 0) FROM topic_owners`,
	} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]int64, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatalf("digest: %v", err)
			}
			out = append(out, vals...)
		}
		_ = rows.Close()
	}
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		if _, found, _ := s.LookupTopicOwner(context.Background(), owner); found {
			v, i := trmRowCounts(t, s, owner)
			out = append(out, v, i)
		}
	}
	return fmt.Sprint(out)
}

// tcuCheckCounters checks both owners' counters against recomputed totals.
func tcuCheckCounters(t *testing.T, s *store.Store) {
	t.Helper()
	for _, owner := range []string{tpOwnerA, tpOwnerB} {
		if _, found, _ := s.LookupTopicOwner(context.Background(), owner); found {
			trmCheckCounters(t, s, owner)
		}
	}
}

// tcuBase seeds each owner's one live Topic of tcuKept values, which clean-up
// never touches.
func tcuBase(t *testing.T, s *store.Store) {
	t.Helper()
	tpDistinct(t, s, tpOwnerA, tpKeyOne, tcuKept)
	tpDistinct(t, s, tpOwnerB, tpKeyOne, tcuKept)
}

// tcuWorkValues is the values the small cases stage or remove.
func tcuWorkValues(extra int) [][]byte {
	return testkit.TopicStoreValues(tcuWork+extra, testkit.TopicStoreValueMinSize)
}

// tcuAbandonedAdd leaves an abandoned add stage of tcuWork values under key
// for owner (the Topic it created recorded deleted, its key free).
func tcuAbandonedAdd(t *testing.T, s *store.Store, owner string, key store.TopicSeedKey) {
	t.Helper()
	a, err := s.BeginStagedTopicAdd(context.Background(), tpAddReq(owner, key, tcuWorkValues(0)))
	if err != nil {
		t.Fatalf("begin the staged add: %v", err)
	}
	tsReady(t, a)
	if err := a.Release(context.Background()); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// tcuPublishedAdd publishes an add stage of tcuWork values under key; with
// beside set they are distinct from the base Topic's values.
func tcuPublishedAdd(t *testing.T, s *store.Store, key store.TopicSeedKey, beside bool) {
	t.Helper()
	vals := tcuWorkValues(0)
	if beside {
		vals = tcuWorkValues(tcuKept)[tcuKept:]
	}
	a := tsBegin(t, s, key, vals)
	tsReady(t, a)
	if _, err := a.Publish(context.Background()); err != nil {
		t.Fatalf("publish: %v", err)
	}
}

// tcuStagedRemove stages a remove of the first tcuWork of a Topic of
// tcuWork+tcuKept values under tpKeyTwo, and returns it.
func tcuStagedRemove(t *testing.T, s *store.Store) *store.StagedTopicRemove {
	t.Helper()
	vals := tcuWorkValues(tcuKept)
	tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(vals))
	r, _ := tsrReady(t, s, tpKeyTwo, vals[:tcuWork])
	return r
}

// tcuCases is each kind's way in: a state a real commit or stage leaves, and
// the work totals draining it takes, in order, with the rows each kind changes. The
// work Topic is tpKeyTwo of owner A; keptRows is the value rows of owner A
// that remain at the end (its base Topic's, and the work Topic's when the
// Topic is kept).
var tcuCases = []struct {
	name     string
	build    func(t *testing.T, s *store.Store)
	batches  []tcuBatch
	keptRows int64
}{
	{"values removed by a visible commit: a deferred backlog",
		func(t *testing.T, s *store.Store) {
			vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
			tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(vals))
			trmRemove(t, s, tpOwnerA, tpKeyTwo, vals[:testkit.TopicStoreRemoveDeferredValues])
		},
		[]tcuBatch{
			{store.TopicCleanupPurge, int64(testkit.TopicStoreRemoveDeferredValues)}},
		tcuKept + 1},
	{"values removed by a published remove stage over the inline limit",
		func(t *testing.T, s *store.Store) {
			vals := testkit.TopicStoreBulkValues(testkit.TopicStoreRemoveDeferredValues + 1)
			tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(vals))
			r, _ := tsrReady(t, s, tpKeyTwo, vals[:testkit.TopicStoreRemoveDeferredValues])
			if _, err := r.Publish(context.Background()); err != nil {
				t.Fatalf("publish: %v", err)
			}
		},
		[]tcuBatch{
			{store.TopicCleanupPurge, int64(testkit.TopicStoreRemoveDeferredValues)},
			{store.TopicCleanupStages, 1}},
		tcuKept + 1},
	{"values stored under a deleted Topic: a deferred backlog",
		func(t *testing.T, s *store.Store) {
			tpSeed(t, s, tpOwnerA, tpKeyTwo, tpSeedValues(testkit.TopicStoreBulkValues(testkit.TopicStoreDeleteDeferredValues)))
			trmDelete(t, s, tpOwnerA, tpKeyTwo)
		},
		[]tcuBatch{
			{store.TopicCleanupPurge, int64(testkit.TopicStoreDeleteDeferredValues)},
			{store.TopicCleanupTopics, 1}},
		tcuKept},
	{"values staged by an abandoned add stage",
		func(t *testing.T, s *store.Store) { tcuAbandonedAdd(t, s, tpOwnerA, tpKeyTwo) },
		[]tcuBatch{{store.TopicCleanupPurge, tcuWork}, {store.TopicCleanupStages, 1}, {store.TopicCleanupTopics, 1}},
		tcuKept},
	{"the marks of an abandoned remove stage: the values stay live",
		func(t *testing.T, s *store.Store) {
			if err := tcuStagedRemove(t, s).Release(context.Background()); err != nil {
				t.Fatalf("release: %v", err)
			}
		},
		[]tcuBatch{{store.TopicCleanupRemoveMarks, tcuWork}, {store.TopicCleanupStages, 1}},
		tcuKept + tcuWork + tcuKept},
	{"the stage references of a published add that created its Topic",
		func(t *testing.T, s *store.Store) { tcuPublishedAdd(t, s, tpKeyTwo, false) },
		[]tcuBatch{{store.TopicCleanupStageRefs, tcuWork}, {store.TopicCleanupStages, 1}},
		tcuKept + tcuWork},
	{"the stage references of a published add to an existing Topic",
		func(t *testing.T, s *store.Store) { tcuPublishedAdd(t, s, tpKeyOne, true) },
		[]tcuBatch{{store.TopicCleanupStageRefs, tcuWork}, {store.TopicCleanupStages, 1}},
		tcuKept + tcuWork},
	{"a finished stage nothing references",
		func(t *testing.T, s *store.Store) {
			tcuPublishedAdd(t, s, tpKeyTwo, false)
			tcuRunKind(t, s, store.TopicCleanupStageRefs)
		},
		[]tcuBatch{{store.TopicCleanupStages, 1}},
		tcuKept + tcuWork},
	{"a deleted Topic describing nothing",
		func(t *testing.T, s *store.Store) {
			tpDistinct(t, s, tpOwnerA, tpKeyTwo, tcuWork)
			trmDelete(t, s, tpOwnerA, tpKeyTwo)
		},
		[]tcuBatch{{store.TopicCleanupTopics, 1}},
		tcuKept},
}

// TestTopicCleanup_OneBatchOfEachKindDrainsItsWorkInOrder: each state a
// commit or stage leaves is drained to the exact per-kind totals listed, in
// discovery order, each one committed spaced clean-up transaction within the
// row budget with one set statement per table, writing only in its kind's
// tables, making bounded progress until the listed total has changed, and
// changing no read: get, list, usage and status equal what they were before
// the first batch and counters equal recomputed totals after every one. At the
// end nothing is outstanding, only the kept rows remain, and every batch's
// work run again commits and changes nothing (idempotence).
func TestTopicCleanup_OneBatchOfEachKindDrainsItsWorkInOrder(t *testing.T) {
	for _, c := range tcuCases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			dir, s, rec, _ := tlOpen(t)
			tcuBase(t, s)
			c.build(t, s)
			owners := []string{tpOwnerA, tpOwnerB}
			before := tcuReads(t, s, owners...)

			var works []store.TopicCleanupWork
			for _, want := range c.batches {
				var changed int64
				for changed < want.rows {
					i := len(works)
					beforePurge, err := s.ReadTopicAwaitingPurge(ctx, tpOwnerA)
					if err != nil {
						t.Fatal(err)
					}
					work, b, found := tcuStep(t, s)
					if !found {
						t.Fatalf("batch %d: nothing outstanding, want a %s batch", i, want.kind)
					}
					works = append(works, work)
					if b.Kind != want.kind || b.Rows <= 0 || b.Rows > want.rows-changed {
						t.Fatalf("batch %d = %s changing %d rows, want %s progressing within %d remaining rows", i, b.Kind, b.Rows, want.kind, want.rows-changed)
					}
					changed += b.Rows
					if b.Tx.ValueRowsRead > store.TopicValueReadBound {
						t.Fatalf("batch %d read %d values, over the read bound", i, b.Tx.ValueRowsRead)
					}
					if !b.Tx.Committed || b.Tx.Kind != store.TopicTxCleanup || !b.Tx.Batch {
						t.Errorf("batch %d transaction = kind %q, batch %v, committed %v, want a committed clean-up batch", i, b.Tx.Kind, b.Tx.Batch, b.Tx.Committed)
					}
					if b.Tx.BudgetRows() > store.TopicRowBudget {
						t.Errorf("batch %d changed %d budgeted rows, over the budget", i, b.Tx.BudgetRows())
					}
					if err := testkit.CheckTopicTxOneSetStatement(b.Tx); err != nil {
						t.Errorf("batch %d: %v", i, err)
					}
					afterPurge, err := s.ReadTopicAwaitingPurge(ctx, tpOwnerA)
					if err != nil {
						t.Fatal(err)
					}
					if afterPurge.Count != afterPurge.Recomputed {
						t.Fatal("cleanup count differs from recomputation")
					}
					writes := slices.Clone(tcuWantWrites[want.kind])
					if beforePurge.Count > afterPurge.Count {
						writes = append(writes, string(store.TopicTableBookkeeping)+":"+string(store.TopicBookOwner))
						slices.Sort(writes)
					}
					if got := tcuWrites(b.Tx); !slices.Equal(got, writes) {
						t.Errorf("batch %d wrote to %v, want only %v", i, got, writes)
					}
					if got := tcuReads(t, s, owners...); !reflect.DeepEqual(got, before) {
						t.Errorf("batch %d changed a read:\n got %+v\nwant %+v", i, got, before)
					}
					tcuCheckCounters(t, s)
				}
			}

			if work, found, err := s.FindTopicCleanup(ctx); err != nil || found {
				t.Errorf("after the listed batches: found %v (%s), err %v, want nothing outstanding", found, work.Kind, err)
			}
			if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE owner_id = ?`, tpOwnerID(t, s, tpOwnerA)); got != c.keptRows {
				t.Errorf("owner A holds %d value rows, want %d", got, c.keptRows)
			}
			if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE removed = 1 OR removed_by IS NOT NULL OR staged_by IS NOT NULL`); got != 0 {
				t.Errorf("%d value rows still carry a mark or a stage reference", got)
			}
			if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages`) + tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics WHERE state = 'deleted'`); got != 0 {
				t.Errorf("%d finished stage or deleted Topic records remain", got)
			}
			testkit.CheckTopicConsistency(t, dir)

			digest := tcuDigest(t, s)
			for i, work := range works {
				b, err := s.RunTopicCleanupBatch(ctx, work)
				if err != nil || b.Rows != 0 || !b.Tx.Committed {
					t.Errorf("batch %d run again = %d rows, committed %v, err %v, want a committed batch changing nothing", i, b.Rows, b.Tx.Committed, err)
				}
				if got := tcuDigest(t, s); got != digest {
					t.Errorf("batch %d run again changed the state", i)
				}
			}
			if got := tcuReads(t, s, owners...); !reflect.DeepEqual(got, before) {
				t.Errorf("the batches run again changed a read")
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// TestTopicCleanup_ADeletedTopicBacklogIsCleanedTwoRecordsAtATime: with more
// deleted Topics than one transaction may change (SR-8.1: at most two Topic
// records), the delete-Topics batches each delete at most two records, none
// is empty before the backlog is gone, the batches delete every record, and
// every read equals what it was before the first batch.
func TestTopicCleanup_ADeletedTopicBacklogIsCleanedTwoRecordsAtATime(t *testing.T) {
	const backlog = 5
	const perTx = testkit.TopicRecordDeleteLimit
	dir, s, rec, _ := tlOpen(t)
	tcuBase(t, s)
	for i := range backlog {
		key := store.TopicSeedKey{Written: fmt.Sprintf("Backlog %d", i), Folded: fmt.Sprintf("backlog %d", i)}
		tpDistinct(t, s, tpOwnerA, key, 1)
		trmDelete(t, s, tpOwnerA, key)
	}
	tcuRunKind(t, s, store.TopicCleanupPurge)
	before := tcuReads(t, s, tpOwnerA, tpOwnerB)

	var sizes []int64
	var total int64
	for i := range tcuMaxBatches {
		_, b, found := tcuStep(t, s)
		if !found {
			break
		}
		if b.Kind != store.TopicCleanupTopics {
			t.Fatalf("batch %d is a %s batch, want delete-Topics", i, b.Kind)
		}
		if b.Rows < 1 || b.Rows > perTx || trmDeletedRows(b.Tx, store.TopicTableBookkeeping) > perTx {
			t.Errorf("batch %d changed %d Topic records (%d deleted), want 1 to %d", i, b.Rows, trmDeletedRows(b.Tx, store.TopicTableBookkeeping), perTx)
		}
		if err := testkit.CheckTopicTxTopicRecords(b.Tx); err != nil {
			t.Errorf("batch %d: %v", i, err)
		}
		sizes = append(sizes, b.Rows)
		total += b.Rows
		if got := tcuReads(t, s, tpOwnerA, tpOwnerB); !reflect.DeepEqual(got, before) {
			t.Errorf("batch %d changed a read", i)
		}
	}
	if total != backlog || len(sizes) != (backlog+perTx-1)/perTx {
		t.Errorf("batches deleted %v Topic records (%d), want %d in %d batches", sizes, total, backlog, (backlog+perTx-1)/perTx)
	}
	if n := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics WHERE state = 'deleted'`); n != 0 {
		t.Errorf("%d deleted Topic records remain", n)
	}
	testkit.CheckTopicConsistency(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// TestTopicCleanup_PurgeBatchHoldsTheVectorCapUnderTwoModels: with a current
// and a listed model every value may have two vectors, so a purge batch takes
// fewer values than the hard vector cap allows, leaving lock-hold headroom.
// Every batch removes exactly its values' two vectors by point deletes,
// within the cap and budget, until the full original backlog drains.
func TestTopicCleanup_PurgeBatchHoldsTheVectorCapUnderTwoModels(t *testing.T) {
	ctx := context.Background()
	_, s, rec, _ := tlOpen(t)
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	listed, err := json.Marshal([]string{beta})
	if err != nil {
		t.Fatalf("encode the model list: %v", err)
	}
	if _, err := s.DB().Exec(`UPDATE topic_embedding_state SET current_model = ?, model_list = ? WHERE id = 1`, alpha, string(listed)); err != nil {
		t.Fatalf("record the models: %v", err)
	}
	perBatch := store.TopicVectorCap / 2
	seeded := tpDistinct(t, s, tpOwnerA, tpKeyOne, perBatch+1)
	for _, model := range []string{alpha, beta} {
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, tpVectorSeed(tpOwnerA, model, seeded.ValueNumbers, tpVectorOf)); err != nil {
			t.Fatalf("seed vectors: %v", err)
		}
	}
	if _, err := s.DB().Exec(`UPDATE topic_values SET removed = 1 WHERE owner_id = ?`, tpOwnerID(t, s, tpOwnerA)); err != nil {
		t.Fatalf("mark the values removed: %v", err)
	}

	if _, err := s.TestOnlyReconcileTopicAwaitingPurge(ctx, tpOwnerA); err != nil {
		t.Fatal(err)
	}
	var purged int64
	for i := 0; purged < int64(len(seeded.ValueNumbers)); i++ {
		work, found, err := s.FindTopicCleanup(ctx)
		if err != nil || !found || work.Kind != store.TopicCleanupPurge {
			t.Fatalf("batch %d: found %v, kind %q, err %v, want purge work", i, found, work.Kind, err)
		}
		b, err := s.RunTopicCleanupBatch(ctx, work)
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if b.Rows <= 0 || b.Tx.VectorsRemoved != 2*b.Rows {
			t.Fatalf("batch %d purged %d values and %d vectors, want progress with two vectors per value", i, b.Rows, b.Tx.VectorsRemoved)
		}
		purged += b.Rows
		if b.Tx.VectorsRemoved >= store.TopicVectorCap {
			t.Errorf("batch %d exhausted the hard vector cap without lock-hold headroom: %d", i, b.Tx.VectorsRemoved)
		}
		if b.Tx.VectorsRemoved > store.TopicVectorCap || b.Tx.BudgetRows() > store.TopicRowBudget {
			t.Errorf("batch %d removed %d vectors and changed %d budgeted rows, over the cap or the budget", i, b.Tx.VectorsRemoved, b.Tx.BudgetRows())
		}
	}
	if purged != int64(len(seeded.ValueNumbers)) {
		t.Fatalf("purged=%d want=%d", purged, len(seeded.ValueNumbers))
	}
	if left := tpVectorCount(t, s.DB()); left != 0 {
		t.Errorf("%d vectors remain after the purge", left)
	}
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

// TestTopicCleanup_DiscoverySpansOwnersAndEachBatchWritesOneOwner: with
// abandoned work for two owners outstanding, discovery reports work whichever
// owner it belongs to and each batch changes one owner's rows only (the other
// owner's rows are as they were), until both are drained.
func TestTopicCleanup_DiscoverySpansOwnersAndEachBatchWritesOneOwner(t *testing.T) {
	_, s, _, _ := tlOpen(t)
	tcuBase(t, s)
	tcuAbandonedAdd(t, s, tpOwnerA, tpKeyTwo)
	tcuAbandonedAdd(t, s, tpOwnerB, tpKeyTwo)
	idA, idB := tpOwnerID(t, s, tpOwnerA), tpOwnerID(t, s, tpOwnerB)
	snap := func() [2]string {
		var out [2]string
		for i, id := range []int64{idA, idB} {
			out[i] = fmt.Sprint(
				tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE owner_id = ?`, id),
				tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages WHERE owner_id = ?`, id),
				tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics WHERE owner_id = ?`, id))
		}
		return out
	}
	touched := [2]int{}
	for i := 0; i < tcuMaxBatches; i++ {
		before := snap()
		_, b, found := tcuStep(t, s)
		if !found {
			break
		}
		after := snap()
		changed := 0
		for o := range after {
			if after[o] != before[o] {
				changed++
				touched[o]++
			}
		}
		if changed != 1 {
			t.Errorf("a %s batch changed %d owners' rows, want exactly one", b.Kind, changed)
		}
		tcuCheckCounters(t, s)
	}
	if touched[0] == 0 || touched[1] == 0 {
		t.Errorf("batches changed owner A %d times and owner B %d times, want work found and done for both", touched[0], touched[1])
	}
	if _, found, _ := s.FindTopicCleanup(context.Background()); found {
		t.Errorf("work remains after the drain")
	}
}

// TestTopicCleanup_AStageStillStagingIsNeverTouchedUntilTheSweepAbandonsIt: a
// stage whose lease has not been abandoned keeps its rows, marks and record
// through every batch, even when its lease period has passed (the sweep, not
// clean-up, abandons it); clean-up then takes what the sweep left.
func TestTopicCleanup_AStageStillStagingIsNeverTouchedUntilTheSweepAbandonsIt(t *testing.T) {
	ctx := context.Background()
	dir, s, rec, clock := tlOpen(t)
	tcuBase(t, s)
	// Owner A: a staged add (a staged Topic and its values) and a Topic that
	// is deleted, so clean-up has real work beside the stage. Owner B: a
	// staged remove, its marks naming the staging stage.
	tpDistinct(t, s, tpOwnerA, tpKeyTwo, tcuWork)
	trmDelete(t, s, tpOwnerA, tpKeyTwo)
	add, err := s.BeginStagedTopicAdd(ctx, tpAddReq(tpOwnerA, tpKeyTwo, tcuWorkValues(0)))
	if err != nil {
		t.Fatalf("begin the staged add: %v", err)
	}
	tsReady(t, add)
	vals := tcuWorkValues(tcuKept)
	tpSeed(t, s, tpOwnerB, tpKeyTwo, tpSeedValues(vals))
	remove, err := s.BeginStagedTopicRemove(ctx, store.TopicRemoveRequest{Owner: tpOwnerB, FoldedKey: tpKeyTwo.Folded, Values: vals[:tcuWork]})
	if err != nil {
		t.Fatalf("begin the staged remove: %v", err)
	}
	tsrCheck(t, remove)
	if err := remove.Stage(ctx); err != nil {
		t.Fatalf("stage the remove: %v", err)
	}
	staging := func() string {
		return fmt.Sprint(testkit.TopicStageStates(t, dir),
			tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_values WHERE staged_by IS NOT NULL OR removed_by IS NOT NULL`),
			tpInt(t, s.DB(), `SELECT COUNT(*) FROM topics WHERE state = 'staged'`))
	}
	held := staging()

	// Only the deleted Topic's record is work: the staging stages are not.
	work, b, found := tcuStep(t, s)
	if !found || work.Kind != store.TopicCleanupTopics || b.Rows != 1 {
		t.Fatalf("first batch = found %v, kind %q, rows %d, want one deleted Topic record", found, work.Kind, b.Rows)
	}
	if _, _, found := tcuStep(t, s); found {
		t.Fatalf("clean-up found work in a stage still staging")
	}
	clock.Advance(store.TopicLeasePeriod)
	if _, _, found := tcuStep(t, s); found {
		t.Fatalf("clean-up found work in a stage whose lease period has passed but is not abandoned")
	}
	if got := staging(); got != held {
		t.Errorf("a stage's rows, marks or record changed: %s, was %s", got, held)
	}

	abandoned, err := s.SweepExpiredTopicLeases(ctx)
	if err != nil || abandoned != 2 {
		t.Fatalf("sweep = %d abandoned, err %v, want both leases", abandoned, err)
	}
	var kinds []store.TopicCleanupKind
	for range tcuMaxBatches {
		_, b, found := tcuStep(t, s)
		if !found {
			break
		}
		kinds = append(kinds, b.Kind)
	}
	for _, want := range []store.TopicCleanupKind{store.TopicCleanupPurge, store.TopicCleanupRemoveMarks, store.TopicCleanupStages, store.TopicCleanupTopics} {
		if !slices.Contains(kinds, want) {
			t.Errorf("after the sweep the batches were %v, want one of kind %s", kinds, want)
		}
	}
	testkit.CheckTopicConsistency(t, dir)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}
