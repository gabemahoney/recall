package testkit

// Self-test of topic_txlog.go: the readers, every check and the per-test
// hook, over fabricated records and file lines. The test-review guide allows
// this meta-test because the checks are harness code complex enough to have
// bugs of their own. Product limits use the store's and worker's constants;
// an over-limit count is the applicable bound plus one.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

var txlogBase = time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)

func TestTopicWindowPurgedValues_CountsPhysicalDeletesAcrossRoutes(t *testing.T) {
	end := txlogBase.Add(time.Second)
	for _, tc := range []struct {
		name string
		rec  store.TopicTxStats
		want int64
	}{
		{"inline remove", txOf(store.TopicTxVisibleCommit, rows(store.TopicTableValues, store.TopicStmtDelete, 2)), 2},
		{"background cleanup", txOf(store.TopicTxCleanup, rows(store.TopicTableValues, store.TopicStmtDelete, 3)), 3},
		{"merge completion", txOf(store.TopicTxMergeEnd, rows(store.TopicTableValues, store.TopicStmtDelete, 4)), 4},
		{"index deletes are not values", txOf(store.TopicTxCleanup, rows(store.TopicTableValueIndex, store.TopicStmtDelete, 5)), 0},
		{"logical removal is not a purge", txOf(store.TopicTxVisibleCommit, rows(store.TopicTableValues, store.TopicStmtUpdate, 6)), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := TopicWindowPurgedValues([]store.TopicTxStats{tc.rec}, txlogBase, end); got != tc.want {
				t.Fatalf("purged=%d want=%d", got, tc.want)
			}
		})
	}
	inline := txOf(store.TopicTxVisibleCommit, rows(store.TopicTableValues, store.TopicStmtDelete, 2))
	background := txOf(store.TopicTxCleanup, rows(store.TopicTableValues, store.TopicStmtDelete, 3))
	rollback := background
	rollback.Committed = false
	before := background
	before.Began = txlogBase.Add(-time.Nanosecond)
	after := background
	after.Ended = end.Add(time.Nanosecond)
	boundary := background
	boundary.Ended = end
	if got := TopicWindowPurgedValues([]store.TopicTxStats{inline, background, rollback, before, after, boundary}, txlogBase, end); got != 8 {
		t.Fatalf("mixed committed window purged=%d want=8 (include exact boundaries, exclude rollback and straddlers)", got)
	}
}

// Only physical merge work receives the approved UPDATE + DELETE exception.
// Rollbacks still obey the statement rule; unrelated limits remain enforced.
func TestTopicTxLogChecks_MergeSetStatementException(t *testing.T) {
	for _, table := range []store.TopicTable{store.TopicTableValues, store.TopicTableValueIndex} {
		for _, kind := range []store.TopicTxKind{store.TopicTxMergeEnd, store.TopicTxCleanup, store.TopicTxPublish, store.TopicTxStaging, store.TopicTxCompaction, store.TopicTxVectorPass, store.TopicTxStalePass, store.TopicTxWorker} {
			for _, marked := range []bool{false, true} {
				for _, committed := range []bool{false, true} {
					for _, shape := range []struct {
						name  string
						kinds []store.TopicStmtKind
						pair  bool
					}{
						{"single", []store.TopicStmtKind{store.TopicStmtUpdate}, false},
						{"pair", []store.TopicStmtKind{store.TopicStmtUpdate, store.TopicStmtDelete}, true},
						{"reverse pair", []store.TopicStmtKind{store.TopicStmtDelete, store.TopicStmtUpdate}, true},
						{"two updates", []store.TopicStmtKind{store.TopicStmtUpdate, store.TopicStmtUpdate}, false},
						{"two deletes", []store.TopicStmtKind{store.TopicStmtDelete, store.TopicStmtDelete}, false},
						{"three", []store.TopicStmtKind{store.TopicStmtUpdate, store.TopicStmtDelete, store.TopicStmtDelete}, false},
					} {
						t.Run(fmt.Sprintf("%s/%s/merge=%v/committed=%v/%s", table, kind, marked, committed, shape.name), func(t *testing.T) {
							r := txOf(kind)
							r.MergeWork, r.Committed = marked, committed
							for _, k := range shape.kinds {
								r.Statements = append(r.Statements, rows(table, k, 1))
							}
							allowed := len(shape.kinds) == 1 || shape.pair && marked && (kind == store.TopicTxMergeEnd || kind == store.TopicTxCleanup || kind == store.TopicTxPublish)
							if got := CheckTopicTxOneSetStatement(r); (got == nil) != allowed {
								t.Fatalf("accepted=%v, want %v: %v", got == nil, allowed, got)
							}
						})
					}
				}
			}
		}
	}
	r := txOf(store.TopicTxMergeEnd, rows(store.TopicTableValues, store.TopicStmtUpdate, store.TopicRowBudget), rows(store.TopicTableValues, store.TopicStmtDelete, 1))
	r.MergeWork = true
	if ruleOf(t, CheckTopicTxRowBudget(r)) != TopicRuleRowBudget {
		t.Fatal("merge exemption weakened row budget")
	}
	r = txOf(store.TopicTxMergeEnd, vecStmt(store.TopicStmtDelete, store.TopicVectorOther, 1))
	r.MergeWork = true
	if ruleOf(t, CheckTopicTxPointDelete(r)) != TopicRulePointDelete {
		t.Fatal("merge exemption weakened vector form")
	}
}

// txOf builds a committed record of kind, with the batch and visible-commit
// flags the store derives from the kind.
func txOf(kind store.TopicTxKind, stmts ...store.TopicStmt) store.TopicTxStats {
	return store.TopicTxStats{
		Kind: kind, Batch: kind.IsBatch(), VisibleCommit: kind.IsVisibleCommit(),
		Began: txlogBase, Ended: txlogBase.Add(time.Millisecond), Committed: true, Statements: stmts,
	}
}

func rows(table store.TopicTable, kind store.TopicStmtKind, n int64) store.TopicStmt {
	return store.TopicStmt{Table: table, Kind: kind, Rows: n}
}

func vecStmt(kind store.TopicStmtKind, form store.TopicVectorForm, n int64) store.TopicStmt {
	return store.TopicStmt{Table: store.TopicTableVectors, Kind: kind, Form: form, Rows: n}
}

func bookRows(what store.TopicBookkeeping, n int64) store.TopicStmt {
	return store.TopicStmt{Table: store.TopicTableBookkeeping, Bookkeeping: what, Kind: store.TopicStmtUpdate, Rows: n}
}

func withRemoved(rec store.TopicTxStats, n int64) store.TopicTxStats {
	rec.VectorsRemoved = n
	return rec
}

func withChunks(rec store.TopicTxStats, cs ...store.TopicChunkDelete) store.TopicTxStats {
	rec.ChunkDeletes = cs
	return rec
}

func withCompaction(rec store.TopicTxStats, slots, valid int64) store.TopicTxStats {
	rec.Compaction = &store.TopicCompaction{SourceChunkID: 1, PartitionSlots: slots, PartitionValidVectors: valid}
	return rec
}

func rolledBack(rec store.TopicTxStats) store.TopicTxStats {
	rec.Committed = false
	return rec
}

func chunkDelStmts() []store.TopicStmt {
	return []store.TopicStmt{vecStmt(store.TopicStmtDelete, store.TopicVectorChunkDelete, 2)}
}

// ruleOf returns the one rule err names, or "" for nil.
func ruleOf(t *testing.T, err error) string {
	t.Helper()
	vs := TopicTxViolations(err)
	if err == nil {
		return ""
	}
	if len(vs) != 1 {
		t.Fatalf("error %v holds %d violations, want exactly one", err, len(vs))
	}
	if !strings.Contains(err.Error(), vs[0].Rule) {
		t.Errorf("error %q does not name its rule %q", err, vs[0].Rule)
	}
	return vs[0].Rule
}

// A shared-host scheduling pause must not fail an in-budget served worker
// transaction, while recorded work and the gross hold backstop stay bounded.
func TestTopicWorkerTxBounds(t *testing.T) {
	n := int64(worker.TopicEmbedMaxInputs)
	base := txOf(store.TopicTxWorker)
	base.ValueRowsRead = n
	base.LockHold = 300 * time.Millisecond
	base.Ended = base.Began.Add(base.LockHold)
	base.SpacingEnd = base.Ended
	for range worker.TopicEmbedMaxInputs {
		base.Statements = append(base.Statements, vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 0))
	}
	for range worker.TopicEmbedMaxInputs {
		base.Statements = append(base.Statements, vecStmt(store.TopicStmtInsert, store.TopicVectorInsert, 1))
	}
	base.Statements = append(base.Statements, rows(store.TopicTableValues, store.TopicStmtUpdate, n), bookRows(store.TopicBookBatchSpacing, 1))
	for _, tc := range []struct {
		name   string
		change func(*store.TopicTxStats)
		want   string
	}{
		{"300 ms with in-budget rows", func(*store.TopicTxStats) {}, ""},
		{"replacement at the row allowance", func(r *store.TopicTxStats) {
			for i := range worker.TopicEmbedMaxInputs {
				r.Statements[i].Rows = 1
			}
			r.VectorsRemoved = n
		}, ""},
		{"one over the worker row allowance", func(r *store.TopicTxStats) {
			r.Statements = append(r.Statements, rows(store.TopicTableValueIndex, store.TopicStmtUpdate, n+1))
		}, TopicRuleRowBudget},
		{"one over the store row budget", func(r *store.TopicTxStats) {
			r.Statements = append(r.Statements, rows(store.TopicTableValueIndex, store.TopicStmtUpdate, store.TopicRowBudget-2*n+1))
		}, TopicRuleRowBudget},
		{"one over the worker read allowance", func(r *store.TopicTxStats) {
			r.ValueRowsRead++
		}, TopicRuleReadBound},
		{"extra zero-row point delete", func(r *store.TopicTxStats) {
			r.Statements = append(r.Statements, vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 0))
		}, TopicRuleWorkerWork},
		{"extra zero-row vector insert", func(r *store.TopicTxStats) {
			r.Statements = append(r.Statements, vecStmt(store.TopicStmtInsert, store.TopicVectorInsert, 0))
		}, TopicRuleWorkerWork},
		{"generic point-delete rule stays enforced", func(r *store.TopicTxStats) {
			r.Statements[0].Form = store.TopicVectorOther
		}, TopicRulePointDelete},
		{"rolled-back work stays bounded", func(r *store.TopicTxStats) {
			r.Committed = false
			r.Statements = append(r.Statements, rows(store.TopicTableValueIndex, store.TopicStmtUpdate, n+1))
		}, TopicRuleRowBudget},
		{"early attempt has no row work", func(r *store.TopicTxStats) {
			r.Committed, r.EarlyAttempt = false, true
			r.Statements, r.ValueRowsRead, r.SpacingEnd = nil, 0, time.Time{}
		}, ""},
		{"exactly the gross hold backstop", func(r *store.TopicTxStats) {
			r.LockHold = TopicWorkerTxGrossHoldLimit
		}, ""},
		{"over the gross hold backstop", func(r *store.TopicTxStats) {
			r.LockHold = TopicWorkerTxGrossHoldLimit + time.Nanosecond
		}, TopicRuleLockHold},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := base
			rec.Statements = slices.Clone(base.Statements)
			tc.change(&rec)
			rec.Ended = rec.Began.Add(rec.LockHold)
			if rec.Committed {
				rec.SpacingEnd = rec.Ended
			} else {
				rec.SpacingEnd = time.Time{}
			}
			err := CheckTopicWorkerTxBounds([]store.TopicTxStats{rec})
			if got := ruleOf(t, err); got != tc.want {
				t.Fatalf("worker check rule %q (err %v), want %q", got, err, tc.want)
			}
		})
	}
	if got := ruleOf(t, CheckTopicTxHolds([]store.TopicTxStats{base})); got != TopicRuleLockHold {
		t.Fatalf("strict check rule %q, want %q for the same 300 ms record", got, TopicRuleLockHold)
	}
}

func TestTopicTxLogChecks_Limits(t *testing.T) {
	const pass = ""
	valid := int64(store.TopicChunkSlots)
	atThreshold := int64(store.TopicCompactionFactor*float64(valid) + store.TopicCompactionAllowance)
	oneChunk := store.TopicChunkDelete{ChunkID: 1, ValidSlots: 0, NewestChunkID: 2}
	cases := []struct {
		name string
		rec  store.TopicTxStats
		want string
	}{
		// The demo-item-3 inputs and the other failures.
		{"budget plus one rows in one table", txOf(store.TopicTxVisibleCommit,
			rows(store.TopicTableValues, store.TopicStmtInsert, store.TopicRowBudget+1)), TopicRuleRowBudget},
		{"budget plus one rows across the three counted tables", txOf(store.TopicTxVisibleCommit,
			rows(store.TopicTableValues, store.TopicStmtInsert, store.TopicRowBudget/2),
			rows(store.TopicTableValueIndex, store.TopicStmtInsert, store.TopicRowBudget/2),
			vecStmt(store.TopicStmtInsert, store.TopicVectorInsert, 1)), TopicRuleRowBudget},
		{"a key-set vector delete", txOf(store.TopicTxVectorPass,
			vecStmt(store.TopicStmtDelete, store.TopicVectorOther, 3)), TopicRulePointDelete},
		{"a partition-filter vector delete", txOf(store.TopicTxCleanup,
			vecStmt(store.TopicStmtDelete, store.TopicVectorOther, 1)), TopicRulePointDelete},
		{"a vector delete declaring the insert form", txOf(store.TopicTxCleanup,
			vecStmt(store.TopicStmtDelete, store.TopicVectorInsert, 1)), TopicRulePointDelete},
		{"cap plus one vectors removed", withRemoved(txOf(store.TopicTxVectorPass,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicVectorCap+1), TopicRuleVectorCap},
		{"inline limit plus one in a visible commit", withRemoved(txOf(store.TopicTxVisibleCommit,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicInlineVectorLimit+1), TopicRuleInlineLimit},
		{"inline limit plus one in a publish (batch and visible commit)", withRemoved(txOf(store.TopicTxPublish,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicInlineVectorLimit+1), TopicRuleInlineLimit},
		{"compaction limit plus one in a compaction batch", withRemoved(withCompaction(txOf(store.TopicTxCompaction,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), atThreshold+1, valid), store.TopicCompactionBatchLimit+1), TopicRuleInlineLimit},
		{"a chunk deletion of a chunk with a valid slot", withChunks(txOf(store.TopicTxChunkDeletion, chunkDelStmts()...),
			store.TopicChunkDelete{ChunkID: 1, ValidSlots: 1, NewestChunkID: 2}), TopicRuleChunkDeletion},
		{"a chunk deletion of a newest chunk", withChunks(txOf(store.TopicTxChunkDeletion, chunkDelStmts()...),
			store.TopicChunkDelete{ChunkID: 2, ValidSlots: 0, NewestChunkID: 2}), TopicRuleChunkDeletion},
		{"two chunk deletions in one transaction", withChunks(txOf(store.TopicTxChunkDeletion, chunkDelStmts()...),
			oneChunk, store.TopicChunkDelete{ChunkID: 3, ValidSlots: 0, NewestChunkID: 4}), TopicRuleChunkDeletion},
		{"a chunk-id delete with no recorded chunk facts", txOf(store.TopicTxChunkDeletion, chunkDelStmts()...), TopicRuleChunkDeletion},
		{"a compaction at the threshold, not over it", withCompaction(txOf(store.TopicTxCompaction,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), atThreshold, valid), TopicRuleCompaction},
		{"a compaction batch that changed something with no partition facts", txOf(store.TopicTxCompaction,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), TopicRuleCompaction},
		{"two deletes on one table in one batch", txOf(store.TopicTxCleanup,
			rows(store.TopicTableValues, store.TopicStmtDelete, 1), rows(store.TopicTableValues, store.TopicStmtDelete, 1)), TopicRuleOneSetStatement},
		{"an update and a delete on one table in one batch", txOf(store.TopicTxCleanup,
			rows(store.TopicTableValueIndex, store.TopicStmtUpdate, 1), rows(store.TopicTableValueIndex, store.TopicStmtDelete, 1)), TopicRuleOneSetStatement},
		{"three Topic records deleted in one clean-up batch", txOf(store.TopicTxCleanup,
			store.TopicStmt{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookTopic, Kind: store.TopicStmtDelete, Rows: TopicRecordDeleteLimit + 1}), TopicRuleTopicRecords},
		{"two Topic records deleted in one clean-up batch", txOf(store.TopicTxCleanup,
			store.TopicStmt{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookTopic, Kind: store.TopicStmtDelete, Rows: TopicRecordDeleteLimit}), pass},
		{"three Topic records deleted in a transaction that rolled back", rolledBack(txOf(store.TopicTxCleanup,
			store.TopicStmt{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookTopic, Kind: store.TopicStmtDelete, Rows: TopicRecordDeleteLimit + 1})), pass},
		{"a hold over the limit", func() store.TopicTxStats {
			r := txOf(store.TopicTxVisibleCommit)
			r.LockHold = store.TopicHoldLimit + time.Nanosecond
			return r
		}(), TopicRuleLockHold},

		// Each limit exactly, and what is outside the rules.
		{"exactly the budget", txOf(store.TopicTxVisibleCommit,
			rows(store.TopicTableValues, store.TopicStmtInsert, store.TopicRowBudget/2),
			rows(store.TopicTableValueIndex, store.TopicStmtInsert, store.TopicRowBudget/2)), pass},
		{"many inserts on one table", txOf(store.TopicTxCleanup,
			rows(store.TopicTableValues, store.TopicStmtInsert, 1), rows(store.TopicTableValues, store.TopicStmtInsert, 1),
			rows(store.TopicTableValues, store.TopicStmtInsert, 1)), pass},
		{"key-index and bookkeeping rows outside the budget", txOf(store.TopicTxVisibleCommit,
			rows(store.TopicTableValues, store.TopicStmtInsert, store.TopicRowBudget),
			rows(store.TopicTableKeyIndex, store.TopicStmtInsert, store.TopicRowBudget),
			bookRows(store.TopicBookKey, store.TopicRowBudget), bookRows(store.TopicBookTopic, 2)), pass},
		{"exactly the cap", withRemoved(txOf(store.TopicTxVectorPass,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicVectorCap), pass},
		{"point deletes beside inserts on the vector table in one batch", txOf(store.TopicTxWorker,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1), vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1),
			vecStmt(store.TopicStmtInsert, store.TopicVectorInsert, 1)), pass},
		{"exactly the inline limit in a visible commit", withRemoved(txOf(store.TopicTxVisibleCommit,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicInlineVectorLimit), pass},
		{"exactly the compaction limit in a compaction batch", withRemoved(withCompaction(txOf(store.TopicTxCompaction,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), atThreshold+1, valid), store.TopicCompactionBatchLimit), pass},
		{"more than the inline limit outside a visible commit", withRemoved(txOf(store.TopicTxCleanup,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicInlineVectorLimit+1), pass},
		{"a chunk deletion of an empty older chunk", withChunks(txOf(store.TopicTxChunkDeletion, chunkDelStmts()...), oneChunk), pass},
		{"a compaction one slot over the threshold", withCompaction(txOf(store.TopicTxCompaction,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), atThreshold+1, valid), pass},
		{"a compaction batch that found nothing to do", txOf(store.TopicTxCompaction), pass},
		{"a compaction batch that only recorded its spacing end", txOf(store.TopicTxCompaction,
			bookRows(store.TopicBookBatchSpacing, 1)), pass},
		{"a key document deleted and another rewritten in one batch", txOf(store.TopicTxPublish,
			rows(store.TopicTableKeyIndex, store.TopicStmtDelete, 1), rows(store.TopicTableKeyIndex, store.TopicStmtDelete, 1),
			rows(store.TopicTableKeyIndex, store.TopicStmtUpdate, 1)), pass},
		{"two deletes on one table outside a batch", txOf(store.TopicTxVisibleCommit,
			rows(store.TopicTableValues, store.TopicStmtDelete, 1), rows(store.TopicTableValues, store.TopicStmtDelete, 1)), pass},
		{"exactly the hold limit", func() store.TopicTxStats {
			r := txOf(store.TopicTxVisibleCommit)
			r.LockHold = store.TopicHoldLimit
			return r
		}(), pass},
		{"a refused over-budget attempt that rolled back", rolledBack(txOf(store.TopicTxSeeding,
			rows(store.TopicTableVectors, store.TopicStmtInsert, store.TopicRowBudget+1))), pass},
		{"a refused over-cap attempt that rolled back", rolledBack(withRemoved(txOf(store.TopicTxVectorPass,
			vecStmt(store.TopicStmtDelete, store.TopicVectorPointDelete, 1)), store.TopicVectorCap+1)), pass},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recs := []store.TopicTxStats{tc.rec}
			err := errors.Join(CheckTopicTxLimits(recs), CheckTopicTxHolds(recs))
			if got := ruleOf(t, err); got != tc.want {
				t.Fatalf("checks named rule %q (err %v), want %q", got, err, tc.want)
			}
		})
	}

	t.Run("a violation names its transaction", func(t *testing.T) {
		err := CheckTopicTxLimits([]store.TopicTxStats{txOf(store.TopicTxVisibleCommit),
			withRemoved(txOf(store.TopicTxPublish), store.TopicInlineVectorLimit+1)})
		if err == nil || !strings.Contains(err.Error(), "transaction 1") || !strings.Contains(err.Error(), string(store.TopicTxPublish)) {
			t.Fatalf("error %v, want it to name transaction 1 and kind %q", err, store.TopicTxPublish)
		}
	})
}

// batchAt builds a committed batch that began at began and recorded end as
// its spacing end, ending (releasing the lock) after commitLag.
func batchAt(began, end time.Time, commitLag time.Duration) store.TopicTxStats {
	r := txOf(store.TopicTxCleanup, bookRows(store.TopicBookBatchSpacing, 1))
	r.Began, r.SpacingEnd, r.Ended = began, end, end.Add(commitLag)
	return r
}

func TestTopicTxLogChecks_Spacing(t *testing.T) {
	first := batchAt(txlogBase, txlogBase.Add(10*time.Millisecond), 0)
	next := func(gap time.Duration) store.TopicTxStats {
		b := first.SpacingEnd.Add(gap)
		return batchAt(b, b.Add(5*time.Millisecond), 0)
	}
	single := txOf(store.TopicTxVisibleCommit)
	single.Began = first.SpacingEnd.Add(time.Millisecond)
	seed := txOf(store.TopicTxSeeding)
	seed.Began = first.SpacingEnd.Add(time.Millisecond)
	early := txOf(store.TopicTxCleanup)
	early.EarlyAttempt, early.Committed, early.Began = true, false, first.SpacingEnd.Add(time.Millisecond)
	aborted := rolledBack(txOf(store.TopicTxCleanup, bookRows(store.TopicBookBatchSpacing, 1)))
	aborted.Began = first.SpacingEnd.Add(time.Millisecond)

	cases := []struct {
		name string
		recs []store.TopicTxStats
		want string
	}{
		{"a gap of the spacing minus 1 ms", []store.TopicTxStats{first, next(store.TopicBatchSpacing - time.Millisecond)}, TopicRuleBatchSpacing},
		{"a gap of the spacing", []store.TopicTxStats{first, next(store.TopicBatchSpacing)}, ""},
		{"a gap over the spacing", []store.TopicTxStats{first, next(2 * store.TopicBatchSpacing)}, ""},
		{"records out of order are ordered by begin first", []store.TopicTxStats{next(store.TopicBatchSpacing - time.Millisecond), first}, TopicRuleBatchSpacing},
		{"a single-transaction write right after a batch", []store.TopicTxStats{first, single, next(store.TopicBatchSpacing)}, ""},
		{"seeding right after a batch", []store.TopicTxStats{first, seed, next(store.TopicBatchSpacing)}, ""},
		{"an early attempt inside the gap", []store.TopicTxStats{first, early, next(store.TopicBatchSpacing)}, ""},
		{"a rolled-back batch inside the gap", []store.TopicTxStats{first, aborted, next(store.TopicBatchSpacing)}, ""},
		{"a publish is a batch", []store.TopicTxStats{first, func() store.TopicTxStats {
			p := next(store.TopicBatchSpacing - time.Millisecond)
			p.Kind, p.VisibleCommit = store.TopicTxPublish, true
			return p
		}()}, TopicRuleBatchSpacing},
		{"a batch measured from its recorded end, not its commit", []store.TopicTxStats{
			batchAt(txlogBase, txlogBase.Add(10*time.Millisecond), 40*time.Millisecond), next(store.TopicBatchSpacing)}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ruleOf(t, CheckTopicTxSpacing(tc.recs)); got != tc.want {
				t.Fatalf("spacing check named rule %q, want %q", got, tc.want)
			}
		})
	}

	t.Run("only the short pair of three is reported", func(t *testing.T) {
		second := next(store.TopicBatchSpacing)
		third := batchAt(second.SpacingEnd.Add(store.TopicBatchSpacing-time.Millisecond), second.SpacingEnd.Add(store.TopicBatchSpacing+time.Second), 0)
		if vs := TopicTxViolations(CheckTopicTxSpacing([]store.TopicTxStats{first, second, third})); len(vs) != 1 {
			t.Fatalf("%d violations, want 1", len(vs))
		}
	})

	t.Run("an explicit interval retains the boundary and the strict default", func(t *testing.T) {
		recs := []store.TopicTxStats{first, next(TopicServedBatchSpacing)}
		if err := CheckTopicTxSpacing(recs); err == nil {
			t.Fatal("the default check accepted a shortened gap")
		}
		if err := CheckTopicTxSpacing(recs, TopicServedBatchSpacing); err != nil {
			t.Fatal(err)
		}
		recs[1] = next(TopicServedBatchSpacing - time.Millisecond)
		if got := ruleOf(t, CheckTopicTxSpacing(recs, TopicServedBatchSpacing)); got != TopicRuleBatchSpacing {
			t.Fatalf("shortened spacing check named rule %q", got)
		}
		for _, expected := range [][]time.Duration{
			{0}, {-time.Millisecond}, {store.TopicBatchSpacing + time.Millisecond},
			{time.Microsecond}, {TopicServedBatchSpacing, TopicServedBatchSpacing},
		} {
			if err := CheckTopicTxSpacing(nil, expected...); err == nil {
				t.Fatalf("accepted invalid expected interval %v", expected)
			}
		}
	})

	t.Run("the commit-time gap is reported and never checked", func(t *testing.T) {
		committedLate := batchAt(txlogBase, txlogBase.Add(10*time.Millisecond), 40*time.Millisecond)
		n := next(store.TopicBatchSpacing)
		gaps := TopicTxCommitGaps([]store.TopicTxStats{n, committedLate})
		want := n.Began.Sub(committedLate.Ended)
		if len(gaps) != 1 || gaps[0] != want || want >= store.TopicBatchSpacing {
			t.Fatalf("commit gaps %v, want [%v] (under the spacing, and still no violation)", gaps, want)
		}
		if err := CheckTopicTxSpacing([]store.TopicTxStats{committedLate, n}); err != nil {
			t.Fatalf("spacing from the recorded end failed: %v", err)
		}
	})
}

func marshalLines(t *testing.T, recs ...store.TopicTxStats) string {
	t.Helper()
	var b strings.Builder
	for _, r := range recs {
		line, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	return b.String()
}

func writeLog(t *testing.T, name, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return p
}

func TestTopicTxLogReaders(t *testing.T) {
	a := withChunks(txOf(store.TopicTxChunkDeletion, chunkDelStmts()...), store.TopicChunkDelete{ChunkID: 1, NewestChunkID: 2})
	b := withCompaction(txOf(store.TopicTxCompaction, bookRows(store.TopicBookBatchSpacing, 1)), 3, 2)
	b.SpacingEnd = txlogBase.Add(2 * time.Millisecond)
	c := txOf(store.TopicTxSeeding)
	c.Statements = nil
	a.Began = txlogBase.Add(time.Second)
	b.Began = txlogBase.Add(3 * time.Second)
	c.Began = txlogBase.Add(2 * time.Second)

	t.Run("physical merge discriminator survives the log", func(t *testing.T) {
		merge := txOf(store.TopicTxMergeEnd, rows(store.TopicTableValues, store.TopicStmtUpdate, 1), rows(store.TopicTableValues, store.TopicStmtDelete, 1))
		merge.MergeWork = true
		got, err := ReadTopicTxLog(writeLog(t, "merge.jsonl", marshalLines(t, merge)))
		if err != nil || len(got) != 1 || !got[0].MergeWork {
			t.Fatalf("merge discriminator missing: %+v %v", got, err)
		}
		if err := CheckTopicTxLimits(got); err != nil {
			t.Fatal(err)
		}
		got[0].MergeWork = false
		if ruleOf(t, CheckTopicTxOneSetStatement(got[0])) != TopicRuleOneSetStatement {
			t.Fatal("unmarked cleanup received merge exception")
		}
	})

	t.Run("a file round-trips every field", func(t *testing.T) {
		got, err := ReadTopicTxLog(writeLog(t, "one.jsonl", marshalLines(t, a, b)))
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if len(got) != 2 || !got[0].Began.Equal(a.Began) || got[0].ChunkDeletes[0] != a.ChunkDeletes[0] ||
			got[1].Compaction == nil || *got[1].Compaction != *b.Compaction || !got[1].SpacingEnd.Equal(b.SpacingEnd) ||
			len(got[1].Statements) != 1 || got[1].Statements[0] != b.Statements[0] {
			t.Fatalf("round-trip lost fields: %+v", got)
		}
	})
	t.Run("a null statement list and an empty file parse", func(t *testing.T) {
		if got, err := ReadTopicTxLog(writeLog(t, "c.jsonl", marshalLines(t, c))); err != nil || len(got) != 1 || len(got[0].Statements) != 0 {
			t.Fatalf("null statements: %v, %+v", err, got)
		}
		if got, err := ReadTopicTxLog(writeLog(t, "empty.jsonl", "")); err != nil || len(got) != 0 {
			t.Fatalf("empty file: %v, %+v", err, got)
		}
	})
	t.Run("files from two writers merge ordered by begin time", func(t *testing.T) {
		p1 := writeLog(t, "w1.jsonl", marshalLines(t, a, b))
		p2 := writeLog(t, "w2.jsonl", marshalLines(t, c))
		got, err := ReadTopicTxLogs(p1, p2)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		kinds := []store.TopicTxKind{got[0].Kind, got[1].Kind, got[2].Kind}
		if want := []store.TopicTxKind{a.Kind, c.Kind, b.Kind}; len(got) != 3 || !slices.Equal(kinds, want) {
			t.Fatalf("merged kinds %v, want %v", kinds, want)
		}
	})
	t.Run("an unparseable line is an error naming the file and the line", func(t *testing.T) {
		p := writeLog(t, "bad.jsonl", marshalLines(t, a)+"{not json}\n")
		_, err := ReadTopicTxLogs(p)
		if err == nil || !strings.Contains(err.Error(), p) || !strings.Contains(err.Error(), "line 2") {
			t.Fatalf("error %v, want it to name %s and line 2", err, p)
		}
	})
	t.Run("an unknown field, a torn last line and a missing file are errors", func(t *testing.T) {
		for name, text := range map[string]string{
			"unknown.jsonl": `{"kind":"seeding","extra":1}` + "\n",
			"torn.jsonl":    strings.TrimSuffix(marshalLines(t, a), "\n"),
			"two.jsonl":     `{"kind":"seeding"}{"kind":"seeding"}` + "\n",
		} {
			if _, err := ReadTopicTxLog(writeLog(t, name, text)); err == nil || !strings.Contains(err.Error(), "line 1") {
				t.Errorf("%s: error %v, want one naming line 1", name, err)
			}
		}
		if _, err := ReadTopicTxLog(filepath.Join(t.TempDir(), "absent.jsonl")); err == nil {
			t.Error("a missing file was not an error")
		}
	})
}

// fakeTB captures what the hook reports, so the hook is tested without
// failing the test that tests it.
type fakeTB struct {
	testing.TB
	errs     []string
	cleanups []func()
}

func (f *fakeTB) Helper()                           {}
func (f *fakeTB) Cleanup(fn func())                 { f.cleanups = append(f.cleanups, fn) }
func (f *fakeTB) Errorf(format string, args ...any) { f.errs = append(f.errs, format) }
func (f *fakeTB) runCleanups() {
	for _, fn := range slices.Backward(f.cleanups) {
		fn()
	}
}

func TestTopicTxLogSpacing_FollowsExplicitEnvAndRetainsRestartChecks(t *testing.T) {
	for _, tooEarly := range []bool{false, true} {
		t.Run(fmt.Sprintf("early=%v", tooEarly), func(t *testing.T) {
			tb := &fakeTB{TB: t}
			d := &MatrixDeployment{StateDir: t.TempDir()}
			d.Env = []string{topicTxLogEntry(tb, func() time.Duration { return TopicBatchSpacingForEnv(d.Env) })}
			// Matrix construction registers cleanup before the opt-in is
			// supplied; SetEnv must update both the checker and CLI children.
			d.SetEnv(t, TopicBatchSpacingEnv(TopicServedBatchSpacing))
			if got := TopicBatchSpacingForEnv(d.CLI.Env); got != TopicServedBatchSpacing {
				t.Fatalf("CLI spacing=%v want %v", got, TopicServedBatchSpacing)
			}
			path := TopicTxLogPath(d.Env)
			first := batchAt(txlogBase, txlogBase.Add(time.Millisecond), 0)
			gap := TopicServedBatchSpacing
			if tooEarly {
				gap -= time.Millisecond
			}
			second := batchAt(first.SpacingEnd.Add(gap), first.SpacingEnd.Add(gap+time.Millisecond), 0)
			if err := os.WriteFile(path, []byte(marshalLines(t, first, second)), 0o600); err != nil {
				t.Fatal(err)
			}
			// Reapplying the same spacing between launches is allowed;
			// changing the expectation after a batch would mix intervals.
			d.SetEnv(t, TopicBatchSpacingEnv(TopicServedBatchSpacing))
			if err := checkTopicLogSpacingChange(d.Env, append(slices.Clone(d.Env), TopicBatchSpacingEnv(TopicSetupBatchSpacing))); err == nil {
				t.Fatal("allowed a spacing change after recorded batches")
			}
			if err := checkTopicLogSpacingChange(d.Env, append(slices.Clone(d.Env), TopicBatchSpacingEnv(store.TopicBatchSpacing))); err == nil {
				t.Fatal("allowed a default-spacing restart to share the short-gap log")
			}
			tb.runCleanups()
			if (len(tb.errs) != 0) != tooEarly {
				t.Fatalf("cleanup errors=%v, want spacing failure=%v", tb.errs, tooEarly)
			}
		})
	}
	for _, env := range [][]string{
		nil,
		{TopicBatchSpacingEnv(TopicServedBatchSpacing), store.TopicBatchSpacingEnvVar + "="},
		{store.TopicBatchSpacingEnvVar + "=invalid"},
	} {
		if got := TopicBatchSpacingForEnv(env); got != store.TopicBatchSpacing {
			t.Fatalf("explicit default spacing=%v want %v", got, store.TopicBatchSpacing)
		}
	}
}

func TestRecordTopicTx_FailsTheTestOnAViolation(t *testing.T) {
	t.Run("a violating record fails the test at cleanup", func(t *testing.T) {
		tb := &fakeTB{TB: t}
		r := newTopicTxRecorder(tb)
		r.add(txOf(store.TopicTxVisibleCommit))
		r.add(withRemoved(txOf(store.TopicTxVisibleCommit), store.TopicInlineVectorLimit+1))
		if len(r.Records()) != 2 {
			t.Fatalf("recorder holds %d records, want 2", len(r.Records()))
		}
		tb.runCleanups()
		if len(tb.errs) != 1 {
			t.Fatalf("the hook reported %d errors at cleanup, want 1", len(tb.errs))
		}
	})
	t.Run("holds and spacing are not the hook's rules", func(t *testing.T) {
		tb := &fakeTB{TB: t}
		r := newTopicTxRecorder(tb)
		slow := batchAt(txlogBase, txlogBase.Add(time.Millisecond), 0)
		slow.LockHold = store.TopicHoldLimit + time.Second
		r.add(slow)
		r.add(batchAt(txlogBase.Add(2*time.Millisecond), txlogBase.Add(3*time.Millisecond), 0))
		tb.runCleanups()
		if len(tb.errs) != 0 {
			t.Fatalf("the hook failed a long hold or a short gap: %v", tb.errs)
		}
	})
	t.Run("a store handle's transactions reach the recorder", func(t *testing.T) {
		ctx := context.Background()
		s, err := store.Open(t.TempDir())
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		tb := &fakeTB{TB: t}
		r := RecordTopicTx(tb, s)
		res, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{
			Owner:  JSONLPosterID(JSONLBotOne),
			Keys:   []store.TopicSeedKey{TopicStoreKeys[0]},
			Values: seedValuesOf(TopicStoreValues(2, TopicStoreValueMinSize)),
		})
		if err != nil {
			t.Fatalf("seed values: %v", err)
		}
		got := r.Records()
		if len(got) != len(res.Transactions) || len(got) == 0 || got[0].Kind != store.TopicTxSeeding {
			t.Fatalf("recorder holds %d records of %v, want the seed's %d seeding transactions", len(got), got, len(res.Transactions))
		}
		tb.runCleanups()
		if len(tb.errs) != 0 {
			t.Fatalf("the hook failed a clean seed: %v", tb.errs)
		}
	})
}

func seedValuesOf(vals [][]byte) []store.TopicSeedValue {
	out := make([]store.TopicSeedValue, len(vals))
	for i, v := range vals {
		out[i] = store.TopicSeedValue{Bytes: v}
	}
	return out
}

func TestTopicTxLogChecks_ReadOnlySelectionException(t *testing.T) {
	valid := store.TopicTxStats{Kind: store.TopicTxWorkerSelection, ReadOnly: true, ValueRowsRead: TopicsConfigDefaultMaxValues + 1}
	cases := []struct {
		name   string
		change func(*store.TopicTxStats)
	}{
		{"ordinary oversized read", func(r *store.TopicTxStats) { r.Kind = store.TopicTxSeeding; r.ReadOnly = false }},
		{"false read-only ordinary kind", func(r *store.TopicTxStats) { r.Kind = store.TopicTxWorker }},
		{"selection without read-only", func(r *store.TopicTxStats) { r.ReadOnly = false }},
		{"write statement", func(r *store.TopicTxStats) {
			r.Statements = []store.TopicStmt{{Table: store.TopicTableValues, Kind: store.TopicStmtUpdate, Rows: 1}}
		}},
		{"write lock", func(r *store.TopicTxStats) { r.LockHold = time.Nanosecond }},
		{"batch", func(r *store.TopicTxStats) { r.Batch = true }},
		{"visible commit", func(r *store.TopicTxStats) { r.VisibleCommit = true }},
		{"committed", func(r *store.TopicTxStats) { r.Committed = true }},
		{"spacing", func(r *store.TopicTxStats) { r.SpacingEnd = TopicStoreClockBase }},
		{"lease statement", func(r *store.TopicTxStats) {
			r.Statements = []store.TopicStmt{{Table: store.TopicTableBookkeeping, Bookkeeping: store.TopicBookLease, Kind: store.TopicStmtUpdate}}
		}},
		{"vectors removed", func(r *store.TopicTxStats) { r.VectorsRemoved = 1 }},
		{"chunk deletion", func(r *store.TopicTxStats) { r.ChunkDeletes = []store.TopicChunkDelete{{ChunkID: 1}} }},
		{"compaction", func(r *store.TopicTxStats) { r.Compaction = &store.TopicCompaction{} }},
		{"merge", func(r *store.TopicTxStats) { r.MergeWork = true }},
		{"early attempt", func(r *store.TopicTxStats) { r.EarlyAttempt = true }},
		{"negative count", func(r *store.TopicTxStats) { r.ValueRowsRead = -1 }},
	}
	for _, kind := range []store.TopicTxKind{store.TopicTxWorkerSelection, store.TopicTxPhaseCheck} {
		t.Run(string(kind), func(t *testing.T) {
			valid.Kind = kind
			if err := CheckTopicTxAll([]store.TopicTxStats{valid}); err != nil {
				t.Fatal(err)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					r := valid
					tc.change(&r)
					if CheckTopicTxLimits([]store.TopicTxStats{r}) == nil {
						t.Fatal("invalid exception accepted")
					}
				})
			}
		})
	}
	ordinary := store.TopicTxStats{Kind: store.TopicTxSeeding, ValueRowsRead: store.TopicValueReadBound}
	if err := CheckTopicTxLimits([]store.TopicTxStats{ordinary}); err != nil {
		t.Fatal(err)
	}
	got, err := ParseTopicTxLog("selection", strings.NewReader(marshalLines(t, valid)))
	if err != nil || len(got) != 1 || !got[0].ReadOnly || got[0].ValueRowsRead != valid.ValueRowsRead {
		t.Fatalf("selection roundtrip: %+v %v", got, err)
	}
}
