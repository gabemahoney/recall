package store

// The one place Topic rows are deleted (SR-5.4, SR-5.5, SR-8.1, SR-8.4;
// Resolutions 42 and 52). Design: this comment and docs/architecture/topics.md,
// section "Remove, delete and deferred physical work".
//
// Several transactions delete the same rows: a delete, a single-transaction
// remove and a last-value remove (topic_remove.go, in their visible commits),
// a staged remove's publish, inline merge work, merge completion and the
// clean-up batches. They all call the
// three functions below, so a later Epic's bookkeeping change (the
// awaiting-purge count of Epic 15a) lands in the callers' visible-commit
// functions, never in a second copy of the deletion.
//
// # The rows a value has
//
// A value has a value row, a value-index row (the owner's lexical index,
// keyed by the value number) and up to one vector per model: one of the
// current Topic model, when one is recorded, and one of each model on the
// model list (topic_embedstate.go). Which of those vectors exist is not
// read; the count assumes every one may.
//
// # The count and the inline decision
//
// countTopicPurge counts the rows n values may have: n value rows, n
// value-index rows and n vectors per model, whether or not those vectors
// exist. A visible commit deletes rows inline only when the count passes
// both inline limits (topicPurgeCount.Inline): at most TopicRowBudget rows
// (the value rows, index rows and vectors all count toward the budget) and
// at most TopicInlineVectorLimit vectors (vec0 reads a vector before
// deleting it, so vector deletes are the slow rows; clean-up deletes up to
// TopicVectorCap per batch, a visible commit only the inline limit). With no
// model recorded the vector count is zero and the decision rests on rows
// alone: 500 values land exactly at the row budget and delete inline, 501
// delete nothing. A commit that does not delete inline deletes no value,
// index or vector row at all, and leaves the rows to clean-up.
//
// The caller must also have found the values within the read bound; the
// limits here are about the rows deleted, not the rows read.
//
// # The deletion primitive
//
// deleteTopicValueRows deletes the rows of one owner's value numbers: the
// value rows by one set statement, the value-index rows by one set
// statement, and every vector by one prepared point delete per derived key
// (topicVectorKey), through deleteTopicVectors. vec0 answers a delete by a
// key set or a partition filter with a scan of the whole table, so no such
// delete exists anywhere in the store, and a point delete carries no owner
// predicate: the numbers are the owner's because the caller read them under
// the owner. Every statement is recorded in the transaction record by the
// topicTx helpers: its table class, kind and rows (a vector statement its
// form), and the vectors removed.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// topicPurgeCount is the rows a set of values may have.
type topicPurgeCount struct {
	// Values and Index are the value rows and the value-index rows: one
	// of each per value.
	Values, Index int64
	// Vectors are the vectors the values may have: one per value per model.
	Vectors int64
}

// countTopicPurge counts the rows n values may have under models.
func countTopicPurge(n int64, models topicModels) topicPurgeCount {
	return topicPurgeCount{Values: n, Index: n, Vectors: n * models.count()}
}

// Rows is the count's total rows, all of which count toward TopicRowBudget.
func (c topicPurgeCount) Rows() int64 { return c.Values + c.Index + c.Vectors }

// Inline reports whether a visible commit may delete the rows inline: within
// the row budget and within the inline vector limit.
func (c topicPurgeCount) Inline() bool {
	return c.Rows() <= TopicRowBudget && c.Vectors <= TopicInlineVectorLimit
}

// maxInlinePurgeValues is the most values whose rows a visible commit can
// delete inline under models: the largest n with countTopicPurge(n,
// models).Inline(). A caller finding a set of values to delete reads at most
// one more than this, because a larger set can never be inline (a delete
// reads at most 501 entries with no model recorded).
func maxInlinePurgeValues(models topicModels) int64 {
	m := models.count()
	n := int64(TopicRowBudget) / (2 + m)
	if m > 0 {
		n = min(n, int64(TopicInlineVectorLimit)/m)
	}
	return n
}

// The deletion statements, named so plan tests run the production text. Each
// takes the value numbers as one JSON array argument (json_each), so one
// statement deletes any number of rows and the number of SQL variables never
// bounds a batch.
const (
	// deleteTopicValueRowsSQL deletes the owner's value rows by primary key
	// (args: owner, JSON array of value numbers).
	deleteTopicValueRowsSQL = `
		DELETE FROM topic_values
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
)

// deleteTopicValueIndexSQL deletes value-index rows by rowid from the owner's
// value index named by names (args: JSON array of value numbers).
func deleteTopicValueIndexSQL(names topicIndexNames) string {
	return `DELETE FROM ` + names.Value + ` WHERE rowid IN (SELECT value FROM json_each(?))`
}

// topicNumbersJSON is the JSON array argument of the statements above.
func topicNumbersJSON(numbers []int64) (string, error) {
	b, err := json.Marshal(numbers)
	if err != nil {
		return "", fmt.Errorf("encode value numbers: %w", err)
	}
	return string(b), nil
}

// topicPurgeVectorKeys derives the key of every vector numbers may have under
// models.
func topicPurgeVectorKeys(numbers []int64, models topicModels) []string {
	ids := models.all()
	keys := make([]string, 0, len(numbers)*len(ids))
	for _, n := range numbers {
		for _, m := range ids {
			keys = append(keys, topicVectorKey(n, m))
		}
	}
	return keys
}

// deleteTopicValueRows deletes the value rows, value-index rows and vectors
// of ownerID's value numbers, in t (see the file comment). It returns the
// vectors actually removed. It does not decide whether deleting is allowed:
// the caller has made that decision (topicPurgeCount.Inline, or a clean-up
// batch's own limits). Row-budget and vector-cap overruns come back as
// ErrTopicRowBudget and ErrTopicVectorCap.
func (t *topicTx) deleteTopicValueRows(ctx context.Context, ownerID int64, names topicIndexNames,
	models topicModels, numbers []int64) (vectors int64, err error) {
	if len(numbers) == 0 {
		return 0, nil
	}
	arg, err := topicNumbersJSON(numbers)
	if err != nil {
		return 0, err
	}
	if _, err := t.execValues(ctx, TopicStmtDelete, deleteTopicValueRowsSQL, ownerID, arg); err != nil {
		return 0, fmt.Errorf("delete value rows: %w", err)
	}
	if _, err := t.execValueIndex(ctx, TopicStmtDelete, deleteTopicValueIndexSQL(names), arg); err != nil {
		return 0, fmt.Errorf("delete value index rows: %w", err)
	}
	keys := topicPurgeVectorKeys(numbers, models)
	if len(keys) == 0 {
		return 0, nil
	}
	return t.deleteTopicVectors(ctx, keys)
}

// # Clean-up (SR-8.4, SR-2.4, SR-2.3; Resolutions 46 and 63)
//
// The Topic clean-up loop (internal/worker/topic_cleanup.go) reclaims what the
// visible commits and the abandoned stages leave behind. Design: this
// comment and docs/architecture/topics.md, section 20 "Clean-up and the
// expired-lease sweep". Every batch
// below is one spaced transaction of kind TopicTxCleanup (one at a time
// across owners, 150 ms after the previous batch ended, in any process), and
// none ever changes what a read, count, usage figure or check returns: each
// acts only on rows the liveness rule (topic_live.go) already treats as not
// there, or on marks and records that have no effect.
//
// The kinds, in the order discovery reports them (so each makes the next
// possible):
//
//   - TopicCleanupPurge deletes the rows (value, value-index and every
//     vector, through deleteTopicValueRows, the one deletion function) of
//     values that are no longer live: removed by a visible commit
//     (removed = 1, no stage) or by a published remove stage, stored under a
//     deleted Topic, staged by an abandoned stage, or finally collapsed by
//     a merge. Merged-source candidates pass the shared purge rule, so live
//     merged-in rows and all in-flight stage references/marks are retained.
//     A batch takes as many
//     values as fit the row budget and the vector cap together
//     (topicPurgeBatchValues), counting every vector a value may have;
//   - TopicCleanupRemoveMarks clears the marks of abandoned remove stages
//     (removed = 0, removed_by NULL): the values stay live, as they have been
//     since the stage was abandoned;
//   - TopicCleanupStageRefs clears the staged_by of values whose staging
//     stage is published, which liveness reads the same as no stage;
//   - TopicCleanupStages deletes finished stages (published or abandoned) that
//     no value mark and no lease references;
//   - TopicCleanupTopics deletes Topics recorded deleted that no value, stage,
//     merge or key references.
//
// Never touched: a stage still staging (its lease may be unexpired; an
// expired one is abandoned first, by the sweep, before any of its rows
// qualifies), live merged-in rows, merged Topic records, owner records and
// their lexical indexes, and vector space (Epic 19).
//
// # Discovery and the batch
//
// FindTopicCleanup reads, in one read snapshot outside any write transaction
// and across owners, the first kind with work and one owner it is outstanding
// for. RunTopicCleanupBatch then re-selects its rows inside its own
// transaction, from the same statement parts and under the owner, so a
// candidate that stopped qualifying since the snapshot is not touched and a
// batch with nothing left changes nothing. Every batch is idempotent: run
// twice, or after a crash at any point, it leaves the same state. The
// statements are built from shared parts (the "any owner" form for discovery,
// the owner form for the batch) so the two cannot disagree on what is work.
//
// Epic 15a's awaiting-purge lowering lands in purgeTopicValuesBatch, beside
// the one deletion call; Epic 11's merge kinds and Epic 19's vector-space
// batches add kinds to this list and to RunTopicCleanupBatch.

// TopicCleanupKind names a kind of clean-up batch.
type TopicCleanupKind string

// The clean-up kinds, in discovery order.
const (
	TopicCleanupPurge       TopicCleanupKind = "purge"
	TopicCleanupRemoveMarks TopicCleanupKind = "clear_remove_marks"
	TopicCleanupStageRefs   TopicCleanupKind = "clear_stage_refs"
	TopicCleanupStages      TopicCleanupKind = "delete_stages"
	TopicCleanupTopics      TopicCleanupKind = "delete_topics"
)

// The statement parts of the clean-up select candidate rows' liveness facts
// (or just owner_id and value_number for mark clearing). The owner scope
// appended to a part is the owner term of its alias.
const (
	topicPurgeValueColumnsSQL = `v.owner_id, v.value_number, v.topic_id,
		v.staged_by, v.removed, v.removed_by, v.collapsed, v.collapsed_by`

	// topicPurgeDeletedSQL: values stored under a deleted Topic, from topics
	// through topics_deleted (its owner_id prefix serves the owner form).
	// Stage protection is checked after the candidate read has been bounded.
	topicPurgeDeletedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topics tp CROSS JOIN topic_values v ON v.topic_id = tp.topic_id
		WHERE tp.state = 'deleted'`
	topicPurgeDeletedScope = ` AND tp.owner_id = ?`

	// topicPurgeRemovedSQL: removal marks, through topic_values_removed.
	// Read the mark's stage only after bounding the candidate read.
	topicPurgeRemovedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topic_values v WHERE v.removed = 1`
	topicPurgeRemovedScope = ` AND v.owner_id = ?`

	// Collapse marks and merged sources are candidates, not verdicts: the
	// shared purge rule below protects live merged-in rows and stages in flight.
	topicPurgeCollapsedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topic_values v WHERE v.collapsed = 1`
	// Check the target before entering a source's value index. A live target's
	// final non-live rows are found by the sparse mark/stage branches instead.
	topicPurgeMergedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topics tp CROSS JOIN topic_values v ON v.topic_id = tp.topic_id AND v.owner_id = tp.owner_id
		WHERE tp.merged_into IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM topics m WHERE m.topic_id = tp.merged_into
		    AND m.owner_id = tp.owner_id AND ` + topicMergedIntoLiveSQL + `)`

	// topicPurgeRemovedPublishedSQL: values removed by a published remove
	// stage, from the finished stages through topic_values_by_removing_stage.
	topicPurgeRemovedPublishedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topic_stages s CROSS JOIN topic_values v ON v.removed_by = s.stage_id
		WHERE s.state <> 'staging' AND s.state = 'published'`

	// topicPurgeAbandonedSQL: values staged by an abandoned stage, through
	// topic_values_by_staging_stage.
	topicPurgeAbandonedSQL = `SELECT ` + topicPurgeValueColumnsSQL + `
		FROM topic_stages s CROSS JOIN topic_values v ON v.staged_by = s.stage_id
		WHERE s.state <> 'staging' AND s.state = 'abandoned'`

	// topicStageScope is the owner term of the two parts over a stage alias s.
	topicStageScope = ` AND s.owner_id = ?`

	// topicRemoveMarksSQL: values carrying the mark of an abandoned remove
	// stage, through topic_values_by_removing_stage.
	topicRemoveMarksSQL = `SELECT v.owner_id AS owner_id, v.value_number AS value_number
		FROM topic_stages s CROSS JOIN topic_values v ON v.removed_by = s.stage_id
		WHERE s.state <> 'staging' AND s.state = 'abandoned'`

	// topicStageRefsSQL: values still naming a published staging stage.
	topicStageRefsSQL = `SELECT v.owner_id AS owner_id, v.value_number AS value_number
		FROM topic_stages s CROSS JOIN topic_values v ON v.staged_by = s.stage_id
		WHERE s.state <> 'staging' AND s.state = 'published'`

	// topicStageFinishedSQL is true for a stage row aliased s that is finished
	// and referenced by no value mark and no lease.
	topicStageFinishedSQL = `s.state <> 'staging'
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.staged_by = s.stage_id)
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.removed_by = s.stage_id)
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.collapsed_by = s.stage_id)
		AND NOT EXISTS (SELECT 1 FROM topic_owners o WHERE o.lease_stage_id = s.stage_id)`

	// topicDeletedEmptySQL is true for a Topic row aliased tp that is recorded
	// deleted and referenced by no value, stage, merge or key.
	topicDeletedEmptySQL = `tp.state = 'deleted'
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = tp.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.topic_id = tp.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.from_topic_id = tp.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topics m WHERE m.merged_into = tp.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topic_keys k WHERE k.topic_id = tp.topic_id)`
)

// The discovery statements (no args): one owner number with work of the
// kind, or no row. Purge also returns a qualifying row as a progress hint.
// The four parts over a stage alias s carry `s.state <>
// 'staging'` beside the exact-state test: the inequality is what lets SQLite
// choose the partial index topic_stages_finished (finished stages only),
// which it will not infer from the equality alone.
const (
	findTopicPurgeSQL = `SELECT v.owner_id, v.value_number FROM (` +
		topicPurgeDeletedSQL + ` UNION ALL ` +
		topicPurgeRemovedSQL + ` UNION ALL ` +
		topicPurgeRemovedPublishedSQL + ` UNION ALL ` +
		topicPurgeAbandonedSQL + ` UNION ALL ` + topicPurgeCollapsedSQL + ` UNION ALL ` + topicPurgeMergedSQL + `) v
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE ` + topicValuePurgeSQL + ` LIMIT 1`
	findTopicRemoveMarksSQL = `SELECT owner_id FROM (` + topicRemoveMarksSQL + `) LIMIT 1`
	findTopicStageRefsSQL   = `SELECT owner_id FROM (` + topicStageRefsSQL + `) LIMIT 1`
	findTopicStagesSQL      = `SELECT s.owner_id FROM topic_stages s WHERE ` + topicStageFinishedSQL + ` LIMIT 1`
	findTopicTopicsSQL      = `SELECT tp.owner_id FROM topics tp WHERE ` + topicDeletedEmptySQL + ` LIMIT 1`
)

// The batch statements. The candidate selects take the owner once per part
// (as many times as the part count), plus a purge seed, then the limit.
const (
	// Bound candidates BEFORE evaluating liveness, counting protected rows and
	// duplicates too. UNION ALL streams; UNION would materialize every branch
	// before the LIMIT. Discovery's first qualifying row comes first so a long
	// prefix of protected marks cannot prevent progress. It is rechecked just
	// like every other candidate (args: seed owner, seed number, owner x6, limit).
	// CROSS JOIN keeps the limited candidate stream as the outer loop, so it
	// runs as a coroutine rather than materializing candidates ahead of Go's
	// per-row accounting and early stop at the deletion limit.
	selectTopicPurgeValuesSQL = `SELECT v.value_number, coalesce(` + topicValuePurgeSQL + `, 0) FROM (
		SELECT ` + topicPurgeValueColumnsSQL + ` FROM topic_values v
		WHERE v.owner_id = ? AND v.value_number = ? UNION ALL ` +
		topicPurgeDeletedSQL + topicPurgeDeletedScope + ` UNION ALL ` +
		topicPurgeRemovedSQL + topicPurgeRemovedScope + ` UNION ALL ` +
		topicPurgeRemovedPublishedSQL + topicStageScope + ` UNION ALL ` +
		topicPurgeAbandonedSQL + topicStageScope + ` UNION ALL ` +
		topicPurgeCollapsedSQL + topicPurgeRemovedScope + ` UNION ALL ` +
		topicPurgeMergedSQL + topicPurgeDeletedScope + ` LIMIT ?) v
		CROSS JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id`
	// clearTopicRemoveMarksSQL clears the marks of abandoned remove stages
	// of up to limit values of the owner (args: owner, owner, limit).
	clearTopicRemoveMarksSQL = `
		UPDATE topic_values SET removed = 0, removed_by = NULL
		WHERE owner_id = ? AND value_number IN
		      (SELECT value_number FROM (` + topicRemoveMarksSQL + topicStageScope + `) LIMIT ?)`
	// clearTopicStageRefsSQL clears the staging-stage reference of up to
	// limit values of the owner whose stage is published (args: owner, owner,
	// limit).
	clearTopicStageRefsSQL = `
		UPDATE topic_values SET staged_by = NULL
		WHERE owner_id = ? AND value_number IN
		      (SELECT value_number FROM (` + topicStageRefsSQL + topicStageScope + `) LIMIT ?)`
	// deleteTopicStagesSQL deletes up to limit finished, unreferenced stages
	// of the owner (args: owner, owner, limit).
	deleteTopicStagesSQL = `
		DELETE FROM topic_stages
		WHERE owner_id = ? AND stage_id IN
		      (SELECT s.stage_id FROM topic_stages s WHERE s.owner_id = ? AND ` + topicStageFinishedSQL + ` LIMIT ?)`
	// deleteTopicTopicsSQL deletes up to limit deleted Topics of the owner
	// that describe nothing (args: owner, owner, limit).
	deleteTopicTopicsSQL = `
		DELETE FROM topics
		WHERE owner_id = ? AND topic_id IN
		      (SELECT tp.topic_id FROM topics tp WHERE tp.owner_id = ? AND ` + topicDeletedEmptySQL + ` LIMIT ?)`
)

// topicCleanupRecordBatch is the most stage records one stage-deleting batch
// deletes.
const topicCleanupRecordBatch = TopicRowBudget

// topicCleanupTopicBatch is the most Topic records one delete-Topics batch
// deletes: SR-8.1 lets any Topic transaction change at most two Topic records,
// and a clean-up batch is a Topic transaction. (The sweep's abandon of an add
// changes one Topic record, its staged Topic; the other kinds change value or
// stage rows, which are not Topic records.)
const topicCleanupTopicBatch = 2

// topicPurgeBatchValues is the most values one purge batch takes under
// models: the row budget and the vector cap both hold counting every vector a
// value may have (one value row, one index row and one vector per model).
func topicPurgeBatchValues(models topicModels) int64 {
	m := models.count()
	n := int64(TopicRowBudget) / (2 + m)
	if m > 0 {
		n = min(n, int64(TopicVectorCap)/m)
	}
	return max(n, 1)
}

// TopicCleanupWork is outstanding work of one kind for one owner. The owner is
// the internal number, never exposed.
type TopicCleanupWork struct {
	Kind    TopicCleanupKind
	ownerID int64
	// A discovered purgeable row seeds the bounded candidate walk. It is a
	// hint only: the write transaction rechecks its liveness and stage marks.
	purgeSeed int64
}

// TopicCleanupBatch reports one committed batch.
type TopicCleanupBatch struct {
	Kind TopicCleanupKind
	// Rows is the rows the batch changed in its kind's table: the value rows
	// (a purge's, a mark clear's), the stages or the Topics deleted. Zero
	// means the work no longer qualified and nothing changed.
	Rows int64
	// Tx is the transaction's record.
	Tx TopicTxStats
}

// FindTopicCleanup reports the first outstanding clean-up work, in the order
// of the kinds, across owners, read in one snapshot outside any write
// transaction. found is false when nothing is outstanding.
func (s *Store) FindTopicCleanup(ctx context.Context) (work TopicCleanupWork, found bool, err error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return TopicCleanupWork{}, false, fmt.Errorf("store.FindTopicCleanup: begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, k := range []struct {
		kind  TopicCleanupKind
		query string
	}{
		{TopicCleanupPurge, findTopicPurgeSQL},
		{TopicCleanupRemoveMarks, findTopicRemoveMarksSQL},
		{TopicCleanupStageRefs, findTopicStageRefsSQL},
		{TopicCleanupStages, findTopicStagesSQL},
		{TopicCleanupTopics, findTopicTopicsSQL},
	} {
		var owner int64
		var seed int64
		row := tx.QueryRowContext(ctx, k.query)
		var err error
		if k.kind == TopicCleanupPurge {
			err = row.Scan(&owner, &seed)
		} else {
			err = row.Scan(&owner)
		}
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return TopicCleanupWork{}, false, fmt.Errorf("store.FindTopicCleanup: %w", err)
		}
		return TopicCleanupWork{Kind: k.kind, ownerID: owner, purgeSeed: seed}, true, nil
	}
	return TopicCleanupWork{}, false, nil
}

// RunTopicCleanupBatch runs one batch of work's kind for its owner (see the
// clean-up comment). A failed batch changed nothing.
func (s *Store) RunTopicCleanupBatch(ctx context.Context, work TopicCleanupWork) (TopicCleanupBatch, error) {
	switch work.Kind {
	case TopicCleanupPurge:
		return s.purgeTopicValuesBatch(ctx, work.ownerID, work.purgeSeed)
	case TopicCleanupRemoveMarks:
		return s.clearTopicRemoveMarksBatch(ctx, work.ownerID)
	case TopicCleanupStageRefs:
		return s.clearTopicStageRefsBatch(ctx, work.ownerID)
	case TopicCleanupStages:
		return s.deleteTopicStagesBatch(ctx, work.ownerID)
	case TopicCleanupTopics:
		return s.deleteTopicTopicsBatch(ctx, work.ownerID)
	}
	return TopicCleanupBatch{}, errors.New("store.RunTopicCleanupBatch: unknown clean-up kind")
}

// runTopicCleanup runs fn as one clean-up batch transaction and builds the
// report; rows reads the batch's changed rows from its record.
func (s *Store) runTopicCleanup(ctx context.Context, kind TopicCleanupKind,
	rows func(TopicTxStats) int64, fn func(*topicTx) error) (TopicCleanupBatch, error) {
	stats, err := s.runTopicTx(ctx, TopicTxCleanup, fn)
	if err != nil {
		return TopicCleanupBatch{Kind: kind, Tx: stats}, fmt.Errorf("store.RunTopicCleanupBatch: %s: %w", kind, err)
	}
	return TopicCleanupBatch{Kind: kind, Rows: rows(stats), Tx: stats}, nil
}

// purgeTopicValuesBatch is the purge kind: it deletes the rows of up to
// topicPurgeBatchValues of the owner's values that are not live, in one
// transaction, through deleteTopicValueRows: one set statement for the value
// rows, one for the index rows and one prepared point delete per vector key,
// at most TopicVectorCap. Epic 15a's awaiting-purge lowering lands here.
// At most TopicValueReadBound candidates are examined, including duplicates
// and protected stage marks; only the final deletion set is deduplicated.
func (s *Store) purgeTopicValuesBatch(ctx context.Context, ownerID, seed int64) (TopicCleanupBatch, error) {
	return s.runTopicCleanup(ctx, TopicCleanupPurge,
		func(st TopicTxStats) int64 { return st.Rows(TopicTableValues) },
		func(t *topicTx) error {
			models, err := readTopicModels(ctx, t)
			if err != nil {
				return err
			}
			rows, err := t.QueryContext(ctx, selectTopicPurgeValuesSQL,
				ownerID, seed, ownerID, ownerID, ownerID, ownerID, ownerID, ownerID,
				TopicValueReadBound-t.reads.n)
			if err != nil {
				return fmt.Errorf("select values to purge: %w", err)
			}
			defer func() { _ = rows.Close() }()
			var numbers []int64
			seen := make(map[int64]bool)
			limit := topicPurgeBatchValues(models)
			for rows.Next() {
				if err := t.reads.charge(); err != nil {
					return err
				}
				var n int64
				var purge bool
				if err := rows.Scan(&n, &purge); err != nil {
					return fmt.Errorf("select values to purge: scan: %w", err)
				}
				if purge && !seen[n] {
					seen[n] = true
					numbers = append(numbers, n)
					if int64(len(numbers)) == limit {
						break
					}
				}
			}
			if err := rows.Err(); err != nil {
				return fmt.Errorf("select values to purge: %w", err)
			}
			if err := rows.Close(); err != nil {
				return fmt.Errorf("select values to purge: %w", err)
			}
			_, err = t.deleteTopicValueRows(ctx, ownerID, topicIndexTables(ownerID), models, numbers)
			return err
		})
}

// clearTopicRemoveMarksBatch is the abandoned-remove-marks kind: one set
// statement on the value table, at most TopicRowBudget rows. The values stay
// live.
func (s *Store) clearTopicRemoveMarksBatch(ctx context.Context, ownerID int64) (TopicCleanupBatch, error) {
	return s.runTopicCleanup(ctx, TopicCleanupRemoveMarks,
		func(st TopicTxStats) int64 { return st.Rows(TopicTableValues) },
		func(t *topicTx) error {
			_, err := t.execValues(ctx, TopicStmtUpdate, clearTopicRemoveMarksSQL, ownerID, ownerID, TopicRowBudget)
			return err
		})
}

// clearTopicStageRefsBatch is the published-add-references kind: one set
// statement on the value table, at most TopicRowBudget rows.
func (s *Store) clearTopicStageRefsBatch(ctx context.Context, ownerID int64) (TopicCleanupBatch, error) {
	return s.runTopicCleanup(ctx, TopicCleanupStageRefs,
		func(st TopicTxStats) int64 { return st.Rows(TopicTableValues) },
		func(t *topicTx) error {
			_, err := t.execValues(ctx, TopicStmtUpdate, clearTopicStageRefsSQL, ownerID, ownerID, TopicRowBudget)
			return err
		})
}

// deleteTopicStagesBatch is the finished-stages kind: one delete of stage
// records nothing references.
func (s *Store) deleteTopicStagesBatch(ctx context.Context, ownerID int64) (TopicCleanupBatch, error) {
	return s.runTopicCleanup(ctx, TopicCleanupStages,
		func(st TopicTxStats) int64 { return st.BookkeepingRows(TopicBookStage) },
		func(t *topicTx) error {
			_, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtDelete, deleteTopicStagesSQL,
				ownerID, ownerID, topicCleanupRecordBatch)
			return err
		})
}

// deleteTopicTopicsBatch is the deleted-Topic-records kind: one delete of at
// most topicCleanupTopicBatch Topic records, recorded deleted, that no row
// references.
func (s *Store) deleteTopicTopicsBatch(ctx context.Context, ownerID int64) (TopicCleanupBatch, error) {
	return s.runTopicCleanup(ctx, TopicCleanupTopics,
		func(st TopicTxStats) int64 { return st.BookkeepingRows(TopicBookTopic) },
		func(t *topicTx) error {
			_, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtDelete, deleteTopicTopicsSQL,
				ownerID, ownerID, topicCleanupTopicBatch)
			return err
		})
}
