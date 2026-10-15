package store

// Awaiting-purge upkeep follows docs/architecture/topics.md: deferred
// collapse raises the owner's count; physical completion lowers it only
// for once-live non-live rows actually deleted. Never-live staged rows do
// not count. Rows without vectors still count, so the safety fact may be
// overstated but never understated.

// Merge placement is one level deep: a merged source's live values belong
// to its target at stored position plus merge_offset. A new merge completes
// earlier moves on both Topics first. Its visible commit advances the target
// counter by the source counter, reserving every source position, including
// gaps. Reads use topic_live.go's shared placement while a move is deferred.
//
// The inline rows involved are one row per moved value plus countTopicPurge
// for each collapsed or already-final non-live value. No physical row is
// changed unless all rows fit TopicRowBudget and all possible deleted vectors
// fit TopicInlineVectorLimit; otherwise only the collapse marks are written.
//
// Move invariant: a live row changes only its stored Topic and position. Its
// value number, marks and their stages, value-index row, vectors and embedding
// facts never change. In-flight marks move with the row, preserving the
// stage's outcome. Only final non-live rows are deleted: visible or published
// removal/collapse, abandoned staging, or a merged source whose target is no
// longer live; no row belonging to a staging stage is deleted. Batches read
// stages only for shared liveness, never write a stage/lease, and never wait
// for an owner's lease. They use the common purge primitive and spacing.
// Cleanup additionally leaves every value carrying an in-flight stage's
// reference or mark in place. Foreground completion preserves those marks
// while moving live values, so a later merge can complete earlier placement
// under its own lease. Cleanup needs no such exception: it can wait for the
// holder to publish or abandon, and still move unrelated eligible values.
//
// A merge commit detaches finished stages' obsolete source-Topic references
// before retiring the source. The stage itself and every value's reference to
// it survive, so its published/abandoned marks keep exactly their meaning.
//
// In the single commit, source rows and collapse by-bytes probes share
// t.reads: together they examine at most TopicValueReadBound entries. Each
// Topic's largest-value index walk has its own separate bound, as SR-8.1
// specifies. Staged checks close each bounded source snapshot before the
// duplicate-probe snapshots, continuing even one collision bucket across
// snapshots; the largest-value walks continue through the shared alias helper.
// The owner lease protects the checks, stage-aware collapse marks and publish.
// Only publish changes visible placement, keys and usage, through the same
// helper and physical inline decision as the single-transaction commit.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
)

// TopicInlineMergeValues is the most live source values a merge's single
// visible commit takes. Read-bound fallbacks may require staging earlier.
const TopicInlineMergeValues = TopicRowBudget

var (
	// ErrTopicMergeMoves requests completion of earlier moves, then retry.
	ErrTopicMergeMoves = errors.New("topic merge must complete earlier moves")
	// ErrTopicMergeRefused reports refusal by the in-transaction check.
	ErrTopicMergeRefused = errors.New("topic merge refused by its check")
)

// TopicMergeRequest names two folded keys of one owner.
type TopicMergeRequest struct {
	Owner         string
	FoldedIntoKey string
	FoldedFromKey string
}

// TopicMergeFacts are the merge bound's inputs read in the visible commit
// or in bounded snapshots under a staged merge's lease.
type TopicMergeFacts struct{ LargestValue, KeySize int64 }

// TopicMergeCheck applies core's bound. False rolls a single commit back or
// refuses a staged merge before it writes any collapse mark.
type TopicMergeCheck func(TopicMergeFacts) bool

// TopicMergeResult is a merge's result. Outcome is merged, same_topic or
// not_found; Missing is into_key, from_key or both only for not_found.
type TopicMergeResult struct {
	Outcome, Missing                        string
	ValuesMoved, ValuesCollapsed, KeysMoved int64
	Inline                                  bool
	Tx                                      TopicTxStats
}

// TopicMergeMove identifies one owner's outstanding physical move. Its
// internal identifiers are opaque to core and never enter surface results.
type TopicMergeMove struct {
	ownerID, fromID int64
	// Cleanup discovery's eligible row leads the bounded walk. It is only a
	// hint: the transaction rechecks placement, liveness and every mark.
	cleanupSeed int64
}

// TopicMergeRead is one snapshot's resolution and outstanding work.
type TopicMergeRead struct {
	Outcome, Missing string
	FromValues       int64
	Moves            []TopicMergeMove
}

const (
	// An outstanding move is a merged-away Topic with stored rows. Empty
	// source records also need retirement before their target can disappear:
	// the merged_into foreign key still references it. Resolved Topics are
	// live, so neither can itself have an outgoing move. Incoming moves and
	// empty records are found through the same merged-into index.
	readTopicMergeMovesSQL = `SELECT tp.topic_id FROM topics tp INDEXED BY topics_by_merged_into
		WHERE tp.owner_id = ?1 AND tp.merged_into IS NOT NULL
		AND tp.merged_into IN (?2, ?3)
		ORDER BY tp.topic_id`
	readTopicMergeSourceSQL = `SELECT v.value_number, v.bytes, v.byte_length,
		coalesce(` + topicValueLiveSQL + `, 0), coalesce(` + topicValuePurgeSQL + `, 0)
		FROM topic_values v INDEXED BY topic_values_by_hash
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.owner_id = ? AND v.topic_id = ? LIMIT ?`
	moveTopicValuesSQL = `UPDATE topic_values SET topic_id = ?, position = position + ?
		WHERE owner_id = ? AND topic_id = ? AND value_number IN (SELECT value FROM json_each(?))`
	markTopicValuesCollapsedSQL = `UPDATE topic_values SET collapsed = 1, collapsed_by = NULL
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
	deleteTopicMergeSourceSQL = `DELETE FROM topics WHERE owner_id = ? AND topic_id = ?
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = topics.topic_id AND v.owner_id = topics.owner_id)
		AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.topic_id = topics.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.from_topic_id = topics.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topics m WHERE m.merged_into = topics.topic_id)
		AND NOT EXISTS (SELECT 1 FROM topic_keys k WHERE k.topic_id = topics.topic_id)`
	// Bound the candidate stream before checking liveness or active marks.
	// UNION ALL avoids materializing the whole source. CROSS JOIN keeps it a
	// coroutine so Go can stop at the row/vector allowance. The eligible seed
	// makes progress even beyond a long prefix of protected stage marks.
	readTopicCleanupMoveSQL = `SELECT v.value_number,
		coalesce(` + topicValueLiveSQL + `, 0), coalesce(` + topicValuePurgeSQL + `, 0),
		` + topicCleanupValueSafeSQL + ` FROM (
		SELECT ` + topicPurgeValueColumnsSQL + ` FROM topic_values v WHERE v.owner_id = ?1 AND v.topic_id = ?2 AND v.value_number = ?3
		UNION ALL SELECT ` + topicPurgeValueColumnsSQL + ` FROM topic_values v INDEXED BY topic_values_by_hash
		WHERE v.owner_id = ?1 AND v.topic_id = ?2 LIMIT ?4) v
		CROSS JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id`
	findTopicCleanupMoveSeedSQL = `SELECT v.value_number FROM topic_values v INDEXED BY topic_values_by_hash
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.owner_id = ? AND v.topic_id = ? AND tp.state = 'merged'
		AND ` + topicCleanupValueSafeSQL + ` AND (` + topicValueLiveSQL + ` OR ` + topicValuePurgeSQL + `) LIMIT 1`
)

type topicMergeResolved struct {
	owner                                 topicOwnerRecord
	intoID, fromID, fromValues, fromBytes int64
	outcome, missing                      string
}

// resolveTopicMerge reads only; no no-op result can abandon a lease or
// complete another move, even when called inside the visible transaction.
func resolveTopicMerge(ctx context.Context, q rowQueryer, req TopicMergeRequest) (topicMergeResolved, error) {
	r := topicMergeResolved{}
	owner, found, err := lookupTopicOwner(ctx, q, req.Owner)
	if err != nil {
		return r, err
	}
	r.owner = owner
	find := func(key string, id, count, bytes *int64) error {
		if !found {
			return nil
		}
		err := q.QueryRowContext(ctx, findLiveTopicForWriteSQL, owner.OwnerID, key).Scan(id, count, bytes)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	var intoValues, intoBytes int64
	if err := find(req.FoldedIntoKey, &r.intoID, &intoValues, &intoBytes); err != nil {
		return r, err
	}
	if err := find(req.FoldedFromKey, &r.fromID, &r.fromValues, &r.fromBytes); err != nil {
		return r, err
	}
	switch {
	case r.intoID == 0 && r.fromID == 0:
		r.outcome, r.missing = "not_found", "both"
	case r.intoID == 0:
		r.outcome, r.missing = "not_found", "into_key"
	case r.fromID == 0:
		r.outcome, r.missing = "not_found", "from_key"
	case r.intoID == r.fromID:
		r.outcome = "same_topic"
	}
	return r, nil
}

func readTopicMergeMoves(ctx context.Context, q rowQueryer, r topicMergeResolved) ([]TopicMergeMove, error) {
	rows, err := q.QueryContext(ctx, readTopicMergeMovesSQL, r.owner.OwnerID, r.intoID, r.fromID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var moves []TopicMergeMove
	for rows.Next() {
		m := TopicMergeMove{ownerID: r.owner.OwnerID}
		if err := rows.Scan(&m.fromID); err != nil {
			return nil, err
		}
		moves = append(moves, m)
	}
	return moves, rows.Err()
}

// ReadTopicMerge resolves both keys and reads their counts/moves in one
// snapshot, without taking a write lease or recording a write transaction.
func (s *Store) ReadTopicMerge(ctx context.Context, req TopicMergeRequest) (TopicMergeRead, error) {
	tx, err := beginTopicRead(ctx, s.db)
	if err != nil {
		return TopicMergeRead{}, err
	}
	defer func() { _ = tx.Rollback() }()
	r, err := resolveTopicMerge(ctx, tx, req)
	if err != nil {
		return TopicMergeRead{}, err
	}
	out := TopicMergeRead{Outcome: r.outcome, Missing: r.missing, FromValues: r.fromValues}
	if r.outcome == "" {
		out.Moves, err = readTopicMergeMoves(ctx, tx, r)
	}
	return out, err
}

type topicMergeValue struct {
	number      int64
	bytes       []byte
	length      int64
	live, final bool
}

func readTopicMergeValues(ctx context.Context, t *topicTx, ownerID, fromID int64) ([]topicMergeValue, error) {
	left := TopicValueReadBound - t.reads.n
	rows, err := t.QueryContext(ctx, readTopicMergeSourceSQL, ownerID, fromID, left+1)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []topicMergeValue
	for rows.Next() {
		if err := t.reads.charge(); err != nil {
			return nil, err
		}
		var v topicMergeValue
		if err := rows.Scan(&v.number, &v.bytes, &v.length, &v.live, &v.final); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// applyTopicMergeMove is the shared physical work of an inline commit and
// a completion batch. Each list becomes exactly one set statement per table;
// vectors go only through deleteTopicValueRows' derived point deletes.
func (t *topicTx) applyTopicMergeMove(ctx context.Context, ownerID, fromID, intoID, offset int64,
	models topicModels, moved, purged []int64) error {
	t.stats.MergeWork = true
	if len(moved) > 0 {
		arg, err := topicNumbersJSON(moved)
		if err != nil {
			return err
		}
		if _, err := t.execValues(ctx, TopicStmtUpdate, moveTopicValuesSQL, intoID, offset, ownerID, fromID, arg); err != nil {
			return err
		}
	}
	if _, err := t.deleteTopicValueRows(ctx, ownerID, topicIndexTables(ownerID), models, purged); err != nil {
		return err
	}
	_, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtDelete, deleteTopicMergeSourceSQL, ownerID, fromID)
	return err
}

// TopicMergeBatch reports physical rows moved or purged and the transaction.
// Done means the source Topic no longer has stored rows.
type TopicMergeBatch struct {
	Moved, Purged int64
	Done          bool
	Tx            TopicTxStats
}

// RunTopicMergeBatch completes one bounded batch of a move. kind must be
// merge_completion or cleanup_batch. Both use cross-process spacing, neither
// waits for a write lease. Cleanup skips active-stage rows; foreground batches
// move live rows with their marks intact. Stale handles are rechecked, and
// already-completed work is an idempotent no-op.
func (s *Store) RunTopicMergeBatch(ctx context.Context, move TopicMergeMove, kind TopicTxKind) (TopicMergeBatch, error) {
	if kind != TopicTxMergeEnd && kind != TopicTxCleanup {
		return TopicMergeBatch{}, errors.New("invalid topic merge batch kind")
	}
	if kind == TopicTxCleanup && move.cleanupSeed == 0 {
		// Direct callers may pass a move read for foreground completion. Find
		// cleanup's seed outside the write transaction, just as discovery does.
		err := s.inReadSnapshot(ctx, func(q rowQueryer) error {
			err := q.QueryRowContext(ctx, findTopicCleanupMoveSeedSQL, move.ownerID, move.fromID).Scan(&move.cleanupSeed)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		})
		if err != nil {
			return TopicMergeBatch{}, err
		}
	}
	var out TopicMergeBatch
	stats, err := s.runTopicTx(ctx, kind, func(t *topicTx) error {
		t.stats.MergeWork = true
		var intoID, offset int64
		err := t.QueryRowContext(ctx, `SELECT merged_into, merge_offset FROM topics
			WHERE owner_id = ? AND topic_id = ? AND state = 'merged'`, move.ownerID, move.fromID).Scan(&intoID, &offset)
		if errors.Is(err, sql.ErrNoRows) {
			out.Done = true
			return nil
		}
		if err != nil {
			return err
		}
		models, err := readTopicModels(ctx, t)
		if err != nil {
			return err
		}
		// One entry can cost 1 moved row or 2+models purged rows. Limit
		// the read by the worst case, so every selected eligible row fits.
		limit := topicPurgeBatchValues(models)
		query := readTopicMergeSourceSQL
		args := []any{move.ownerID, move.fromID, limit}
		if kind == TopicTxCleanup {
			query = readTopicCleanupMoveSQL
			args = []any{move.ownerID, move.fromID, move.cleanupSeed, TopicValueReadBound - t.reads.n}
		}
		rows, err := t.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		var moved, purged []int64
		seen := make(map[int64]bool)
		for rows.Next() {
			if err := t.reads.charge(); err != nil {
				_ = rows.Close()
				return err
			}
			var v topicMergeValue
			safe := true
			var err error
			if kind == TopicTxCleanup {
				err = rows.Scan(&v.number, &v.live, &v.final, &safe)
			} else {
				err = rows.Scan(&v.number, &v.bytes, &v.length, &v.live, &v.final)
			}
			if err != nil {
				_ = rows.Close()
				return err
			}
			if !safe || seen[v.number] {
				continue
			}
			seen[v.number] = true
			if v.live {
				moved = append(moved, v.number)
			} else if v.final {
				purged = append(purged, v.number)
			}
			if int64(len(moved)+len(purged)) == limit {
				break
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := t.applyTopicMergeMove(ctx, move.ownerID, move.fromID, intoID, offset, models, moved, purged); err != nil {
			return err
		}
		out.Moved, out.Purged = int64(len(moved)), int64(len(purged))
		var remains bool
		if err := t.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM topic_values WHERE owner_id = ? AND topic_id = ?)`, move.ownerID, move.fromID).Scan(&remains); err != nil {
			return err
		}
		out.Done = !remains
		return nil
	})
	out.Tx = stats
	return out, err
}

// MergeTopics runs the single-transaction visible commit. Signals and
// refusals roll back without writes. The inline limit is counted before any
// physical mutation; deferred merges update only collapse marks and records.
func (s *Store) MergeTopics(ctx context.Context, req TopicMergeRequest, check TopicMergeCheck) (TopicMergeResult, error) {
	if req.Owner == "" || req.FoldedIntoKey == "" || req.FoldedFromKey == "" {
		return TopicMergeResult{}, errors.New("invalid topic merge request")
	}
	var out TopicMergeResult
	var stats TopicTxStats
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			out, err = s.mergeTopicsCommit(ctx, t, req, check)
			if errors.Is(err, ErrTopicReadBound) {
				return ErrTopicMustStage
			}
			return err
		})
		return err
	})
	if err != nil {
		return TopicMergeResult{Tx: stats}, err
	}
	out.Tx = stats
	return out, nil
}

func (s *Store) mergeTopicsCommit(ctx context.Context, t *topicTx, req TopicMergeRequest, check TopicMergeCheck) (TopicMergeResult, error) {
	r, err := resolveTopicMerge(ctx, t, req)
	if err != nil {
		return TopicMergeResult{}, err
	}
	if r.outcome != "" {
		return TopicMergeResult{Outcome: r.outcome, Missing: r.missing}, nil
	}
	moves, err := readTopicMergeMoves(ctx, t, r)
	if err != nil {
		return TopicMergeResult{}, err
	}
	if len(moves) > 0 {
		return TopicMergeResult{}, ErrTopicMergeMoves
	}
	if r.fromValues > TopicInlineMergeValues {
		return TopicMergeResult{}, ErrTopicMustStage
	}
	// Respect the lease before any checks whose state an in-flight write
	// can change. An unexpired lease changes nothing; an expired lease is
	// abandoned only after every refusal/signal check has passed below.
	if r.owner.LeaseStageID.Valid && !leaseExpired(r.owner.LeaseExpiresMs.Int64, s.now(), s.TopicLeasePeriod()) {
		return TopicMergeResult{}, ErrTopicLeaseHeld
	}
	intoKeys, err := readTopicKeyRows(ctx, t, r.intoID, r.owner.OwnerID)
	if err != nil {
		return TopicMergeResult{}, err
	}
	fromKeys, err := readTopicKeyRows(ctx, t, r.fromID, r.owner.OwnerID)
	if err != nil {
		return TopicMergeResult{}, err
	}
	facts := TopicMergeFacts{KeySize: topicKeyRowsSize(intoKeys) + topicKeyRowsSize(fromKeys) + 1}
	for _, id := range []int64{r.intoID, r.fromID} {
		// The largest-value index bound is separate for each Topic (SR-8.1).
		var rc topicReadCounter
		n, err := largestLiveTopicValue(ctx, t, &rc, r.owner.OwnerID, id)
		if err != nil {
			return TopicMergeResult{}, err
		}
		facts.LargestValue = max(facts.LargestValue, n)
	}
	if check != nil && !check(facts) {
		return TopicMergeResult{}, ErrTopicMergeRefused
	}
	values, err := readTopicMergeValues(ctx, t, r.owner.OwnerID, r.fromID)
	if err != nil {
		return TopicMergeResult{}, err
	}
	var liveBytes [][]byte
	for _, v := range values {
		if v.live {
			liveBytes = append(liveBytes, v.bytes)
		}
	}
	matches, err := lookupTopicValuesByBytes(ctx, t, &t.reads, r.owner.OwnerID, []int64{r.intoID}, liveBytes)
	if err != nil {
		return TopicMergeResult{}, err
	}
	var plan topicMergePlan
	liveIndex := 0
	for _, v := range values {
		if !v.live {
			if v.final {
				plan.purged = append(plan.purged, v.number)
			} else {
				plan.retained = true
			}
			continue
		}
		collapse := false
		for _, m := range matches[liveIndex] {
			live, err := topicValueLive(ctx, t, r.owner.OwnerID, m, true)
			if err != nil {
				return TopicMergeResult{}, err
			}
			collapse = collapse || live
		}
		liveIndex++
		if collapse {
			plan.collapsed = append(plan.collapsed, v.number)
			plan.purged = append(plan.purged, v.number)
			plan.collapsedBytes += v.length
		} else {
			plan.moved = append(plan.moved, v.number)
		}
	}
	plan.movedValues, plan.collapsedValues = int64(len(plan.moved)), int64(len(plan.collapsed))
	models, err := readTopicModels(ctx, t)
	if err != nil {
		return TopicMergeResult{}, err
	}
	// All checks are now decided: expired-lease abandonment belongs to
	// this commit and rolls back with any subsequent failure.
	state, err := s.checkTopicLeaseRec(ctx, t, r.owner)
	if err != nil {
		return TopicMergeResult{}, err
	}
	if state == TopicLeaseHeld {
		return TopicMergeResult{}, ErrTopicLeaseHeld
	}
	return t.publishTopicMerge(ctx, r, intoKeys, fromKeys, plan, models, true)
}

// topicMergePlan is computed before a visible effect. Physical lists include
// already-final non-live rows, which cost purge rows even though usage excludes them.
type topicMergePlan struct {
	moved, purged, collapsed                     []int64
	movedValues, collapsedValues, collapsedBytes int64
	retained                                     bool
}

// publishTopicMerge is the common visible effect and inline decision. Staged
// publishes already carry stage-aware collapse marks, so they never rewrite them.
func (t *topicTx) publishTopicMerge(ctx context.Context, r topicMergeResolved,
	intoKeys, fromKeys []topicKeyRow, plan topicMergePlan, models topicModels, markCollapsed bool) (TopicMergeResult, error) {
	count := countTopicPurge(int64(len(plan.purged)), models)
	inline := !plan.retained && int64(len(plan.moved))+count.Rows() <= TopicRowBudget && count.Vectors <= TopicInlineVectorLimit
	var offset, fromCounter int64
	if err := t.QueryRowContext(ctx, `SELECT position_counter FROM topics WHERE owner_id = ? AND topic_id = ?`, r.owner.OwnerID, r.intoID).Scan(&offset); err != nil {
		return TopicMergeResult{}, err
	}
	if err := t.QueryRowContext(ctx, `SELECT position_counter FROM topics WHERE owner_id = ? AND topic_id = ?`, r.owner.OwnerID, r.fromID).Scan(&fromCounter); err != nil {
		return TopicMergeResult{}, err
	}
	version, err := t.mergeTopicKeys(ctx, r.owner.OwnerID, r.intoID, r.fromID, intoKeys, fromKeys)
	if err != nil {
		return TopicMergeResult{}, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate,
		`UPDATE topics SET position_counter = position_counter + ?, key_version = ?,
		 live_values = live_values + ?, live_bytes = live_bytes + ? WHERE owner_id = ? AND topic_id = ?`,
		fromCounter, version, plan.movedValues, r.fromBytes-plan.collapsedBytes, r.owner.OwnerID, r.intoID); err != nil {
		return TopicMergeResult{}, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, freeOwnerUsageForDeleteSQL,
		plan.collapsedValues, plan.collapsedBytes, r.owner.OwnerID); err != nil {
		return TopicMergeResult{}, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate,
		`UPDATE topic_stages SET topic_id = CASE WHEN topic_id = ?2 THEN NULL ELSE topic_id END,
		 from_topic_id = CASE WHEN from_topic_id = ?2 THEN NULL ELSE from_topic_id END
		 WHERE owner_id = ?1 AND state <> 'staging' AND (topic_id = ?2 OR from_topic_id = ?2)`, r.owner.OwnerID, r.fromID); err != nil {
		return TopicMergeResult{}, err
	}
	// Published staged marks already make the collapsed rows non-live.
	// Inline un-staged collapses are deleted while still live and need no raise.
	if !inline || !markCollapsed {
		if err := t.changeTopicAwaitingPurge(ctx, r.owner.OwnerID, plan.collapsedValues); err != nil {
			return TopicMergeResult{}, err
		}
	}
	if inline {
		if err := t.applyTopicMergeMove(ctx, r.owner.OwnerID, r.fromID, r.intoID, offset, models, plan.moved, plan.purged); err != nil {
			return TopicMergeResult{}, err
		}
	} else {
		if markCollapsed && len(plan.collapsed) > 0 {
			arg, err := topicNumbersJSON(plan.collapsed)
			if err != nil {
				return TopicMergeResult{}, err
			}
			if _, err := t.execValues(ctx, TopicStmtUpdate, markTopicValuesCollapsedSQL, r.owner.OwnerID, arg); err != nil {
				return TopicMergeResult{}, err
			}
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate,
			`UPDATE topics SET state = 'merged', merged_into = ?, merge_offset = ?, live_values = 0, live_bytes = 0 WHERE owner_id = ? AND topic_id = ?`,
			r.intoID, offset, r.owner.OwnerID, r.fromID); err != nil {
			return TopicMergeResult{}, err
		}
	}
	return TopicMergeResult{Outcome: "merged", ValuesMoved: plan.movedValues, ValuesCollapsed: plan.collapsedValues, KeysMoved: int64(len(fromKeys)), Inline: inline}, nil
}

// StagedTopicMerge uses the owner's ordinary staged-write lease. Checks keep
// only value numbers and totals between bounded read snapshots; bytes are held
// for one source chunk. Only Stage writes marks, and only Publish changes any
// visible placement, key or usage. Core runs these steps through runTopicStaged.
type StagedTopicMerge struct {
	s               *Store
	req             TopicMergeRequest
	lease           TopicLease
	resolved        topicMergeResolved
	plan            topicMergePlan
	keysMoved       int64
	checked, opened bool
	staged          int
}

// BeginStagedTopicMerge takes the lease and names both resolved Topics in the
// lease transaction. Checks resolve again after the take, completing any move
// that appeared between core's initial read and the take before checking bounds.
func (s *Store) BeginStagedTopicMerge(ctx context.Context, req TopicMergeRequest) (*StagedTopicMerge, error) {
	if req.Owner == "" || req.FoldedIntoKey == "" || req.FoldedFromKey == "" {
		return nil, errors.New("invalid topic merge request")
	}
	var lease TopicLease
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		lease, err = s.takeTopicLease(ctx, req.Owner, TopicStageMerge, func(t *topicTx, l TopicLease) error {
			r, err := resolveTopicMerge(ctx, t, req)
			if err != nil || r.outcome != "" {
				return err
			}
			_, err = t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate,
				`UPDATE topic_stages SET topic_id = ?, from_topic_id = ? WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`,
				r.intoID, r.fromID, l.stageID, l.ownerID)
			return err
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return &StagedTopicMerge{s: s, req: req, lease: lease}, nil
}

// Lease is the holder token used by the shared renewal routine.
func (m *StagedTopicMerge) Lease() TopicLease { return m.lease }

// Release abandons unpublished marks and clears this holder's lease.
func (m *StagedTopicMerge) Release(ctx context.Context) error {
	return m.s.ReleaseTopicLease(ctx, m.lease)
}

// snapshot confirms the holder inside each read snapshot as well as at every
// write. Source rows and duplicate candidates always use one counter per
// snapshot; splitting the scans never allocates a second allowance in a snapshot.
func (m *StagedTopicMerge) snapshot(ctx context.Context, fn func(rowQueryer) error) error {
	return m.s.inReadSnapshot(ctx, func(q rowQueryer) error {
		if err := m.s.confirmTopicLease(ctx, q, m.lease); err != nil {
			return err
		}
		return fn(q)
	})
}

// Check completes prior moves before the bound and collapse checks. No new
// collapse mark is written on a refusal or a no-op. The renewal routine remains
// active throughout these reads and the spaced physical completion batches.
func (m *StagedTopicMerge) Check(ctx context.Context, check TopicMergeCheck) error {
	m.checked = false
	var intoKeys, fromKeys []topicKeyRow
	for {
		var moves []TopicMergeMove
		if err := m.snapshot(ctx, func(q rowQueryer) error {
			var err error
			m.resolved, err = resolveTopicMerge(ctx, q, m.req)
			if err != nil || m.resolved.outcome != "" {
				return err
			}
			moves, err = readTopicMergeMoves(ctx, q, m.resolved)
			if err != nil || len(moves) > 0 {
				return err
			}
			intoKeys, err = readTopicKeyRows(ctx, q, m.resolved.intoID, m.lease.ownerID)
			if err == nil {
				fromKeys, err = readTopicKeyRows(ctx, q, m.resolved.fromID, m.lease.ownerID)
			}
			return err
		}); err != nil {
			return err
		}
		if m.resolved.outcome != "" {
			m.checked = true
			return nil
		}
		if len(moves) == 0 {
			break
		}
		for _, move := range moves {
			if _, err := m.s.RunTopicMergeBatch(ctx, move, TopicTxMergeEnd); err != nil {
				return err
			}
		}
	}
	facts := TopicMergeFacts{KeySize: topicKeyRowsSize(intoKeys) + topicKeyRowsSize(fromKeys) + 1}
	for _, id := range []int64{m.resolved.intoID, m.resolved.fromID} {
		n, err := m.largestValue(ctx, id)
		if err != nil {
			return err
		}
		facts.LargestValue = max(facts.LargestValue, n)
	}
	if check != nil && !check(facts) {
		return ErrTopicMergeRefused
	}
	plan, err := m.readPlan(ctx)
	if err != nil {
		return err
	}
	m.plan, m.keysMoved, m.checked = plan, int64(len(fromKeys)), true
	return nil
}

func (m *StagedTopicMerge) largestValue(ctx context.Context, topicID int64) (int64, error) {
	return largestLiveTopicValueSnapshots(ctx, m.lease.ownerID, topicID, m.snapshot)
}

const readTopicMergeSourceAfterSQL = `SELECT v.value_number, v.position, v.bytes, v.byte_length,
	coalesce(` + topicValueLiveSQL + `, 0), coalesce(` + topicValuePurgeSQL + `, 0)
	FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	WHERE v.owner_id = ? AND v.topic_id = ? AND v.position > ? ORDER BY v.position LIMIT ?`

func (m *StagedTopicMerge) readPlan(ctx context.Context) (topicMergePlan, error) {
	var plan topicMergePlan
	after := int64(-1)
	for {
		var values []topicMergeValue
		if err := m.snapshot(ctx, func(q rowQueryer) error {
			rows, err := q.QueryContext(ctx, readTopicMergeSourceAfterSQL, m.lease.ownerID, m.resolved.fromID, after, TopicValueReadBound)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			var rc topicReadCounter
			for rows.Next() {
				if err := rc.charge(); err != nil {
					return err
				}
				var v topicMergeValue
				if err := rows.Scan(&v.number, &after, &v.bytes, &v.length, &v.live, &v.final); err != nil {
					return err
				}
				values = append(values, v)
			}
			return rows.Err()
		}); err != nil {
			return topicMergePlan{}, err
		}
		if len(values) == 0 {
			return plan, nil
		}
		collapsed, err := m.findCollapsed(ctx, values)
		if err != nil {
			return topicMergePlan{}, err
		}
		for i, v := range values {
			switch {
			case !v.live && v.final:
				plan.purged = append(plan.purged, v.number)
			case !v.live:
				plan.retained = true
			case collapsed[i]:
				plan.collapsed = append(plan.collapsed, v.number)
				plan.purged = append(plan.purged, v.number)
				plan.collapsedValues++
				plan.collapsedBytes += v.length
			default:
				plan.moved = append(plan.moved, v.number)
				plan.movedValues++
			}
		}
	}
}

// findCollapsed continues even one collision bucket across snapshots. Every
// candidate, including non-live and byte-unequal entries, charges the same
// counter. Source bytes came from a separate, already-closed bounded snapshot.
func (m *StagedTopicMerge) findCollapsed(ctx context.Context, values []topicMergeValue) ([]bool, error) {
	byHash := make(map[int64][]int)
	var hashes []int64
	for i, v := range values {
		if !v.live {
			continue
		}
		h := TopicValueHash(v.bytes)
		if _, ok := byHash[h]; !ok {
			hashes = append(hashes, h)
		}
		byHash[h] = append(byHash[h], i)
	}
	collapsed := make([]bool, len(values))
	group, after := 0, int64(0)
	for group < len(hashes) {
		err := m.snapshot(ctx, func(q rowQueryer) error {
			var rc topicReadCounter
			for group < len(hashes) && rc.n < TopicValueReadBound {
				left := TopicValueReadBound - rc.n
				rows, err := q.QueryContext(ctx, readTopicMergeHashAfterSQL,
					m.lease.ownerID, m.resolved.intoID, hashes[group], after, left)
				if err != nil {
					return err
				}
				n := int64(0)
				for rows.Next() {
					if err := rc.charge(); err != nil {
						_ = rows.Close()
						return err
					}
					var b []byte
					var live bool
					if err := rows.Scan(&after, &b, &live); err != nil {
						_ = rows.Close()
						return err
					}
					n++
					if live {
						for _, i := range byHash[hashes[group]] {
							collapsed[i] = collapsed[i] || bytes.Equal(b, values[i].bytes)
						}
					}
				}
				if err := rows.Err(); err != nil {
					_ = rows.Close()
					return err
				}
				if err := rows.Close(); err != nil {
					return err
				}
				if n < left {
					group++
					after = 0
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return collapsed, nil
}

const readTopicMergeHashAfterSQL = `SELECT v.value_number, v.bytes, coalesce(` + topicValueLiveSQL + `, 0)
	FROM topic_values v INDEXED BY topic_values_by_hash
	JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
	WHERE v.owner_id = ? AND v.topic_id = ? AND v.hash = ? AND v.value_number > ?
	ORDER BY v.value_number LIMIT ?`

// Nothing and Result expose the re-resolved no-op without publishing a stage.
func (m *StagedTopicMerge) Nothing() bool { return m.checked && m.resolved.outcome != "" }
func (m *StagedTopicMerge) Result() TopicMergeResult {
	if m.Nothing() {
		return TopicMergeResult{Outcome: m.resolved.outcome, Missing: m.resolved.missing}
	}
	return TopicMergeResult{Outcome: "merged", ValuesMoved: m.plan.movedValues, ValuesCollapsed: m.plan.collapsedValues, KeysMoved: m.keysMoved}
}

const recordMergeStageDeltasSQL = `UPDATE topic_stages SET topic_id = ?, from_topic_id = ?,
	owner_delta_topics = -1, owner_delta_values = ?, owner_delta_bytes = ?,
	topic_delta_values = ?, topic_delta_bytes = ?, from_topic_delta_values = ?, from_topic_delta_bytes = ?
	WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`
const markTopicValuesCollapsedByStageSQL = `UPDATE topic_values SET collapsed = 1, collapsed_by = ?
	WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`

// Stage records all deltas even when no source value collapses. Every mark
// batch is one set update within the row budget and confirms and renews first.
func (m *StagedTopicMerge) Stage(ctx context.Context) error {
	if !m.checked || m.Nothing() {
		return errors.New("store.StagedTopicMerge.Stage: nothing checked to stage")
	}
	for !m.opened || m.staged < len(m.plan.collapsed) {
		end := min(m.staged+TopicRowBudget, len(m.plan.collapsed))
		_, err := m.s.runTopicTx(ctx, TopicTxStaging, func(t *topicTx) error {
			if err := m.s.confirmAndRenewTopicLease(ctx, t, m.lease); err != nil {
				return err
			}
			if !m.opened {
				p, r := m.plan, m.resolved
				n, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate, recordMergeStageDeltasSQL,
					r.intoID, r.fromID, -p.collapsedValues, -p.collapsedBytes, p.movedValues,
					r.fromBytes-p.collapsedBytes, -r.fromValues, -r.fromBytes, m.lease.stageID, m.lease.ownerID)
				if err != nil {
					return err
				}
				if n != 1 {
					return ErrTopicLeaseLost
				}
			}
			if end == m.staged {
				return nil
			}
			arg, err := topicNumbersJSON(m.plan.collapsed[m.staged:end])
			if err != nil {
				return err
			}
			_, err = t.execValues(ctx, TopicStmtUpdate, markTopicValuesCollapsedByStageSQL, m.lease.stageID, m.lease.ownerID, arg)
			return err
		})
		if err != nil {
			return err
		}
		m.opened, m.staged = true, end
	}
	return nil
}

// Publish is the sole visible staged commit. It reads persisted deltas, never
// values for usage, and shares the single-transaction merge's keys, counters,
// retirement and physical inline decision. Deferred marks become effective
// together with the merge when the stage is published in this transaction.
func (m *StagedTopicMerge) Publish(ctx context.Context) (TopicMergeResult, error) {
	if !m.checked || m.Nothing() || !m.opened || m.staged != len(m.plan.collapsed) {
		return TopicMergeResult{}, errors.New("store.StagedTopicMerge.Publish: not staged")
	}
	var res TopicMergeResult
	stats, err := m.s.runTopicTx(ctx, TopicTxPublish, func(t *topicTx) error {
		if err := m.s.confirmTopicLease(ctx, t, m.lease); err != nil {
			return err
		}
		r, p := m.resolved, m.plan
		if err := t.QueryRowContext(ctx, `SELECT topic_id, from_topic_id, -owner_delta_values,
			-owner_delta_bytes, topic_delta_values, -from_topic_delta_values, -from_topic_delta_bytes
			FROM topic_stages WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`, m.lease.stageID, m.lease.ownerID).
			Scan(&r.intoID, &r.fromID, &p.collapsedValues, &p.collapsedBytes, &p.movedValues, &r.fromValues, &r.fromBytes); err != nil {
			return err
		}
		moves, err := readTopicMergeMoves(ctx, t, r)
		if err != nil {
			return err
		}
		if len(moves) > 0 {
			return ErrTopicMergeMoves
		}
		intoKeys, err := readTopicKeyRows(ctx, t, r.intoID, m.lease.ownerID)
		if err != nil {
			return err
		}
		fromKeys, err := readTopicKeyRows(ctx, t, r.fromID, m.lease.ownerID)
		if err != nil {
			return err
		}
		models, err := readTopicModels(ctx, t)
		if err != nil {
			return err
		}
		if n, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate, publishStageSQL, m.lease.stageID, m.lease.ownerID); err != nil {
			return err
		} else if n != 1 {
			return ErrTopicLeaseLost
		}
		res, err = t.publishTopicMerge(ctx, r, intoKeys, fromKeys, p, models, false)
		if err != nil {
			return err
		}
		return clearTopicLease(ctx, t, m.lease)
	})
	res.Tx = stats
	return res, err
}
