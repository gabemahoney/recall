package store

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
//
// A merge commit detaches finished stages' obsolete source-Topic references
// before retiring the source. The stage itself and every value's reference to
// it survive, so its published/abandoned marks keep exactly their meaning.
//
// Source rows and collapse by-bytes probes share t.reads: together they
// examine at most TopicValueReadBound entries. Each Topic's largest-value
// index walk has its own separate bound, as SR-8.1 specifies.

import (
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

// TopicMergeFacts are the merge bound's inputs read in the visible commit.
type TopicMergeFacts struct{ LargestValue, KeySize int64 }

// TopicMergeCheck applies core's bound. False rolls the transaction back.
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
type TopicMergeMove struct{ ownerID, fromID int64 }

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
		AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = topics.topic_id AND v.owner_id = topics.owner_id)`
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
// waits for a write lease. A stale work handle is an idempotent no-op.
func (s *Store) RunTopicMergeBatch(ctx context.Context, move TopicMergeMove, kind TopicTxKind) (TopicMergeBatch, error) {
	if kind != TopicTxMergeEnd && kind != TopicTxCleanup {
		return TopicMergeBatch{}, errors.New("invalid topic merge batch kind")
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
		rows, err := t.QueryContext(ctx, readTopicMergeSourceSQL, move.ownerID, move.fromID, limit)
		if err != nil {
			return err
		}
		var moved, purged []int64
		for rows.Next() {
			if err := t.reads.charge(); err != nil {
				_ = rows.Close()
				return err
			}
			var v topicMergeValue
			if err := rows.Scan(&v.number, &v.bytes, &v.length, &v.live, &v.final); err != nil {
				_ = rows.Close()
				return err
			}
			if v.live {
				moved = append(moved, v.number)
			} else if v.final {
				purged = append(purged, v.number)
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
	var moved, purged, collapsed []int64
	var collapsedBytes int64
	liveIndex := 0
	retained := false
	for _, v := range values {
		if !v.live {
			if v.final {
				purged = append(purged, v.number)
			} else {
				retained = true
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
			collapsed = append(collapsed, v.number)
			purged = append(purged, v.number)
			collapsedBytes += v.length
		} else {
			moved = append(moved, v.number)
		}
	}
	models, err := readTopicModels(ctx, t)
	if err != nil {
		return TopicMergeResult{}, err
	}
	count := countTopicPurge(int64(len(purged)), models)
	inline := !retained && int64(len(moved))+count.Rows() <= TopicRowBudget && count.Vectors <= TopicInlineVectorLimit
	// All checks are now decided: expired-lease abandonment belongs to
	// this commit and rolls back with any subsequent failure.
	state, err := s.checkTopicLeaseRec(ctx, t, r.owner)
	if err != nil {
		return TopicMergeResult{}, err
	}
	if state == TopicLeaseHeld {
		return TopicMergeResult{}, ErrTopicLeaseHeld
	}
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
		fromCounter, version, r.fromValues-int64(len(collapsed)), r.fromBytes-collapsedBytes, r.owner.OwnerID, r.intoID); err != nil {
		return TopicMergeResult{}, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, freeOwnerUsageForDeleteSQL,
		int64(len(collapsed)), collapsedBytes, r.owner.OwnerID); err != nil {
		return TopicMergeResult{}, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate,
		`UPDATE topic_stages SET topic_id = CASE WHEN topic_id = ?2 THEN NULL ELSE topic_id END,
		 from_topic_id = CASE WHEN from_topic_id = ?2 THEN NULL ELSE from_topic_id END
		 WHERE owner_id = ?1 AND state <> 'staging' AND (topic_id = ?2 OR from_topic_id = ?2)`, r.owner.OwnerID, r.fromID); err != nil {
		return TopicMergeResult{}, err
	}
	if inline {
		if err := t.applyTopicMergeMove(ctx, r.owner.OwnerID, r.fromID, r.intoID, offset, models, moved, purged); err != nil {
			return TopicMergeResult{}, err
		}
	} else {
		if len(collapsed) > 0 {
			arg, err := topicNumbersJSON(collapsed)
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
	return TopicMergeResult{Outcome: "merged", ValuesMoved: int64(len(moved)), ValuesCollapsed: int64(len(collapsed)), KeysMoved: int64(len(fromKeys)), Inline: inline}, nil
}
