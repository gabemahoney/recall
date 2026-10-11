package store

// The Topic delete and the single-transaction remove (SR-5.4, SR-5.5, SR-8.1,
// SR-8.2, SR-2.5, SR-3.3; Resolutions 42 and 52). Design: this comment and
// docs/architecture/topics.md, section "Remove, delete and deferred physical
// work".
//
// # Visible commits
//
// Each write kind's visible commit is one function (deleteTopicCommit,
// removeTopicValuesCommit), run as one transaction of kind TopicTxVisibleCommit
// by the exported call that waits through RetryTopicWrite, as the add does
// (topic_add.go). A change to what every visible commit does, such as Epic
// 15a's raise of the owner's awaiting-purge count for the once-live rows a
// commit leaves to clean-up, is made in these functions and in
// retireTopic. Rows are deleted only through topic_purge.go.
//
// Both calls take the owner's lease the way the add does (checkTopicLeaseRec):
// held by a stage, the commit rolls back having changed nothing and the call
// waits, without a time limit; expired, the commit abandons it in its own
// transaction and proceeds. Neither call ever stages or takes a lease. Neither
// creates an owner record: an owner with none has no Topics, so the call finds
// nothing and writes nothing.
//
// # Delete
//
// DeleteTopic resolves a folded key to one of the owner's live Topics
// (findLiveTopicForWriteSQL). None: found is false and nothing is written.
// Otherwise, in one transaction:
//
//   - the Topic's rows are deleted inline (deleteTopicRowsInline) only when
//     both conditions hold: finding them reads at most
//     maxInlinePurgeValues + 1 entries of the stored-Topic index (a larger
//     set could never be inline, so the read is at most 501 entries with no
//     model recorded, within the read bound), and the count of
//     topic_purge.go's decision allows it. Otherwise no value, index or vector
//     row is deleted and the rows are left to clean-up; the Topic's
//     deletion makes them not live (topic_live.go) and they are never read
//     again by any read, lookup or count;
//   - retireTopic records the Topic deleted, deletes its key rows and its
//     key-document row and frees its usage from the Topic record's counts
//     and its keys' bytes, reading no value.
//
// The values removed is the Topic record's live value count.
//
// # Remove
//
// RemoveTopicValues is the remove of at most TopicInlineRemoveValues (1,000)
// distinct values; more is a programmer error (a remove that large is the staged
// remove's). In one transaction it resolves the key to a live Topic (none:
// nothing is written and no value is removed), finds each value among the
// Topic's live values by the hash lookup with its bytes compared and its
// liveness decided by the shared definition (lookupTopicValuesByBytes,
// topicValueLive), and:
//
//   - if the lookups would read past TopicValueReadBound index entries, the
//     transaction rolls back having changed nothing and the call returns
//     ErrTopicMustStage (hash collisions put more than the bound's entries
//     under one hash);
//   - if the matches are every live value of the Topic, the Topic is deleted
//     exactly as a delete does (deleteTopicRowsInline, retireTopic), which
//     frees the Topic's counts whole; the stored-values read passing the
//     read bound leaves the rows to clean-up and never stages;
//   - otherwise the matched values are made not live: their rows are deleted
//     inline when the decision of topic_purge.go allows it, else marked
//     removed (removed = 1, removed_by NULL: a visible commit's mark, in
//     force at once), and the Topic's counts and the owner's usage fall by
//     exactly the removed values' count and bytes.
//
// Removal never checks size caps or any bound beyond the read bound. The
// value-index rows of marked values stay until purged (SR-2.5's exception
// for lexical statistics); the rows of a Topic's other dead values stay too.
//
// # Reads and the record
//
// Every statement names the owner it acts on. Reads reach value rows only
// through the Topic's index entries and charge every entry to the
// transaction's read counter (topicReadCounter); no read passes
// TopicValueReadBound. Errors wrap the database's error with a fixed prefix
// and never hold a key, value or owner byte.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// TopicInlineRemoveValues is the most distinct values one single-transaction
// remove carries (SR-8.2): marking costs one budgeted row each.
const TopicInlineRemoveValues = TopicRowBudget

// ErrTopicRemoveTooManyValues: more than TopicInlineRemoveValues distinct
// values. A programmer error: such a call is the staged remove's.
var ErrTopicRemoveTooManyValues = errors.New("topic remove carries more distinct values than one visible commit takes")

// The delete's and remove's statements, named so plan tests run the
// production text.
const (
	// findLiveTopicForWriteSQL resolves a folded key to a live Topic of the
	// owner through topic_keys' UNIQUE (owner_id, folded) index (args: owner,
	// folded): the Topic and the live value count and bytes its record holds.
	findLiveTopicForWriteSQL = `
		SELECT tp.topic_id, tp.live_values, tp.live_bytes
		FROM topic_keys k JOIN topics tp ON tp.topic_id = k.topic_id AND tp.owner_id = k.owner_id
		WHERE k.owner_id = ? AND k.folded = ? AND ` + topicLiveSQL
	// readTopicStoredValuesSQL reads the value numbers of the rows stored
	// under a Topic, live or not, through the stored-Topic index entries
	// (topic_id is the leading column of every index of the table) (args:
	// owner, topic, limit).
	readTopicStoredValuesSQL = `SELECT value_number FROM topic_values WHERE owner_id = ? AND topic_id = ? LIMIT ?`
	// deleteTopicKeysSQL deletes every key row of a Topic (args: topic,
	// owner).
	deleteTopicKeysSQL = `DELETE FROM topic_keys WHERE topic_id = ? AND owner_id = ?`
	// recordTopicDeletedSQL records a live Topic deleted and zeroes its
	// counts, which its deletion freed from the owner's usage (args: topic,
	// owner); no row means the Topic was not live.
	recordTopicDeletedSQL = `
		UPDATE topics SET state = 'deleted', live_values = 0, live_bytes = 0
		WHERE topic_id = ? AND owner_id = ? AND ` + topicLiveCond
	// freeOwnerUsageForDeleteSQL frees a deleted Topic from the owner's
	// usage (args: values, bytes, owner): one Topic, its live values and the
	// bytes of its live values and keys.
	freeOwnerUsageForDeleteSQL = `
		UPDATE topic_owners SET topics_used = topics_used - 1, values_used = values_used - ?,
		       bytes_used = bytes_used - ?
		WHERE owner_id = ?`
	// markTopicValuesRemovedSQL marks the owner's values removed by a visible
	// commit: removed = 1 with no removing stage, so a value still carrying an
	// abandoned remove stage's mark is not live (args: owner, JSON array of
	// value numbers).
	markTopicValuesRemovedSQL = `
		UPDATE topic_values SET removed = 1, removed_by = NULL
		WHERE owner_id = ? AND value_number IN (SELECT value FROM json_each(?))`
	// lowerTopicCountsSQL lowers a live Topic's counts by the removed values
	// (args: values, bytes, topic, owner).
	lowerTopicCountsSQL = `
		UPDATE topics SET live_values = live_values - ?, live_bytes = live_bytes - ?
		WHERE topic_id = ? AND owner_id = ? AND ` + topicLiveCond
	// lowerOwnerUsageSQL lowers the owner's usage by removed values (args:
	// values, bytes, owner).
	lowerOwnerUsageSQL = `
		UPDATE topic_owners SET values_used = values_used - ?, bytes_used = bytes_used - ?
		WHERE owner_id = ?`
)

// deleteTopicKeyDocumentSQL deletes a Topic's key-document row from the
// owner's key index named by names, by rowid (args: topic).
func deleteTopicKeyDocumentSQL(names topicIndexNames) string {
	return `DELETE FROM ` + names.Key + ` WHERE rowid = ?`
}

// retireTopic is the Topic-deletion step every deletion of a Topic shares
// (delete, the last-value remove, and the staged remove's publish): in t it
// records the Topic deleted, deletes its key rows and its key-document row,
// and frees its usage from the owner: one Topic, values live values and
// bytes live bytes (the counts the Topic record holds, read by the caller),
// and every key's bytes. It reads no value. The caller has resolved the
// Topic as live under ownerID and applied any pending change to its counts.
func (t *topicTx) retireTopic(ctx context.Context, ownerID int64, names topicIndexNames,
	topicID, values, bytes int64) error {
	var keyBytes, keys int64
	if err := t.QueryRowContext(ctx, readTopicKeySizeSQL, topicID, ownerID).Scan(&keyBytes, &keys); err != nil {
		return fmt.Errorf("read key bytes: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtDelete, deleteTopicKeysSQL, topicID, ownerID); err != nil {
		return fmt.Errorf("delete topic keys: %w", err)
	}
	if _, err := t.execKeyIndex(ctx, TopicStmtDelete, deleteTopicKeyDocumentSQL(names), topicID); err != nil {
		return fmt.Errorf("delete key document: %w", err)
	}
	if n, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, recordTopicDeletedSQL, topicID, ownerID); err != nil {
		return fmt.Errorf("record topic deleted: %w", err)
	} else if n != 1 {
		return errors.New("record topic deleted: topic is not live")
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, freeOwnerUsageForDeleteSQL,
		values, bytes+keyBytes, ownerID); err != nil {
		return fmt.Errorf("free owner usage: %w", err)
	}
	return nil
}

// deleteTopicRowsInline deletes the rows of every value stored under the
// Topic when the inline limits allow it (see the file comment, "Delete"), and
// reports whether it did. It reads at most maxInlinePurgeValues + 1 entries,
// charged to the transaction's read counter; with more, or when the count
// passes either inline limit, it deletes nothing.
func (t *topicTx) deleteTopicRowsInline(ctx context.Context, ownerID int64, names topicIndexNames, topicID int64) (bool, error) {
	models, err := readTopicModels(ctx, t)
	if err != nil {
		return false, err
	}
	maxInline := maxInlinePurgeValues(models)
	rows, err := t.QueryContext(ctx, readTopicStoredValuesSQL, ownerID, topicID, maxInline+1)
	if err != nil {
		return false, fmt.Errorf("read stored values: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var numbers []int64
	for rows.Next() {
		if err := t.reads.charge(); err != nil {
			return false, err
		}
		var n int64
		if err := rows.Scan(&n); err != nil {
			return false, fmt.Errorf("read stored values: scan: %w", err)
		}
		numbers = append(numbers, n)
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("read stored values: %w", err)
	}
	if err := rows.Close(); err != nil {
		return false, fmt.Errorf("read stored values: %w", err)
	}
	if !countTopicPurge(int64(len(numbers)), models).Inline() {
		return false, nil
	}
	if _, err := t.deleteTopicValueRows(ctx, ownerID, names, models, numbers); err != nil {
		return false, err
	}
	return true, nil
}

// TopicDeleteRequest is one delete: the owner and a folded key of the Topic.
type TopicDeleteRequest struct {
	Owner     string
	FoldedKey string
}

// TopicDeleteResult is what a committed delete reports.
type TopicDeleteResult struct {
	// Found is false when no live Topic of the owner has the key; nothing
	// was written.
	Found bool
	// ValuesRemoved is the live value count the Topic's record held.
	ValuesRemoved int64
	// RowsDeleted reports that the Topic's value, index and vector rows were
	// deleted in the transaction; false means they were left to clean-up.
	RowsDeleted bool
	// Tx is the transaction's record (SR-8.5).
	Tx TopicTxStats
}

// DeleteTopic is the delete (see the file comment): one visible commit,
// waiting through the owner's lease. On every error nothing is visible; the
// record of the transaction, when one ran, is returned beside the error.
func (s *Store) DeleteTopic(ctx context.Context, req TopicDeleteRequest) (TopicDeleteResult, error) {
	if req.Owner == "" || req.FoldedKey == "" {
		return TopicDeleteResult{}, fmt.Errorf("%w: owner and key are required", errTopicRemoveInvalid)
	}
	var res TopicDeleteResult
	var stats TopicTxStats
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			var err error
			res, err = s.deleteTopicCommit(ctx, t, req)
			return err
		})
		return err
	})
	if err != nil {
		return TopicDeleteResult{Tx: stats}, err
	}
	res.Tx = stats
	return res, nil
}

// deleteTopicCommit is the delete's visible commit.
func (s *Store) deleteTopicCommit(ctx context.Context, t *topicTx, req TopicDeleteRequest) (TopicDeleteResult, error) {
	owner, topicID, liveValues, liveBytes, found, err := s.resolveTopicForWrite(ctx, t, req.Owner, req.FoldedKey)
	if err != nil || !found {
		return TopicDeleteResult{}, err
	}
	names := topicIndexTables(owner.OwnerID)
	rowsDeleted, err := t.deleteTopicRowsInline(ctx, owner.OwnerID, names, topicID)
	if errors.Is(err, ErrTopicReadBound) {
		// A delete never stages and never needs the stored values: leave the
		// rows to clean-up.
		rowsDeleted, err = false, nil
	}
	if err != nil {
		return TopicDeleteResult{}, err
	}
	if err := t.retireTopic(ctx, owner.OwnerID, names, topicID, liveValues, liveBytes); err != nil {
		return TopicDeleteResult{}, err
	}
	return TopicDeleteResult{Found: true, ValuesRemoved: liveValues, RowsDeleted: rowsDeleted}, nil
}

// resolveTopicForWrite is the start every delete and remove commit shares:
// the owner's record (an owner with none has no Topics: found is false and
// nothing is written), its lease (ErrTopicLeaseHeld while another stage holds
// an unexpired one; an expired one is abandoned in t), and the live Topic of
// the folded key with the live value count and bytes its record holds.
func (s *Store) resolveTopicForWrite(ctx context.Context, t *topicTx, ownerIdentity, folded string) (
	owner topicOwnerRecord, topicID, liveValues, liveBytes int64, found bool, err error) {
	owner, ok, err := lookupTopicOwner(ctx, t, ownerIdentity)
	if err != nil {
		return owner, 0, 0, 0, false, err
	}
	if !ok {
		return owner, 0, 0, 0, false, nil
	}
	state, err := s.checkTopicLeaseRec(ctx, t, owner)
	if err != nil {
		return owner, 0, 0, 0, false, err
	}
	if state == TopicLeaseHeld {
		return owner, 0, 0, 0, false, ErrTopicLeaseHeld
	}
	err = t.QueryRowContext(ctx, findLiveTopicForWriteSQL, owner.OwnerID, folded).Scan(&topicID, &liveValues, &liveBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return owner, 0, 0, 0, false, nil
	}
	if err != nil {
		return owner, 0, 0, 0, false, fmt.Errorf("find topic by key: %w", err)
	}
	return owner, topicID, liveValues, liveBytes, true, nil
}

// errTopicRemoveInvalid: a malformed request (a programmer error).
var errTopicRemoveInvalid = errors.New("topic remove: invalid request")

// TopicRemoveRequest is one single-transaction remove. Values are distinct by
// exact bytes, none empty or holding U+0000, and at most
// TopicInlineRemoveValues.
type TopicRemoveRequest struct {
	Owner     string
	FoldedKey string
	Values    [][]byte
}

// TopicRemoveResult is what a committed remove reports.
type TopicRemoveResult struct {
	// Found is false when no live Topic of the owner has the key; nothing
	// was written and Removed is all false.
	Found bool
	// Removed[i] reports that Values[i] was live in the Topic and is removed.
	Removed []bool
	// Deleted reports that the call removed the Topic's last live value and
	// so deleted the Topic.
	Deleted bool
	// RowsDeleted reports that the removed values' rows (a deleted Topic's
	// rows, when Deleted) were deleted in the transaction rather than marked
	// or left to clean-up.
	RowsDeleted bool
	// Tx is the transaction's record (SR-8.5).
	Tx TopicTxStats
}

// RemoveTopicValues is the single-transaction remove (see the file comment).
// It returns ErrTopicMustStage when its lookups would pass the read bound and
// ErrTopicRemoveTooManyValues for a call no core caller builds, and otherwise
// a wrapped database error. On every error nothing is visible; the record of
// the transaction, when one ran, is returned beside the error.
func (s *Store) RemoveTopicValues(ctx context.Context, req TopicRemoveRequest) (TopicRemoveResult, error) {
	if err := validateTopicRemoveRequest(req); err != nil {
		return TopicRemoveResult{}, err
	}
	var res TopicRemoveResult
	var stats TopicTxStats
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			var err error
			res, err = s.removeTopicValuesCommit(ctx, t, req)
			return err
		})
		return err
	})
	if err != nil {
		return TopicRemoveResult{Tx: stats}, err
	}
	res.Tx = stats
	return res, nil
}

// validateTopicRemoveRequest refuses a request no core caller can build.
func validateTopicRemoveRequest(req TopicRemoveRequest) error {
	if len(req.Values) > TopicInlineRemoveValues {
		return ErrTopicRemoveTooManyValues
	}
	if req.Owner == "" || req.FoldedKey == "" || len(req.Values) == 0 {
		return fmt.Errorf("%w: owner, key and at least one value are required", errTopicRemoveInvalid)
	}
	seen := make(map[string]struct{}, len(req.Values))
	for _, v := range req.Values {
		if len(v) == 0 {
			return fmt.Errorf("%w: a value is empty", errTopicRemoveInvalid)
		}
		if _, dup := seen[string(v)]; dup {
			return fmt.Errorf("%w: values must be distinct", errTopicRemoveInvalid)
		}
		seen[string(v)] = struct{}{}
	}
	return nil
}

// removeTopicValuesCommit is the remove's visible commit. A read bound the
// by-bytes lookups (or the liveness checks of their matches) would pass is the
// must-stage signal, and the transaction rolls back. The last-value delete's
// read of the stored values shares the bound but never stages: passing it
// leaves the rows to clean-up, as a delete does.
func (s *Store) removeTopicValuesCommit(ctx context.Context, t *topicTx, req TopicRemoveRequest) (TopicRemoveResult, error) {
	res, err := s.removeTopicValuesBody(ctx, t, req)
	if errors.Is(err, ErrTopicReadBound) {
		return TopicRemoveResult{}, ErrTopicMustStage
	}
	return res, err
}

// removeTopicValuesBody is the remove's commit body.
func (s *Store) removeTopicValuesBody(ctx context.Context, t *topicTx, req TopicRemoveRequest) (TopicRemoveResult, error) {
	res := TopicRemoveResult{Removed: make([]bool, len(req.Values))}
	owner, topicID, liveValues, liveBytes, found, err := s.resolveTopicForWrite(ctx, t, req.Owner, req.FoldedKey)
	if err != nil || !found {
		return res, err
	}
	res.Found = true

	// Match every value by exact bytes among the Topic's live values.
	matches, err := lookupTopicValuesByBytes(ctx, t, &t.reads, owner.OwnerID, []int64{topicID}, req.Values)
	if errors.Is(err, ErrTopicReadBound) {
		return TopicRemoveResult{}, ErrTopicMustStage
	}
	if err != nil {
		return TopicRemoveResult{}, err
	}
	var numbers []int64
	var bytes int64
	for i, ms := range matches {
		for _, m := range ms {
			live, err := topicValueLive(ctx, t, owner.OwnerID, m, true)
			if err != nil {
				return TopicRemoveResult{}, err
			}
			if live {
				res.Removed[i] = true
				numbers = append(numbers, m.ValueNumber)
				bytes += int64(len(req.Values[i]))
			}
		}
	}
	if len(numbers) == 0 {
		return res, nil // nothing to remove: nothing to write
	}
	names := topicIndexTables(owner.OwnerID)
	n := int64(len(numbers))

	// The call removes every live value of the Topic: delete the Topic.
	if n >= liveValues {
		rowsDeleted, err := t.deleteTopicRowsInline(ctx, owner.OwnerID, names, topicID)
		if errors.Is(err, ErrTopicReadBound) {
			// Behaves like a delete: the stored-values read passing the shared
			// bound is not a must-stage signal (only the by-bytes lookups are);
			// the rows are left to clean-up.
			rowsDeleted, err = false, nil
		}
		if err != nil {
			return TopicRemoveResult{}, err
		}
		if err := t.retireTopic(ctx, owner.OwnerID, names, topicID, liveValues, liveBytes); err != nil {
			return TopicRemoveResult{}, err
		}
		res.Deleted, res.RowsDeleted = true, rowsDeleted
		return res, nil
	}

	// Otherwise make the matched values not live: delete their rows inline
	// when the decision allows it, else mark them removed.
	models, err := readTopicModels(ctx, t)
	if err != nil {
		return TopicRemoveResult{}, err
	}
	if countTopicPurge(n, models).Inline() {
		if _, err := t.deleteTopicValueRows(ctx, owner.OwnerID, names, models, numbers); err != nil {
			return TopicRemoveResult{}, err
		}
		res.RowsDeleted = true
	} else {
		arg, err := topicNumbersJSON(numbers)
		if err != nil {
			return TopicRemoveResult{}, err
		}
		if _, err := t.execValues(ctx, TopicStmtUpdate, markTopicValuesRemovedSQL, owner.OwnerID, arg); err != nil {
			return TopicRemoveResult{}, fmt.Errorf("mark values removed: %w", err)
		}
	}
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, lowerTopicCountsSQL,
		n, bytes, topicID, owner.OwnerID); err != nil {
		return TopicRemoveResult{}, fmt.Errorf("lower topic counts: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, lowerOwnerUsageSQL,
		n, bytes, owner.OwnerID); err != nil {
		return TopicRemoveResult{}, fmt.Errorf("lower owner usage: %w", err)
	}
	return res, nil
}
