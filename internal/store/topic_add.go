package store

// The single-transaction Topic add (SR-2.1, SR-2.2, SR-2.3, SR-2.5, SR-3.3,
// SR-3.5, SR-5.3, SR-8.1, SR-8.2, SR-8.5, SR-10.6). Design: this comment;
// docs/architecture/topics.md.
//
// # What the visible commit writes
//
// AddTopicValues runs one transaction of kind TopicTxVisibleCommit (begun
// immediately, so it takes the write lock at once, and recorded by the
// shared wrapper, runTopicTx). Inside it:
//
//  1. the owner record is found, or created with its two lexical indexes
//     (getOrCreateTopicOwner), so an add for an owner that has none, an
//     admin add to an unknown well-formed target included, creates it;
//  2. the folded key is resolved by an indexed lookup on the owner's key
//     rows (findLiveTopicByKeySQL) to a live Topic or to none;
//  3. for an existing Topic, its key size is read from its own key rows
//     (readTopicKeySizeSQL, at most 2,668 rows); for one the add creates,
//     it is the new key's bytes;
//  4. for an existing Topic, every distinct value is looked up by bytes
//     among the Topic's live values (lookupTopicValuesByBytes: the hash
//     index, bytes compared on a match, every entry read counted against
//     the read bound), liveness decided by the shared definition
//     (topicValueLive). If the reads would pass TopicValueReadBound the
//     transaction rolls back, having changed nothing, and the call returns
//     ErrTopicMustStage;
//  5. core's check function is given the facts its checks need
//     (TopicAddFacts) and answers proceed or refuse. A refusal rolls the
//     whole transaction back, an owner record created in step 1 included,
//     and the call returns ErrTopicAddRefused. The store spells no catalogue
//     text and chooses no tier: core's caller keeps its own error;
//  6. on proceed, for a created Topic: the Topic record (state live, the
//     next owner-local number from the owner's counter, its first key
//     version from the one key-version counter, and counts), its key row
//     (the written form byte for byte, the folded form, place 0) and its
//     key-document row in the owner's key index (the display key). For
//     every newly stored value, in call order: a value row at the next
//     position after the Topic's position counter (exact bytes, length,
//     hash, a value number from the table's counter, and pending embedding
//     state: no vector model or key version, not failed, no failures, no
//     retry due time and no phase numbers) and a value-index row keyed by
//     the value number holding the bytes. The Topic's position counter,
//     live count and live bytes advance, and so do the owner's usage
//     counters: the Topic count only when a Topic was created, the storage
//     bytes by the new values plus a created key (SR-3.5).
//
// A value that is already live in the Topic is not written. An add made only
// of such values writes nothing and commits an empty transaction. The call
// never embeds and never reads or writes a message table, and it never reads
// a whole Topic or a whole owner.
//
// # The threshold
//
// A visible commit carries at most TopicInlineAddValues (500) distinct
// values: a value costs two budgeted rows (its row and its index row), and
// TopicRowBudget is 1,000. A larger call is a programmer error here
// (ErrTopicAddTooManyValues, before any transaction begins), because the
// staged path (SR-8.3) takes it: no path can exceed the row budget. The
// caller passes distinct values, by exact bytes, in the order they first
// appear in the call.
//
// # Ownership of statements
//
// Every statement names the owner it acts on (the internal owner number the
// call resolved) or reaches rows only through a key found under it. No
// statement reads another owner's rows. The schema's uniqueness constraints
// (folded key per owner, stored position per Topic) are a backstop: a
// concurrent write that would break one fails the whole call, and nothing
// is visible.
//
// # Lease
//
// The owner's write lease belongs to the staged path; this transaction does
// not consult it.
//
// # Errors
//
// Errors wrap the database's error with a fixed prefix and never hold a
// key, value or owner byte.

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// TopicInlineAddValues is the most distinct values a single-transaction
// add carries (SR-8.2): two budgeted rows each, within TopicRowBudget.
const TopicInlineAddValues = TopicRowBudget / 2

// Errors AddTopicValues returns besides database failures.
var (
	// ErrTopicMustStage: the visible commit's reads would pass the read
	// bound. The transaction rolled back and changed nothing; the call
	// runs staged instead (SR-8.1).
	ErrTopicMustStage = errors.New("topic add passes a read bound: it must stage")
	// ErrTopicAddRefused: the check function refused the call. The
	// transaction rolled back and changed nothing.
	ErrTopicAddRefused = errors.New("topic add refused by its checks")
	// ErrTopicAddTooManyValues: more than TopicInlineAddValues distinct
	// values. A programmer error: the staged path takes such a call.
	ErrTopicAddTooManyValues = errors.New("topic add carries more distinct values than one visible commit takes")
	// errTopicAddInvalid: a malformed request (a programmer error).
	errTopicAddInvalid = errors.New("topic add: invalid request")
)

// The add's statements, named so plan tests run the production text.
const (
	// findLiveTopicByKeySQL resolves a folded key to a live Topic of the
	// owner through topic_keys' UNIQUE (owner_id, folded) index
	// (args: owner, folded). Liveness is the shared topicLiveSQL.
	findLiveTopicByKeySQL = `
		SELECT tp.topic_id, tp.position_counter
		FROM topic_keys k JOIN topics tp ON tp.topic_id = k.topic_id AND tp.owner_id = k.owner_id
		WHERE k.owner_id = ? AND k.folded = ? AND ` + topicLiveSQL
	// readTopicKeySizeSQL reads the key bytes and key count of one Topic
	// through topic_keys' UNIQUE (topic_id, place) index (args: topic,
	// owner); at most 2,668 rows.
	readTopicKeySizeSQL = `SELECT COALESCE(SUM(key_bytes), 0), COUNT(*) FROM topic_keys WHERE topic_id = ? AND owner_id = ?`
	// readTopicValueCounterSQL reads the value table's last number, under
	// the write lock.
	readTopicValueCounterSQL = `SELECT COALESCE(MAX(seq), 0) FROM sqlite_sequence WHERE name = 'topic_values'`
	// takeTopicKeyVersionSQL and readTopicKeyVersionSQL take and read the
	// one key-version counter (SR-10.6).
	takeTopicKeyVersionSQL = `UPDATE topic_key_version_counter SET last_value = last_value + 1 WHERE id = 1`
	readTopicKeyVersionSQL = `SELECT last_value FROM topic_key_version_counter WHERE id = 1`
	// insertCreatedTopicSQL writes a created Topic with its counts (args:
	// owner, number, key version, position counter, live values, live
	// bytes).
	insertCreatedTopicSQL = `
		INSERT INTO topics (owner_id, topic_number, state, key_version, position_counter, live_values, live_bytes)
		VALUES (?, ?, 'live', ?, ?, ?, ?)`
	// insertTopicDisplayKeySQL writes a created Topic's key row at place 0
	// (args: topic, owner, written, folded, key bytes).
	insertTopicDisplayKeySQL = `
		INSERT INTO topic_keys (topic_id, owner_id, written, folded, place, key_bytes)
		VALUES (?, ?, ?, ?, 0, ?)`
	// advanceTopicForAddSQL advances an existing Topic by the new values
	// (args: values, values, bytes, topic, owner); the first argument
	// advances the position counter.
	advanceTopicForAddSQL = `
		UPDATE topics SET position_counter = position_counter + ?, live_values = live_values + ?,
		       live_bytes = live_bytes + ?
		WHERE topic_id = ? AND owner_id = ?`
	// updateOwnerForAddSQL advances the owner's counters and usage (args:
	// topic counter, topics, values, bytes, owner).
	updateOwnerForAddSQL = `
		UPDATE topic_owners SET topic_counter = topic_counter + ?, topics_used = topics_used + ?,
		       values_used = values_used + ?, bytes_used = bytes_used + ?
		WHERE owner_id = ?`
	// insertTopicValuesHeadSQL starts the one multi-row value insert; one
	// "(?, ?, ?, ?, ?, ?, ?)" group per new value follows (args per group:
	// value number, owner, topic, position, bytes, length, hash).
	insertTopicValuesHeadSQL = `INSERT INTO topic_values (value_number, owner_id, topic_id, position, bytes, byte_length, hash) VALUES `
)

// insertTopicKeyDocumentSQL is the key-document insert into the owner's key
// index named by names (args: topic, document).
func insertTopicKeyDocumentSQL(names topicIndexNames) string {
	return `INSERT INTO ` + names.Key + ` (rowid, text) VALUES (?, ?)`
}

// insertTopicValueIndexHeadSQL starts the one multi-row value-index insert
// into the owner's value index named by names; one "(?, ?)" group per new
// value follows (args per group: value number, text).
func insertTopicValueIndexHeadSQL(names topicIndexNames) string {
	return `INSERT INTO ` + names.Value + ` (rowid, text) VALUES `
}

// TopicAddKey is an add's key in written and folded form, from
// internal/topickey; the store does no Unicode folding.
type TopicAddKey struct {
	Written string
	Folded  string
}

// TopicAddRequest is one single-transaction add. Values are distinct by
// exact bytes, in first-occurrence order, none empty or holding U+0000, and
// at most TopicInlineAddValues.
type TopicAddRequest struct {
	Owner  string
	Key    TopicAddKey
	Values [][]byte
}

// TopicAddFacts is what core's check needs, read inside the visible commit.
type TopicAddFacts struct {
	// Created reports that no live Topic of the owner has the key, so the
	// add would create one.
	Created bool
	// TopicKeySize is the key size (SR-3.5) the Topic has: its keys' bytes
	// plus one per key after the first; for a Topic the add creates, the new
	// key's bytes.
	TopicKeySize int64
	// NewValues are the indexes, into the request's Values and in order, of
	// the values the add would newly store: those not already live in the
	// Topic.
	NewValues []int
	// Usage is the owner's usage counters as this transaction sees them;
	// the zero value for an owner with no record.
	Usage TopicUsage
}

// TopicAddCheck is core's check, run inside the visible commit on the facts
// above. It returns true to proceed. False refuses the call: the
// transaction rolls back whole and AddTopicValues returns
// ErrTopicAddRefused. The caller keeps the reason in its own state.
type TopicAddCheck func(TopicAddFacts) (proceed bool)

// TopicAddResult is what a committed add reports.
type TopicAddResult struct {
	// Created reports that the call created the Topic.
	Created bool
	// Present[i] reports that Values[i] was already live in the Topic and
	// so was not written.
	Present []bool
	// Tx is the transaction's record (SR-8.5).
	Tx TopicTxStats
}

// AddTopicValues is the single-transaction add (see the file comment). It
// returns ErrTopicMustStage, ErrTopicAddRefused or ErrTopicAddTooManyValues
// as documented, and otherwise a wrapped database error. On every error
// nothing is visible. The record of the transaction, when one ran, is
// returned beside the error in Tx.
func (s *Store) AddTopicValues(ctx context.Context, req TopicAddRequest, check TopicAddCheck) (TopicAddResult, error) {
	if err := validateTopicAddRequest(req); err != nil {
		return TopicAddResult{}, err
	}
	var res TopicAddResult
	stats, err := s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
		var err error
		res, err = addTopicValuesTx(ctx, t, req, check)
		return err
	})
	res.Tx = stats
	if err != nil {
		return TopicAddResult{Tx: stats}, err
	}
	return res, nil
}

// validateTopicAddRequest refuses a request no core caller can build.
func validateTopicAddRequest(req TopicAddRequest) error {
	if len(req.Values) > TopicInlineAddValues {
		return ErrTopicAddTooManyValues
	}
	if req.Owner == "" || req.Key.Written == "" || req.Key.Folded == "" || len(req.Values) == 0 {
		return fmt.Errorf("%w: owner, key and at least one value are required", errTopicAddInvalid)
	}
	seen := make(map[string]struct{}, len(req.Values))
	for _, v := range req.Values {
		if len(v) == 0 || bytes.IndexByte(v, 0) >= 0 {
			return fmt.Errorf("%w: a value is empty or holds U+0000", errTopicAddInvalid)
		}
		if _, dup := seen[string(v)]; dup {
			return fmt.Errorf("%w: values must be distinct", errTopicAddInvalid)
		}
		seen[string(v)] = struct{}{}
	}
	return nil
}

// addTopicValuesTx is the visible commit's body.
func addTopicValuesTx(ctx context.Context, t *topicTx, req TopicAddRequest, check TopicAddCheck) (TopicAddResult, error) {
	owner, _, err := t.getOrCreateTopicOwner(ctx, req.Owner)
	if err != nil {
		return TopicAddResult{}, err
	}
	names := topicIndexTables(owner.OwnerID)

	// Resolve the key to a live Topic, or to none.
	var topicID, positionCounter int64
	created := false
	switch err := t.QueryRowContext(ctx, findLiveTopicByKeySQL, owner.OwnerID, req.Key.Folded).
		Scan(&topicID, &positionCounter); {
	case err == nil:
	case errors.Is(err, sql.ErrNoRows):
		created = true
	default:
		return TopicAddResult{}, fmt.Errorf("find topic by key: %w", err)
	}

	present := make([]bool, len(req.Values))
	var keySize int64
	if created {
		keySize = int64(len(req.Key.Written))
	} else {
		var keyBytes, keys int64
		if err := t.QueryRowContext(ctx, readTopicKeySizeSQL, topicID, owner.OwnerID).Scan(&keyBytes, &keys); err != nil {
			return TopicAddResult{}, fmt.Errorf("read key size: %w", err)
		}
		keySize = keyBytes + max(keys-1, 0)
		matches, err := lookupTopicValuesByBytes(ctx, t, &t.reads, owner.OwnerID, []int64{topicID}, req.Values)
		if errors.Is(err, ErrTopicReadBound) {
			return TopicAddResult{}, ErrTopicMustStage
		}
		if err != nil {
			return TopicAddResult{}, err
		}
		for i, ms := range matches {
			for _, m := range ms {
				live, err := topicValueLive(ctx, t, owner.OwnerID, m, true)
				if err != nil {
					return TopicAddResult{}, err
				}
				if live {
					present[i] = true
					break
				}
			}
		}
	}

	var newIdx []int
	var newBytes int64
	for i, v := range req.Values {
		if !present[i] {
			newIdx = append(newIdx, i)
			newBytes += int64(len(v))
		}
	}
	if check != nil && !check(TopicAddFacts{
		Created: created, TopicKeySize: keySize, NewValues: newIdx, Usage: owner.Usage,
	}) {
		return TopicAddResult{}, ErrTopicAddRefused
	}
	res := TopicAddResult{Created: created, Present: present}
	if len(newIdx) == 0 {
		return res, nil // nothing new: nothing to write
	}
	n := int64(len(newIdx))

	// The Topic and, when created, its key and key document.
	var ownerTopics, ownerBytes int64
	if created {
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, takeTopicKeyVersionSQL); err != nil {
			return TopicAddResult{}, fmt.Errorf("take key version: %w", err)
		}
		var version int64
		if err := t.QueryRowContext(ctx, readTopicKeyVersionSQL).Scan(&version); err != nil {
			return TopicAddResult{}, fmt.Errorf("read key version: %w", err)
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtInsert, insertCreatedTopicSQL,
			owner.OwnerID, owner.TopicCounter+1, version, n, n, newBytes); err != nil {
			return TopicAddResult{}, fmt.Errorf("create topic: %w", err)
		}
		topicID = t.lastInsertID
		positionCounter = 0
		keyBytes := int64(len(req.Key.Written))
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtInsert, insertTopicDisplayKeySQL,
			topicID, owner.OwnerID, req.Key.Written, req.Key.Folded, keyBytes); err != nil {
			return TopicAddResult{}, fmt.Errorf("create key row: %w", err)
		}
		if _, err := t.execKeyIndex(ctx, TopicStmtInsert, insertTopicKeyDocumentSQL(names),
			topicID, req.Key.Written); err != nil {
			return TopicAddResult{}, fmt.Errorf("write key document: %w", err)
		}
		ownerTopics, ownerBytes = 1, keyBytes
	} else if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, advanceTopicForAddSQL,
		n, n, newBytes, topicID, owner.OwnerID); err != nil {
		return TopicAddResult{}, fmt.Errorf("advance topic: %w", err)
	}

	// The new values: one set statement per table. Value numbers come from
	// the table's AUTOINCREMENT sequence, read under the write lock, so the
	// multi-row insert names them and the index rows share them.
	var last int64
	if err := t.QueryRowContext(ctx, readTopicValueCounterSQL).Scan(&last); err != nil {
		return TopicAddResult{}, fmt.Errorf("read value counter: %w", err)
	}
	var vq, iq strings.Builder
	vq.WriteString(insertTopicValuesHeadSQL)
	iq.WriteString(insertTopicValueIndexHeadSQL(names))
	vargs := make([]any, 0, len(newIdx)*7)
	iargs := make([]any, 0, len(newIdx)*2)
	for j, i := range newIdx {
		v := req.Values[i]
		num := last + int64(j) + 1
		if j > 0 {
			vq.WriteString(", ")
			iq.WriteString(", ")
		}
		vq.WriteString("(?, ?, ?, ?, ?, ?, ?)")
		iq.WriteString("(?, ?)")
		vargs = append(vargs, num, owner.OwnerID, topicID, positionCounter+int64(j), v, len(v), TopicValueHash(v))
		iargs = append(iargs, num, string(v))
	}
	if _, err := t.execValues(ctx, TopicStmtInsert, vq.String(), vargs...); err != nil {
		return TopicAddResult{}, fmt.Errorf("insert values: %w", err)
	}
	if _, err := t.execValueIndex(ctx, TopicStmtInsert, iq.String(), iargs...); err != nil {
		return TopicAddResult{}, fmt.Errorf("insert value index rows: %w", err)
	}

	// The owner's counters and usage.
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, updateOwnerForAddSQL,
		ownerTopics, ownerTopics, n, newBytes+ownerBytes, owner.OwnerID); err != nil {
		return TopicAddResult{}, fmt.Errorf("update owner usage: %w", err)
	}
	return res, nil
}
