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
// The visible commit first checks the owner's write lease in its own
// transaction (checkTopicLeaseRec): while another stage holds an unexpired
// one it rolls back, changed nothing, with ErrTopicLeaseHeld, and
// AddTopicValues waits through RetryTopicWrite (topic_lease.go) and runs the
// commit again; an expired lease is abandoned in the commit's own
// transaction. The rules are docs/architecture/topics.md, "Staged writes and
// the owner lease".
//
// # The staged add
//
// Design: docs/architecture/topics.md, "Staged writes and the owner lease". An
// add of more than
// TopicInlineAddValues distinct values, or one whose visible commit reports
// ErrTopicMustStage, runs as a StagedTopicAdd on the owner's lease (SR-8.3),
// in four steps, none of which refuses a call (SR-7.5) and none of which
// changes a read, count or check before publish (SR-2.5):
//
//  1. BeginStagedTopicAdd takes the lease (TakeTopicLease, a spaced lease
//     batch), waiting through RetryTopicWrite while it is held, and records
//     the stage as staging; the owner record and indexes are created when
//     the owner has none.
//  2. Check reads, owner-scoped and each in a read snapshot within the read
//     bounds: the owner's usage, the key's resolution and the Topic's key
//     size in one snapshot, then the by-bytes lookups of the call's distinct
//     values (the hash lookup and the shared liveness of this file's
//     visible commit) in snapshots of at most TopicValueReadBound index
//     entries. It gives core's TopicAddCheck the same TopicAddFacts, so the
//     verdict, text and position are those of a visible commit. Under the
//     lease nothing else of the owner changes, so the facts hold at publish
//     and no usage is reserved.
//  3. Stage writes the new values in spaced staging batches of at most
//     topicStageBatchValues (two budgeted rows each, so within
//     TopicRowBudget). Every batch confirms the lease and the stage and
//     renews the lease first. The first also takes all the positions from the
//     Topic's position counter, advancing it (an abandoned stage's positions
//     are never reused), writes a created Topic in state staged with its
//     owner-local number and its first key version (SR-10.6) and its key
//     row, and records on the stage the Topic and the deltas publish
//     applies (a Topic created, the value count and bytes, the key bytes).
//     Every value row carries the stage (staged_by), so liveness
//     (topic_live.go) keeps it invisible until the stage is published.
//  4. Publish is one small spaced batch transaction, the visible commit: it
//     confirms the lease and the stage, marks the stage published, makes a
//     created Topic live and writes its key-document row, applies the
//     Topic's counts and the owner's usage from the recorded deltas without
//     reading a value, and clears the lease. A failed confirmation anywhere
//     (an expired, cleared or passed lease, or an abandoned stage) is
//     ErrTopicLeaseLost, which core maps to database unavailable.
//
// A refusal, a failure or a caller that went away ends in Release: the stage
// is abandoned as an expired lease is, a created staged Topic loses its key
// row and is recorded deleted, and the lease is cleared. The stage's value
// rows stay, without effect (never live, never counted). A crash before publish leaves the
// lease to expire; a crash after leaves everything visible.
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
	// insertStagedTopicValuesHeadSQL is the same for a staging batch: each
	// group carries one more argument, the staging stage (staged_by).
	insertStagedTopicValuesHeadSQL = `INSERT INTO topic_values (value_number, owner_id, topic_id, position, bytes, byte_length, hash, staged_by) VALUES `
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
	if err := validateTopicAddRequest(req, TopicInlineAddValues); err != nil {
		return TopicAddResult{}, err
	}
	var res TopicAddResult
	var stats TopicTxStats
	// A visible commit that finds its owner's lease held rolls back, and the
	// retry loop waits it out holding no transaction (RetryTopicWrite).
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			var err error
			res, err = s.addTopicValuesTx(ctx, t, req, check)
			return err
		})
		return err
	})
	res.Tx = stats
	if err != nil {
		return TopicAddResult{Tx: stats}, err
	}
	return res, nil
}

// validateTopicAddRequest refuses a request no core caller can build.
func validateTopicAddRequest(req TopicAddRequest, maxValues int) error {
	if maxValues > 0 && len(req.Values) > maxValues {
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
func (s *Store) addTopicValuesTx(ctx context.Context, t *topicTx, req TopicAddRequest, check TopicAddCheck) (TopicAddResult, error) {
	owner, _, err := t.getOrCreateTopicOwner(ctx, req.Owner)
	if err != nil {
		return TopicAddResult{}, err
	}
	// The owner's lease first (SR-8.3): held by another write, this commit
	// rolls back and its caller waits; expired, it is abandoned here and the
	// commit proceeds.
	state, err := s.checkTopicLeaseRec(ctx, t, owner)
	if err != nil {
		return TopicAddResult{}, err
	}
	if state == TopicLeaseHeld {
		return TopicAddResult{}, ErrTopicLeaseHeld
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
		keySize = topicKeySize(keyBytes, keys)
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

	newIdx, newBytes := newTopicValues(req.Values, present)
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

	// The new values.
	if err := t.insertTopicValueRows(ctx, names, owner.OwnerID, topicID, positionCounter, req.Values, newIdx, 0); err != nil {
		return TopicAddResult{}, err
	}

	// The owner's counters and usage.
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, updateOwnerForAddSQL,
		ownerTopics, ownerTopics, n, newBytes+ownerBytes, owner.OwnerID); err != nil {
		return TopicAddResult{}, fmt.Errorf("update owner usage: %w", err)
	}
	return res, nil
}

// topicKeySize is a Topic's key size (SR-3.5) from its keys' bytes and key
// count: the bytes plus one per key after the first.
func topicKeySize(keyBytes, keys int64) int64 { return keyBytes + max(keys-1, 0) }

// newTopicValues returns the indexes into values of those not present, in
// order, and their total bytes.
func newTopicValues(values [][]byte, present []bool) (idx []int, bytes int64) {
	for i, v := range values {
		if !present[i] {
			idx = append(idx, i)
			bytes += int64(len(v))
		}
	}
	return idx, bytes
}

// insertTopicValueRows writes the values at the indexes idx of values: one
// set statement on the value table and one on the owner's value index. Value
// number j is the table's counter, read under the write lock, plus j + 1;
// positions run from position; stage, when non-zero, is the staging stage
// every row carries (staged_by), else the rows are live at once.
func (t *topicTx) insertTopicValueRows(ctx context.Context, names topicIndexNames, ownerID, topicID, position int64,
	values [][]byte, idx []int, stage int64) error {
	var last int64
	if err := t.QueryRowContext(ctx, readTopicValueCounterSQL).Scan(&last); err != nil {
		return fmt.Errorf("read value counter: %w", err)
	}
	head, group := insertTopicValuesHeadSQL, "(?, ?, ?, ?, ?, ?, ?)"
	cols := 7
	if stage != 0 {
		head, group, cols = insertStagedTopicValuesHeadSQL, "(?, ?, ?, ?, ?, ?, ?, ?)", 8
	}
	var vq, iq strings.Builder
	vq.WriteString(head)
	iq.WriteString(insertTopicValueIndexHeadSQL(names))
	vargs := make([]any, 0, len(idx)*cols)
	iargs := make([]any, 0, len(idx)*2)
	for j, i := range idx {
		v := values[i]
		num := last + int64(j) + 1
		if j > 0 {
			vq.WriteString(", ")
			iq.WriteString(", ")
		}
		vq.WriteString(group)
		iq.WriteString("(?, ?)")
		vargs = append(vargs, num, ownerID, topicID, position+int64(j), v, len(v), TopicValueHash(v))
		if stage != 0 {
			vargs = append(vargs, stage)
		}
		iargs = append(iargs, num, string(v))
	}
	if _, err := t.execValues(ctx, TopicStmtInsert, vq.String(), vargs...); err != nil {
		return fmt.Errorf("insert values: %w", err)
	}
	if _, err := t.execValueIndex(ctx, TopicStmtInsert, iq.String(), iargs...); err != nil {
		return fmt.Errorf("insert value index rows: %w", err)
	}
	return nil
}

// The staged add's statements (SR-8.3), named so plan tests run the
// production text. Every one applies the owner and, where it acts on a
// stage, the stage.
const (
	// insertStagedTopicSQL writes the Topic a staged add creates, in state
	// staged, with its counts at zero (args: owner, number, key version,
	// position counter).
	insertStagedTopicSQL = `
		INSERT INTO topics (owner_id, topic_number, state, key_version, position_counter)
		VALUES (?, ?, 'staged', ?, ?)`
	// advanceTopicPositionsSQL takes an existing Topic's positions for a
	// staged add (args: values, topic, owner). Counts move at publish.
	advanceTopicPositionsSQL = `UPDATE topics SET position_counter = position_counter + ? WHERE topic_id = ? AND owner_id = ?`
	// bumpOwnerTopicCounterSQL takes the created Topic's number (args:
	// owner). The usage counters move at publish.
	bumpOwnerTopicCounterSQL = `UPDATE topic_owners SET topic_counter = topic_counter + 1 WHERE owner_id = ?`
	// recordStageDeltasSQL records the Topic the stage acts on and the
	// deltas its publish applies (args: topic, owner topics, owner values,
	// owner bytes, Topic values, Topic bytes, stage, owner).
	recordStageDeltasSQL = `
		UPDATE topic_stages SET topic_id = ?, owner_delta_topics = ?, owner_delta_values = ?,
		       owner_delta_bytes = ?, topic_delta_values = ?, topic_delta_bytes = ?
		WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`
	// readStageDeltasSQL reads them back at publish (args: stage, owner).
	readStageDeltasSQL = `
		SELECT topic_id, owner_delta_topics, owner_delta_values, owner_delta_bytes,
		       topic_delta_values, topic_delta_bytes
		FROM topic_stages WHERE stage_id = ? AND owner_id = ?`
	// publishStageSQL marks the stage published (args: stage, owner); no row
	// means it was not staging.
	publishStageSQL = `UPDATE topic_stages SET state = 'published' WHERE stage_id = ? AND owner_id = ? AND state = 'staging'`
	// publishCreatedTopicSQL makes a created Topic live and applies its
	// counts (args: values, bytes, topic, owner).
	publishCreatedTopicSQL = `
		UPDATE topics SET state = 'live', live_values = live_values + ?, live_bytes = live_bytes + ?
		WHERE topic_id = ? AND owner_id = ? AND state = 'staged'`
	// publishExistingTopicSQL applies an existing Topic's counts (args:
	// values, bytes, topic, owner).
	publishExistingTopicSQL = `
		UPDATE topics SET live_values = live_values + ?, live_bytes = live_bytes + ?
		WHERE topic_id = ? AND owner_id = ? AND ` + topicLiveCond
	// publishOwnerUsageSQL applies the owner's usage (args: topics, values,
	// bytes, owner).
	publishOwnerUsageSQL = `
		UPDATE topic_owners SET topics_used = topics_used + ?, values_used = values_used + ?,
		       bytes_used = bytes_used + ?
		WHERE owner_id = ?`
)

// topicStageBatchValues is the most new values one staging batch writes: two
// budgeted rows each, within TopicRowBudget.
const topicStageBatchValues = TopicInlineAddValues

// StagedTopicAdd is one staged add (SR-8.3) on the owner's lease: Begin takes
// the lease, Check makes every check in read snapshots, Stage writes the new
// values in batches, Publish makes the whole effect visible in one small
// transaction. Release abandons it. The steps are called in that order by one
// goroutine; a renewal routine may call Store.RenewTopicLease with Lease()
// meanwhile, and the stage is confirmed again by every transaction. See the
// file comment, "The staged add".
type StagedTopicAdd struct {
	s     *Store
	req   TopicAddRequest
	lease TopicLease

	checked  bool
	created  bool
	topicID  int64 // an existing Topic's id, then the created Topic's once staged
	position int64 // the first position the new values take
	present  []bool
	newIdx   []int
	newBytes int64
	staged   int
}

// BeginStagedTopicAdd takes the owner's lease for a staged add of req (any
// number of distinct values; see TopicAddRequest). While another stage holds
// the lease it waits, as RetryTopicWrite does, without a time limit. Every
// error leaves nothing held.
func (s *Store) BeginStagedTopicAdd(ctx context.Context, req TopicAddRequest) (*StagedTopicAdd, error) {
	if err := validateTopicAddRequest(req, 0); err != nil {
		return nil, err
	}
	var lease TopicLease
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		lease, err = s.TakeTopicLease(ctx, req.Owner, TopicStageAdd)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &StagedTopicAdd{s: s, req: req, lease: lease}, nil
}

// Lease is the holder token, for the renewal routine and for abandonment.
func (a *StagedTopicAdd) Lease() TopicLease { return a.lease }

// Release abandons the stage and releases the lease (ReleaseTopicLease): for
// a refusal, a failure or a caller that went away. It is harmless after a
// publish or when the lease was lost.
func (a *StagedTopicAdd) Release(ctx context.Context) error {
	return a.s.ReleaseTopicLease(ctx, a.lease)
}

// Check makes the add's database-dependent reads under the lease, each in a
// read snapshot within the read bounds, and gives core's check the same facts
// the visible commit gives (TopicAddFacts): one snapshot reads the owner's
// usage, resolves the key (findLiveTopicByKeySQL) and reads the Topic's key
// size; the by-bytes lookups of the distinct values (the shared hash lookup
// and liveness) run in snapshots of at most TopicValueReadBound index
// entries, a batch that would pass the bound being halved and read again.
// It returns ErrTopicAddRefused when check refuses. Nothing is written.
//
// Known limit: the batch halves down to one value, and one value's hash
// bucket is read whole. A by-bytes lookup reads every row stored under the
// Topic with that hash, live or not, so one bucket can pass
// TopicValueReadBound in two ways: deliberate 64-bit hash collisions, or
// more than that many not-yet-cleaned rows of the same bytes left by
// abandoned stages. The lookup then fails with ErrTopicReadBound, which core
// answers with database unavailable. Supporting such an add would mean
// reading the bucket in pages across snapshots under the lease.
func (a *StagedTopicAdd) Check(ctx context.Context, check TopicAddCheck) error {
	s := a.s
	snap, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("store.StagedTopicAdd.Check: begin read tx: %w", err)
	}
	defer func() { _ = snap.Rollback() }()
	rec, found, err := lookupTopicOwner(ctx, snap, a.req.Owner)
	if err == nil && !found {
		err = errors.New("owner record missing under its lease")
	}
	if err != nil {
		return fmt.Errorf("store.StagedTopicAdd.Check: %w", err)
	}
	var created bool
	var topicID, position int64
	switch err := snap.QueryRowContext(ctx, findLiveTopicByKeySQL, rec.OwnerID, a.req.Key.Folded).
		Scan(&topicID, &position); {
	case err == nil:
	case errors.Is(err, sql.ErrNoRows):
		created = true
	default:
		return fmt.Errorf("store.StagedTopicAdd.Check: find topic by key: %w", err)
	}
	keySize := int64(len(a.req.Key.Written))
	if !created {
		var keyBytes, keys int64
		if err := snap.QueryRowContext(ctx, readTopicKeySizeSQL, topicID, rec.OwnerID).Scan(&keyBytes, &keys); err != nil {
			return fmt.Errorf("store.StagedTopicAdd.Check: read key size: %w", err)
		}
		keySize = topicKeySize(keyBytes, keys)
	}
	if err := snap.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return fmt.Errorf("store.StagedTopicAdd.Check: end read tx: %w", err)
	}

	present := make([]bool, len(a.req.Values))
	if !created {
		if err := a.lookupPresent(ctx, rec.OwnerID, topicID, present); err != nil {
			return fmt.Errorf("store.StagedTopicAdd.Check: %w", err)
		}
	}
	newIdx, newBytes := newTopicValues(a.req.Values, present)
	if check != nil && !check(TopicAddFacts{
		Created: created, TopicKeySize: keySize, NewValues: newIdx, Usage: rec.Usage,
	}) {
		return ErrTopicAddRefused
	}
	a.checked, a.created, a.topicID, a.position = true, created, topicID, position
	a.present, a.newIdx, a.newBytes = present, newIdx, newBytes
	return nil
}

// lookupPresent sets present[i] for every value already live in the Topic,
// by-bytes lookups in read snapshots (see Check).
func (a *StagedTopicAdd) lookupPresent(ctx context.Context, ownerID, topicID int64, present []bool) error {
	return a.s.forEachLiveByBytes(ctx, ownerID, topicID, a.req.Values, func(i int, _ topicValueMatch) {
		present[i] = true
	})
}

// forEachLiveByBytes is the staged writes' by-bytes lookup: every value of
// values is matched by exact bytes among the live values of the Topic (the
// shared hash lookup and liveness), in read snapshots of at most
// TopicValueReadBound index entries, a batch that would pass the bound being
// halved and read again, down to one value (see StagedTopicAdd.Check, "Known
// limit"). found is called once per live match with the index into values.
func (s *Store) forEachLiveByBytes(ctx context.Context, ownerID, topicID int64, values [][]byte,
	found func(i int, m topicValueMatch)) error {
	size := TopicValueReadBound
	for lo := 0; lo < len(values); {
		end := min(lo+size, len(values))
		err := s.liveByBytesSnapshot(ctx, ownerID, topicID, values[lo:end], func(i int, m topicValueMatch) {
			found(lo+i, m)
		})
		switch {
		case errors.Is(err, ErrTopicReadBound) && size > 1:
			size = max(size/2, 1)
		case err != nil:
			return err
		default:
			lo = end
		}
	}
	return nil
}

// liveByBytesSnapshot is one read snapshot's by-bytes lookups of values.
func (s *Store) liveByBytesSnapshot(ctx context.Context, ownerID, topicID int64, values [][]byte,
	found func(i int, m topicValueMatch)) error {
	snap, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = snap.Rollback() }()
	var rc topicReadCounter
	matches, err := lookupTopicValuesByBytes(ctx, snap, &rc, ownerID, []int64{topicID}, values)
	if err != nil {
		return err
	}
	for i, ms := range matches {
		for _, m := range ms {
			live, err := topicValueLive(ctx, snap, ownerID, m, true)
			if err != nil {
				return err
			}
			if live {
				found(i, m)
			}
		}
	}
	return nil
}

// Stage writes the new values in batches, each one spaced, recorded
// transaction (TopicTxStaging) within the row budget that first confirms the
// lease and the stage and renews the lease. The first batch also takes every
// position from the Topic's position counter, advancing it (so an abandoned
// stage's positions are never reused), writes a created Topic in state staged
// with its first key version and key row, and records the deltas publish
// applies. Every value row carries the stage. A failed confirmation returns
// ErrTopicLeaseLost.
func (a *StagedTopicAdd) Stage(ctx context.Context) error {
	if !a.checked {
		return errors.New("store.StagedTopicAdd.Stage: not checked")
	}
	for a.staged < len(a.newIdx) {
		end := min(a.staged+topicStageBatchValues, len(a.newIdx))
		first := a.staged == 0
		_, err := a.s.runTopicTx(ctx, TopicTxStaging, func(t *topicTx) error {
			if err := a.s.confirmAndRenewTopicLease(ctx, t, a.lease); err != nil {
				return err
			}
			if first {
				if err := a.openStage(ctx, t); err != nil {
					return err
				}
			}
			return t.insertTopicValueRows(ctx, topicIndexTables(a.lease.ownerID), a.lease.ownerID, a.topicID,
				a.position+int64(a.staged), a.req.Values, a.newIdx[a.staged:end], a.lease.stageID)
		})
		if err != nil {
			if errors.Is(err, ErrTopicLeaseLost) {
				return err
			}
			return fmt.Errorf("store.StagedTopicAdd.Stage: %w", err)
		}
		a.staged = end
	}
	return nil
}

// openStage is the first staging batch's bookkeeping, in t.
func (a *StagedTopicAdd) openStage(ctx context.Context, t *topicTx) error {
	ownerID, n := a.lease.ownerID, int64(len(a.newIdx))
	var ownerTopics, ownerBytes int64
	if a.created {
		rec, found, err := lookupTopicOwner(ctx, t, a.req.Owner)
		if err == nil && !found {
			err = errors.New("owner record missing under its lease")
		}
		if err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, takeTopicKeyVersionSQL); err != nil {
			return fmt.Errorf("take key version: %w", err)
		}
		var version int64
		if err := t.QueryRowContext(ctx, readTopicKeyVersionSQL).Scan(&version); err != nil {
			return fmt.Errorf("read key version: %w", err)
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtInsert, insertStagedTopicSQL,
			ownerID, rec.TopicCounter+1, version, n); err != nil {
			return fmt.Errorf("create staged topic: %w", err)
		}
		a.topicID, a.position = t.lastInsertID, 0
		keyBytes := int64(len(a.req.Key.Written))
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtInsert, insertTopicDisplayKeySQL,
			a.topicID, ownerID, a.req.Key.Written, a.req.Key.Folded, keyBytes); err != nil {
			return fmt.Errorf("create key row: %w", err)
		}
		if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, bumpOwnerTopicCounterSQL, ownerID); err != nil {
			return fmt.Errorf("take topic number: %w", err)
		}
		ownerTopics, ownerBytes = 1, keyBytes
	} else if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, advanceTopicPositionsSQL,
		n, a.topicID, ownerID); err != nil {
		return fmt.Errorf("take positions: %w", err)
	}
	if _, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate, recordStageDeltasSQL,
		a.topicID, ownerTopics, n, a.newBytes+ownerBytes, n, a.newBytes, a.lease.stageID, ownerID); err != nil {
		return fmt.Errorf("record stage deltas: %w", err)
	}
	return nil
}

// Publish is the visible commit: one small spaced batch transaction
// (TopicTxPublish) that confirms the lease and the stage, marks the stage
// published, makes a created Topic live and writes its key-document row,
// applies the Topic's live count and bytes and the owner's usage from the
// stage's recorded deltas (it reads no value rows) and clears the lease. It
// returns ErrTopicLeaseLost when the confirmation fails, with nothing
// visible. An add with no new value publishes with no deltas.
func (a *StagedTopicAdd) Publish(ctx context.Context) (TopicAddResult, error) {
	if !a.checked || a.staged != len(a.newIdx) {
		return TopicAddResult{}, errors.New("store.StagedTopicAdd.Publish: not staged")
	}
	ownerID := a.lease.ownerID
	stats, err := a.s.runTopicTx(ctx, TopicTxPublish, func(t *topicTx) error {
		if err := a.s.confirmTopicLease(ctx, t, a.lease); err != nil {
			return err
		}
		if n, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate, publishStageSQL, a.lease.stageID, ownerID); err != nil {
			return fmt.Errorf("publish stage: %w", err)
		} else if n != 1 {
			return ErrTopicLeaseLost
		}
		if len(a.newIdx) > 0 {
			if err := a.applyDeltas(ctx, t); err != nil {
				return err
			}
		}
		return clearTopicLease(ctx, t, a.lease)
	})
	if err != nil {
		if errors.Is(err, ErrTopicLeaseLost) {
			return TopicAddResult{Tx: stats}, err
		}
		return TopicAddResult{Tx: stats}, fmt.Errorf("store.StagedTopicAdd.Publish: %w", err)
	}
	return TopicAddResult{Created: a.created, Present: a.present, Tx: stats}, nil
}

// applyDeltas is publish's effect, from the stage's recorded deltas, in t.
func (a *StagedTopicAdd) applyDeltas(ctx context.Context, t *topicTx) error {
	ownerID := a.lease.ownerID
	var topicID sql.NullInt64
	var ownerTopics, ownerValues, ownerBytes, topicValues, topicBytes int64
	if err := t.QueryRowContext(ctx, readStageDeltasSQL, a.lease.stageID, ownerID).
		Scan(&topicID, &ownerTopics, &ownerValues, &ownerBytes, &topicValues, &topicBytes); err != nil {
		return fmt.Errorf("read stage deltas: %w", err)
	}
	if !topicID.Valid {
		return errors.New("stage records no topic")
	}
	topicSQL := publishExistingTopicSQL
	if ownerTopics > 0 {
		topicSQL = publishCreatedTopicSQL
	}
	if n, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, topicSQL,
		topicValues, topicBytes, topicID.Int64, ownerID); err != nil {
		return fmt.Errorf("apply topic counts: %w", err)
	} else if n != 1 {
		return errors.New("apply topic counts: topic is not in the expected state")
	}
	if ownerTopics > 0 {
		if _, err := t.execKeyIndex(ctx, TopicStmtInsert, insertTopicKeyDocumentSQL(topicIndexTables(ownerID)),
			topicID.Int64, a.req.Key.Written); err != nil {
			return fmt.Errorf("write key document: %w", err)
		}
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, publishOwnerUsageSQL,
		ownerTopics, ownerValues, ownerBytes, ownerID); err != nil {
		return fmt.Errorf("apply owner usage: %w", err)
	}
	return nil
}
