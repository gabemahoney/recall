package store

// Test shims: the unexported Topic store primitives (topic_txrecord.go,
// topic_owner.go, topic_lookup.go) that package store_test cannot reach.
// The external Topic tests use them. Nothing here holds logic: each name
// forwards to the production function it is named for.

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// SetSleep installs the wait the batch-spacing runner makes beside the
// store's Clock (SetClock); nil restores a real timer.
func (s *Store) SetSleep(f func(context.Context, time.Duration) error) { s.sleeper = f }

// TopicOwnerRecord and TopicValueMatch are the owner record and the
// by-bytes match the primitives return.
type (
	TopicOwnerRecord = topicOwnerRecord
	TopicValueMatch  = topicValueMatch
)

// TopicIndexNames returns the names of one owner's two FTS5 indexes.
func TopicIndexNames(ownerID int64) (value, key string) {
	n := topicIndexTables(ownerID)
	return n.Value, n.Key
}

// TopicVectorKey and ParseTopicVectorKey are the derived-key builder and
// its inverse.
func TopicVectorKey(valueNumber int64, modelID string) string {
	return topicVectorKey(valueNumber, modelID)
}

// ParseTopicVectorKey reverses TopicVectorKey.
func ParseTopicVectorKey(key string) (int64, string, error) { return parseTopicVectorKey(key) }

// LookupTopicOwner is the owner-record lookup by identity, over the open
// store's database.
func (s *Store) LookupTopicOwner(ctx context.Context, owner string) (TopicOwnerRecord, bool, error) {
	return lookupTopicOwner(ctx, s.db, owner)
}

// TopicTx is a Topic write transaction as a test drives it.
type TopicTx struct{ t *topicTx }

// RunTopicTx runs fn in one Topic transaction of the given kind.
func (s *Store) RunTopicTx(ctx context.Context, kind TopicTxKind, fn func(*TopicTx) error) (TopicTxStats, error) {
	return s.runTopicTx(ctx, kind, func(t *topicTx) error { return fn(&TopicTx{t}) })
}

// GetOrCreateOwner is getOrCreateTopicOwner.
func (x *TopicTx) GetOrCreateOwner(ctx context.Context, owner string) (TopicOwnerRecord, bool, error) {
	return x.t.getOrCreateTopicOwner(ctx, owner)
}

// LookupByBytes is lookupTopicValuesByBytes charged to the transaction's
// read counter.
func (x *TopicTx) LookupByBytes(ctx context.Context, ownerID int64, topicIDs []int64, values [][]byte) ([][]TopicValueMatch, error) {
	return lookupTopicValuesByBytes(ctx, x.t, &x.t.reads, ownerID, topicIDs, values)
}

// DeleteVectors is deleteTopicVectors.
func (x *TopicTx) DeleteVectors(ctx context.Context, keys []string) (int64, error) {
	return x.t.deleteTopicVectors(ctx, keys)
}

// DeletePassVectorsAfterHold runs the production vector-prefix deletion with
// an already elapsed monotonic hold, then restores the real acquisition time
// for transaction recording. Only the guard test uses this deterministic seam.
func (x *TopicTx) DeletePassVectorsAfterHold(ctx context.Context, keys []string, elapsed time.Duration) (int, int64, error) {
	stmt, err := x.t.tx.PrepareContext(ctx, deleteTopicVectorSQL)
	if err != nil {
		return 0, 0, err
	}
	defer stmt.Close()
	lockedAt := x.t.lockedAt
	x.t.lockedAt = time.Now().Add(-elapsed)
	defer func() { x.t.lockedAt = lockedAt }()
	return deleteTopicPassVectors(ctx, x.t, stmt, keys)
}

// InsertKeyDocument writes one key document (rowid and text) into the
// owner's key index through execKeyIndex, so the statement is recorded as a
// key-index insert.
func (x *TopicTx) InsertKeyDocument(ctx context.Context, ownerID, rowid int64, text string) error {
	_, err := x.t.execKeyIndex(ctx, TopicStmtInsert,
		`INSERT INTO `+topicIndexTables(ownerID).Key+` (rowid, text) VALUES (?, ?)`, rowid, text)
	return err
}

// InsertVector is insertTopicVector.
func (x *TopicTx) InsertVector(ctx context.Context, owner, modelID string, valueNumber int64, vec []float32) error {
	return x.t.insertTopicVector(ctx, owner, modelID, valueNumber, vec)
}

// The owner-lease shims (topic_lease.go): the transaction-scoped lease
// primitives, and the staged-add helper. Only topic_lease_test.go uses them.

// TopicLeaseOwnerID is the internal owner number a lease token names.
func TopicLeaseOwnerID(l TopicLease) int64 { return l.ownerID }

// ConfirmTopicLease is confirmTopicLease in x's transaction.
func (s *Store) ConfirmTopicLease(ctx context.Context, x *TopicTx, lease TopicLease) error {
	return s.confirmTopicLease(ctx, x.t, lease)
}

// ConfirmAndRenewTopicLease is confirmAndRenewTopicLease in x's transaction.
func (s *Store) ConfirmAndRenewTopicLease(ctx context.Context, x *TopicTx, lease TopicLease) error {
	return s.confirmAndRenewTopicLease(ctx, x.t, lease)
}

// CheckTopicLease is checkTopicLease in x's transaction.
func (s *Store) CheckTopicLease(ctx context.Context, x *TopicTx, ownerID int64) (TopicLeaseState, error) {
	return s.checkTopicLease(ctx, x.t, ownerID)
}

// ClearTopicLease is clearTopicLease in x's transaction.
func ClearTopicLease(ctx context.Context, x *TopicTx, lease TopicLease) error {
	return clearTopicLease(ctx, x.t, lease)
}

// AbandonTopicLease is abandonTopicLease in x's transaction.
func AbandonTopicLease(ctx context.Context, x *TopicTx, ownerID, stageID int64) error {
	return abandonTopicLease(ctx, x.t, ownerID, stageID)
}

// StageTopicForAdd stands in for the staged add flow: in one
// unspaced transaction it creates a staged Topic with key's key row and
// records it on lease's stage (topic_stages.topic_id), as an add stage that
// has staged its Topic would stand. It returns the Topic's internal number.
// Test-only: no production API, and no new seeding form.
func (s *Store) StageTopicForAdd(ctx context.Context, lease TopicLease, key TopicSeedKey) (int64, error) {
	var topicID int64
	_, err := s.runTopicTx(ctx, TopicTxSeeding, func(t *topicTx) error {
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate,
			`UPDATE topic_key_version_counter SET last_value = last_value + 1 WHERE id = 1`); err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate,
			`UPDATE topic_owners SET topic_counter = topic_counter + 1 WHERE owner_id = ?`, lease.ownerID); err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtInsert, `
			INSERT INTO topics (owner_id, topic_number, state, key_version)
			SELECT o.owner_id, o.topic_counter, 'staged', (SELECT last_value FROM topic_key_version_counter WHERE id = 1)
			FROM topic_owners o WHERE o.owner_id = ?`, lease.ownerID); err != nil {
			return err
		}
		topicID = t.lastInsertID
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtInsert, `
			INSERT INTO topic_keys (topic_id, owner_id, written, folded, place, key_bytes)
			VALUES (?, ?, ?, ?, 0, ?)`,
			topicID, lease.ownerID, key.Written, key.Folded, len(key.Written)); err != nil {
			return err
		}
		_, err := t.execBookkeeping(ctx, TopicBookStage, TopicStmtUpdate,
			`UPDATE topic_stages SET topic_id = ? WHERE stage_id = ? AND owner_id = ?`,
			topicID, lease.stageID, lease.ownerID)
		return err
	})
	return topicID, err
}

// FindLiveTopicByKeySQL is the add's key resolution: a folded key to a live
// Topic of the owner (args: owner, folded). A test runs it to show a key is
// addressed, or not.
const FindLiveTopicByKeySQL = findLiveTopicByKeySQL

// TopicValueLive looks value up by bytes in the stored Topic topicID of
// ownerID (the hash lookup the add uses) and reports how many rows matched
// and whether any is live by the shared row-form rule (topicValueLive), the
// Topic itself taken as live as an add's lookup takes it. It is the check
// behind "found by a by-bytes lookup as present".
func (s *Store) TopicValueLive(ctx context.Context, ownerID, topicID int64, value []byte) (matches int, live bool, err error) {
	var rc topicReadCounter
	found, err := lookupTopicValuesByBytes(ctx, s.db, &rc, ownerID, []int64{topicID}, [][]byte{value})
	if err != nil {
		return 0, false, err
	}
	for _, m := range found[0] {
		matches++
		ok, err := topicValueLive(ctx, s.db, ownerID, m, true)
		if err != nil {
			return 0, false, err
		}
		live = live || ok
	}
	return matches, live, nil
}

// TopicValueLiveSQL is the shared liveness predicate (topicValueLiveSQL, the
// set form) over a topic_values row aliased v and its Topic row aliased tp,
// for a test that recomputes counts from the rows the rule keeps live.
const TopicValueLiveSQL = topicValueLiveSQL

// TopicPurgeCandidatesSQL and FindTopicPurgeSQL expose the production cleanup
// reads for linked-runtime candidate counts and statement-status measurements.
const (
	TopicPurgeCandidatesSQL = selectTopicPurgeValuesSQL
	FindTopicPurgeSQL       = findTopicPurgeSQL
	FindTopicMovesSQL       = findTopicMovesSQL
	TopicCleanupMoveSQL     = readTopicCleanupMoveSQL
	FindTopicMergeMarksSQL  = findTopicMergeMarksSQL
	TopicMergeMarksSQL      = selectTopicMergeMarksSQL
	TopicRemoveMarksSQL     = selectTopicRemoveMarksSQL
	TopicStageRefsSQL       = selectTopicStageRefsSQL
)

// TopicLargestSnapshot is one read snapshot of the largest-live-value walk
// the staged alias add runs (topic_lookup.go): the entries it examined, and,
// once the walk is decided, the largest live value's byte length.
type TopicLargestSnapshot struct {
	Read    int64
	Decided bool
	Length  int64
}

// WalkLargestLive runs the largest-live-value walk of a Topic of ownerID one
// read snapshot at a time, each from a fresh read counter and resuming after
// the entry the previous one examined last, to its end, and returns what each
// snapshot read. It is the staged alias add's loop (largestLiveValue) with the
// reads shown; the production loop's answer is what Check reports.
func (s *Store) WalkLargestLive(ctx context.Context, ownerID, topicID int64) ([]TopicLargestSnapshot, error) {
	var out []TopicLargestSnapshot
	cursor := topicLargestStart
	for {
		var step topicLargestStep
		var read int64
		if err := s.inReadSnapshot(ctx, func(q rowQueryer) error {
			var rc topicReadCounter
			var err error
			step, err = largestLiveTopicValueAfter(ctx, q, &rc, ownerID, topicID, cursor)
			read = rc.n
			return err
		}); err != nil {
			return out, err
		}
		decided := step.live || step.exhausted
		out = append(out, TopicLargestSnapshot{Read: read, Decided: decided, Length: step.length})
		if decided {
			return out, nil
		}
		cursor = step.last
	}
}

// FindTopicPurgeWork isolates purge's candidate-bound regressions from the
// dispatcher's priority order, using the production discovery statement.
func (s *Store) FindTopicPurgeWork(ctx context.Context) (work TopicCleanupWork, found bool, err error) {
	work.Kind = TopicCleanupPurge
	err = s.db.QueryRowContext(ctx, findTopicPurgeSQL).Scan(&work.ownerID, &work.purgeSeed)
	if errors.Is(err, sql.ErrNoRows) {
		return work, false, nil
	}
	return work, err == nil, err
}

// ThreadGroupingKey is the service_metadata key of the thread-grouping
// generation of source's conversation scope, which the Cutover Purge
// deletes with the conversation: the purge tests look it up by its
// production encoding rather than a copy of it.
func ThreadGroupingKey(source, scope string) string { return threadGroupingKey(source, scope) }

// EmbeddingRowKey is an embeddings row's derived key, from which the purge
// tests name the vectors a purge must delete and the other models' vectors
// it must leave.
func EmbeddingRowKey(kind EmbeddingKind, id int64, modelID string) string {
	return embeddingRowKey(kind, id, modelID)
}

// ConnectorPurgeRunning is the state a running Cutover Purge record holds,
// the only state RunConnectorPurgeBatch works in.
const ConnectorPurgeRunning = connectorPurgeRunning
