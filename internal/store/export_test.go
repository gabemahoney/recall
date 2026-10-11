package store

// Test shims: the unexported Topic store primitives (topic_txrecord.go,
// topic_owner.go, topic_lookup.go) that package store_test cannot reach.
// Only topics_test.go uses them. Nothing here holds logic: each name
// forwards to the production function it is named for.

import (
	"context"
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
