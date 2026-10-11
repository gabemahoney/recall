package store

// Topic reads: one owner's usage (SR-2.3, SR-5.9, SR-7.2 tier 2;
// migration 015). Design: docs/architecture/topics.md §5.
//
// # Concern
//
// This file holds the Topic store's reads. Today that is one owner's
// usage: the Topic, value and byte usage counters its owner record
// (topic_owners) holds. The counters change only in visible commits
// (015's header), so usage is read from the record alone, never
// recomputed from Topics or values. Later read Epics (get, list,
// owners) append their reads here; the write paths live in their own
// files.
//
// # Owner scoping
//
// Every statement here takes the owner and applies it in the statement
// itself (SR-2.3). The owner record is found by identity through
// topic_owners' UNIQUE (owner) index (sqlite_autoindex_topic_owners_1,
// the "owner record by identity" access path of schema_plan_test.go),
// so no statement reads another owner's row or scans the owner table.
// lookupTopicOwner is the one owner-record lookup by identity: every
// Topic path that resolves an owner record by identity uses it.
//
// An owner with no owner record reads as an owner with no Topics (all
// zero), and a read never creates the record. No error text holds the
// owner value: the owner is only ever bound as a statement argument.
//
// # Snapshots
//
// Every read is taken in one read-only transaction, so one read snapshot
// (the read_snapshot.go idiom): the figures a result reports are from
// one database state, and a later read appended here joins the same
// transaction.
//
// # The read-only form and its version rule
//
// ReadTopicUsage serves the CLI, which reads without opening the
// database for writing, creating it or migrating it (SR-1.1). It opens
// the existing database read-only through withReadOnlyDB (readonly.go).
// A missing database, or one whose user_version is below
// topicSchemaVersion (15, where 015 creates the owner table), reads as
// an owner with no Topics: all zero, no error, nothing created and the
// file's bytes and user_version left as they were. An existing database
// that cannot be opened or read is an error, which the caller reports
// as tier 2 (SR-7.2).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// topicSchemaVersion is the user_version at which the Topic tables
// exist (015). A database below it has no owner records, so every owner
// reads as one with no Topics.
const topicSchemaVersion = 15

// TopicUsage is one owner's usage counters (SR-5.9's usage figures; the
// limits are configuration, not store data). An owner with no owner
// record has the zero value.
type TopicUsage struct {
	// TopicsUsed is the owner's live Topics.
	TopicsUsed int64
	// ValuesUsed is the owner's live values.
	ValuesUsed int64
	// BytesUsed is the owner's storage bytes: its live values' bytes plus
	// every key of every live Topic (SR-3.5).
	BytesUsed int64
}

// topicOwnerRecord is one owner record (topic_owners) as the owner-record
// lookup reads it. OwnerID is internal and never leaves the store.
type topicOwnerRecord struct {
	OwnerID        int64
	Usage          TopicUsage
	TopicCounter   int64
	LeaseStageID   sql.NullInt64
	LeaseExpiresMs sql.NullInt64
	AwaitingPurge  int64
}

// lookupTopicOwnerSQL is the "owner record by identity" access path
// (schema_plan_test.go): one row through topic_owners' UNIQUE (owner)
// index.
const lookupTopicOwnerSQL = `
	SELECT owner_id, topics_used, values_used, bytes_used, topic_counter,
	       lease_stage_id, lease_expires_ms, awaiting_purge
	FROM topic_owners WHERE owner = ?`

// lookupTopicOwner reads owner's record over q, the one owner-record
// lookup by identity. found is false, with no error, when owner has no
// record. Errors are unprefixed for the caller to wrap and never hold
// the owner value.
func lookupTopicOwner(ctx context.Context, q rowQueryer, owner string) (rec topicOwnerRecord, found bool, err error) {
	err = q.QueryRowContext(ctx, lookupTopicOwnerSQL, owner).Scan(
		&rec.OwnerID, &rec.Usage.TopicsUsed, &rec.Usage.ValuesUsed, &rec.Usage.BytesUsed,
		&rec.TopicCounter, &rec.LeaseStageID, &rec.LeaseExpiresMs, &rec.AwaitingPurge)
	if errors.Is(err, sql.ErrNoRows) {
		return topicOwnerRecord{}, false, nil
	}
	if err != nil {
		return topicOwnerRecord{}, false, fmt.Errorf("owner record: %w", err)
	}
	return rec, true, nil
}

// readTopicUsage reads owner's usage on db in one read-only transaction
// (one read snapshot). Errors are unprefixed for the caller to wrap.
func readTopicUsage(ctx context.Context, db *sql.DB, owner string) (TopicUsage, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return TopicUsage{}, fmt.Errorf("begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()

	rec, _, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil {
		return TopicUsage{}, err
	}
	return rec.Usage, nil
}

// TopicUsage returns owner's usage counters over the open store, read in
// one snapshot. An owner with no owner record reads as all zero; nothing
// is written.
func (s *Store) TopicUsage(ctx context.Context, owner string) (TopicUsage, error) {
	u, err := readTopicUsage(ctx, s.db, owner)
	if err != nil {
		return TopicUsage{}, fmt.Errorf("store.TopicUsage: %w", err)
	}
	return u, nil
}

// ReadTopicUsage is TopicUsage over the database of stateDir, opened
// read-only (withReadOnlyDB): no migration runs and nothing is created.
// A missing database, or one whose schema predates the Topic tables
// (user_version below 15), reads as all zero with no error. Any other
// failure to open or read the database is an error.
func ReadTopicUsage(ctx context.Context, stateDir, owner string) (TopicUsage, error) {
	var u TopicUsage
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		var err error
		u, err = readTopicUsage(ctx, db, owner)
		return err
	})
	if err != nil {
		return TopicUsage{}, fmt.Errorf("store.ReadTopicUsage: %w", err)
	}
	return u, nil
}
