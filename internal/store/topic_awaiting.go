package store

// Awaiting-purge verification reads are deliberately independent of the
// upkeep deltas. They never run on a request path. See
// docs/architecture/topics.md for the once-live safety invariant.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// A staged add was once live only after publication. Removed and collapsed
// marks do not change this fact, nor does deletion of its stored Topic.
const topicValueOnceLiveSQL = `(v.staged_by IS NULL OR EXISTS (
 SELECT 1 FROM topic_stages born WHERE born.stage_id = v.staged_by
 AND born.owner_id = v.owner_id AND born.state = 'published'))`

func (t *topicTx) changeTopicAwaitingPurge(ctx context.Context, ownerID, delta int64) error {
	if delta == 0 {
		return nil
	}
	n, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate,
		`UPDATE topic_owners SET awaiting_purge = awaiting_purge + ? WHERE owner_id = ?`, delta, ownerID)
	if err != nil {
		return fmt.Errorf("update awaiting-purge count: %w", err)
	}
	if n != 1 {
		return errors.New("update awaiting-purge count: owner missing")
	}
	return nil
}

// TopicAwaitingPurgeVerification holds the stored count and an independent
// recomputation in the same read snapshot. This is a verification helper,
// never a request-path read, and never reads vectors.
type TopicAwaitingPurgeVerification struct{ Count, Recomputed int64 }

const topicRecomputeAwaitingPurgeSQL = `SELECT count(*) FROM topic_values v
 JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
 WHERE v.owner_id = ? AND ` + topicValueOnceLiveSQL + ` AND NOT coalesce(` + topicValueLiveSQL + `,0)`

func readTopicAwaitingPurge(ctx context.Context, db *sql.DB, owner string) (TopicAwaitingPurgeVerification, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicAwaitingPurgeVerification{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rec, found, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil || !found {
		return TopicAwaitingPurgeVerification{}, err
	}
	var out TopicAwaitingPurgeVerification
	if err := tx.QueryRowContext(ctx, `SELECT awaiting_purge FROM topic_owners WHERE owner_id = ?`, rec.OwnerID).Scan(&out.Count); err != nil {
		return out, err
	}
	err = tx.QueryRowContext(ctx, topicRecomputeAwaitingPurgeSQL, rec.OwnerID).Scan(&out.Recomputed)
	return out, err
}

// ReadTopicAwaitingPurge verifies one owner's count without creating or
// changing any data. It is intended only for tests and maintenance audits.
func (s *Store) ReadTopicAwaitingPurge(ctx context.Context, owner string) (TopicAwaitingPurgeVerification, error) {
	out, err := readTopicAwaitingPurge(ctx, s.db, owner)
	if err != nil {
		return out, fmt.Errorf("store.ReadTopicAwaitingPurge: %w", err)
	}
	return out, nil
}

// ReadTopicAwaitingPurgeStateDir opens an existing database read-only for
// verification, without creating or migrating it. A missing store is zero.
func ReadTopicAwaitingPurgeStateDir(ctx context.Context, stateDir, owner string) (TopicAwaitingPurgeVerification, error) {
	var out TopicAwaitingPurgeVerification
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) {
		out, err = readTopicAwaitingPurge(ctx, db, owner)
		return err
	})
	if err != nil {
		return out, fmt.Errorf("store.ReadTopicAwaitingPurgeStateDir: %w", err)
	}
	return out, nil
}
