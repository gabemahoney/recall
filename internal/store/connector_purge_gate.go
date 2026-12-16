package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ErrConversationPurging defers ordinary derived writes until the running
// Cutover Purge has removed their conversation. It is not an embedding
// failure: workers return the job to pending without advancing backoff.
var ErrConversationPurging = errors.New("store: conversation is being purged; derived writes wait for its removal")

// runningPurgeConversationsSQL is the shared membership relation for early
// worker checks and transactional write guards. A pending/refused or
// done purge holds no work. A running purge holds only its unfinished set,
// not the other conversations of its instance.
//
// Restricting source and scope uses conversations' UNIQUE(instance,
// native_id), connector_purges' instance primary key and the unfinished set's
// PRIMARY KEY(instance, conversation_ref). No population scan is needed.
const runningPurgeConversationsSQL = `
	SELECT c.instance AS source, c.native_id AS scope
	FROM conversations c
	JOIN connector_purge_conversations u ON u.instance = c.instance AND u.conversation_ref = c.ref
	JOIN connector_purges p ON p.instance = u.instance
	WHERE p.state = 'running'`

const conversationPurgeRunningSQL = `SELECT EXISTS (
	SELECT 1 FROM (` + runningPurgeConversationsSQL + `) purging
	WHERE purging.source = ? AND purging.scope = ?)`

// ConversationPurgeRunning is an early, read-only worker check. Correctness
// rests on repeating the check inside WriteChunk/WriteEmbedding's IMMEDIATE
// transaction: a purge fixed after this read must still prevent the write.
func (s *Store) ConversationPurgeRunning(ctx context.Context, source, scope string) (bool, error) {
	return conversationPurgeRunningOn(ctx, s.db, source, scope)
}

func conversationPurgeRunningOn(ctx context.Context, q rowQueryer, source, scope string) (bool, error) {
	var running bool
	if err := q.QueryRowContext(ctx, conversationPurgeRunningSQL, source, scope).Scan(&running); err != nil {
		return false, fmt.Errorf("store: read conversation purge gate: %w", err)
	}
	return running, nil
}

// refuseEmbeddingDuringPurge uses the canonical entry's source and scope,
// never the caller's embedding partition. Its primary-key lookup and purge
// membership check share the vector write's transaction. Missing entries are
// handled by entryHoldsText; no vector is written for them either.
func refuseEmbeddingDuringPurge(ctx context.Context, tx *sql.Tx, kind EmbeddingKind, id int64) error {
	var query string
	switch kind {
	case EmbeddingKindItem:
		query = `SELECT EXISTS (SELECT 1 FROM items e JOIN (` + runningPurgeConversationsSQL + `) purging
			ON purging.source = e.source AND purging.scope = e.scope WHERE e.id = ?)`
	case EmbeddingKindChunk:
		query = `SELECT EXISTS (SELECT 1 FROM chunks e JOIN (` + runningPurgeConversationsSQL + `) purging
			ON purging.source = e.source AND purging.scope = e.scope WHERE e.id = ?)`
	default:
		return fmt.Errorf("store: invalid embedding kind for purge gate")
	}
	var running bool
	if err := tx.QueryRowContext(ctx, query, id).Scan(&running); err != nil {
		return fmt.Errorf("store: read embedding purge gate: %w", err)
	}
	if running {
		return ErrConversationPurging
	}
	return nil
}
