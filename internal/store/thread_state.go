package store

// Per-root thread state of connector conversations on the 012 table
// (SR-2.2): for each thread root inside a connector's thread-reply
// horizon, the latest reply recall has fetched (the root's mark).
//
// A mark only moves forward: every write upserts a root's row only
// when the new reply time is after the stored one. The connector never
// writes marks directly; core records them with a page's cursor, in one
// transaction, after every message of the page is stored
// (RecordIngestPage), so a mark never passes a reply that is not
// stored. Pruning deletes thread state only, never an item.

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// ThreadMark is one thread root's stored mark.
type ThreadMark struct {
	// ConversationRef is the root's conversation `<instance>:<native-id>`.
	ConversationRef string
	// RootID is the root's native message ID.
	RootID string
	// RootAt is the root's time; stored at whole seconds.
	RootAt time.Time
	// LatestReplyID is the native message ID of the latest reply
	// fetched (possibly a skipped one).
	LatestReplyID string
	// LatestReplyAt is that reply's time, the mark's order; stored at
	// nanosecond precision.
	LatestReplyAt time.Time
}

func (m ThreadMark) validate() error {
	if m.ConversationRef == "" || m.RootID == "" || m.LatestReplyID == "" {
		return fmt.Errorf("conversation, root ID and latest reply ID are required")
	}
	if m.RootAt.IsZero() || m.LatestReplyAt.IsZero() {
		return fmt.Errorf("root and latest reply times are required")
	}
	return nil
}

// ThreadMarks returns the stored marks of ref's roots whose root time,
// at whole seconds, is within [from, to] (from.Unix() to to.Unix(),
// inclusive), ordered by root time then root ID.
func (s *Store) ThreadMarks(ctx context.Context, ref string, from, to time.Time) ([]ThreadMark, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT conversation_ref, root_id, root_at, latest_reply_id, latest_reply_ns
		FROM connector_thread_state
		WHERE conversation_ref = ? AND root_at BETWEEN ? AND ?
		ORDER BY root_at ASC, root_id ASC`,
		ref, from.Unix(), to.Unix(),
	)
	if err != nil {
		return nil, fmt.Errorf("store.ThreadMarks: %w", err)
	}
	defer rows.Close()
	out := make([]ThreadMark, 0)
	for rows.Next() {
		var (
			m       ThreadMark
			rootAt  int64
			replyNS int64
		)
		if err := rows.Scan(&m.ConversationRef, &m.RootID, &rootAt, &m.LatestReplyID, &replyNS); err != nil {
			return nil, fmt.Errorf("store.ThreadMarks: scan: %w", err)
		}
		m.RootAt = time.Unix(rootAt, 0).UTC()
		m.LatestReplyAt = time.Unix(0, replyNS).UTC()
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ThreadMarks: rows: %w", err)
	}
	return out, nil
}

// AdvanceThreadMark records m as its root's mark when the root has no
// mark yet or m's reply time is after the stored one. It reports
// whether the mark moved; an older or equal mark changes nothing.
func (s *Store) AdvanceThreadMark(ctx context.Context, m ThreadMark) (bool, error) {
	if err := m.validate(); err != nil {
		return false, fmt.Errorf("store.AdvanceThreadMark: %w", err)
	}
	moved, err := advanceThreadMarkTx(ctx, s.db, m)
	if err != nil {
		return false, fmt.Errorf("store.AdvanceThreadMark: %w", err)
	}
	return moved, nil
}

// PruneThreadMarks deletes the marks of ref's roots whose root time, at
// whole seconds, is before before.Unix(), and reports how many went.
// Thread state only: no item is touched.
func (s *Store) PruneThreadMarks(ctx context.Context, ref string, before time.Time) (int64, error) {
	n, err := pruneThreadMarksTx(ctx, s.db, ref, before)
	if err != nil {
		return 0, fmt.Errorf("store.PruneThreadMarks: %w", err)
	}
	return n, nil
}

func advanceThreadMarkTx(ctx context.Context, x sqlExecutor, m ThreadMark) (bool, error) {
	res, err := x.ExecContext(ctx, `
		INSERT INTO connector_thread_state
			(conversation_ref, root_id, root_at, latest_reply_id, latest_reply_ns)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(conversation_ref, root_id) DO UPDATE SET
			root_at = excluded.root_at,
			latest_reply_id = excluded.latest_reply_id,
			latest_reply_ns = excluded.latest_reply_ns
		WHERE excluded.latest_reply_ns > connector_thread_state.latest_reply_ns`,
		m.ConversationRef, m.RootID, m.RootAt.Unix(), m.LatestReplyID, m.LatestReplyAt.UnixNano(),
	)
	if err != nil {
		return false, fmt.Errorf("upsert thread mark: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("upsert thread mark: rows affected: %w", err)
	}
	return n > 0, nil
}

func pruneThreadMarksTx(ctx context.Context, x sqlExecutor, ref string, before time.Time) (int64, error) {
	res, err := x.ExecContext(ctx,
		`DELETE FROM connector_thread_state WHERE conversation_ref = ? AND root_at < ?`,
		ref, before.Unix(),
	)
	if err != nil {
		return 0, fmt.Errorf("prune thread marks: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("prune thread marks: rows affected: %w", err)
	}
	return n, nil
}

// IngestPage is the durable outcome of one stored page of a
// conversation: the ingest progress RecordIngestProgress records, with
// the page's thread marks and thread-state pruning.
type IngestPage struct {
	// ConversationRef is the conversation `<instance>:<native-id>`.
	ConversationRef string
	// Cursor is the connector's opaque position after the page.
	Cursor string
	// BackfillComplete marks the backfill complete (it never goes
	// back).
	BackfillComplete bool
	// At is the sync time; zero means the store's clock.
	At time.Time
	// ThreadMarks are advanced as AdvanceThreadMark does; each must
	// name ConversationRef.
	ThreadMarks []ThreadMark
	// PruneThreadsBefore, when not zero, prunes as PruneThreadMarks
	// does, after the marks are advanced.
	PruneThreadsBefore time.Time
}

// RecordIngestPage records a page's outcome in one transaction: the
// marks, the pruning and the ingest progress (as RecordIngestProgress).
// Either all of it is recorded or none.
func (s *Store) RecordIngestPage(ctx context.Context, p IngestPage) error {
	const op = "store.RecordIngestPage"
	for _, m := range p.ThreadMarks {
		if err := m.validate(); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
		if m.ConversationRef != p.ConversationRef {
			return fmt.Errorf("%s: thread mark of another conversation", op)
		}
	}
	at := p.At
	if at.IsZero() {
		at = s.now()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s: begin: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, m := range p.ThreadMarks {
		if _, err := advanceThreadMarkTx(ctx, tx, m); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
	if !p.PruneThreadsBefore.IsZero() {
		if _, err := pruneThreadMarksTx(ctx, tx, p.ConversationRef, p.PruneThreadsBefore); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
	if err := recordIngestProgressTx(ctx, tx, p.ConversationRef, p.Cursor, p.BackfillComplete, at); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%s: commit: %w", op, err)
	}
	return nil
}

// Compile-time check: both handles run the shared statements.
var (
	_ sqlExecutor = (*sql.DB)(nil)
	_ sqlExecutor = (*sql.Tx)(nil)
)
