package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// PendingWork is the untyped payload the store persists for background
// work. E1 does not drain the queue — this is the input side only. The
// worker-facing type (which owns retry/status transitions) lives with
// the drainer implementation in E3+.
type PendingWork struct {
	Kind        coretype.PendingKind
	PayloadJSON string
	// EnqueuedAt lets callers preserve an upstream timestamp (e.g. the
	// ingest event's own timestamp). Zero means "use now".
	EnqueuedAt time.Time
}

// EnqueuePending inserts one pending-work row and commits. Durable in
// the SR-1.7 sense: after this returns, a crash-and-reopen still sees
// the row. For the "insert item + enqueue in one transaction" case,
// pass the entry through InsertItem's variadic tail instead.
func (s *Store) EnqueuePending(ctx context.Context, p PendingWork) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.EnqueuePending: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := enqueuePendingTx(ctx, tx, p); err != nil {
		return fmt.Errorf("store.EnqueuePending: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.EnqueuePending: commit: %w", err)
	}
	return nil
}

// enqueuePendingTx is the shared implementation used by both the
// standalone EnqueuePending and the InsertItem-with-pending flow.
// Extracting it keeps the CHECK constraint on `kind` behind one
// insertion path.
func enqueuePendingTx(ctx context.Context, tx *sql.Tx, p PendingWork) error {
	if p.Kind == "" {
		return fmt.Errorf("pending work: kind is required")
	}
	payload := p.PayloadJSON
	if payload == "" {
		payload = "{}"
	}
	enqueuedAt := p.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = time.Now().UTC()
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO pending_work (kind, payload_json, enqueued_at, status)
		VALUES (?, ?, ?, 'pending')`,
		string(p.Kind), payload, enqueuedAt.Unix(),
	)
	if err != nil {
		return fmt.Errorf("insert pending_work: %w", err)
	}
	return nil
}
