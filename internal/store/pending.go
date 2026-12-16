package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// PendingWork is the untyped payload the store persists for background
// work. The store does not drain the queue — this is the input side only. The
// worker-facing type (which owns retry/status transitions) lives with
// the drainer implementation in internal/worker.
type PendingWork struct {
	Kind        coretype.PendingKind
	PayloadJSON string
	// EnqueuedAt lets callers preserve an upstream timestamp (e.g. the
	// ingest event's own timestamp). Zero means "use now".
	EnqueuedAt time.Time
}

// EnqueuePending inserts one pending-work row and commits. Durable: after this
// returns, a crash-and-reopen still sees
// the row. For the "insert item + enqueue in one transaction" case,
// pass the entry through InsertItem's variadic tail instead.
func (s *Store) EnqueuePending(ctx context.Context, p PendingWork) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.EnqueuePending: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := s.enqueuePendingTx(ctx, tx, p); err != nil {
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
//
// It is a method on *Store so its "use now" fallback routes through the
// store's injectable clock (Store.now / SetClock) rather than reaching
// for time.Now directly. Production stamps real wall-clock time (no
// clock installed); tests that need byte-equal enqueued_at across runs
// install a frozen clock via SetClock. A non-zero p.EnqueuedAt always
// wins over the clock, preserving the upstream-timestamp contract.
func (s *Store) enqueuePendingTx(ctx context.Context, tx *sql.Tx, p PendingWork) error {
	if p.Kind == "" {
		return fmt.Errorf("pending work: kind is required")
	}
	payload := p.PayloadJSON
	if payload == "" {
		payload = "{}"
	}
	enqueuedAt := p.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = s.now()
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

// ErrNoPendingWork is returned by ClaimPending sentinel-style when the
// caller prefers a sentinel over the (row, ok, err) triple. The
// primary ClaimPending returns ok=false in that case; this sentinel
// is kept for callers that want to layer errors.Is checks.
var ErrNoPendingWork = errors.New("store: no claimable pending work")

// PendingRow is a claimed pending-work row. The embed worker (and
// future drainers for other kinds) consumes this shape after
// transitioning the row into the in_progress state.
type PendingRow struct {
	ID          int64
	Kind        coretype.PendingKind
	PayloadJSON string
	EnqueuedAt  time.Time
}

// ClaimPending atomically transitions the oldest pending row of the
// given kind from 'pending' to 'in_progress' and returns it. If no
// such row exists (or every candidate is in exclude), ok is false.
// Purge membership is checked by the worker after this transaction commits,
// not while selecting a row: filtering a purging FIFO prefix here would hold
// the write lock for work proportional to that prefix. A purging job is
// returned behind pending work and the worker yields until its next poll.
//
// The claim is a single write transaction — SQLite's write lock plus
// BusyTimeout serialize concurrent claimers so no two workers observe
// the same row as pending. The transition is deliberately
// simple: pending → in_progress → done|failed|(back to pending on
// retry). No distributed-lock ambition; the pod is single-process.
//
// The `exclude` slice is a small list of row IDs the caller wants to
// skip (used to honour in-memory retry backoff). It becomes one SQL
// variable per ID, so callers keep it small. Callers with no backoff
// set pass a nil slice.
func (s *Store) ClaimPending(ctx context.Context, kind coretype.PendingKind, exclude []int64) (PendingRow, bool, error) {
	if kind == "" {
		return PendingRow{}, false, fmt.Errorf("store.ClaimPending: empty kind")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PendingRow{}, false, fmt.Errorf("store.ClaimPending: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	q, args := claimPendingSQL(kind, exclude)

	var (
		row     PendingRow
		kindStr string
		ts      int64
	)
	err = tx.QueryRowContext(ctx, q, args...).Scan(&row.ID, &kindStr, &row.PayloadJSON, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return PendingRow{}, false, nil
	}
	if err != nil {
		return PendingRow{}, false, fmt.Errorf("store.ClaimPending: select: %w", err)
	}
	row.Kind = coretype.PendingKind(kindStr)
	row.EnqueuedAt = time.Unix(ts, 0).UTC()

	if _, err := tx.ExecContext(ctx,
		`UPDATE pending_work SET status = 'in_progress' WHERE id = ? AND status = 'pending'`,
		row.ID,
	); err != nil {
		return PendingRow{}, false, fmt.Errorf("store.ClaimPending: mark in_progress: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return PendingRow{}, false, fmt.Errorf("store.ClaimPending: commit: %w", err)
	}
	return row, true, nil
}

// claimPendingSQL keeps query-plan checks on the exact selection used by
// ClaimPending, including the optional retry exclusions.
func claimPendingSQL(kind coretype.PendingKind, exclude []int64) (string, []any) {
	q := `SELECT id, kind, payload_json, enqueued_at
	      FROM pending_work
	      WHERE status = 'pending' AND kind = ?`
	args := []any{string(kind)}
	if len(exclude) > 0 {
		ph := make([]string, len(exclude))
		for i, id := range exclude {
			ph[i] = "?"
			args = append(args, id)
		}
		q += " AND id NOT IN (" + strings.Join(ph, ",") + ")"
	}
	q += " ORDER BY enqueued_at ASC, id ASC LIMIT 1"
	return q, args
}

// CompletePending marks a claimed row 'done'. Called only after the
// worker's real side-effect (e.g. vector write) has committed, so a
// crash between the side-effect and this call re-processes the row —
// which is safe because the vector write is replace-not-duplicate.
func (s *Store) CompletePending(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE pending_work SET status = 'done' WHERE id = ? AND status = 'in_progress'`,
		id,
	); err != nil {
		return fmt.Errorf("store.CompletePending: %w", err)
	}
	return nil
}

// RetryPending returns a claimed row from 'in_progress' back to
// 'pending' in place so a subsequent claim can retry it. Used for
// model-upgrade holds and other retries that preserve queue order.
// Embed, chunk and summary failures use RetryPendingLast to step aside
// for other work. Idempotent on 'pending' rows.
func (s *Store) RetryPending(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE pending_work SET status = 'pending' WHERE id = ? AND status = 'in_progress'`,
		id,
	); err != nil {
		return fmt.Errorf("store.RetryPending: %w", err)
	}
	return nil
}

// RetryPendingLast is RetryPending that also moves the row behind
// every other pending row of its kind. ClaimPending takes the oldest
// enqueued_at first, so a row retried in place stays at the head of
// its queue: when a few head rows keep failing and one pass over them
// outlasts their backoff, no younger row is ever claimed.
// RetryPendingLast sets the row's enqueued_at to one second past the
// newest pending row of its kind (never earlier than its own value),
// so every row already pending is claimed before it. enqueued_at is
// only a claim-order key; nothing else reads it.
func (s *Store) RetryPendingLast(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx, `
		UPDATE pending_work
		SET status = 'pending',
		    enqueued_at = MAX(enqueued_at, COALESCE((
		        SELECT MAX(p.enqueued_at) + 1 FROM pending_work p
		        WHERE p.status = 'pending' AND p.kind = pending_work.kind), 0))
		WHERE id = ? AND status = 'in_progress'`,
		id,
	); err != nil {
		return fmt.Errorf("store.RetryPendingLast: %w", err)
	}
	return nil
}

// FailPending marks a claimed row 'failed' — a terminal state
// reserved for classes of error the worker knows will never succeed
// on retry: a malformed payload, a message embed refusal confirmed by
// a successful probe, or a summary row whose backend keeps rejecting
// its own request (the summary worker's rejection cap,
// internal/worker/retry.go). The chunk worker uses it only for a
// malformed payload.
func (s *Store) FailPending(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE pending_work SET status = 'failed' WHERE id = ? AND status IN ('in_progress','pending')`,
		id,
	); err != nil {
		return fmt.Errorf("store.FailPending: %w", err)
	}
	return nil
}

// PendingCounts is a small snapshot of pending_work grouped by status
// for a given kind. testkit uses it to assert pre/post-drain states.
type PendingCounts struct {
	Pending    int
	InProgress int
	Done       int
	Failed     int
}

// CountPending returns the (status → count) snapshot for the given
// pending-work kind. Read-only; safe under concurrent writers.
func (s *Store) CountPending(ctx context.Context, kind coretype.PendingKind) (PendingCounts, error) {
	rows, err := s.db.QueryContext(ctx,
		countPendingSQL,
		string(kind),
	)
	if err != nil {
		return PendingCounts{}, fmt.Errorf("store.CountPending: %w", err)
	}
	defer rows.Close()
	var out PendingCounts
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return PendingCounts{}, fmt.Errorf("store.CountPending: scan: %w", err)
		}
		switch status {
		case "pending":
			out.Pending = n
		case "in_progress":
			out.InProgress = n
		case "done":
			out.Done = n
		case "failed":
			out.Failed = n
		}
	}
	if err := rows.Err(); err != nil {
		return PendingCounts{}, fmt.Errorf("store.CountPending: rows: %w", err)
	}
	return out, nil
}

const countPendingSQL = `SELECT status, COUNT(*) FROM pending_work WHERE kind = ? GROUP BY status`

// RequeueInProgress moves every 'in_progress' row of `kind` back to
// 'pending'. Used on Worker.Start to recover from a prior crash that
// left rows claimed forever, and by Worker.Stop as a defensive belt
// (individual Stop already requeues its own in-flight row inline).
func (s *Store) RequeueInProgress(ctx context.Context, kind coretype.PendingKind) (int, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE pending_work SET status = 'pending' WHERE status = 'in_progress' AND kind = ?`,
		string(kind),
	)
	if err != nil {
		return 0, fmt.Errorf("store.RequeueInProgress: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store.RequeueInProgress: rows affected: %w", err)
	}
	return int(n), nil
}
