package store

// Per-instance, per-method request accounting on the 013 table (SR-5.2):
// for each connector instance, source method and UTC minute, the number
// of requests the instance sent. Nothing is kept per conversation.
//
// A flush adds counts to the stored minute rows (a count only grows)
// and prunes the instance's rows older than the window, in one
// transaction. Readers compute, for a given time, each method's total
// over the window and its busiest single minute, so the figures age
// without a write.

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
)

// RequestWindowMinutes is the length of the accounting window in whole
// minutes: the current minute and the 59 before it (SR-5.2's "last 60
// minutes").
const RequestWindowMinutes = 60

// RequestWindowStart returns the start of the accounting window at now:
// the start of now's UTC minute, minus RequestWindowMinutes-1 minutes.
// A minute row is inside the window when its minute is not before it.
func RequestWindowStart(now time.Time) time.Time {
	return now.UTC().Truncate(time.Minute).Add(-(RequestWindowMinutes - 1) * time.Minute)
}

// RequestCount is the number of requests one instance sent with one
// method during one minute.
type RequestCount struct {
	// Method is the source method. Required.
	Method string
	// Minute is the start of the UTC minute (any time within the minute
	// is accepted and truncated to it).
	Minute time.Time
	// Count is at least 1.
	Count int
}

// RequestCountSummary is one instance's figures for one method over the
// window: the requests in it and the largest count of any single minute
// in it.
type RequestCountSummary struct {
	Instance      string
	Method        string
	Last60Minutes int
	BusiestMinute int
}

// AddRequestCounts adds counts to instance's stored minute rows and, in
// the same transaction, deletes the instance's rows whose minute is
// before pruneBefore (truncated to its minute; zero prunes nothing). A
// row's count only grows: an existing (instance, method, minute) row has
// the new count added to it. Counts of the same method and minute in one
// call are summed. An empty counts with a zero pruneBefore writes
// nothing.
func (s *Store) AddRequestCounts(ctx context.Context, instance string, counts []RequestCount, pruneBefore time.Time) error {
	const op = "store.AddRequestCounts"
	if err := ident.ValidateInstanceName(instance); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	for _, c := range counts {
		if strings.TrimSpace(c.Method) == "" {
			return fmt.Errorf("%s: method is required", op)
		}
		if c.Count < 1 {
			return fmt.Errorf("%s: count must be at least 1", op)
		}
		if c.Minute.IsZero() {
			return fmt.Errorf("%s: minute is required", op)
		}
	}
	if len(counts) == 0 && pruneBefore.IsZero() {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s: begin: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, c := range counts {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO connector_request_counts (instance, method, minute_at, count)
			VALUES (?, ?, ?, ?)
			ON CONFLICT(instance, method, minute_at) DO UPDATE SET
				count = connector_request_counts.count + excluded.count`,
			instance, c.Method, c.Minute.UTC().Truncate(time.Minute).Unix(), c.Count,
		); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
	if !pruneBefore.IsZero() {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM connector_request_counts WHERE instance = ? AND minute_at < ?`,
			instance, pruneBefore.UTC().Truncate(time.Minute).Unix(),
		); err != nil {
			return fmt.Errorf("%s: prune: %w", op, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%s: commit: %w", op, err)
	}
	return nil
}

// RequestCountSummaries returns, for every instance and method with at
// least one request in the window at now (RequestWindowStart), the
// requests in the window and the busiest single minute among them,
// ordered by instance then method (bytewise). Rows before the window are
// ignored, whether or not they have been pruned.
func (s *Store) RequestCountSummaries(ctx context.Context, now time.Time) ([]RequestCountSummary, error) {
	const op = "store.RequestCountSummaries"
	rows, err := s.db.QueryContext(ctx, `
		SELECT instance, method, SUM(count), MAX(count)
		FROM connector_request_counts
		WHERE minute_at >= ?
		GROUP BY instance, method
		ORDER BY instance ASC, method ASC`,
		RequestWindowStart(now).Unix(),
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()
	out := make([]RequestCountSummary, 0)
	for rows.Next() {
		var r RequestCountSummary
		if err := rows.Scan(&r.Instance, &r.Method, &r.Last60Minutes, &r.BusiestMinute); err != nil {
			return nil, fmt.Errorf("%s: scan: %w", op, err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: rows: %w", op, err)
	}
	return out, nil
}

// RequestCounts returns instance's stored minute rows, ordered by method
// then minute: every row, including any before the window that no flush
// has pruned yet.
func (s *Store) RequestCounts(ctx context.Context, instance string) ([]RequestCount, error) {
	const op = "store.RequestCounts"
	rows, err := s.db.QueryContext(ctx, `
		SELECT method, minute_at, count
		FROM connector_request_counts
		WHERE instance = ?
		ORDER BY method ASC, minute_at ASC`,
		instance,
	)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	defer rows.Close()
	out := make([]RequestCount, 0)
	for rows.Next() {
		var (
			r      RequestCount
			minute int64
		)
		if err := rows.Scan(&r.Method, &minute, &r.Count); err != nil {
			return nil, fmt.Errorf("%s: scan: %w", op, err)
		}
		r.Minute = time.Unix(minute, 0).UTC()
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: rows: %w", op, err)
	}
	return out, nil
}
