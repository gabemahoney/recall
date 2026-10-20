package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// beginTopicAttempt keeps a worker batch's automatic WAL checkpoint outside
// its transaction. SQLite normally runs the passive checkpoint from its WAL
// commit hook, before Commit returns. Its page reads and sync can dwarf the
// bounded outcome write, especially while the host is contended.
//
// Only the actual transaction's connection changes its hook. The returned
// cleanup restores its original checkpoint threshold, runs any due passive
// checkpoint after the transaction has ended, then returns the connection to
// the pool. The caller must finish the transaction record before cleanup.
func (s *Store) beginTopicAttempt(ctx context.Context, kind TopicTxKind) (*sql.Tx, func() error, error) {
	if kind != TopicTxWorker {
		tx, err := s.db.BeginTx(ctx, nil)
		return tx, nil, err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	var threshold int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_autocheckpoint`).Scan(&threshold); err != nil {
		return nil, nil, errors.Join(fmt.Errorf("read topic checkpoint threshold: %w", err), conn.Close())
	}
	var due bool
	if threshold > 0 {
		if err := conn.Raw(func(dc any) error {
			dc.(sqlite3driver.Conn).Raw().WALHook(func(_ *sqlite3.Conn, schema string, pages int) error {
				due = schema == "main" && pages >= threshold
				return nil
			})
			return nil
		}); err != nil {
			return nil, nil, errors.Join(fmt.Errorf("defer topic checkpoint: %w", err), conn.Close())
		}
	}
	after := func() error {
		var checkpointErr error
		if threshold > 0 {
			checkpointErr = conn.Raw(func(dc any) error {
				raw := dc.(sqlite3driver.Conn).Raw()
				raw.WALHook(nil)
				if err := raw.WALAutoCheckpoint(threshold); err != nil {
					return fmt.Errorf("restore topic checkpoint threshold: %w", err)
				}
				if due {
					// PASSIVE neither waits for readers/writers nor takes the
					// WAL writer lock. Another checkpointer may already own it.
					_, _, err := raw.WALCheckpoint("main", sqlite3.CHECKPOINT_PASSIVE)
					if err != nil && !errors.Is(err, sqlite3.BUSY) {
						return fmt.Errorf("checkpoint completed topic write: %w", err)
					}
				}
				return nil
			})
		}
		// Cancellation may make database/sql discard the connection. Its
		// policy then needs no restoration, and it is already closed.
		if errors.Is(checkpointErr, sql.ErrConnDone) {
			checkpointErr = nil
		}
		closeErr := conn.Close()
		if errors.Is(closeErr, sql.ErrConnDone) {
			closeErr = nil
		}
		return errors.Join(checkpointErr, closeErr)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, errors.Join(err, after())
	}
	return tx, after, nil
}
