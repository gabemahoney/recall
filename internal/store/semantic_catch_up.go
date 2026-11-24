package store

// Semantic Catch-Up records progress over the existing queue and stored Topic
// values. Counts are status totals, taken only in read snapshots; each write
// holds the IMMEDIATE lock just long enough to compare and update the record.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const (
	semanticCatchUpTable     = "semantic_catch_up"
	semanticCatchUpColumns   = "last_start_off, catch_up, work_cap, value_cap, total"
	semanticCatchUpCreateSQL = `CREATE TABLE IF NOT EXISTS ` + semanticCatchUpTable + ` (
		id INTEGER PRIMARY KEY CHECK (id = 1),
		last_start_off INTEGER NOT NULL DEFAULT 0 CHECK (last_start_off IN (0, 1)),
		catch_up INTEGER NOT NULL DEFAULT 0 CHECK (catch_up IN (0, 1)),
		work_cap INTEGER NOT NULL DEFAULT 0 CHECK (work_cap >= 0),
		value_cap INTEGER NOT NULL DEFAULT 0 CHECK (value_cap >= 0),
		total INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0)
	)`
	semanticCatchUpReadSQL  = `SELECT ` + semanticCatchUpColumns + ` FROM ` + semanticCatchUpTable + ` WHERE id = 1`
	semanticCatchUpWriteSQL = `INSERT OR REPLACE INTO ` + semanticCatchUpTable + ` (id, ` + semanticCatchUpColumns + `) VALUES (1, ?, ?, ?, ?, ?)`

	// The shipped kind/status index covers the queue count without reading
	// payloads. Topic values seek the inclusive primary-key range. These
	// cross-owner reads are status totals, not ordinary Topic reads.
	semanticCatchUpWorkCountSQL = `SELECT count(*) FROM pending_work
		WHERE kind IN ('embed', 'chunk', 'edit-propagate', 'delete-propagate')
		AND status IN ('pending', 'in_progress') AND id <= ?`
	// NOT INDEXED excludes secondary indexes, not the INTEGER PRIMARY KEY:
	// seek the captured cap rather than all NULL-vector rows born after it.
	// Final non-live values are finished; an unpublished staging addition
	// still counts, so publishing it cannot add work under the captured cap.
	// Cancelling a model upgrade can make a live value outstanding again
	// when the deletion pass clears its obsolete vector before reembedding.
	semanticCatchUpValueCountSQL = `SELECT count(*) FROM topic_values v NOT INDEXED
		LEFT JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.value_number <= ? AND v.vector_model IS NULL AND v.failed = 0
		AND NOT (` + topicValuePurgeSQL + `)`
	semanticCatchUpWorkMaxSQL  = `SELECT coalesce(max(id), 0) FROM pending_work`
	semanticCatchUpValueMaxSQL = `SELECT coalesce(max(value_number), 0) FROM topic_values`
)

// SemanticCatchUpRecord is the durable singleton. An absent table or row
// reads as its zero value: no episode, and the last start was on.
type SemanticCatchUpRecord struct {
	LastStartOff bool
	CatchUp      bool
	WorkCap      int64
	ValueCap     int64
	Total        int64
}

// SemanticCatchUpCounts separates the outstanding message jobs and stored
// Topic values under a record's caps. Propagation children born above the
// caps remain ordinary work; they do not extend the episode.
type SemanticCatchUpCounts struct {
	MessageJobs int64
	TopicValues int64
}

// Total returns the number of outstanding units of both kinds.
func (c SemanticCatchUpCounts) Total() int64 { return c.MessageJobs + c.TopicValues }

// SemanticCatchUpSnapshot holds a record and its outstanding counts from
// the same read transaction, for runtime rechecks and read-only status.
type SemanticCatchUpSnapshot struct {
	Record    SemanticCatchUpRecord
	Remaining SemanticCatchUpCounts
}

func readSemanticCatchUpRecord(ctx context.Context, tx *sql.Tx) (SemanticCatchUpRecord, bool, error) {
	var r SemanticCatchUpRecord
	err := tx.QueryRowContext(ctx, semanticCatchUpReadSQL).Scan(
		&r.LastStartOff, &r.CatchUp, &r.WorkCap, &r.ValueCap, &r.Total)
	switch {
	case err == nil:
		return r, true, nil
	case errors.Is(err, sql.ErrNoRows):
		return SemanticCatchUpRecord{}, false, nil
	case strings.Contains(strings.ToLower(err.Error()), "no such table: "+semanticCatchUpTable):
		return SemanticCatchUpRecord{}, false, nil
	default:
		return SemanticCatchUpRecord{}, false, fmt.Errorf("read semantic Catch-Up record: %w", err)
	}
}

// countSemanticCatchUp is the single membership definition, on the caller's
// read transaction. No caller may use it under a write lock.
func countSemanticCatchUp(ctx context.Context, tx *sql.Tx, workCap, valueCap int64) (SemanticCatchUpCounts, error) {
	var c SemanticCatchUpCounts
	if err := tx.QueryRowContext(ctx, semanticCatchUpWorkCountSQL, workCap).Scan(&c.MessageJobs); err != nil {
		return SemanticCatchUpCounts{}, fmt.Errorf("count semantic Catch-Up message jobs: %w", err)
	}
	if err := tx.QueryRowContext(ctx, semanticCatchUpValueCountSQL, valueCap).Scan(&c.TopicValues); err != nil {
		return SemanticCatchUpCounts{}, fmt.Errorf("count semantic Catch-Up Topic values: %w", err)
	}
	return c, nil
}

// ReadSemanticCatchUp returns one read snapshot without creating or migrating
// anything, including both counts even when the record is inactive. It works
// on OpenReadOnly as well as Open. An absent record returns the default without
// requiring the queue or Topic tables to exist.
func (s *Store) ReadSemanticCatchUp(ctx context.Context) (SemanticCatchUpSnapshot, error) {
	return s.readSemanticCatchUp(ctx, false)
}

// ReadSemanticCatchUpStatus returns a read-only snapshot for status, skipping
// both work-table counts when the record is absent or inactive. Like the full
// read, it neither migrates state nor ends an episode.
func (s *Store) ReadSemanticCatchUpStatus(ctx context.Context) (SemanticCatchUpSnapshot, error) {
	return s.readSemanticCatchUp(ctx, true)
}

// activeOnly lets status and the end recheck stop at an inactive record
// without touching the work tables.
func (s *Store) readSemanticCatchUp(ctx context.Context, activeOnly bool) (SemanticCatchUpSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return SemanticCatchUpSnapshot{}, fmt.Errorf("store.ReadSemanticCatchUp: begin read: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // Read-only snapshot; rollback ends it.
	r, found, err := readSemanticCatchUpRecord(ctx, tx)
	if err != nil {
		return SemanticCatchUpSnapshot{}, err
	}
	if !found || (activeOnly && !r.CatchUp) {
		return SemanticCatchUpSnapshot{Record: r}, nil
	}
	c, err := countSemanticCatchUp(ctx, tx, r.WorkCap, r.ValueCap)
	if err != nil {
		return SemanticCatchUpSnapshot{}, err
	}
	return SemanticCatchUpSnapshot{Record: r, Remaining: c}, nil
}

func ensureSemanticCatchUpSchema(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, semanticCatchUpCreateSQL); err != nil {
		return fmt.Errorf("install semantic Catch-Up schema: %w", err)
	}
	return nil
}

// RecordSemanticOffStart records an accepted off start, preserving any episode.
// The schema and the off flag are written together in one IMMEDIATE transaction.
func (s *Store) RecordSemanticOffStart(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.RecordSemanticOffStart: begin write: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // No-op after commit.
	if err := ensureSemanticCatchUpSchema(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+semanticCatchUpTable+` (id, last_start_off) VALUES (1, 1)
		ON CONFLICT(id) DO UPDATE SET last_start_off = 1`); err != nil {
		return fmt.Errorf("store.RecordSemanticOffStart: write flag: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.RecordSemanticOffStart: commit: %w", err)
	}
	return nil
}

// prepareSemanticCatchUpEntry reads all accounting inputs in one snapshot.
// Its transaction ends before the caller attempts the guarded record write.
func (s *Store) prepareSemanticCatchUpEntry(ctx context.Context) (prior, next SemanticCatchUpRecord, err error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return prior, next, fmt.Errorf("prepare semantic Catch-Up entry: begin read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	prior, _, err = readSemanticCatchUpRecord(ctx, tx)
	if err != nil || !prior.LastStartOff {
		return prior, prior, err
	}
	if err = tx.QueryRowContext(ctx, semanticCatchUpWorkMaxSQL).Scan(&next.WorkCap); err != nil {
		return prior, next, fmt.Errorf("read semantic Catch-Up work cap: %w", err)
	}
	if err = tx.QueryRowContext(ctx, semanticCatchUpValueMaxSQL).Scan(&next.ValueCap); err != nil {
		return prior, next, fmt.Errorf("read semantic Catch-Up value cap: %w", err)
	}
	if prior.CatchUp {
		old, err := countSemanticCatchUp(ctx, tx, prior.WorkCap, prior.ValueCap)
		if err != nil {
			return prior, next, err
		}
		next.Total = max(prior.Total-old.Total(), 0)
	}
	remaining, err := countSemanticCatchUp(ctx, tx, next.WorkCap, next.ValueCap)
	if err != nil {
		return prior, next, err
	}
	next.Total += remaining.Total()
	next.CatchUp = remaining.Total() > 0
	return prior, next, nil
}

func (s *Store) commitSemanticCatchUpEntry(ctx context.Context, prior, next SemanticCatchUpRecord) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("commit semantic Catch-Up entry: begin write: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	current, _, err := readSemanticCatchUpRecord(ctx, tx)
	if err != nil || current != prior {
		return false, err
	}
	if err := ensureSemanticCatchUpSchema(ctx, tx); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, semanticCatchUpWriteSQL,
		next.LastStartOff, next.CatchUp, next.WorkCap, next.ValueCap, next.Total); err != nil {
		return false, fmt.Errorf("commit semantic Catch-Up entry: write record: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit semantic Catch-Up entry: %w", err)
	}
	return true, nil
}

// EnterSemanticCatchUp extends an episode after an off start. A changed record
// discards the observation and retries from a fresh snapshot. Work finished
// after that snapshot retains completion credit; later births stay above its
// caps. Errors or cancellation leave the off flag available for the next start.
func (s *Store) EnterSemanticCatchUp(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		prior, next, err := s.prepareSemanticCatchUpEntry(ctx)
		if err != nil || !prior.LastStartOff {
			return err
		}
		written, err := s.commitSemanticCatchUpEntry(ctx, prior, next)
		if err != nil || written {
			return err
		}
	}
}

// finishSemanticCatchUp clears only an active episode with the observed caps
// and total. It preserves the current off flag, even if an off start set it
// after the zero read. A newer episode is left for a fresh recheck.
func (s *Store) finishSemanticCatchUp(ctx context.Context, observed SemanticCatchUpRecord) (active bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return true, fmt.Errorf("finish semantic Catch-Up: begin write: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	current, _, err := readSemanticCatchUpRecord(ctx, tx)
	if err != nil {
		return true, err
	}
	if !current.CatchUp || current.WorkCap != observed.WorkCap || current.ValueCap != observed.ValueCap || current.Total != observed.Total {
		return current.CatchUp, nil
	}
	if err := ensureSemanticCatchUpSchema(ctx, tx); err != nil {
		return true, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE `+semanticCatchUpTable+` SET catch_up = 0 WHERE id = 1`); err != nil {
		return true, fmt.Errorf("finish semantic Catch-Up: clear flag: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return true, fmt.Errorf("finish semantic Catch-Up: commit: %w", err)
	}
	return false, nil
}

// RecheckSemanticCatchUp reports whether the episode remains active. A positive
// read changes nothing. A zero read attempts a separate guarded record-only
// write; errors never mean zero and must be retried by the runtime.
func (s *Store) RecheckSemanticCatchUp(ctx context.Context) (active bool, err error) {
	snapshot, err := s.readSemanticCatchUp(ctx, true)
	if err != nil {
		return true, err
	}
	if !snapshot.Record.CatchUp || snapshot.Remaining.Total() > 0 {
		return snapshot.Record.CatchUp, nil
	}
	return s.finishSemanticCatchUp(ctx, snapshot.Record)
}
