package availability

// Canonical upgrade-state write path (E15 t3.o7w.zn.3b.kc). E14 owns
// the schema declaration (upgrade_schema.go) and the read accessor
// (upgrade_reader.go); this file lands the writer implementation the
// upgrade engine calls as the upgrade lifecycle progresses.
//
// # Why in the availability package
//
// The canonical schema (D3, table/column identifiers, DDL) already
// lives here — putting the writer alongside means the two sides of the
// contract cannot drift on identifiers. The engine's entry
// (upgrade.EnterUpgradeMode) calls SetInProgressFor to publish the
// entry row with the upgrade's target, so the SR-8 status endpoint
// answers with the upgrade reason from the moment the upgrade enters
// (D7); its re-embed loop calls SetInProgress to publish progress
// ticks; cancelling a pending upgrade calls Clear.
//
// # Idempotence
//
// SetInProgressFor writes the whole singleton id=1 row, target model
// included, so a re-entry after a restart safely overwrites it.
// SetInProgress upserts the counters on the same row and keeps the
// recorded target — an INSERT OR REPLACE there would null target_model
// on every tick. The reader always sees exactly one row (or none).
// Clear is a DELETE that no-ops on an absent row.
//
// # Migration
//
// The table is installed idempotently on every write: each method runs
// EnsureUpgradeStateSchema inside the transaction of its write, which
// creates the table on first use and adds target_model to a table
// created before that column existed (b.uei). Bundling the schema with
// the writes avoids a separate migration file for a feature whose
// operational surface is entirely observable via the reader.

import (
	"context"
	"database/sql"
	"fmt"
)

// UpgradeStateSQLWriter implements UpgradeStateWriter over a *sql.DB.
// The interface it satisfies is declared in upgrade_schema.go so E14's
// read side and E15's write side cannot drift on method signatures.
type UpgradeStateSQLWriter struct {
	db *sql.DB
}

// Compile-time assertion.
var _ UpgradeStateWriter = (*UpgradeStateSQLWriter)(nil)

// NewUpgradeStateWriter constructs a writer over the given SQL handle.
// A nil handle is legal — every method on such a writer returns an
// error rather than panicking, so callers can hold the writer during
// early startup wiring without a nil dance.
func NewUpgradeStateWriter(db *sql.DB) *UpgradeStateSQLWriter {
	return &UpgradeStateSQLWriter{db: db}
}

// SetInProgressFor installs (or rewrites) the singleton row with
// InProgress=true, the upgrade's target model ID and the supplied
// progress counters, in one statement: the target is recorded in the
// same transaction that sets in_progress (b.uei). targetModelID must be
// non-empty — an unrecorded target is what marks a legacy row.
func (w *UpgradeStateSQLWriter) SetInProgressFor(targetModelID string, done, total int) error {
	if targetModelID == "" {
		return fmt.Errorf("availability: upgrade-state target model ID must be non-empty")
	}
	if err := checkUpgradeCounters(done, total); err != nil {
		return err
	}
	stmt := fmt.Sprintf(
		"INSERT OR REPLACE INTO %s (%s, %s, %s, %s, %s) VALUES (1, 1, ?, ?, ?)",
		UpgradeStateTableName,
		UpgradeStateColID,
		UpgradeStateColInProgress,
		UpgradeStateColDone,
		UpgradeStateColTotal,
		UpgradeStateColTargetModel,
	)
	return w.execInSchemaTx("write", stmt, done, total, targetModelID)
}

// SetInProgress installs (or refreshes) the singleton row with
// InProgress=true and the supplied progress counters, keeping the
// target model SetInProgressFor recorded. On an absent row the target
// stays unrecorded (NULL).
func (w *UpgradeStateSQLWriter) SetInProgress(done, total int) error {
	if err := checkUpgradeCounters(done, total); err != nil {
		return err
	}
	stmt := fmt.Sprintf(
		"INSERT INTO %[1]s (%[2]s, %[3]s, %[4]s, %[5]s) VALUES (1, 1, ?, ?) "+
			"ON CONFLICT(%[2]s) DO UPDATE SET %[3]s = excluded.%[3]s, %[4]s = excluded.%[4]s, %[5]s = excluded.%[5]s",
		UpgradeStateTableName,
		UpgradeStateColID,
		UpgradeStateColInProgress,
		UpgradeStateColDone,
		UpgradeStateColTotal,
	)
	return w.execInSchemaTx("write", stmt, done, total)
}

// Clear removes the singleton row so subsequent reads return
// InProgress=false. Idempotent; a missing table or row is not an
// error.
func (w *UpgradeStateSQLWriter) Clear() error {
	stmt := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = 1",
		UpgradeStateTableName,
		UpgradeStateColID,
	)
	return w.execInSchemaTx("clear", stmt)
}

// checkUpgradeCounters refuses negative progress counters.
func checkUpgradeCounters(done, total int) error {
	if done < 0 || total < 0 {
		return fmt.Errorf("availability: upgrade-state counters must be non-negative (done=%d total=%d)", done, total)
	}
	return nil
}

// execInSchemaTx runs stmt in one transaction, after
// EnsureUpgradeStateSchema has installed or migrated the table in that
// same transaction, and commits. op names the write in errors.
func (w *UpgradeStateSQLWriter) execInSchemaTx(op, stmt string, args ...any) error {
	if w == nil || w.db == nil {
		return fmt.Errorf("availability: upgrade-state writer has no db handle")
	}
	ctx := context.Background()
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("availability: begin upgrade_state %s: %w", op, err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if err := EnsureUpgradeStateSchema(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, stmt, args...); err != nil {
		return fmt.Errorf("availability: %s upgrade_state row: %w", op, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("availability: commit upgrade_state %s: %w", op, err)
	}
	return nil
}
