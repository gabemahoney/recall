package availability

// Canonical upgrade-state write path (E15 t3.o7w.zn.3b.kc). E14 owns
// the schema declaration (upgrade_schema.go) and the read accessor
// (upgrade_reader.go); this file lands the writer implementation that
// startup routing calls when it enters upgrade mode, plus the row
// clear the (future) upgrade engine will call on completion.
//
// # Why in the availability package
//
// The canonical schema (D3, table/column identifiers, DDL) already
// lives here — putting the writer alongside means the two sides of the
// contract cannot drift on identifiers. E15's Task-2 upgrade engine
// will call SetInProgress on this concrete type to publish progress
// ticks; startup routing calls it to publish the initial
// (done=0, total=0) row on upgrade-mode entry so the SR-8 status
// endpoint answers with the upgrade reason from the moment the
// process comes up (D7).
//
// # Idempotence
//
// SetInProgress is INSERT-OR-REPLACE on the singleton id=1 row, so a
// re-entry after a restart safely overwrites the counters — the reader
// always sees exactly one row (or none) and the row shape is fixed.
// Clear is a DELETE that no-ops on an absent row.
//
// # Migration
//
// The table is installed idempotently on the first write: startup
// routing entering upgrade mode is the earliest moment the singleton
// row exists, so bundling CREATE TABLE IF NOT EXISTS with the first
// write avoids a separate migration file for a feature whose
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

// NewUpgradeStateWriter constructs a writer over the given SQL handle.
// A nil handle is legal — every method on such a writer returns an
// error rather than panicking, so callers can hold the writer during
// early startup wiring without a nil dance.
func NewUpgradeStateWriter(db *sql.DB) *UpgradeStateSQLWriter {
	return &UpgradeStateSQLWriter{db: db}
}

// SetInProgress installs (or refreshes) the singleton row with
// InProgress=true and the supplied progress counters. Bundles the
// CREATE TABLE IF NOT EXISTS so E15 does not need a dedicated schema
// migration for a feature whose surface is the reader-only row shape
// declared in upgrade_schema.go.
func (w *UpgradeStateSQLWriter) SetInProgress(done, total int) error {
	if w == nil || w.db == nil {
		return fmt.Errorf("availability: upgrade-state writer has no db handle")
	}
	if done < 0 || total < 0 {
		return fmt.Errorf("availability: upgrade-state counters must be non-negative (done=%d total=%d)", done, total)
	}
	ctx := context.Background()
	if _, err := w.db.ExecContext(ctx, UpgradeStateCreateTableSQL); err != nil {
		return fmt.Errorf("availability: install upgrade_state schema: %w", err)
	}
	stmt := fmt.Sprintf(
		"INSERT OR REPLACE INTO %s (%s, %s, %s, %s) VALUES (1, 1, ?, ?)",
		UpgradeStateTableName,
		UpgradeStateColID,
		UpgradeStateColInProgress,
		UpgradeStateColDone,
		UpgradeStateColTotal,
	)
	if _, err := w.db.ExecContext(ctx, stmt, done, total); err != nil {
		return fmt.Errorf("availability: write upgrade_state row: %w", err)
	}
	return nil
}

// Clear removes the singleton row so subsequent reads return
// InProgress=false. Idempotent; a missing table or row is not an
// error.
func (w *UpgradeStateSQLWriter) Clear() error {
	if w == nil || w.db == nil {
		return fmt.Errorf("availability: upgrade-state writer has no db handle")
	}
	ctx := context.Background()
	if _, err := w.db.ExecContext(ctx, UpgradeStateCreateTableSQL); err != nil {
		return fmt.Errorf("availability: install upgrade_state schema: %w", err)
	}
	stmt := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = 1",
		UpgradeStateTableName,
		UpgradeStateColID,
	)
	if _, err := w.db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("availability: clear upgrade_state row: %w", err)
	}
	return nil
}
