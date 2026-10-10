package testkit

// Upgrade-state seeding helper (E14 Task 3, t3.o7w.kh.hh.r5).
//
// Writes the canonical D3 singleton row through the schema contract
// declared in internal/availability/upgrade_schema.go — the SAME
// contract E15's writer will import when it lands. Using the exported
// constants (UpgradeStateTableName, UpgradeStateCol*,
// UpgradeStateCreateTableSQL) means a rename or schema tweak lands in
// exactly one place; drift here would break the availability reader
// AND E15's writer in the same commit, so the two sides can't
// silently disagree.
//
// # No fake upgrade lifecycle
//
// The helper does NOT model an upgrade — no batch counting, no
// progress ticks, no clear-on-completion timer. It just writes the row
// so a test can pin the availability reader's view of "an upgrade is
// happening, N of M done" without waiting for E15 to land. Tests
// wanting to drive progress call SeedUpgradeState repeatedly with
// changing (done, total).
//
// # Recorded target and the pre-b.uei table
//
// Since b.uei the row also records the upgrade's target model
// (target_model). SeedUpgradeStateFor writes a row with one;
// SeedUpgradeState leaves it unrecorded (NULL). For the migration of a
// database whose table predates the column, LegacyUpgradeStateCreateTableSQL,
// CreateLegacyUpgradeStateTable and SeedLegacyUpgradeState build the
// old four-column table, and UpgradeStateHasTargetModelColumn reports
// whether a table has been migrated.

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
)

// SeedUpgradeState installs the canonical upgrade_state table if not
// already present and writes the singleton row with
// InProgress=true and the supplied (done, total) counters.
//
// The write path uses ONLY the exported schema constants from the
// availability package: table name, column identifiers, and the
// CREATE-TABLE SQL. That guarantees the availability reader will see
// exactly what E15's writer would produce.
//
// Idempotent: called twice with different (done, total) the second call
// overwrites the first via INSERT OR REPLACE on id=1.
//
// The row records no target model (target_model NULL, a recorded one
// overwritten): the availability reader reads it as a legacy row. A
// test that needs the target recorded uses SeedUpgradeStateFor.
func SeedUpgradeState(tb testing.TB, db *sql.DB, done, total int) {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.SeedUpgradeState: nil db")
	}
	if done < 0 || total < 0 {
		tb.Fatalf("testkit.SeedUpgradeState: done=%d total=%d must both be non-negative", done, total)
	}
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, availability.UpgradeStateCreateTableSQL); err != nil {
		tb.Fatalf("testkit.SeedUpgradeState: install canonical schema: %v", err)
	}
	stmt := fmt.Sprintf(
		"INSERT OR REPLACE INTO %s (%s, %s, %s, %s) VALUES (1, 1, ?, ?)",
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
		availability.UpgradeStateColInProgress,
		availability.UpgradeStateColDone,
		availability.UpgradeStateColTotal,
	)
	if _, err := db.ExecContext(ctx, stmt, done, total); err != nil {
		tb.Fatalf("testkit.SeedUpgradeState: write singleton row: %v", err)
	}
}

// SeedUpgradeStateFor writes the singleton row with InProgress=true,
// the supplied (done, total) counters and targetModelID as the
// upgrade's recorded target, as the upgrade's entry records it (b.uei).
// The vectors are not touched: a test seeds the row alone to start
// serve on a recorded upgrade whose re-embed has written nothing.
//
// The table is installed, or migrated if it predates target_model,
// through availability.EnsureUpgradeStateSchema in the write's
// transaction, as every production writer does. targetModelID must be
// non-empty: an unrecorded target is a legacy row, which
// SeedUpgradeState or SeedLegacyUpgradeState writes. Overwrites any
// existing row, target included.
func SeedUpgradeStateFor(tb testing.TB, db *sql.DB, targetModelID string, done, total int) {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.SeedUpgradeStateFor: nil db")
	}
	if targetModelID == "" {
		tb.Fatalf("testkit.SeedUpgradeStateFor: empty target model ID")
	}
	if done < 0 || total < 0 {
		tb.Fatalf("testkit.SeedUpgradeStateFor: done=%d total=%d must both be non-negative", done, total)
	}
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		tb.Fatalf("testkit.SeedUpgradeStateFor: begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if err := availability.EnsureUpgradeStateSchema(ctx, tx); err != nil {
		tb.Fatalf("testkit.SeedUpgradeStateFor: %v", err)
	}
	stmt := fmt.Sprintf(
		"INSERT OR REPLACE INTO %s (%s, %s, %s, %s, %s) VALUES (1, 1, ?, ?, ?)",
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
		availability.UpgradeStateColInProgress,
		availability.UpgradeStateColDone,
		availability.UpgradeStateColTotal,
		availability.UpgradeStateColTargetModel,
	)
	if _, err := tx.ExecContext(ctx, stmt, done, total, targetModelID); err != nil {
		tb.Fatalf("testkit.SeedUpgradeStateFor: write singleton row: %v", err)
	}
	if err := tx.Commit(); err != nil {
		tb.Fatalf("testkit.SeedUpgradeStateFor: commit: %v", err)
	}
}

// LegacyUpgradeStateCreateTableSQL is the upgrade_state table as created
// before it recorded the upgrade's target (b.uei): the four columns of
// the pre-b.uei availability.UpgradeStateCreateTableSQL, with no
// target_model. A frozen snapshot of that shape, so it spells its
// identifiers rather than taking the live schema constants. Plain CREATE
// TABLE (no IF NOT EXISTS), so a table already there fails the create
// rather than hiding its shape.
const LegacyUpgradeStateCreateTableSQL = `
CREATE TABLE upgrade_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    in_progress  INTEGER NOT NULL DEFAULT 0 CHECK (in_progress IN (0, 1)),
    done         INTEGER NOT NULL DEFAULT 0 CHECK (done >= 0),
    total        INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0)
);`

// CreateLegacyUpgradeStateTable creates the pre-b.uei upgrade_state
// table (LegacyUpgradeStateCreateTableSQL) on db, with no row. Fails the
// test if the table already exists.
func CreateLegacyUpgradeStateTable(tb testing.TB, db *sql.DB) {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.CreateLegacyUpgradeStateTable: nil db")
	}
	if _, err := db.ExecContext(context.Background(), LegacyUpgradeStateCreateTableSQL); err != nil {
		tb.Fatalf("testkit.CreateLegacyUpgradeStateTable: create pre-b.uei upgrade_state: %v", err)
	}
}

// SeedLegacyUpgradeState creates the pre-b.uei upgrade_state table on db
// and writes the old-format singleton row — in_progress=1 and the
// supplied (done, total), no target — as a database with an upgrade in
// flight across the version bump holds it. Fails the test if the table
// already exists.
func SeedLegacyUpgradeState(tb testing.TB, db *sql.DB, done, total int) {
	tb.Helper()
	if done < 0 || total < 0 {
		tb.Fatalf("testkit.SeedLegacyUpgradeState: done=%d total=%d must both be non-negative", done, total)
	}
	CreateLegacyUpgradeStateTable(tb, db)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO upgrade_state (id, in_progress, done, total) VALUES (1, 1, ?, ?)`, done, total,
	); err != nil {
		tb.Fatalf("testkit.SeedLegacyUpgradeState: write pre-b.uei row: %v", err)
	}
}

// UpgradeStateHasTargetModelColumn reports whether db's upgrade_state
// table has the target_model column: false for a pre-b.uei table not yet
// migrated, and for an absent table.
func UpgradeStateHasTargetModelColumn(tb testing.TB, db *sql.DB) bool {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.UpgradeStateHasTargetModelColumn: nil db")
	}
	has, err := upgradeStateHasTargetModel(context.Background(), db)
	if err != nil {
		tb.Fatalf("testkit.UpgradeStateHasTargetModelColumn: %v", err)
	}
	return has
}

// upgradeStateHasTargetModel is UpgradeStateHasTargetModelColumn's
// query, shared with ReadUpgradeStateRow. pragma_table_info yields no
// rows for an absent table, so that reads as false with no error.
func upgradeStateHasTargetModel(ctx context.Context, db *sql.DB) (bool, error) {
	var n int
	if err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM pragma_table_info('%s') WHERE name = ?", availability.UpgradeStateTableName),
		availability.UpgradeStateColTargetModel,
	).Scan(&n); err != nil {
		return false, fmt.Errorf("inspect upgrade_state columns: %w", err)
	}
	return n > 0, nil
}

// ClearUpgradeState removes the singleton row (if present) so the
// availability reader reports "no upgrade in progress". Idempotent —
// no error if the table or row is absent. Uses the schema constants
// so a table rename lands in one place.
func ClearUpgradeState(tb testing.TB, db *sql.DB) {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.ClearUpgradeState: nil db")
	}
	ctx := context.Background()
	// The reader treats a missing table as "no upgrade", so we don't
	// need to install the schema first — but a DROP-ROW on a missing
	// table returns SQLite's "no such table" error, so we install
	// idempotently to keep the helper defensively cheap.
	if _, err := db.ExecContext(ctx, availability.UpgradeStateCreateTableSQL); err != nil {
		tb.Fatalf("testkit.ClearUpgradeState: ensure canonical schema: %v", err)
	}
	stmt := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = 1",
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
	)
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		tb.Fatalf("testkit.ClearUpgradeState: delete singleton row: %v", err)
	}
}
