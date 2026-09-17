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
