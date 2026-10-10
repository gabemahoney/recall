package availability

// Canonical durable upgrade-state schema (D3).
//
// # Why this file exists
//
// SR-8 needs to know whether an upgrade is running so the aggregator
// can flip both paths down with the upgrade reason. The state must be
// durable — a re-embed pass can outlive any single process. Two epics
// touch it: E14 (this one) READS it during Status() fan-out; sibling
// epic E15 WRITES it as the upgrade lifecycle progresses.
//
// The design decision D3 pins that the schema lives in ONE file, owned
// by E14, and E15 imports it. Never duplicate the DDL, column names, or
// row shape across epics — a rename in one place would silently break
// the read side.
//
// # Contract
//
// Two exported surfaces:
//
//   - UpgradeStateSchema     — the DDL + column/table identifiers E15
//                              uses to install the schema (via
//                              EnsureUpgradeStateSchema) and to build
//                              parameterized writes.
//   - UpgradeStateReader     — E14's read accessor (upgrade_reader.go).
//                              Absent record / missing table reads as
//                              "no upgrade in progress" with no error,
//                              so E14 works before E15 lands.
//   - UpgradeStateWriter     — the write surface E15 will implement.
//                              Declared here so the two sides can't
//                              drift on field names or semantics.
//
// # Row shape
//
// One row (or zero) at a time — the record is a singleton. Kept as a
// row-not-a-KV so new fields land as columns without a schema-version
// dance. target_model (b.uei) is the first: the model the upgrade is
// heading to, recorded at entry. A table created before it existed is
// migrated by EnsureUpgradeStateSchema; its row reads with no target
// until the next entry records one.
//
// # Migration
//
// The table is not part of the store's numbered migrations: it is
// installed idempotently by every write (EnsureUpgradeStateSchema, run
// inside the write's transaction). The reader never migrates, so it
// also reads a table that lacks target_model (a `recall status` run
// against a database no upgrade has touched since the column was
// added).

import (
	"context"
	"database/sql"
	"fmt"
)

// UpgradeStateTableName is the SQL table name the canonical schema
// installs into. Referenced by BOTH the read accessor and E15's
// writes so a rename lands in one place.
const UpgradeStateTableName = "upgrade_state"

// Column identifiers for the canonical schema. Any query — read or
// write — that spells a column literally is a divergence risk; use
// these constants instead.
const (
	UpgradeStateColID          = "id"
	UpgradeStateColInProgress  = "in_progress"
	UpgradeStateColDone        = "done"
	UpgradeStateColTotal       = "total"
	UpgradeStateColTargetModel = "target_model"
)

// UpgradeStateCreateTableSQL is the canonical CREATE TABLE statement.
// Writers run it through EnsureUpgradeStateSchema, which also migrates
// a table created before target_model existed; the DDL lives here so
// the definition is a single source of truth.
//
// The singleton discipline is enforced with a CHECK on id: the record
// is either present (id=1) or absent. Writers upsert against id=1; the
// reader queries WHERE id=1 and treats a missing row as "not in
// progress". target_model is nullable: NULL is a row written before the
// target was recorded (a legacy row), or by a writer that does not
// record it (UpgradeStateSQLWriter.SetInProgress on an absent row).
const UpgradeStateCreateTableSQL = `
CREATE TABLE IF NOT EXISTS upgrade_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    in_progress  INTEGER NOT NULL DEFAULT 0 CHECK (in_progress IN (0, 1)),
    done         INTEGER NOT NULL DEFAULT 0 CHECK (done >= 0),
    total        INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0),
    target_model TEXT
);
`

// upgradeStateAddTargetModelSQL is the migration of a table created
// before target_model existed (b.uei). EnsureUpgradeStateSchema runs it
// only when the column is absent: SQLite has no ADD COLUMN IF NOT
// EXISTS.
const upgradeStateAddTargetModelSQL = `ALTER TABLE upgrade_state ADD COLUMN target_model TEXT`

// EnsureUpgradeStateSchema installs the upgrade_state table when it is
// absent and migrates one created before target_model existed by adding
// the column. Idempotent; every writer of the table runs it first,
// inside the transaction of its write.
//
// The column check and the ALTER run in tx, so a Store handle (whose
// transactions begin IMMEDIATE) makes them under the write lock: two
// processes ensuring the schema at once cannot both add the column, the
// same reason store.Migrate re-checks each migration inside its
// transaction.
func EnsureUpgradeStateSchema(ctx context.Context, tx *sql.Tx) error {
	if tx == nil {
		return fmt.Errorf("availability: ensure upgrade_state schema: nil transaction")
	}
	if _, err := tx.ExecContext(ctx, UpgradeStateCreateTableSQL); err != nil {
		return fmt.Errorf("availability: install upgrade_state schema: %w", err)
	}
	var n int
	if err := tx.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM pragma_table_info('%s') WHERE name = ?", UpgradeStateTableName),
		UpgradeStateColTargetModel,
	).Scan(&n); err != nil {
		return fmt.Errorf("availability: inspect upgrade_state columns: %w", err)
	}
	if n > 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, upgradeStateAddTargetModelSQL); err != nil {
		return fmt.Errorf("availability: add %s column to upgrade_state: %w", UpgradeStateColTargetModel, err)
	}
	return nil
}

// UpgradeStateRow is the typed row shape both sides use. Absent record
// materializes as the zero value.
type UpgradeStateRow struct {
	InProgress bool
	Done       int
	Total      int

	// TargetModelID is the model the upgrade is heading to, recorded
	// when it entered (b.uei). Empty for a legacy row — one written
	// before the target was recorded, e.g. an upgrade in flight across
	// the version that added the column — whose target callers infer
	// from the partial vectors' model IDs instead. Not part of the
	// wire-facing progress (AsProgress).
	TargetModelID string
}

// AsProgress projects the row to the wire-facing UpgradeProgress.
// Kept on the row so consumers do not need to spell the field mapping
// twice.
func (r UpgradeStateRow) AsProgress() UpgradeProgress {
	return UpgradeProgress{
		InProgress: r.InProgress,
		Done:       r.Done,
		Total:      r.Total,
	}
}

// UpgradeStateWriter is the write surface E15 implements. Declared
// here (not in E15) so the two sides can't drift on method signatures.
// E14 never calls these methods — they are for E15's lifecycle.
//
// SetInProgressFor installs (or rewrites) the singleton row with
// InProgress=true, the upgrade's target model ID and the supplied
// progress counters, in one statement. The upgrade's entry calls it,
// so the target is recorded in the same transaction that sets
// in_progress.
//
// SetInProgress installs (or refreshes) the singleton row with
// InProgress=true and the supplied progress counters, keeping the
// recorded target. Done may be updated repeatedly during an upgrade;
// Total is set once E15 knows the batch size (until then, 0 is legal —
// the reason formatter tolerates it).
//
// Clear removes (or zeroes) the row so subsequent reads return
// InProgress=false. Idempotent.
type UpgradeStateWriter interface {
	SetInProgressFor(targetModelID string, done, total int) error
	SetInProgress(done, total int) error
	Clear() error
}
