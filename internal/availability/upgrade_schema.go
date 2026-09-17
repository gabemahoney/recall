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
//                              uses to install the schema (via its own
//                              migration file) and to build parameterized
//                              writes.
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
// row-not-a-KV so future fields (e.g. started-at, target-model) land
// as columns without a schema-version dance.

// UpgradeStateTableName is the SQL table name the canonical schema
// installs into. Referenced by BOTH the read accessor and E15's
// migration + writes so a rename lands in one place.
const UpgradeStateTableName = "upgrade_state"

// Column identifiers for the canonical schema. Any query — read or
// write — that spells a column literally is a divergence risk; use
// these constants instead.
const (
	UpgradeStateColID         = "id"
	UpgradeStateColInProgress = "in_progress"
	UpgradeStateColDone       = "done"
	UpgradeStateColTotal      = "total"
)

// UpgradeStateCreateTableSQL is the canonical CREATE TABLE statement
// E15's migration executes. E14 does not run this — the migration
// belongs to E15's lifecycle epic — but the DDL lives here so the
// definition is a single source of truth.
//
// The singleton discipline is enforced with a CHECK on id: the record
// is either present (id=1) or absent. Writers use INSERT OR REPLACE
// against id=1; the reader queries WHERE id=1 and treats a missing row
// as "not in progress".
const UpgradeStateCreateTableSQL = `
CREATE TABLE IF NOT EXISTS upgrade_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    in_progress  INTEGER NOT NULL DEFAULT 0 CHECK (in_progress IN (0, 1)),
    done         INTEGER NOT NULL DEFAULT 0 CHECK (done >= 0),
    total        INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0)
);
`

// UpgradeStateRow is the typed row shape both sides use. Absent record
// materializes as the zero value.
type UpgradeStateRow struct {
	InProgress bool
	Done       int
	Total      int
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
// SetInProgress installs (or refreshes) the singleton row with
// InProgress=true and the supplied progress counters. Done may be
// updated repeatedly during an upgrade; Total is set once E15 knows
// the batch size (until then, 0 is legal — the reason formatter
// tolerates it).
//
// Clear removes (or zeroes) the row so subsequent reads return
// InProgress=false. Idempotent.
type UpgradeStateWriter interface {
	SetInProgress(done, total int) error
	Clear() error
}
