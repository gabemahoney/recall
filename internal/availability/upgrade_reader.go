package availability

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// UpgradeStateReader reads the canonical upgrade-state row (D3). E14
// owns the read path only; E15 owns writes via UpgradeStateWriter.
//
// # Absent-means-not-in-progress
//
// Two absence flavors are treated as identical to "no upgrade":
//
//   - The table exists but no row is present (E15 has never run).
//   - The table itself does not exist yet (E15's migration has not
//     landed on this database).
//
// Both cases return the zero UpgradeStateRow with no error, so the
// aggregator can call Read on every Status() fan-out without needing to
// probe for schema readiness first. Any OTHER SQL error is returned
// verbatim so an operator sees genuine breakage rather than silent
// "everything is fine".
type UpgradeStateReader struct {
	db *sql.DB
}

// NewUpgradeStateReader constructs a reader over the given SQL handle.
// A nil handle is legal — Read on a nil reader returns "not in
// progress" so surfaces that boot before the DB is open still get a
// defensible status.
func NewUpgradeStateReader(db *sql.DB) *UpgradeStateReader {
	return &UpgradeStateReader{db: db}
}

// Read returns the current upgrade-state row. See the type comment for
// the absence semantics.
func (r *UpgradeStateReader) Read(ctx context.Context) (UpgradeStateRow, error) {
	if r == nil || r.db == nil {
		return UpgradeStateRow{}, nil
	}
	query := fmt.Sprintf(
		"SELECT %s, %s, %s FROM %s WHERE %s = 1",
		UpgradeStateColInProgress,
		UpgradeStateColDone,
		UpgradeStateColTotal,
		UpgradeStateTableName,
		UpgradeStateColID,
	)
	var row UpgradeStateRow
	var inProgressInt int
	err := r.db.QueryRowContext(ctx, query).Scan(&inProgressInt, &row.Done, &row.Total)
	switch {
	case err == nil:
		row.InProgress = inProgressInt != 0
		return row, nil
	case errors.Is(err, sql.ErrNoRows):
		// No record — E15 has not opened an upgrade. Not in progress.
		return UpgradeStateRow{}, nil
	case isMissingTableErr(err):
		// The table itself is not present yet (E15's migration hasn't
		// landed on this DB). Absent-record semantics apply here too so
		// the aggregator does not need to probe the schema first.
		return UpgradeStateRow{}, nil
	default:
		return UpgradeStateRow{}, fmt.Errorf("availability: read upgrade state: %w", err)
	}
}

// isMissingTableErr checks whether err is SQLite's "no such table"
// signal. The ncruces driver returns this as a plain error whose text
// contains "no such table: <name>"; matching by string is fragile but
// this is the driver-independent seam — a bespoke error type is not
// exported by go-sqlite3 for this case. Kept as a private helper so a
// future driver swap changes exactly one line.
func isMissingTableErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no such table")
}
