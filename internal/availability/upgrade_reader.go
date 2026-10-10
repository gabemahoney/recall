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
//
// # Legacy table
//
// A table created before target_model (b.uei) or the resume key
// (b.7qq) existed and not yet migrated — the reader never migrates, and
// `recall status` opens the database read-only — is read without the
// missing columns: the row's TargetModelID is empty and it has no
// resume key, exactly as for a row whose columns are NULL.
func (r *UpgradeStateReader) Read(ctx context.Context) (UpgradeStateRow, error) {
	if r == nil || r.db == nil {
		return UpgradeStateRow{}, nil
	}
	row, err := r.readRow(ctx, upgradeStateColsResumeKey)
	if isMissingColumnErr(err) {
		row, err = r.readRow(ctx, upgradeStateColsTarget)
	}
	if isMissingColumnErr(err) {
		row, err = r.readRow(ctx, upgradeStateColsBase)
	}
	switch {
	case err == nil:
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

// upgradeStateCols names the column generations of the table that
// readRow can read, oldest first: each later one adds columns to the
// one before it.
type upgradeStateCols int

const (
	// upgradeStateColsBase: in_progress, done, total (before b.uei).
	upgradeStateColsBase upgradeStateCols = iota
	// upgradeStateColsTarget adds target_model (b.uei).
	upgradeStateColsTarget
	// upgradeStateColsResumeKey adds resume_item_id and
	// resume_chunk_id (b.7qq).
	upgradeStateColsResumeKey
)

// readRow reads the singleton row's columns of generation cols. A NULL
// target reads as empty; the row has a resume key only when both key
// columns are non-NULL.
func (r *UpgradeStateReader) readRow(ctx context.Context, cols upgradeStateCols) (UpgradeStateRow, error) {
	names := []string{UpgradeStateColInProgress, UpgradeStateColDone, UpgradeStateColTotal}
	if cols >= upgradeStateColsTarget {
		names = append(names, UpgradeStateColTargetModel)
	}
	if cols >= upgradeStateColsResumeKey {
		names = append(names, UpgradeStateColResumeItemID, UpgradeStateColResumeChunkID)
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s = 1",
		strings.Join(names, ", "), UpgradeStateTableName, UpgradeStateColID)
	var row UpgradeStateRow
	var inProgressInt int
	var target sql.NullString
	var resumeItem, resumeChunk sql.NullInt64
	dest := []any{&inProgressInt, &row.Done, &row.Total}
	if cols >= upgradeStateColsTarget {
		dest = append(dest, &target)
	}
	if cols >= upgradeStateColsResumeKey {
		dest = append(dest, &resumeItem, &resumeChunk)
	}
	if err := r.db.QueryRowContext(ctx, query).Scan(dest...); err != nil {
		return UpgradeStateRow{}, err
	}
	row.InProgress = inProgressInt != 0
	row.TargetModelID = target.String
	if resumeItem.Valid && resumeChunk.Valid {
		row.HasResumeKey = true
		row.ResumeKey = UpgradeResumeKey{ItemID: resumeItem.Int64, ChunkID: resumeChunk.Int64}
	}
	return row, nil
}

// UpgradeInProgressTx reports whether the upgrade_state row marks an
// upgrade in progress, read inside tx: the in-transaction form of Read's
// InProgress, with the same absence semantics (a missing table or row
// reads as no upgrade). It is for a writer that must decide in the same
// transaction as its write, so the decision cannot race the row's own
// writes: the store's ordinary vector writes refuse while it reports
// true (b.i64). Like Read, it never migrates.
func UpgradeInProgressTx(ctx context.Context, tx *sql.Tx) (bool, error) {
	if tx == nil {
		return false, fmt.Errorf("availability: read upgrade state: nil transaction")
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s = 1",
		UpgradeStateColInProgress, UpgradeStateTableName, UpgradeStateColID)
	var inProgress int
	err := tx.QueryRowContext(ctx, query).Scan(&inProgress)
	switch {
	case err == nil:
		return inProgress != 0, nil
	case errors.Is(err, sql.ErrNoRows), isMissingTableErr(err):
		return false, nil
	default:
		return false, fmt.Errorf("availability: read upgrade state: %w", err)
	}
}

// isMissingColumnErr checks whether err is SQLite's "no such column"
// signal — here, a table created before target_model or the resume key
// existed. Matched by text for the reason isMissingTableErr gives.
func isMissingColumnErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "no such column")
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
