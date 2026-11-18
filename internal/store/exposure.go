package store

// Read-only access for the operator's secrets-exposure check (`recall
// secrets check-exposure`), which must write nothing.
//
//   - ScanLogTable hands every cell of one of the four log tables to a
//     callback, through withReadOnlyDB (no migration, nothing created).
//   - OpenReadOnly opens the existing database read-only as a *Store, so
//     the one-shot status pipeline can run against it without the
//     create-and-migrate of Open.
//
// Both open with mode=ro and query_only, so no statement can write.
// Like every read-only open (readonly.go), they wait out lock
// contention at the start of a read, and a database in WAL mode whose
// -wal and -shm companions are absent gets them created empty by
// SQLite; the main file is never touched.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/gabemahoney/recall/internal/config"
)

// The log tables ScanLogTable reads. No other table can be named.
const (
	TableQueryLog      = "query_log"
	TableQueryResults  = "query_results"
	TableTopicQueryLog = "topic_query_log"
	TableInvocationLog = "invocation_log"
)

// ErrNoDatabase: the state directory holds no database file.
var ErrNoDatabase = errors.New("no database in the state directory")

// ErrTableMissing: the database has no such table (its schema predates
// it).
var ErrTableMissing = errors.New("table not in the database")

// scanTables are the tables ScanLogTable accepts, so a table name is
// never taken from input into SQL.
var scanTables = map[string]bool{
	TableQueryLog:      true,
	TableQueryResults:  true,
	TableTopicQueryLog: true,
	TableInvocationLog: true,
}

// ScanLogTable calls fn with the bytes of every non-NULL cell of every
// row of table, one of TableQueryLog, TableQueryResults, TableTopicQueryLog and
// TableInvocationLog; a number is passed as its text. The cell's bytes
// are valid only during the call. The database of stateDir is opened
// read-only and never migrated or created. It returns ErrNoDatabase when
// there is no database file and ErrTableMissing when the table does not
// exist; any other failure to open or read is a wrapped error.
func ScanLogTable(ctx context.Context, stateDir, table string, fn func(cell []byte)) error {
	if !scanTables[table] {
		return fmt.Errorf("store.ScanLogTable: %q is not a log table", table)
	}
	found, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, _ int) error {
		var exists bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)`, table).Scan(&exists); err != nil {
			return fmt.Errorf("look up table %s: %w", table, err)
		}
		if !exists {
			return ErrTableMissing
		}
		// table is one of the constant names above. A scan that meets
		// lock contention is retried only before its first row
		// (readonly_retry.go), so fn never gets a cell twice.
		rows, err := db.QueryContext(ctx, "SELECT * FROM "+table)
		if err != nil {
			return fmt.Errorf("read %s: %w", table, err)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			return fmt.Errorf("read %s: %w", table, err)
		}
		cells := make([]sql.RawBytes, len(cols))
		dest := make([]any, len(cols))
		for i := range cells {
			dest[i] = &cells[i]
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return fmt.Errorf("read %s: %w", table, err)
			}
			for _, c := range cells {
				if c != nil {
					fn(c)
				}
			}
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read %s: %w", table, err)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrTableMissing) {
			return ErrTableMissing
		}
		return fmt.Errorf("store.ScanLogTable: %w", err)
	}
	if !found {
		return ErrNoDatabase
	}
	return nil
}

// OpenReadOnly opens the existing database of stateDir read-only: no
// migration, no persistent pragma, nothing created (beyond SQLite's own
// empty WAL companions, see the file comment). Every statement on the
// returned Store that would write fails. It returns ErrNoDatabase when
// there is no database file. The caller closes the Store.
func OpenReadOnly(stateDir string) (*Store, error) {
	if stateDir == "" {
		return nil, errors.New("store.OpenReadOnly: empty state directory")
	}
	dbPath := config.DBPath(stateDir)
	info, err := os.Stat(dbPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrNoDatabase
		}
		return nil, fmt.Errorf("store.OpenReadOnly: stat %q: %w", dbPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("store.OpenReadOnly: %q is not a regular file", dbPath)
	}
	db, err := openReadOnlyDB(dbPath)
	if err != nil {
		return nil, fmt.Errorf("store.OpenReadOnly: open %q: %w", dbPath, err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close() // the open already failed; its error is the one returned
		return nil, fmt.Errorf("store.OpenReadOnly: open %q: %w", dbPath, err)
	}
	return &Store{db: db, dbPath: dbPath, readOnly: true}, nil
}
