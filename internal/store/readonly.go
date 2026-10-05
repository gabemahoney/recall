package store

// Read-only, no-migrate, no-create access to the database (SR-1.1,
// SR-3.1, SR-3.4, SR-13).
//
// # Why this file exists
//
// Some decisions must be made before anything is written: `recall
// serve` refuses an invalid connector configuration with "nothing
// written", and a missing connectors.yaml is a config error only while
// the database already holds instance data. Open cannot answer those
// questions: it creates a missing database file, switches the journal
// to WAL and runs every pending migration. The helpers here open an
// existing database file read-only and never migrate, so a probe
// leaves the file's bytes and user_version as it found them and
// creates no database where none existed.
//
// withReadOnlyDB is the shared open: the instance-data probe below
// uses it, and later read-only reads (the enforcement latch) reuse it.
//
// The database is in WAL mode, and SQLite reads a WAL database through
// its -wal and -shm companion files. When they are absent (no process
// has the database open), a read-only open creates them empty, as any
// reader does. They hold no data, the main file is untouched, and the
// next Open uses them as it would its own.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"

	"github.com/gabemahoney/recall/internal/config"
)

// connectorSchemaVersion is the user_version at which the connector
// tables the instance-data probe reads (007 posters, 008
// connector_items and memberships) all exist. A database below it
// predates connectors and holds no instance data.
const connectorSchemaVersion = 8

// withReadOnlyDB opens the existing database of stateDir read-only and
// calls fn with the handle and the database's user_version. It runs no
// migration, sets no persistent pragma and never creates a file: when
// the database file does not exist it returns found=false without
// calling fn. Any other failure to open or read the version is an
// error.
func withReadOnlyDB(ctx context.Context, stateDir string, fn func(ctx context.Context, db *sql.DB, version int) error) (found bool, err error) {
	if stateDir == "" {
		return false, errors.New("empty state directory")
	}
	dbPath := config.DBPath(stateDir)
	info, err := os.Stat(dbPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("stat %q: %w", dbPath, err)
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("%q is not a regular file", dbPath)
	}

	// mode=ro opens without SQLITE_OPEN_CREATE, so a file removed
	// between the stat and the open is an error, never a new database.
	// Only per-connection pragmas are set: busy_timeout so a probe
	// waits out a writer's lock like every other reader, and
	// query_only as a second guard against any write.
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "query_only(1)")
	db, err := sql.Open(DriverName, "file:"+dbPath+"?"+q.Encode())
	if err != nil {
		return true, fmt.Errorf("open %q read-only: %w", dbPath, err)
	}
	defer func() { _ = db.Close() }()

	version, err := currentUserVersion(ctx, db)
	if err != nil {
		return true, fmt.Errorf("%q: %w", dbPath, err)
	}
	return true, fn(ctx, db, version)
}

// InstanceDataNames returns, sorted and without duplicates, the names
// of the connector instances for which the database of stateDir holds
// instance data: any connector item, poster or membership (SR-1.1).
//
// It reads only the connector-owned tables: a connector item's
// instance is its items.source, reached through connector_items;
// posters and memberships carry the instance directly. Legacy items
// (the Slack source, testingester corpora) have no connector_items row
// and never count, whatever their source. Conversations, ingest state
// and connector health alone do not count either: an instance whose
// cycles only ever failed holds no instance data.
//
// The database is opened read-only and never migrated or created
// (withReadOnlyDB). A missing database file, or one whose schema
// predates the connector tables (user_version below 8), yields an
// empty set and no error.
func InstanceDataNames(ctx context.Context, stateDir string) ([]string, error) {
	names := make([]string, 0)
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < connectorSchemaVersion {
			return nil
		}
		rows, err := db.QueryContext(ctx, `
			SELECT i.source FROM connector_items ci JOIN items i ON i.id = ci.item_id
			UNION
			SELECT instance FROM posters
			UNION
			SELECT instance FROM memberships
			ORDER BY 1 ASC`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return fmt.Errorf("scan: %w", err)
			}
			names = append(names, name)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("store.InstanceDataNames: %w", err)
	}
	return names, nil
}
