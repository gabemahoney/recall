package store

// Read-only, no-migrate, no-create access to the database.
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
// withReadOnlyDB is the shared open: the instance-data probe below, the
// read-only enforcement-latch read (latch.go), the caller gate's records
// (WithReadOnlyRecords, below) and the exposure check (exposure.go) use
// it.
//
// The database is in WAL mode, and SQLite reads a WAL database through
// its -wal and -shm companion files. When they are absent (no process
// has the database open), a read-only open creates them empty, as any
// reader does. They hold no data, the main file is untouched, and the
// next Open uses them as it would its own.
//
// # Reads that are retried
//
// The driver maps the -shm (the WAL index) read-only for a read-only
// connection. Such a connection cannot wait for, or do, a rebuild of
// the index the way a read-write one does: when it starts a read while
// another process is building the index or writing its header (any
// commit), the read fails at once (SQLITE_READONLY_RECOVERY,
// SQLITE_IOERR_LOCK) rather than waiting out busy_timeout. So every
// read-only handle, this file's and OpenReadOnly's (exposure.go), is
// opened by openReadOnlyDB (readonly_retry.go), whose connections retry
// lock contention at the start of each statement's read, before it has
// returned a row: every read on them waits out contention, for as long
// as busy_timeout, but for one whose failure ended the transaction it
// read in, and no row is ever delivered twice.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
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
// error. Before returning, it drains the pool as Store.Close does; a cleanup
// error is joined with any operation error.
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
	db, err := openReadOnlyDB(dbPath)
	if err != nil {
		return true, fmt.Errorf("open %q read-only: %w", dbPath, err)
	}
	defer func() {
		if closeErr := closeDB(db); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	version, err := currentUserVersion(ctx, db)
	if err != nil {
		return true, fmt.Errorf("%q: %w", dbPath, err)
	}
	return true, fn(ctx, db, version)
}

// readOnlyDSN is the read-only open's data source name for dbPath.
// busy_timeout is the first pragma, so it applies to everything after. The
// VFS supplies a read-only WAL-open fallback (readonly_vfs.go).
func readOnlyDSN(dbPath string) string {
	q := url.Values{}
	q.Set("mode", "ro")
	q.Set("vfs", readOnlyVFSName)
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "query_only(1)")
	return "file:" + dbPath + "?" + q.Encode()
}

// InstanceDataNames returns, sorted and without duplicates, the names
// of the connector instances for which the database of stateDir holds
// instance data: any connector item, poster or membership.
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
//
// # Cost
//
// One-shot CLI commands run this probe on every invocation (through the
// deployment resolver), so it never scans every connector item. Item
// sources are enumerated by a skip-scan over the items (source,
// external_id) index, one index seek per distinct source. Only a source
// that is a valid instance name (internal/ident) can be a connector
// instance (core stores a connector item under its validated instance
// name), so other sources, the reserved legacy Slack source among them,
// are skipped without reading their items. For each remaining source an
// EXISTS stops at its first connector item. Posters are read through
// their instance index; memberships, which have none, are scanned.
func InstanceDataNames(ctx context.Context, stateDir string) ([]string, error) {
	var names []string
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < connectorSchemaVersion {
			return nil
		}
		var err error
		names, err = instanceDataNames(ctx, db)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("store.InstanceDataNames: %w", err)
	}
	if names == nil {
		names = make([]string, 0)
	}
	return names, nil
}

// instanceDataNames is InstanceDataNames over an open handle at schema
// version 8 or later.
func instanceDataNames(ctx context.Context, db *sql.DB) ([]string, error) {
	found := map[string]bool{}

	sources, err := queryStrings(ctx, db, `
		WITH RECURSIVE src(s) AS (
			SELECT MIN(source) FROM items
			UNION ALL
			SELECT (SELECT MIN(source) FROM items WHERE source > src.s) FROM src WHERE src.s IS NOT NULL
		)
		SELECT s FROM src WHERE s IS NOT NULL`)
	if err != nil {
		return nil, fmt.Errorf("item sources: %w", err)
	}
	for _, source := range sources {
		if ident.ValidateInstanceName(source) != nil {
			continue
		}
		var has bool
		if err := db.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM items i JOIN connector_items ci ON ci.item_id = i.id
				WHERE i.source = ?)`, source).Scan(&has); err != nil {
			return nil, fmt.Errorf("connector items of a source: %w", err)
		}
		if has {
			found[source] = true
		}
	}

	others, err := queryStrings(ctx, db, `
		SELECT DISTINCT instance FROM posters
		UNION
		SELECT DISTINCT instance FROM memberships`)
	if err != nil {
		return nil, fmt.Errorf("poster and membership instances: %w", err)
	}
	for _, name := range others {
		found[name] = true
	}

	names := make([]string, 0, len(found))
	for name := range found {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// queryStrings runs a one-column query and returns its values in row
// order.
func queryStrings(ctx context.Context, db *sql.DB, query string, args ...any) ([]string, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ReadOnlyRecords reads, from an existing database opened read-only, the
// records core's caller gate resolves a declaration against: poster records
// (GetPoster) and a poster's fresh current
// memberships (FreshCurrentMemberships), with the same results as the
// *Store methods of those names. WithReadOnlyRecords hands one out.
//
// The zero value is an empty database: every poster is unknown
// (ErrNotFound) and no poster is a member of anything. A missing
// database, or one whose schema predates the connector tables, reads as
// that empty database.
type ReadOnlyRecords struct {
	db *sql.DB
}

// GetPoster is Store.GetPoster over the read-only handle.
func (r ReadOnlyRecords) GetPoster(ctx context.Context, posterID string) (Poster, error) {
	if r.db == nil {
		return Poster{}, ErrNotFound
	}
	p, err := getPoster(ctx, r.db, posterID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Poster{}, fmt.Errorf("store.ReadOnlyRecords.GetPoster: %w", err)
	}
	return p, err
}

// FreshCurrentMemberships is Store.FreshCurrentMemberships over the
// read-only handle: one bounded query, so one read snapshot.
func (r ReadOnlyRecords) FreshCurrentMemberships(ctx context.Context, posterID string, now time.Time, maxAge time.Duration) ([]MemberConversation, error) {
	if r.db == nil {
		if maxAge <= 0 {
			return nil, errors.New("store.ReadOnlyRecords.FreshCurrentMemberships: maximum age must be positive")
		}
		return make([]MemberConversation, 0), nil
	}
	out, err := freshCurrentMemberships(ctx, r.db, posterID, now, maxAge)
	if err != nil {
		return nil, fmt.Errorf("store.ReadOnlyRecords.FreshCurrentMemberships: %w", err)
	}
	return out, nil
}

// WithReadOnlyRecords calls fn with the ReadOnlyRecords of the database
// of stateDir, opened read-only (withReadOnlyDB): no migration runs and
// nothing is created, so a caller can be resolved before anything may be
// written. A missing database file, or one whose schema predates the
// connector tables (user_version below 8), passes the zero value (an
// empty database). The records are valid only during the call. A failure
// to open the database is an error. fn's error is returned as is unless joined
// with a database cleanup error.
func WithReadOnlyRecords(ctx context.Context, stateDir string, fn func(ctx context.Context, r ReadOnlyRecords) error) error {
	var fnErr error
	called := false
	found, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		called = true
		if version < connectorSchemaVersion {
			fnErr = fn(ctx, ReadOnlyRecords{})
			return nil
		}
		fnErr = fn(ctx, ReadOnlyRecords{db: db})
		return nil
	})
	if err != nil {
		return errors.Join(fnErr, fmt.Errorf("store.WithReadOnlyRecords: %w", err))
	}
	if !found && !called {
		return fn(ctx, ReadOnlyRecords{})
	}
	return fnErr
}
