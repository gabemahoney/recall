package store

// Scope: lock contention between connections and processes on one
// database. Open waits out another connection creating the
// database or holding it exclusively, and then succeeds. Every
// read-only access (InstanceDataNames, ReadEnforcementLatch,
// WithReadOnlyRecords, ScanLogTable, the reads of an OpenReadOnly
// Store) waits out a WAL index awaiting a rebuild, or one another
// process has not sized yet, which a read-only connection cannot wait
// for inside SQLite, and then succeeds. A transaction on a read-only
// handle waits out contention that leaves it open, inside it and in its
// one snapshot, and fails at once on a failure that ended it.
// Contention that outlasts BusyTimeout fails no sooner than BusyTimeout
// and well before twice it; a file that is not a database fails at
// once. Many goroutines and processes opening one database at the same
// moment all succeed with exact results: a new database, an existing
// one no other connection holds (so it is closed by its last connection
// and opened by a first one, again and again), and an existing one
// while a writer commits.
//
// Package store, for the schema-test seams (openSchemaStoreAt,
// latestMigrationVersion, the cs* placeholders), readOnlyDSN and raw
// SQL. The other processes are this test binary re-run as
// TestConcurrentOpenStressHelperProcess; unsizedWALIndex stands in for
// one with a lock on the WAL index taken through a file description of
// its own.
//
// Not here: busy_timeout serializing two writers of one Store
// (store_test.go); a migration another connection applied first
// (schema_test.go); the read-only open contract (readonly_test.go).

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
	"golang.org/x/sys/unix"

	"github.com/gabemahoney/recall/internal/config"
)

// contentionWindow is how long a test keeps contention up before it
// ends it. It is not a wait for anything: each assertion holds whether
// the access under test starts inside the window or after it, and the
// window only makes it start inside it.
const contentionWindow = 300 * time.Millisecond

// contentionWaitLimit bounds every wait in this file for an access, a
// release or a helper process. It is far above any correct run's
// duration (a contended access ends within BusyTimeout), so only a hang
// reaches it.
const contentionWaitLimit = 3 * time.Minute

// warmSQLite compiles the SQLite module in this process, so that the
// first access a test times does not include the compilation (seconds
// under -race).
func warmSQLite(t *testing.T) {
	t.Helper()
	db, err := sql.Open(DriverName, ":memory:")
	if err != nil {
		t.Fatalf("open an in-memory database: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Ping(); err != nil {
		t.Fatalf("open an in-memory database: %v", err)
	}
}

// holdDatabaseExclusive takes an exclusive lock on the database file at
// dbPath, creating the file empty if it does not exist, on a connection
// of its own, and keeps it (locking_mode EXCLUSIVE keeps the lock of its
// first transaction) until the returned release is called or the test
// ends.
func holdDatabaseExclusive(t *testing.T, dbPath string) (release func() error) {
	t.Helper()
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "locking_mode(EXCLUSIVE)")
	db, err := sql.Open(DriverName, "file:"+dbPath+"?"+q.Encode())
	if err != nil {
		t.Fatalf("open the lock holder: %v", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("BEGIN EXCLUSIVE; COMMIT"); err != nil {
		_ = db.Close()
		t.Fatalf("take the exclusive lock: %v", err)
	}
	var once sync.Once
	var closeErr error
	release = func() error {
		once.Do(func() { closeErr = db.Close() })
		return closeErr
	}
	t.Cleanup(func() { _ = release() })
	return release
}

// stallWALIndex leaves the WAL index (the -shm) of the database at
// dbPath awaiting a rebuild, as a process that has just reset it leaves
// it, by zeroing the index header (two copies of the 48-byte
// WalIndexHdr). A connection that can write rebuilds the index at its
// next read; a read-only connection cannot, and its reads find the index
// unusable until one does. A Store must hold the database open, so the
// index is in use.
func stallWALIndex(t *testing.T, dbPath string) {
	t.Helper()
	f, err := os.OpenFile(dbPath+"-shm", os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open the WAL index: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(make([]byte, 96), 0); err != nil {
		t.Fatalf("zero the WAL index header: %v", err)
	}
}

// rebuildWALIndex has s read, which rebuilds a stalled WAL index.
func rebuildWALIndex(ctx context.Context, s *Store) error {
	var n int
	return s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master").Scan(&n)
}

// assertPlainReadFails fails unless a plain read-only connection (the
// driver's, without the store's retries) fails to read the database of
// stateDir with want: the contention the test relies on is really there.
func assertPlainReadFails(t *testing.T, stateDir string, want error) {
	t.Helper()
	db, err := sql.Open(DriverName, readOnlyDSN(config.DBPath(stateDir)))
	if err != nil {
		t.Fatalf("precondition: open read-only: %v", err)
	}
	defer func() { _ = db.Close() }()
	var v int
	err = db.QueryRowContext(context.Background(), "PRAGMA user_version").Scan(&v)
	if !errors.Is(err, want) {
		t.Fatalf("precondition: a plain read-only read = %v, want %v", err, want)
	}
}

// contentionSeed is what seedContention writes: the exact results the
// read-only accesses (readOnlyAccesses) must give.
type contentionSeed struct {
	Names    []string         // InstanceDataNames
	Latch    EnforcementLatch // ReadEnforcementLatch
	Poster   string           // a poster WithReadOnlyRecords finds
	LogRows  int              // query_log rows
	LogCells int              // non-NULL query_log cells, ScanLogTable's count
	Healths  int              // ListConnectorHealth rows
}

// contentionLogRows is how many query_log rows seedContention writes:
// enough that a scan returns many rows.
const contentionLogRows = 40

// seedContention writes, through s, one poster, the latch, one
// connector health row and contentionLogRows query_log rows, and
// returns what the read-only accesses must read back. The expected cell
// count is computed by SQL, column by column, not by ScanLogTable.
func seedContention(t *testing.T, s *Store) contentionSeed {
	t.Helper()
	ctx := context.Background()
	s.SetClock(func() time.Time { return time.Unix(1_700_000_000, 0) })
	latch, err := s.SetEnforcementLatch(ctx)
	if err != nil {
		t.Fatalf("SetEnforcementLatch: %v", err)
	}
	if _, err := s.EnsurePoster(ctx, csPoster); err != nil {
		t.Fatalf("EnsurePoster: %v", err)
	}
	if err := s.UpdateConnectorHealth(ctx, csInstance, HealthUpdate{State: "rate_limited"}); err != nil {
		t.Fatalf("UpdateConnectorHealth: %v", err)
	}
	for i := range contentionLogRows {
		if _, err := s.DB().ExecContext(ctx,
			`INSERT INTO query_log (request_id, timestamp, surface, text, k) VALUES (?, ?, 'cli', ?, ?)`,
			fmt.Sprintf("contention-%03d", i), 1_700_000_000+i, strings.Repeat("q", 200+i), i); err != nil {
			t.Fatalf("insert query_log: %v", err)
		}
	}

	rows, err := s.DB().QueryContext(ctx, "SELECT name FROM pragma_table_info('query_log')")
	if err != nil {
		t.Fatalf("query_log columns: %v", err)
	}
	var counts []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			t.Fatalf("query_log columns: %v", err)
		}
		counts = append(counts, `COUNT("`+col+`")`)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("query_log columns: %v", err)
	}
	var cells int
	if err := s.DB().QueryRowContext(ctx, "SELECT "+strings.Join(counts, " + ")+" FROM query_log").Scan(&cells); err != nil {
		t.Fatalf("count query_log cells: %v", err)
	}
	return contentionSeed{
		Names: []string{csInstance}, Latch: latch, Poster: csPoster,
		LogRows: contentionLogRows, LogCells: cells, Healths: 1,
	}
}

// walIndexContention creates the database of stateDir, seeds it
// (seedContention) and leaves its WAL index in a state no read-only
// read can use, which only a read-write connection ends. It checks that
// a plain read-only read fails on it (assertPlainReadFails) and returns
// the seed and end, which ends the contention and returns a Store open
// on the database until the test ends.
type walIndexContention func(t *testing.T, stateDir string) (want contentionSeed, end func() (*Store, error))

// stalledWALIndex is the walIndexContention of an index awaiting a
// rebuild (stallWALIndex), SQLITE_READONLY_RECOVERY to a read-only
// read. A Store holds the database open until the test ends; end has it
// read, which rebuilds the index (rebuildWALIndex), and returns it.
func stalledWALIndex(t *testing.T, stateDir string) (want contentionSeed, end func() (*Store, error)) {
	t.Helper()
	s := openSchemaStoreAt(t, stateDir)
	t.Cleanup(func() { _ = s.Close() })
	want = seedContention(t, s)
	stallWALIndex(t, s.Path())
	assertPlainReadFails(t, stateDir, sqlite3.READONLY_RECOVERY)
	return want, func() (*Store, error) { return s, rebuildWALIndex(context.Background(), s) }
}

// walIndexDMSByte is SQLite's dead man's switch: the byte of the WAL
// index (the -shm) every connection using the index holds a shared lock
// on.
const walIndexDMSByte = 128

// unsizedWALIndex is the walIndexContention of an index another
// process has opened but not yet sized, as it is between that process's
// open and its first read: the seeding Store is closed (its last
// connection removes the -wal and the -shm), then an empty -shm is
// created and a shared lock taken on its dead man's switch through a
// file description of its own (an OFD lock, as SQLite's are, so it holds
// against this process's connections too). A read-only connection finds
// the index empty and asks for its write lock, which it cannot take on
// its read-only file: the start of its read fails at once with
// SQLITE_IOERR_LOCK. The lock is held until end or the end of the test;
// end releases it and opens the database with Open, whose first read
// builds the index, and returns that Store.
func unsizedWALIndex(t *testing.T, stateDir string) (want contentionSeed, end func() (*Store, error)) {
	t.Helper()
	s := openSchemaStoreAt(t, stateDir)
	want = seedContention(t, s)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	shm, err := os.OpenFile(config.DBPath(stateDir)+"-shm", os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("create an empty WAL index: %v", err)
	}
	t.Cleanup(func() { _ = shm.Close() })
	dms := unix.Flock_t{Type: unix.F_RDLCK, Whence: io.SeekStart, Start: walIndexDMSByte, Len: 1}
	if err := unix.FcntlFlock(shm.Fd(), unix.F_OFD_SETLK, &dms); err != nil {
		t.Fatalf("lock the WAL index's dead man's switch: %v", err)
	}
	assertPlainReadFails(t, stateDir, sqlite3.IOERR_LOCK)
	return want, func() (*Store, error) {
		if err := shm.Close(); err != nil {
			return nil, err
		}
		s, err := Open(stateDir)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { _ = s.Close() })
		return s, nil
	}
}

// beginReadOnlyTx opens the database of stateDir with OpenReadOnly and
// begins a read-only transaction on one of its connections. Nothing is
// read: the transaction is deferred, so its first read starts it. The
// transaction is rolled back, if still open, and the connection and the
// Store closed, when the test ends.
func beginReadOnlyTx(t *testing.T, stateDir string) (*Store, *sql.Conn, *sql.Tx) {
	t.Helper()
	ctx := context.Background()
	ro, err := OpenReadOnly(stateDir)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	t.Cleanup(func() { _ = ro.Close() })
	c, err := ro.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("a read-only connection: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	tx, err := c.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return ro, c, tx
}

// contentionAccess is one access to the database of a state directory
// that checks its exact result against the seed.
type contentionAccess struct {
	name string
	run  func(ctx context.Context, stateDir string, want contentionSeed) error
}

// openAccess opens the database with Open and closes it.
var openAccess = contentionAccess{"Open", func(_ context.Context, stateDir string, _ contentionSeed) error {
	s, err := Open(stateDir)
	if err != nil {
		return err
	}
	return s.Close()
}}

// The read-only accesses, each checking its exact result. "OpenReadOnly
// reads" starts with a statement that loads the schema, so contention
// meets its prepare; the others start with the user_version read, so
// contention meets its first step.
var (
	instanceDataNamesAccess = contentionAccess{"InstanceDataNames", func(ctx context.Context, stateDir string, want contentionSeed) error {
		names, err := InstanceDataNames(ctx, stateDir)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(names, want.Names) {
			return fmt.Errorf("names = %v, want %v", names, want.Names)
		}
		return nil
	}}
	readEnforcementLatchAccess = contentionAccess{"ReadEnforcementLatch", func(ctx context.Context, stateDir string, want contentionSeed) error {
		latch, err := ReadEnforcementLatch(ctx, stateDir)
		if err != nil {
			return err
		}
		if latch.Set != want.Latch.Set || !latch.SetAt.Equal(want.Latch.SetAt) {
			return fmt.Errorf("latch = %+v, want %+v", latch, want.Latch)
		}
		return nil
	}}
	withReadOnlyRecordsAccess = contentionAccess{"WithReadOnlyRecords", func(ctx context.Context, stateDir string, want contentionSeed) error {
		return WithReadOnlyRecords(ctx, stateDir, func(ctx context.Context, r ReadOnlyRecords) error {
			p, err := r.GetPoster(ctx, want.Poster)
			if err != nil {
				return err
			}
			if p.ID != want.Poster {
				return fmt.Errorf("poster = %q, want %q", p.ID, want.Poster)
			}
			return nil
		})
	}}
	// A row scanned twice, or missed, changes the cell count by the
	// row's cells.
	scanLogTableAccess = contentionAccess{"ScanLogTable", func(ctx context.Context, stateDir string, want contentionSeed) error {
		cells := 0
		if err := ScanLogTable(ctx, stateDir, TableQueryLog, func([]byte) { cells++ }); err != nil {
			return err
		}
		if cells != want.LogCells {
			return fmt.Errorf("scanned %d cells, want %d", cells, want.LogCells)
		}
		return nil
	}}
	openReadOnlyAccess = contentionAccess{"OpenReadOnly reads", func(ctx context.Context, stateDir string, want contentionSeed) error {
		s, err := OpenReadOnly(stateDir)
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		healths, err := s.ListConnectorHealth(ctx)
		if err != nil {
			return err
		}
		if len(healths) != want.Healths {
			return fmt.Errorf("%d connector health rows, want %d", len(healths), want.Healths)
		}
		var rows int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM query_log").Scan(&rows); err != nil {
			return err
		}
		if rows != want.LogRows {
			return fmt.Errorf("%d query_log rows, want %d", rows, want.LogRows)
		}
		return s.Close()
	}}

	readOnlyAccesses = []contentionAccess{
		instanceDataNamesAccess, readEnforcementLatchAccess, withReadOnlyRecordsAccess,
		scanLogTableAccess, openReadOnlyAccess,
	}
)

// awaitRelease waits for the error a contention release sends on done.
func awaitRelease(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("end the contention: %v", err)
		}
	case <-time.After(contentionWaitLimit):
		t.Fatalf("the contention was not ended within %v", contentionWaitLimit)
	}
}

// TestOpen_WaitsOutAnotherConnectionsLock: Open starts while another
// connection holds the database file's lock, creating the database or
// holding an existing one, and must wait for the lock and then open and
// migrate the database, not fail at its first pragma.
func TestOpen_WaitsOutAnotherConnectionsLock(t *testing.T) {
	warmSQLite(t)
	cases := []struct {
		name     string
		existing bool
	}{
		{"new database another connection is creating", false},
		{"existing database another connection holds exclusively", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if tc.existing {
				if err := openSchemaStoreAt(t, dir).Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}
			release := holdDatabaseExclusive(t, config.DBPath(dir))
			released := make(chan error, 1)
			time.AfterFunc(contentionWindow, func() { released <- release() })

			s, err := Open(dir)
			if err != nil {
				t.Fatalf("Open while another connection held the database: %v", err)
			}
			defer func() { _ = s.Close() }()
			awaitRelease(t, released)
			if v := csUserVersion(t, s.DB()); v != latestMigrationVersion(t) {
				t.Fatalf("user_version = %d, want %d", v, latestMigrationVersion(t))
			}
		})
	}
}

// TestReadOnlyAccess_WaitsOutAWALIndexRebuild: every read-only access
// starts, at once, while the WAL index awaits a rebuild that only a
// writable connection can do, or while another process has it open but
// not yet sized, and must wait until a read-write connection builds it
// and then return its exact result.
func TestReadOnlyAccess_WaitsOutAWALIndexRebuild(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name       string
		contention walIndexContention
	}{
		{"WAL index awaits a rebuild", stalledWALIndex},
		{"WAL index not sized yet", unsizedWALIndex},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			want, end := tc.contention(t, dir)

			ended := make(chan error, 1)
			time.AfterFunc(contentionWindow, func() {
				_, err := end()
				ended <- err
			})
			errs := make([]error, len(readOnlyAccesses))
			var wg sync.WaitGroup
			for i, a := range readOnlyAccesses {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs[i] = a.run(ctx, dir, want)
				}()
			}
			wg.Wait()
			awaitRelease(t, ended)
			for i, a := range readOnlyAccesses {
				if errs[i] != nil {
					t.Errorf("%s, %s: %v", a.name, tc.name, errs[i])
				}
			}
		})
	}
}

// TestLockContention_FailsAfterBusyTimeoutGenuineErrorsAtOnce: contention
// that never ends (a lock held, or a WAL index never rebuilt) fails with
// its SQLite code after at least BusyTimeout, as busy_timeout itself
// would, and under twice it (the retries do not wait it out again); a
// file that is not a database is not retried. The cases run in
// parallel, so the test takes about BusyTimeout.
func TestLockContention_FailsAfterBusyTimeoutGenuineErrorsAtOnce(t *testing.T) {
	warmSQLite(t)
	ctx := context.Background()
	held := func(t *testing.T) (string, contentionSeed) {
		dir := t.TempDir()
		if err := openSchemaStoreAt(t, dir).Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		holdDatabaseExclusive(t, config.DBPath(dir))
		return dir, contentionSeed{}
	}
	stalled := func(t *testing.T) (string, contentionSeed) {
		dir := t.TempDir()
		want, _ := stalledWALIndex(t, dir)
		return dir, want
	}
	notADatabase := func(t *testing.T) (string, contentionSeed) {
		dir := t.TempDir()
		junk := make([]byte, 4096)
		copy(junk, "this file is not a database")
		if err := os.WriteFile(config.DBPath(dir), junk, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		return dir, contentionSeed{}
	}
	cases := []struct {
		name     string
		setup    func(t *testing.T) (string, contentionSeed)
		access   contentionAccess
		wantErr  error
		contends bool // the failure is contention, so it takes BusyTimeout
	}{
		{"Open, another connection holds the database", held, openAccess, sqlite3.BUSY, true},
		{"InstanceDataNames, another connection holds the database", held, instanceDataNamesAccess, sqlite3.BUSY, true},
		{"ReadEnforcementLatch, WAL index awaits a rebuild", stalled, readEnforcementLatchAccess, sqlite3.READONLY_RECOVERY, true},
		{"OpenReadOnly reads, WAL index awaits a rebuild", stalled, openReadOnlyAccess, sqlite3.READONLY_RECOVERY, true},
		{"Open, not a database", notADatabase, openAccess, sqlite3.NOTADB, false},
		{"InstanceDataNames, not a database", notADatabase, instanceDataNamesAccess, sqlite3.NOTADB, false},
		{"OpenReadOnly reads, not a database", notADatabase, openReadOnlyAccess, sqlite3.NOTADB, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir, want := tc.setup(t)
			start := time.Now()
			err := tc.access.run(ctx, dir, want)
			took := time.Since(start)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s = %v, want %v", tc.access.name, err, tc.wantErr)
			}
			if tc.contends && (took < BusyTimeout || took >= 2*BusyTimeout) {
				t.Errorf("%s failed after %v, want at least BusyTimeout (%v) and under twice it", tc.access.name, took, BusyTimeout)
			}
			if !tc.contends && took >= BusyTimeout {
				t.Errorf("%s failed after %v, want under BusyTimeout (%v): a genuine error is not retried", tc.access.name, took, BusyTimeout)
			}
		})
	}
}

// TestReadOnlyTransaction_WaitsOutContentionInItsSnapshot: a read-only
// transaction (beginReadOnlyTx) starts its first read, at once, while
// contention that leaves the transaction open is up, and must wait it
// out inside the transaction: the read returns its exact result, the
// transaction reads on in the snapshot that read started (a row
// committed after it is not seen, while a read outside the transaction
// sees it), and it is still open to roll back. The contention meets the
// read at its first step (a WAL index awaiting a rebuild, a read that
// needs no schema) or at its prepare (an index not sized yet, a read
// whose prepare loads the schema).
func TestReadOnlyTransaction_WaitsOutContentionInItsSnapshot(t *testing.T) {
	warmSQLite(t)
	ctx := context.Background()
	latest := latestMigrationVersion(t)
	const countLogRows = "SELECT COUNT(*) FROM query_log"
	cases := []struct {
		name       string
		contention walIndexContention
		firstRead  string
		firstWant  func(want contentionSeed) int
	}{
		{"WAL index awaits a rebuild, met at the first step", stalledWALIndex,
			"PRAGMA user_version", func(contentionSeed) int { return latest }},
		{"WAL index not sized yet, met at the prepare", unsizedWALIndex,
			countLogRows, func(want contentionSeed) int { return want.LogRows }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			want, end := tc.contention(t, dir)
			ro, _, tx := beginReadOnlyTx(t, dir)

			var writer *Store // set before ended is sent
			ended := make(chan error, 1)
			time.AfterFunc(contentionWindow, func() {
				var err error
				writer, err = end()
				ended <- err
			})
			var got int
			err := tx.QueryRowContext(ctx, tc.firstRead).Scan(&got)
			awaitRelease(t, ended)
			if err != nil {
				t.Fatalf("first read of the transaction, %s, while the contention was up: %v", tc.firstRead, err)
			}
			if w := tc.firstWant(want); got != w {
				t.Fatalf("%s = %d, want %d", tc.firstRead, got, w)
			}

			if _, err := writer.DB().ExecContext(ctx,
				`INSERT INTO query_log (request_id, timestamp, surface, text, k) VALUES ('after-the-first-read', 1, 'cli', 'q', 1)`); err != nil {
				t.Fatalf("commit a query_log row: %v", err)
			}
			var inside, outside int
			if err := tx.QueryRowContext(ctx, countLogRows).Scan(&inside); err != nil {
				t.Fatalf("count query_log rows in the transaction: %v", err)
			}
			if err := ro.DB().QueryRowContext(ctx, countLogRows).Scan(&outside); err != nil {
				t.Fatalf("count query_log rows outside the transaction: %v", err)
			}
			if inside != want.LogRows || outside != want.LogRows+1 {
				t.Errorf("after a commit the transaction read %d query_log rows and a read outside it %d, want %d and %d: "+
					"the transaction reads in the snapshot of its first read", inside, outside, want.LogRows, want.LogRows+1)
			}
			if err := tx.Rollback(); err != nil {
				t.Errorf("Rollback: %v, want the transaction still open", err)
			}
		})
	}
}

// TestReadOnlyTransaction_FailureThatEndedItIsReturnedAtOnce: a
// read-only transaction (beginReadOnlyTx) starts its first read, a read
// that needs no schema, while the WAL index is not sized yet
// (unsizedWALIndex). Its first step fails with SQLITE_IOERR_LOCK and
// SQLite rolls the transaction back on it, so the read tried again would
// run outside the transaction, in a snapshot of its own, while the
// caller reads as if inside it: the error must be returned at once, not
// waited out. The contention is up until the test ends, so a read tried
// again would fail with it too, after BusyTimeout.
func TestReadOnlyTransaction_FailureThatEndedItIsReturnedAtOnce(t *testing.T) {
	warmSQLite(t)
	dir := t.TempDir()
	unsizedWALIndex(t, dir)
	_, c, tx := beginReadOnlyTx(t, dir)

	start := time.Now()
	var v int
	err := tx.QueryRowContext(context.Background(), "PRAGMA user_version").Scan(&v)
	took := time.Since(start)
	if !errors.Is(err, sqlite3.IOERR_LOCK) {
		t.Fatalf("first read of the transaction = %v, want SQLITE_IOERR_LOCK", err)
	}
	var autocommit bool
	if err := c.Raw(func(dc any) error {
		sc, ok := dc.(sqlite3driver.Conn)
		if !ok {
			return driverTypeError(dc)
		}
		autocommit = sc.Raw().GetAutocommit()
		return nil
	}); err != nil {
		t.Fatalf("the transaction's driver connection: %v", err)
	}
	if !autocommit {
		t.Fatalf("precondition: the failed read left the transaction open, want SQLite to have rolled it back")
	}
	if took >= BusyTimeout {
		t.Errorf("the read failed after %v, want under BusyTimeout (%v): a failure that ended the transaction is not retried", took, BusyTimeout)
	}
}

// The stress test: stressGoroutines goroutines of this process and
// stressProcesses helper processes, each running one Open per open
// round and stressOpsPerWorker accesses per churn round. A round starts
// every worker at once, and the start of a round on a database no other
// connection holds is where parallel opens race hardest, so the
// existing database gets stressRounds short rounds of each phase rather
// than one long one. Sized so a run takes a second or two, or several
// under -race, where much of it is the helper processes compiling the
// SQLite module.
const (
	stressGoroutines   = 8
	stressProcesses    = 3
	stressRounds       = 16
	stressOpsPerWorker = 6 // one of each access

	// stressHelperEnv holds a helper process's worker number; only a
	// helper process has it set.
	stressHelperEnv = "STORE_STRESS_HELPER_WORKER"
	// stressHelperMarker starts every line a helper process reports on.
	stressHelperMarker = "store-stress-helper:"

	stressPhaseOpen  = "open"  // one Open and Close
	stressPhaseChurn = "churn" // stressOpsPerWorker accesses
)

// stressOrder starts a phase in a worker: the phase, the state
// directory of its database and, for the churn, the expected results.
type stressOrder struct {
	Phase    string
	StateDir string
	Want     contentionSeed
}

// stressAccesses are the accesses the churn phase cycles through.
var stressAccesses = append([]contentionAccess{openAccess}, readOnlyAccesses...)

// runStressOrder runs worker's share of a phase and returns its
// failures, one line each. The worker number staggers the workers over
// the accesses, so all of them run at once.
func runStressOrder(worker int, o stressOrder) []string {
	ctx := context.Background()
	if o.Phase == stressPhaseOpen {
		if err := openAccess.run(ctx, o.StateDir, o.Want); err != nil {
			return []string{fmt.Sprintf("worker %d: Open: %v", worker, err)}
		}
		return nil
	}
	var failures []string
	for i := range stressOpsPerWorker {
		a := stressAccesses[(worker+i)%len(stressAccesses)]
		if err := a.run(ctx, o.StateDir, o.Want); err != nil {
			failures = append(failures, fmt.Sprintf("worker %d: %s: %v", worker, a.name, err))
		}
	}
	return failures
}

// TestConcurrentOpenStressHelperProcess is the body of a helper process
// of TestConcurrentOpenStress, and does nothing when run as a test. It
// compiles the SQLite module, reports ready, then runs each order
// (stressOrder, one JSON line) as soon as it arrives on stdin and
// reports the order's failures, until stdin closes.
func TestConcurrentOpenStressHelperProcess(t *testing.T) {
	raw := os.Getenv(stressHelperEnv)
	if raw == "" {
		return
	}
	worker, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("helper worker number: %v", err)
	}
	warmSQLite(t)
	fmt.Println(stressHelperMarker, "ready")
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		var o stressOrder
		if err := json.Unmarshal(in.Bytes(), &o); err != nil {
			t.Fatalf("helper order: %v", err)
		}
		report, err := json.Marshal(runStressOrder(worker, o))
		if err != nil {
			t.Fatalf("helper report: %v", err)
		}
		fmt.Println(stressHelperMarker, o.Phase, string(report))
	}
}

// stressHelper is a running helper process.
type stressHelper struct {
	stdin  io.WriteCloser
	lines  chan string  // its report lines, marker removed
	exited chan error   // its exit, sent once and put back by each receiver
	mu     sync.Mutex   // guards output
	output bytes.Buffer // its other output, for failure messages
}

// startStressHelper starts the helper process of worker. It dies with
// this process (Pdeathsig), and at the end of the test its stdin is
// closed and it is killed if it has not exited within
// contentionWaitLimit.
func startStressHelper(t *testing.T, worker int) *stressHelper {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestConcurrentOpenStressHelperProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), stressHelperEnv+"="+strconv.Itoa(worker))
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	h := &stressHelper{lines: make(chan string, 4), exited: make(chan error, 1)}
	cmd.Stderr = (*lockedBuffer)(h)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("helper stdin: %v", err)
	}
	h.stdin = stdin
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("helper stdout: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start a helper process: %v", err)
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			if rest, ok := strings.CutPrefix(sc.Text(), stressHelperMarker+" "); ok {
				h.lines <- rest
			} else {
				_, _ = (*lockedBuffer)(h).Write([]byte(sc.Text() + "\n"))
			}
		}
		h.exited <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case err := <-h.exited:
			h.exited <- err
		case <-time.After(contentionWaitLimit):
			_ = cmd.Process.Kill()
		}
	})
	return h
}

// lockedBuffer is a helper's output buffer as an io.Writer, shared by
// its stderr and its stdout reader.
type lockedBuffer stressHelper

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.output.Write(p)
}

// failf fails the test with the helper's output appended.
func (h *stressHelper) failf(t *testing.T, format string, args ...any) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	t.Fatalf(format+"; its output:\n%s", append(args, h.output.String())...)
}

// next returns the helper's next report line, failing the test if none
// comes within contentionWaitLimit or the helper exits first.
func (h *stressHelper) next(t *testing.T, waitingFor string) string {
	t.Helper()
	select {
	case line := <-h.lines:
		return line
	case err := <-h.exited:
		h.exited <- err
		h.failf(t, "helper process exited (%v) while %s was awaited", err, waitingFor)
	case <-time.After(contentionWaitLimit):
		h.failf(t, "helper process sent no %s within %v", waitingFor, contentionWaitLimit)
	}
	return ""
}

// stressPhase gives o to every worker at once, the goroutines and the
// helper processes, and returns all their failures.
func stressPhase(t *testing.T, helpers []*stressHelper, o stressOrder) []string {
	t.Helper()
	order, err := json.Marshal(o)
	if err != nil {
		t.Fatalf("order: %v", err)
	}
	start := make(chan struct{})
	results := make(chan []string, stressGoroutines)
	for w := range stressGoroutines {
		go func() {
			<-start
			results <- runStressOrder(w, o)
		}()
	}
	for _, h := range helpers {
		if _, err := h.stdin.Write(append(order, '\n')); err != nil {
			t.Fatalf("start %s in a helper process: %v", o.Phase, err)
		}
	}
	close(start)

	var failures []string
	deadline := time.After(contentionWaitLimit)
	for range stressGoroutines {
		select {
		case f := <-results:
			failures = append(failures, f...)
		case <-deadline:
			t.Fatalf("%s: goroutines not done within %v", o.Phase, contentionWaitLimit)
		}
	}
	for _, h := range helpers {
		line := h.next(t, "the "+o.Phase+" report")
		phase, report, _ := strings.Cut(line, " ")
		var f []string
		if phase != o.Phase || json.Unmarshal([]byte(report), &f) != nil {
			h.failf(t, "helper process reported %q, want its %s report", line, o.Phase)
		}
		failures = append(failures, f...)
	}
	return failures
}

// commitWithoutPause starts s committing a 4 KiB row into stress_writes,
// one commit after another, and returns stop, which ends the commits and
// returns how many there were and the error that ended them early, if
// any. The end of the test stops them too.
func commitWithoutPause(t *testing.T, s *Store) (stop func() (commits int, err error)) {
	t.Helper()
	ctx := context.Background()
	type result struct {
		commits int
		err     error
	}
	quit := make(chan struct{})
	done := make(chan result, 1)
	go func() {
		var r result
		for {
			select {
			case <-quit:
				done <- r
				return
			default:
			}
			if _, err := s.DB().ExecContext(ctx, "INSERT INTO stress_writes (b) VALUES (randomblob(4096))"); err != nil {
				r.err = err
				done <- r
				return
			}
			r.commits++
		}
	}()
	var once sync.Once
	var r result
	stop = func() (int, error) {
		once.Do(func() {
			close(quit)
			select {
			case r = <-done:
			case <-time.After(contentionWaitLimit):
				r.err = fmt.Errorf("the commits did not stop within %v", contentionWaitLimit)
			}
		})
		return r.commits, r.err
	}
	t.Cleanup(func() { _, _ = stop() })
	return stop
}

// TestConcurrentOpenStress has stressGoroutines goroutines and
// stressProcesses processes use one database at the same moment, and
// every access must succeed with its exact result. In every phase but
// the last no other connection holds the database, as parallel CLI
// runs without a serve find it, so connections close it as its last
// (checkpointing it and removing its WAL) and open it as its first,
// over and over:
//   - all Open a database that does not exist yet, so they race to
//     create it, switch it to WAL and migrate it;
//   - stressRounds times, all Open the existing database at once;
//   - stressRounds times, each worker runs stressOpsPerWorker accesses
//     on it, cycling through Open and every read-only access;
//   - the same churn rounds again, while a Store of this process holds
//     the database and commits without pause.
func TestConcurrentOpenStress(t *testing.T) {
	ctx := context.Background()
	// The directories come before the helpers: cleanups run last first,
	// so the directories are removed only after the helper processes
	// have exited.
	freshDir := t.TempDir()
	existingDir := t.TempDir()
	// The helpers start before the seeding, so they compile the SQLite
	// module meanwhile.
	helpers := make([]*stressHelper, stressProcesses)
	for i := range helpers {
		helpers[i] = startStressHelper(t, stressGoroutines+i)
	}
	seeder := openSchemaStoreAt(t, existingDir)
	t.Cleanup(func() { _ = seeder.Close() })
	want := seedContention(t, seeder)
	if _, err := seeder.DB().ExecContext(ctx, "CREATE TABLE stress_writes (b BLOB)"); err != nil {
		t.Fatalf("create the writer's table: %v", err)
	}
	if err := seeder.Close(); err != nil {
		t.Fatalf("Close the seeding Store: %v", err)
	}
	for _, h := range helpers {
		if line := h.next(t, "ready"); line != "ready" {
			h.failf(t, "helper process sent %q, want ready", line)
		}
	}
	workers := stressGoroutines + stressProcesses

	if failures := stressPhase(t, helpers, stressOrder{Phase: stressPhaseOpen, StateDir: freshDir}); len(failures) > 0 {
		t.Errorf("%d of %d concurrent Opens of a new database failed:\n%s",
			len(failures), workers, strings.Join(failures, "\n"))
	}
	fresh := openSchemaStoreAt(t, freshDir)
	if v := csUserVersion(t, fresh.DB()); v != latestMigrationVersion(t) {
		t.Errorf("new database user_version = %d, want %d", v, latestMigrationVersion(t))
	}
	if err := fresh.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// rounds runs o stressRounds times, each round starting every worker
	// at once, and reports each round's failures out of perWorker
	// accesses a worker.
	rounds := func(o stressOrder, perWorker int, what string) {
		t.Helper()
		for round := range stressRounds {
			if failures := stressPhase(t, helpers, o); len(failures) > 0 {
				t.Errorf("round %d: %d of %d %s failed:\n%s",
					round+1, len(failures), workers*perWorker, what, strings.Join(failures, "\n"))
			}
		}
	}
	rounds(stressOrder{Phase: stressPhaseOpen, StateDir: existingDir}, 1,
		"concurrent Opens of an existing database no other connection held")
	churn := stressOrder{Phase: stressPhaseChurn, StateDir: existingDir, Want: want}
	rounds(churn, stressOpsPerWorker, "accesses to an existing database no other connection held")

	writer := openSchemaStoreAt(t, existingDir)
	t.Cleanup(func() { _ = writer.Close() })
	stopWriter := commitWithoutPause(t, writer)
	rounds(churn, stressOpsPerWorker, "accesses to an existing database while it was written")
	commits, err := stopWriter()
	if err != nil {
		t.Errorf("writer failed after %d commits: %v", commits, err)
	} else if commits == 0 {
		t.Errorf("writer committed nothing during the churn")
	}

	for _, h := range helpers {
		_ = h.stdin.Close()
		select {
		case err := <-h.exited:
			h.exited <- err
			if err != nil {
				h.failf(t, "helper process exited with %v", err)
			}
		case <-time.After(contentionWaitLimit):
			t.Fatalf("helper process did not exit within %v of its stdin closing", contentionWaitLimit)
		}
	}
}
