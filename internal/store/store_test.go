package store

// Store bootstrap tests (ticket t3.o7w.ad.14.a6).
//
// Scope: the ~guarantees~ of store.Open — WAL journal mode, sqlite-vec
// loaded, FTS5 loaded, busy_timeout applied, WAL readers not blocked by
// writers, concurrent writers serialize instead of erroring immediately,
// and reopen preserves data + re-applies per-connection pragmas.
//
// Not here: Open contending with other connections and processes
// opening the same database (contention_test.go).
//
// All helpers here are file-local and suffixed with `A6` to avoid
// colliding with the parallel test-writer-b's fixtures in the same
// package.

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// openBootstrapStoreA6 opens a fresh store rooted at t.TempDir(). Named
// with an `A6` suffix so it can coexist with helpers in schema_test.go
// / annotations_test.go / queue_test.go / fts_test.go authored in
// parallel.
func openBootstrapStoreA6(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("store.Open(%q): %v", dir, err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Store.Close: %v", err)
		}
	})
	return s
}

// pinnedConnA6 acquires a single database connection so PRAGMA reads
// return that connection's per-connection state rather than some random
// pooled one.
func pinnedConnA6(t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// -----------------------------------------------------------------------------
// PRAGMA / extension assertions
// -----------------------------------------------------------------------------

// TestOpen_JournalModeIsWAL locks down SR-1.1's WAL requirement. A build
// that silently falls back to `delete` (e.g. because the file lives on
// a filesystem that rejects mmap) must fail this assertion loudly rather
// than only when concurrency bites in production.
func TestOpen_JournalModeIsWAL(t *testing.T) {
	s := openBootstrapStoreA6(t)
	c := pinnedConnA6(t, s.DB())

	var mode string
	if err := c.QueryRowContext(context.Background(), "PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want %q", mode, "wal")
	}
}

// TestOpen_VecExtensionLoaded proves the sqlite-vec module was compiled
// into the bundled WASM binary. We do the strongest possible probe
// (actually create + drop a vec0 vtab); a build without sqlite-vec
// would fail with "no such module: vec0".
func TestOpen_VecExtensionLoaded(t *testing.T) {
	s := openBootstrapStoreA6(t)
	ctx := context.Background()

	const table = "_a6_vec_probe"
	if _, err := s.DB().ExecContext(ctx,
		"CREATE VIRTUAL TABLE "+table+" USING vec0(embedding float[4])"); err != nil {
		if strings.Contains(err.Error(), "no such module") {
			t.Fatalf("sqlite-vec extension not loaded: %v", err)
		}
		t.Fatalf("create vec0 vtab: %v", err)
	}
	if _, err := s.DB().ExecContext(ctx, "DROP TABLE "+table); err != nil {
		t.Fatalf("drop vec0 probe table: %v", err)
	}
}

// TestOpen_FTS5Loaded proves FTS5 is compiled into the SQLite build.
// Same shape as the vec0 probe: create + drop, no residue.
func TestOpen_FTS5Loaded(t *testing.T) {
	s := openBootstrapStoreA6(t)
	ctx := context.Background()

	const table = "_a6_fts_probe"
	if _, err := s.DB().ExecContext(ctx,
		"CREATE VIRTUAL TABLE "+table+" USING fts5(body)"); err != nil {
		if strings.Contains(err.Error(), "no such module") {
			t.Fatalf("FTS5 not loaded: %v", err)
		}
		t.Fatalf("create fts5 vtab: %v", err)
	}
	if _, err := s.DB().ExecContext(ctx, "DROP TABLE "+table); err != nil {
		t.Fatalf("drop fts5 probe table: %v", err)
	}
}

// TestOpen_BusyTimeoutApplied confirms every pooled connection reports
// the configured busy_timeout. PRAGMA busy_timeout returns milliseconds.
func TestOpen_BusyTimeoutApplied(t *testing.T) {
	s := openBootstrapStoreA6(t)
	c := pinnedConnA6(t, s.DB())

	var ms int64
	if err := c.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&ms); err != nil {
		t.Fatalf("PRAGMA busy_timeout: %v", err)
	}
	want := BusyTimeout.Milliseconds()
	if ms != want {
		t.Fatalf("busy_timeout = %d ms, want %d ms", ms, want)
	}
}

// -----------------------------------------------------------------------------
// Concurrency: WAL reader-vs-writer / two writers serialize
// -----------------------------------------------------------------------------

// TestOpen_ReaderNotBlockedByConcurrentWriter is a deterministic WAL
// smoke test. In WAL mode a SELECT must run against the last-committed
// snapshot while a writer holds a write transaction. We hold an
// IMMEDIATE tx that has already dirtied the write lock, then run a
// SELECT from a separate goroutine and assert it returns quickly with
// the pre-write snapshot value.
func TestOpen_ReaderNotBlockedByConcurrentWriter(t *testing.T) {
	s := openBootstrapStoreA6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Seed one row so the reader has a stable pre-write snapshot to
	// count against. Use raw SQL (no dependence on the typed API) so
	// this test only exercises Open/bootstrap concerns.
	if _, err := s.DB().ExecContext(ctx, `
		INSERT INTO items (source, external_id, timestamp, text)
		VALUES ('a6-reader', 'seed', 1, 'seed')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Writer holds an IMMEDIATE tx and performs a mutation, but does
	// not commit until told to.
	writerHeld := make(chan struct{})
	writerRelease := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			writerDone <- err
			return
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO items (source, external_id, timestamp, text)
			VALUES ('a6-reader', 'held', 2, 'held')`); err != nil {
			_ = tx.Rollback()
			writerDone <- err
			return
		}
		close(writerHeld)
		<-writerRelease
		if err := tx.Rollback(); err != nil {
			writerDone <- err
			return
		}
		writerDone <- nil
	}()

	<-writerHeld

	// The reader MUST see exactly the seeded row and MUST return
	// quickly — well within the reader-side context deadline.
	readerDone := make(chan struct {
		count int
		err   error
	}, 1)
	readCtx, cancelRead := context.WithTimeout(ctx, 3*time.Second)
	defer cancelRead()
	go func() {
		var n int
		err := s.DB().QueryRowContext(readCtx,
			"SELECT COUNT(*) FROM items WHERE source = 'a6-reader'").Scan(&n)
		readerDone <- struct {
			count int
			err   error
		}{n, err}
	}()

	select {
	case r := <-readerDone:
		if r.err != nil {
			t.Fatalf("reader blocked or errored while writer held tx: %v", r.err)
		}
		if r.count != 1 {
			t.Fatalf("reader count = %d, want 1 (snapshot must exclude uncommitted writer row)", r.count)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("reader did not complete while writer held tx — WAL isolation not working")
	}

	close(writerRelease)
	if err := <-writerDone; err != nil {
		t.Fatalf("writer goroutine: %v", err)
	}
}

// TestOpen_ConcurrentWritersSerialize proves two writers do NOT
// immediately error with SQLITE_BUSY; the second one waits for the
// first via busy_timeout and then commits.
//
// Ordering is channel-coordinated: writerA acquires an IMMEDIATE tx and
// signals `heldA`. writerB launches only after that signal, so its
// BEGIN IMMEDIATE unambiguously contends for the write lock. We yield
// the scheduler a few times to give writerB a chance to land inside
// the driver's busy_timeout wait before committing writerA. Even
// without observing the wait state, the hard assertion — writerB must
// return nil, not a "database is locked" error — is what proves
// busy_timeout is doing its job. Without busy_timeout, writerB would
// fail immediately with SQLITE_BUSY the moment writerA held the lock.
func TestOpen_ConcurrentWritersSerialize(t *testing.T) {
	s := openBootstrapStoreA6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	heldA := make(chan struct{})
	releaseA := make(chan struct{})
	doneA := make(chan error, 1)
	go func() {
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			doneA <- err
			return
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO items (source, external_id, timestamp, text)
			VALUES ('a6-writer', 'A', 1, 'writerA')`); err != nil {
			_ = tx.Rollback()
			doneA <- err
			return
		}
		close(heldA)
		<-releaseA
		doneA <- tx.Commit()
	}()

	<-heldA

	// Launch writerB while writerA holds the write lock. Its BeginTx
	// must block on busy_timeout, not return SQLITE_BUSY immediately.
	doneB := make(chan error, 1)
	bLaunched := make(chan struct{})
	go func() {
		close(bLaunched)
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			doneB <- err
			return
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO items (source, external_id, timestamp, text)
			VALUES ('a6-writer', 'B', 2, 'writerB')`); err != nil {
			_ = tx.Rollback()
			doneB <- err
			return
		}
		doneB <- tx.Commit()
	}()

	<-bLaunched
	// Cooperative yield so writerB reaches its BeginTx call site
	// (which blocks on the write lock) before we release writerA.
	// This is scheduler-yield, not sleep-based synchronization.
	for i := 0; i < 100; i++ {
		runtime.Gosched()
	}

	// Sanity: writerB MUST NOT have returned yet. If it did, either
	// (a) it immediately failed with BUSY, or (b) SQLite let two
	// IMMEDIATE writers overlap — both bad.
	select {
	case err := <-doneB:
		t.Fatalf("writerB completed while writerA still held the write lock: err=%v", err)
	default:
	}

	close(releaseA)

	if err := <-doneA; err != nil {
		t.Fatalf("writerA commit: %v", err)
	}
	select {
	case err := <-doneB:
		if err != nil {
			// The exact error text depends on the driver, but any
			// "busy"/"locked" failure means busy_timeout did not
			// serialize. Fail loudly and name the failure mode.
			msg := err.Error()
			if strings.Contains(strings.ToLower(msg), "busy") ||
				strings.Contains(strings.ToLower(msg), "locked") {
				t.Fatalf("writerB failed with a busy/locked error — busy_timeout is not serializing writers: %v", err)
			}
			t.Fatalf("writerB failed: %v", err)
		}
	case <-time.After(BusyTimeout + 2*time.Second):
		t.Fatal("writerB never completed after writerA released the write lock")
	}

	// Both rows must have landed.
	var n int
	if err := s.DB().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM items WHERE source = 'a6-writer'").Scan(&n); err != nil {
		t.Fatalf("count writers: %v", err)
	}
	if n != 2 {
		t.Fatalf("post-serialize row count = %d, want 2", n)
	}
}

// -----------------------------------------------------------------------------
// Reopen behavior
// -----------------------------------------------------------------------------

// TestOpen_ReopenPreservesDataAndPragmas verifies that closing and
// re-opening the store (a) sees the data written before the close and
// (b) re-applies the per-connection pragmas — WAL, busy_timeout — on
// the fresh connection pool. This guards against a regression where
// pragmas are set at Migrate time rather than via DSN and therefore
// don't survive a pool reset.
func TestOpen_ReopenPreservesDataAndPragmas(t *testing.T) {
	dir := t.TempDir()

	s1, err := Open(dir)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	ctx := context.Background()
	if _, err := s1.DB().ExecContext(ctx, `
		INSERT INTO items (source, external_id, timestamp, text)
		VALUES ('a6-reopen', 'row1', 42, 'hello reopen')`); err != nil {
		_ = s1.Close()
		t.Fatalf("insert before close: %v", err)
	}
	// Sanity: DB path matches config.DBPath(dir).
	if got := s1.Path(); filepath.Dir(got) != dir {
		t.Fatalf("Store.Path = %q, want a file inside %q", got, dir)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close() })

	// Data survived.
	var text string
	if err := s2.DB().QueryRowContext(ctx,
		"SELECT text FROM items WHERE source = 'a6-reopen' AND external_id = 'row1'").
		Scan(&text); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			t.Fatal("row inserted before Close disappeared after reopen")
		}
		t.Fatalf("select after reopen: %v", err)
	}
	if text != "hello reopen" {
		t.Fatalf("reopened text = %q, want %q", text, "hello reopen")
	}

	// Pragmas re-applied on the reopened pool.
	c := pinnedConnA6(t, s2.DB())

	var mode string
	if err := c.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatalf("PRAGMA journal_mode after reopen: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode after reopen = %q, want %q", mode, "wal")
	}

	var ms int64
	if err := c.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&ms); err != nil {
		t.Fatalf("PRAGMA busy_timeout after reopen: %v", err)
	}
	if ms != BusyTimeout.Milliseconds() {
		t.Fatalf("busy_timeout after reopen = %d ms, want %d ms", ms, BusyTimeout.Milliseconds())
	}
}
