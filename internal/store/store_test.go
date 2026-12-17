package store

// Store bootstrap tests.
//
// Scope: the ~guarantees~ of store.Open — WAL journal mode, sqlite-vec
// loaded, FTS5 loaded, busy_timeout applied, WAL readers not blocked by
// writers, concurrent writers serialize instead of erroring immediately,
// reopen preserves data + re-applies per-connection pragmas, and Close
// waits for cancelled transactions to release their connections and lets the
// last connection checkpoint its WAL after an interrupted operation.
//
// Not here: Open contending with other connections and processes
// opening the same database (contention_test.go).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// openBootstrapStore opens a fresh store rooted at t.TempDir().
func openBootstrapStore(t *testing.T) *Store {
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

func TestTopicTiming_DurationBoundaries(t *testing.T) {
	for _, fallback := range []time.Duration{TopicBatchSpacing, topicRetryInitialDelay} {
		t.Run(fallback.String(), func(t *testing.T) {
			for _, tc := range []struct {
				name, raw string
				want      time.Duration
			}{
				{"empty", "", fallback},
				{"malformed", "invalid", fallback},
				{"fraction", "1.5", fallback},
				{"duration syntax", "1ms", fallback},
				{"whitespace", " 1", fallback},
				{"zero", "0", fallback},
				{"negative", "-1", fallback},
				{"integer overflow", "9223372036854775808", fallback},
				{"duration overflow", "9223372036854775807", fallback},
				{"above default", strconv.FormatInt(fallback.Milliseconds()+1, 10), fallback},
				{"default boundary", strconv.FormatInt(fallback.Milliseconds(), 10), fallback},
				{"minimum", "1", time.Millisecond},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := topicDurationMS(tc.raw, fallback)
					if fallback == TopicBatchSpacing {
						got = ResolveTopicBatchSpacing(tc.raw)
					}
					if got != tc.want {
						t.Fatalf("duration=%s want %s", got, tc.want)
					}
				})
			}
		})
	}
}

func TestTopicTiming_OpenCaptureAndReadOnlyIgnore(t *testing.T) {
	spacing, retry := TopicBatchSpacing/2, topicRetryInitialDelay/2
	t.Setenv(TopicBatchSpacingEnvVar, strconv.FormatInt(spacing.Milliseconds(), 10))
	t.Setenv(TopicRetryInitialEnvVar, strconv.FormatInt(retry.Milliseconds(), 10))
	s := openBootstrapStore(t)
	t.Setenv(TopicBatchSpacingEnvVar, "1")
	t.Setenv(TopicRetryInitialEnvVar, "1")
	if s.batchSpacing() != spacing || s.topicRetryInitial != retry {
		t.Fatalf("open did not capture timing: spacing=%s retry=%s", s.batchSpacing(), s.topicRetryInitial)
	}
	for _, tc := range []struct {
		name string
		open func(string) (*Store, error)
	}{
		{"read only", OpenReadOnly},
		{"existing read only", func(dir string) (*Store, error) { return OpenExistingReadOnly(t.Context(), dir) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ro, err := tc.open(filepath.Dir(s.Path()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := ro.Close(); err != nil {
					t.Error(err)
				}
			})
			if ro.topicBatchSpacing != 0 || ro.topicRetryInitial != 0 || ro.batchSpacing() != TopicBatchSpacing {
				t.Fatalf("read-only open captured overrides: spacing=%s retry=%s", ro.topicBatchSpacing, ro.topicRetryInitial)
			}
		})
	}
}

// pinnedBootstrapConn acquires a single database connection so PRAGMA reads
// return that connection's per-connection state rather than some random
// pooled one.
func pinnedBootstrapConn(t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// holdCancelledRollback forces database/sql's cancellation goroutine to own
// rollback, but holds the real SQLite connection until release. Use in synctest.
func holdCancelledRollback(ctx context.Context, db *sql.DB, readOnly bool) (release func(), err error) {
	db.SetMaxOpenConns(1)
	entered, resume := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(resume) })
	defer func() {
		if err != nil {
			release()
			synctest.Wait()
		}
	}()
	var signal sync.Once
	setupCtx, cancelSetup := context.WithTimeout(ctx, time.Minute)
	defer cancelSetup()
	conn, err := db.Conn(setupCtx)
	if err != nil {
		return release, fmt.Errorf("acquire rollback connection: %w", err)
	}
	err = conn.Raw(func(dc any) error {
		return dc.(sqlite3driver.Conn).Raw().SetAuthorizer(func(action sqlite3.AuthorizerActionCode, operation, _, _, _ string) sqlite3.AuthorizerReturnCode {
			if action == sqlite3.AUTH_TRANSACTION && operation == "ROLLBACK" {
				signal.Do(func() { close(entered) })
				<-resume
			}
			return sqlite3.AUTH_OK
		})
	})
	if closeErr := conn.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return release, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly})
	if err != nil {
		return release, err
	}
	if !readOnly {
		if _, err = tx.ExecContext(ctx, `INSERT INTO items (source, external_id, timestamp, text)
			VALUES ('bootstrap-close', 'held', 1, 'rollback')`); err != nil {
			return release, err
		}
	}
	cancel()
	<-entered
	if err := tx.Rollback(); !errors.Is(err, sql.ErrTxDone) {
		return release, fmt.Errorf("Rollback = %v, want ErrTxDone while SQLite rollback is held", err)
	}
	return release, nil
}

func TestStoreClose_WaitsForCancelledRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openBootstrapStore(t)
		release, err := holdCancelledRollback(t.Context(), s.DB(), false)
		defer func() { release(); synctest.Wait() }()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(s.Path() + "-wal"); err != nil {
			t.Fatalf("premise: WAL missing while transaction is open: %v", err)
		}
		type result struct {
			err, walErr error
			open        int
		}
		closed := make(chan result, 1)
		go func() {
			var got result
			defer func() { closed <- got }()
			got.err = s.Close()
			got.open = s.DB().Stats().OpenConnections
			_, got.walErr = os.Stat(s.Path() + "-wal")
		}()
		synctest.Wait()
		select {
		case got := <-closed:
			t.Fatalf("Close returned before rollback completed: err=%v OpenConnections=%d WAL stat=%v", got.err, got.open, got.walErr)
		default:
		}
		release()
		got := <-closed
		if got.err != nil || got.open != 0 || !errors.Is(got.walErr, fs.ErrNotExist) {
			t.Fatalf("after Close: err=%v OpenConnections=%d WAL stat=%v; want nil, 0, not exist", got.err, got.open, got.walErr)
		}
	})
}

func TestStoreClose_CheckpointsAfterInterrupt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interrupted int
		evict       bool
	}{
		{name: "interrupted first", interrupted: 0},
		{name: "interrupted last", interrupted: 1},
		{name: "evict interrupted last", interrupted: 1, evict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openBootstrapStore(t)
			conns := []*sql.Conn{
				pinnedBootstrapConn(t, s.DB()),
				pinnedBootstrapConn(t, s.DB()),
			}
			// Leave a real SQLite interrupt on one idle connection, as the
			// driver's cancelled operation does. SetInterrupt restores the
			// Go context but SQLite clears its flag only on the next SQL call.
			err := conns[tc.interrupted].Raw(func(dc any) error {
				raw := dc.(sqlite3driver.Conn).Raw()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				old := raw.SetInterrupt(ctx)
				defer raw.SetInterrupt(old)
				cancel()
				if err := raw.Exec(`SELECT 1`); !errors.Is(err, sqlite3.INTERRUPT) {
					return fmt.Errorf("cancelled SQL returned %v, want SQLITE_INTERRUPT", err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			// database/sql closes its idle connections in return order. The
			// first cannot checkpoint while the second still holds its lock.
			for _, conn := range conns {
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if got := s.DB().Stats(); got.OpenConnections != 2 || got.Idle != 2 {
				t.Fatalf("premise: pool stats = %+v, want two idle connections", got)
			}
			if _, err := os.Stat(s.Path() + "-wal"); err != nil {
				t.Fatalf("premise: WAL missing before close: %v", err)
			}
			if tc.evict {
				s.DB().SetMaxIdleConns(0)
			} else if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if open := s.DB().Stats().OpenConnections; open != 0 {
				t.Fatalf("Close left %d connections open", open)
			}
			if _, err := os.Stat(s.Path() + "-wal"); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("Close left the WAL after every connection closed: %v", err)
			}
		})
	}
}

// -----------------------------------------------------------------------------
// PRAGMA / extension assertions
// -----------------------------------------------------------------------------

// TestOpen_JournalModeIsWAL locks down the WAL requirement. A build
// that silently falls back to `delete` (e.g. because the file lives on
// a filesystem that rejects mmap) must fail this assertion loudly rather
// than only when concurrency bites in production.
func TestOpen_JournalModeIsWAL(t *testing.T) {
	s := openBootstrapStore(t)
	c := pinnedBootstrapConn(t, s.DB())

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
	s := openBootstrapStore(t)
	ctx := context.Background()

	const table = "_bootstrap_vec_probe"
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
	s := openBootstrapStore(t)
	ctx := context.Background()

	const table = "_bootstrap_fts_probe"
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
	s := openBootstrapStore(t)
	c := pinnedBootstrapConn(t, s.DB())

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
// SELECT from a separate goroutine and assert it completes with the
// pre-write snapshot value before releasing the writer.
func TestOpen_ReaderNotBlockedByConcurrentWriter(t *testing.T) {
	s := openBootstrapStore(t)
	// One generous backstop covers setup and the read; the writer must
	// remain alive for the entire snapshot assertion.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	// Seed one row so the reader has a stable pre-write snapshot to
	// count against. Use raw SQL (no dependence on the typed API) so
	// this test only exercises Open/bootstrap concerns.
	if _, err := s.DB().ExecContext(ctx, `
		INSERT INTO items (source, external_id, timestamp, text)
		VALUES ('bootstrap-reader', 'seed', 1, 'seed')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Hold the writer in this goroutine so it cannot be released before
	// the reader finishes. BeginTx uses the store's IMMEDIATE transaction.
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	var workers sync.WaitGroup
	defer func() {
		// On every failure, cancel the read, release the transaction and
		// join the reader before the store's cleanup closes the pool.
		cancel()
		_ = tx.Rollback()
		workers.Wait()
	}()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO items (source, external_id, timestamp, text)
		VALUES ('bootstrap-reader', 'held', 2, 'held')`); err != nil {
		t.Fatalf("writer insert: %v", err)
	}

	// The reader MUST see exactly the seeded row and MUST complete while
	// the writer still holds its uncommitted row.
	readerDone := make(chan struct {
		count int
		err   error
	}, 1)
	workers.Go(func() {
		var n int
		err := s.DB().QueryRowContext(ctx,
			"SELECT COUNT(*) FROM items WHERE source = 'bootstrap-reader'").Scan(&n)
		readerDone <- struct {
			count int
			err   error
		}{n, err}
	})

	select {
	case r := <-readerDone:
		if r.err != nil {
			t.Fatalf("reader blocked or errored while writer held tx: %v", r.err)
		}
		if r.count != 1 {
			t.Fatalf("reader count = %d, want 1 (snapshot must exclude uncommitted writer row)", r.count)
		}
	case <-ctx.Done():
		t.Fatalf("reader did not complete while writer held tx: %v", ctx.Err())
	}

	// A cancelled transaction may have rolled back behind our back. A
	// successful rollback proves it stayed open through the reader check.
	if err := tx.Rollback(); err != nil {
		t.Fatalf("release writer after reader completed: %v", err)
	}
}

// busyWaitingIn reports whether a goroutine running a closure of the
// test named test (a t.Name(); only its top-level function counts) is
// inside busy_timeout's wait. go-sqlite3 v0.20.0 runs that wait in its Go
// host function timeoutCallback, so the frame is on the waiting
// goroutine's stack.
func busyWaitingIn(test string) bool {
	test, _, _ = strings.Cut(test, "/")
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "github.com/ncruces/go-sqlite3.timeoutCallback(") &&
			strings.Contains(g, "."+test+".") {
			return true
		}
	}
	return false
}

// TestOpen_ConcurrentWritersSerialize proves two writers do NOT
// immediately error with SQLITE_BUSY; the second one waits for the
// first via busy_timeout and then commits.
//
// writerA takes the write lock and holds it; writerB starts only then,
// and writerA is released only once writerB is seen inside busy_timeout's
// wait (busyWaitingIn). It runs in a synctest bubble, so busy_timeout
// passes on fake time and a loaded host cannot use it up. Without
// busy_timeout, writerB would fail at once with SQLITE_BUSY.
func TestOpen_ConcurrentWritersSerialize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openBootstrapStore(t)
		// On failure too: a goroutine left blocked keeps the bubble from
		// exiting, so writers are cancelled and writerA is released.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		heldA := make(chan struct{})
		releaseA := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseA) })
		defer release()
		doneA := make(chan error, 1)
		go func() {
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				doneA <- err
				return
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO items (source, external_id, timestamp, text)
				VALUES ('bootstrap-writer', 'A', 1, 'writerA')`); err != nil {
				_ = tx.Rollback()
				doneA <- err
				return
			}
			close(heldA)
			<-releaseA
			doneA <- tx.Commit()
		}()

		select {
		case <-heldA:
		case err := <-doneA:
			t.Fatalf("writerA could not take the write lock: %v", err)
		}

		// Launch writerB while writerA holds the write lock. Its BeginTx
		// must block on busy_timeout, not return SQLITE_BUSY immediately.
		doneB := make(chan error, 1)
		go func() {
			tx, err := s.DB().BeginTx(ctx, nil)
			if err != nil {
				doneB <- err
				return
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO items (source, external_id, timestamp, text)
				VALUES ('bootstrap-writer', 'B', 2, 'writerB')`); err != nil {
				_ = tx.Rollback()
				doneB <- err
				return
			}
			doneB <- tx.Commit()
		}()

		// If writerB returns first, it either failed with BUSY or SQLite let
		// two IMMEDIATE writers overlap — both bad. Between busy_timeout's
		// waits writerB also sleeps in the VFS's blocking-lock retry
		// (SQLITE_ENABLE_SETLK_TIMEOUT), so fake time is stepped until it is
		// seen in timeoutCallback; busy_timeout running out ends the loop.
		// The deadline catches writerB never reaching SQLite at all.
		const backstop = time.Minute
		deadline := time.Now().Add(backstop)
		for {
			synctest.Wait()
			select {
			case err := <-doneB:
				t.Fatalf("writerB completed while writerA still held the write lock, before it was seen waiting in busy_timeout: err=%v", err)
			default:
			}
			if busyWaitingIn(t.Name()) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("writerB not seen waiting in busy_timeout (go-sqlite3 timeoutCallback) within %v of bubble time", backstop)
			}
			time.Sleep(time.Millisecond)
		}

		release()

		if err := <-doneA; err != nil {
			t.Fatalf("writerA commit: %v", err)
		}
		if err := <-doneB; err != nil {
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

		// Both rows must have landed.
		var n int
		if err := s.DB().QueryRowContext(ctx,
			"SELECT COUNT(*) FROM items WHERE source = 'bootstrap-writer'").Scan(&n); err != nil {
			t.Fatalf("count writers: %v", err)
		}
		if n != 2 {
			t.Fatalf("post-serialize row count = %d, want 2", n)
		}
	})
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
		VALUES ('bootstrap-reopen', 'row1', 42, 'hello reopen')`); err != nil {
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
		"SELECT text FROM items WHERE source = 'bootstrap-reopen' AND external_id = 'row1'").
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
	c := pinnedBootstrapConn(t, s2.DB())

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
