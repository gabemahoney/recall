// Package store owns the SQLite database that backs the recall service.
// Everything persistent — canonical items, chunks, annotations,
// pending work — lives in one file inside the state directory. Callers in
// internal/core reach persistence through the typed API in this package;
// nothing under cmd/ may import it directly.
//
// # Driver choice
//
// We use github.com/ncruces/go-sqlite3 (pure-Go, WebAssembly-hosted
// SQLite via wazero) paired with the /ncruces variant of
// github.com/asg017/sqlite-vec-go-bindings. internal/sqlitewasm rebuilds
// that same SQLite WASM bundle with a source fix for repeated hash-table
// rebuilding during schema initialization. It includes sqlite-vec and
// FTS5, so extension loading is compile-time rather than a runtime
// dlopen — an outright win on a pod that must remain buildable without
// cgo (recall ships as a static binary and gcc-free CI is a soft goal).
//
// A quick spike ruled out the mattn/go-sqlite3 (+cgo sqlite-vec) combo —
// it works but drags cgo, and it introduced no capability we needed.
// modernc.org/sqlite has no upstream sqlite-vec binding and would require
// a bespoke extension registration path, so it was skipped.
//
// # Version pinning
//
// ncruces exports the host-side WASM ABI; sqlite-vec ships a WASM binary
// built against a specific host revision. Mismatched versions fail loudly
// at Open with "signature mismatch" or "feature disabled" errors — the
// pinned pair below (ncruces v0.20.0 + sqlite-vec-go-bindings v0.1.6)
// was validated together; do not bump one without the other.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ncruces/go-sqlite3"

	// The blank import registers a database/sql driver named "sqlite3"
	// and provides the WASM host wired to wazero.
	_ "github.com/ncruces/go-sqlite3/driver"

	"github.com/gabemahoney/recall/internal/config"

	// Select the source-patched sqlite-vec bundle before opening the driver.
	_ "github.com/gabemahoney/recall/internal/sqlitewasm"
)

// BusyTimeout is the SQLite `busy_timeout` applied to every connection.
// Writers must wait on the write lock rather than fail
// immediately when another writer holds it. Five seconds is generous for
// interactive CLI use while still surfacing genuine deadlock quickly.
const BusyTimeout = 5 * time.Second

// DriverName is the database/sql driver name registered by the ncruces
// import above.
const DriverName = "sqlite3"

// Store is the opened database handle plus its resolved DB path. The
// concrete *sql.DB is safe for concurrent use; higher layers get their
// serialization from SQLite's write lock plus BusyTimeout.
type Store struct {
	readOnly bool
	db       *sql.DB
	dbPath   string

	// clock is the optional injectable time source for write paths that
	// stamp rows (annotations attached-at today; the broader
	// clock-of-record contract can extend here without churn). Nil means
	// use time.Now UTC. See SetClock and Store.now.
	clock Clock

	// sleeper waits for the Topic batch-spacing runner (topic_spacing.go);
	// nil means a real timer. It sits beside clock so a test that fakes
	// the clock can fake the wait too. See Store.sleep.
	sleeper sleepFunc

	// txObserver is the in-process observer of Topic transaction records,
	// nil when none is installed (topic_txrecord.go). txLog is the
	// RECALL_TOPIC_TX_LOG file sink, nil when the seam is off.
	txObserver atomic.Pointer[TopicTxObserver]
	txLog      *topicTxLog

	// Subscription changes serialize with one another; committed writers
	// only load an immutable snapshot and make non-blocking channel sends.
	topicWriteMu sync.Mutex
	topicWrites  atomic.Pointer[topicWriteSubscribers]

	// leaseTTL is the owner lease period RECALL_TOPIC_LEASE_TTL_MS set at
	// Open; zero means the default (topic_lease.go).
	leaseTTL time.Duration

	// Test-only duration overrides, captured at writable Open. Zero keeps
	// the production defaults; read-only handles never read these seams.
	topicBatchSpacing time.Duration
	topicRetryInitial time.Duration
}

// Clock is the time source used by write paths that need attached-at,
// enqueued-at, and similar timestamps. Injecting a Clock is the minimal
// convention established here; the annotation write path was merely the
// first surface that had to be deterministic under test. Pending-enqueue
// now also routes through this injectable clock — enqueuePendingTx stamps
// its zero-value fallback via s.now() rather than reaching for time.Now
// directly. Topic batch spacing (topic_spacing.go) is another consumer:
// the recorded batch end, the comparison with it and the wait it
// computes are all on this clock, and the Topic transaction record's
// times too. Topic owner-lease expiry (topic_lease.go) is a third: the
// expiry a take or renewal records and every comparison with it use this
// clock. Broader adoption (routing every timestamp through this
// clock) continues as callers need it.
type Clock func() time.Time

// SetClock installs a deterministic time source on this Store. Passing
// nil restores the default (time.Now UTC). Callers must not swap clocks
// concurrently with an in-flight write.
func (s *Store) SetClock(c Clock) { s.clock = c }

// now returns the current time via the injected Clock (UTC-normalised)
// or time.Now UTC when no clock has been installed. Kept on *Store so
// the write API stays clock-injection-aware without every method having
// to accept a clock argument.
func (s *Store) now() time.Time {
	if s.clock != nil {
		return s.clock().UTC()
	}
	return time.Now().UTC()
}

// DB returns the underlying *sql.DB. Exposed so migrations and typed
// helpers in this package can share one handle; not intended for use
// outside internal/store.
func (s *Store) DB() *sql.DB { return s.db }

// Path returns the SQLite file path this Store was opened against.
func (s *Store) Path() string { return s.dbPath }

// Close releases the RECALL_TOPIC_TX_LOG file, if the seam opened one,
// closes the database handle, and waits up to five more seconds for its
// connections to close, including cancelled transactions' SQL-owned rollback.
// A drain timeout wraps context.DeadlineExceeded; the pool remains closed to
// new work, but its remaining connections may finish closing later.
func (s *Store) Close() error {
	s.txLog.close()
	if s.db == nil {
		return nil
	}
	return closeDB(s.db)
}

// dbCloseDrainTimeout bounds cleanup left behind by database/sql after the
// application's database users have stopped. It is independent of their contexts.
const dbCloseDrainTimeout = 5 * time.Second

// closeDB closes admission, then waits for connections still owned by SQL
// cleanup. A cancelled transaction's Rollback can return ErrTxDone before the
// background rollback releases its connection. OpenConnections decreases only
// after the driver's Close returns, so an empty pool establishes completion.
func closeDB(db *sql.DB) error {
	err := db.Close()
	if db.Stats().OpenConnections == 0 {
		return err
	}
	timeout := time.NewTimer(dbCloseDrainTimeout)
	defer timeout.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if db.Stats().OpenConnections == 0 {
				return err
			}
		case <-timeout.C:
			// Completion wins even when both the deadline and a release are ready.
			open := db.Stats().OpenConnections
			if open == 0 {
				return err
			}
			return errors.Join(err, fmt.Errorf("store: database close timed out with %d open connections: %w", open, context.DeadlineExceeded))
		}
	}
}

// Open opens (creating if necessary) the recall database inside the given
// resolved state directory. The DB path is derived through
// config.DBPath — the single canonical path resolver (shared by all store opens).
//
// The connection is configured for the concurrency model: WAL
// journal so readers never block on writers, foreign keys on, and a
// process-wide busy timeout so competing writers queue instead of erroring
// (an open that loses a lock race to another process opening the same
// database is retried for as long, see retryLocked). Then we verify
// that sqlite-vec loaded (vec_version()) and that FTS5 is
// compiled in — either failure returns a loud operator-facing error so a
// deploy misconfiguration cannot silently degrade recall to a plain SQL
// store. Finally the migration runner brings the schema up to date.
func Open(stateDir string) (*Store, error) {
	if stateDir == "" {
		return nil, errors.New("store.Open: empty state directory")
	}
	dbPath := config.DBPath(stateDir)

	// PRAGMAs applied via the driver's _pragma DSN parameter run on every
	// new connection in the pool, in order, which matters because SQLite
	// PRAGMA settings are per-connection (except journal_mode, which is
	// persistent once switched on the WAL journal file). busy_timeout
	// comes first: the pragmas after it read the database, and before it
	// a connection fails at once on any lock another process holds.
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", BusyTimeout.Milliseconds()))
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(NORMAL)")
	// vec0 opens the chunk's vector blob for each point insert. A chunk
	// exceeds SQLite's default page cache, repeatedly evicting overflow
	// pages while the write lock is held. Leave room for two chunks, with
	// the same bounded cache allowance on every pooled connection.
	q.Add("_pragma", fmt.Sprintf("cache_size(-%d)", 2*TopicChunkSlots*EmbeddingDim*4/1024))
	q.Set("_txlock", "immediate")
	dsn := "file:" + dbPath + "?" + q.Encode()

	db, err := sql.Open(DriverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("store.Open: open %q: %w", dbPath, err)
	}

	// Other processes may be opening, creating or migrating the same
	// database at the same moment, and some of the lock races that brings
	// fail at once instead of waiting out busy_timeout (two connections
	// switching a new file to WAL together). Every step is idempotent
	// (Migrate re-checks each migration under the write lock), so the
	// whole sequence is retried on lock contention (retryLocked).
	ctx := context.Background()
	err = retryLocked(ctx, isLockContention, func() error {
		// The first connection, and so the DSN pragmas, is made here, so
		// that a failure to open the file is not reported as a missing
		// extension.
		if err := db.PingContext(ctx); err != nil {
			return fmt.Errorf("store.Open: open %q: %w", dbPath, err)
		}
		if err := verifyExtensions(db); err != nil {
			return err
		}
		if err := verifyWAL(db); err != nil {
			return err
		}
		if err := Migrate(ctx, db); err != nil {
			return fmt.Errorf("store.Open: migrate: %w", err)
		}
		return nil
	})
	if err != nil {
		_ = db.Close() // the open already failed; its error is the one returned
		return nil, err
	}

	return &Store{
		db: db, dbPath: dbPath, txLog: openTopicTxLog(), leaseTTL: leaseTTLFromEnv(),
		topicBatchSpacing: ResolveTopicBatchSpacing(os.Getenv(TopicBatchSpacingEnvVar)),
		topicRetryInitial: topicDurationMS(os.Getenv(TopicRetryInitialEnvVar), topicRetryInitialDelay),
	}, nil
}

// lockContentionCodes are the SQLite result codes of lock contention,
// another connection holding a lock this one needs: the busy and locked
// codes, whatever their extended code. They are what Open retries; a
// read-only handle's reads retry more (readOnlyContentionCodes).
var lockContentionCodes = []error{sqlite3.BUSY, sqlite3.LOCKED}

// isLockContention reports whether err is lock contention
// (lockContentionCodes): transient, so the operation can be tried again.
func isLockContention(err error) bool {
	return hasCode(err, lockContentionCodes)
}

// hasCode reports whether err carries any of the SQLite result codes in
// codes.
func hasCode(err error, codes []error) bool {
	for _, code := range codes {
		if errors.Is(err, code) {
			return true
		}
	}
	return false
}

// retryLocked runs op until it succeeds or fails with an error retryable
// does not accept, and returns that result. A failure retryable accepts
// is retried, with a short growing pause between tries, until
// BusyTimeout has passed since the first try, or ctx is done; the last
// error is then returned. So an open (isLockContention), or the start
// of a read on a read-only handle (retryRead), fails on lock contention
// no sooner than a statement waiting out busy_timeout would (or ctx
// ends it), and any other failure (a missing or corrupt file,
// permission denied) is returned at once. retryable is called right
// after op fails, and op must be safe to run again after a failure
// retryable accepts.
func retryLocked(ctx context.Context, retryable func(error) bool, op func() error) error {
	deadline := time.Now().Add(BusyTimeout)
	pause := time.Millisecond
	for {
		err := op()
		if err == nil || !retryable(err) || !time.Now().Before(deadline) {
			return err
		}
		t := time.NewTimer(min(pause, time.Until(deadline)))
		select {
		case <-ctx.Done():
			t.Stop()
			return err
		case <-t.C:
		}
		pause = min(2*pause, 50*time.Millisecond)
	}
}

// verifyExtensions probes for the two SQLite capabilities recall depends
// on. Failing here is intentional: a build without sqlite-vec or FTS5
// cannot serve recall's core queries, so the operator needs a clear error
// at start-up rather than a mysterious runtime failure on first query.
func verifyExtensions(db *sql.DB) error {
	// The probes are local, single-statement, and only run at Open. A
	// generous bound guards against a hung driver without penalising the
	// wazero WASM host under `go test -race`, which routinely blows past
	// a tight 5s ceiling on the first cold call.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var vecVersion string
	if err := db.QueryRowContext(ctx, "SELECT vec_version()").Scan(&vecVersion); err != nil {
		return fmt.Errorf("store.Open: sqlite-vec unavailable (vec_version() failed: %w). The bundled SQLite build must include sqlite-vec; see internal/store/store.go for driver requirements", err)
	}

	// A throwaway FTS5 table is the cheapest end-to-end probe: the FTS5
	// module is only registered when SQLite was built with -DSQLITE_ENABLE_FTS5.
	// IF NOT EXISTS keeps the probe safe to run again on a connection
	// whose drop below failed (Open retries it on lock contention).
	if _, err := db.ExecContext(ctx, "CREATE VIRTUAL TABLE IF NOT EXISTS temp._recall_fts_probe USING fts5(x)"); err != nil {
		return fmt.Errorf("store.Open: FTS5 unavailable (%w). The bundled SQLite build must include -DSQLITE_ENABLE_FTS5", err)
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE temp._recall_fts_probe"); err != nil {
		return fmt.Errorf("store.Open: FTS5 probe cleanup: %w", err)
	}
	return nil
}

// verifyWAL confirms that journal_mode actually landed on WAL. If a
// prior open left a non-WAL file behind we want to know at start-up.
func verifyWAL(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("store.Open: read journal_mode: %w", err)
	}
	if mode != "wal" {
		return fmt.Errorf("store.Open: journal_mode is %q, expected \"wal\"", mode)
	}
	return nil
}
