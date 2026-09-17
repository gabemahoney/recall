package testkit

// DBFault is the fault control the SR-8 acceptance suite uses to make
// availability.ProbeDB report down while the status path itself stays
// answerable.
//
// # Why nil-swap, not a wrapped driver
//
// availability.Probes.DB is a concrete *sql.DB and ProbeDB treats a nil
// handle as "down with ReasonDatabaseUnavailable" — the same reason a
// ping error would produce. So the minimum-invasive fault is to feed
// the Probes builder a *sql.DB from DBFault.DB() that returns the real
// handle when up and nil when down. The status surfaces stay
// answerable because a nil DB short-circuits ProbeDB WITHOUT stalling
// the fan-out, and every other probe still runs.
//
// Compared to registering a wrapped database/sql driver: no production
// import churn, no ncruces-driver reach-around, and no risk of a fault
// leaking past t.Cleanup.
//
// # Concurrency
//
// down is atomic.Bool so a test flipping SetDown from one goroutine
// while another polls Status races cleanly under -race. The real *sql.DB
// pointer is set once at construction (never swapped), so a data-race
// on the returned handle is structurally impossible.

import (
	"database/sql"
	"sync/atomic"
	"testing"
)

// DBFault wraps a real *sql.DB and toggles between "return the real
// handle" (up) and "return nil" (down) so a caller can flip the
// availability.ProbeDB result without touching production.
type DBFault struct {
	real *sql.DB
	down atomic.Bool
}

// NewDBFault wraps db. The zero-fault state is UP: DB() returns db.
// t.Cleanup is not registered here — the real *sql.DB is caller-owned
// (typically from testkit.Handle.Store.DB()), and closing it is that
// owner's responsibility.
func NewDBFault(tb testing.TB, db *sql.DB) *DBFault {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.NewDBFault: nil db")
	}
	return &DBFault{real: db}
}

// SetDown flips the fault flag. Subsequent DB() calls return nil when
// true, the real handle when false. An in-flight ProbeDB is NOT
// interrupted — it either sees the pre-flip handle (running to
// completion under the probe's own 500ms deadline) or the post-flip
// handle on the next call.
func (f *DBFault) SetDown(down bool) { f.down.Store(down) }

// DB returns nil when the fault is armed, the real handle otherwise.
// The typical usage is inside a StatusFunc closure that rebuilds
// availability.Probes on every call:
//
//	statusFn := func(ctx context.Context) availability.Status {
//	    p := &availability.Probes{DB: fault.DB(), ...}
//	    return p.Status(ctx)
//	}
func (f *DBFault) DB() *sql.DB {
	if f.down.Load() {
		return nil
	}
	return f.real
}

// Down reports whether the fault is currently armed. Exposed so tests
// can assert on state without threading extra fields.
func (f *DBFault) Down() bool { return f.down.Load() }
