package testkit

// Another connection holding the database's write lock, as a running
// serve's writer can, for tests that pin a path which must not wait on
// it (a read, or a one-shot command in a state directory that needs no
// write).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// writeLockProbeTimeout bounds HoldStoreWriteLock's check that the lock
// is held: long enough for the probe to reach SQLite's busy wait, far
// below store.BusyTimeout.
const writeLockProbeTimeout = 200 * time.Millisecond

// HoldStoreWriteLock opens the database in stateDir through store.Open
// (creating and migrating it if needed) and begins an IMMEDIATE
// transaction on it, so another connection holds SQLite's write lock
// until released or the test ends: reads through any other connection still
// proceed (WAL), and any write waits up to store.BusyTimeout and then
// fails. It first proves the lock is held: a second handle's BEGIN
// IMMEDIATE, bounded by a short deadline, must fail. The transaction is
// rolled back and the handles are closed on cleanup. It fails tb on any
// error. The returned release rolls back the lock early; cleanup remains safe.
func HoldStoreWriteLock(tb testing.TB, stateDir string) func() {
	tb.Helper()
	holder := openStoreForLock(tb, stateDir)
	tx, err := holder.DB().BeginTx(context.Background(), nil)
	if err != nil {
		tb.Fatalf("testkit.HoldStoreWriteLock: begin: %v", err)
	}
	tb.Cleanup(func() { _ = tx.Rollback() })

	probe := openStoreForLock(tb, stateDir)
	ctx, cancel := context.WithTimeout(context.Background(), writeLockProbeTimeout)
	defer cancel()
	if ptx, err := probe.DB().BeginTx(ctx, nil); err == nil {
		_ = ptx.Rollback()
		tb.Fatal("testkit.HoldStoreWriteLock: a second writer began a transaction; the write lock is not held")
	}
	return func() {
		if err := tx.Rollback(); err != nil {
			tb.Fatalf("testkit.HoldStoreWriteLock: release: %v", err)
		}
	}
}

// openStoreForLock opens stateDir's store, closed on cleanup.
func openStoreForLock(tb testing.TB, stateDir string) *store.Store {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.HoldStoreWriteLock: store.Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}
