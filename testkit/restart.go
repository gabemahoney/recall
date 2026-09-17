package testkit

// Restart is the crash-restart seam for durability tests
// (t3.o7w.4m.tf.ta). It simulates the observable effect of a process
// crash after a durable write: close the currently-open store handle
// WITHOUT draining any pending work, then re-open the SAME on-disk
// SQLite file (state directory) into a fresh handle.
//
// # Why this is enough to model a crash
//
// The service's durability contract lives in the SQLite file plus its
// WAL / SHM sidecars, not in process memory: every SR-1.7 "durably
// enqueued" pending_work row commits inside a BEGIN IMMEDIATE
// transaction with synchronous=NORMAL and journal_mode=WAL before the
// enqueuer returns. A close-and-reopen with no intervening drain
// therefore shows the drainer exactly the state a fresh process would
// observe after the previous one was SIGKILL'd — any row still in
// 'pending' or 'in_progress' survives, and the re-Open path runs the
// same migrations / verifyWAL / verifyExtensions the production Open
// does. No file corruption injection is needed to model SR-1.7's
// "accepted-but-unprocessed events must survive a crash" clause; the
// requirement is about durability across process death, not about
// storage-tier failure.
//
// # What Restart preserves and what it clears
//
// Preserved (comes from the DB file):
//   - h.StateDir (unchanged — the whole point)
//   - Every row in items / annotations / chunks / embeddings /
//     search_fts / pending_work committed before the Restart call
//   - pending_work rows in ANY status, including 'in_progress' from
//     a prior claim that was interrupted mid-processing
//
// Cleared (in-memory only — matches a process crash):
//   - h.Store (replaced with a new *store.Store opened at h.StateDir)
//   - h.Sink (replaced with a fresh core.IngestSink wrapping the new
//     store, so tests that emit follow-up events after Restart go
//     through the new handle)
//   - h.Worker (nil'd — the pre-restart embed worker is dead; a
//     caller that wants to keep draining after Restart re-builds one
//     against h.Store)
//   - h.DrainStats (zeroed for the same reason)
//
// Left alone because they are not per-process state:
//   - h.Embedder, h.LLMClient, h.Resolver — these are testkit-built
//     backend objects that live in Go memory but hold no
//     connection-scoped state. Reusing them across a restart is
//     harmless and lets a test drive the new store with the same
//     deterministic backends it used before the crash.
//   - h.Items — external-ID → item lookup table. Item IDs are stable
//     across close/reopen (same SQLite file, same rows), so the
//     pre-restart map still resolves correctly. Callers that want to
//     see post-restart-only mutations should re-lookup through the
//     new h.Store directly rather than through h.Items.
//
// # Discipline
//
// Restart fatals via tb on any error (open failure, close failure) —
// a broken restart cannot silently mask a durability regression. The
// new store's Close is registered on tb.Cleanup so parallel subtests
// still get deterministic teardown; the original Load-registered
// Cleanup runs against the already-closed pre-restart *sql.DB and
// swallows the error (Store.Close on a nil db returns nil; on an
// already-closed db returns an ignored error).

import (
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// Restart closes h.Store and re-opens a fresh store at the SAME
// h.StateDir, then mutates h in-place so subsequent test steps see
// the post-crash-recovery handle.
//
// Idempotent-ish: calling Restart twice yields two successive
// close/reopen cycles, each faithfully modelling a crash. The typical
// test does one Restart between enqueue and drain.
func Restart(tb testing.TB, h *Handle) {
	tb.Helper()
	if h == nil {
		tb.Fatalf("testkit.Restart: nil handle")
	}
	if h.StateDir == "" {
		tb.Fatalf("testkit.Restart: handle has no StateDir (Load must be called first)")
	}
	if h.Store != nil {
		if err := h.Store.Close(); err != nil {
			tb.Fatalf("testkit.Restart: close pre-restart store: %v", err)
		}
	}

	s, err := store.Open(h.StateDir)
	if err != nil {
		tb.Fatalf("testkit.Restart: reopen store at %q: %v", h.StateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	h.Store = s
	h.Sink = core.NewIngestSink(s)
	// A pre-restart embed worker holds a reference to the dead
	// *store.Store; discarding it prevents accidental reuse. Tests
	// that need to keep draining after Restart construct a new worker
	// against h.Store explicitly — mirrors the way the real serve
	// process starts fresh worker pools after boot.
	h.Worker = nil
	h.DrainStats = worker.Stats{}
}
