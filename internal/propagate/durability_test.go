package propagate_test

// Crash-restart durability tests for the E11 propagation queue
// (t3.o7w.4m.tf.ta). SR-1.7 guarantees that an accepted-but-unprocessed
// edit or delete event survives a process crash and is drained exactly
// once on the next boot. These tests exercise that guarantee end-to-end
// against BOTH edit and delete work items (PM-required: both kinds
// covered).
//
// Placement rationale: this file lives with the propagate handlers —
// not under internal/pipeline (which does not exist) and not under
// internal/store (which would require reimporting propagate to build
// the workers, inverting the dependency direction). The workers under
// test live in internal/propagate; the durability contract they honour
// is best exercised alongside them.
//
// Restart is simulated via testkit.Restart, which closes the current
// store handle and re-opens the SAME on-disk SQLite file — modelling a
// SIGKILL exactly at the boundary of the durability contract (WAL
// committed, in-memory state lost). No filesystem corruption injection
// is needed; SR-1.7 is about durability across process death, not
// about storage-tier failure.

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loadDurabilityHandle stands up a file-backed corpus load with NO
// embedder and NO chunker. The durability contract lives strictly at
// the queue-row + PropagateEdit/PropagateDelete layer, so we skip the
// tier-2 seams that the edit/delete handler tests need. The corpus
// ingest still enqueues the usual PendingChunk / PendingEmbed rows for
// each new item — those sit idle at 'pending' throughout the test and
// serve as a foil for the +1-enqueue delta assertions below.
func loadDurabilityHandle(t *testing.T) *testkit.Handle {
	t.Helper()
	return testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
	})
}

// countPendingByKind is a small helper that groups pending_work by
// (kind, status) via a raw *sql.DB. Reads route through h.Store.DB()
// so the assertion runs against the same connection pool the workers
// use; a "fresh connection" alternative — sql.Open on the pinned DSN —
// is used explicitly in the durable-before-restart assertion to prove
// on-disk durability rather than pool-cache visibility.
func countPendingByKind(t *testing.T, db *sql.DB, kind coretype.PendingKind) store.PendingCounts {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT status, COUNT(*) FROM pending_work WHERE kind = ? GROUP BY status`,
		string(kind),
	)
	if err != nil {
		t.Fatalf("count pending_work kind=%s: %v", kind, err)
	}
	defer rows.Close()
	var out store.PendingCounts
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			t.Fatalf("scan pending_work row: %v", err)
		}
		switch status {
		case "pending":
			out.Pending = n
		case "in_progress":
			out.InProgress = n
		case "done":
			out.Done = n
		case "failed":
			out.Failed = n
		}
	}
	return out
}

// openFreshConnection opens a second *sql.DB against the SAME on-disk
// SQLite file the handle points at. The point of the exercise is to
// prove that a durable enqueue is visible from a connection the
// enqueuer never touched — the canonical read-your-writes gap tests
// look at. Cleanup wired via t.Cleanup because a leaked connection
// keeps the WAL held open and breaks the subsequent Restart.
func openFreshConnection(t *testing.T, h *testkit.Handle) *sql.DB {
	t.Helper()
	// busy_timeout first, as in store.Open: journal_mode reads the
	// database, and before busy_timeout it fails at once on a lock.
	dsn := "file:" + h.Store.Path() + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open(store.DriverName, dsn)
	if err != nil {
		t.Fatalf("open fresh connection: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// emitEdit fires one edit event through h.Sink — the same call path
// the real ingester uses. Returns the enqueued row's ItemID (resolved
// by the sink from the natural key) so tests that need the row's ID
// can assert against it without a follow-up lookup.
func emitEdit(t *testing.T, h *testkit.Handle, source, externalID, newText string) {
	t.Helper()
	if err := h.Sink.Emit(context.Background(), ingest.Event{
		Kind: ingest.KindEdit,
		Edit: &ingest.Edit{
			Source:     source,
			ExternalID: externalID,
			NewText:    newText,
		},
	}); err != nil {
		t.Fatalf("sink.Emit(edit): %v", err)
	}
}

// emitDelete is the delete-side twin of emitEdit.
func emitDelete(t *testing.T, h *testkit.Handle, source, externalID string) {
	t.Helper()
	if err := h.Sink.Emit(context.Background(), ingest.Event{
		Kind: ingest.KindDelete,
		Delete: &ingest.Delete{
			Source:     source,
			ExternalID: externalID,
		},
	}); err != nil {
		t.Fatalf("sink.Emit(delete): %v", err)
	}
}

// buildWorkers constructs one EditWorker + one DeleteWorker against
// the given store with tight defaults suitable for synchronous Drain.
// Kept next to the tests so a change to Options is grep-visible from
// the durability assertions that depend on it.
func buildWorkers(t *testing.T, s *store.Store) (*propagate.EditWorker, *propagate.DeleteWorker) {
	t.Helper()
	ew, err := propagate.NewEditWorker(propagate.Options{
		Store:        s,
		PoolSize:     1,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	dw, err := propagate.NewDeleteWorker(propagate.Options{
		Store:        s,
		PoolSize:     1,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   50 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	return ew, dw
}

// TestCrashRestart_EditAndDelete_SurviveAndDrainExactlyOnce is the
// primary SR-1.7 acceptance:
//
//  1. Load a fresh corpus.
//  2. Emit one edit and one delete event via the sink; do NOT drain.
//  3. Assert BOTH pending rows are on disk before the simulated crash,
//     visible from a connection the enqueuer never touched.
//  4. Restart (close + re-open the SAME state directory).
//  5. Assert the rows are still on disk in 'pending' status post-restart.
//  6. Build fresh EditWorker + DeleteWorker against the new store and
//     Drain both.
//  7. Assert:
//     * post-edit item text is the replacement (edit applied).
//     * deleted item is unreachable at the store level (delete applied).
//     * PendingEditPropagate: Done=1, Pending=0, InProgress=0 — the
//     row terminated exactly once, no double-process.
//     * PendingDeletePropagate: same.
//     * Re-embed / re-chunk enqueues for the edit fired exactly once
//     (delta of +1 each vs the pre-propagation baseline), proving
//     the propagation ran once and not twice under replay.
func TestCrashRestart_EditAndDelete_SurviveAndDrainExactlyOnce(t *testing.T) {
	h := loadDurabilityHandle(t)

	editItemExt := testkit.ItemStandupChunkOne
	deleteItemExt := testkit.ItemStandupChunkTwo

	editItem := h.Item(editItemExt)
	deleteItem := h.Item(deleteItemExt)

	// Pre-propagation baseline for the re-embed / re-chunk enqueue
	// count. The edit handler enqueues exactly one PendingEmbed +
	// one PendingChunk on success; a double-process would land two.
	baselineEmbed := countPendingByKind(t, h.Store.DB(), coretype.PendingEmbed)
	baselineChunk := countPendingByKind(t, h.Store.DB(), coretype.PendingChunk)

	// 2) Fire both events through the sink. No draining afterwards
	// — the whole point is that the queue rows outlive the process.
	newText := "durably replaced canonical body after crash restart"
	emitEdit(t, h, editItem.Source, editItemExt, newText)
	emitDelete(t, h, deleteItem.Source, deleteItemExt)

	// 3) Pre-restart durability check via a FRESH connection. This
	// proves the enqueue committed to disk before Emit returned — not
	// merely queued in the enqueuer's pool cache.
	fresh := openFreshConnection(t, h)
	if got := countPendingByKind(t, fresh, coretype.PendingEditPropagate); got.Pending != 1 || got.Done != 0 || got.Failed != 0 {
		t.Fatalf("pre-restart edit-propagate counts (fresh conn): got %+v, want Pending=1", got)
	}
	if got := countPendingByKind(t, fresh, coretype.PendingDeletePropagate); got.Pending != 1 || got.Done != 0 || got.Failed != 0 {
		t.Fatalf("pre-restart delete-propagate counts (fresh conn): got %+v, want Pending=1", got)
	}
	// Close the fresh handle before Restart so the WAL is not held
	// open (t.Cleanup would run too late).
	if err := fresh.Close(); err != nil {
		t.Fatalf("close fresh conn: %v", err)
	}

	// 4) Simulate the crash.
	testkit.Restart(t, h)

	// 5) Rows still there post-restart. Now visible through the
	// new handle's pool — a rebooted process would see identically.
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.Pending != 1 || got.Done != 0 {
		t.Fatalf("post-restart edit-propagate counts: got %+v, want Pending=1", got)
	}
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingDeletePropagate); got.Pending != 1 || got.Done != 0 {
		t.Fatalf("post-restart delete-propagate counts: got %+v, want Pending=1", got)
	}

	// 6) Drain both queues in the fresh instance.
	editW, deleteW := buildWorkers(t, h.Store)
	ctx := context.Background()
	if stats, err := editW.Drain(ctx); err != nil {
		t.Fatalf("EditWorker.Drain: %v", err)
	} else if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("EditWorker.Drain stats: got %+v, want Processed=1", stats)
	}
	if stats, err := deleteW.Drain(ctx); err != nil {
		t.Fatalf("DeleteWorker.Drain: %v", err)
	} else if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("DeleteWorker.Drain stats: got %+v, want Processed=1", stats)
	}

	// 7a) Post-edit text landed.
	postEdit, err := h.Store.LookupItemByExternalID(ctx, editItem.Source, editItemExt)
	if err != nil {
		t.Fatalf("post-restart lookup edit target: %v", err)
	}
	if postEdit.Text != newText {
		t.Fatalf("post-restart item text: got %q, want %q", postEdit.Text, newText)
	}
	if postEdit.ID != editItem.ID {
		t.Fatalf("post-restart item id: got %d, want %d (item id must be stable across restart)", postEdit.ID, editItem.ID)
	}

	// 7b) Post-delete unreachability at the store level.
	if _, err := h.Store.LookupItemByExternalID(ctx, deleteItem.Source, deleteItemExt); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("post-restart lookup delete target: got err=%v, want ErrNotFound", err)
	}

	// 7c) Terminal state exactly once for each propagate row.
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.Done != 1 || got.Pending != 0 || got.InProgress != 0 || got.Failed != 0 {
		t.Fatalf("terminal edit-propagate counts: got %+v, want Done=1 only", got)
	}
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingDeletePropagate); got.Done != 1 || got.Pending != 0 || got.InProgress != 0 || got.Failed != 0 {
		t.Fatalf("terminal delete-propagate counts: got %+v, want Done=1 only", got)
	}

	// 7d) Exactly-one downstream enqueue from the edit propagation.
	// A double-drain would show +2 embed / +2 chunk relative to the
	// pre-propagation baseline. The delete side did not enqueue any
	// re-chunk row because the corpus was loaded without a chunker —
	// no chunks existed to dissolve, so PropagateDelete's survivor
	// set was empty (see internal/store/propagate.go step 7).
	postEmbed := countPendingByKind(t, h.Store.DB(), coretype.PendingEmbed)
	postChunk := countPendingByKind(t, h.Store.DB(), coretype.PendingChunk)
	deltaEmbed := (postEmbed.Pending + postEmbed.Done + postEmbed.InProgress + postEmbed.Failed) -
		(baselineEmbed.Pending + baselineEmbed.Done + baselineEmbed.InProgress + baselineEmbed.Failed)
	deltaChunk := (postChunk.Pending + postChunk.Done + postChunk.InProgress + postChunk.Failed) -
		(baselineChunk.Pending + baselineChunk.Done + baselineChunk.InProgress + baselineChunk.Failed)
	if deltaEmbed != 1 {
		t.Fatalf("re-embed enqueue delta: got %d, want 1 (edit applied exactly once)", deltaEmbed)
	}
	if deltaChunk != 1 {
		t.Fatalf("re-chunk enqueue delta: got %d, want 1 (edit applied exactly once)", deltaChunk)
	}
}

// TestCrashRestart_InProgressRowReplayed covers the "worker crashed
// mid-claim" scenario. A row transitioned from 'pending' to
// 'in_progress' by a pre-crash ClaimPending must NOT stay claimed
// forever — RequeueInProgress on Start restores it to 'pending' so
// the fresh worker pool can claim and complete it.
func TestCrashRestart_InProgressRowReplayed(t *testing.T) {
	h := loadDurabilityHandle(t)
	editItemExt := testkit.ItemStandupChunkThree
	editItem := h.Item(editItemExt)

	newText := "in-progress replay landed the replacement text"
	emitEdit(t, h, editItem.Source, editItemExt, newText)

	// Claim the row — moves it to 'in_progress' inside a single tx.
	// This is exactly what a worker's ProcessOne does just before it
	// crashes; simulating it directly keeps the test focused on the
	// requeue-on-restart machinery.
	ctx := context.Background()
	row, ok, err := h.Store.ClaimPending(ctx, coretype.PendingEditPropagate, nil)
	if err != nil {
		t.Fatalf("ClaimPending: %v", err)
	}
	if !ok {
		t.Fatalf("ClaimPending: no row to claim")
	}
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.InProgress != 1 || got.Pending != 0 {
		t.Fatalf("pre-restart claimed counts: got %+v, want InProgress=1", got)
	}
	_ = row // ID not asserted directly; the count discipline covers it.

	// Restart WITHOUT completing/retrying. A naive queue would leave
	// the row claimed forever; the SR-1.7 contract is that the next
	// process moves it back to 'pending' on start.
	testkit.Restart(t, h)

	// Row is still in 'in_progress' immediately after reopen — the
	// requeue happens on worker.Start, not on store.Open.
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.InProgress != 1 {
		t.Fatalf("post-restart pre-requeue counts: got %+v, want InProgress=1", got)
	}

	// RequeueInProgress is what EditWorker.Start invokes; call it
	// directly here to keep the test synchronous. Then Drain.
	if n, err := h.Store.RequeueInProgress(ctx, coretype.PendingEditPropagate); err != nil {
		t.Fatalf("RequeueInProgress: %v", err)
	} else if n != 1 {
		t.Fatalf("RequeueInProgress: got %d rows requeued, want 1", n)
	}
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.Pending != 1 || got.InProgress != 0 {
		t.Fatalf("post-requeue counts: got %+v, want Pending=1", got)
	}

	editW, _ := buildWorkers(t, h.Store)
	if stats, err := editW.Drain(ctx); err != nil {
		t.Fatalf("EditWorker.Drain: %v", err)
	} else if stats.Processed != 1 || stats.Failed != 0 {
		t.Fatalf("EditWorker.Drain stats: got %+v, want Processed=1", stats)
	}

	// Final state identical to a never-claimed replay.
	postEdit, err := h.Store.LookupItemByExternalID(ctx, editItem.Source, editItemExt)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if postEdit.Text != newText {
		t.Fatalf("post-replay item text: got %q, want %q", postEdit.Text, newText)
	}
	if got := countPendingByKind(t, h.Store.DB(), coretype.PendingEditPropagate); got.Done != 1 || got.Pending != 0 || got.InProgress != 0 {
		t.Fatalf("terminal counts after in-progress replay: got %+v, want Done=1 only", got)
	}
}
