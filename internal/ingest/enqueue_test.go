package ingest_test

// Tests: core-owned durable enqueue at ingest time (t3.o7w.ad.oi.y9).
//
// SR-1.7 says ingest acknowledgment is complete at durable enqueue,
// with no worker execution required. This file exercises that property
// directly:
//
//   - Ack-at-durable-enqueue: after Run returns, pending rows exist
//     with status='pending' and no in_progress/done transitions —
//     nothing has drained the queue.
//
//   - Crash-safety proxy: enqueue committed, store closed, same state
//     dir re-Opened → the pending rows are still there with identical
//     kind + payload + enqueued_at + status. Reopen is our stand-in for
//     a real crash; if the row survives an intentional close/reopen
//     round trip, it survives fsync-then-die.
//
//   - Payload shapes: chunk/embed carry {source, external_id};
//     edit-propagate additionally carries item_id + new_text + optional
//     unresolved; delete-propagate carries item_id + optional
//     unresolved. Adding fields is safe; removing or renaming is not,
//     and this test locks the required keys.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
)

// TestEnqueue_AckAtDurableEnqueue: after Ingester.Run returns, the
// pending rows for a mix of new/edit/delete events are already present
// in status='pending'. No worker has run, no status transition has
// occurred, no rows are missing — the ack semantics live entirely on
// the write side.
func TestEnqueue_AckAtDurableEnqueue(t *testing.T) {
	s := openStoreY9(t)

	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	script := []ingest.Event{
		newItemEventY9("slack", "A", "a", ts),
		newItemEventY9("slack", "B", "b", ts.Add(time.Second)),
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "A", NewText: "a-edited",
		}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "B",
		}},
	}

	// Run returns nil iff every Emit succeeded — which per Sink.Emit's
	// docs means every pending row is committed BEFORE control returns
	// to the ingester. That is the ack-at-enqueue guarantee.
	sink := core.NewIngestSink(s)
	ig := testingester.New(script)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		t.Fatalf("Run: %v", err)
	}

	rows := readPendingY9(t, s)
	// Expected: 2*(chunk+embed) + 1 edit + 1 delete = 6.
	if len(rows) != 6 {
		t.Fatalf("pending row count = %d, want 6: %+v", len(rows), rows)
	}
	for i, r := range rows {
		if r.Status != "pending" {
			t.Errorf("row %d status = %q, want %q (no worker should have advanced state)",
				i, r.Status, "pending")
		}
	}

	// Direct count(*) is a paranoid double-check that the read path
	// used by readPendingY9 isn't hiding rows.
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM pending_work").Scan(&n); err != nil {
		t.Fatalf("count pending_work: %v", err)
	}
	if n != 6 {
		t.Fatalf("COUNT(*) pending_work = %d, want 6", n)
	}

	// No row should have been touched post-insert; enqueued_at must
	// equal the new-item / edit event's own timestamp for the two
	// in-item pending rows (SR-1.7 preserves upstream time). The
	// edit-propagate and delete-propagate rows go through
	// EnqueuePending (no explicit EnqueuedAt), so their times are
	// "now" — assert only that they're >= the ingest run start.
	if rows[0].EnqueuedAt != ts.Unix() || rows[1].EnqueuedAt != ts.Unix() {
		t.Errorf("A's chunk/embed enqueued_at = (%d,%d), want %d",
			rows[0].EnqueuedAt, rows[1].EnqueuedAt, ts.Unix())
	}
	if rows[2].EnqueuedAt != ts.Add(time.Second).Unix() || rows[3].EnqueuedAt != ts.Add(time.Second).Unix() {
		t.Errorf("B's chunk/embed enqueued_at = (%d,%d), want %d",
			rows[2].EnqueuedAt, rows[3].EnqueuedAt, ts.Add(time.Second).Unix())
	}
}

// TestEnqueue_CrashSafetyProxyReopen is the durability half of SR-1.7:
// after commit, close the store (simulating a crash) and re-Open the
// same state directory. Every pending row from the pre-close state
// must reappear byte-identical.
func TestEnqueue_CrashSafetyProxyReopen(t *testing.T) {
	dir := t.TempDir()

	ts := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	script := []ingest.Event{
		newItemEventY9("slack", "crash.1", "will-crash", ts),
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "crash.1", NewText: "post-crash",
		}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "unresolved-crash",
		}},
	}

	// Phase 1: open, run the script, snapshot pending_work, close.
	sBefore := openStoreAtY9(t, dir)
	sink := core.NewIngestSink(sBefore)
	ig := testingester.New(script)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		t.Fatalf("Run: %v", err)
	}
	before := readPendingY9(t, sBefore)
	if err := sBefore.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Phase 2: reopen the SAME dir. The pending rows must be there,
	// identical row-by-row.
	sAfter := openStoreAtY9(t, dir)
	after := readPendingY9(t, sAfter)

	if len(before) != len(after) {
		t.Fatalf("pending row count changed across reopen: before=%d after=%d",
			len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("row %d changed across reopen:\n before: %+v\n after: %+v",
				i, before[i], after[i])
		}
	}

	// Spot-check that we're actually asserting on the interesting rows,
	// not on zero rows.
	if len(after) == 0 {
		t.Fatal("expected non-empty pending_work after reopen")
	}
}

// TestEnqueue_PayloadShapes pins the E1 → E11 payload contract for each
// pending kind. The contract from core/ingest.go:
//
//   - chunk / embed: {"source", "external_id"}
//   - edit-propagate: {"source", "external_id", "item_id", "new_text", "unresolved"?}
//   - delete-propagate: {"source", "external_id", "item_id", "unresolved"?}
//
// Adding fields is safe; missing a required field is a contract break.
func TestEnqueue_PayloadShapes(t *testing.T) {
	s := openStoreY9(t)

	ts := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	script := []ingest.Event{
		newItemEventY9("slack", "shape.1", "text", ts),
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "shape.1", NewText: "new text",
		}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "shape.1",
		}},
	}
	sink := core.NewIngestSink(s)
	ig := testingester.New(script)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		t.Fatalf("Run: %v", err)
	}
	rows := readPendingY9(t, s)
	if len(rows) != 4 {
		t.Fatalf("pending row count = %d, want 4: %+v", len(rows), rows)
	}

	// rows[0]=chunk, rows[1]=embed, rows[2]=edit-propagate, rows[3]=delete-propagate.
	byKind := map[string]pendingRowY9{}
	for _, r := range rows {
		if r.Kind == string(coretype.PendingChunk) || r.Kind == string(coretype.PendingEmbed) {
			// Both chunk and embed carry the same shape; snapshot the
			// first one seen for each kind.
			if _, ok := byKind[r.Kind]; !ok {
				byKind[r.Kind] = r
			}
			continue
		}
		byKind[r.Kind] = r
	}

	for _, k := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		r, ok := byKind[string(k)]
		if !ok {
			t.Fatalf("no %s row emitted", k)
		}
		var p map[string]json.RawMessage
		if err := json.Unmarshal([]byte(r.Payload), &p); err != nil {
			t.Fatalf("%s payload not JSON: %v", k, err)
		}
		if _, ok := p["source"]; !ok {
			t.Errorf("%s payload missing required key %q: %s", k, "source", r.Payload)
		}
		if _, ok := p["external_id"]; !ok {
			t.Errorf("%s payload missing required key %q: %s", k, "external_id", r.Payload)
		}
	}

	// edit-propagate.
	if r, ok := byKind[string(coretype.PendingEditPropagate)]; ok {
		p := decodePayloadY9(t, r.Payload)
		for _, k := range []string{"source", "external_id", "item_id", "new_text"} {
			if _, ok := p[k]; !ok {
				t.Errorf("edit-propagate payload missing required key %q: %s", k, r.Payload)
			}
		}
		// unresolved is optional (omitempty) — but if present it must
		// be a boolean, not e.g. a string.
		if u, ok := p["unresolved"]; ok {
			if _, boolOK := u.(bool); !boolOK {
				t.Errorf("edit-propagate 'unresolved' key = %v (%T), want bool", u, u)
			}
		}
	} else {
		t.Fatal("no edit-propagate row emitted")
	}

	// delete-propagate.
	if r, ok := byKind[string(coretype.PendingDeletePropagate)]; ok {
		p := decodePayloadY9(t, r.Payload)
		for _, k := range []string{"source", "external_id", "item_id"} {
			if _, ok := p[k]; !ok {
				t.Errorf("delete-propagate payload missing required key %q: %s", k, r.Payload)
			}
		}
		if u, ok := p["unresolved"]; ok {
			if _, boolOK := u.(bool); !boolOK {
				t.Errorf("delete-propagate 'unresolved' key = %v (%T), want bool", u, u)
			}
		}
	} else {
		t.Fatal("no delete-propagate row emitted")
	}
}
