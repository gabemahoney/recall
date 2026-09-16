package ingest_test

// Tests: ingester interface contract (t3.o7w.ad.oi.y9).
//
// This file drives synthetic scripted event sequences through the
// deterministic testingester -> core.IngestSink -> store path and
// asserts, for each of new/edit/delete, that:
//
//   - a new-item event produces one canonical row + exactly one chunk
//     and one embed pending row, atomic at durable enqueue;
//   - an edit event produces exactly one edit-propagate pending row
//     referencing the correct internal item id, and does not touch
//     any canonical row;
//   - a delete event produces exactly one delete-propagate pending row
//     with the correct item id, and does not touch canonical rows;
//   - repeated events under the same (source, external_id) resolve to
//     the same internal item id (per-source uniqueness);
//   - edit/delete for an unknown external id still durably enqueue with
//     the documented "unresolved":true marker (pins the SR-2.1 contract);
//   - structural rule: internal/ingest does NOT import internal/store.
//
// The sink under test is core.IngestSink; the ingester under test is
// testingester.TestIngester. Both packages are exercised together on
// purpose — the ticket asserts events flow through the interface and
// land as the right durable rows without any worker running.

import (
	"context"
	"encoding/json"
	"go/build"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/store"
)

// ---------------------------------------------------------------------
// Helpers (Y9 suffix to avoid colliding with other _test files in this
// package written by parallel authors).
// ---------------------------------------------------------------------

// openStoreY9 opens a fresh store rooted at t.TempDir() and registers a
// t.Cleanup to close it. Every test writes here.
func openStoreY9(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	return openStoreAtY9(t, dir)
}

// openStoreAtY9 opens a store at the given path (used by tests that
// need to reopen the same directory).
func openStoreAtY9(t *testing.T, dir string) *store.Store {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open(%q): %v", dir, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// runEventsY9 replays a scripted event slice through the core sink.
// Wrapping the two-line ceremony keeps individual tests focused on the
// assertions rather than the wiring.
func runEventsY9(t *testing.T, s *store.Store, events []ingest.Event) {
	t.Helper()
	sink := core.NewIngestSink(s)
	ig := testingester.New(events)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		t.Fatalf("testingester.Run: %v", err)
	}
}

// pendingRowY9 is the durable pending_work shape this test file cares
// about — the four columns that pin the E1 → E11 contract.
type pendingRowY9 struct {
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

// readPendingY9 dumps pending_work rows in id-ASC order (insertion
// order under AUTOINCREMENT). id itself is intentionally not returned —
// tests assert on kind/payload/enqueued_at/status, which is what E11
// will consume, not on the rowid.
func readPendingY9(t *testing.T, s *store.Store) []pendingRowY9 {
	t.Helper()
	ctx := context.Background()
	rows, err := s.DB().QueryContext(ctx, `
		SELECT kind, payload_json, enqueued_at, status
		FROM pending_work
		ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("select pending_work: %v", err)
	}
	defer rows.Close()
	var out []pendingRowY9
	for rows.Next() {
		var r pendingRowY9
		if err := rows.Scan(&r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("scan pending_work: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

// newItemEventY9 builds a canonical NewItem event with reasonable
// defaults so individual tests only supply the fields they care about.
func newItemEventY9(source, extID, text string, ts time.Time) ingest.Event {
	return ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       source,
			ExternalID:   extID,
			Scope:        "s1",
			Timestamp:    ts.UTC(),
			Author:       "alice",
			SourceRef:    "https://example/" + extID,
			Text:         text,
			MetadataJSON: `{"k":"v"}`,
		},
	}
}

// baseTsY9 is the anchor timestamp for scripted sequences — using a
// fixed epoch instead of time.Now keeps determinism assertions honest.
var baseTsY9 = time.Date(2026, 9, 16, 12, 0, 0, 0, time.UTC)

// decodePayloadY9 parses a pending_work payload as generic JSON. Tests
// assert on the fields that pin the SR-2.1 contract rather than on the
// exact byte sequence — an added field is not a contract break, but
// a missing field IS.
func decodePayloadY9(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("payload not valid JSON (%q): %v", s, err)
	}
	return m
}

// ---------------------------------------------------------------------
// New-item: canonical row + exactly chunk & embed pending rows
// ---------------------------------------------------------------------

// TestIngester_NewItemProducesCanonicalAndChunkEmbedPending is the SR-1.7
// ack-at-durable-enqueue check for a new-item event: after Run returns,
// the canonical row is queryable AND both required pending rows exist
// with no worker having drained anything.
func TestIngester_NewItemProducesCanonicalAndChunkEmbedPending(t *testing.T) {
	s := openStoreY9(t)
	ctx := context.Background()

	script := []ingest.Event{
		newItemEventY9("slack", "C1.msg1", "hello world", baseTsY9),
	}
	runEventsY9(t, s, script)

	// Canonical row is queryable via both lookup paths.
	got, err := s.LookupItemByExternalID(ctx, "slack", "C1.msg1")
	if err != nil {
		t.Fatalf("LookupItemByExternalID: %v", err)
	}
	if got.ID <= 0 {
		t.Fatalf("expected non-zero item id, got %d", got.ID)
	}
	if got.Text != "hello world" || got.Author != "alice" ||
		got.SourceRef != "https://example/C1.msg1" || got.Scope != "s1" {
		t.Fatalf("canonical row fields wrong: %+v", got)
	}
	if !got.Timestamp.Equal(baseTsY9) {
		t.Fatalf("canonical row timestamp = %v, want %v", got.Timestamp, baseTsY9)
	}

	// ListItems corroborates — proves the FTS/browse read path also sees it.
	list, err := s.ListItems(ctx, store.ListFilter{Source: "slack"})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(list) != 1 || list[0].ID != got.ID {
		t.Fatalf("ListItems returned %+v; want single row with id=%d", list, got.ID)
	}

	// Exactly one chunk and one embed pending row, in insertion order,
	// both still 'pending' (no worker ran).
	rows := readPendingY9(t, s)
	if len(rows) != 2 {
		t.Fatalf("pending row count = %d, want 2: %+v", len(rows), rows)
	}
	if rows[0].Kind != string(coretype.PendingChunk) {
		t.Errorf("row 0 kind = %q, want %q", rows[0].Kind, coretype.PendingChunk)
	}
	if rows[1].Kind != string(coretype.PendingEmbed) {
		t.Errorf("row 1 kind = %q, want %q", rows[1].Kind, coretype.PendingEmbed)
	}
	for i, r := range rows {
		if r.Status != "pending" {
			t.Errorf("row %d status = %q, want %q (no worker should have run)", i, r.Status, "pending")
		}
		if r.EnqueuedAt != baseTsY9.Unix() {
			t.Errorf("row %d enqueued_at = %d, want %d (must inherit event timestamp)",
				i, r.EnqueuedAt, baseTsY9.Unix())
		}
		p := decodePayloadY9(t, r.Payload)
		if p["source"] != "slack" || p["external_id"] != "C1.msg1" {
			t.Errorf("row %d payload missing (source, external_id) contract: %v", i, p)
		}
	}
}

// TestIngester_EditProducesOneEditPropagateReferencingItem: an edit
// event whose external ID matches a previously-ingested item enqueues
// exactly one edit-propagate row that carries the resolved item_id and
// the new text, and does NOT mutate the canonical row (SR-2.1: E1 is
// enqueue-only for edits; E11 owns rewrite).
func TestIngester_EditProducesOneEditPropagateReferencingItem(t *testing.T) {
	s := openStoreY9(t)
	ctx := context.Background()

	script := []ingest.Event{
		newItemEventY9("slack", "C1.msg2", "original body", baseTsY9),
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source:     "slack",
			ExternalID: "C1.msg2",
			NewText:    "edited body",
		}},
	}
	runEventsY9(t, s, script)

	got, err := s.LookupItemByExternalID(ctx, "slack", "C1.msg2")
	if err != nil {
		t.Fatalf("LookupItemByExternalID: %v", err)
	}
	// Canonical row unchanged: SR-2.1 forbids in-place mutation on edit.
	if got.Text != "original body" {
		t.Errorf("canonical text = %q, want %q (edit must not mutate)", got.Text, "original body")
	}

	rows := readPendingY9(t, s)
	// 2 for the new item (chunk+embed) + 1 for the edit-propagate = 3.
	if len(rows) != 3 {
		t.Fatalf("pending row count = %d, want 3: %+v", len(rows), rows)
	}
	edit := rows[2]
	if edit.Kind != string(coretype.PendingEditPropagate) {
		t.Fatalf("edit row kind = %q, want %q", edit.Kind, coretype.PendingEditPropagate)
	}
	if edit.Status != "pending" {
		t.Errorf("edit row status = %q, want pending", edit.Status)
	}
	p := decodePayloadY9(t, edit.Payload)
	if p["source"] != "slack" || p["external_id"] != "C1.msg2" {
		t.Errorf("edit payload missing (source, external_id): %v", p)
	}
	if p["new_text"] != "edited body" {
		t.Errorf("edit payload new_text = %v, want %q", p["new_text"], "edited body")
	}
	// item_id must be present and equal to the resolved canonical id.
	// JSON numbers decode as float64.
	if n, ok := p["item_id"].(float64); !ok || int64(n) != got.ID {
		t.Errorf("edit payload item_id = %v (%T), want %d", p["item_id"], p["item_id"], got.ID)
	}
	// Resolved edit MUST NOT carry unresolved:true (pinned per contract).
	if u, present := p["unresolved"]; present && u == true {
		t.Errorf("edit payload for a known item marked unresolved: %v", p)
	}
}

// TestIngester_DeleteProducesOneDeletePropagateReferencingItem:
// symmetric to edit — one delete-propagate row, correct item_id,
// canonical row untouched.
func TestIngester_DeleteProducesOneDeletePropagateReferencingItem(t *testing.T) {
	s := openStoreY9(t)
	ctx := context.Background()

	script := []ingest.Event{
		newItemEventY9("slack", "C1.msg3", "will be soft-deleted", baseTsY9),
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "C1.msg3",
		}},
	}
	runEventsY9(t, s, script)

	// Canonical row still present.
	got, err := s.LookupItemByExternalID(ctx, "slack", "C1.msg3")
	if err != nil {
		t.Fatalf("canonical row disappeared on delete event (SR-2.1 violation): %v", err)
	}

	rows := readPendingY9(t, s)
	if len(rows) != 3 {
		t.Fatalf("pending row count = %d, want 3: %+v", len(rows), rows)
	}
	del := rows[2]
	if del.Kind != string(coretype.PendingDeletePropagate) {
		t.Fatalf("delete row kind = %q, want %q", del.Kind, coretype.PendingDeletePropagate)
	}
	p := decodePayloadY9(t, del.Payload)
	if p["source"] != "slack" || p["external_id"] != "C1.msg3" {
		t.Errorf("delete payload missing (source, external_id): %v", p)
	}
	if n, ok := p["item_id"].(float64); !ok || int64(n) != got.ID {
		t.Errorf("delete payload item_id = %v, want %d", p["item_id"], got.ID)
	}
	if u, present := p["unresolved"]; present && u == true {
		t.Errorf("delete payload for a known item marked unresolved: %v", p)
	}
}

// TestIngester_SameExternalIDResolvesToSameInternalID: two edits and
// one delete against the same (source, external_id) all resolve to the
// item_id assigned at first insert. This is what makes SR-1.2's
// "internal ID is stable across edits" observable through the ingest
// interface.
func TestIngester_SameExternalIDResolvesToSameInternalID(t *testing.T) {
	s := openStoreY9(t)
	ctx := context.Background()

	script := []ingest.Event{
		newItemEventY9("slack", "C2.msg1", "v0", baseTsY9),
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{Source: "slack", ExternalID: "C2.msg1", NewText: "v1"}},
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{Source: "slack", ExternalID: "C2.msg1", NewText: "v2"}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{Source: "slack", ExternalID: "C2.msg1"}},
	}
	runEventsY9(t, s, script)

	got, err := s.LookupItemByExternalID(ctx, "slack", "C2.msg1")
	if err != nil {
		t.Fatalf("LookupItemByExternalID: %v", err)
	}
	wantID := got.ID

	rows := readPendingY9(t, s)
	// chunk + embed (new item) + edit + edit + delete = 5.
	if len(rows) != 5 {
		t.Fatalf("pending row count = %d, want 5: %+v", len(rows), rows)
	}
	// Rows 2, 3, 4 all reference wantID.
	for _, idx := range []int{2, 3, 4} {
		p := decodePayloadY9(t, rows[idx].Payload)
		n, ok := p["item_id"].(float64)
		if !ok || int64(n) != wantID {
			t.Errorf("row %d (%s) item_id = %v, want %d",
				idx, rows[idx].Kind, p["item_id"], wantID)
		}
	}
}

// TestIngester_UnknownExternalIDEditEnqueuedUnresolved pins the
// documented contract from core/ingest.go: an edit for an unknown
// (source, external_id) is still durably enqueued, with the payload
// marker "unresolved":true. Refusing the event is NOT the contract.
func TestIngester_UnknownExternalIDEditEnqueuedUnresolved(t *testing.T) {
	s := openStoreY9(t)

	script := []ingest.Event{
		// No prior new-item — the edit arrives cold.
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "ghost", NewText: "some text",
		}},
	}
	runEventsY9(t, s, script)

	rows := readPendingY9(t, s)
	if len(rows) != 1 {
		t.Fatalf("pending row count = %d, want 1: %+v", len(rows), rows)
	}
	if rows[0].Kind != string(coretype.PendingEditPropagate) {
		t.Fatalf("row kind = %q, want %q", rows[0].Kind, coretype.PendingEditPropagate)
	}
	p := decodePayloadY9(t, rows[0].Payload)
	if u, _ := p["unresolved"].(bool); !u {
		t.Fatalf("unresolved-edit payload missing \"unresolved\":true — this is the pinned contract: %v", p)
	}
	// item_id should be absent (omitempty on the zero value) or zero;
	// either way, it must not be a valid resolved id.
	if n, ok := p["item_id"].(float64); ok && n != 0 {
		t.Errorf("unresolved edit payload item_id = %v, want absent/0", p["item_id"])
	}
	if p["source"] != "slack" || p["external_id"] != "ghost" || p["new_text"] != "some text" {
		t.Errorf("unresolved edit payload missing identity/new_text: %v", p)
	}
}

// TestIngester_UnknownExternalIDDeleteEnqueuedUnresolved: same contract
// for delete.
func TestIngester_UnknownExternalIDDeleteEnqueuedUnresolved(t *testing.T) {
	s := openStoreY9(t)

	script := []ingest.Event{
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "ghost",
		}},
	}
	runEventsY9(t, s, script)

	rows := readPendingY9(t, s)
	if len(rows) != 1 {
		t.Fatalf("pending row count = %d, want 1: %+v", len(rows), rows)
	}
	if rows[0].Kind != string(coretype.PendingDeletePropagate) {
		t.Fatalf("row kind = %q, want %q", rows[0].Kind, coretype.PendingDeletePropagate)
	}
	p := decodePayloadY9(t, rows[0].Payload)
	if u, _ := p["unresolved"].(bool); !u {
		t.Fatalf("unresolved-delete payload missing \"unresolved\":true: %v", p)
	}
	if p["source"] != "slack" || p["external_id"] != "ghost" {
		t.Errorf("unresolved delete payload missing identity: %v", p)
	}
}

// ---------------------------------------------------------------------
// Structural: internal/ingest must not import internal/store
// ---------------------------------------------------------------------

// TestIngester_StructuralNoStoreImport is the grep-auditable rule from
// internal/ingest's package doc: the ingester package MUST NOT import
// internal/store. If it ever does, the SR-2.1 "core owns effects" seam
// has been silently punctured. Uses go/build so the check works without
// shelling out to `go list`.
func TestIngester_StructuralNoStoreImport(t *testing.T) {
	// Resolve internal/ingest's on-disk directory via go/build. This
	// works from an external test package (we're in ingest_test) and
	// does not depend on the current working directory of `go test`.
	pkg, err := build.Default.Import(
		"github.com/gabemahoney/recall/internal/ingest",
		"", build.ImportComment,
	)
	if err != nil {
		t.Fatalf("build.Import(internal/ingest): %v", err)
	}
	const forbidden = "github.com/gabemahoney/recall/internal/store"
	for _, imp := range pkg.Imports {
		if imp == forbidden {
			t.Fatalf("internal/ingest imports %s — the SR-2.1 core-owned-effects seam is punctured. "+
				"All store effects must go through internal/core.IngestSink.", forbidden)
		}
	}
	// Guard against subpackages accidentally importing store from a
	// file that ingest itself re-exports. testingester is under
	// internal/ingest/testingester and is checked separately below,
	// but assert here too so a future refactor cannot slip past.
	sub, err := build.Default.Import(
		"github.com/gabemahoney/recall/internal/ingest/testingester",
		"", build.ImportComment,
	)
	if err != nil {
		t.Fatalf("build.Import(internal/ingest/testingester): %v", err)
	}
	for _, imp := range sub.Imports {
		if imp == forbidden {
			t.Fatalf("internal/ingest/testingester imports %s — testingester must remain "+
				"store-agnostic; it only produces events.", forbidden)
		}
	}
}
