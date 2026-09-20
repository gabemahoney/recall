package ingest_test

// Tests: testingester determinism and JSONL fidelity (t3.o7w.ad.oi.y9).
//
// The testingester is the deterministic scripted-replay ingester the
// Task 4 testkit will build on. Two things must hold about it:
//
//  1. Replay determinism. The same scripted event slice, run into two
//     independently-opened fresh state directories, produces byte-equal
//     items, annotations, and pending_work table contents. Any drift
//     here means a future acceptance suite cannot compare runs. This
//     requires a frozen clock on the store: the pending-enqueue zero-value
//     fallback stamps EnqueuedAt via the store's injectable clock, so both
//     runs must share one fixed instant or they diverge across a unix-second
//     boundary (b.gyu). runScriptedY9 installs frozenClockY9 for exactly
//     this reason.
//
//  2. JSONL fidelity. FromJSONL over an authored corpus (with # comments
//     and blank lines, per format.go's contract) yields the same events
//     as an in-memory New(...) constructor over the equivalent slice.
//     This is the input path Task 4 will use to load its seed corpus.
//
// Both tests are external to the ingest package (package ingest_test)
// because they import core and store — the same reason the sibling
// ingester_test.go is external.

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/store"
)

// ---------------------------------------------------------------------
// Determinism harness
// ---------------------------------------------------------------------

// scriptedEventsY9Det builds a mixed sequence covering all three event
// kinds against multiple external IDs — same-ID edits, unrelated news,
// a delete. Deterministic timestamps ensure equal enqueued_at values
// across runs (SR-1.7 requires enqueued_at to inherit the event
// timestamp — see core/ingest.go's InsertItem call).
func scriptedEventsY9Det() []ingest.Event {
	ts := func(offset int) time.Time {
		return time.Date(2026, 9, 16, 0, 0, offset, 0, time.UTC)
	}
	return []ingest.Event{
		{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source: "slack", ExternalID: "C1.1",
			Scope: "C1", Timestamp: ts(0), Author: "alice",
			SourceRef: "https://slack/C1/1", Text: "first",
			MetadataJSON: `{"channel":"C1"}`,
		}},
		{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source: "slack", ExternalID: "C1.2",
			Scope: "C1", Timestamp: ts(1), Author: "bob",
			SourceRef: "https://slack/C1/2", Text: "second",
			MetadataJSON: `{"channel":"C1"}`,
		}},
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "C1.2", NewText: "second (edited)",
		}},
		{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source: "gh", ExternalID: "repo/issue/7",
			Scope: "repo", Timestamp: ts(2), Author: "carol",
			SourceRef: "https://gh/repo/issue/7", Text: "a bug",
		}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "C1.1",
		}},
		// Also an unresolved edit — the payload must be deterministic
		// too, since the "unresolved" marker is part of the queue's
		// on-disk shape.
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "ghost", NewText: "orphan edit",
		}},
	}
}

// frozenClockY9 is the single fixed instant installed on every store the
// replay/roundtrip tests build (see runScriptedY9). It is truncated to a
// whole second because pending_work.enqueued_at is a unix-seconds integer,
// so callers can assert byte-equal EnqueuedAt across runs without off-by-one
// flake (b.gyu).
var frozenClockY9 = time.Date(2026, 9, 16, 0, 0, 0, 0, time.UTC)

// runScriptedY9 opens a fresh store at a t.TempDir(), replays the given
// events through the core sink, and returns the (still-open) store.
// The store is cleaned up by t.Cleanup so tests can freely query it.
func runScriptedY9(t *testing.T, events []ingest.Event) *store.Store {
	t.Helper()
	s := openStoreY9(t)
	// Freeze the store's clock before wiring the sink. The pending-enqueue
	// zero-value fallback stamps EnqueuedAt via the store's injectable clock
	// (Store.SetClock; nil restores time.Now UTC). The determinism contract
	// below compares pending_work rows byte-equal across two independently
	// opened stores, so a wall-clock-derived EnqueuedAt would diverge by one
	// whenever the two runs straddle a unix-second boundary (b.gyu). The same
	// fixed instant is used everywhere; mirror internal/core/annotate_test.go.
	s.SetClock(func() time.Time { return frozenClockY9 })
	sink := core.NewIngestSink(s)
	ig := testingester.New(events)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		t.Fatalf("testingester.Run: %v", err)
	}
	return s
}

// itemSnapY9 is a comparable snapshot of a canonical items row. Every
// field the ingest path can populate is included so a determinism drift
// on any single column shows up as an assertion failure.
type itemSnapY9 struct {
	ID           int64
	Source       string
	ExternalID   string
	Scope        string
	Timestamp    int64
	Author       string
	SourceRef    string
	Text         string
	MetadataJSON string
}

// annotationSnapY9 mirrors the annotations table. Ingest events do not
// emit annotations today, but comparing this table across runs pins
// the "empty here" property so a future accidental write is caught.
type annotationSnapY9 struct {
	ID         int64
	ItemID     int64
	Kind       string
	Key        string
	Value      string
	ValueValid bool
	AttachedAt int64
}

// pendingSnapY9 mirrors pending_work. Rowid is included on purpose:
// the ticket calls for "row-by-row ... IDs included" comparison so a
// non-determinism in insert order shows up as an id mismatch.
type pendingSnapY9 struct {
	ID          int64
	Kind        string
	PayloadJSON string
	EnqueuedAt  int64
	Status      string
}

// dbSnapshotY9 is the full comparison surface for determinism checks.
type dbSnapshotY9 struct {
	Items       []itemSnapY9
	Annotations []annotationSnapY9
	Pending     []pendingSnapY9
}

// snapshotY9 captures the three-table state deterministically ordered.
func snapshotY9(t *testing.T, s *store.Store) dbSnapshotY9 {
	t.Helper()
	ctx := context.Background()
	var snap dbSnapshotY9

	// items — order by id ASC for stable comparison.
	rows, err := s.DB().QueryContext(ctx, `
		SELECT id, source, external_id, IFNULL(scope,''), timestamp,
		       IFNULL(author,''), IFNULL(source_ref,''), text, metadata_json
		FROM items ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("snapshot items: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r itemSnapY9
		if err := rows.Scan(&r.ID, &r.Source, &r.ExternalID, &r.Scope, &r.Timestamp,
			&r.Author, &r.SourceRef, &r.Text, &r.MetadataJSON); err != nil {
			t.Fatalf("snapshot items scan: %v", err)
		}
		snap.Items = append(snap.Items, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("snapshot items rows: %v", err)
	}

	// annotations — order by id ASC.
	arows, err := s.DB().QueryContext(ctx, `
		SELECT id, item_id, kind, key, value, attached_at
		FROM annotations ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("snapshot annotations: %v", err)
	}
	defer arows.Close()
	for arows.Next() {
		var (
			r     annotationSnapY9
			value = &nullStringY9{}
		)
		if err := arows.Scan(&r.ID, &r.ItemID, &r.Kind, &r.Key, value, &r.AttachedAt); err != nil {
			t.Fatalf("snapshot annotations scan: %v", err)
		}
		r.Value = value.String
		r.ValueValid = value.Valid
		snap.Annotations = append(snap.Annotations, r)
	}
	if err := arows.Err(); err != nil {
		t.Fatalf("snapshot annotations rows: %v", err)
	}

	// pending_work — order by id ASC (insertion order under AUTOINCREMENT).
	prows, err := s.DB().QueryContext(ctx, `
		SELECT id, kind, payload_json, enqueued_at, status
		FROM pending_work ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("snapshot pending: %v", err)
	}
	defer prows.Close()
	for prows.Next() {
		var r pendingSnapY9
		if err := prows.Scan(&r.ID, &r.Kind, &r.PayloadJSON, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("snapshot pending scan: %v", err)
		}
		snap.Pending = append(snap.Pending, r)
	}
	if err := prows.Err(); err != nil {
		t.Fatalf("snapshot pending rows: %v", err)
	}
	return snap
}

// nullStringY9 is a thin sql.NullString shim so the snapshot scan can
// carry the "value was NULL" bit through into the comparable struct.
// annotations.value is nullable (tag rows), and we want a NULL to be
// distinguishable from an empty string across runs.
type nullStringY9 struct {
	String string
	Valid  bool
}

func (n *nullStringY9) Scan(v any) error {
	if v == nil {
		n.String, n.Valid = "", false
		return nil
	}
	switch x := v.(type) {
	case string:
		n.String, n.Valid = x, true
	case []byte:
		n.String, n.Valid = string(x), true
	}
	return nil
}

// TestTestIngester_ReplayDeterminism is the acceptance criterion from
// the ticket: two runs of the same scripted sequence into two fresh
// state dirs produce identical items, annotations, and pending_work
// table contents (rows compared with IDs).
//
// This is the strongest form of the determinism guarantee: the store's
// AUTOINCREMENT counters both start at 1, the ingester emits events in
// declared order, so the row IDs must match too. If a future change
// introduces any nondeterministic ordering (e.g. a per-item goroutine),
// this test fails.
func TestTestIngester_ReplayDeterminism(t *testing.T) {
	events := scriptedEventsY9Det()

	sA := runScriptedY9(t, events)
	sB := runScriptedY9(t, events)

	snapA := snapshotY9(t, sA)
	snapB := snapshotY9(t, sB)

	if !reflect.DeepEqual(snapA.Items, snapB.Items) {
		t.Errorf("items diverged between runs:\nA: %+v\nB: %+v", snapA.Items, snapB.Items)
	}
	if !reflect.DeepEqual(snapA.Annotations, snapB.Annotations) {
		t.Errorf("annotations diverged between runs:\nA: %+v\nB: %+v", snapA.Annotations, snapB.Annotations)
	}
	if !reflect.DeepEqual(snapA.Pending, snapB.Pending) {
		t.Errorf("pending_work diverged between runs:\nA: %+v\nB: %+v", snapA.Pending, snapB.Pending)
	}

	// Sanity — the snapshot must not be trivially empty; a bug that
	// produced empty snapshots on both runs would otherwise silently
	// pass the equality checks above.
	if len(snapA.Items) == 0 || len(snapA.Pending) == 0 {
		t.Fatalf("snapshot is empty; determinism test would be vacuous: %+v", snapA)
	}
}

// TestTestIngester_JSONLRoundtripFidelity: FromJSONL over an authored
// corpus (with comments and blank lines) yields the same events as an
// in-memory New(...) over the equivalent slice. This pins the
// format.go contract: comments and blank lines skipped, RFC 3339
// timestamps preserved as UTC, all three kinds representable.
func TestTestIngester_JSONLRoundtripFidelity(t *testing.T) {
	// Authored corpus. Deliberately includes:
	//   - a leading # comment
	//   - an interior blank line
	//   - each of the three event kinds
	//   - a metadata_json field that must pass through opaque
	//   - a source_ref field
	//
	// The whitespace/# lines exercise ReadJSONL's skip logic (per
	// format.go's stated contract).
	const corpus = `# --- synthetic scripted sequence ---
# Two new items, an edit, a delete. Comments and blanks must be skipped.

{"kind":"new","new_item":{"source":"slack","external_id":"C1.1","scope":"C1","timestamp":"2026-09-16T00:00:00Z","author":"alice","source_ref":"https://slack/C1/1","text":"first","metadata_json":"{\"channel\":\"C1\"}"}}

{"kind":"new","new_item":{"source":"slack","external_id":"C1.2","timestamp":"2026-09-16T00:00:01Z","author":"bob","text":"second"}}
{"kind":"edit","edit":{"source":"slack","external_id":"C1.2","new_text":"second (edited)"}}
# a trailing delete for good measure
{"kind":"delete","delete":{"source":"slack","external_id":"C1.1"}}
`
	// Equivalent in-memory script: same events in the same order, with
	// timestamps in UTC and empty optional strings where the JSONL is
	// silent (omitempty). This is what FromJSONL must reconstruct.
	want := []ingest.Event{
		{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source: "slack", ExternalID: "C1.1", Scope: "C1",
			Timestamp: time.Date(2026, 9, 16, 0, 0, 0, 0, time.UTC),
			Author:    "alice", SourceRef: "https://slack/C1/1",
			Text: "first", MetadataJSON: `{"channel":"C1"}`,
		}},
		{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source: "slack", ExternalID: "C1.2",
			Timestamp: time.Date(2026, 9, 16, 0, 0, 1, 0, time.UTC),
			Author:    "bob", Text: "second",
		}},
		{Kind: ingest.KindEdit, Edit: &ingest.Edit{
			Source: "slack", ExternalID: "C1.2", NewText: "second (edited)",
		}},
		{Kind: ingest.KindDelete, Delete: &ingest.Delete{
			Source: "slack", ExternalID: "C1.1",
		}},
	}

	ig, err := testingester.FromJSONL(strings.NewReader(corpus))
	if err != nil {
		t.Fatalf("FromJSONL: %v", err)
	}
	gotEvents := ig.Events()
	if !reflect.DeepEqual(gotEvents, want) {
		t.Fatalf("FromJSONL produced different events than the equivalent New(...) script.\n"+
			" got: %+v\nwant: %+v", gotEvents, want)
	}

	// Stronger check: run both ingesters into two fresh stores and
	// compare full DB snapshots. This proves not only that the event
	// slices are equal but that the downstream effects are, too — a
	// tighter fidelity property than reflect.DeepEqual on events alone.
	sA := runScriptedY9(t, gotEvents)
	sB := runScriptedY9(t, want)

	snapA := snapshotY9(t, sA)
	snapB := snapshotY9(t, sB)

	if !reflect.DeepEqual(snapA, snapB) {
		t.Errorf("JSONL vs in-memory script produced different DB state:\nA: %+v\nB: %+v", snapA, snapB)
	}

	// And a spot-check on the item text so a completely broken parse
	// (that happened to be equal-to-itself) still fails.
	items, err := sA.ListItems(context.Background(), store.ListFilter{Source: "slack"})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 slack items from corpus, got %d", len(items))
	}

	// And the queue kinds we expect from this scripted mix:
	//   2 * (chunk + embed) + 1 edit-propagate + 1 delete-propagate = 6.
	rows := readPendingY9(t, sA)
	if len(rows) != 6 {
		t.Fatalf("expected 6 pending rows from corpus, got %d: %+v", len(rows), rows)
	}
	wantKinds := []string{
		string(coretype.PendingChunk), string(coretype.PendingEmbed),
		string(coretype.PendingChunk), string(coretype.PendingEmbed),
		string(coretype.PendingEditPropagate),
		string(coretype.PendingDeletePropagate),
	}
	for i, r := range rows {
		if r.Kind != wantKinds[i] {
			t.Errorf("pending[%d] kind = %q, want %q", i, r.Kind, wantKinds[i])
		}
	}
}
