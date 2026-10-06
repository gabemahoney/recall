package core_test

// Tests: core browse query semantics — ordering, k-cap, no-padding,
// envelope shape, SR-9 pending-work isolation (t3.o7w.ad.pz.ka, half 1).
//
// The unfiltered / cap / shape / isolation assertions live here; the
// per-dimension filter narrowing + boundary-semantics assertions live
// in browse_filters_test.go. Corpus knowledge stays behind testkit
// constants and Handle lookups — the SR-10.1 meta-lint fails the build
// if a raw corpus literal creeps into either file.

import (
	"context"
	"database/sql"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// runBrowseKa is the one-liner "browse with this filter and k" the
// tests below share. Suffix Ka avoids clashing with Test Writer B's
// helpers in the same package_test.
func runBrowseKa(t *testing.T, h *testkit.Handle, spec core.FilterSpec, k int) []coretype.Envelope {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := core.Query(context.Background(), h.Store, core.QueryRequest{Filter: f, K: k}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	if envs == nil {
		t.Fatalf("core.Query returned nil slice; contract is non-nil empty")
	}
	return envs
}

// pendingRowKa mirrors one pending_work row for before/after diffing.
type pendingRowKa struct {
	ID         int64
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

// snapshotPendingKa reads every pending_work row so callers can prove
// a subsequent operation left the queue untouched (SR-9).
func snapshotPendingKa(t *testing.T, db *sql.DB) []pendingRowKa {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, kind, payload_json, enqueued_at, status FROM pending_work ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot pending_work: %v", err)
	}
	defer rows.Close()
	var out []pendingRowKa
	for rows.Next() {
		var r pendingRowKa
		if err := rows.Scan(&r.ID, &r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("scan pending row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("pending rows err: %v", err)
	}
	return out
}

// expectedNewestFirstKa returns the corpus items sorted the way Query
// must return them: timestamp DESC, then item ID DESC as tiebreak.
func expectedNewestFirstKa(h *testkit.Handle) []coretype.Item {
	items := make([]coretype.Item, 0, len(h.Items))
	for _, it := range h.Items {
		items = append(items, it)
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].Timestamp.Equal(items[j].Timestamp) {
			return items[i].Timestamp.After(items[j].Timestamp)
		}
		return items[i].ID > items[j].ID
	})
	return items
}

// TestBrowse_UnfilteredNewestFirstDefaultK pins the SR-5.1 baseline:
// empty filter + default K yields DefaultK (25) envelopes, strictly
// newest-first with ID-DESC tiebreak, and never nil.
func TestBrowse_UnfilteredNewestFirstDefaultK(t *testing.T) {
	h := testkit.Load(t)
	envs := runBrowseKa(t, h, core.FilterSpec{}, 0)

	if got, want := len(envs), core.DefaultK; got != want {
		t.Fatalf("default-k result count = %d, want DefaultK=%d", got, want)
	}

	want := expectedNewestFirstKa(h)[:core.DefaultK]
	for i, e := range envs {
		if e.Constituents[0].ItemID != want[i].ID {
			t.Errorf("position %d: envelope item id = %d, want %d", i, e.Constituents[0].ItemID, want[i].ID)
		}
		if !e.Timestamp.Equal(want[i].Timestamp) {
			t.Errorf("position %d: timestamp = %s, want %s", i, e.Timestamp, want[i].Timestamp)
		}
	}
	// Strict monotonicity check (paranoia — catches a driver that returns
	// mostly-sorted output).
	for i := 1; i < len(envs); i++ {
		if envs[i-1].Timestamp.Before(envs[i].Timestamp) {
			t.Errorf("ordering: envelopes[%d].ts=%s < envelopes[%d].ts=%s (not newest-first)",
				i-1, envs[i-1].Timestamp, i, envs[i].Timestamp)
		}
	}
}

// TestBrowse_KCapHonoredUnderCorpusSize proves an explicit K below the
// candidate-set size returns exactly K envelopes (not the whole set).
func TestBrowse_KCapHonoredUnderCorpusSize(t *testing.T) {
	h := testkit.Load(t)
	const k = 3
	envs := runBrowseKa(t, h, core.FilterSpec{}, k)
	if len(envs) != k {
		t.Fatalf("k=%d result count = %d, want %d", k, len(envs), k)
	}
	want := expectedNewestFirstKa(h)[:k]
	for i, e := range envs {
		if e.Constituents[0].ItemID != want[i].ID {
			t.Errorf("position %d: envelope item id = %d, want %d", i, e.Constituents[0].ItemID, want[i].ID)
		}
	}
}

// TestBrowse_KAboveCandidatesReturnsAllNoPadding proves a K larger
// than the candidate set returns the candidate set as-is (no padding
// with zero envelopes, no error).
func TestBrowse_KAboveCandidatesReturnsAllNoPadding(t *testing.T) {
	h := testkit.Load(t)
	total := len(h.Items)
	envs := runBrowseKa(t, h, core.FilterSpec{}, core.MaxK)
	if len(envs) != total {
		t.Fatalf("k=MaxK over %d-item corpus: got %d envelopes, want %d (no padding)",
			total, len(envs), total)
	}
}

// TestBrowse_SameTimestampTiebreakIsIDDesc inserts two synthetic items
// carrying identical timestamps directly through the store (bypassing
// ingest, so no pending_work churn confuses SR-9 checks), then pins
// that the higher-ID row sorts first — the "ORDER BY timestamp DESC,
// id DESC" contract from query.go.
func TestBrowse_SameTimestampTiebreakIsIDDesc(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	// Timestamp deliberately outside the corpus range so the two synthetic
	// rows sort into the top of the result deterministically. Synthetic
	// literals for a synthetic item are fine — the SR-10.1 rule only
	// covers corpus values, and "synthetic-tie-a" is not a corpus ID.
	ts := time.Date(2099, 12, 31, 23, 59, 59, 0, time.UTC)

	first, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     testkit.SourceSlackfake,
		ExternalID: "synthetic-tie-a",
		Scope:      "synthetic-tie-scope",
		Timestamp:  ts,
		Author:     "synthetic-author",
		Text:       "synthetic-tie-a body",
	})
	if err != nil {
		t.Fatalf("insert synth a: %v", err)
	}
	second, err := h.Store.InsertItem(ctx, coretype.Item{
		Source:     testkit.SourceSlackfake,
		ExternalID: "synthetic-tie-b",
		Scope:      "synthetic-tie-scope",
		Timestamp:  ts,
		Author:     "synthetic-author",
		Text:       "synthetic-tie-b body",
	})
	if err != nil {
		t.Fatalf("insert synth b: %v", err)
	}
	if second.ID <= first.ID {
		t.Fatalf("test setup: expected second.ID (%d) > first.ID (%d)", second.ID, first.ID)
	}

	envs := runBrowseKa(t, h, core.FilterSpec{}, 2)
	if len(envs) != 2 {
		t.Fatalf("expected two envelopes at top, got %d", len(envs))
	}
	if envs[0].Constituents[0].ItemID != second.ID {
		t.Errorf("tiebreak: envelope[0].item_id = %d, want %d (higher ID first)",
			envs[0].Constituents[0].ItemID, second.ID)
	}
	if envs[1].Constituents[0].ItemID != first.ID {
		t.Errorf("tiebreak: envelope[1].item_id = %d, want %d (lower ID second)",
			envs[1].Constituents[0].ItemID, first.ID)
	}
}

// TestBrowse_EnvelopeShapeMatchesSR55 pins the degenerate browse
// envelope: score 0, mode "browse", exactly one Constituent (item
// itself), MatchedConstituents == Constituents, and the item-copied
// fields (Source, Scope, Author, Text, Timestamp, SourceRef).
func TestBrowse_EnvelopeShapeMatchesSR55(t *testing.T) {
	h := testkit.Load(t)
	envs := runBrowseKa(t, h, core.FilterSpec{}, 1)
	if len(envs) != 1 {
		t.Fatalf("k=1: got %d envelopes, want 1", len(envs))
	}
	e := envs[0]

	if e.Mode != coretype.RetrievalModeBrowse {
		t.Errorf("Mode = %q, want %q", e.Mode, coretype.RetrievalModeBrowse)
	}
	if e.Score != 0 {
		t.Errorf("Score = %v, want 0 (degenerate)", e.Score)
	}
	if len(e.Constituents) != 1 {
		t.Fatalf("Constituents len = %d, want 1", len(e.Constituents))
	}
	if len(e.MatchedConstituents) != 1 {
		t.Fatalf("MatchedConstituents len = %d, want 1", len(e.MatchedConstituents))
	}
	if e.MatchedConstituents[0] != e.Constituents[0] {
		t.Errorf("MatchedConstituents[0]=%+v, want == Constituents[0]=%+v",
			e.MatchedConstituents[0], e.Constituents[0])
	}

	// Look up the underlying item and verify the copied fields match.
	var it coretype.Item
	for _, cand := range h.Items {
		if cand.ID == e.Constituents[0].ItemID {
			it = cand
			break
		}
	}
	if it.ID == 0 {
		t.Fatalf("envelope refers to unknown item id %d", e.Constituents[0].ItemID)
	}
	if e.Source != it.Source {
		t.Errorf("Source = %q, want %q", e.Source, it.Source)
	}
	if e.Scope != it.Scope {
		t.Errorf("Scope = %q, want %q", e.Scope, it.Scope)
	}
	if e.Author != it.Author {
		t.Errorf("Author = %q, want %q", e.Author, it.Author)
	}
	if e.Text != it.Text {
		t.Errorf("Text mismatch: envelope=%q item=%q", e.Text, it.Text)
	}
	if !e.Timestamp.Equal(it.Timestamp) {
		t.Errorf("Timestamp = %s, want %s", e.Timestamp, it.Timestamp)
	}
	if e.Constituents[0].SourceRef != it.SourceRef {
		t.Errorf("Constituent.SourceRef = %q, want %q",
			e.Constituents[0].SourceRef, it.SourceRef)
	}
}

// TestBrowse_QueryNeverTouchesPendingWork asserts the SR-9 isolation
// contract behaviorally: every browse invocation leaves the
// pending_work queue byte-for-byte identical. Snapshotting rows before
// AND after a set of representative queries proves the code path is
// read-only against that table (the row set includes the ingest-side
// chunk/embed enqueues from Load, so any accidental write would show).
func TestBrowse_QueryNeverTouchesPendingWork(t *testing.T) {
	h := testkit.Load(t)
	before := snapshotPendingKa(t, h.Store.DB())
	if len(before) == 0 {
		t.Fatalf("test setup: expected Load to enqueue pending work, got 0 rows")
	}

	// Exercise the full range of query shapes: unfiltered, k-cap,
	// pair-predicate (which forces the WithAnnotations path), and
	// TrivialEmpty short-circuit.
	runBrowseKa(t, h, core.FilterSpec{}, 0)
	runBrowseKa(t, h, core.FilterSpec{}, 2)
	runBrowseKa(t, h, core.FilterSpec{Pairs: []core.KV{{Key: "nonexistent-key-ka", Value: "x", ValueSet: true}}}, 0)
	// After > Before → trivially empty; must also not touch the queue.
	runBrowseKa(t, h, core.FilterSpec{
		After:  time.Date(2099, 1, 2, 0, 0, 0, 0, time.UTC),
		Before: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
	}, 0)

	after := snapshotPendingKa(t, h.Store.DB())
	if len(before) != len(after) {
		t.Fatalf("pending_work row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("pending_work row %d mutated:\n  before=%+v\n  after= %+v",
				i, before[i], after[i])
		}
	}
}
