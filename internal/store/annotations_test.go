package store

// These tests seed the annotations table with raw INSERTs to exercise
// the FK linkage, the CHECK on kind, and the ON DELETE CASCADE from the
// items table — the schema-level guarantees landed. The production
// write path (accumulation + idempotency semantics) lives on
// Store.AttachAnnotations in annotations.go; behavioural tests for that
// API belong with the core Annotate operation. Keep these as-is so a
// regression in the raw-schema plumbing surfaces without depending on
// the higher-level write path.

import (
	"context"
	"testing"
	"time"
)

// TestAnnotations_AttachByItemID inserts annotation rows referencing a
// specific item id and confirms they come back through the ListItems
// WithAnnotations path — proving the FK linkage plus the CHECK on kind.
func TestAnnotations_AttachByItemID(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	it, err := s.InsertItem(ctx, makeSchemaItem("ext-ann-1", "annotated"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}

	now := time.Now().UTC().Unix()
	// Raw insert: the write path is tested separately; this proves
	// the schema accepts both annotation kinds tied to the item's ID.
	if _, err := s.DB().ExecContext(ctx,
		`INSERT INTO annotations (item_id, kind, key, value, attached_at)
		 VALUES (?, 'tag', 'urgent', NULL, ?),
		        (?, 'kv',  'owner',  'alice', ?)`,
		it.ID, now, it.ID, now,
	); err != nil {
		t.Fatalf("insert annotations: %v", err)
	}

	items, err := s.ListItems(ctx, ListFilter{Source: it.Source, WithAnnotations: true})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("ListItems: want 1 item, got %d", len(items))
	}
	anns := items[0].Annotations
	if len(anns) != 2 {
		t.Fatalf("want 2 annotations, got %d", len(anns))
	}

	var sawTag, sawKV bool
	for _, a := range anns {
		if a.ItemID != it.ID {
			t.Errorf("annotation.ItemID: got %d want %d", a.ItemID, it.ID)
		}
		switch a.Kind {
		case "tag":
			sawTag = true
			if a.Key != "urgent" || a.Value != "" {
				t.Errorf("tag row unexpected: %+v", a)
			}
		case "kv":
			sawKV = true
			if a.Key != "owner" || a.Value != "alice" {
				t.Errorf("kv row unexpected: %+v", a)
			}
		default:
			t.Errorf("unknown kind %q", a.Kind)
		}
	}
	if !sawTag || !sawKV {
		t.Errorf("missing kinds: sawTag=%v sawKV=%v", sawTag, sawKV)
	}
}

// TestAnnotations_CascadeOnItemDelete verifies ON DELETE CASCADE: after
// the item row is deleted, its annotation rows are gone too.
func TestAnnotations_CascadeOnItemDelete(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	keep, err := s.InsertItem(ctx, makeSchemaItem("ext-ann-keep", "keep"))
	if err != nil {
		t.Fatalf("insert keep: %v", err)
	}
	drop, err := s.InsertItem(ctx, makeSchemaItem("ext-ann-drop", "drop"))
	if err != nil {
		t.Fatalf("insert drop: %v", err)
	}

	now := time.Now().UTC().Unix()
	if _, err := s.DB().ExecContext(ctx,
		`INSERT INTO annotations (item_id, kind, key, value, attached_at)
		 VALUES (?, 'tag', 'k1', NULL, ?),
		        (?, 'kv',  'k2', 'v',  ?),
		        (?, 'tag', 'k3', NULL, ?)`,
		keep.ID, now, drop.ID, now, drop.ID, now,
	); err != nil {
		t.Fatalf("insert annotations: %v", err)
	}

	var before int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, drop.ID,
	).Scan(&before); err != nil {
		t.Fatalf("count before: %v", err)
	}
	if before != 2 {
		t.Fatalf("precondition: want 2 annotations on drop item, got %d", before)
	}

	if _, err := s.DB().ExecContext(ctx,
		`DELETE FROM items WHERE id = ?`, drop.ID,
	); err != nil {
		t.Fatalf("delete item: %v", err)
	}

	var after int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, drop.ID,
	).Scan(&after); err != nil {
		t.Fatalf("count after: %v", err)
	}
	if after != 0 {
		t.Errorf("annotations did not cascade: %d rows remain for deleted item %d", after, drop.ID)
	}

	// The other item's annotation is untouched.
	var kept int
	if err := s.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, keep.ID,
	).Scan(&kept); err != nil {
		t.Fatalf("count kept: %v", err)
	}
	if kept != 1 {
		t.Errorf("cascade over-reached: keep item lost annotations (got %d, want 1)", kept)
	}
}

// TestAnnotations_KindCHECK guards the CHECK(kind IN ('tag','kv')).
func TestAnnotations_KindCHECK(t *testing.T) {
	s := openSchemaStore(t)
	ctx := context.Background()

	it, err := s.InsertItem(ctx, makeSchemaItem("ext-ann-check", "check"))
	if err != nil {
		t.Fatalf("InsertItem: %v", err)
	}
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO annotations (item_id, kind, key, value, attached_at)
		 VALUES (?, 'bogus', 'k', NULL, ?)`,
		it.ID, time.Now().UTC().Unix(),
	)
	if err == nil {
		t.Fatalf("expected CHECK constraint violation for kind='bogus', got nil")
	}
}
