package core_test

// Tests: core.Annotate resolution semantics — internal-ID and
// source+external-ID reference forms both land on ONE annotation set,
// both entry kinds in one call are atomic, not-found taxonomy is
// distinguishable per reference form (and a failed call attaches
// nothing), and attached_at is stamped from Store's injected clock.
//
// Accumulation, idempotency, validation, and the SR-6 zero-queue
// contract live in annotate_accumulate_test.go.
//
// Corpus knowledge stays behind testkit constants (SR-10.1 /
// testkit/lint_test.go); the only literals below are synthetic strings
// deliberately outside the corpus (unknown IDs, wrong-source probes,
// user-supplied tag/key values).

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// annReadRow2b mirrors one annotations table row so tests can diff the
// on-disk state without depending on the ListItems ordering contract.
type annReadRow2b struct {
	ID         int64
	ItemID     int64
	Kind       string
	Key        string
	Value      sql.NullString
	AttachedAt int64
}

// readAnnotations2b returns every annotation row attached to itemID,
// ordered by ID ASC (insertion order). Used for exact-shape assertions
// against the store instead of round-tripping through ListItems.
func readAnnotations2b(t *testing.T, db *sql.DB, itemID int64) []annReadRow2b {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, item_id, kind, key, value, attached_at
		 FROM annotations
		 WHERE item_id = ?
		 ORDER BY id ASC`, itemID)
	if err != nil {
		t.Fatalf("readAnnotations2b: query: %v", err)
	}
	defer rows.Close()
	var out []annReadRow2b
	for rows.Next() {
		var r annReadRow2b
		if err := rows.Scan(&r.ID, &r.ItemID, &r.Kind, &r.Key, &r.Value, &r.AttachedAt); err != nil {
			t.Fatalf("readAnnotations2b: scan: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("readAnnotations2b: rows: %v", err)
	}
	return out
}

// countAnnotations2b counts every row in the annotations table across
// all items — the "no cross-item leakage" check pairs with per-item
// reads on the item under test.
func countAnnotations2b(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM annotations`).Scan(&n); err != nil {
		t.Fatalf("countAnnotations2b: %v", err)
	}
	return n
}

// pinClock2b installs a deterministic clock on the Store that returns
// the supplied time, truncated to whole seconds (the schema stores
// attached_at as a unix-seconds integer). Returns the truncated value
// so callers can assert equality without off-by-one flakes.
func pinClock2b(s *store.Store, ts time.Time) time.Time {
	t := ts.Truncate(time.Second).UTC()
	s.SetClock(func() time.Time { return t })
	return t
}

// TestAnnotate_ByInternalIDAttachesTagsAndEntries pins the base case:
// annotate by internal ID with one tag and one entry lands both rows
// on the item, attached_at comes from the injected clock, and a
// subsequent ListItems(WithAnnotations) round-trips them.
func TestAnnotate_ByInternalIDAttachesTagsAndEntries(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraOncallBoot)

	fixed := pinClock2b(h.Store, time.Date(2027, 3, 1, 12, 0, 0, 0, time.UTC))

	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Tags:    []string{"urgent"},
		Entries: []core.AnnotateEntry{{Key: "owner", Value: "alice"}},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Annotate: %v", err)
	}
	if res.ItemID != target.ID {
		t.Errorf("result ItemID = %d, want %d", res.ItemID, target.ID)
	}
	if len(res.NewTags) != 1 || res.NewTags[0] != "urgent" {
		t.Errorf("NewTags = %v, want [urgent]", res.NewTags)
	}
	if len(res.ExistingTags) != 0 {
		t.Errorf("ExistingTags = %v, want []", res.ExistingTags)
	}
	if len(res.NewEntries) != 1 || res.NewEntries[0] != (core.AnnotateEntry{Key: "owner", Value: "alice"}) {
		t.Errorf("NewEntries = %v, want [{owner alice}]", res.NewEntries)
	}
	if len(res.ExistingEntries) != 0 {
		t.Errorf("ExistingEntries = %v, want []", res.ExistingEntries)
	}

	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 2 {
		t.Fatalf("on-disk annotation rows = %d, want 2", len(rows))
	}
	for _, r := range rows {
		if r.AttachedAt != fixed.Unix() {
			t.Errorf("attached_at = %d, want %d (injected clock)", r.AttachedAt, fixed.Unix())
		}
	}

	// Round-trip through the read API to prove filterability without
	// needing a drain (SR-6 synchronous-visibility).
	items, err := h.Store.ListItems(ctx, store.ListFilter{
		Source: target.Source, Scope: target.Scope, WithAnnotations: true,
	})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	var seen *coretype.Item
	for i := range items {
		if items[i].ID == target.ID {
			seen = &items[i]
			break
		}
	}
	if seen == nil {
		t.Fatalf("ListItems: target item id %d not found", target.ID)
	}
	var sawTag, sawKV bool
	for _, a := range seen.Annotations {
		if !a.AttachedAt.Equal(fixed) {
			t.Errorf("read-back AttachedAt = %s, want %s", a.AttachedAt, fixed)
		}
		switch a.Kind {
		case coretype.AnnotationTag:
			if a.Key == "urgent" && a.Value == "" {
				sawTag = true
			}
		case coretype.AnnotationKV:
			if a.Key == "owner" && a.Value == "alice" {
				sawKV = true
			}
		}
	}
	if !sawTag || !sawKV {
		t.Errorf("round-trip missing kinds: sawTag=%v sawKV=%v (annotations=%+v)",
			sawTag, sawKV, seen.Annotations)
	}
}

// TestAnnotate_BothReferenceFormsLandOnSameSet proves the SR-6
// resolution guarantee: annotate by internal ID with one tag, then
// annotate by (source, external ID) with a second tag; both rows sit
// on the SAME item's annotation set.
func TestAnnotate_BothReferenceFormsLandOnSameSet(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemLaunchPRDSigned)
	pinClock2b(h.Store, time.Date(2027, 4, 1, 8, 0, 0, 0, time.UTC))

	// First call: internal-ID form.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{"by-id-tag"},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("Annotate by ID: %v", err)
	}
	// Second call: (source, external ID) form on the same item.
	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByExternal(target.Source, target.ExternalID),
		Tags: []string{"by-ext-tag"},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Annotate by external: %v", err)
	}
	if res.ItemID != target.ID {
		t.Errorf("external-form result ItemID = %d, want %d (same internal item)",
			res.ItemID, target.ID)
	}

	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	sort.Strings(keys)
	want := []string{"by-ext-tag", "by-id-tag"}
	if len(keys) != len(want) || keys[0] != want[0] || keys[1] != want[1] {
		t.Errorf("annotation keys on target = %v, want %v (both reference forms must land on one set)",
			keys, want)
	}
}

// TestAnnotate_BothKindsInOneCallAtomic pins the "one transaction"
// contract on Store.AttachAnnotations: a single Annotate call carrying
// both tags AND entries writes them all under one attached_at, and a
// concurrent reader either sees the whole set or nothing (asserted via
// the invariant "all rows share the injected timestamp").
func TestAnnotate_BothKindsInOneCallAtomic(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemSecPhishReport)
	fixed := pinClock2b(h.Store, time.Date(2027, 5, 15, 10, 30, 0, 0, time.UTC))

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{"triaged", "sev2"},
		Entries: []core.AnnotateEntry{
			{Key: "assignee", Value: "bob"},
			{Key: "component", Value: "auth"},
		},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("Annotate: %v", err)
	}

	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 4 {
		t.Fatalf("on-disk rows = %d, want 4 (2 tags + 2 entries in one tx)", len(rows))
	}
	for _, r := range rows {
		if r.AttachedAt != fixed.Unix() {
			t.Errorf("row %+v carries attached_at %d, want %d (all rows share one tx timestamp)",
				r, r.AttachedAt, fixed.Unix())
		}
	}
}

// TestAnnotate_NotFoundTaxonomy pins the three distinguishable
// not-found variants: unknown internal ID, unknown external ID, and a
// valid external ID under the wrong source. Each returns a distinct
// typed error wrapping ErrItemNotFound, and every failing call leaves
// the annotations table row count unchanged (no partial writes).
func TestAnnotate_NotFoundTaxonomy(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	real := h.Item(testkit.ItemInfraOncallBoot)

	// Baseline: total annotation row count across the whole DB. Every
	// failing branch below must leave this untouched.
	before := countAnnotations2b(t, h.Store.DB())

	t.Run("unknown_internal_id", func(t *testing.T) {
		_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByID(9_999_999),
			Tags: []string{"nope"},
		}, testkit.OpenVisibility)
		if err == nil {
			t.Fatalf("Annotate: expected error, got nil")
		}
		var byID *core.ItemNotFoundByIDError
		if !errors.As(err, &byID) {
			t.Errorf("err = %v, want *ItemNotFoundByIDError", err)
		}
		if byID != nil && byID.ID != 9_999_999 {
			t.Errorf("ItemNotFoundByIDError.ID = %d, want 9999999", byID.ID)
		}
		if !errors.Is(err, core.ErrItemNotFound) {
			t.Errorf("err does not unwrap to ErrItemNotFound: %v", err)
		}
	})

	t.Run("unknown_external_id", func(t *testing.T) {
		_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal(testkit.SourceSlackfake, "no-such-external-id-xyz"),
			Tags: []string{"nope"},
		}, testkit.OpenVisibility)
		if err == nil {
			t.Fatalf("Annotate: expected error, got nil")
		}
		var byExt *core.ItemNotFoundByExternalIDError
		if !errors.As(err, &byExt) {
			t.Errorf("err = %v, want *ItemNotFoundByExternalIDError", err)
		}
		if byExt != nil && (byExt.Source != testkit.SourceSlackfake || byExt.ExternalID != "no-such-external-id-xyz") {
			t.Errorf("ItemNotFoundByExternalIDError = %+v, want {slackfake, no-such-external-id-xyz}", byExt)
		}
		if !errors.Is(err, core.ErrItemNotFound) {
			t.Errorf("err does not unwrap to ErrItemNotFound: %v", err)
		}
		// Distinguishable from the by-ID variant.
		var byID *core.ItemNotFoundByIDError
		if errors.As(err, &byID) {
			t.Errorf("external-id error erroneously matched *ItemNotFoundByIDError: %v", err)
		}
	})

	t.Run("valid_external_id_wrong_source", func(t *testing.T) {
		// real.ExternalID is a legitimate corpus external ID; pairing
		// it with a bogus source must fail as (source, external) is
		// the compound key.
		_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal("bogus-source-2b", real.ExternalID),
			Tags: []string{"nope"},
		}, testkit.OpenVisibility)
		if err == nil {
			t.Fatalf("Annotate: expected error, got nil")
		}
		var byExt *core.ItemNotFoundByExternalIDError
		if !errors.As(err, &byExt) {
			t.Fatalf("err = %v, want *ItemNotFoundByExternalIDError", err)
		}
		if byExt.Source != "bogus-source-2b" || byExt.ExternalID != real.ExternalID {
			t.Errorf("error carried %+v, want source=bogus-source-2b externalID=%q",
				byExt, real.ExternalID)
		}
	})

	after := countAnnotations2b(t, h.Store.DB())
	if before != after {
		t.Errorf("annotation row count changed across failed calls: before=%d after=%d (failed Annotate must attach nothing)",
			before, after)
	}
}
