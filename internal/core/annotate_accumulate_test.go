package core_test

// Tests: core.Annotate accumulation, idempotency, validation, and the
// SR-6 no-async-window contract on the pending-work queue.
//
// Contract citations (SR-1.6): annotations accumulate; nothing at
// runtime removes them except the item-delete cascade. Re-attaching an
// identical tag or exact (key,value) pair is a success no-op and
// PRESERVES the original attached_at — updating it would be a covert
// mutation. Attaching the same key with a DIFFERENT value accumulates
// as an additional row (multi-valued keys) — overwriting the older
// value would be a covert delete. Empty tag / empty key are rejected;
// empty VALUE is explicitly allowed (key-exists marker).
//
// Contract citation (SR-6): annotate is synchronous and touches
// neither the pending-work queue nor the embedder. Every call —
// success OR failure — leaves pending_work byte-for-byte identical.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// pendingRow2b captures one pending_work row for byte-exact diffing
// across an annotate call (SR-6 no-async-window pin).
type pendingRow2b struct {
	ID         int64
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

func snapshotPending2b(t *testing.T, db *sql.DB) []pendingRow2b {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, kind, payload_json, enqueued_at, status
		 FROM pending_work
		 ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot pending_work: %v", err)
	}
	defer rows.Close()
	var out []pendingRow2b
	for rows.Next() {
		var r pendingRow2b
		if err := rows.Scan(&r.ID, &r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("scan pending: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("pending rows err: %v", err)
	}
	return out
}

func assertPendingUnchanged2b(t *testing.T, before, after []pendingRow2b) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("pending_work row count changed: before=%d after=%d (SR-6: annotate must not touch the queue)",
			len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("pending_work row %d mutated across annotate:\n  before=%+v\n  after= %+v",
				i, before[i], after[i])
		}
	}
}

// TestAnnotate_MultiCallerAccumulate proves two sequential Annotate
// calls (as distinct callers would issue) both persist and the second
// never clobbers the first — SR-1.6 accumulate-forever posture.
func TestAnnotate_MultiCallerAccumulate(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraTerraDrift)
	pinClock2b(h.Store, time.Date(2027, 6, 1, 9, 0, 0, 0, time.UTC))

	// Caller A.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Tags:    []string{"caller-a-tag"},
		Entries: []core.AnnotateEntry{{Key: "reviewer", Value: "alice"}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("caller A: %v", err)
	}
	// Caller B — different tags and entries.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Tags:    []string{"caller-b-tag"},
		Entries: []core.AnnotateEntry{{Key: "reviewer", Value: "bob"}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("caller B: %v", err)
	}

	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 4 {
		t.Fatalf("row count = %d, want 4 (2 tags + 2 kv accumulated)", len(rows))
	}
	// Assert every input landed — no clobber, no covert overwrite of
	// the same key with a different value.
	want := map[string]string{
		"caller-a-tag|":  "tag",
		"caller-b-tag|":  "tag",
		"reviewer|alice": "kv",
		"reviewer|bob":   "kv",
	}
	for _, r := range rows {
		val := ""
		if r.Value.Valid {
			val = r.Value.String
		}
		key := r.Key + "|" + val
		wantKind, ok := want[key]
		if !ok {
			t.Errorf("unexpected row %+v", r)
			continue
		}
		if r.Kind != wantKind {
			t.Errorf("row %s kind = %q, want %q", key, r.Kind, wantKind)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Errorf("missing rows after accumulation: %v", want)
	}
}

// TestAnnotate_SameKeyDifferentValueAccumulates pins the multi-valued
// key contract (SR-1.6): attaching K=v1 then K=v2 leaves BOTH rows.
// Overwriting v1 would be a covert delete.
func TestAnnotate_SameKeyDifferentValueAccumulates(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraCanaryFlag)
	pinClock2b(h.Store, time.Date(2027, 6, 2, 9, 0, 0, 0, time.UTC))

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: "label", Value: "v1"}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("first: %v", err)
	}
	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: "label", Value: "v2"}},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(res.NewEntries) != 1 || len(res.ExistingEntries) != 0 {
		t.Errorf("second call outcome: NewEntries=%v ExistingEntries=%v; want the second entry to be NEW (multi-valued key)",
			res.NewEntries, res.ExistingEntries)
	}

	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (both label values retained)", len(rows))
	}
	sawV1, sawV2 := false, false
	for _, r := range rows {
		if r.Kind != "kv" || r.Key != "label" {
			t.Errorf("unexpected row %+v", r)
			continue
		}
		switch r.Value.String {
		case "v1":
			sawV1 = true
		case "v2":
			sawV2 = true
		}
	}
	if !sawV1 || !sawV2 {
		t.Errorf("sawV1=%v sawV2=%v — both must persist (SR-1.6 multi-valued keys)", sawV1, sawV2)
	}
}

// TestAnnotate_DuplicateTagIsIdempotentNoOp: re-attaching an identical
// tag is a success no-op. Row count unchanged. Original attached_at
// preserved (proven by advancing the injected clock between calls —
// if the store re-stamped, the row's attached_at would move forward).
// Contract: SR-1.6 idempotent set semantics.
func TestAnnotate_DuplicateTagIsIdempotentNoOp(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraRedisFail)

	t0 := time.Date(2027, 7, 1, 10, 0, 0, 0, time.UTC)
	pinClock2b(h.Store, t0)

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{"dup-tag"},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("first: %v", err)
	}
	rowsBefore := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rowsBefore) != 1 {
		t.Fatalf("precondition: rows=%d want 1", len(rowsBefore))
	}
	origAttachedAt := rowsBefore[0].AttachedAt
	origID := rowsBefore[0].ID

	// Advance the injected clock — a mutation would surface here.
	t1 := t0.Add(48 * time.Hour)
	pinClock2b(h.Store, t1)

	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{"dup-tag"},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(res.NewTags) != 0 || len(res.ExistingTags) != 1 || res.ExistingTags[0] != "dup-tag" {
		t.Errorf("result: NewTags=%v ExistingTags=%v; want the duplicate to be reported existing",
			res.NewTags, res.ExistingTags)
	}

	rowsAfter := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rowsAfter) != 1 {
		t.Fatalf("row count changed: before=%d after=%d (idempotent re-attach must not add a row)",
			len(rowsBefore), len(rowsAfter))
	}
	if rowsAfter[0].ID != origID {
		t.Errorf("row ID changed: before=%d after=%d (idempotent re-attach must not replace the row)",
			origID, rowsAfter[0].ID)
	}
	if rowsAfter[0].AttachedAt != origAttachedAt {
		t.Errorf("attached_at moved forward: before=%d after=%d (original must be preserved — SR-1.6)",
			origAttachedAt, rowsAfter[0].AttachedAt)
	}
	if rowsAfter[0].AttachedAt == t1.Unix() {
		t.Errorf("attached_at was re-stamped to the second call's clock (%d) — covert mutation",
			t1.Unix())
	}
}

// TestAnnotate_DuplicateEntryIsIdempotentNoOp: the (key,value) sibling
// of the tag case above — SR-1.6 idempotent set semantics for the
// kv-kind path.
func TestAnnotate_DuplicateEntryIsIdempotentNoOp(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraDeployRetro)

	t0 := time.Date(2027, 7, 2, 10, 0, 0, 0, time.UTC)
	pinClock2b(h.Store, t0)

	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: "owner", Value: "carol"}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("first: %v", err)
	}
	rowsBefore := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rowsBefore) != 1 {
		t.Fatalf("precondition: rows=%d want 1", len(rowsBefore))
	}
	origAttachedAt := rowsBefore[0].AttachedAt
	origID := rowsBefore[0].ID

	pinClock2b(h.Store, t0.Add(72*time.Hour))

	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{{Key: "owner", Value: "carol"}},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(res.NewEntries) != 0 || len(res.ExistingEntries) != 1 {
		t.Errorf("result: NewEntries=%v ExistingEntries=%v; want the duplicate reported existing",
			res.NewEntries, res.ExistingEntries)
	}
	if len(res.ExistingEntries) == 1 && res.ExistingEntries[0] != (core.AnnotateEntry{Key: "owner", Value: "carol"}) {
		t.Errorf("ExistingEntries[0] = %+v, want {owner carol}", res.ExistingEntries[0])
	}

	rowsAfter := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rowsAfter) != 1 {
		t.Fatalf("row count changed: before=%d after=%d (idempotent re-attach must not add a row)",
			len(rowsBefore), len(rowsAfter))
	}
	if rowsAfter[0].ID != origID {
		t.Errorf("row ID changed: before=%d after=%d", origID, rowsAfter[0].ID)
	}
	if rowsAfter[0].AttachedAt != origAttachedAt {
		t.Errorf("attached_at moved forward: before=%d after=%d (SR-1.6: preserve original)",
			origAttachedAt, rowsAfter[0].AttachedAt)
	}
}

// TestAnnotate_EmptyCallRejected pins the decided contract: a call
// with zero tags AND zero entries is rejected as EmptyAnnotateError
// wrapping ErrEmptyAnnotate. (Zero-payload annotate is almost
// certainly a caller mistake.)
func TestAnnotate_EmptyCallRejected(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraCostAlert)

	_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref: core.ItemRefByID(target.ID),
	}, testkit.OpenVisibility)
	if err == nil {
		t.Fatalf("expected EmptyAnnotateError, got nil")
	}
	var empty *core.EmptyAnnotateError
	if !errors.As(err, &empty) {
		t.Errorf("err = %v, want *EmptyAnnotateError", err)
	}
	if !errors.Is(err, core.ErrEmptyAnnotate) {
		t.Errorf("err does not unwrap to ErrEmptyAnnotate: %v", err)
	}
}

// TestAnnotate_EmptyTagRejected pins the input validation: an
// empty/whitespace-only tag is rejected as InvalidAnnotationInputError
// with Field == "tag" naming the offending input's index.
func TestAnnotate_EmptyTagRejected(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraCacheWarmup)

	cases := []struct {
		name string
		tag  string
	}{
		{"empty_string", ""},
		{"whitespace_only", "   "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
				Ref:  core.ItemRefByID(target.ID),
				Tags: []string{"good-tag", tc.tag},
			}, testkit.OpenVisibility)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			var iv *core.InvalidAnnotationInputError
			if !errors.As(err, &iv) {
				t.Fatalf("err = %v, want *InvalidAnnotationInputError", err)
			}
			if iv.Field != "tag" {
				t.Errorf("Field = %q, want %q", iv.Field, "tag")
			}
			if iv.Index != 1 {
				t.Errorf("Index = %d, want 1 (offending tag position)", iv.Index)
			}
			if !errors.Is(err, core.ErrInvalidAnnotationInput) {
				t.Errorf("err does not unwrap to ErrInvalidAnnotationInput: %v", err)
			}
			// Failure must attach nothing — including the earlier
			// "good-tag" from the same call.
			rows := readAnnotations2b(t, h.Store.DB(), target.ID)
			for _, r := range rows {
				if r.Kind == "tag" && r.Key == "good-tag" {
					t.Errorf("failed Annotate leaked partial write: %+v", r)
				}
			}
		})
	}
}

// TestAnnotate_EmptyKeyRejected pins the entry validation: an empty
// key is rejected. The offending index appears in the error.
func TestAnnotate_EmptyKeyRejected(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemInfraRunbookMerge)

	_, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref: core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{
			{Key: "good-key", Value: "v"},
			{Key: "", Value: "also-bad"},
		},
	}, testkit.OpenVisibility)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	var iv *core.InvalidAnnotationInputError
	if !errors.As(err, &iv) {
		t.Fatalf("err = %v, want *InvalidAnnotationInputError", err)
	}
	if iv.Field != "key" {
		t.Errorf("Field = %q, want %q", iv.Field, "key")
	}
	if iv.Index != 1 {
		t.Errorf("Index = %d, want 1", iv.Index)
	}
	if !strings.Contains(iv.Error(), "key") {
		t.Errorf("Error() = %q, want to name the offending input", iv.Error())
	}

	// Failed call attaches nothing.
	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 0 {
		t.Errorf("failed Annotate attached %d rows; want 0", len(rows))
	}
}

// TestAnnotate_EmptyValueSucceeds pins that empty VALUE is explicitly
// allowed — the SR-1.6 "key-exists marker" pattern (e.g. --set K=).
func TestAnnotate_EmptyValueSucceeds(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemLaunchBetaInvites)
	pinClock2b(h.Store, time.Date(2027, 8, 1, 0, 0, 0, 0, time.UTC))

	res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref: core.ItemRefByID(target.ID),
		Entries: []core.AnnotateEntry{
			{Key: "seen", Value: ""},
		},
	}, testkit.OpenVisibility)
	if err != nil {
		t.Fatalf("Annotate: %v", err)
	}
	if len(res.NewEntries) != 1 {
		t.Fatalf("NewEntries = %v, want the empty-value entry landed as new", res.NewEntries)
	}
	rows := readAnnotations2b(t, h.Store.DB(), target.ID)
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	if rows[0].Kind != "kv" || rows[0].Key != "seen" {
		t.Errorf("row = %+v, want kind=kv key=seen", rows[0])
	}
	// The value column must carry an empty string (NOT NULL) — the tag
	// path uses NULL; the kv-empty path uses "".
	if !rows[0].Value.Valid || rows[0].Value.String != "" {
		t.Errorf("value = %+v, want non-NULL empty string (kv empty-value marker)", rows[0].Value)
	}
}

// TestAnnotate_NeverEnqueuesPendingWork is the SR-6 no-async-window
// pin: every Annotate invocation (success OR failure) leaves the
// pending_work queue byte-for-byte identical. Load already writes
// ingest-side chunk/embed rows, so any accidental annotate-side write
// would show up in the row diff.
func TestAnnotate_NeverEnqueuesPendingWork(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()
	target := h.Item(testkit.ItemSecAuditScope)
	pinClock2b(h.Store, time.Date(2027, 9, 1, 0, 0, 0, 0, time.UTC))

	before := snapshotPending2b(t, h.Store.DB())
	if len(before) == 0 {
		t.Fatalf("test setup: expected Load to enqueue pending work, got 0 rows")
	}

	// A representative sweep of shapes — success (tags+entries),
	// duplicate no-op, validation failure, resolution failure — must
	// all leave the queue untouched.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:     core.ItemRefByID(target.ID),
		Tags:    []string{"queue-check-tag"},
		Entries: []core.AnnotateEntry{{Key: "qc-key", Value: "qc-val"}},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("Annotate success sweep: %v", err)
	}
	// Duplicate (idempotent no-op).
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(target.ID),
		Tags: []string{"queue-check-tag"},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("Annotate duplicate sweep: %v", err)
	}
	// Validation failure.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref: core.ItemRefByID(target.ID),
	}, testkit.OpenVisibility); err == nil {
		t.Fatalf("empty-call sweep: expected rejection, got nil")
	}
	// Resolution failure.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(9_999_999),
		Tags: []string{"queue-check-tag"},
	}, testkit.OpenVisibility); err == nil {
		t.Fatalf("unknown-id sweep: expected rejection, got nil")
	}

	after := snapshotPending2b(t, h.Store.DB())
	assertPendingUnchanged2b(t, before, after)
}

// _ silences unused import warnings if a future refactor drops the
// store import from every direct helper above — the imports stay in
// place for future accumulation-suite additions.
var _ = store.ListFilter{}
