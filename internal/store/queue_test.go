package store

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// TestQueue_EnqueueDurableAcrossReopen writes pending work, closes the
// store, reopens the same state dir, and asserts the row is still there
// with its fields intact (SR-1.7).
func TestQueue_EnqueueDurableAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	s1 := openStoreBAt(t, dir)

	// One standalone enqueue.
	standaloneEnq := time.Unix(1_700_000_001, 0).UTC()
	if err := s1.EnqueuePending(ctx, PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: `{"item_id":42}`,
		EnqueuedAt:  standaloneEnq,
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}

	// One "insert item + enqueue in same tx" — the SR-1.7 atomic path.
	inlineEnq := time.Unix(1_700_000_002, 0).UTC()
	if _, err := s1.InsertItem(ctx,
		makeItemB("ext-q-1", "with-pending"),
		PendingWork{
			Kind:        coretype.PendingEmbed,
			PayloadJSON: `{"model":"x"}`,
			EnqueuedAt:  inlineEnq,
		},
	); err != nil {
		t.Fatalf("InsertItem+pending: %v", err)
	}

	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2 := openStoreBAt(t, dir)
	defer s2.Close()

	rows, err := s2.DB().QueryContext(ctx,
		`SELECT kind, payload_json, enqueued_at, status
		 FROM pending_work
		 ORDER BY id ASC`,
	)
	if err != nil {
		t.Fatalf("select pending_work: %v", err)
	}
	defer rows.Close()

	type row struct {
		kind, payload, status string
		enqueuedAt            int64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.kind, &r.payload, &r.enqueuedAt, &r.status); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 rows after reopen, got %d: %+v", len(got), got)
	}

	if got[0].kind != string(coretype.PendingChunk) ||
		got[0].payload != `{"item_id":42}` ||
		got[0].enqueuedAt != standaloneEnq.Unix() ||
		got[0].status != "pending" {
		t.Errorf("standalone row wrong: %+v", got[0])
	}
	if got[1].kind != string(coretype.PendingEmbed) ||
		got[1].payload != `{"model":"x"}` ||
		got[1].enqueuedAt != inlineEnq.Unix() ||
		got[1].status != "pending" {
		t.Errorf("inline row wrong: %+v", got[1])
	}
}

// TestQueue_ZeroEnqueuedAtUsesInstalledClock pins the clock seam in
// enqueuePendingTx: with a frozen clock installed and a zero EnqueuedAt,
// the persisted enqueued_at must equal the clock's sentinel instant.
// The sentinel is deliberately far from any plausible wall-clock now(),
// so reverting the fix to a direct time.Now() call makes this equality
// un-passable — a durable deterministic guard against regression.
func TestQueue_ZeroEnqueuedAtUsesInstalledClock(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// Sentinel: 2001-09-09 01:46:40 UTC — decades from now(), so no
	// wall-clock stamp can accidentally satisfy the assertion below.
	sentinel := time.Unix(1_000_000_000, 0).UTC()
	s.SetClock(func() time.Time { return sentinel })

	if err := s.EnqueuePending(ctx, PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: `{"item_id":7}`,
		// EnqueuedAt left zero on purpose — must fall back to the clock.
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}

	var enqueuedAt int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT enqueued_at FROM pending_work WHERE kind = ?`,
		string(coretype.PendingChunk),
	).Scan(&enqueuedAt); err != nil {
		t.Fatalf("select enqueued_at: %v", err)
	}
	if enqueuedAt != sentinel.Unix() {
		t.Errorf("zero EnqueuedAt did not use installed clock: got enqueued_at=%d, want sentinel=%d",
			enqueuedAt, sentinel.Unix())
	}
}

// TestQueue_ExplicitEnqueuedAtWinsOverClock asserts the upstream-timestamp
// contract: an explicit non-zero EnqueuedAt is persisted verbatim even
// when a (different) clock is installed. The clock is only the zero-value
// fallback, never an override.
func TestQueue_ExplicitEnqueuedAtWinsOverClock(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	clockInstant := time.Unix(1_000_000_000, 0).UTC()
	s.SetClock(func() time.Time { return clockInstant })

	explicit := time.Unix(1_700_000_123, 0).UTC()
	if err := s.EnqueuePending(ctx, PendingWork{
		Kind:        coretype.PendingEmbed,
		PayloadJSON: `{"model":"x"}`,
		EnqueuedAt:  explicit,
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}

	var enqueuedAt int64
	if err := s.DB().QueryRowContext(ctx,
		`SELECT enqueued_at FROM pending_work WHERE kind = ?`,
		string(coretype.PendingEmbed),
	).Scan(&enqueuedAt); err != nil {
		t.Fatalf("select enqueued_at: %v", err)
	}
	if enqueuedAt != explicit.Unix() {
		t.Errorf("explicit EnqueuedAt lost to clock: got enqueued_at=%d, want explicit=%d (clock=%d)",
			enqueuedAt, explicit.Unix(), clockInstant.Unix())
	}
}

// TestQueue_KindCHECK guards CHECK(kind IN (…)) at the schema level.
func TestQueue_KindCHECK(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	_, err := s.DB().ExecContext(ctx,
		`INSERT INTO pending_work (kind, payload_json, enqueued_at, status)
		 VALUES ('nonsense', '{}', ?, 'pending')`,
		time.Now().UTC().Unix(),
	)
	if err == nil {
		t.Fatalf("expected CHECK violation for pending_work.kind='nonsense', got nil")
	}
}

// TestQueue_StatusCHECK guards CHECK(status IN (…)).
func TestQueue_StatusCHECK(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	_, err := s.DB().ExecContext(ctx,
		`INSERT INTO pending_work (kind, payload_json, enqueued_at, status)
		 VALUES ('chunk', '{}', ?, 'weird')`,
		time.Now().UTC().Unix(),
	)
	if err == nil {
		t.Fatalf("expected CHECK violation for pending_work.status='weird', got nil")
	}
}

// TestQueue_AllKindsAccepted asserts every coretype.PendingKind constant is
// accepted by the CHECK constraint — pins the enumeration end to end.
func TestQueue_AllKindsAccepted(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	for _, k := range []coretype.PendingKind{
		coretype.PendingChunk,
		coretype.PendingEmbed,
		coretype.PendingEditPropagate,
		coretype.PendingDeletePropagate,
	} {
		if err := s.EnqueuePending(ctx, PendingWork{Kind: k, PayloadJSON: `{}`}); err != nil {
			t.Errorf("EnqueuePending(%q): %v", k, err)
		}
	}
}
