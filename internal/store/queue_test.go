// pending_work queue tests: durability across reopen, the enqueued_at
// clock seam, the kind and status CHECK constraints, and the claim
// order after store.RetryPendingLast, plus per-kind claims and counts under
// an older mixed-kind backlog. The workers' use of the queue is tested in
// internal/worker.
package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// TestQueue_EnqueueDurableAcrossReopen writes pending work, closes the
// store, reopens the same state dir, and asserts the row is still there
// with its fields intact.
func TestQueue_EnqueueDurableAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	s1 := openSchemaStoreAt(t, dir)

	// One standalone enqueue.
	standaloneEnq := time.Unix(1_700_000_001, 0).UTC()
	if err := s1.EnqueuePending(ctx, PendingWork{
		Kind:        coretype.PendingChunk,
		PayloadJSON: `{"item_id":42}`,
		EnqueuedAt:  standaloneEnq,
	}); err != nil {
		t.Fatalf("EnqueuePending: %v", err)
	}

	// One "insert item + enqueue in same tx" — the atomic path.
	inlineEnq := time.Unix(1_700_000_002, 0).UTC()
	if _, err := s1.InsertItem(ctx,
		makeSchemaItem("ext-q-1", "with-pending"),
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

	s2 := openSchemaStoreAt(t, dir)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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
	s := openSchemaStore(t)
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

func TestQueue_PerKindClaimsAndCounts(t *testing.T) {
	s := openSchemaStore(t)
	ctx := t.Context()
	const backlog = 4096
	// All semantic work predates propagation, including the terminal rows.
	csExec(t, s.DB(), `WITH RECURSIVE backlog(n) AS (
		VALUES(1) UNION ALL SELECT n + 1 FROM backlog WHERE n < ?
	) INSERT INTO pending_work (kind, payload_json, enqueued_at, status)
		SELECT CASE WHEN n % 2 = 0 THEN 'embed' ELSE 'chunk' END, '{}', n, 'pending' FROM backlog`, backlog)

	wantClaims := map[coretype.PendingKind][]PendingRow{}
	for _, kind := range []coretype.PendingKind{coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		// Insert the latest first so timestamp order differs from ID order;
		// the remaining pending rows tie and must follow ascending ID order.
		for i, seed := range []struct {
			at     int64
			status string
		}{
			{20_000, "pending"}, {10_000, "pending"}, {10_000, "pending"}, {10_000, "pending"},
			{9_000, "in_progress"}, {9_000, "done"}, {9_000, "done"},
			{9_000, "failed"}, {9_000, "failed"}, {9_000, "failed"},
		} {
			payload := fmt.Sprintf(`{"kind":%q,"row":%d}`, kind, i)
			res := csExec(t, s.DB(), `INSERT INTO pending_work (kind, payload_json, enqueued_at, status) VALUES (?, ?, ?, ?)`,
				string(kind), payload, seed.at, seed.status)
			id, err := res.LastInsertId()
			if err != nil {
				t.Fatal(err)
			}
			if seed.status == "pending" {
				wantClaims[kind] = append(wantClaims[kind], PendingRow{
					ID: id, Kind: kind, PayloadJSON: payload, EnqueuedAt: time.Unix(seed.at, 0).UTC(),
				})
			}
		}
	}
	counts := func(kind coretype.PendingKind, want PendingCounts) {
		t.Helper()
		if got, err := s.CountPending(ctx, kind); err != nil || got != want {
			t.Fatalf("CountPending(%q) = %+v, %v; want %+v, nil", kind, got, err, want)
		}
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		counts(kind, PendingCounts{Pending: 4, InProgress: 1, Done: 2, Failed: 3})
		rows := wantClaims[kind]
		// The excluded set spans the oldest eligible row and another kind.
		exclude := []int64{rows[1].ID, 1}
		for _, i := range []int{2, 3, 0} {
			if got, ok, err := s.ClaimPending(ctx, kind, exclude); err != nil || !ok || got != rows[i] {
				t.Fatalf("ClaimPending(%q, exclusions) = %+v, %v, %v; want %+v", kind, got, ok, err, rows[i])
			}
		}
		if got, ok, err := s.ClaimPending(ctx, kind, exclude); err != nil || ok || got != (PendingRow{}) {
			t.Fatalf("ClaimPending(%q, all remaining excluded) = %+v, %v, %v", kind, got, ok, err)
		}
		counts(kind, PendingCounts{Pending: 1, InProgress: 4, Done: 2, Failed: 3})
		if got, ok, err := s.ClaimPending(ctx, kind, nil); err != nil || !ok || got != rows[1] {
			t.Fatalf("ClaimPending(%q, nil) = %+v, %v, %v; want %+v", kind, got, ok, err, rows[1])
		}
		if got, ok, err := s.ClaimPending(ctx, kind, nil); err != nil || ok || got != (PendingRow{}) {
			t.Fatalf("ClaimPending(%q, drained) = %+v, %v, %v", kind, got, ok, err)
		}
		counts(kind, PendingCounts{InProgress: 5, Done: 2, Failed: 3})
	}
	// Propagation must leave every row of the paused semantic queues pending.
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
		counts(kind, PendingCounts{Pending: backlog / 2})
	}
	counts(coretype.PendingSummary, PendingCounts{})
}

// TestQueue_RetryPendingLast pins the claim order after a retry
// RetryPendingLast puts a claimed row back behind every other
// pending row of its kind, so ClaimPending takes each of those first,
// and never moves a row earlier than it was. Each case seeds rows by
// kind, enqueued_at and status, retries one, and checks that row's
// enqueued_at and status and the order in which ClaimPending then
// returns the chunk rows.
func TestQueue_RetryPendingLast(t *testing.T) {
	const chunk, embed = coretype.PendingChunk, coretype.PendingEmbed
	type seed struct {
		kind   coretype.PendingKind
		at     int64
		status string
	}
	cases := []struct {
		name       string
		rows       []seed
		retry      int    // index of the row to retry
		wantAt     int64  // its enqueued_at afterwards
		wantStatus string // its status afterwards; "" means pending
		wantOrder  []int  // indexes of the chunk rows ClaimPending returns, in order
	}{
		{
			name:      "moves_behind_every_pending_row",
			rows:      []seed{{chunk, 100, "in_progress"}, {chunk, 200, "pending"}, {chunk, 300, "pending"}},
			retry:     0,
			wantAt:    301,
			wantOrder: []int{1, 2, 0},
		},
		{
			name:      "lone_row_keeps_its_place",
			rows:      []seed{{chunk, 100, "in_progress"}},
			retry:     0,
			wantAt:    100,
			wantOrder: []int{0},
		},
		{
			name:      "never_moves_earlier",
			rows:      []seed{{chunk, 100, "pending"}, {chunk, 500, "in_progress"}},
			retry:     1,
			wantAt:    500,
			wantOrder: []int{0, 1},
		},
		{
			name: "ignores_other_kinds_and_rows_not_pending",
			rows: []seed{
				{chunk, 100, "in_progress"}, {chunk, 150, "pending"}, {embed, 900, "pending"},
				{chunk, 800, "in_progress"}, {chunk, 700, "done"}, {chunk, 600, "failed"},
			},
			retry:     0,
			wantAt:    151,
			wantOrder: []int{1, 0},
		},
		{
			name:      "pending_row_untouched",
			rows:      []seed{{chunk, 100, "pending"}, {chunk, 200, "pending"}},
			retry:     0,
			wantAt:    100,
			wantOrder: []int{0, 1},
		},
		{
			name:       "done_row_untouched",
			rows:       []seed{{chunk, 100, "done"}, {chunk, 200, "pending"}},
			retry:      0,
			wantAt:     100,
			wantStatus: "done",
			wantOrder:  []int{1},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := openSchemaStore(t)
			ctx := context.Background()
			ids := make([]int64, len(c.rows))
			index := map[int64]int{}
			for i, r := range c.rows {
				res, err := s.DB().ExecContext(ctx,
					`INSERT INTO pending_work (kind, payload_json, enqueued_at, status) VALUES (?, '{}', ?, ?)`,
					string(r.kind), r.at, r.status)
				if err != nil {
					t.Fatalf("seed row %d: %v", i, err)
				}
				if ids[i], err = res.LastInsertId(); err != nil {
					t.Fatalf("seed row %d id: %v", i, err)
				}
				index[ids[i]] = i
			}

			if err := s.RetryPendingLast(ctx, ids[c.retry]); err != nil {
				t.Fatalf("RetryPendingLast: %v", err)
			}

			var at int64
			var status string
			if err := s.DB().QueryRowContext(ctx,
				`SELECT enqueued_at, status FROM pending_work WHERE id = ?`, ids[c.retry],
			).Scan(&at, &status); err != nil {
				t.Fatalf("read retried row: %v", err)
			}
			wantStatus := c.wantStatus
			if wantStatus == "" {
				wantStatus = "pending"
			}
			if at != c.wantAt || status != wantStatus {
				t.Fatalf("retried row = (enqueued_at %d, %s), want (%d, %s)", at, status, c.wantAt, wantStatus)
			}

			var order []int
			for {
				row, ok, err := s.ClaimPending(ctx, chunk, nil)
				if err != nil {
					t.Fatalf("ClaimPending: %v", err)
				}
				if !ok {
					break
				}
				order = append(order, index[row.ID])
			}
			if len(order) != len(c.wantOrder) {
				t.Fatalf("claim order = %v, want %v", order, c.wantOrder)
			}
			for i := range order {
				if order[i] != c.wantOrder[i] {
					t.Fatalf("claim order = %v, want %v", order, c.wantOrder)
				}
			}
		})
	}
}
