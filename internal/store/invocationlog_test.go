package store

// Behavioural tests for the typed invocation-log write API (SR-1.1,
// SR-6.2) in invocationlog.go: InsertInvocationLog. This file asserts the
// OBSERVABLE behaviour of that method — insert happy path, round-trip
// column fidelity across both surfaces (including tool_name preserved as
// SQL NULL for CLI rows and non-NULL for MCP rows), the DECIDED empty-
// arguments raw_input representation ({}), transactional cap eviction
// (survivors are exactly the newest ids) with the at/below-cap boundary,
// the cap <= 0 wrapped error, and mid-transaction atomicity (a failing
// eviction rolls back the insert and any partial eviction).
//
// It deliberately does NOT re-assert schema/migration shape (table
// presence, column set, constraints) — that is schema_test.go's scope
// (migration 006). Verification reads use raw SQL through s.DB()
// (querylog_test.go precedent); shared helpers (openStoreB) come from
// schema_test.go in this same package.

import (
	"context"
	"database/sql"
	"testing"
)

// baseInvocationLogRecord returns a fully-populated CLI-style
// InvocationLogRecord. Callers override individual fields for the case
// under test. ToolName defaults to the CLI shape (NULL) so the non-NULL
// MCP case is an explicit override.
func baseInvocationLogRecord() InvocationLogRecord {
	return InvocationLogRecord{
		Timestamp:      1_700_000_123,
		Surface:        "cli",
		RejectionClass: "cli_parse",
		ToolName:       sql.NullString{},
		RawInput:       `["recall","search"]`,
		ErrorText:      "unknown flag",
	}
}

// countInvocationLog returns the total number of invocation_log rows.
func countInvocationLog(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM invocation_log`,
	).Scan(&n); err != nil {
		t.Fatalf("count invocation_log: %v", err)
	}
	return n
}

// invocationLogIDs returns all invocation_log ids in ascending order.
func invocationLogIDs(t *testing.T, s *Store) []int64 {
	t.Helper()
	rows, err := s.DB().QueryContext(context.Background(),
		`SELECT id FROM invocation_log ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("select invocation_log ids: %v", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate ids: %v", err)
	}
	return ids
}

// TestInsertInvocationLog_HappyPath covers the happy path: a record
// inserted through the typed API lands exactly one row.
func TestInsertInvocationLog_HappyPath(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	if err := s.InsertInvocationLog(ctx, baseInvocationLogRecord(), 100); err != nil {
		t.Fatalf("InsertInvocationLog: %v", err)
	}
	if got := countInvocationLog(t, s); got != 1 {
		t.Fatalf("row count after insert: got %d want 1", got)
	}
}

// TestInsertInvocationLog_RoundTripFidelity covers SR-1.1 column
// fidelity across both surfaces: every column written through the typed
// API reads back identically. The CLI row's tool_name must be preserved
// as SQL NULL (not coerced to empty string); the MCP row carries a
// non-NULL tool_name. Both surface values (cli, mcp) are exercised.
func TestInsertInvocationLog_RoundTripFidelity(t *testing.T) {
	cli := baseInvocationLogRecord()

	mcp := InvocationLogRecord{
		Timestamp:      1_700_000_456,
		Surface:        "mcp",
		RejectionClass: "mcp_schema",
		ToolName:       sql.NullString{String: "recall_search", Valid: true},
		RawInput:       `{"query":"who owns billing"}`,
		ErrorText:      "missing required field",
	}

	cases := []struct {
		name string
		rec  InvocationLogRecord
	}{
		{"cli_null_tool_name", cli},
		{"mcp_non_null_tool_name", mcp},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openStoreB(t)
			ctx := context.Background()

			if err := s.InsertInvocationLog(ctx, tc.rec, 100); err != nil {
				t.Fatalf("InsertInvocationLog: %v", err)
			}

			var got InvocationLogRecord
			if err := s.DB().QueryRowContext(ctx,
				`SELECT timestamp, surface, rejection_class, tool_name, raw_input, error_text
				 FROM invocation_log ORDER BY id DESC LIMIT 1`,
			).Scan(
				&got.Timestamp, &got.Surface, &got.RejectionClass,
				&got.ToolName, &got.RawInput, &got.ErrorText,
			); err != nil {
				t.Fatalf("read back invocation_log: %v", err)
			}

			if got.Timestamp != tc.rec.Timestamp {
				t.Errorf("timestamp: got %d want %d", got.Timestamp, tc.rec.Timestamp)
			}
			if got.Surface != tc.rec.Surface {
				t.Errorf("surface: got %q want %q", got.Surface, tc.rec.Surface)
			}
			if got.RejectionClass != tc.rec.RejectionClass {
				t.Errorf("rejection_class: got %q want %q", got.RejectionClass, tc.rec.RejectionClass)
			}
			if got.ToolName.Valid != tc.rec.ToolName.Valid {
				t.Errorf("tool_name validity: got valid=%v want valid=%v (%+v)", got.ToolName.Valid, tc.rec.ToolName.Valid, got.ToolName)
			}
			if got.ToolName.Valid && got.ToolName.String != tc.rec.ToolName.String {
				t.Errorf("tool_name: got %q want %q", got.ToolName.String, tc.rec.ToolName.String)
			}
			if got.RawInput != tc.rec.RawInput {
				t.Errorf("raw_input: got %q want %q", got.RawInput, tc.rec.RawInput)
			}
			if got.ErrorText != tc.rec.ErrorText {
				t.Errorf("error_text: got %q want %q", got.ErrorText, tc.rec.ErrorText)
			}
		})
	}
}

// TestInsertInvocationLog_EmptyArgumentsRawInput pins the DECIDED
// empty-arguments representation for the whole plan: an MCP tool call
// with no arguments is stored with raw_input as the literal {}. The
// store writes what it is given verbatim; this pins that the two-byte
// literal round-trips exactly (no coercion to "" or "null").
func TestInsertInvocationLog_EmptyArgumentsRawInput(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	rec := InvocationLogRecord{
		Timestamp:      1_700_000_789,
		Surface:        "mcp",
		RejectionClass: "mcp_schema",
		ToolName:       sql.NullString{String: "recall_search", Valid: true},
		RawInput:       `{}`,
		ErrorText:      "missing required field",
	}
	if err := s.InsertInvocationLog(ctx, rec, 100); err != nil {
		t.Fatalf("InsertInvocationLog: %v", err)
	}

	var rawInput string
	if err := s.DB().QueryRowContext(ctx,
		`SELECT raw_input FROM invocation_log ORDER BY id DESC LIMIT 1`,
	).Scan(&rawInput); err != nil {
		t.Fatalf("read back raw_input: %v", err)
	}
	if rawInput != `{}` {
		t.Errorf("empty-arguments raw_input: got %q want %q", rawInput, `{}`)
	}
}

// TestInsertInvocationLog_CapEviction covers transactional cap eviction
// (SR-6.2): with a small cap, exceeding it leaves exactly cap rows and
// the survivors are exactly the newest rows by ascending id — the oldest
// ids are evicted, not the newest.
func TestInsertInvocationLog_CapEviction(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	const cap = 3
	const inserts = 6

	var allIDs []int64
	for i := 0; i < inserts; i++ {
		rec := baseInvocationLogRecord()
		rec.Timestamp = int64(1_700_000_000 + i)
		if err := s.InsertInvocationLog(ctx, rec, cap); err != nil {
			t.Fatalf("InsertInvocationLog #%d: %v", i, err)
		}
		// Capture this insert's id before it can be evicted by a later one.
		var id int64
		if err := s.DB().QueryRowContext(ctx,
			`SELECT MAX(id) FROM invocation_log`).Scan(&id); err != nil {
			t.Fatalf("read max id #%d: %v", i, err)
		}
		allIDs = append(allIDs, id)
	}

	if got := countInvocationLog(t, s); got != cap {
		t.Fatalf("row count after exceeding cap: got %d want %d", got, cap)
	}

	// Survivors are exactly the newest `cap` ids by ascending id.
	want := allIDs[inserts-cap:]
	got := invocationLogIDs(t, s)
	if len(got) != len(want) {
		t.Fatalf("survivor count: got %d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("survivor ids: got %v want %v (newest by id)", got, want)
			break
		}
	}
}

// TestInsertInvocationLog_NoEvictionAtOrBelowCap covers the boundary: no
// row is evicted while the table holds at most cap rows. After inserting
// exactly cap rows the count equals cap and every insert survives.
func TestInsertInvocationLog_NoEvictionAtOrBelowCap(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	const cap = 3

	for i := 0; i < cap; i++ {
		if err := s.InsertInvocationLog(ctx, baseInvocationLogRecord(), cap); err != nil {
			t.Fatalf("InsertInvocationLog #%d: %v", i, err)
		}
		// Below-cap on early inserts, at-cap on the last: never over.
		if got := countInvocationLog(t, s); got != i+1 {
			t.Fatalf("row count after insert #%d: got %d want %d (no premature eviction)", i, got, i+1)
		}
	}

	if got := countInvocationLog(t, s); got != cap {
		t.Fatalf("row count at cap: got %d want %d", got, cap)
	}
}

// TestInsertInvocationLog_NonPositiveCap covers the cap <= 0 contract: a
// non-positive cap returns a wrapped error and writes nothing. The API
// is never silently undefined.
func TestInsertInvocationLog_NonPositiveCap(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	for _, cap := range []int{0, -1} {
		if err := s.InsertInvocationLog(ctx, baseInvocationLogRecord(), cap); err == nil {
			t.Errorf("cap=%d: expected wrapped error, got nil", cap)
		}
	}
	if got := countInvocationLog(t, s); got != 0 {
		t.Errorf("non-positive cap wrote rows: got %d want 0", got)
	}
}

// TestInsertInvocationLog_MidTxFailureLeavesNothing covers SR-6.2
// atomicity: a failure inside the write transaction rolls the whole
// transaction back — no new row and no partial eviction survive — and
// the error propagates out of the store layer.
//
// The insert and the cap eviction both target invocation_log, so unlike
// the querylog precedent (which drops a dependent table) there is no
// second table to drop without destroying the evidence. Instead a BEFORE
// INSERT trigger raises inside the transaction: the insert step fails,
// the table stays intact, and the seeded rows are still readable to
// prove nothing was added and no eviction ran.
func TestInsertInvocationLog_MidTxFailureLeavesNothing(t *testing.T) {
	s := openStoreB(t)
	ctx := context.Background()

	// Seed rows that a successful over-cap insert WOULD evict, so a leaked
	// partial eviction would be observable as a missing seed row.
	const cap = 2
	for i := 0; i < cap; i++ {
		rec := baseInvocationLogRecord()
		rec.Timestamp = int64(1_700_000_000 + i)
		if err := s.InsertInvocationLog(ctx, rec, cap); err != nil {
			t.Fatalf("seed InsertInvocationLog #%d: %v", i, err)
		}
	}
	before := invocationLogIDs(t, s)

	// A trigger that aborts every insert forces the insert step to fail
	// inside the transaction while leaving the table (and its rows) intact.
	if _, err := s.DB().ExecContext(ctx,
		`CREATE TRIGGER invocation_log_block_insert
		 BEFORE INSERT ON invocation_log
		 BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatalf("create blocking trigger: %v", err)
	}

	// This insert exceeds cap, so on success it would both add a row and
	// evict the oldest seed row. The trigger aborts it instead.
	rec := baseInvocationLogRecord()
	rec.Timestamp = 1_700_000_999
	if err := s.InsertInvocationLog(ctx, rec, cap); err == nil {
		t.Fatalf("expected InsertInvocationLog to fail under blocking trigger, got nil")
	}

	// Drop the trigger so the verification read is unobstructed.
	if _, err := s.DB().ExecContext(ctx, `DROP TRIGGER invocation_log_block_insert`); err != nil {
		t.Fatalf("drop blocking trigger: %v", err)
	}

	// Neither a new row nor a partial eviction: the seed rows are exactly
	// as they were before the failed transaction.
	after := invocationLogIDs(t, s)
	if len(after) != len(before) {
		t.Fatalf("row count changed by failed tx: got %d want %d (no new row, no eviction)", len(after), len(before))
	}
	for i := range before {
		if after[i] != before[i] {
			t.Fatalf("seed ids changed by failed tx: got %v want %v", after, before)
		}
	}
}
