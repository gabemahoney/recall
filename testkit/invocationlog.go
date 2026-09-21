package testkit

// Typed invocation-log readers + the BreakInvocationLog forced-failure
// fixture (SR-1.1, SR-9.3). Migration 006 lays down invocation_log (one
// row per rejected CLI/MCP invocation — a parse/validation/dispatch/
// schema/handler rejection that never minted a request_id and produced no
// results). The production WRITE path is the sole property of
// internal/store (invocationlog.go); this file is the sole TESTKIT READ
// path for that table, so no test outside package testkit hand-writes SQL
// against it (SR-9.3). Task 2's core record-rejection wrapper tests reach
// the table through the helpers here (exception: in-package internal/store
// tests, which cannot import testkit — import cycle).
//
// # Two readers, one shape
//
// ReadInvocationLog takes a *store.Store and is the in-process path: a
// unit or core test that already holds an open store reads the live handle
// directly. ReadInvocationLogStateDir takes a state-dir PATH and is the
// acceptance path: a test that only knows a ServeHarness.StateDir — where
// a separate `recall serve` subprocess owns the writer handle — opens its
// OWN reader handle against the same SQLite file. Both return the
// identical typed shape (InvocationLogEntry) in the same deterministic
// order so a test can switch sources without reshaping its assertions.
// (No Count helper: len() of the reader result suffices.)
//
// # WAL-safe reads under a live serve handle
//
// ReadInvocationLogStateDir opens a SECOND handle via store.Open — the
// same door the resident subprocess used — so the DSN, driver name, and
// per-connection PRAGMAs (journal_mode=WAL, foreign_keys=ON, busy_timeout,
// synchronous=NORMAL) are BYTE-IDENTICAL to the writer's. This mirrors
// ReadQueryLogStateDir in querylog.go. Because the database is in WAL mode
// (verifyWAL enforces it at every Open), a reader never blocks on the
// resident writer and vice versa: the reader sees the last committed
// snapshot without taking the write lock. The reader handle is opened,
// drained into typed structs, and closed inside the call, so it never
// outlives the read and can't leak past the test.
//
// # Break via a table rename, not testkit.DBFault
//
// BreakInvocationLog renames the invocation_log table out from under a
// LIVE store handle so the next InsertInvocationLog on that handle fails
// at the SQL layer ("no such table: invocation_log"). testkit.DBFault is
// NOT the mechanism: DBFault is availability-probe machinery that nil-swaps
// the *sql.DB fed to availability.ProbeDB and cannot make a specific WRITE
// fail. To force the invocation-log write itself to error, the table it
// targets must actually be absent, so BreakInvocationLog performs a real
// DDL rename via Store.DB() under the live handle. The rename (rather than
// DROP) is reversible: RestoreInvocationLog puts the table back. The change
// is real on-disk schema, not an in-memory fault, so t.Cleanup should call
// RestoreInvocationLog if the same state dir is reused.

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// InvocationLogEntry is one invocation_log row (SR-1.1) as read back for
// assertions: a rejected CLI or MCP invocation. ToolName is the sole
// nullable column (SR-1.1) — NULL for CLI rows, the MCP tool name for MCP
// rows — and is modeled with sql.NullString so a CLI row's NULL round-trips
// faithfully instead of masquerading as an empty string. The remaining
// columns (id, timestamp, raw_input, error_text) are NOT NULL and carry
// plain typed fields.
//
// Surface and RejectionClass carry the core constant types (core.Surface,
// core.RejectionClass), not bare strings, so assertions compare against
// core.SurfaceCLI / core.RejectionCLIParse / etc. rather than enum-label
// literals — the same no-literals discipline querylog.go's QueryLogEntry
// follows for Surface.
type InvocationLogEntry struct {
	ID             int64               // invocation_log.id (AUTOINCREMENT PK)
	Timestamp      int64               // unix seconds, caller-supplied; NOT NULL
	Surface        core.Surface        // cli | mcp; NOT NULL
	RejectionClass core.RejectionClass // closed 5-value enum (SR-2.1); NOT NULL
	ToolName       sql.NullString      // nullable; NULL for CLI rows
	RawInput       string              // CLI argv JSON array | MCP verbatim args; NOT NULL
	ErrorText      string              // rejection error text; NOT NULL
}

// ReadInvocationLog returns every invocation_log row from the given open
// store in deterministic order (by id ascending, which is insertion order
// under the AUTOINCREMENT PK). It reads the live handle directly — callable
// with a testkit Handle.Store — and performs no writes.
func ReadInvocationLog(ctx context.Context, s *store.Store) ([]InvocationLogEntry, error) {
	if s == nil {
		return nil, fmt.Errorf("testkit.ReadInvocationLog: nil store")
	}
	return readInvocationLogDB(ctx, s.DB())
}

// ReadInvocationLogStateDir is the acceptance-path reader: it opens its own
// read handle against the SQLite file inside stateDir and returns every
// invocation_log row in the same deterministic order as ReadInvocationLog.
// It is WAL-safe to call while a separate `recall serve` subprocess holds
// the writer handle for that state dir (see the file header): the reader
// sees the last committed snapshot without blocking the writer.
//
// The reader handle is opened via store.Open — byte-identical DSN to the
// resident writer — and closed before return, so it never outlives the
// read.
func ReadInvocationLogStateDir(ctx context.Context, stateDir string) ([]InvocationLogEntry, error) {
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadInvocationLogStateDir: open %q: %w", stateDir, err)
	}
	defer func() { _ = s.Close() }()
	return readInvocationLogDB(ctx, s.DB())
}

// readInvocationLogDB is the shared scan used by both the *store.Store and
// the state-dir readers. Ordering by id ascending makes the result
// deterministic (insertion order under AUTOINCREMENT). The column list is
// spelled out so a schema drift surfaces as a scan error here rather than
// as a silent column-position bug.
func readInvocationLogDB(ctx context.Context, db *sql.DB) ([]InvocationLogEntry, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT id, timestamp, surface, rejection_class, tool_name, raw_input, error_text
		   FROM invocation_log
		  ORDER BY id ASC`)
	if err != nil {
		return nil, fmt.Errorf("testkit.ReadInvocationLog: query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []InvocationLogEntry
	for rows.Next() {
		var e InvocationLogEntry
		var surface, rejectionClass string
		if err := rows.Scan(
			&e.ID, &e.Timestamp, &surface, &rejectionClass, &e.ToolName,
			&e.RawInput, &e.ErrorText,
		); err != nil {
			return nil, fmt.Errorf("testkit.ReadInvocationLog: scan: %w", err)
		}
		e.Surface = core.Surface(surface)
		e.RejectionClass = core.RejectionClass(rejectionClass)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("testkit.ReadInvocationLog: rows: %w", err)
	}
	return out, nil
}

// BreakInvocationLog is the SR-9.3 forced-write-failure fixture: it renames
// the invocation_log table out from under a LIVE store handle so the next
// InsertInvocationLog on that handle fails at the SQL layer ("no such
// table: invocation_log"). This is how a test drives the invocation-log
// capture write into a genuine write failure to exercise the core wrapper's
// failure isolation (SR-1.3) — the wrapper swallows a logging failure so it
// cannot abort the surrounding invocation — WITHOUT stubbing the store or
// mocking the driver. See the file header on why a rename (not
// testkit.DBFault) is the mechanism.
//
// The rename executes on the SAME *sql.DB the store's write path uses, so
// the effect is immediate for that handle and any other reader/writer of
// the file. The change is real on-disk schema, not an in-memory fault, so
// t.Cleanup should call RestoreInvocationLog if the same state dir is
// reused.
func BreakInvocationLog(ctx context.Context, s *store.Store) error {
	if s == nil {
		return fmt.Errorf("testkit.BreakInvocationLog: nil store")
	}
	if _, err := s.DB().ExecContext(ctx,
		`ALTER TABLE invocation_log RENAME TO invocation_log_broken`); err != nil {
		return fmt.Errorf("testkit.BreakInvocationLog: rename invocation_log: %w", err)
	}
	return nil
}

// RestoreInvocationLog reverses BreakInvocationLog by renaming the table
// back to invocation_log, so a test can verify the capture write recovers
// once the forced fault is cleared. Safe to defer / register with
// t.Cleanup.
func RestoreInvocationLog(ctx context.Context, s *store.Store) error {
	if s == nil {
		return fmt.Errorf("testkit.RestoreInvocationLog: nil store")
	}
	if _, err := s.DB().ExecContext(ctx,
		`ALTER TABLE invocation_log_broken RENAME TO invocation_log`); err != nil {
		return fmt.Errorf("testkit.RestoreInvocationLog: rename invocation_log_broken: %w", err)
	}
	return nil
}
