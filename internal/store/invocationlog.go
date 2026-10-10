package store

// Invocation-log write API (SR-1.2, SR-6.2). Migration 006 lays down
// invocation_log (one row per rejected CLI/MCP invocation). This file is
// the sole production write path for that table; the internal/core
// record-rejection wrapper (SR-1.3) is its one caller. The read side
// lives in testkit.
//
// # Caller-supplied time
//
// Like querylog.go, this API does NOT stamp time.Now(): the timestamp is
// caller-supplied unix seconds. The core seam owns time semantics, and
// injecting the timestamp keeps store tests deterministic without an
// injectable clock.
//
// # Plain-string enums (no core import)
//
// Surface and RejectionClass are plain string fields, following the
// querylog.go precedent. internal/core imports internal/store, so store
// importing core's typed Surface / rejection-class constants would be an
// import cycle; callers convert the typed core constants to strings at
// the seam (SR-2.2). The store validates neither enum beyond the schema's
// NOT NULL — values are caller-stamped constants, not derived here.
//
// # Atomicity and cap eviction (SR-6.2)
//
// InsertInvocationLog runs the insert AND the cap eviction in ONE
// transaction via BeginTx with a deferred rollback. After inserting the
// new row it deletes rows beyond the caller-supplied cap, oldest-first by
// ascending id, so the table never exceeds the cap across transaction
// boundaries and a failure before commit leaves neither a new row nor a
// partial eviction. The cap is caller-supplied (the store consults no
// config); a cap <= 0 is a wrapped error, never a silently-undefined API.
//
// # Failure isolation
//
// Every driver error surfaces as a wrapped error
// ("store.InsertInvocationLog: step: %w"); nothing is swallowed here.
// Swallowing a logging failure so it cannot abort the surrounding
// invocation is the core wrapper's job (SR-1.3).

import (
	"context"
	"database/sql"
	"fmt"
)

// InvocationLogRecord is one invocation_log row (SR-1.1): a rejected CLI
// or MCP invocation. Surface and RejectionClass are plain strings (see
// the file header on the no-core-import rationale). ToolName is nullable
// via sql.NullString (following QueryLogRecord): NULL for CLI rows, the
// MCP tool name for MCP rows. Timestamp is caller-supplied unix seconds
// (the store never calls time.Now()); id is generated.
type InvocationLogRecord struct {
	Timestamp      int64          // caller-supplied unix seconds
	Surface        string         // cli | mcp (caller-stamped constant)
	RejectionClass string         // closed five-value enum (SR-2.1)
	ToolName       sql.NullString // nullable; NULL for CLI rows
	RawInput       string         // CLI argv JSON array | MCP args ({} for mcp_dispatch)
	ErrorText      string         // rejection error text
}

// InsertInvocationLog writes one invocation_log row and evicts rows
// beyond cap in a single transaction (SR-6.2): after the insert it
// deletes the oldest rows by ascending id until the table holds at most
// cap rows, then commits. Any error before commit leaves neither the new
// row nor a partial eviction on disk.
//
// cap is the caller-supplied retention cap (the store consults no
// config). A cap <= 0 returns a wrapped error naming the problem — the
// API is never silently undefined.
//
// The record's Timestamp is used verbatim; the store performs no time
// arithmetic and no enum validation beyond the schema's NOT NULL. Every
// driver error surfaces as a wrapped error
// ("store.InsertInvocationLog: step: %w") — nothing is swallowed, so the
// core caller decides whether a logging failure aborts the invocation.
func (s *Store) InsertInvocationLog(ctx context.Context, rec InvocationLogRecord, cap int) error {
	if cap <= 0 {
		return fmt.Errorf("store.InsertInvocationLog: cap must be positive, got %d", cap)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.InsertInvocationLog: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO invocation_log (
			timestamp, surface, rejection_class, tool_name, raw_input, error_text
		) VALUES (?, ?, ?, ?, ?, ?)`,
		rec.Timestamp, rec.Surface, rec.RejectionClass, rec.ToolName, rec.RawInput, rec.ErrorText,
	); err != nil {
		return fmt.Errorf("store.InsertInvocationLog: insert log: %w", err)
	}

	// Cap eviction (SR-6.2): delete the oldest rows by ascending id so
	// the table holds at most cap rows. Runs in the same transaction as
	// the insert, so the row count never exceeds cap across transaction
	// boundaries and a failure leaves neither the new row nor a partial
	// eviction.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM invocation_log
		 WHERE id IN (
			SELECT id FROM invocation_log
			ORDER BY id DESC
			LIMIT -1 OFFSET ?
		 )`,
		cap,
	); err != nil {
		return fmt.Errorf("store.InsertInvocationLog: evict: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.InsertInvocationLog: commit: %w", err)
	}
	return nil
}
