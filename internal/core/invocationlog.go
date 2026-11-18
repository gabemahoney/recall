package core

// Record-rejection assembly + failure-swallowing write seam.
//
// This file is the core-side machinery every surface uses to record a
// rejected invocation: it turns the typed values a hook site stamps
// (Surface, RejectionClass, tool name, raw input, error text, timestamp,
// retention cap) into the store's plain-string InvocationLogRecord
// (stringification happens ONLY here) and wraps the store
// InsertInvocationLog write in a swallowing helper that CANNOT return an
// error. It is the SOLE way cmd/recall and internal/mcp reach the
// invocation-log write path: cmd/recall never imports internal/store, and
// internal/mcp reaches it through an injected
// closure built over this seam.
//
// # swallow contract (pinned by the wrappers below)
//
//   - No error return: recording a rejection CANNOT fail the surrounding
//     invocation. The wrapper returns nothing; the caller's in-flight
//     result and error are untouched regardless of the write outcome.
//   - No mutation: these helpers observe only; they never read or rewrite
//     the served result or the propagated error.
//   - nil store is a silent no-op (in-process / test callers).
//   - Diagnostics are best-effort and side-channel: on a store-write
//     failure the wrapper writes AT MOST one line to the diagnostics
//     writer when the caller set one, and zero bytes on ANY stream
//     (stdout AND stderr) when the writer is nil. A failing diagnostic
//     write is itself swallowed (noteRejectionFailure, the sibling of
//     noteLogFailure).
//   - The retention cap is caller-supplied and threaded straight to the
//     store; core never consults internal/config (the RECALL_QUERY_LOG
//     resolution-at-binding precedent). A surface bug that passes a
//     cap <= 0 yields a store error the wrapper swallows like any other —
//     consistent with non-fatality, acceptable by this contract.

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	"github.com/gabemahoney/recall/internal/store"
)

// InvocationLogInputs bundles the typed values a hook site stamps when it
// records a rejected invocation. It is the core-typed counterpart of the
// store's plain-string InvocationLogRecord; buildInvocationLogRecord is
// the single seam that stringifies the typed constants. It is exported
// because the surfaces that record rejections (cmd/recall's CLI funnel and
// cmd/recall/serve.go's MCP rejection-recorder closure) live outside
// internal/core and pass this bundle to RecordRejection / RecordRejectionStateDir.
type InvocationLogInputs struct {
	Surface        Surface        // resolved label (cli | mcp)
	RejectionClass RejectionClass // stamped constant
	ToolName       string         // MCP tool name; empty ⇒ SQL NULL (CLI rows)
	RawInput       string         // hook's raw input (none for mcp_dispatch); empty ⇒ {} here
	ErrorText      string         // rejection error text
	Timestamp      int64          // caller-supplied unix seconds (items convention)
	Cap            int            // caller-supplied retention cap
}

// buildInvocationLogRecord assembles the invocation_log record from
// the typed inputs, mirroring buildQueryLogRecord. This is the ONE place
// the typed core constants are stringified for the store and the
// SINGLE normalization point for empty/nil raw input → the literal {}
// (pinned for the whole plan; hook sites rely on this builder and never
// normalize themselves). The MCP schema and handler hooks pass the
// submitted arguments verbatim; the dispatch hook passes none, so every
// mcp_dispatch row stores {}; the CLI funnel passes its redacted argv,
// cut after an unknown command name. An absent tool name (empty string) becomes a
// SQL NULL tool_name; a present name is stored verbatim.
func buildInvocationLogRecord(in InvocationLogInputs) store.InvocationLogRecord {
	rawInput := in.RawInput
	if rawInput == "" {
		rawInput = "{}"
	}
	rec := store.InvocationLogRecord{
		Timestamp:      in.Timestamp,
		Surface:        string(in.Surface),
		RejectionClass: string(in.RejectionClass),
		RawInput:       rawInput,
		ErrorText:      in.ErrorText,
	}
	if in.ToolName != "" {
		rec.ToolName = sql.NullString{String: in.ToolName, Valid: true}
	}
	return rec
}

// RecordRejection is the in-process, failure-swallowing wrapper around the
// store.InsertInvocationLog, mirroring swallowInsertQueryLog. It is the
// in-process seam the MCP rejection-recorder closure (cmd/recall/serve.go)
// binds over the Runtime's store handle. Per the contract
// pinned in this file's header it CANNOT return an error: on a store-write
// failure it writes at most one line to diag (when non-nil) and returns. A
// nil store is a silent no-op. The caller's in-flight result and error are
// untouched no matter the outcome — a surface bug passing Cap <= 0 yields a
// store error that is swallowed here like any other.
func RecordRejection(ctx context.Context, s *store.Store, diag io.Writer, in InvocationLogInputs) {
	if s == nil {
		return // No store to record to (in-process/test caller); silent.
	}
	rec := buildInvocationLogRecord(in)
	if err := s.InsertInvocationLog(ctx, rec, in.Cap); err != nil {
		noteRejectionFailure(diag, in.Surface, in.RejectionClass, err)
	}
}

// RecordRejectionStateDir is the CLI one-shot analogue of
// QueryPageStateDir: it opens the store, records the rejection via the
// swallow wrapper, and closes — but it deliberately DIVERGES from
// QueryPageStateDir by swallowing EVERY failure, including the store-open
// failure QueryPageStateDir returns. A rejection that cannot be recorded
// (unresolvable state dir, open failure, write failure, close failure) is
// silently unrecorded; this variant never returns an error and never
// blocks a rejection from being reported to the user. It writes at most
// one diagnostics line on a store-write failure when diag is non-nil, and
// zero bytes on ANY stream when diag is nil. A readOnly selection skips the
// open entirely and diagnoses the dropped row, even without an existing DB.
func RecordRejectionStateDir(ctx context.Context, stateDir string, diag io.Writer, in InvocationLogInputs, readOnly ...StateDirReadOnly) {
	if len(readOnly) > 0 && readOnly[0] {
		noteRejectionFailure(diag, in.Surface, in.RejectionClass, store.ErrReadOnly)
		return
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return // Open failure is swallowed (rejection silently unrecorded).
	}
	defer func() { _ = s.Close() }()
	RecordRejection(ctx, s, diag, in)
}

// noteRejectionFailure writes the single best-effort diagnostics line the
// contract permits for a failed rejection record, the sibling of
// noteLogFailure. Its fields are rejection-appropriate — surface and
// class, no request_id (a rejected invocation never mints a chain id). A
// nil writer (the silent default) drops it; a failing write is itself
// swallowed so the diagnostics side channel never disturbs the served
// invocation.
func noteRejectionFailure(diag io.Writer, surface Surface, class RejectionClass, err error) {
	if diag == nil {
		return
	}
	_, _ = fmt.Fprintf(diag, "recall invocation-log: insert failed for surface %s class %s: %v\n",
		surface, class, err)
}
