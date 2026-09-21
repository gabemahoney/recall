package acceptance

// Forced-write-failure and logging-off invocation-log acceptance for the MCP
// side of SR-8.4 / SR-5.1 (epic t1.d9w.ph, task t2.d9w.ph.s7, subtask
// t3.d9w.ph.s7.q8). This file proves TWO negative postures about the SR-5
// invocation-log recorder as seen across a LIVE `recall serve` Streamable HTTP
// surface: a forced write failure is invisible to the client, and a
// logging-off server is structurally the pre-feature server.
//
// # What "byte-identical (scoped per SR-8.3)" means here (PM-pinned)
//
// The two rejections this file drives — a schema-boundary violation
// (RejectionMCPSchema) and a handler-level validation rejection
// (RejectionMCPHandler) — surface as tool errors: CallToolResult.IsError=true
// with a self-descriptive TextContent block, NOT JSON-RPC error objects (that
// is the mcp_dispatch / unknown-tool shape covered by
// invocation_log_dispatch_test.go). SR-8.3's "byte-identical" principle is
// therefore applied to the TOOL-ERROR RESULT CONTENT — the IsError flag plus
// the concatenated TextContent bytes — and NOT to any JSON-RPC error object
// (there is none) or the session / SSE transport framing (excluded by
// construction: we compare only the decoded result, never the wire envelope).
//
// # Forced write failure (TestInvocationLogForcedWriteFailure_*)
//
// A LOGGING-ON resident subprocess has the recorder-bearing middleware
// installed (it rides the SR-7 RECALL_QUERY_LOG gate — config.QueryLogOn), so a
// schema or handler rejection WOULD write an invocation_log row. We force that
// write to fail by renaming the table out from under the resident's shared
// SQLite file:
//
//   - Break mechanism (documented seam choice): we open a SECOND store.Open
//     handle on the resident's state dir — the WAL-safe reader/writer pattern
//     testkit documents (byte-identical DSN/PRAGMAs to the resident's writer,
//     journal_mode=WAL so neither handle blocks the other) — and call
//     testkit.BreakInvocationLog through it. The break is a real on-disk DDL
//     RENAME (invocation_log -> invocation_log_broken), so it is immediately
//     visible to the resident's writer handle: the resident's next
//     InsertInvocationLog fails at the SQL layer. t.Cleanup calls
//     RestoreInvocationLog through the same handle and closes it. We chose the
//     live-second-handle break (rather than break-before-launch) because the
//     resident is already up via startMCPServeEnv, and a second handle needs no
//     changes to that shared launch seam.
//
// With the table broken, each rejection response must be identical (scoped as
// above) to the SAME call against a LOGGING-OFF control run — the recorder's
// write failure is swallowed (SR-1.3) and cannot perturb the client-visible
// tool error. The server keeps serving (a well-formed browse still succeeds),
// and zero rows persist from the broken window.
//
// # Logging-off run (TestInvocationLogLoggingOff_*)
//
// A resident with RECALL_QUERY_LOG off (config.QueryLogOff via env passthrough)
// installs a nil recorder, so no row is ever written for the same two calls.
// Its rejection responses are identical to the logging-on-broken responses (row
// absence is the ONLY difference between the three postures), and its
// invocation_log carries zero rows.
//
// # Precedent
//
// Shape follows query_log_off_switch_test.go's baseline-vs-off comparisons and
// invocation_log_dispatch_test.go's logging-on-vs-off wire control, adapted
// from JSON-RPC error-object identity to tool-error result identity. Rejection
// arguments (unknown mode; k over core.MaxK) mirror
// mcp_query_test.go's TestMCPQuery_InvalidArgumentsReturnIsError, which pins
// the same two IsError shapes.

import (
	"context"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// invocationRejectionCase names a tool-error-producing recall_query call and
// the rejection class it exercises. Both cases reach the handler as fresh
// (cursorless) queries via callRecallQuery — which injects the SR-5.2 default
// intent — so neither trips the intent-required refusal before its intended
// gate. schema fires at the registration boundary (mode enum) BEFORE the
// handler runs; handler fires inside handleQuery (k over the cap). The args
// carry no corpus literals (a bogus mode value and an out-of-range k), so the
// SR-10.1 no-literals lint does not apply.
type invocationRejectionCase struct {
	name string
	// class is documentary: it records which SR-5 rejection class the call
	// exercises so a reader can map the case to core.RejectionMCPSchema /
	// core.RejectionMCPHandler without re-deriving it from the args.
	class core.RejectionClass
	args  map[string]any
}

// invocationRejectionCases are the two IsError shapes the forced-failure and
// logging-off proofs drive on every posture. Built once from core.MaxK so the
// handler case stays past the cap if the cap ever changes, and reused across
// all three servers so each posture answers the identical calls.
func invocationRejectionCases() []invocationRejectionCase {
	return []invocationRejectionCase{
		{
			// Schema boundary: a value outside the retrieval-mode enum is
			// rejected by the registration-time schemaValidator (reshaped to the
			// shared "not a valid retrieval mode" wording), stamping mcp_schema.
			name:  "schema_unknown_mode",
			class: core.RejectionMCPSchema,
			args:  map[string]any{"mode": "not-a-recall-mode", "text": "x"},
		},
		{
			// Handler validation: k above core.MaxK passes the schema (an
			// integer) but is rejected inside handleQuery's runtime cap check,
			// stamping mcp_handler.
			name:  "handler_k_over_cap",
			class: core.RejectionMCPHandler,
			args:  map[string]any{"mode": "browse", "k": core.MaxK + 1},
		},
	}
}

// toolErrorSnapshot is the SR-8.3-scoped view of a rejection response: the
// IsError flag and the concatenated TextContent bytes, and NOTHING else (no
// StructuredContent, no session/SSE framing, no JSON-RPC envelope). Two
// snapshots comparing equal is the "byte-identical (scoped)" claim for a
// tool-error result.
type toolErrorSnapshot struct {
	isError bool
	text    string
}

// snapshotToolError reduces a CallToolResult to its scoped tool-error view. It
// fatals if the result is not an error, because these calls MUST reject —
// comparing the responses of two calls that did not both fail would be
// meaningless.
func snapshotToolError(t *testing.T, label string, res *sdk.CallToolResult) toolErrorSnapshot {
	t.Helper()
	if !res.IsError {
		t.Fatalf("%s: expected a tool error (IsError=true); got IsError=false payload=%s",
			label, textOf(res))
	}
	return toolErrorSnapshot{isError: res.IsError, text: textOf(res)}
}

// brokenInvocationLog is the second-handle break fixture returned by
// breakResidentInvocationLog. It owns the WAL-safe store handle used to break
// and restore the resident's invocation_log table. restore() renames the table
// back exactly once (guarded so a caller can restore explicitly mid-test and
// the deferred cleanup then no-ops), so the "zero rows persist" read can run on
// the restored table inside the test body while cleanup still leaves a reused
// state dir whole.
type brokenInvocationLog struct {
	store    *store.Store
	restored bool
}

// breakResidentInvocationLog opens a SECOND store.Open handle on the resident's
// state dir (the WAL-safe pattern testkit documents — byte-identical DSN/PRAGMAs
// to the resident writer, WAL so neither handle blocks the other) and renames
// the invocation_log table out from under the resident's writer via
// testkit.BreakInvocationLog. The rename is a real on-disk DDL change, so the
// resident's next InsertInvocationLog fails at the SQL layer. It registers a
// t.Cleanup that restores the table (if not already restored) and closes the
// handle, so a reused state dir is left whole and the second handle never
// outlives the test.
func breakResidentInvocationLog(t *testing.T, stateDir string) *brokenInvocationLog {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open(%q) for BreakInvocationLog: %v", stateDir, err)
	}
	if err := testkit.BreakInvocationLog(ctx, s); err != nil {
		_ = s.Close()
		t.Fatalf("testkit.BreakInvocationLog: %v", err)
	}
	b := &brokenInvocationLog{store: s}
	t.Cleanup(func() {
		b.restore(t)
		_ = s.Close()
	})
	return b
}

// restore renames the invocation_log table back exactly once. Idempotent so an
// explicit mid-test restore and the deferred cleanup restore don't double-fire
// the rename (which would fail: the source table would already be gone).
func (b *brokenInvocationLog) restore(t *testing.T) {
	t.Helper()
	if b.restored {
		return
	}
	if err := testkit.RestoreInvocationLog(context.Background(), b.store); err != nil {
		t.Errorf("testkit.RestoreInvocationLog: %v", err)
	}
	b.restored = true
}

// assertNoInvocationRows fails if the invocation_log at stateDir carries any
// row. Read through the testkit state-dir reader (no hand-rolled SQL), it is
// the zero-rows-persist claim for both the broken window and the logging-off
// run. RestoreInvocationLog must have already run for a broken state dir, so
// this is called before the break (on the off/control dirs) or on a state dir
// whose table is intact.
func assertNoInvocationRows(t *testing.T, label, stateDir string) {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("%s: ReadInvocationLogStateDir: %v", label, err)
	}
	if len(rows) != 0 {
		t.Errorf("%s: invocation_log has %d row(s), want 0", label, len(rows))
	}
}

// assertServerServes issues a well-formed browse recall_query on the live
// session and fails if it does not return a non-error page. This is the
// liveness half of SR-8.4: a swallowed recorder write failure must not crash
// the process or wedge the Streamable HTTP session.
func assertServerServes(t *testing.T, label string, mt *mcpTest) {
	t.Helper()
	k := 1
	res := callRecallQuery(t, mt, map[string]any{
		"mode":   "browse",
		"source": testkit.SourceSlackfake,
		"scope":  testkit.ChannelSecTriageRing,
		"k":      k,
	})
	if res.IsError {
		t.Fatalf("%s: well-formed recall_query returned IsError=true: %s", label, textOf(res))
	}
}

// TestInvocationLogForcedWriteFailure_ResponsesIdenticalToLoggingOff is the
// SR-8.4 forced-write-failure witness. Against a LOGGING-ON resident whose
// invocation_log table has been renamed away (so every recorder write fails and
// is swallowed per SR-1.3), each of the two rejection calls returns a
// tool-error result identical — scoped to IsError + TextContent bytes (SR-8.3
// principle applied to tool-error content) — to the SAME call against a
// LOGGING-OFF control resident. The broken server keeps serving, and zero rows
// persist from the broken window (the table is restored in cleanup before the
// final read, which therefore sees the empty original table).
func TestInvocationLogForcedWriteFailure_ResponsesIdenticalToLoggingOff(t *testing.T) {
	brokenMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOn})
	offMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOff})

	// Break the resident's invocation_log AFTER launch; cleanup restores it.
	broken := breakResidentInvocationLog(t, brokenMT.StateDir)

	// While the table is renamed away, the testkit reader (which reads the
	// invocation_log name) must error — proof the resident's writes during the
	// window truly had no table to land in.
	if _, err := testkit.ReadInvocationLogStateDir(context.Background(), brokenMT.StateDir); err == nil {
		t.Errorf("invocation_log readable during the broken window; expected the table to be renamed away")
	}

	for _, tc := range invocationRejectionCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			brokenSnap := snapshotToolError(t, "broken", callRecallQuery(t, brokenMT, tc.args))
			control := snapshotToolError(t, "logging-off control", callRecallQuery(t, offMT, tc.args))

			if brokenSnap.isError != control.isError {
				t.Errorf("%s (%s): IsError diverges between forced-failure and logging-off control: broken=%v off=%v",
					tc.name, tc.class, brokenSnap.isError, control.isError)
			}
			if brokenSnap.text != control.text {
				t.Errorf("%s (%s): tool-error text not identical between forced-failure and logging-off control\n--- broken ---\n%q\n--- off ---\n%q",
					tc.name, tc.class, brokenSnap.text, control.text)
			}
		})
	}

	// The broken server must still be serving after both rejections.
	assertServerServes(t, "broken", brokenMT)

	// Zero rows persist from the broken window: restore the renamed table and
	// read it. BreakInvocationLog RENAMES (not drops) the original table, so the
	// restored table is exactly the pre-break table — the writes attempted
	// during the window targeted the absent invocation_log name and failed, so
	// nothing durable landed. Restore explicitly here (the cleanup's guarded
	// restore then no-ops) so the read runs on a live invocation_log.
	broken.restore(t)
	assertNoInvocationRows(t, "forced-failure broken window", brokenMT.StateDir)
}

// TestInvocationLogLoggingOff_ZeroRowsAndResponsesUnchanged is the SR-5.1
// logging-off witness: a resident with RECALL_QUERY_LOG off installs a nil
// recorder, so the two rejection calls write ZERO invocation_log rows, and
// their tool-error responses are identical — scoped to IsError + TextContent
// bytes — to the SAME calls against a LOGGING-ON resident whose recorder write
// is forced to fail (row absence is the only difference between the postures).
func TestInvocationLogLoggingOff_ZeroRowsAndResponsesUnchanged(t *testing.T) {
	offMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOff})
	brokenMT := startMCPServeEnv(t, []string{config.QueryLogEnvVar + "=" + config.QueryLogOn})
	breakResidentInvocationLog(t, brokenMT.StateDir)

	for _, tc := range invocationRejectionCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			off := snapshotToolError(t, "logging-off", callRecallQuery(t, offMT, tc.args))
			broken := snapshotToolError(t, "logging-on broken", callRecallQuery(t, brokenMT, tc.args))

			if off.isError != broken.isError {
				t.Errorf("%s (%s): IsError diverges between logging-off and logging-on-broken: off=%v broken=%v",
					tc.name, tc.class, off.isError, broken.isError)
			}
			if off.text != broken.text {
				t.Errorf("%s (%s): tool-error text not identical between logging-off and logging-on-broken\n--- off ---\n%q\n--- broken ---\n%q",
					tc.name, tc.class, off.text, broken.text)
			}
		})
	}

	// Logging-off run persisted nothing: the nil recorder writes no rows for
	// either rejection. The off state dir's table is intact, so the testkit
	// reader sees it and counts zero.
	assertNoInvocationRows(t, "logging-off", offMT.StateDir)

	// Both servers keep serving after the rejections.
	assertServerServes(t, "logging-off", offMT)
	assertServerServes(t, "logging-on broken", brokenMT)
}
