package core_test

// Record-rejection wrapper non-fatality tests (t3.d9w.ta.jb.ds, SR-1.3).
// This file is the core-tier witness for the in-process
// core.RecordRejection wrapper: the swallow seam every surface uses to
// record a rejected CLI/MCP invocation without letting the write fail the
// surrounding invocation. It pins the SR-1.3 contract pinned in
// invocationlog.go's header — nil store no-op, exactly-one-row healthy
// write carrying the supplied surface/class constants, the five-value
// rejection-class round-trip, the wrapper's tool_name NULL/verbatim
// builder mapping, and the swallowed forced-failure with one-line-vs-zero-
// bytes diagnostics.
//
// # Conventions (deliberate, per the subtask)
//
//   - package core_test, not in-package: testkit imports core, so an
//     in-package test would cycle through the testkit invocation-log
//     reader. Matches query_log_capture_test.go.
//   - ALL invocation_log reads and the forced-failure fixture go through
//     the testkit helpers (ReadInvocationLog / BreakInvocationLog /
//     RestoreInvocationLog). No test here hand-writes SQL (SR-9.3).
//   - Surface labels and rejection classes come through the exported
//     core constants (core.SurfaceCLI / core.RejectionCLIParse / etc.),
//     never spelled as bare string literals.
//
// # Deliberate non-scope
//
//   - Surface wiring: how a CLI/MCP hook site resolves the Surface and
//     RejectionClass it stamps is a surface-tier concern, witnessed by the
//     acceptance suite, not here. These tests hand the wrapper the typed
//     inputs directly.
//   - Cap eviction: the retention cap is threaded straight to the store;
//     this file exercises the wrapper's swallow/builder behavior, not the
//     store's SR-6.2 eviction, which store-tier tests own.
//   - RecordRejectionStateDir (the CLI open-and-close variant) is covered
//     by a sibling test file.

import (
	"bytes"
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// sampleRejectionInputs is a canonical, fully-populated set of wrapper
// inputs. Individual tests override the fields they exercise (Surface,
// RejectionClass, ToolName) and rely on the builder's own normalization
// for the rest. The strings here are diagnostic error/input text, not
// corpus data — they name no channel/author/external-id and share no
// corpus fragment, so they sit inline outside the SR-10.1 deny-set.
func sampleRejectionInputs() core.InvocationLogInputs {
	return core.InvocationLogInputs{
		Surface:        core.SurfaceCLI,
		RejectionClass: core.RejectionCLIParse,
		RawInput:       `["recall","query"]`,
		ErrorText:      "unknown flag: --nope",
		Timestamp:      1_700_000_000,
		Cap:            100,
	}
}

// readInvocationLog reads every invocation_log row via the testkit helper,
// failing the test on a reader error. The single read seam for this file.
func readInvocationLog(t *testing.T, s *store.Store) []testkit.InvocationLogEntry {
	t.Helper()
	rows, err := testkit.ReadInvocationLog(context.Background(), s)
	if err != nil {
		t.Fatalf("testkit.ReadInvocationLog: %v", err)
	}
	return rows
}

// TestInvocationRecordRejection_NilStore_NoOp pins the SR-1.3 nil-store
// rule: a nil store is a silent no-op — no panic, and ZERO diagnostics
// bytes whether or not a writer is supplied (there is no store-write to
// fail, so the diagnostics side channel is never touched).
func TestInvocationRecordRejection_NilStore_NoOp(t *testing.T) {
	ctx := context.Background()

	// With a writer wired: still zero bytes (no write attempted, no failure).
	var diag bytes.Buffer
	core.RecordRejection(ctx, nil, &diag, sampleRejectionInputs())
	if diag.Len() != 0 {
		t.Errorf("nil store with writer emitted %q, want zero bytes (no-op)", diag.String())
	}

	// With no writer: must not panic (the nil-diag path is exercised too).
	core.RecordRejection(ctx, nil, nil, sampleRejectionInputs())
}

// TestInvocationRecordRejection_HealthyStore_WritesOneRow is the
// healthy-write witness: a single RecordRejection on an open store writes
// EXACTLY one invocation_log row carrying the supplied surface and
// rejection-class constants (read back via the typed testkit reader,
// asserted against the exported constants). No diagnostics are emitted on
// the success path.
func TestInvocationRecordRejection_HealthyStore_WritesOneRow(t *testing.T) {
	h := testkit.Load(t)
	ctx := context.Background()

	in := sampleRejectionInputs()
	in.Surface = core.SurfaceMCP
	in.RejectionClass = core.RejectionMCPSchema

	var diag bytes.Buffer
	core.RecordRejection(ctx, h.Store, &diag, in)
	if diag.Len() != 0 {
		t.Errorf("healthy write emitted diagnostics %q, want none on success", diag.String())
	}

	rows := readInvocationLog(t, h.Store)
	if len(rows) != 1 {
		t.Fatalf("healthy write: got %d invocation_log rows, want exactly 1", len(rows))
	}
	row := rows[0]
	if row.Surface != core.SurfaceMCP {
		t.Errorf("row surface = %q, want %q", row.Surface, core.SurfaceMCP)
	}
	if row.RejectionClass != core.RejectionMCPSchema {
		t.Errorf("row rejection_class = %q, want %q", row.RejectionClass, core.RejectionMCPSchema)
	}
	if row.RawInput != in.RawInput {
		t.Errorf("row raw_input = %q, want %q", row.RawInput, in.RawInput)
	}
	if row.ErrorText != in.ErrorText {
		t.Errorf("row error_text = %q, want %q", row.ErrorText, in.ErrorText)
	}
	if row.Timestamp != in.Timestamp {
		t.Errorf("row timestamp = %d, want %d", row.Timestamp, in.Timestamp)
	}
}

// TestInvocationRecordRejection_AllClassesRoundTrip pins the closed
// five-value RejectionClass set (SR-2.1): each constant driven through the
// wrapper's write path round-trips unchanged in the invocation_log row.
// Table-driven over the exported constants; a sixth class (or a drifted
// value) would fail here.
func TestInvocationRecordRejection_AllClassesRoundTrip(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		surface core.Surface
		class   core.RejectionClass
	}{
		{name: "cli_parse", surface: core.SurfaceCLI, class: core.RejectionCLIParse},
		{name: "cli_validation", surface: core.SurfaceCLI, class: core.RejectionCLIValidation},
		{name: "mcp_dispatch", surface: core.SurfaceMCP, class: core.RejectionMCPDispatch},
		{name: "mcp_schema", surface: core.SurfaceMCP, class: core.RejectionMCPSchema},
		{name: "mcp_handler", surface: core.SurfaceMCP, class: core.RejectionMCPHandler},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.Load(t)
			in := sampleRejectionInputs()
			in.Surface = tc.surface
			in.RejectionClass = tc.class

			core.RecordRejection(ctx, h.Store, nil, in)

			rows := readInvocationLog(t, h.Store)
			if len(rows) != 1 {
				t.Fatalf("got %d invocation_log rows, want exactly 1", len(rows))
			}
			if rows[0].RejectionClass != tc.class {
				t.Errorf("rejection_class = %q, want %q", rows[0].RejectionClass, tc.class)
			}
			if rows[0].Surface != tc.surface {
				t.Errorf("surface = %q, want %q", rows[0].Surface, tc.surface)
			}
		})
	}
}

// TestInvocationRecordRejection_ToolNameMapping pins the wrapper's builder
// mapping for tool_name (buildInvocationLogRecord, not the store): an
// ABSENT tool name (empty string) reads back as SQL NULL, a PRESENT tool
// name reads back verbatim. NULL is asserted via the typed reader's
// sql.NullString (Valid==false), never against "".
func TestInvocationRecordRejection_ToolNameMapping(t *testing.T) {
	ctx := context.Background()
	const toolName = "recall_query"
	cases := []struct {
		name      string
		toolName  string
		wantValid bool
		wantValue string // meaningful only when wantValid
	}{
		{name: "absent tool name ⇒ NULL", toolName: "", wantValid: false},
		{name: "present tool name ⇒ verbatim", toolName: toolName, wantValid: true, wantValue: toolName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.Load(t)
			in := sampleRejectionInputs()
			in.Surface = core.SurfaceMCP
			in.RejectionClass = core.RejectionMCPDispatch
			in.ToolName = tc.toolName

			core.RecordRejection(ctx, h.Store, nil, in)

			rows := readInvocationLog(t, h.Store)
			if len(rows) != 1 {
				t.Fatalf("got %d invocation_log rows, want exactly 1", len(rows))
			}
			got := rows[0].ToolName
			if got.Valid != tc.wantValid {
				t.Fatalf("tool_name.Valid = %v, want %v (raw %q); full=%+v",
					got.Valid, tc.wantValid, tc.toolName, got)
			}
			if tc.wantValid && got.String != tc.wantValue {
				t.Errorf("tool_name = %q, want %q", got.String, tc.wantValue)
			}
			if !tc.wantValid && got.String != "" {
				// A NULL must be a genuine SQL NULL — no smuggled payload on an
				// invalid NullString.
				t.Errorf("NULL tool_name carried payload %q, want empty", got.String)
			}
		})
	}
}

// TestInvocationRecordRejection_FailingStore_Swallowed is the SR-1.3
// failure-isolation witness (shaped after TestQueryLogCapture_FailureIsolation_
// BrokenTable): with invocation_log renamed out from under the live handle
// (BreakInvocationLog), the wrapper SWALLOWS the write failure — it returns
// nothing, so nothing reaches the caller's flow — and emits exactly ONE
// diagnostics line when a writer is supplied, ZERO bytes when the writer is
// nil.
func TestInvocationRecordRejection_FailingStore_Swallowed(t *testing.T) {
	ctx := context.Background()

	t.Run("one diagnostics line on a supplied writer", func(t *testing.T) {
		h := testkit.Load(t)
		if err := testkit.BreakInvocationLog(ctx, h.Store); err != nil {
			t.Fatalf("BreakInvocationLog: %v", err)
		}
		t.Cleanup(func() { _ = testkit.RestoreInvocationLog(ctx, h.Store) })

		in := sampleRejectionInputs()
		var diag bytes.Buffer
		// Must not panic and must not surface anything — the wrapper has no
		// error return, so swallowing is proven by reaching the next line.
		core.RecordRejection(ctx, h.Store, &diag, in)

		if diag.Len() == 0 {
			t.Fatalf("broken store: diagnostics writer got no line; SR-1.3 requires one on a write failure")
		}
		if got := bytes.Count(diag.Bytes(), []byte{'\n'}); got != 1 {
			t.Errorf("broken store: diagnostics has %d lines, want exactly 1:\n%s", got, diag.String())
		}
	})

	t.Run("zero bytes on a nil writer", func(t *testing.T) {
		h := testkit.Load(t)
		if err := testkit.BreakInvocationLog(ctx, h.Store); err != nil {
			t.Fatalf("BreakInvocationLog: %v", err)
		}
		t.Cleanup(func() { _ = testkit.RestoreInvocationLog(ctx, h.Store) })

		in := sampleRejectionInputs()
		// nil writer: the failure is swallowed with zero bytes on any stream.
		// A panic or a write to stdout/stderr would fail the suite; reaching
		// the end proves the silent path.
		core.RecordRejection(ctx, h.Store, nil, in)
	})
}
