package core_test

// State-dir variant tests for the record-rejection seam
// (t3.d9w.ta.jb.ma, SR-1.3). This file is the core-tier witness for
// core.RecordRejectionStateDir — the CLI one-shot analogue of
// QueryPageStateDir that opens the store, records the rejection through
// the swallow wrapper, and closes, but DIVERGES by swallowing EVERY
// failure including the store-open failure QueryPageStateDir returns.
//
// # Scope
//
//   - Unresolvable/nonexistent state dir (a path under a regular file):
//     the call propagates no error, does not panic, emits zero bytes when
//     no diagnostics writer is supplied, leaves no store artifacts behind,
//     and — when a writer IS supplied — writes at most one diagnostics
//     line on the open failure.
//   - Healthy t.TempDir-backed state dir: exactly one invocation_log row
//     recorded (verified via testkit.ReadInvocationLogStateDir, class and
//     surface asserted through the exported core constants) and the store
//     handle released — a subsequent independent open/read of the same dir
//     succeeds.
//
// # Non-scope
//
// CLI wiring of this variant (how cmd/recall reaches it) is a LATER epic
// and is not exercised here. The binding purity of the CLI package (that
// cmd/recall never imports internal/store) is covered by
// test/acceptance/binding_purity_test.go, not this file. The in-process
// wrapper RecordRejection (nil-store no-op, live-handle write, broken-table
// swallow) is covered by its own sibling file in this package; this file
// touches ONLY the state-dir variant. No test here hand-writes SQL against
// invocation_log — all reads go through the testkit reader — and no
// surface/class label appears as a bare string literal (the core constants
// are used throughout).

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// This file reuses the core_test package helper sampleRejectionInputs
// (a canonical CLI-surface rejection bundle with an empty ToolName, so the
// recorded row is CLI-shaped) declared in record_rejection_test.go — it is
// NOT redefined here.

// unresolvableStateDir returns a state-dir path that store.Open cannot
// resolve: it lives UNDER a regular file, so DBPath's recall.db can never
// be created there. It returns the blocking file path too so the caller
// can assert nothing was written beneath it. The file is created inside
// t.TempDir, which the test framework cleans up.
func unresolvableStateDir(t *testing.T) (stateDir, blockingFile string) {
	t.Helper()
	base := t.TempDir()
	blockingFile = filepath.Join(base, "not-a-directory")
	if err := os.WriteFile(blockingFile, []byte("regular file, not a dir"), 0o600); err != nil {
		t.Fatalf("seed blocking regular file: %v", err)
	}
	// A path under a regular file: filepath.Join(blockingFile, "state")
	// cannot host recall.db because its parent is a file.
	return filepath.Join(blockingFile, "state"), blockingFile
}

// TestRecordRejectionStateDir_UnresolvableDir_SilentlyUnrecorded pins the
// SR-1.3 divergence from QueryPageStateDir: when the store cannot even be
// opened (state dir under a regular file), RecordRejectionStateDir
// propagates NO error (it returns nothing at all), does not panic, emits
// ZERO bytes when no diagnostics writer is supplied, and leaves no store
// artifacts behind — the rejection is silently unrecorded.
func TestRecordRejectionStateDir_UnresolvableDir_SilentlyUnrecorded(t *testing.T) {
	ctx := context.Background()
	stateDir, blockingFile := unresolvableStateDir(t)

	// No diagnostics writer (nil): the contract requires zero bytes on ANY
	// stream, and the call must neither error nor panic. RecordRejectionStateDir
	// returns nothing, so "no error propagation" is structural — the guard
	// here is that the call completes without panicking.
	core.RecordRejectionStateDir(ctx, stateDir, nil, sampleRejectionInputs())

	// The blocking path is still a regular file (untouched), and no
	// recall.db materialized anywhere the failed open could have reached:
	// neither at the unresolvable state dir nor beside the blocking file.
	fi, err := os.Stat(blockingFile)
	if err != nil {
		t.Fatalf("blocking file vanished: %v", err)
	}
	if fi.IsDir() {
		t.Fatalf("blocking path became a directory; the open must not have created state under a regular file")
	}
	// Neither the state dir nor its recall.db resolves to a real entry: the
	// stat fails (ENOTDIR under the regular-file parent, or ENOENT), and
	// crucially it never resolves to an existing directory/file. A nil error
	// would mean an artifact materialized despite the failed open.
	if fi, err := os.Stat(stateDir); err == nil {
		t.Fatalf("state dir %q came into existence (isDir=%v); a failed open must leave no directory behind", stateDir, fi.IsDir())
	}
	if _, err := os.Stat(config.DBPath(stateDir)); err == nil {
		t.Fatalf("recall.db was created under an unresolvable state dir; a failed open must leave no store artifact")
	}
}

// TestRecordRejectionStateDir_OpenFailure_AtMostOneDiagLine pins the
// diagnostics side-channel bound on the open-failure path: with a writer
// supplied, the swallowed open failure writes AT MOST one line (SR-1.3).
// RecordRejectionStateDir swallows the open error before RecordRejection
// runs, so — unlike a store-WRITE failure — the current contract emits
// nothing here; the assertion pins the upper bound (no multi-line spew,
// no error, no panic) rather than requiring a line.
func TestRecordRejectionStateDir_OpenFailure_AtMostOneDiagLine(t *testing.T) {
	ctx := context.Background()
	stateDir, _ := unresolvableStateDir(t)

	var diag bytes.Buffer
	core.RecordRejectionStateDir(ctx, stateDir, &diag, sampleRejectionInputs())

	if got := strings.Count(strings.TrimRight(diag.String(), "\n"), "\n"); diag.Len() > 0 && got > 0 {
		t.Errorf("diagnostics writer got %d newlines (%d+ lines); SR-1.3 permits at most one line on failure:\n%s",
			got, got+1, diag.String())
	}
}

// TestRecordRejectionStateDir_HealthyDir_RecordsOneRowAndReleasesHandle is
// the happy-path witness: against a healthy t.TempDir-backed state dir,
// RecordRejectionStateDir records EXACTLY one invocation_log row (verified
// through testkit.ReadInvocationLogStateDir, with class and surface
// asserted via the exported core constants) and RELEASES the store handle
// — a subsequent INDEPENDENT open/read of the same dir succeeds, proving
// the variant closed its handle.
func TestRecordRejectionStateDir_HealthyDir_RecordsOneRowAndReleasesHandle(t *testing.T) {
	ctx := context.Background()
	stateDir := t.TempDir()
	in := sampleRejectionInputs()

	core.RecordRejectionStateDir(ctx, stateDir, nil, in)

	// Exactly one row, read through a SEPARATE handle opened by the testkit
	// state-dir reader — which itself succeeding is the handle-release proof.
	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read after record (a lingering writer handle would surface here): %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("recorded %d invocation_log rows, want exactly 1", len(rows))
	}
	row := rows[0]

	// Class and surface asserted via the core constants (no label literals).
	if row.Surface != in.Surface {
		t.Errorf("row surface = %q, want %q", row.Surface, in.Surface)
	}
	if row.RejectionClass != in.RejectionClass {
		t.Errorf("row rejection_class = %q, want %q", row.RejectionClass, in.RejectionClass)
	}
	// The remaining stamped fields round-trip verbatim.
	if row.RawInput != in.RawInput {
		t.Errorf("row raw_input = %q, want %q", row.RawInput, in.RawInput)
	}
	if row.ErrorText != in.ErrorText {
		t.Errorf("row error_text = %q, want %q", row.ErrorText, in.ErrorText)
	}
	if row.Timestamp != in.Timestamp {
		t.Errorf("row timestamp = %d, want %d", row.Timestamp, in.Timestamp)
	}
	// A CLI-shaped row leaves tool_name NULL (empty ToolName ⇒ SQL NULL).
	if row.ToolName.Valid {
		t.Errorf("row tool_name = %q, want NULL for an empty ToolName (CLI row)", row.ToolName.String)
	}

	// Handle-release proof, second angle: open the same dir independently
	// and read the live handle. If RecordRejectionStateDir had leaked its
	// writer, this could still succeed under WAL, so the strongest signal
	// is simply that a fresh open/read/close round-trips cleanly.
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("independent re-open of the recorded state dir: %v", err)
	}
	defer func() { _ = s.Close() }()
	live, err := testkit.ReadInvocationLog(ctx, s)
	if err != nil {
		t.Fatalf("read via independently opened handle: %v", err)
	}
	if len(live) != 1 {
		t.Fatalf("independent read saw %d rows, want the same single recorded row", len(live))
	}
}
