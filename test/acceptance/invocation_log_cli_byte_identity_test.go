package acceptance

// CLI invocation-log OBSERVABLE-INVISIBILITY acceptance over the real recall
// binary (SRD t1.pss.22 SR-3.4 third bullet + SR-8.4 CLI side; Bee b.d9w Epic
// t1.d9w.i8, Task t2.d9w.i8.jx, subtask t3.d9w.i8.jx.hm). The CLI gateway that
// records a rejection (cmd/recall/main.go Execute → recordCLIRejection) must be
// OBSERVABLY INVISIBLE: for every rejection shape, the operator-visible outcome
// — exit code and the FULL stdout/stderr BYTES — is byte-identical whether the
// gateway wrote a row (logging on), was skipped (logging off), or had its write
// forcibly broken (testkit.BreakInvocationLog). The capture is a side channel;
// it never perturbs what the operator sees.
//
// # Scope (and what this file is deliberately NOT)
//
// This file asserts OBSERVABLE BYTE-IDENTITY across the three capture postures.
// For each rejection case it runs the SAME argv through the real binary with
// logging ON (baseline, one row), with logging OFF (zero rows), and — for one
// case — with the logging-on write forcibly broken, and asserts exit code
// equality plus bytes.Equal over stdout and stderr, with byte-level diffs on
// failure. The off-run's zero-rows and the broken-run's zero-rows are read
// through the testkit state-dir reader (no hand-rolled SQL).
//
// It is DISTINCT from two siblings and duplicates neither:
//
//   - invocation_log_cli_rows_test.go (t3.d9w.i8.jx.12) asserts ROW CONTENT for
//     the logging-ON posture (surface/class/raw_input/error_text/NULL
//     tool_name). This file never re-reads row content; it reads only ROW
//     COUNT on the off/broken postures and compares OBSERVABLE bytes across
//     postures. It REUSES that file's package-level raw-exec scaffolding
//     (runRecallCLI, recallCLIResult) rather than re-rolling an exec.Command.
//
//   - cmd/recall/rejection_byte_identity_test.go (t3.d9w.4i.1q.qv) pins the
//     PRE-CHANGE stderr/stdout/exit mechanism in-process (it drives Execute
//     directly and predates the gateway). This file pins the SAME observable
//     bytes but ACROSS the gateway's three runtime postures through the real
//     binary — the gateway's invisibility, not the message wording. A message
//     change is a concern for that in-process pin, not a break here: this file
//     compares posture-vs-posture, never against a literal.
//
// The rejection argv shapes are DUPLICATED (documented) from the rows-test
// table rather than shared: that file keeps its cases inline inside its test
// function (no package-level table to import), so the shapes are restated here
// as a documented constant table. The two tables must move together if a shape
// changes; they exercise the SAME five cli_parse shapes, a Topic parse shape and the one
// cli_validation conflict. The unknown_command shape carries the
// unknown-name fixture's argument texts after the name (testkit constants,
// never typed here), which its row does not record (SR-13.3); no other
// token names anything in the corpus fixture.

import (
	"bytes"
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// cliRejectionCase names a rejection-producing post-binary argv and whether it
// is the cli_parse or cli_validation shape (documentary: the rejection class is
// not re-read here — this file asserts observable bytes, not row class — but it
// keeps each case mapped to its rows-test sibling entry). The five parse shapes
// and the one conflict mirror invocation_log_cli_rows_test.go's inline table.
type cliRejectionCase struct {
	name string
	argv []string
}

// cliRejectionCases restates (documented duplication) the rejection argv shapes
// from invocation_log_cli_rows_test.go's inline table. Every shape here is
// exercised across the logging-on and logging-off postures for observable
// byte-identity; one is additionally run under a forced write failure. The
// rows-test table and this one must change together.
func cliRejectionCases() []cliRejectionCase {
	return []cliRejectionCase{
		// --- Five cli_parse shapes (rejected before/at cobra parse). ---
		{name: "unknown_command", argv: []string{cliUnknownCommand, testkit.UnknownNameKeyArg, testkit.UnknownNameValueArg}},
		{name: "unknown_flag", argv: []string{"query", "--nope"}},
		{name: "missing_flag_value", argv: []string{"query", "--k"}},
		{name: "invalid_int_flag_value", argv: []string{"query", "--k", "abc"}},
		{name: "positional_arg_rejection", argv: []string{"query", "extra1", "extra2"}},
		{name: "topic_missing_flag_value", argv: append(testkit.TopicCommand(testkit.TopicOpUsage), testkit.TopicFlag(testkit.TopicParamOwner))},
		// --- The one cli_validation conflict: --cursor alongside a fresh-query
		// flag trips the SR-5.4 cursor-exclusivity check in the run phase. ---
		{name: "cursor_conflict", argv: []string{"query", "--cursor", "not-a-real-cursor", "--source", "somewhere"}},
	}
}

// runRejectionLoggingOff runs argv through the real binary with the invocation
// log forced OFF. runRecallCLI appends config.QueryLogEnvVar=config.QueryLogOn
// LAST by construction; passing config.QueryLogOff via extraEnv wins after it
// (os/exec KEY=VALUE last-wins), so the subprocess resolves the capture posture
// to OFF regardless of the on the helper stamps. The off run mints no row.
func runRejectionLoggingOff(t *testing.T, stateDir string, argv []string) recallCLIResult {
	t.Helper()
	return runRecallCLI(t, stateDir, argv,
		config.QueryLogEnvVar+"="+config.QueryLogOff)
}

// assertObservablyIdentical fails with byte-level diffs unless two runs are
// indistinguishable to an operator: equal exit code and bytes.Equal stdout and
// stderr. label names the posture pairing under comparison.
func assertObservablyIdentical(t *testing.T, label string, want, got recallCLIResult) {
	t.Helper()
	if want.exitCode != got.exitCode {
		t.Errorf("%s: exit code diverges: baseline=%d other=%d", label, want.exitCode, got.exitCode)
	}
	if !bytes.Equal([]byte(want.stdout), []byte(got.stdout)) {
		t.Errorf("%s: stdout not byte-identical\n--- baseline (%d bytes) ---\n%q\n--- other (%d bytes) ---\n%q",
			label, len(want.stdout), want.stdout, len(got.stdout), got.stdout)
	}
	if !bytes.Equal([]byte(want.stderr), []byte(got.stderr)) {
		t.Errorf("%s: stderr not byte-identical\n--- baseline (%d bytes) ---\n%q\n--- other (%d bytes) ---\n%q",
			label, len(want.stderr), want.stderr, len(got.stderr), got.stderr)
	}
}

// assertZeroInvocationRows fails if the invocation_log at stateDir carries any
// row. Read through the testkit state-dir reader (no hand-rolled SQL); the
// state dir's table must be intact when called (true for the off run always,
// and for the broken run only after RestoreInvocationLog).
func assertZeroInvocationRows(t *testing.T, label, stateDir string) {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("%s: ReadInvocationLogStateDir: %v", label, err)
	}
	if len(rows) != 0 {
		t.Errorf("%s: invocation_log has %d row(s), want 0", label, len(rows))
	}
}

// TestInvocationLogCLI_ObservablyIdenticalOnVsOff is the SR-3.4/SR-8.4 CLI
// on-vs-off witness. For every rejection shape, the same argv run against a
// logging-ON state dir (which writes exactly one row) and a SEPARATE logging-OFF
// state dir (which writes none) is byte-identical to the operator: equal exit
// code and byte-equal stdout/stderr. The off run additionally persists zero
// rows. The capture side channel is genuinely invisible — flipping it on or off
// changes nothing an operator can see.
func TestInvocationLogCLI_ObservablyIdenticalOnVsOff(t *testing.T) {
	t.Parallel()
	for _, tc := range cliRejectionCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// Separate state dirs so the on run's persisted row never clouds
			// the off run's zero-rows read.
			onDir := prepareStateDir(t)
			offDir := prepareStateDir(t)

			onRes := runRecallCLI(t, onDir, tc.argv)
			offRes := runRejectionLoggingOff(t, offDir, tc.argv)

			// A rejection is never silent under either posture.
			if onRes.exitCode == 0 {
				t.Fatalf("logging-on exit code = 0; want non-zero for a rejection\n--- stderr ---\n%s", onRes.stderr)
			}
			if onRes.stderr == "" {
				t.Fatalf("logging-on stderr empty; a rejection must print the recall: line")
			}

			assertObservablyIdentical(t, "on-vs-off", onRes, offRes)
			assertZeroInvocationRows(t, "logging-off", offDir)
		})
	}
}

// TestInvocationLogCLI_ObservablyIdenticalBrokenWrite is the SR-8.4
// forced-write-failure witness. On a logging-ON state dir whose invocation_log
// table is renamed away (so the gateway's recorder write fails at the SQL layer
// and is swallowed per SR-1.3), one rejection case is byte-identical to the
// HEALTHY logging-on run of the same argv: equal exit code and byte-equal
// stdout/stderr, with no extra stderr bytes leaking from the write failure. The
// broken window persists zero rows (BreakInvocationLog RENAMES, not drops, so
// the restored table is exactly the pre-break empty table — the failed writes
// targeted the absent name and nothing durable landed).
//
// The break is applied through a SECOND store.Open handle on the state dir (the
// WAL-safe reader/writer pattern testkit documents — byte-identical DSN/PRAGMAs
// to the CLI subprocess's own writer, WAL so neither blocks the other). The
// rename is a real on-disk DDL change, so it is immediately visible to the
// short-lived CLI subprocess when it opens its store. t.Cleanup restores the
// table and closes the handle so a reused state dir is left whole. One case
// suffices: the invisibility property is the gateway's, not a per-shape
// property, and the on-vs-off test already sweeps every shape.
func TestInvocationLogCLI_ObservablyIdenticalBrokenWrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Pick the user-facing shape (invalid --k value) as the representative
	// rejection; any single shape proves the gateway invisibility.
	argv := []string{"query", "--k", "abc"}

	// Healthy logging-on baseline on its OWN state dir: one row, and the
	// observable bytes the broken run must match.
	healthyDir := prepareStateDir(t)
	healthyRes := runRecallCLI(t, healthyDir, argv)
	if healthyRes.exitCode == 0 {
		t.Fatalf("healthy logging-on exit code = 0; want non-zero for a rejection\n--- stderr ---\n%s", healthyRes.stderr)
	}

	// Broken state dir: open a second handle, break the table, restore in
	// cleanup. The break must be in place BEFORE the CLI subprocess runs.
	brokenDir := prepareStateDir(t)
	s, err := store.Open(brokenDir)
	if err != nil {
		t.Fatalf("store.Open(%q) for BreakInvocationLog: %v", brokenDir, err)
	}
	if err := testkit.BreakInvocationLog(ctx, s); err != nil {
		_ = s.Close()
		t.Fatalf("testkit.BreakInvocationLog: %v", err)
	}
	restored := false
	restore := func() {
		if restored {
			return
		}
		if err := testkit.RestoreInvocationLog(ctx, s); err != nil {
			t.Errorf("testkit.RestoreInvocationLog: %v", err)
		}
		restored = true
	}
	t.Cleanup(func() {
		restore()
		_ = s.Close()
	})

	// While the table is renamed away, the testkit reader (which reads the
	// invocation_log name) must error — proof the subprocess's write during the
	// window truly had no table to land in.
	if _, err := testkit.ReadInvocationLogStateDir(ctx, brokenDir); err == nil {
		t.Errorf("invocation_log readable during the broken window; expected the table renamed away")
	}

	brokenRes := runRecallCLI(t, brokenDir, argv)

	// The broken run is indistinguishable from the healthy logging-on run: the
	// swallowed write failure adds no stderr bytes and changes no exit code.
	assertObservablyIdentical(t, "broken-vs-healthy", healthyRes, brokenRes)

	// Zero rows persisted from the broken window. Restore the renamed table
	// (the cleanup's guarded restore then no-ops) so the read runs on a live,
	// empty invocation_log.
	restore()
	assertZeroInvocationRows(t, "forced-failure broken window", brokenDir)
}
