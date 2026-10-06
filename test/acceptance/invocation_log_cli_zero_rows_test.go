package acceptance

// CLI invocation-log ZERO-ROW / SILENT-SKIP acceptance over the real recall
// binary (SRD t1.pss.22 SR-8.1 bullets 2-4, SR-2.2 default-deny, SR-7 CLI
// gating; Bee b.d9w Epic t1.d9w.i8, Task t2.d9w.i8.jx, subtask
// t3.d9w.i8.jx.9h). Sibling of invocation_log_cli_rows_test.go, whose scope is
// the positive one-row-per-rejection witness: this file is its negative twin.
// It proves the STRUCTURAL DEFAULT of the funnel write in cmd/recall/main.go
// (Execute -> recordCLIRejection): a row is persisted ONLY when a rejection
// class was stamped AND logging resolved enabled AND the retention cap AND the
// state dir are healthy; every other path skips SILENTLY, adding zero new bytes
// to the invocation_log and zero bytes to any stream.
//
// # Scope (and what this file is deliberately NOT)
//
// Each case here drives the REAL recall binary as a subprocess with the
// invocation log forced ON (via the shared runRecallCLI helper's last-wins
// RECALL_QUERY_LOG=on, except the two cases that deliberately override the
// posture) and asserts ZERO invocation_log rows, plus that the command's
// failure output keeps its established shape. It covers:
//
//   - Execution-time store-open failure on a VALID, well-formed command (a
//     corrupt DB file in the state dir): the command fails at store.Open as it
//     does today, and NO row is written. The command is well-formed, so no
//     rejection class is stamped (SR-2.2 default-deny) and the funnel returns at
//     its first gate before ever touching the store. Proof of "zero rows" here
//     is BYTE-IDENTITY of the corrupt DB file across the run: the funnel could
//     not have appended a row without rewriting the file, and a corrupt file is
//     unreadable by testkit.ReadInvocationLogStateDir anyway.
//   - Unreachable embedder on a valid well-formed semantic query (embedder tier
//     pointed at a closed loopback port, per status_embedder_down_test.go's
//     closed-backend conventions): the command fails with the embedder-down
//     failure, and NO row is written (again well-formed => no class => default-
//     deny). Zero rows proven by the state-dir reader.
//   - Usage error where the bad --state-dir is ITSELF the rejection (a
//     --state-dir under a file-parent that MkdirAll cannot create): non-zero
//     exit, the established stderr shape, no crash, and ZERO rows. The proxy for
//     "zero rows" is that NO state dir is created (the child path never comes
//     into existence, so no DB exists to read) — documented on the case below.
//   - Malformed RECALL_INVOCATION_LOG_CAP: a rejected command (a cli_parse
//     shape reused from the sibling) with the cap var set to a non-integer vs
//     the IDENTICAL rejection with the var unset => exit code, stdout, and
//     stderr all BYTE-IDENTICAL, and ZERO rows in the malformed-cap run. This is
//     the deliberate CLI contrast with serve, which HARD-FAILS startup on the
//     same malformed cap; the one-shot CLI never lets a bad cap disturb the
//     rejection it is already reporting (cmd/recall/main.go recordCLIRejection
//     gate 2).
//   - Malformed RECALL_QUERY_LOG (the PM-required SR-7 CLI clause otherwise
//     untested): a rejected command with RECALL_QUERY_LOG=banana => ZERO rows
//     and output BYTE-IDENTICAL to the logging-enabled run. The resolution error
//     on the switch (recordCLIRejection gate 1) skips the write silently.
//
// This file does NOT assert row CONTENT (surface / class / raw_input /
// error_text) — that is the positive sibling's job. It asserts the ABSENCE of a
// row and the unchanged failure posture. It also does not pin the exact stderr
// message wording for the store-open and embedder cases (those failure strings
// belong to their own subsystems); it asserts only the shape the ticket names:
// non-zero exit with non-empty stderr.
//
// Shared scaffolding: runRecallCLI / recallCLIResult / prepareStateDir /
// serveEnv / requireRecallBin / exitCode / safeBuffer are reused from the
// sibling CLI file and serve_lifecycle_test.go; readers are testkit only; all
// env keys and values are internal/config / testkit constants.

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// corruptDBContents is the non-SQLite payload written over the state dir's DB
// file to force an execution-time store.Open failure. Any bytes that are not a
// valid SQLite header work; a short human-readable marker keeps the intent
// obvious in a hex dump. Not a corpus literal, so SR-10.1 does not apply.
const corruptDBContents = "this is not a sqlite database"

// browseQueryArgv is the well-formed browse query the store-open and no-op
// contrast cases run: a valid command that reaches the store (browse needs the
// store, not the embedder). Built from testkit corpus constants so SR-10.1's
// no-literals rule is satisfied.
func browseQueryArgv() []string {
	return []string{"query", "--mode", "browse",
		"--source", testkit.SourceSlackfake,
		"--scope", testkit.ChannelSecTriageRing,
	}
}

// TestInvocationLogCLI_StoreOpenFailureWritesZeroRows pins SR-8.1: an
// execution-time store-open failure on a VALID command records nothing. The
// state dir's DB file is overwritten with non-SQLite bytes, so store.Open fails
// when the browse query tries to open it; the command exits non-zero as it does
// today. Because the command is well-formed, no rejection class is stamped and
// the funnel's SR-2.2 default-deny returns before opening the store — so no row
// could be written even in principle.
//
// "Zero rows" is proven by BYTE-IDENTITY of the corrupt DB file across the run:
// testkit.ReadInvocationLogStateDir cannot read a corrupt DB (store.Open would
// fail for the reader too), so the row-count reader is not usable here; instead
// we assert the funnel added no bytes to the file it never successfully opened.
func TestInvocationLogCLI_StoreOpenFailureWritesZeroRows(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t)
	dbPath := config.DBPath(stateDir)

	if err := os.WriteFile(dbPath, []byte(corruptDBContents), 0o600); err != nil {
		t.Fatalf("corrupt DB file %q: %v", dbPath, err)
	}
	before, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read corrupt DB before run: %v", err)
	}

	res := runRecallCLI(t, stateDir, browseQueryArgv())
	if res.exitCode == 0 {
		t.Fatalf("exit code = 0; want non-zero from a store-open failure\n--- stderr ---\n%s\n--- stdout ---\n%s",
			res.stderr, res.stdout)
	}
	if res.stderr == "" {
		t.Fatalf("stderr empty; a store-open failure must report the error")
	}

	after, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read corrupt DB after run: %v", err)
	}
	if string(after) != string(before) {
		t.Errorf("DB file changed across a store-open-failing run; the funnel must not have written a row\n--- before (%d bytes) ---\n%q\n--- after (%d bytes) ---\n%q",
			len(before), string(before), len(after), string(after))
	}
}

// TestInvocationLogCLI_EmbedderDownWritesZeroRows pins SR-8.1: an unreachable
// embedder on a valid well-formed semantic query fails the command and records
// nothing. The embedder tier is forced OFF the fake default and pointed at a
// CLOSED loopback port (the free-port helper hands back a port with no
// listener), so the semantic query's embed step fails end-to-end — mirroring
// status_embedder_down_test.go's closed-backend approach but on the one-shot
// CLI path. The query is well-formed, so no rejection class is stamped and the
// funnel's SR-2.2 default-deny leaves the invocation_log empty.
//
// Serial: the embedder endpoint is a closed port that must stay closed; a
// parallel test could bind it.
func TestInvocationLogCLI_EmbedderDownWritesZeroRows(t *testing.T) {
	ctx := context.Background()
	stateDir := prepareStateDir(t)

	// A port that nothing listens on: pickFreePort binds :0, reads the
	// resolved port, and closes the listener, so a dial to it is refused.
	closedPort := pickFreePort(t)
	closedEndpoint := mcpBaseURL(closedPort) // http://127.0.0.1:<closed-port>

	argv := []string{"query", "--mode", "semantic", embedderDownQueryText}
	// Clear the fake-tier default (RECALL_EMBEDDER=) and select the TEI tier
	// against the closed endpoint; both appended AFTER runRecallCLI's own env,
	// so os/exec KEY=VALUE last-wins makes them take effect.
	res := runRecallCLI(t, stateDir, argv,
		config.EmbedderEnvVar+"=",
		config.TEIEndpointEnvVar+"="+closedEndpoint,
	)
	if res.exitCode == 0 {
		t.Fatalf("exit code = 0; want non-zero when the embedder is unreachable\n--- stderr ---\n%s\n--- stdout ---\n%s",
			res.stderr, res.stdout)
	}
	if res.stderr == "" {
		t.Fatalf("stderr empty; an unreachable-embedder failure must report the error")
	}

	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("invocation_log has %d row(s), want 0; a well-formed query that fails at the embedder records nothing", len(rows))
	}
}

// TestInvocationLogCLI_UnresolvableStateDirWritesZeroRows pins SR-8.1: a usage
// error where the bad --state-dir is ITSELF the rejection exits non-zero with
// the established stderr shape, does not crash, and records ZERO rows. The
// --state-dir points at a child path UNDER A FILE, so config.ResolveStateDir's
// MkdirAll cannot create it and the resolution fails — the rejection IS the bad
// state dir. recordCLIRejection's gate 3 then resolves the same bad --state-dir
// and skips silently.
//
// This case does NOT use runRecallCLI: that helper hardwires a VALID
// --state-dir and RECALL_STATE_DIR, which is the opposite of the fault under
// test. It runs a raw exec built from the same serveEnv() base, with
// RECALL_STATE_DIR explicitly cleared so the flag is the sole state-dir source.
//
// "Zero rows" is proven by a NO-DIR-CREATED PROXY: because the resolver refuses
// before creating anything, the child state-dir path never comes into
// existence, so there is NO DB file to hold a row (and none to read). Asserting
// the path does not exist after the run is the strongest available witness —
// there is no store to open, so a row is structurally impossible.
func TestInvocationLogCLI_UnresolvableStateDirWritesZeroRows(t *testing.T) {
	t.Parallel()
	// parent is a FILE; a child path under it can never be MkdirAll'd.
	parent := filepath.Join(t.TempDir(), "state-parent-is-a-file")
	if err := os.WriteFile(parent, []byte("x"), 0o600); err != nil {
		t.Fatalf("create file-parent %q: %v", parent, err)
	}
	badStateDir := filepath.Join(parent, "sub", "statedir")

	cmd := exec.Command(requireRecallBin(t),
		"--state-dir", badStateDir,
		"query", "--mode", "browse",
		"--source", testkit.SourceSlackfake,
		"--scope", testkit.ChannelSecTriageRing,
	)
	// serveEnv() base with the invocation log forced ON, and RECALL_STATE_DIR
	// cleared LAST so ONLY the bad --state-dir flag drives resolution (the env
	// fallback must not smuggle in a valid dir).
	cmd.Env = append(serveEnv(),
		config.QueryLogEnvVar+"="+config.QueryLogOn,
		config.StateDirEnvVar+"=",
	)
	var stdout, stderr safeBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()

	if code := exitCode(runErr); code == 0 {
		t.Fatalf("exit code = 0; want non-zero for an unresolvable --state-dir usage error\n--- stderr ---\n%s\n--- stdout ---\n%s",
			stderr.String(), stdout.String())
	}
	if stderr.String() == "" {
		t.Fatalf("stderr empty; an unresolvable-state-dir usage error must report the error")
	}

	// No-dir-created proxy: neither the child state dir nor its intermediate
	// parent directory may exist — the resolver refused before creating
	// anything, so no DB (and therefore no row) can exist. A successful stat
	// (err == nil) is the only failure: it would mean the path was created. A
	// stat error is fine regardless of flavour — ErrNotExist when the parent is
	// a real directory, ENOTDIR when (as here) a path component is a file; both
	// prove nothing exists at the path.
	if _, err := os.Stat(badStateDir); err == nil {
		t.Errorf("state dir %q exists after an unresolvable-state-dir run; the resolver must not have created it", badStateDir)
	}
	if _, err := os.Stat(filepath.Dir(badStateDir)); err == nil {
		t.Errorf("intermediate dir %q exists after the run; nothing should have been created", filepath.Dir(badStateDir))
	}
}

// TestInvocationLogCLI_MalformedCapVsUnset pins SR-8.1: a malformed
// RECALL_INVOCATION_LOG_CAP produces output byte-identical to the same
// rejection with the cap unset, and records ZERO rows — the deliberate CLI
// contrast with serve, which HARD-FAILS startup on the identical malformed cap.
// The one-shot CLI never lets a bad cap disturb the rejection it is already
// reporting (recordCLIRejection gate 2 skips the write silently).
//
// The reused rejection is a cli_parse shape (an unknown flag) from the sibling
// row-content file. Two fresh state dirs:
//   - malformed run: RECALL_INVOCATION_LOG_CAP set to a non-integer => write
//     skipped at gate 2 => zero rows.
//   - unset run (control): the cap var unset, logging enabled => exactly one
//     cli_parse row, and the SAME exit/stdout/stderr bytes. The one-row control
//     proves the byte-identity is not vacuous — logging really is ON and would
//     have written had the cap been healthy.
func TestInvocationLogCLI_MalformedCapVsUnset(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// A cli_parse rejection shape borrowed from the sibling table: an unknown
	// flag on the query subcommand.
	argv := []string{"query", "--nope"}

	malformedDir := prepareStateDir(t)
	malformed := runRecallCLI(t, malformedDir, argv,
		config.InvocationLogCapEnvVar+"=notanint",
	)

	unsetDir := prepareStateDir(t)
	// runRecallCLI's serveEnv() base strips RECALL_INVOCATION_LOG_CAP, so the
	// plain call (no cap extraEnv) IS the cap-unset control.
	unset := runRecallCLI(t, unsetDir, argv)

	assertByteIdentical(t, "malformed-cap", malformed, "cap-unset", unset)

	// Malformed-cap run: gate 2 skipped the write => zero rows.
	malformedRows, err := testkit.ReadInvocationLogStateDir(ctx, malformedDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir (malformed-cap): %v", err)
	}
	if len(malformedRows) != 0 {
		t.Errorf("malformed-cap invocation_log has %d row(s), want 0; a bad cap must skip the write", len(malformedRows))
	}

	// Control: with the cap unset and logging ON, the identical rejection DID
	// write exactly one row — proving the byte-identity above is not vacuous.
	unsetRows, err := testkit.ReadInvocationLogStateDir(ctx, unsetDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir (cap-unset): %v", err)
	}
	if len(unsetRows) != 1 {
		t.Errorf("cap-unset invocation_log has %d row(s), want exactly 1; the control rejection must record with logging ON", len(unsetRows))
	}
}

// TestInvocationLogCLI_MalformedQueryLogVsEnabled pins the PM-required SR-7 CLI
// clause: a malformed RECALL_QUERY_LOG (banana) produces output byte-identical
// to the logging-enabled run and records ZERO rows. A resolution error on the
// switch (recordCLIRejection gate 1) skips the write silently — a bad
// RECALL_QUERY_LOG never disturbs the rejection the CLI is already reporting.
//
// The control is the plain runRecallCLI call, whose helper appends
// RECALL_QUERY_LOG=on last: config.QueryLogOn is the default resolution, so the
// enabled run is behaviourally the same as a truly-unset one and writes exactly
// one row. The banana run overrides that via extraEnv (appended AFTER the
// helper's =on, so last-wins makes banana take effect).
func TestInvocationLogCLI_MalformedQueryLogVsEnabled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	argv := []string{"query", "--nope"}

	bananaDir := prepareStateDir(t)
	banana := runRecallCLI(t, bananaDir, argv,
		config.QueryLogEnvVar+"=banana",
	)

	enabledDir := prepareStateDir(t)
	enabled := runRecallCLI(t, enabledDir, argv)

	assertByteIdentical(t, "malformed-query-log", banana, "logging-enabled", enabled)

	// Banana run: gate 1's resolution error skipped the write => zero rows.
	bananaRows, err := testkit.ReadInvocationLogStateDir(ctx, bananaDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir (malformed-query-log): %v", err)
	}
	if len(bananaRows) != 0 {
		t.Errorf("malformed-query-log invocation_log has %d row(s), want 0; a bad RECALL_QUERY_LOG must skip the write", len(bananaRows))
	}

	// Control: logging enabled => exactly one row, so the byte-identity is not
	// vacuous.
	enabledRows, err := testkit.ReadInvocationLogStateDir(ctx, enabledDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir (logging-enabled): %v", err)
	}
	if len(enabledRows) != 1 {
		t.Errorf("logging-enabled invocation_log has %d row(s), want exactly 1; the control rejection must record with logging ON", len(enabledRows))
	}
}

// assertByteIdentical fails if two runs differ in exit code, stdout, or stderr.
// The two labels name the runs in the failure output so a divergence points at
// which posture drifted. Used by the malformed-cap and malformed-query-log
// cases to pin that a bad env value leaves the operator-visible failure exactly
// as it is under the healthy posture.
func assertByteIdentical(t *testing.T, labelA string, a recallCLIResult, labelB string, b recallCLIResult) {
	t.Helper()
	if a.exitCode != b.exitCode {
		t.Errorf("exit code differs: %s=%d %s=%d", labelA, a.exitCode, labelB, b.exitCode)
	}
	if a.stdout != b.stdout {
		t.Errorf("stdout differs between %s and %s\n--- %s ---\n%q\n--- %s ---\n%q",
			labelA, labelB, labelA, a.stdout, labelB, b.stdout)
	}
	if a.stderr != b.stderr {
		t.Errorf("stderr differs between %s and %s\n--- %s ---\n%q\n--- %s ---\n%q",
			labelA, labelB, labelA, a.stderr, labelB, b.stderr)
	}
}
