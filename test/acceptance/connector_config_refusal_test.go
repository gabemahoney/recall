package acceptance

// connectors.yaml config refusals through the real serve, and the
// read-at-start rule (SR-3.4 serve refusal, SR-3.2).
//
// Covered here:
//
//   - Serve refuses to start on representative config errors over a
//     database holding instance data: a connectors.yaml content problem
//     with planted values (an unknown root key), a renamed instance, a
//     missing connectors.yaml, an invalid visibility.yaml beside a valid
//     connectors.yaml, and a cross-file-invalid pair (each file valid
//     alone). Each exits non-zero with one stderr line naming the file
//     (both files for the pair) and the problem kind, echoes no value
//     from the files, never reaches the MCP listener, and writes
//     nothing: the database bytes are unchanged, and user_version, the
//     latch and the connector health rows read the same through the
//     store. The latch staying unset is the proof for the last two rows,
//     whose connectors.yaml declares an instance and so would set it on
//     a start. A one-shot CLI query in the same state prints the same
//     line.
//   - Serve reads connectors.yaml once, at start: an edit to an invalid
//     file while serve runs leaves its MCP reads refused with "caller
//     identity missing", while a one-shot CLI query reports the config
//     error at once; a restart then refuses to start.
//
// Not covered here: every validation class (the config unit tests table
// them), status's report of the problem (the status tests), and the
// caller-identity refusals of a valid deployment
// (connector_deployment_refusal_test.go). Serve exits are observed
// through runServeExpectingExit (upgrade_config_refusal_test.go), and
// every read through the testkit refusal runner.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// TestConnectorConfigRefusal_ServeRefusesToStart runs the refusal rows
// in turn over one state directory holding instance data. Each row
// must leave the directory exactly as prepared, which the next row
// relies on.
func TestConnectorConfigRefusal_ServeRefusesToStart(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), deploymentRefusalTimeout)
	defer cancel()

	st := testkit.PrepareConnectorInstanceData(t)
	before := readConfigRefusalState(t, ctx, st.StateDir)
	if before.latchSet {
		t.Fatal("test invariant: the prepared directory already has the latch set")
	}
	if len(before.health) == 0 {
		t.Fatal("test invariant: the prepared directory has no connector health row to compare")
	}
	dbBefore := dbFileBytes(t, st.StateDir)

	// Each row writes its files over the state directory and checks the
	// refusal output, returning the line without its terminator.
	type refusalRow struct {
		name  string
		write func(t *testing.T)
		line  func(t *testing.T, who, out string) string
	}
	connectorsRow := func(name string, f testkit.ConnectorsFixture, problem config.ConnectorsConfigProblem, planted []string) refusalRow {
		return refusalRow{
			name:  name,
			write: func(t *testing.T) { f.Write(t, st.StateDir) },
			line: func(t *testing.T, who, out string) string {
				return assertConfigRefusalLine(t, who, out, st.StateDir, problem, planted)
			},
		}
	}
	unknownKey := testkit.ConnectorsInvalidUnknownKey()
	invalidVis := testkit.VisibilityInvalidUnknownKey()
	pair := testkit.ConfigPairCycleOverMaxAge()
	cases := []refusalRow{
		connectorsRow("unknown key", unknownKey, unknownKey.Problem, unknownKey.Planted),
		connectorsRow("renamed instance over instance data", testkit.ConnectorsRenamed(st.JSONLPath),
			config.ConnectorsConfigInstanceOmitted, []string{testkit.ConnectorsInstanceRenamed, st.JSONLPath}),
		connectorsRow("missing file over instance data", testkit.ConnectorsAbsent(),
			config.ConnectorsConfigMissingWithInstanceData, nil),
		{
			name: "invalid visibility.yaml beside a valid connectors.yaml",
			write: func(t *testing.T) {
				testkit.ConnectorsSingle(st.JSONLPath).Write(t, st.StateDir)
				invalidVis.Write(t, st.StateDir)
			},
			line: func(t *testing.T, who, out string) string {
				return assertVisRefusalLine(t, who, out, st.StateDir, invalidVis)
			},
		},
		{
			name:  "cross-file-invalid pair",
			write: func(t *testing.T) { pair.Write(t, st.StateDir) },
			line: func(t *testing.T, who, out string) string {
				return assertPairRefusalLine(t, who, out, st.StateDir, pair)
			},
		},
	}
	cli, err := testkit.NewCLIOnlyHarness(st.StateDir, env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.write(t)

			code, out := runServeExpectingExit(t, st.StateDir, env)
			if code == 0 {
				t.Fatalf("serve exit code = 0; want non-zero\n--- output ---\n%s", out)
			}
			line := tc.line(t, "serve", string(out))

			res, err := testkit.RunCLIRefusal(ctx, cli, queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}))
			if err != nil {
				t.Fatalf("CLI query: %v", err)
			}
			if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{res.Surface: res}, ""); err != nil {
				t.Errorf("CLI query: %v", err)
			}
			if res.Text != line {
				t.Errorf("CLI query refusal %q differs from serve's line %q", res.Text, line)
			}

			if got := dbFileBytes(t, st.StateDir); got != dbBefore {
				t.Errorf("database bytes changed by the refused start or the refused query")
			}
		})
	}

	// Read through the store only after every byte comparison: opening
	// it for writing may checkpoint the WAL.
	if after := readConfigRefusalState(t, ctx, st.StateDir); !reflect.DeepEqual(after, before) {
		t.Errorf("store state changed by the refusals:\n got %+v\nwant %+v", after, before)
	}
}

// TestConnectorConfigRefusal_ServeReadsConfigAtStartOnly: an invalid
// edit while serve runs changes nothing for serve (MCP still refuses
// with "caller identity missing"), the CLI sees the config error at
// once, and the next serve start refuses.
func TestConnectorConfigRefusal_ServeReadsConfigAtStartOnly(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), deploymentRefusalTimeout)
	defer cancel()

	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   h.StateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}

	invalid := testkit.ConnectorsInvalidUnknownKey()
	invalid.Write(t, h.StateDir)
	browse := queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)})

	mcpRes, err := testkit.RunMCPRefusal(ctx, srv, browse)
	if err != nil {
		t.Fatalf("MCP query: %v", err)
	}
	if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{mcpRes.Surface: mcpRes},
		core.RefusalCallerIdentityMissing); err != nil {
		t.Errorf("MCP query on the running serve after the edit: %v", err)
	}

	cliRes, err := testkit.RunCLIRefusal(ctx, srv, browse)
	if err != nil {
		t.Fatalf("CLI query: %v", err)
	}
	if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{cliRes.Surface: cliRes}, ""); err != nil {
		t.Errorf("CLI query after the edit: %v", err)
	}
	line := assertConfigRefusalLine(t, "CLI query", cliRes.Text+"\n", h.StateDir, invalid.Problem, invalid.Planted)

	if err := srv.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}
	code, out := runServeExpectingExit(t, h.StateDir, env)
	if code == 0 {
		t.Fatalf("restarted serve exit code = 0; want non-zero\n--- output ---\n%s", out)
	}
	if got := assertConfigRefusalLine(t, "restarted serve", string(out), h.StateDir, invalid.Problem, invalid.Planted); got != line {
		t.Errorf("restarted serve's line %q differs from the CLI's %q", got, line)
	}
}

// assertConfigRefusalLine checks that out is exactly one line,
// "recall: connectors config "<path>" invalid: <problem>...", which
// names the file and the problem kind and contains no planted value, and
// returns the line without its terminator. The proof that no listener
// opened is that serve exits non-zero at the config gate, before
// OpenRuntime; the single line is supporting evidence only, since
// serve logs nothing when its listener opens.
func assertConfigRefusalLine(t *testing.T, who, out, stateDir string, problem config.ConnectorsConfigProblem, planted []string) string {
	t.Helper()
	line, ok := strings.CutSuffix(out, "\n")
	if !ok || strings.Contains(line, "\n") {
		t.Errorf("%s output is not exactly one line:\n%s", who, out)
	}
	wantPrefix := fmt.Sprintf("%sconnectors config %q invalid: %s", testkit.CLIRefusalPrefix,
		config.ConnectorsConfigPath(stateDir), problem)
	if !strings.HasPrefix(line, wantPrefix) {
		t.Errorf("%s output %q does not start with %q", who, line, wantPrefix)
	}
	for _, p := range planted {
		if strings.Contains(out, p) {
			t.Errorf("%s output echoes the file's value %q:\n%s", who, p, out)
		}
	}
	return line
}

// assertPairRefusalLine checks that out is exactly one line,
// "recall: connectors config "<path>" and visibility config "<path>"
// invalid together: <rule>...", naming both files of stateDir and both
// keys, with no planted value of f (the configured durations) or its
// connectors.yaml source path, and returns the line without its
// terminator.
func assertPairRefusalLine(t *testing.T, who, out, stateDir string, f testkit.ConfigPairFixture) string {
	t.Helper()
	line, ok := strings.CutSuffix(out, "\n")
	if !ok || strings.Contains(line, "\n") {
		t.Errorf("%s output is not exactly one line:\n%s", who, out)
	}
	wantPrefix := fmt.Sprintf("%sconnectors config %q and visibility config %q invalid together: %s", testkit.CLIRefusalPrefix,
		config.ConnectorsConfigPath(stateDir), config.VisibilityConfigPath(stateDir), config.ConfigPairProblemLabel)
	if !strings.HasPrefix(line, wantPrefix) {
		t.Errorf("%s output %q does not start with %q", who, line, wantPrefix)
	}
	for _, key := range []string{config.ConfigPairConnectorsKey, config.ConfigPairVisibilityKey} {
		if !strings.Contains(line, "key "+key) {
			t.Errorf("%s output %q does not name key %q", who, line, key)
		}
	}
	assertNoneOf(t, who+" output", out, append(append([]string(nil), f.Planted...), testkit.ConnectorsPlantSourcePath))
	return line
}

// configRefusalState is what a refused start must leave unchanged, as
// read through the store.
type configRefusalState struct {
	userVersion int
	latchSet    bool
	health      []store.ConnectorHealth
}

// readConfigRefusalState opens the store of stateDir and reads its
// user_version, latch and connector health rows.
func readConfigRefusalState(t *testing.T, ctx context.Context, stateDir string) configRefusalState {
	t.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	var st configRefusalState
	if err := s.DB().QueryRowContext(ctx, "PRAGMA user_version").Scan(&st.userVersion); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	latch, err := s.EnforcementLatch(ctx)
	if err != nil {
		t.Fatalf("store.EnforcementLatch: %v", err)
	}
	st.latchSet = latch.Set
	if st.health, err = s.ListConnectorHealth(ctx); err != nil {
		t.Fatalf("store.ListConnectorHealth: %v", err)
	}
	return st
}

// dbFileBytes returns the database file's bytes followed by its WAL's
// (a missing WAL reads as empty), so any committed write shows.
func dbFileBytes(t *testing.T, stateDir string) string {
	t.Helper()
	var b strings.Builder
	for _, path := range []string{config.DBPath(stateDir), config.DBPath(stateDir) + "-wal"} {
		data, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("read %s: %v", filepath.Base(path), err)
		}
		b.Write(data)
		b.WriteString("\x00--\x00")
	}
	return b.String()
}
