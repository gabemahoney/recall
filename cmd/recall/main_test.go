package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// unmarshalQueryPage decodes the E5 page-shaped `recall query --json`
// stdout and returns the results array as []map[string]any — the shape
// every existing envelope-level assertion in this package works
// against. Pre-E5 tests unmarshaled stdout directly as an array; the
// new wire shape wraps it under "results" (SR-5.4 pagination). All
// legacy call sites route through this helper so the wrapper key stays
// centralized.
func unmarshalQueryPage(t testing.TB, stdout string) []map[string]any {
	t.Helper()
	var page struct {
		Results   []map[string]any `json:"results"`
		HasMore   bool             `json:"has_more"`
		Cursor    *string          `json:"cursor,omitempty"`
		RequestID *string          `json:"request_id,omitempty"`
	}
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	if page.Results == nil {
		// Preserve the pre-E5 invariant that an empty envelope list
		// serializes as `[]` not `null`; a nil Results after decoding
		// means the "results" key was missing, which is a wire-shape
		// bug worth failing loudly.
		t.Fatalf("query --json: missing or null results key (%q)", stdout)
	}
	return page.Results
}

// queryPageRequestID is the CENTRALIZED sibling accessor for the SR-2.2
// request_id echoed on the `recall query --json` page (core.Page.RequestID,
// `json:"request_id,omitempty"`). It decodes the same page envelope as
// unmarshalQueryPage but returns the request_id under the absent-not-empty
// pin: present==true only when the key exists in the wire JSON (a nil
// pointer after decode, or a total key absence, both yield present==false).
// Every CLI-tier request_id assertion routes through this — no per-test
// ad-hoc structs — so the wire key stays in one place. `id` is the decoded
// value when present; callers assert well-formedness via
// testkit.WellFormedRequestID.
func queryPageRequestID(t testing.TB, stdout string) (id string, present bool) {
	t.Helper()
	// Two-pass: the typed decode gives the value under omitempty semantics;
	// a generic-map pass distinguishes "key absent" (pre-feature
	// continuation) from "key present" so the omission contract is testable
	// at the CLI tier, matching the JSON path's absent-not-empty design pin.
	var typed struct {
		RequestID *string `json:"request_id,omitempty"`
	}
	if err := json.Unmarshal([]byte(stdout), &typed); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	var raw map[string]any
	if err := json.Unmarshal([]byte(stdout), &raw); err != nil {
		t.Fatalf("query --json raw parse: %v (%q)", err, stdout)
	}
	if _, keyPresent := raw["request_id"]; !keyPresent {
		return "", false
	}
	if typed.RequestID == nil {
		// Key present but null — a wire-shape bug (the design pin is
		// absent-not-null). Fail loudly rather than report a phantom value.
		t.Fatalf("query --json: request_id key present but null (%q)", stdout)
	}
	return *typed.RequestID, true
}

// queryPageResultsRaw returns the raw JSON bytes of the results array
// so tests that already know how to unmarshal into a typed envelope
// slice ([]coretype.Envelope) can pipe the bytes through their
// existing decoder without a second decode pass.
func queryPageResultsRaw(t testing.TB, stdout string) []byte {
	t.Helper()
	var page struct {
		Results json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	if len(page.Results) == 0 {
		t.Fatalf("query --json: missing results key (%q)", stdout)
	}
	return page.Results
}

// isolate scrubs environment so Execute doesn't inherit a real state dir and
// pins HOME to a temp dir so any accidental default resolution stays hermetic.
//
// After scrubbing, isolate primes the fake embedder tier — RECALL_EMBEDDER=fake
// plus the process-wide testkit concept table path — so every in-process CLI
// test defaults to a self-contained, network-free embedder. Rationale: E14
// t2.o7w.kh.33 Task 1 introduced a query-refusal gate that fires when the
// SR-8 embedder probe reports down. A one-shot CLI without a primed fake tier
// resolves the default TEI endpoint, dials the loopback default, the probe
// reports down (no TEI process on this VM), and every query — including
// browse — refuses. Priming the fake tier here matches SR-10.2's unit-tier
// CLI seam convention (see primeFakeEmbedderEnvM in query_semantic_e2e_test.go)
// so a caller relying on `isolate` alone gets the same green-by-default
// behaviour without every test file re-priming.
//
// A test that WANTS a different tier can override with t.Setenv after
// calling isolate — later Setenv wins.
//
// isolate also pins the two XDG homes the supervisor resolves (SR-18.3):
// XDG_CONFIG_HOME, so no CLI test reads a developer's supervisor.yaml, and
// XDG_STATE_HOME, so the supervisor control directory (lock, control
// record, explicit-stop marker, restart requests) lives in a test-owned
// directory and `recall supervise stop` never writes the real one. Each is
// a fresh, empty temp dir rather than "" so a value in the developer's
// shell can't leak through and the fallback below $HOME is never needed.
// RECALL_SECRETS_FILE (config.SecretsFileEnvVar) is pinned to empty, so
// the secrets file resolves inside that fresh config home (SR-18.3).
//
// The sidecar endpoints (RECALL_TEI_ENDPOINT, RECALL_LLM_ENDPOINT) need no
// pin here: TestMain pins them package-wide to
// testkit.ClosedSidecarEndpoint (testmain_test.go), for tests that skip
// isolate too.
func isolate(t *testing.T) {
	t.Helper()
	t.Setenv(config.StateDirEnvVar, "")
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("HOME", t.TempDir())
	t.Setenv(config.ConfigHomeEnvVar, t.TempDir())
	t.Setenv(config.StateHomeEnvVar, t.TempDir())
	// Pin the secrets-file override to empty, so the secrets path resolves
	// inside the fresh config home above, where no file exists: no test
	// reads a developer's secrets file. A test that wants one writes it
	// with testkit.WriteSecretsFile and applies WrittenSecrets.Setenv.
	t.Setenv(config.SecretsFileEnvVar, "")
	// Pin the SR-3 query-log switch to its unset-equivalent so a value in
	// the developer's shell can't flip existing CLI tests (empty==unset
	// ruling — config.ResolveQueryLogging treats "" as the enabled
	// default). t.Setenv can only SET, not unset, so "" is the strongest
	// hermetic pin available. Tests exercising the switch override this
	// with a later t.Setenv (later Setenv wins).
	t.Setenv(config.QueryLogEnvVar, "")
	// Pin the connectors' base-URL override to empty (the production
	// URLs), so an in-process serve never reads a value from the
	// developer's shell. A test that hands serve a fake overrides it with
	// a later t.Setenv.
	t.Setenv(config.ConnectorBaseURLEnvVar, "")
	// Prime the fake tier — see the file-header rationale.
	path, err := testkit.EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatalf("isolate: prime fake concept table: %v", err)
	}
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, path)
}

func run(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Execute(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestExecute_NoArgsShowsUsage_NoStateDirTouched(t *testing.T) {
	isolate(t)
	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	code, stdout, stderr := run(t)
	if code != 0 {
		t.Fatalf("no-args exit: got %d, want 0. stderr=%q", code, stderr)
	}
	combined := stdout + stderr
	if !strings.Contains(combined, "Usage:") {
		t.Fatalf("no-args output should include Usage:, got %q", combined)
	}
	// Must not create the default state directory when only printing help.
	if _, err := os.Stat(filepath.Join(xdg, config.DefaultStateDirName)); err == nil {
		t.Fatalf("no-args must not create state dir under XDG_DATA_HOME")
	}
}

func TestExecute_HelpFlagShowsUsage_NoStateDirTouched(t *testing.T) {
	isolate(t)
	xdg := t.TempDir()
	t.Setenv("XDG_DATA_HOME", xdg)

	code, stdout, stderr := run(t, "--help")
	if code != 0 {
		t.Fatalf("--help exit: got %d, want 0. stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout+stderr, "Usage:") {
		t.Fatalf("--help output should contain Usage:")
	}
	if _, err := os.Stat(filepath.Join(xdg, config.DefaultStateDirName)); err == nil {
		t.Fatalf("--help must not create state dir")
	}
}

func TestExecute_UnknownSubcommand_NonZeroExitAndUsage(t *testing.T) {
	isolate(t)

	code, _, stderr := run(t, "this-command-does-not-exist")
	if code == 0 {
		t.Fatalf("unknown subcommand should exit non-zero, got 0. stderr=%q", stderr)
	}
	if !strings.Contains(stderr, "Usage:") {
		t.Fatalf("unknown subcommand should print usage on stderr, got %q", stderr)
	}
}

func TestExecute_QueryUsesResolvedStateDir_Plumbing(t *testing.T) {
	// Verify the resolved state-dir path is what the query command actually
	// receives at its strongest available seam: query resolves via
	// internal/config, so a valid flag path must materialize on disk and
	// config.DBPath(resolved) must point inside it. Query now runs
	// end-to-end (empty result on an empty store), so success plus a
	// materialized state dir proves the resolver ran with the flag value.
	isolate(t)

	stateDir := filepath.Join(t.TempDir(), "explicit-state")
	code, _, stderr := run(t, "--state-dir", stateDir, "query")

	if code != 0 {
		t.Fatalf("query should exit 0 on empty store, got %d. stderr=%q", code, stderr)
	}

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("state dir was not created via query path: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("resolved state dir %q not a directory", stateDir)
	}

	// The store opened by query calls config.DBPath on the resolved
	// dir. Assert that contract holds for the path query resolved.
	absState, _ := filepath.Abs(stateDir)
	db := config.DBPath(absState)
	if filepath.Dir(db) != absState {
		t.Fatalf("DBPath(%q)=%q not rooted in state dir", absState, db)
	}
	if filepath.Base(db) != config.DBFileName {
		t.Fatalf("DBPath basename: got %q want %q", filepath.Base(db), config.DBFileName)
	}
}

func TestExecute_QueryUsesEnvStateDir(t *testing.T) {
	isolate(t)
	envDir := filepath.Join(t.TempDir(), "env-state")
	t.Setenv(config.StateDirEnvVar, envDir)

	code, _, stderr := run(t, "query")
	if code != 0 {
		t.Fatalf("query should exit 0 on empty store, got %d. stderr=%q", code, stderr)
	}
	if _, err := os.Stat(envDir); err != nil {
		t.Fatalf("env-provided state dir was not created: %v", err)
	}
}

func TestExecute_QuerySurfacesStateDirError(t *testing.T) {
	isolate(t)

	// Point flag at a regular file so ResolveStateDir returns an error;
	// Execute must return non-zero and write the error to stderr.
	bad := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(bad, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}

	code, _, stderr := run(t, "--state-dir", bad, "query")
	if code == 0 {
		t.Fatalf("expected non-zero exit for invalid state dir")
	}
	if !strings.Contains(stderr, "state directory") {
		t.Fatalf("stderr should describe the state-dir error, got %q", stderr)
	}
}

func TestExecute_QueryAcceptsRepeatableFilter(t *testing.T) {
	// Guards the flag surface promised by t3.o7w.ad.pz.q9: --filter
	// key=value is repeatable. If a future refactor drops StringArray,
	// parsing fails and this test catches it before feature work piles on.
	// Uses synthetic (non-corpus) keys/values to stay clear of SR-10.1.
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "s")

	code, _, stderr := run(t,
		"--state-dir", stateDir,
		"query",
		"--filter", "k1=v1",
		"--filter", "k2=v2",
	)
	if code != 0 {
		t.Fatalf("query with repeated --filter should exit 0, got %d. stderr=%q", code, stderr)
	}
}
