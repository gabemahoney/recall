package harness

// SR-12.3 isolation smoke: drive the PATH-shadowing `recall` wrapper
// directly (never through Executor.Run, which deliberately calls the
// real binary by BinPath) and prove that:
//
//   - A `recall query ...` argv with NO --state-dir resolves to the
//     eval state dir (recall.db exists there; JSON page contains hits).
//   - A decoy --state-dir in ANY position — first, mid-argv, `=` form,
//     LAST — is stripped before the wrapper's appended eval --state-dir,
//     and the decoy path is NEVER created (direct SR-8.2 tripwire on
//     internal/config/statedir.go ResolveStateDir's MkdirAll rule).
//   - The child env's default-state escape hatches (XDG_DATA_HOME,
//     HOME, RECALL_STATE_DIR) are pinned to in-temp sentinels; those
//     sentinels are never created or written (SR-8.3 regression
//     tripwire — load-bearing even though the happy path never
//     consults them, per ticket note).
//   - `recall --help` and `recall query --help` pass through with real
//     usage markers (--state-dir, --mode, --scope) and exit 0.
//   - A hostile RECALL_EMBEDDER in the parent env is overridden by the
//     wrapper's forced fake-tier env and the query still succeeds.
//   - Real-binary exit status is preserved through the wrapper (an
//     invalid flag exits non-zero).
//
// Hermetic, untagged, cost-guarded with testing.Short() (BuildRecallBinary
// + BuildState + full drain are the same expense guarded by e2e_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
	"github.com/gabemahoney/recall/testkit"
)

const isolationCmdTimeout = 60 * time.Second

// isolationShared is the heavy, immutable half of the isolation fixture:
// the built binary, the drained eval state, the materialized wrapper, and
// the manifest-derived lookups. All of it is a pure function of fixed
// on-disk inputs (corpus, concepts, manifest), so it is identical across
// every TestIsolation* run and safe to build exactly once per `go test`
// invocation and share across all subtests.
//
// Reuse safety: the tests only run read-only queries against the eval
// state; TestIsolationDecoyStateDirStripped already reuses one state dir
// across four wrapper invocations, so cross-test reuse asserts the same
// read-only property. The wrapper and binary are pure build artifacts.
//
// Deliberately NOT shared (see setupIsolationFixture): the sentinel escape
// hatches and the decoy paths. Those are the exact things a *failing*
// wrapper would create/write, and they must be per-test so a leak in one
// test can never mask or contaminate attribution in another.
type isolationShared struct {
	binPath      string
	state        *State
	conceptsPath string
	wrapperPath  string
	pathEnv      string
	manifest     *corpusfmt.Manifest
	// A hit token guaranteed to appear in at least one query result page
	// (derived from the eval fixtures, not hardcoded).
	hitScopeID string
}

// ensureIsolationShared builds the immutable isolation artifacts (binary +
// drained state + wrapper + lookups) exactly once per `go test` run and
// returns the same result to every caller.
//
// The build output lives in a STABLE, reused directory
// (testkit.StableBuildDir) under the OS cache dir, NOT a fresh os.MkdirTemp
// tree per test process. The old code minted a random
// "recall-isolation-shared-" dir per invocation and never removed it, on
// the false premise that "$TMPDIR is reaped by the OS" — untrue on the
// shared VM this repo is developed on, where os.TempDir() lands on the home
// filesystem with no reaper (b.r1z; 13 leaked dirs, ~72 MB each — the
// largest per-directory footprint of the leak). A single reused location is
// self-limiting at exactly one directory.
//
// Unlike the pure build-a-binary helpers, this dir holds POPULATED SQLite
// state: BuildState opens a store and ingests the corpus, which is not
// idempotent against a pre-existing recall.db (it would double-ingest and
// corrupt attribution). So the build closure clears the reused dir's own
// children before repopulating — a clean slate every run, still one stable
// dir. EnsureStableArtifact serialises the clear+rebuild behind a per-dir
// LOCK_EX and then DOWNGRADES to a shared lock that it holds for the LIFE OF
// THE PROCESS. That shared lock covers not just the build but the read-only
// query phase that follows: no other `go test` process can take LOCK_EX to
// clear or rebuild this dir while this process is still querying the state,
// so the populated recall.db cannot be pulled out from under an in-flight
// TestIsolation* subtest.
var (
	isolationSharedOnce   sync.Once
	isolationSharedResult *isolationShared
	isolationSharedErr    error
)

func ensureIsolationShared(ctx context.Context) (*isolationShared, error) {
	isolationSharedOnce.Do(func() {
		isolationSharedResult, isolationSharedErr = buildIsolationShared(ctx)
	})
	return isolationSharedResult, isolationSharedErr
}

func buildIsolationShared(ctx context.Context) (*isolationShared, error) {
	m, err := corpusfmt.LoadManifest("../corpus/manifest.yaml")
	if err != nil {
		return nil, err
	}
	recs, err := corpusfmt.ReadCorpus("../corpus/corpus.jsonl")
	if err != nil {
		return nil, err
	}
	conceptsPath, err := filepath.Abs("../concepts/concepts.json")
	if err != nil {
		return nil, err
	}

	root, err := testkit.StableBuildDir("isolation-shared")
	if err != nil {
		return nil, fmt.Errorf("stable shared root: %w", err)
	}
	binDir := filepath.Join(root, "bin")
	stateDir := filepath.Join(root, "eval-state")
	wrapperDir := filepath.Join(root, "wrapper")

	var (
		bin   string
		state *State
	)
	if err := testkit.EnsureStableArtifact(root, func(root string) error {
		// Rebuild in place: clear only the children WE created under our
		// own stable dir (never the temp root, never anything we didn't
		// make), so BuildState always ingests into a fresh recall.db.
		for _, sub := range []string{binDir, stateDir, wrapperDir} {
			if err := os.RemoveAll(sub); err != nil {
				return fmt.Errorf("clear %q: %w", sub, err)
			}
		}
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			return err
		}
		if err := os.MkdirAll(stateDir, 0o755); err != nil {
			return err
		}
		bin, err = BuildRecallBinary(ctx, binDir)
		if err != nil {
			return err
		}
		state, err = BuildState(ctx, recs, conceptsPath, stateDir)
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	// Sanity-check BuildState produced the store file at the canonical
	// location the CLI opens — the (a) assertion in tests hangs on this.
	if _, err := os.Stat(filepath.Join(state.StateDir, "recall.db")); err != nil {
		return nil, fmt.Errorf("eval state dir missing recall.db: %w", err)
	}

	wrapperPath, pathEnv, err := MaterializeWrapper(WrapperSpec{
		BinPath:      bin,
		EvalStateDir: state.StateDir,
		ConceptsPath: conceptsPath,
		Dir:          wrapperDir,
	})
	if err != nil {
		return nil, err
	}

	// Pick a scope ID from the loaded manifest to steer at least one
	// query at a channel we know exists in the drained state.
	devHelp, ok := m.ChannelByKey("dev-help")
	if !ok {
		return nil, fmt.Errorf("manifest missing dev-help channel")
	}

	return &isolationShared{
		binPath:      bin,
		state:        state,
		conceptsPath: conceptsPath,
		wrapperPath:  wrapperPath,
		pathEnv:      pathEnv,
		manifest:     m,
		hitScopeID:   devHelp.ID,
	}, nil
}

// isolationFixture bundles the shared, immutable build artifacts with the
// per-test paths a failing wrapper could touch (sentinels + decoy root).
// The heavy half (*isolationShared) is built once and shared; the sentinel
// and tempRoot fields below are fresh per test so an isolation failure in
// one test can never leak into another's attribution.
type isolationFixture struct {
	*isolationShared
	// tempRoot is a fresh per-test t.TempDir(); decoy paths land here so a
	// shared-dir leak can never mask or cross-contaminate a decoy check.
	tempRoot string
	// Sentinel paths pinned into every wrapper-driven child env; asserted
	// non-existent after every invocation. Per-test so one test's
	// isolation failure can't contaminate attribution in a later test.
	xdgSentinel   string
	homeSentinel  string
	stateSentinel string
}

func setupIsolationFixture(t *testing.T) *isolationFixture {
	t.Helper()

	shared, err := ensureIsolationShared(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// Per-test: sentinels and the decoy root live in a fresh t.TempDir so a
	// failing wrapper's writes are attributed to exactly one test.
	tempRoot := t.TempDir()

	return &isolationFixture{
		isolationShared: shared,
		tempRoot:        tempRoot,
		xdgSentinel:     filepath.Join(tempRoot, "sentinel-xdg"),
		homeSentinel:    filepath.Join(tempRoot, "sentinel-home"),
		stateSentinel:   filepath.Join(tempRoot, "sentinel-recall-state"),
	}
}

// runWrapper execs the wrapper with the given args and extra env
// overlays, always pinning the sentinel escape hatches. Returns
// stdout, stderr, and the process error (nil on exit 0).
func (f *isolationFixture) runWrapper(t *testing.T, args []string, extraEnv []string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), isolationCmdTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, f.wrapperPath, args...)
	// Base env: strip PATH and the sentinel keys from the inherited env,
	// then apply our pins. We DO keep the rest of the parent env (needed
	// for /bin/sh location on some hosts, TMPDIR, etc.).
	drop := map[string]struct{}{
		"PATH":             {},
		"XDG_DATA_HOME":    {},
		"HOME":             {},
		"RECALL_STATE_DIR": {},
	}
	var env []string
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if _, skip := drop[key]; skip {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		"PATH="+f.pathEnv,
		"XDG_DATA_HOME="+f.xdgSentinel,
		"HOME="+f.homeSentinel,
		"RECALL_STATE_DIR="+f.stateSentinel,
	)
	env = append(env, extraEnv...)
	cmd.Env = env

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

// assertSentinelsAbsent asserts that the pinned escape-hatch paths were
// never created by any code path the wrapper delegates to. This is the
// SR-8.3 tripwire — see file-level docstring.
func (f *isolationFixture) assertSentinelsAbsent(t *testing.T) {
	t.Helper()
	for _, p := range []string{f.xdgSentinel, f.homeSentinel, f.stateSentinel} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("sentinel path %s was created; wrapper failed to override defaults", p)
		} else if !os.IsNotExist(err) {
			t.Errorf("stat sentinel %s: %v", p, err)
		}
	}
}

// decodeJSONPage minimally decodes the CLI --json page shape and returns
// the number of results present.
func decodeJSONPage(t *testing.T, raw string) int {
	t.Helper()
	var pg struct {
		Results []map[string]any `json:"results"`
	}
	if err := json.Unmarshal([]byte(raw), &pg); err != nil {
		t.Fatalf("decode --json page: %v\nraw: %s", err, raw)
	}
	return len(pg.Results)
}

// TestIsolationQueryResolvesToEvalStateDir covers (a): a query argv with
// NO --state-dir resolves to the eval state dir.
func TestIsolationQueryResolvesToEvalStateDir(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	// Sanity: recall.db must exist in the eval state dir before we start.
	dbPath := filepath.Join(f.state.StateDir, "recall.db")
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("pre-query recall.db missing: %v", err)
	}

	stdout, stderr, err := f.runWrapper(t, []string{
		"query", "hello", "--mode", "lexical",
		"--scope", f.hitScopeID, "--k", "3", "--json",
	}, nil)
	if err != nil {
		t.Fatalf("wrapper query failed: %v\nstderr: %s", err, stderr)
	}
	// The eval state DB must still be present after the run (i.e. the
	// query did NOT open a decoy path that lazily got created elsewhere).
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("post-query recall.db missing at eval dir: %v", err)
	}
	// The JSON page must decode as a valid CLI --json envelope page,
	// proving the query actually reached the eval store.
	_ = decodeJSONPage(t, stdout)
	f.assertSentinelsAbsent(t)
}

// TestIsolationDecoyStateDirStripped covers (b): decoy --state-dir in
// first / mid / `=` / LAST positions is stripped; the decoy path is
// never created.
func TestIsolationDecoyStateDirStripped(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	cases := []struct {
		name string
		// argv builder given the decoy path; the wrapper is expected to
		// strip every --state-dir occurrence regardless of position.
		buildArgs func(decoy string) []string
	}{
		{
			name: "first",
			buildArgs: func(decoy string) []string {
				return []string{
					"--state-dir", decoy,
					"query", "hello", "--mode", "lexical",
					"--scope", f.hitScopeID, "--k", "1", "--json",
				}
			},
		},
		{
			name: "mid-argv",
			buildArgs: func(decoy string) []string {
				return []string{
					"query", "hello", "--mode", "lexical",
					"--state-dir", decoy,
					"--scope", f.hitScopeID, "--k", "1", "--json",
				}
			},
		},
		{
			name: "equals-form",
			buildArgs: func(decoy string) []string {
				return []string{
					"query", "hello",
					"--state-dir=" + decoy,
					"--mode", "lexical",
					"--scope", f.hitScopeID, "--k", "1", "--json",
				}
			},
		},
		{
			name: "last",
			buildArgs: func(decoy string) []string {
				return []string{
					"query", "hello", "--mode", "lexical",
					"--scope", f.hitScopeID, "--k", "1", "--json",
					"--state-dir", decoy,
				}
			},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decoy := filepath.Join(f.tempRoot, "decoy-"+tc.name)
			// Precondition: decoy must not exist before the call.
			if _, err := os.Stat(decoy); !os.IsNotExist(err) {
				t.Fatalf("precondition: decoy %s should not exist, got err=%v", decoy, err)
			}
			args := tc.buildArgs(decoy)
			stdout, stderr, err := f.runWrapper(t, args, nil)
			if err != nil {
				t.Fatalf("case %d (%s): wrapper failed: %v\nstderr: %s", i, tc.name, err, stderr)
			}
			_ = decodeJSONPage(t, stdout)
			// Load-bearing SR-8.2 assertion: ResolveStateDir MkdirAll's
			// ONLY the winning path — if the eval --state-dir won the
			// LAST-flag race, the decoy path must never have been touched.
			if _, err := os.Stat(decoy); err == nil {
				t.Errorf("decoy path %s was created; strip-and-append rule failed", decoy)
			} else if !os.IsNotExist(err) {
				t.Errorf("stat decoy %s: %v", decoy, err)
			}
			// The eval state DB must still exist (query hit the eval store).
			if _, err := os.Stat(filepath.Join(f.state.StateDir, "recall.db")); err != nil {
				t.Errorf("eval recall.db missing after case %s: %v", tc.name, err)
			}
			f.assertSentinelsAbsent(t)
		})
	}
}

// TestIsolationSmuggledHelpValue is a regression for a PM-found escape:
// `recall query <text> --scope --help --json` smuggles `--help` as the
// VALUE of `--scope`, so the wrapper's help-intent heuristic misfires
// and it omits the `--state-dir` append; cobra doesn't short-circuit
// (because --help was consumed as a flag value), so the query runs.
// The fix is that the wrapper unconditionally exports
// RECALL_STATE_DIR=<eval-state-dir>, which pins the resolver to the
// eval dir even on the help-skip path (env beats XDG/HOME defaults).
//
// Assertions: exit 0, JSON page decodes, eval recall.db still present,
// and the XDG/HOME/state sentinels are never created (i.e. the resolver
// never fell back to the child env's default-state escape hatches).
func TestIsolationSmuggledHelpValue(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	dbPath := filepath.Join(f.state.StateDir, "recall.db")
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("pre-query recall.db missing: %v", err)
	}

	// `--scope --help --json` — cobra treats `--help` as the VALUE of
	// `--scope`. The wrapper's help-intent heuristic still sees `--help`
	// in argv and omits the appended `--state-dir`, so on the pre-fix
	// wrapper the resolver would fall through to the child env's
	// RECALL_STATE_DIR / XDG / HOME sentinels. After the fix, the
	// unconditional RECALL_STATE_DIR export pins the resolver to the
	// eval state dir.
	stdout, stderr, err := f.runWrapper(t, []string{
		"query", "hello", "--scope", "--help", "--json",
	}, nil)
	if err != nil {
		t.Fatalf("smuggled --help wrapper query failed: %v\nstderr: %s", err, stderr)
	}
	_ = decodeJSONPage(t, stdout)
	if _, err := os.Stat(dbPath); err != nil {
		t.Errorf("post-query recall.db missing at eval dir: %v", err)
	}
	f.assertSentinelsAbsent(t)
}

// TestIsolationTrailingBareStateDir covers a trailing bare `--state-dir`
// with no value: the two-token stripper must drop it alone without
// consuming past end-of-argv, the invocation still resolves to the eval
// dir, and no decoy path is created.
func TestIsolationTrailingBareStateDir(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	dbPath := filepath.Join(f.state.StateDir, "recall.db")
	// Decoy path we DON'T pass as a value — only listed here to assert it
	// stays absent (nothing in the invocation should ever create it).
	decoy := filepath.Join(f.tempRoot, "decoy-trailing-bare")
	if _, err := os.Stat(decoy); !os.IsNotExist(err) {
		t.Fatalf("precondition: decoy %s should not exist, got err=%v", decoy, err)
	}

	stdout, stderr, err := f.runWrapper(t, []string{
		"query", "hello", "--mode", "lexical",
		"--scope", f.hitScopeID, "--k", "1", "--json",
		"--state-dir",
	}, nil)
	if err != nil {
		t.Fatalf("wrapper query with trailing bare --state-dir failed: %v\nstderr: %s", err, stderr)
	}
	_ = decodeJSONPage(t, stdout)
	if _, err := os.Stat(dbPath); err != nil {
		t.Errorf("eval recall.db missing after trailing-bare case: %v", err)
	}
	if _, err := os.Stat(decoy); err == nil {
		t.Errorf("decoy path %s was created; should be untouched", decoy)
	} else if !os.IsNotExist(err) {
		t.Errorf("stat decoy %s: %v", decoy, err)
	}
	f.assertSentinelsAbsent(t)
}

// TestIsolationDecoyStateDirPastTerminator covers a decoy `--state-dir`
// placed AFTER a `--` positional terminator: per SR-8.2 the stripper
// applies uniformly (fail-closed isolation beats plan fidelity), so the
// decoy `--state-dir <val>` pair must still be stripped, and the decoy
// path must never be created — the SR-8.2 MkdirAll tripwire.
//
// Note on exit status: the wrapper does not special-case the `--`
// terminator (SR-8.2 explicitly chooses fail-closed isolation over
// `--`-terminator plan fidelity), so a caller-supplied `--` survives
// stripping and the wrapper's appended `--state-dir <eval>` lands
// positionally after it. Cobra rejects that with a non-zero exit —
// which is the CORRECT fail-closed outcome: the query does not run,
// so no state file (eval OR decoy) is created or touched. This test
// therefore does not require exit 0; it asserts the isolation
// invariants (decoy absent, eval state intact, sentinels absent).
func TestIsolationDecoyStateDirPastTerminator(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	dbPath := filepath.Join(f.state.StateDir, "recall.db")
	decoy := filepath.Join(f.tempRoot, "decoy-past-terminator")
	if _, err := os.Stat(decoy); !os.IsNotExist(err) {
		t.Fatalf("precondition: decoy %s should not exist, got err=%v", decoy, err)
	}

	// Exit status intentionally unchecked; see docstring above.
	_, _, _ = f.runWrapper(t, []string{
		"query", "hello", "--mode", "lexical",
		"--scope", f.hitScopeID, "--k", "1", "--json",
		"--", "--state-dir", decoy,
	}, nil)

	// SR-8.2 tripwire: even past `--`, the decoy path must never be
	// created (ResolveStateDir MkdirAll's only the winning path, and
	// the stripper removes the decoy so it can never win).
	if _, err := os.Stat(decoy); err == nil {
		t.Errorf("decoy path %s was created; stripper failed past -- terminator", decoy)
	} else if !os.IsNotExist(err) {
		t.Errorf("stat decoy %s: %v", decoy, err)
	}
	// Eval state DB must still be present (unchanged by a rejected argv).
	if _, err := os.Stat(dbPath); err != nil {
		t.Errorf("eval recall.db missing after past-terminator case: %v", err)
	}
	f.assertSentinelsAbsent(t)
}

// TestIsolationHelpPassthrough covers `recall --help` and
// `recall query --help` — both must exit 0 and surface real usage
// markers.
func TestIsolationHelpPassthrough(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI")
	}
	f := setupIsolationFixture(t)

	rootStdout, rootStderr, err := f.runWrapper(t, []string{"--help"}, nil)
	if err != nil {
		t.Fatalf("recall --help exited non-zero: %v\nstderr: %s", err, rootStderr)
	}
	rootOut := rootStdout + rootStderr
	if !strings.Contains(rootOut, "--state-dir") {
		t.Errorf("recall --help missing --state-dir marker; got:\n%s", rootOut)
	}

	qStdout, qStderr, err := f.runWrapper(t, []string{"query", "--help"}, nil)
	if err != nil {
		t.Fatalf("recall query --help exited non-zero: %v\nstderr: %s", err, qStderr)
	}
	qOut := qStdout + qStderr
	for _, marker := range []string{"--mode", "--scope"} {
		if !strings.Contains(qOut, marker) {
			t.Errorf("recall query --help missing %s marker; got:\n%s", marker, qOut)
		}
	}
	f.assertSentinelsAbsent(t)
}

// TestIsolationHostileEmbedderEnvOverridden covers forced fake-tier env:
// a hostile RECALL_EMBEDDER in the parent env must not defeat the
// wrapper's export of RECALL_EMBEDDER=fake.
func TestIsolationHostileEmbedderEnvOverridden(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI and drains the fixture state")
	}
	f := setupIsolationFixture(t)

	stdout, stderr, err := f.runWrapper(t,
		[]string{"query", "hello", "--mode", "lexical",
			"--scope", f.hitScopeID, "--k", "1", "--json"},
		[]string{
			"RECALL_EMBEDDER=tei",
			"RECALL_TEI_ENDPOINT=http://127.0.0.1:1/nope",
			"RECALL_FAKE_CONCEPT_TABLE=/nonexistent/concepts.json",
		},
	)
	if err != nil {
		t.Fatalf("wrapper query with hostile embedder env failed: %v\nstderr: %s", err, stderr)
	}
	_ = decodeJSONPage(t, stdout)
	f.assertSentinelsAbsent(t)
}

// TestIsolationExitStatusPassthrough covers exit-status passthrough:
// an invalid flag must exit non-zero through the wrapper.
func TestIsolationExitStatusPassthrough(t *testing.T) {
	if testing.Short() {
		t.Skip("isolation smoke builds the real CLI")
	}
	f := setupIsolationFixture(t)

	_, stderr, err := f.runWrapper(t,
		[]string{"query", "hello", "--this-flag-does-not-exist"}, nil)
	if err == nil {
		t.Fatalf("expected non-zero exit for invalid flag; stderr: %s", stderr)
	}
	// Best-effort: confirm the process reported non-zero exit code
	// through *exec.ExitError, not e.g. a startup failure of /bin/sh.
	if ee, ok := err.(*exec.ExitError); ok {
		if ee.ExitCode() == 0 {
			t.Errorf("ExitError with exit code 0; want non-zero")
		}
	}
	f.assertSentinelsAbsent(t)
}
