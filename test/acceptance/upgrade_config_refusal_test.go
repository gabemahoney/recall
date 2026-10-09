package acceptance

// E15 SR-4.2 config-refusal acceptance suite (t3.o7w.zn.3b.m4).
//
// # Contract under test
//
// `recall serve` refuses to start on any of four operator-visible
// config faults. On refusal the process:
//
//   1. exits with a non-zero code (no listener, no background loop);
//   2. writes a human-readable error to stdout/stderr naming the
//      specific fault (path, model, dimension, backend message);
//   3. never writes upgrade_state (the row is absent OR unchanged);
//   4. never reaches readiness — no partially-operational service.
//
// # Fault classification (team-lead ruling, this iteration)
//
// Fault iii (unservable-model) is triggered by a backend that
// SUCCEEDS its probe but reports a DIFFERENT model ID than the
// config requests. An unreachable backend is degraded startup, not
// refusal — that path is verified by the E14 embedder-down row test,
// not here. This suite deliberately drives fault iii via
// RECALL_FAKE_MODEL_ID=Y with config=X (probe succeeds, wrong ID)
// rather than RECALL_FAKE_REFUSE_PROBE=1 (probe unreachable), so the
// classification stays aligned with the loader's semantic split.
//
// # Never-wedge clause (deferred)
//
// The spec also calls for a "never-wedge" test: a fault after
// successful probe but before the first embed must exit non-zero
// rather than idle not_operational. That case requires E15's upgrade-
// mode entry path (Task 2, not yet wired) or a fault during first-run
// init that propagates to process exit. Neither shape is testable
// today — the current wiring routes mismatch/resume to startup
// refusal (already covered by the four-case tests here) and leaves
// FailAfterProbe in normal-mode as a degraded-status signal (not a
// wedge, but also not a non-zero exit). Deferred to the sibling
// t3.o7w.zn.3b.3t suite once Engineer's upgrade-mode-entry lands;
// documented here so a future reader knows the gap is deliberate.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// upgradeRefusalWaitTimeout is the outer budget for the subprocess to
// exit after startup begins. Generous to absorb cold `go build` under
// -race; a runaway process still fails the test within one budget.
const upgradeRefusalWaitTimeout = 20 * time.Second

// TestUpgrade_ConfigRefusal_MissingFile drives fault i: no
// model_config.yaml exists. Expected: non-zero exit, output contains
// "model_config.yaml is missing" and the absolute path, upgrade_state
// row remains absent.
func TestUpgrade_ConfigRefusal_MissingFile(t *testing.T) {
	t.Parallel()
	dir := prepareUpgradeStateDir(t)
	testkit.WithMissingConfig(t, dir)

	code, out := runServeExpectingExit(t, dir, nil)
	if code == 0 {
		t.Fatalf("exit code = 0; want non-zero\n--- output ---\n%s", string(out))
	}
	assertOutputContains(t, out,
		"model_config.yaml is missing",
		"missing-file",
	)
	assertNoUpgradeStateWritten(t, dir)
}

// TestUpgrade_ConfigRefusal_Unparsable drives fault ii: file exists
// but the YAML body is garbage. Expected: non-zero exit, output
// contains "unparsable".
func TestUpgrade_ConfigRefusal_Unparsable(t *testing.T) {
	t.Parallel()
	dir := prepareUpgradeStateDir(t)
	testkit.WithUnparsableConfig(t, dir)

	code, out := runServeExpectingExit(t, dir, nil)
	if code == 0 {
		t.Fatalf("exit code = 0; want non-zero\n--- output ---\n%s", string(out))
	}
	assertOutputContains(t, out,
		"unparsable",
	)
	assertNoUpgradeStateWritten(t, dir)
}

// TestUpgrade_ConfigRefusal_Unservable drives fault iii: config names
// model-A, the fake probe reports model-B. Loader classifies as
// "unservable-model" and refuses. Expected: non-zero exit, output
// contains "is not servable" plus BOTH model IDs so an operator can
// see the mismatch at a glance.
func TestUpgrade_ConfigRefusal_Unservable(t *testing.T) {
	t.Parallel()
	dir := prepareUpgradeStateDir(t)
	testkit.WithConfigModel(t, dir, testkit.UpgradeFakeModelIDAlpha)

	// Fake reports model-B; config asks for model-A. Loader's
	// fault-iii "backend is serving X" branch fires.
	env := []string{
		fake.EnvFakeModelID + "=" + testkit.UpgradeFakeModelIDBeta,
	}
	code, out := runServeExpectingExit(t, dir, env)
	if code == 0 {
		t.Fatalf("exit code = 0; want non-zero\n--- output ---\n%s", string(out))
	}
	assertOutputContains(t, out,
		"is not servable",
		testkit.UpgradeFakeModelIDAlpha,
		testkit.UpgradeFakeModelIDBeta,
	)
	assertNoUpgradeStateWritten(t, dir)
}

// TestUpgrade_ConfigRefusal_DimensionMismatch drives fault iv: config
// and probe agree on model ID, but the probed dimension disagrees with
// the vec0 table's dimension. Expected: non-zero exit, output contains
// "dimension" plus both numbers, and (critically) no upgrade_state
// row — a dimension-changing model requires a vec0 rebuild and must
// refuse BEFORE any upgrade state is written.
func TestUpgrade_ConfigRefusal_DimensionMismatch(t *testing.T) {
	t.Parallel()
	dir := prepareUpgradeStateDir(t)
	testkit.WithConfigModel(t, dir, testkit.UpgradeFakeModelIDAlpha)

	// Pick a dim that clearly disagrees with store.EmbeddingDim.
	// The value's exact number does not matter; the disagreement does.
	const wrongDim = 768
	if wrongDim == store.EmbeddingDim {
		t.Fatalf("test invariant: wrongDim %d equals store.EmbeddingDim — pick a different value", wrongDim)
	}
	env := []string{
		fake.EnvFakeModelID + "=" + testkit.UpgradeFakeModelIDAlpha,
		fake.EnvFakeProbeDim + "=" + fmt.Sprintf("%d", wrongDim),
	}
	code, out := runServeExpectingExit(t, dir, env)
	if code == 0 {
		t.Fatalf("exit code = 0; want non-zero\n--- output ---\n%s", string(out))
	}
	assertOutputContains(t, out,
		fmt.Sprintf("dimension %d", wrongDim),
		fmt.Sprintf("dimension %d", store.EmbeddingDim),
	)
	assertNoUpgradeStateWritten(t, dir)
}

// -----------------------------------------------------------------------
// Local helpers
// -----------------------------------------------------------------------

// prepareUpgradeStateDir returns a fresh temp state directory. Unlike
// prepareStateDir (serve_lifecycle_test.go), it does NOT preload the
// testkit corpus — a config-refusal test just needs an empty state
// dir the loader can inspect. Also does NOT call testkit.Load, which
// would auto-write a valid model_config.yaml and defeat every fault
// case (this file explicitly shapes the file after the fact).
func prepareUpgradeStateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	// Guarantee no config exists at this point. WithMissingConfig is
	// idempotent and cheap; the fault-i test overrides this by design.
	testkit.WithMissingConfig(t, dir)
	return dir
}

// runServeExpectingExit builds recall, launches `recall serve`, and
// waits for the process to exit within upgradeRefusalWaitTimeout.
// Returns the exit code and combined stdout+stderr. Fatals on wire
// setup / build failure; a genuinely-non-terminating subprocess is
// killed and reported as a test failure so a wedge is loud.
//
// Env is appended to sanitised parent env (matching testkit.StartServe's
// discipline) with a canned fake-tier prime, so the subprocess picks
// up the caller's overrides on top of a clean baseline.
//
// The env is resolved before the wait deadline starts: the first
// serveEnv call in a process builds the fake concept table, and that
// build is setup, not serve's exit time.
func runServeExpectingExit(t *testing.T, stateDir string, extraEnv []string) (int, []byte) {
	t.Helper()
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("EnsureRecallBinary: %v", err)
	}
	mcpPort, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("PickServePort: %v", err)
	}
	env := append(serveEnv(), extraEnv...)
	// Refused when extraEnv undoes serveEnv's closed-sidecar pin.
	testkit.RequireSidecarEnv(t, env)
	ctx, cancel := context.WithTimeout(context.Background(), upgradeRefusalWaitTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin,
		"--state-dir", stateDir,
		"serve",
		"--mcp-port", fmt.Sprintf("%d", mcpPort),
	)
	cmd.Env = env
	var buf safeBuffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	if err := cmd.Start(); err != nil {
		t.Fatalf("start recall serve: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		return exitCode(err), []byte(buf.String())
	case <-time.After(upgradeRefusalWaitTimeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("serve did not exit within %s — never-wedge violated\n--- output ---\n%s",
			upgradeRefusalWaitTimeout, buf.String())
		return -1, nil
	}
}

// assertOutputContains checks each substring is present in out.
// Reports every missing fragment in one failure so a single run
// diagnoses the whole message shape.
func assertOutputContains(t *testing.T, out []byte, wants ...string) {
	t.Helper()
	body := string(out)
	var missing []string
	for _, w := range wants {
		if !strings.Contains(body, w) {
			missing = append(missing, w)
		}
	}
	if len(missing) > 0 {
		t.Errorf("subprocess output missing substrings %v\n--- output ---\n%s", missing, body)
	}
}

// assertNoUpgradeStateWritten opens the state dir, reads the
// canonical upgrade-state row, and asserts it is the zero value
// (absent-or-zero). Loader-refused startups MUST NOT write upgrade
// state — the SR-4.2 clause "refused before any upgrade state is
// written" is the whole point of the four-fault gate.
func assertNoUpgradeStateWritten(t *testing.T, stateDir string) {
	t.Helper()
	// If the store file was never created (loader refused before DB
	// open — the fault-i/ii cases), there's nothing to inspect and
	// nothing was written. Only open when the file exists.
	if _, err := os.Stat(stateDir); err != nil {
		return
	}
	s, err := store.Open(stateDir)
	if err != nil {
		// A store-open failure here would mean the subprocess DID
		// write something structural; failing loudly matches the
		// contract's intent.
		t.Fatalf("open store for upgrade-state inspection: %v", err)
	}
	defer func() { _ = s.Close() }()
	row := testkit.ReadUpgradeStateRow(t, s.DB())
	if row.InProgress || row.Done != 0 || row.Total != 0 {
		t.Errorf("upgrade_state row written on refusal: %+v; want zero", row)
	}
}

// silence potential unused-import warnings if a future refactor
// trims references.
var _ = errors.New
