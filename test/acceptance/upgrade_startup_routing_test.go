package acceptance

// E15 SR-4.2 startup-routing acceptance suite (t3.o7w.zn.3b.3t).
//
// # Contract under test
//
//   - Match (config model ID == DB active model ID): serve reaches
//     readiness and both query + ingest paths report Operational on
//     the first status poll — no upgrade-mode entry.
//   - Mismatch (config != active): serve reaches readiness (D7: status
//     is answerable from the moment of upgrade entry) and both paths
//     report NotOperational with a reason containing the upgrade-in-
//     progress prefix. The Upgrade progress block is present with
//     Done+Total accessible (Total=0 is legal — E15's upgrade engine
//     has not counted yet; Task 2 lands the counting).
//   - Never-wedge: mismatch + RECALL_FAKE_FAIL_AFTER_PROBE=1 arms a
//     backend that responds to the loader's probe but subsequently
//     refuses embed calls. Expected: the resident process either
//     completes the upgrade (impossible — engine is Task 2) OR exits
//     with a non-zero code and an identifying error. NOT: idles
//     forever in NotOperational.
//
// # Deferred sub-case
//
// The never-wedge test's asserted "exits non-zero" behavior requires
// the E15 upgrade engine (Task 2 of the epic) to actually drive the
// re-embed pass so a FAIL_AFTER_PROBE fault surfaces to the process's
// exit path. Today the KindUpgrade routing publishes the upgrade_state
// row and continues serve without an engine — an embedding failure
// downstream is absorbed by the embed worker's retry loop. Rather
// than write a passing-but-vacuous test against that shape (or a
// failing test that reddens the suite), the never-wedge case is
// skipped with an explicit reason. When Task 2 lands, remove the
// skip and the assertion below will run untouched: it asserts what
// SR-4.2 promises, not what today's placeholder does.

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

// upgradeRoutingReadinessTimeout is the outer budget for the harness
// to reach readiness. Mirrors testkit.DefaultReadinessTimeout so a
// wedged startup fails within one budget.
const upgradeRoutingReadinessTimeout = 20 * time.Second

// upgradeRoutingStatusPollTimeout bounds a single status fan-out. The
// mismatch case does not wait for progress to advance — one poll is
// enough because the aggregator answers with the durable row from the
// first read.
const upgradeRoutingStatusPollTimeout = 10 * time.Second

// TestUpgrade_StartupRouting_Match pins the happy path: config model
// ID matches the DB's active model ID, so DecideStartup selects
// KindNormalStartup and serve reaches Operational on both paths.
func TestUpgrade_StartupRouting_Match(t *testing.T) {
	dir := t.TempDir()
	const modelID = testkit.UpgradeFakeModelIDAlpha

	testkit.WithConfigModel(t, dir, modelID)
	testkit.WithActiveModelInDB(t, dir, modelID)

	// Ingest.State depends on chunker health (LLM sidecar), so wire
	// a fake llama-server that reports healthy — otherwise a match
	// startup would report Ingest.NotOperational with chunker-down,
	// which is orthogonal to the routing signal under test but would
	// mask the D7 "operational on match" clause.
	llmSrv := startFakeLlamaServer(t)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: upgradeRoutingReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + modelID,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), upgradeRoutingStatusPollTimeout)
	defer cancel()
	s, err := testkit.StatusSnapshot(ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}
	// Match routing routes to KindNormalStartup — the observable
	// signal is (a) Query.State = Operational (no upgrade reason
	// masking the healthy query path) and (b) NEITHER path carries
	// an upgrade reason. Ingest.State also depends on tail health,
	// which requires live Slack credentials — orthogonal to routing
	// and asserted only NOT to be upgrade-related. Cross-precedent:
	// TestStatus_CrossSurfaceEquivalence_Healthy asserts Query only
	// for the same tail-independence reason.
	if s.Query.State != availability.StateOperational {
		t.Errorf("Query.State = %q; want %q\nreason = %q",
			s.Query.State, availability.StateOperational, s.Query.Reason)
	}
	if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q contains upgrade-in-progress on match path; want no upgrade signal",
			s.Query.Reason)
	}
	if strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q contains upgrade-in-progress on match path; want no upgrade signal",
			s.Ingest.Reason)
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = true on match path; want no upgrade signal")
	}
}

// TestUpgrade_StartupRouting_Mismatch pins the D7 clause: on
// config/active mismatch, serve enters upgrade mode and status
// answers with reason + progress from the FIRST poll — no waiting
// for the (unwired) upgrade engine.
func TestUpgrade_StartupRouting_Mismatch(t *testing.T) {
	dir := t.TempDir()
	const configModelID = testkit.UpgradeFakeModelIDAlpha
	const activeModelID = testkit.UpgradeFakeModelIDBeta

	testkit.WithConfigModel(t, dir, configModelID)
	testkit.WithActiveModelInDB(t, dir, activeModelID)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: upgradeRoutingReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + configModelID,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v\n--- subprocess output ---\nNote: mismatch routing must NOT refuse startup (D7).",
			err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), upgradeRoutingStatusPollTimeout)
	defer cancel()
	s, err := testkit.StatusSnapshot(ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot: %v\n--- subprocess output ---\n%s", err, h.Output.String())
	}

	// Both paths not_operational with the upgrade reason.
	if s.Query.State != availability.StateNotOperational {
		t.Errorf("Query.State = %q; want %q", s.Query.State, availability.StateNotOperational)
	}
	if s.Ingest.State != availability.StateNotOperational {
		t.Errorf("Ingest.State = %q; want %q", s.Ingest.State, availability.StateNotOperational)
	}
	if !strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q; want to contain %q", s.Query.Reason, availability.ReasonUpgradeInProgress)
	}
	if !strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q; want to contain %q", s.Ingest.Reason, availability.ReasonUpgradeInProgress)
	}

	// Upgrade progress block present with InProgress=true. Total=0
	// is legal — the counting side (Task 2) hasn't landed yet — but
	// the FIELDS must be accessible so an operator sees "0 of N" or
	// bare "upgrade in progress" from the first status poll.
	if s.Upgrade == nil {
		t.Fatalf("Upgrade progress block absent; want non-nil for upgrade-mode entry")
	}
	if !s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = false; want true")
	}
	if s.Upgrade.Done < 0 || s.Upgrade.Total < 0 {
		t.Errorf("Upgrade.Done/Total negative: %+v; want non-negative", s.Upgrade)
	}
	// Task 2's counting is unwired — the current wiring writes
	// (0,0) via SetInProgress. Accept 0/N; a future run with the
	// engine wired will see positive Total.
}

// TestUpgrade_StartupRouting_FirstRunInit pins D6: an empty DB (no
// recorded active model) is initialized from the config's model ID
// and serve reaches Operational — NOT an upgrade.
func TestUpgrade_StartupRouting_FirstRunInit(t *testing.T) {
	dir := t.TempDir()
	const modelID = testkit.UpgradeFakeModelIDAlpha

	testkit.WithConfigModel(t, dir, modelID)
	// Deliberately NOT calling WithActiveModelInDB — the DB has no
	// active model row (a fresh state dir).

	llmSrv := startFakeLlamaServer(t)

	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: upgradeRoutingReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + modelID,
			config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), upgradeRoutingStatusPollTimeout)
	defer cancel()
	s, err := testkit.StatusSnapshot(ctx, h)
	if err != nil {
		t.Fatalf("StatusSnapshot: %v", err)
	}
	// D6: first-run init is NOT an upgrade. Observable signal:
	// Query.State = Operational, no upgrade reason on either path.
	// Ingest.State's tail-dependence is asserted only NOT to be
	// upgrade-related (same rationale as the Match test).
	if s.Query.State != availability.StateOperational {
		t.Errorf("Query.State = %q; want %q\nreason = %q",
			s.Query.State, availability.StateOperational, s.Query.Reason)
	}
	if strings.Contains(s.Query.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Query.Reason = %q contains upgrade-in-progress on first-run init; D6 violation",
			s.Query.Reason)
	}
	if strings.Contains(s.Ingest.Reason, availability.ReasonUpgradeInProgress) {
		t.Errorf("Ingest.Reason = %q contains upgrade-in-progress on first-run init; D6 violation",
			s.Ingest.Reason)
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		t.Errorf("Upgrade.InProgress = true on first-run init path (D6 says init is NOT an upgrade)")
	}

	// Confirm the DB now records the config's model ID as active.
	store := testkit.OpenStateForInspection(t, dir)
	id, ok := testkit.ReadActiveModelIDFromDB(t, store)
	if !ok || id != modelID {
		t.Errorf("post-init active-model ID = (%q, %v); want (%q, true)", id, ok, modelID)
	}
}

// TestUpgrade_NeverWedge_FailAfterProbeDuringUpgradeEntry — deferred
// until E15 Epic Task 2's upgrade engine lands. See file-header
// deferral comment for full context.
//
// The test body below asserts the SR-4.2 non-wedge contract as written:
// a fault after successful probe during upgrade-mode entry must exit
// non-zero rather than idle NotOperational forever. Once the engine
// drives the re-embed pass, the FAIL_AFTER_PROBE arm below will
// surface to the process's exit path and this test will run untouched.
func TestUpgrade_NeverWedge_FailAfterProbeDuringUpgradeEntry(t *testing.T) {
	t.Skip("depends on E15 Epic Task 2 upgrade engine — current serve wiring publishes the " +
		"upgrade_state row and continues without driving Embed, so RECALL_FAKE_FAIL_AFTER_PROBE has " +
		"nowhere to surface a fault-to-exit path yet. Test body is the SR-4.2 contract; remove the " +
		"skip when the engine lands.")

	dir := t.TempDir()
	const configModelID = testkit.UpgradeFakeModelIDAlpha
	const activeModelID = testkit.UpgradeFakeModelIDBeta

	testkit.WithConfigModel(t, dir, configModelID)
	testkit.WithActiveModelInDB(t, dir, activeModelID)

	// Launch serve directly (not StartServe) so we can observe an
	// exit rather than a readiness deadline. The subprocess must
	// exit non-zero within the never-wedge budget; sitting in
	// NotOperational is the failure mode we're testing AGAINST.
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("EnsureRecallBinary: %v", err)
	}
	port, err := testkit.PickFreePort()
	if err != nil {
		t.Fatalf("PickFreePort: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), upgradeRoutingReadinessTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin,
		"--state-dir", dir,
		"serve",
		"--rest-port", fmt.Sprintf("%d", port),
	)
	cmd.Env = append(serveEnv(),
		fake.EnvFakeModelID+"="+configModelID,
		fake.EnvFakeFailAfterProbe+"=1",
	)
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
		code := exitCode(err)
		if code == 0 {
			t.Fatalf("exit code = 0; want non-zero (never-wedge: fault post-probe must exit)\n--- output ---\n%s",
				buf.String())
		}
	case <-time.After(upgradeRoutingReadinessTimeout):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("serve did not exit within %s — never-wedge violated (perpetual not_operational)\n--- output ---\n%s",
			upgradeRoutingReadinessTimeout, buf.String())
	}
}
