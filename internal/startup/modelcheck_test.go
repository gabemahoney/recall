package startup_test

// Unit tests for the startup routing decision (E15 t3.o7w.zn.3b.t5).
//
// # Contract under test
//
// DecideStartup consumes:
//
//   - the operator-declared config model ID (already validated by the
//     E15 config loader);
//   - the DB's recorded active model ID (via ActiveModelStore);
//   - the durable upgrade-state row (via UpgradeStateReader).
//
// It classifies the boot into exactly one of five routes:
//
//   1. Durable in_progress flag set — priority over every other
//      signal; progress (Done/Total) MUST be preserved in the returned
//      Decision so the caller does not reset it, and the routing
//      decision itself performs NO writes:
//      a. KindCancelUpgrade — config names the recorded active model:
//                             the operator reverted the config
//                             mid-upgrade (b.8cm); the caller cancels
//                             the pending upgrade.
//      b. KindResumeUpgrade — config names any other model (the
//                             upgrade's target, or a third model; the
//                             engine tells the two apart).
//   2. KindFirstRunInit    — no recorded active model. DecideStartup
//                            writes configModelID as the initial
//                            active ID via ActiveModelStore.
//                            SR-1.4: this is initialization, NOT an
//                            upgrade; no upgrade-state row is written.
//   3. KindNormalStartup   — config and DB agree; nothing to do.
//   4. KindUpgrade         — config and DB disagree. The caller
//                            (cmd/recall/serve.go) writes the canonical
//                            in_progress=true, done=0 row via E14's
//                            UpgradeStateWriter — DecideStartup itself
//                            does not write, but its Decision must
//                            carry both PriorActiveModelID (old) and
//                            ConfigModelID (new) so the caller can
//                            format the row and its log message.
//
// # Team-lead ruling (t3.o7w.zn.3b.t5)
//
// On KindUpgrade the entry writes the canonical upgrade-state row;
// on KindResumeUpgrade the entry MUST NOT rewrite the row (done
// preserved). At the unit level here, that maps to:
//
//   - Mismatch tests assert (Kind==KindUpgrade, PriorActiveModelID
//     names the OLD id, ConfigModelID names the NEW id) so the caller
//     has the exact evidence to write (in_progress=true, done=0).
//   - In-progress tests assert (Kind==KindResumeUpgrade or
//     KindCancelUpgrade, Decision.UpgradeState.Done preserves the fake
//     reader's Done). A destructive rewrite by DecideStartup would zero
//     this value.
//
// # In-memory fakes only
//
// No DB, no network, no goroutines. Every dependency is a hand-rolled
// stub whose state is inspectable from the test body. This mirrors the
// task spec's "in-memory/fake store accessor" acceptance criterion.
//
// # No literals outside testkit (SR-10.1)
//
// The two model IDs come from testkit.UpgradeFakeModelIDAlpha /
// UpgradeFakeModelIDBeta — the same pair E15's acceptance tier uses.

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------
// Fake ActiveModelStore.
//
// Records SetActiveModelID calls so the first-run test can prove the
// initial ID landed exactly once. Reads are pure — the fields are
// pre-seeded by the test.
// -----------------------------------------------------------------------

type fakeActiveStore struct {
	id       string
	hasID    bool
	readErr  error
	setErr   error
	setCalls int
	lastSet  string
}

func (s *fakeActiveStore) GetActiveModelID(ctx context.Context) (string, bool, error) {
	if s.readErr != nil {
		return "", false, s.readErr
	}
	return s.id, s.hasID, nil
}

func (s *fakeActiveStore) SetActiveModelID(ctx context.Context, id string) error {
	s.setCalls++
	s.lastSet = id
	if s.setErr != nil {
		return s.setErr
	}
	s.id = id
	s.hasID = true
	return nil
}

// -----------------------------------------------------------------------
// Fake UpgradeStateReader.
//
// One fixed row (or one fixed error). Reads are safe to call
// concurrently with the test body — DecideStartup only calls Read once.
// -----------------------------------------------------------------------

type fakeUpgradeReader struct {
	row availability.UpgradeStateRow
	err error
}

func (r *fakeUpgradeReader) Read(ctx context.Context) (availability.UpgradeStateRow, error) {
	return r.row, r.err
}

// -----------------------------------------------------------------------
// Route 1: match → normal startup, no state written.
// -----------------------------------------------------------------------

// TestDecideStartup_Match_NormalNoStateWritten pins the happy path:
// config == DB, no in-progress flag, no upgrade to run. DecideStartup
// returns KindNormalStartup and MUST NOT touch the active-model row
// (SetActiveModelID is a write reserved for first-run + upgrade flip).
func TestDecideStartup_Match_NormalNoStateWritten(t *testing.T) {
	store := &fakeActiveStore{
		id:    testkit.UpgradeFakeModelIDAlpha,
		hasID: true,
	}
	reader := &fakeUpgradeReader{} // in_progress=false, done=0

	d, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha,
		store,
		reader,
	)
	if err != nil {
		t.Fatalf("DecideStartup: %v", err)
	}
	if d.Kind != startup.KindNormalStartup {
		t.Fatalf("Kind = %v; want KindNormalStartup", d.Kind)
	}
	if d.ConfigModelID != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("ConfigModelID = %q; want %q",
			d.ConfigModelID, testkit.UpgradeFakeModelIDAlpha)
	}
	if d.PriorActiveModelID != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("PriorActiveModelID = %q; want %q",
			d.PriorActiveModelID, testkit.UpgradeFakeModelIDAlpha)
	}
	if store.setCalls != 0 {
		t.Errorf("SetActiveModelID calls = %d; want 0 on match", store.setCalls)
	}
	// The normal-startup Decision must NOT carry an in-progress
	// upgrade row — the caller keys on UpgradeState.InProgress for
	// downstream aggregator wiring.
	if d.UpgradeState.InProgress {
		t.Errorf("UpgradeState.InProgress = true on normal startup; want false")
	}
}

// -----------------------------------------------------------------------
// Route 2: mismatch → upgrade with correct old/new IDs.
//
// The caller (cmd/recall/serve.go) uses PriorActiveModelID as the "old"
// side of the E14 upgrade-state row it writes. If DecideStartup
// swapped or blanked either ID, the caller would write a wrong row —
// this test pins the exact contract.
// -----------------------------------------------------------------------

func TestDecideStartup_Mismatch_UpgradeCarriesOldAndNewIDs(t *testing.T) {
	store := &fakeActiveStore{
		id:    testkit.UpgradeFakeModelIDAlpha, // old (DB)
		hasID: true,
	}
	reader := &fakeUpgradeReader{} // no in-progress flag

	d, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDBeta, // new (config)
		store,
		reader,
	)
	if err != nil {
		t.Fatalf("DecideStartup: %v", err)
	}
	if d.Kind != startup.KindUpgrade {
		t.Fatalf("Kind = %v; want KindUpgrade", d.Kind)
	}
	if d.PriorActiveModelID != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("PriorActiveModelID (old) = %q; want %q",
			d.PriorActiveModelID, testkit.UpgradeFakeModelIDAlpha)
	}
	if d.ConfigModelID != testkit.UpgradeFakeModelIDBeta {
		t.Errorf("ConfigModelID (new) = %q; want %q",
			d.ConfigModelID, testkit.UpgradeFakeModelIDBeta)
	}
	// DecideStartup must NOT flip the active-model row itself —
	// that's the upgrade engine's job at completion (Task 2).
	if store.setCalls != 0 {
		t.Errorf("SetActiveModelID calls = %d; want 0 on upgrade routing "+
			"(the upgrade engine, not DecideStartup, flips the active ID)",
			store.setCalls)
	}
}

// -----------------------------------------------------------------------
// Route 3: first-run → active ID initialized, normal startup.
//
// SR-1.4 pins this as initialization, not an upgrade. DecideStartup
// writes the config's model ID via SetActiveModelID and returns
// KindFirstRunInit; no upgrade state is written.
// -----------------------------------------------------------------------

func TestDecideStartup_FirstRun_InitializesActiveModelID(t *testing.T) {
	store := &fakeActiveStore{} // hasID=false, id=""
	reader := &fakeUpgradeReader{}

	d, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha,
		store,
		reader,
	)
	if err != nil {
		t.Fatalf("DecideStartup: %v", err)
	}
	if d.Kind != startup.KindFirstRunInit {
		t.Fatalf("Kind = %v; want KindFirstRunInit", d.Kind)
	}
	if d.ConfigModelID != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("ConfigModelID = %q; want %q",
			d.ConfigModelID, testkit.UpgradeFakeModelIDAlpha)
	}
	if store.setCalls != 1 {
		t.Fatalf("SetActiveModelID calls = %d; want 1 (first-run initialization)",
			store.setCalls)
	}
	if store.lastSet != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("SetActiveModelID id = %q; want %q",
			store.lastSet, testkit.UpgradeFakeModelIDAlpha)
	}
	if store.id != testkit.UpgradeFakeModelIDAlpha {
		t.Errorf("after init, store.id = %q; want %q",
			store.id, testkit.UpgradeFakeModelIDAlpha)
	}
	if d.UpgradeState.InProgress {
		t.Errorf("first-run must NOT set UpgradeState.InProgress; got true")
	}
}

// TestDecideStartup_FirstRun_ActiveIDWriteFailurePropagates pins the
// error propagation contract for SetActiveModelID: the failure
// surfaces to the caller so main can exit non-zero rather than run
// a partially-initialized DB.
func TestDecideStartup_FirstRun_ActiveIDWriteFailurePropagates(t *testing.T) {
	store := &fakeActiveStore{setErr: errors.New("boom write failed")}
	reader := &fakeUpgradeReader{}

	_, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha,
		store,
		reader,
	)
	if err == nil {
		t.Fatalf("expected error from failed first-run write")
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Errorf("error must carry underlying diagnostic: %v", err)
	}
}

// -----------------------------------------------------------------------
// Route 4: durable in-progress flag → cancel or resume, by config.
//
// A config naming the recorded active model means the operator reverted
// it mid-upgrade (b.8cm): routing to resume would drive an upgrade to
// the model already active, which can never finish, so the route is
// cancel. Any other config resumes; the engine then tells the row's own
// target from a third model (internal/upgrade/engine_test.go). The
// route is the same whether the row recorded its target at entry
// (b.uei) or is a legacy row that records none. Either way the Decision
// carries the reader's row unchanged — Done/Total (a rewrite by
// DecideStartup, or a zeroing on the way out, would cost the operator
// the progress they last saw on the status surface) and the recorded
// target the cancel route names — and nothing is written.
// -----------------------------------------------------------------------

func TestDecideStartup_InProgress_CancelsOnRevertedConfigElseResumes(t *testing.T) {
	const (
		priorDone  = 42
		priorTotal = 100
		// thirdModel stands for a config changed mid-upgrade to a model
		// that is neither the active one nor the upgrade's target.
		thirdModel = "startup-unit-third-model"
	)
	cases := []struct {
		name     string
		active   string // "" = no recorded active model
		target   string // the row's recorded target; "" = legacy row
		config   string
		wantKind startup.DecisionKind
	}{
		{"recorded target: config reverted to the active model cancels",
			testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDAlpha, startup.KindCancelUpgrade},
		{"recorded target: config names the target resumes",
			testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDBeta, startup.KindResumeUpgrade},
		{"recorded target: config names a third model resumes",
			testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, thirdModel, startup.KindResumeUpgrade},
		{"legacy row: config reverted to the active model cancels",
			testkit.UpgradeFakeModelIDAlpha, "", testkit.UpgradeFakeModelIDAlpha, startup.KindCancelUpgrade},
		{"legacy row: config names the upgrade's target resumes",
			testkit.UpgradeFakeModelIDAlpha, "", testkit.UpgradeFakeModelIDBeta, startup.KindResumeUpgrade},
		{"legacy row: config names a third model resumes",
			testkit.UpgradeFakeModelIDAlpha, "", thirdModel, startup.KindResumeUpgrade},
		{"no recorded active model resumes, never cancels",
			"", "", testkit.UpgradeFakeModelIDAlpha, startup.KindResumeUpgrade},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeActiveStore{id: tc.active, hasID: tc.active != ""}
			want := availability.UpgradeStateRow{
				InProgress: true, Done: priorDone, Total: priorTotal, TargetModelID: tc.target,
			}
			reader := &fakeUpgradeReader{row: want}

			d, err := startup.DecideStartup(context.Background(), tc.config, store, reader)
			if err != nil {
				t.Fatalf("DecideStartup: %v", err)
			}
			if d.Kind != tc.wantKind {
				t.Fatalf("Kind = %v; want %v", d.Kind, tc.wantKind)
			}
			if d.ConfigModelID != tc.config || d.PriorActiveModelID != tc.active {
				t.Errorf("IDs = (config %q, prior active %q); want (%q, %q)",
					d.ConfigModelID, d.PriorActiveModelID, tc.config, tc.active)
			}
			if d.UpgradeState != want {
				t.Errorf("UpgradeState = %+v; want %+v (progress and recorded target must pass through unchanged)",
					d.UpgradeState, want)
			}
			if store.setCalls != 0 {
				t.Errorf("SetActiveModelID calls = %d; want 0 (routing an in-progress upgrade writes nothing)",
					store.setCalls)
			}
		})
	}
}

// -----------------------------------------------------------------------
// DB read failure propagation.
//
// Every read error surfaces unwrapped through fmt.Errorf so main can
// distinguish "startup routing failed" from a fault-classified refusal.
// Nothing is silently swallowed.
// -----------------------------------------------------------------------

func TestDecideStartup_ActiveModelReadFailurePropagates(t *testing.T) {
	store := &fakeActiveStore{readErr: errors.New("boom active read")}
	reader := &fakeUpgradeReader{}

	_, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha,
		store,
		reader,
	)
	if err == nil {
		t.Fatalf("expected error from active-model read failure")
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Errorf("error must carry underlying diagnostic: %v", err)
	}
}

func TestDecideStartup_UpgradeStateReadFailurePropagates(t *testing.T) {
	store := &fakeActiveStore{id: testkit.UpgradeFakeModelIDAlpha, hasID: true}
	reader := &fakeUpgradeReader{err: errors.New("boom upgrade_state read")}

	_, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha,
		store,
		reader,
	)
	if err == nil {
		t.Fatalf("expected error from upgrade-state read failure")
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Errorf("error must carry underlying diagnostic: %v", err)
	}
}

// -----------------------------------------------------------------------
// DecisionKind.String coverage.
//
// The label is what operator logs and this suite's test failures print —
// a silent enum drift here would rot every downstream diagnostic.
// -----------------------------------------------------------------------

func TestDecisionKind_String_CoversAllRoutes(t *testing.T) {
	cases := []struct {
		k    startup.DecisionKind
		want string
	}{
		{startup.KindNormalStartup, "normal"},
		{startup.KindFirstRunInit, "first-run-init"},
		{startup.KindUpgrade, "upgrade"},
		{startup.KindResumeUpgrade, "resume-upgrade"},
		{startup.KindCancelUpgrade, "cancel-upgrade"},
	}
	for _, c := range cases {
		if got := c.k.String(); got != c.want {
			t.Errorf("DecisionKind(%d).String() = %q; want %q", c.k, got, c.want)
		}
	}
}
