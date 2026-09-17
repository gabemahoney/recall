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
// It classifies the boot into exactly one of four routes:
//
//   1. KindResumeUpgrade  — durable in_progress flag set. Priority
//                            over every other signal; progress
//                            (Done/Total) MUST be preserved in the
//                            returned Decision so the caller does not
//                            reset it. The routing decision itself
//                            performs NO writes.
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
//   - Resume tests assert (Kind==KindResumeUpgrade,
//     Decision.UpgradeState.Done preserves the fake reader's Done).
//     A destructive rewrite by DecideStartup would zero this value.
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
// Route 4: durable in-progress flag → resume without progress reset.
//
// The Decision.UpgradeState.Done value MUST equal the reader's Done —
// a rewrite by DecideStartup (or a zeroing on the way out) would cost
// the operator the progress they last saw on the status surface.
// -----------------------------------------------------------------------

func TestDecideStartup_ResumeUpgrade_PreservesDoneProgress(t *testing.T) {
	const (
		priorDone  = 42
		priorTotal = 100
	)
	store := &fakeActiveStore{
		id:    testkit.UpgradeFakeModelIDAlpha, // old (still recorded)
		hasID: true,
	}
	reader := &fakeUpgradeReader{
		row: availability.UpgradeStateRow{
			InProgress: true,
			Done:       priorDone,
			Total:      priorTotal,
		},
	}

	// Config here happens to be the new model — the resume path is
	// keyed on the durable flag, not on config comparison.
	d, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDBeta,
		store,
		reader,
	)
	if err != nil {
		t.Fatalf("DecideStartup: %v", err)
	}
	if d.Kind != startup.KindResumeUpgrade {
		t.Fatalf("Kind = %v; want KindResumeUpgrade", d.Kind)
	}
	if d.UpgradeState.Done != priorDone {
		t.Errorf("UpgradeState.Done = %d; want %d (progress must NOT be reset)",
			d.UpgradeState.Done, priorDone)
	}
	if d.UpgradeState.Total != priorTotal {
		t.Errorf("UpgradeState.Total = %d; want %d", d.UpgradeState.Total, priorTotal)
	}
	if !d.UpgradeState.InProgress {
		t.Errorf("UpgradeState.InProgress = false; want true on resume")
	}
	if store.setCalls != 0 {
		t.Errorf("SetActiveModelID calls = %d; want 0 on resume "+
			"(active-ID flip is the upgrade engine's job at completion)",
			store.setCalls)
	}
}

// TestDecideStartup_ResumeUpgrade_TakesPrecedenceOverConfigMatch pins
// the priority rule: even when the config happens to match the DB's
// recorded active ID, a set durable in_progress flag still routes to
// resume. Rationale: the operator may have flipped the config back
// mid-upgrade, but the durable flag is the truth about "an upgrade is
// in flight" — writes are still gated until the engine clears it.
func TestDecideStartup_ResumeUpgrade_TakesPrecedenceOverConfigMatch(t *testing.T) {
	store := &fakeActiveStore{
		id:    testkit.UpgradeFakeModelIDAlpha,
		hasID: true,
	}
	reader := &fakeUpgradeReader{
		row: availability.UpgradeStateRow{InProgress: true, Done: 7, Total: 11},
	}

	d, err := startup.DecideStartup(
		context.Background(),
		testkit.UpgradeFakeModelIDAlpha, // config MATCHES DB
		store,
		reader,
	)
	if err != nil {
		t.Fatalf("DecideStartup: %v", err)
	}
	if d.Kind != startup.KindResumeUpgrade {
		t.Fatalf("Kind = %v; want KindResumeUpgrade (durable flag wins over match)", d.Kind)
	}
	if d.UpgradeState.Done != 7 || d.UpgradeState.Total != 11 {
		t.Errorf("progress not preserved: got Done=%d Total=%d; want 7/11",
			d.UpgradeState.Done, d.UpgradeState.Total)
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
	}
	for _, c := range cases {
		if got := c.k.String(); got != c.want {
			t.Errorf("DecisionKind(%d).String() = %q; want %q", c.k, got, c.want)
		}
	}
}
