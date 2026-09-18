package testkit

// Untagged round-trip test for the release-tier upgrade-state fault
// path (Epic E16 / t3.o7w.yr.qt.3y, team-lead follow-up 2026-09-17).
//
// The release-tagged injectUpgradeInProgress helper writes the
// singleton upgrade_state row via availability.NewUpgradeStateWriter
// backed by a *sql.DB opened through store.Open — the SAME driver
// name, DSN, and per-connection PRAGMAs the resident subprocess uses.
// This test proves the write path is byte-compatible with the
// production store WITHOUT dialing any release backend: we open a
// fresh store.Open temp DB, run SetInProgress → read → Clear → read,
// and assert the state transitions the aggregator will observe at
// release tier.
//
// Also answers the PM aggregator-staleness concern at the writer level:
// the row is committed on SetInProgress return, so a resident-side
// aggregator that re-reads the row on each Status call sees the new
// state on its next probe cadence. This test doesn't drive the
// aggregator directly (that's covered under internal/availability's
// own suite) but does prove the writer's commit semantics hold.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

func TestReleaseFaultUpgradeState_RoundTripAgainstStoreOpen(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer s.Close()

	writer := availability.NewUpgradeStateWriter(s.DB())
	reader := availability.NewUpgradeStateReader(s.DB())
	ctx := context.Background()

	// Baseline: no row — reader reports InProgress=false.
	row0, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("baseline Read: %v", err)
	}
	if row0.InProgress {
		t.Fatalf("baseline: expected InProgress=false, got %+v", row0)
	}

	// Inject: SetInProgress(0, 0) — mirrors the release helper's call.
	if err := writer.SetInProgress(0, 0); err != nil {
		t.Fatalf("SetInProgress: %v", err)
	}
	row1, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("post-inject Read: %v", err)
	}
	if !row1.InProgress {
		t.Fatalf("post-inject: expected InProgress=true, got %+v", row1)
	}

	// Update: SetInProgress(3, 10) — proves INSERT OR REPLACE semantics
	// so a mid-window progress update overwrites cleanly.
	if err := writer.SetInProgress(3, 10); err != nil {
		t.Fatalf("SetInProgress(3,10): %v", err)
	}
	row2, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("post-update Read: %v", err)
	}
	if !row2.InProgress || row2.Done != 3 || row2.Total != 10 {
		t.Fatalf("post-update: expected InProgress=true Done=3 Total=10, got %+v", row2)
	}

	// Clear: teardown path — row goes back to absent (InProgress=false).
	if err := writer.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	row3, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("post-clear Read: %v", err)
	}
	if row3.InProgress {
		t.Fatalf("post-clear: expected InProgress=false, got %+v", row3)
	}
}
