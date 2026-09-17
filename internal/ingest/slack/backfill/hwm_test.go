package backfill_test

// Unit tests for the per-channel high-water-mark store
// (backfill.LoadMarks / backfill.Marks).
//
// # Scope
//
// These tests exercise the mark file in isolation from the coordinator:
// LoadMarks semantics on a fresh state directory, Set persistence and
// its atomic-rename discipline, backwards-move rejection, zero-ts
// no-op, snapshot independence, and — the property the coordinator
// depends on — the STRICTLY-GREATER lower bound. A message whose ts
// equals the persisted mark was already emitted by the run that
// advanced the mark to that value; a resumed WalkExport must skip it.
// That last property is verified end-to-end here (round-trip the mark
// through disk, then feed it as WalkExport's after argument) so the
// hwm_test.go file owns the "boundary excludes equal" acceptance
// criterion the ticket calls out.
//
// # SR-10.1 discipline
//
// No testkit corpus literals appear here. All identifiers come from
// the backfill-package fixture vocabulary already established in
// parser_test.go (CBFA*-prefixed IDs, "backfill fixture" text). Those
// constants are backfill-owned and are not on testkit's deny set.

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
)

// TestMarks_LoadMissing_ReturnsEmpty is the cold-start case: a fresh
// state directory with no hwm.json must not error. Get for any channel
// returns the zero time, which is the sentinel WalkExport reads as
// "no mark — emit everything".
func TestMarks_LoadMissing_ReturnsEmpty(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: unexpected err: %v", err)
	}
	if got := m.Get(fxChanAlphaID); !got.IsZero() {
		t.Fatalf("Get on fresh Marks: %v, want zero", got)
	}
	if snap := m.Snapshot(); len(snap) != 0 {
		t.Fatalf("Snapshot on fresh Marks: %d entries, want 0", len(snap))
	}
	want := filepath.Join(dir, backfill.HWMFileName)
	if m.Path() != want {
		t.Fatalf("Path: %q, want %q", m.Path(), want)
	}
	// LoadMarks does not eagerly create the file — that side effect
	// would leak an "empty" hwm.json onto a deployment that never ran
	// a backfill. Confirm the file is still absent.
	if _, err := os.Stat(m.Path()); err == nil {
		t.Fatalf("LoadMarks created an empty hwm.json; should be lazy")
	}
}

// TestMarks_LoadRequiresStagingRoot rejects an empty stagingRoot as
// wiring error. A silent success would put the mark file at the
// process's CWD, which is the recipe for a resume that mysteriously
// re-emits everything on the next run.
func TestMarks_LoadRequiresStagingRoot(t *testing.T) {
	t.Parallel()
	if _, err := backfill.LoadMarks(""); err == nil {
		t.Fatalf("LoadMarks(\"\"): expected error, got nil")
	}
	if _, err := backfill.LoadMarks("   "); err == nil {
		t.Fatalf("LoadMarks(whitespace): expected error, got nil")
	}
}

// TestMarks_SetPersistsAcrossReload proves the atomic rewrite: a Set
// in one *Marks instance is visible to a fresh LoadMarks from the same
// directory. Round-trip precision is asserted at Slack-native
// microsecond granularity because a float64 seconds-since-epoch
// encoding (the earlier implementation) quantised ~1us of a ts at
// 1.7e9-second magnitudes — the reloaded mark drifted below the
// original, ts==mark on re-run then re-emitted the boundary message.
// The persistence contract is stronger than "not earlier": the
// reloaded mark MUST equal the persisted mark exactly, so the parser's
// strictly-greater HWM guard keeps the boundary message excluded
// across restarts, not just within one process lifetime.
func TestMarks_SetPersistsAcrossReload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	// Slack timestamps ship as seconds.microseconds; a microsecond-
	// precision ts is the on-the-wire case the persistence must
	// round-trip exactly. Value chosen to make the fractional
	// component non-trivial (003300us) and the seconds value near a
	// real Slack ts magnitude so the fix is exercised where the
	// earlier float64 encoding used to drift.
	ts := time.Unix(1726561234, 3300*int64(time.Microsecond/time.Nanosecond)).UTC()
	if err := m.Set(fxChanAlphaID, ts); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// Persistence must be immediate: the coordinator relies on Set
	// having flushed the mark before it returns, so a crash between
	// Set and the next channel does not lose the just-earned mark.
	if _, err := os.Stat(m.Path()); err != nil {
		t.Fatalf("stat marks file after Set: %v", err)
	}

	m2, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks reload: %v", err)
	}
	got := m2.Get(fxChanAlphaID)
	if !got.Equal(ts) {
		t.Fatalf("reloaded mark: %v, want %v", got, ts)
	}
}

// TestMarks_SetBackwards_RejectedAndPriorIntact is the invariant guard
// against silent history re-open. A caller that inadvertently passes a
// SMALLER ts must be told, not silently swallowed. The in-memory and
// on-disk state must both still hold the prior (larger) mark after the
// rejection.
func TestMarks_SetBackwards_RejectedAndPriorIntact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	high := time.Unix(2_000_000_000, 0).UTC()
	low := time.Unix(1_000_000_000, 0).UTC()
	if err := m.Set(fxChanAlphaID, high); err != nil {
		t.Fatalf("Set(high): %v", err)
	}
	if err := m.Set(fxChanAlphaID, low); err == nil {
		t.Fatalf("Set(low) after high: expected error, got nil")
	}
	if got := m.Get(fxChanAlphaID); got.UnixMicro() != high.UnixMicro() {
		t.Fatalf("in-memory mark after rejection: %v, want %v", got, high)
	}
	m2, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks reload: %v", err)
	}
	if got := m2.Get(fxChanAlphaID); got.UnixMicro() != high.UnixMicro() {
		t.Fatalf("on-disk mark after rejection: %v, want %v", got, high)
	}
}

// TestMarks_SetZeroTime_NoOp: a WalkExport that emitted nothing this
// pass reports a zero LatestTs. The coordinator forwards that value
// unchanged; Set must treat it as "no new information" and NOT rewrite
// the file. Rewriting on every no-op pass would burn IO for nothing and
// touch the mtime of an otherwise stable operator artifact.
func TestMarks_SetZeroTime_NoOp(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	if err := m.Set(fxChanAlphaID, time.Time{}); err != nil {
		t.Fatalf("Set(zero): %v", err)
	}
	if got := m.Get(fxChanAlphaID); !got.IsZero() {
		t.Fatalf("Get after Set(zero): %v, want zero", got)
	}
	if _, err := os.Stat(m.Path()); err == nil {
		t.Fatalf("Set(zero) unexpectedly persisted a file at %s", m.Path())
	}
}

// TestMarks_SetRequiresChannelID guards the other wiring error — an
// empty channel ID would collapse every future Get into the same key.
func TestMarks_SetRequiresChannelID(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	if err := m.Set("", time.Unix(1000, 0).UTC()); err == nil {
		t.Fatalf("Set(empty channel): expected error, got nil")
	}
}

// TestMarks_Snapshot_IsIndependentCopy: an operator or test tool that
// takes a Snapshot must not be able to mutate the internal map by
// mutating the returned view. Otherwise a diagnostic tool that happens
// to `delete(snap, X)` would silently un-mark a channel.
func TestMarks_Snapshot_IsIndependentCopy(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	m, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	ts := time.Unix(1704067200, 0).UTC()
	if err := m.Set(fxChanAlphaID, ts); err != nil {
		t.Fatalf("Set: %v", err)
	}
	snap := m.Snapshot()
	if _, ok := snap[fxChanAlphaID]; !ok {
		t.Fatalf("Snapshot missing just-set channel")
	}
	delete(snap, fxChanAlphaID)
	if got := m.Get(fxChanAlphaID); got.IsZero() {
		t.Fatalf("mutating Snapshot mutated source Marks (got zero for %s)", fxChanAlphaID)
	}
}

// TestMarks_StrictlyGreaterLowerBound_TsEqualIsExcluded is the
// end-to-end invariant the coordinator relies on. After a run whose
// LatestTs is T is persisted to the mark file, a fresh run with the
// reloaded mark used as WalkExport's `after` argument must NOT re-emit
// the message whose ts equals T — that message was already handed off
// by the prior run. Strictly-greater; equal is excluded.
//
// The fixture used is testdata/multi/CBFA1 whose max ts is the sole
// message at that timestamp, so a mark equal to LatestTs should reduce
// MessagesEmitted to zero on the resume.
func TestMarks_StrictlyGreaterLowerBound_TsEqualIsExcluded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	root := filepath.Join(fxRootMulti, fxChanAlphaID)
	ch := fixtureChannel(fxChanAlphaID, fxChanAlphaName)

	// Baseline: no mark → walker emits everything and returns the
	// largest emitted ts.
	base := &collector{}
	baseRes, err := backfill.WalkExport(ctx, root, ch, time.Time{}, base.emit)
	if err != nil {
		t.Fatalf("baseline WalkExport: %v", err)
	}
	if baseRes.LatestTs.IsZero() {
		t.Fatalf("baseline LatestTs is zero — fixture yields no ts")
	}
	if baseRes.MessagesEmitted == 0 {
		t.Fatalf("baseline emitted zero messages — fixture problem")
	}

	// Persist the mark and FORCE A RELOAD before feeding it into the
	// resumed WalkExport. Now that the on-disk shape is RFC3339Nano
	// (lossless at Slack's microsecond precision), the strictly-greater
	// boundary must hold across a process restart, not just within one
	// process lifetime. A test that Gets from the same Marks instance
	// would silently miss a regression that lost precision on the round
	// trip — so we drop the writer, re-open from disk, and use the
	// reloaded mark.
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	if err := marks.Set(fxChanAlphaID, baseRes.LatestTs); err != nil {
		t.Fatalf("Set mark: %v", err)
	}
	// Simulate a restart: obtain the mark exclusively via a fresh
	// LoadMarks against the same directory.
	reloaded, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks reload: %v", err)
	}
	mark := reloaded.Get(fxChanAlphaID)
	if !mark.Equal(baseRes.LatestTs) {
		t.Fatalf("mark round-tripped through disk drifted: got=%v want=%v (persistence must be lossless at Slack µs precision)",
			mark, baseRes.LatestTs)
	}

	// Resume: mark equals baseline LatestTs; the strictly-greater
	// guard must exclude the single message at that ts, yielding zero
	// emissions.
	resumed := &collector{}
	resumedRes, err := backfill.WalkExport(ctx, root, ch, mark, resumed.emit)
	if err != nil {
		t.Fatalf("resume WalkExport: %v", err)
	}
	if resumedRes.MessagesEmitted != 0 {
		t.Fatalf("resume emitted %d messages with mark==LatestTs; want 0 (strictly-greater bound: ts EQUAL to mark is excluded)",
			resumedRes.MessagesEmitted)
	}
	if resumed.len() != 0 {
		t.Fatalf("fake sink received %d events on resume, want 0", resumed.len())
	}
}
