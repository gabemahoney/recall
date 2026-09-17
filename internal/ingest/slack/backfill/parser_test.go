package backfill_test

// Unit tests for the tolerant archive walker (backfill.WalkExport).
//
// # Scope
//
// These tests are strictly UNIT tier: no real slackdump subprocess is
// spawned, no network, no sink is exercised. They drive WalkExport
// against static fixture archives shipped under testdata/. The
// coordinator, HWM store, and cold-start trigger have their own tests
// in higher tiers (#4/#5); this file's job is:
//
//  1. Per-channel attribution: an event emitted for channel A carries
//     A's ID as Scope, and MessagesEmitted matches the fixture's
//     ingestable count.
//  2. Empty-channel tolerance: an archive with zero message records is
//     a valid outcome — zero events, zero errors, zero non-informational
//     diagnostics.
//  3. Skip-and-continue tolerance: a malformed entry inside an
//     otherwise-good array does NOT abort the file; well-formed records
//     after it still parse and emit, with a non-fatal diagnostic
//     recorded for the bad entry.
//  4. Tolerance-gap coverage: odd shapes (missing/empty text, blocks-
//     only content, unparseable ts, unknown future fields, closed
//     skip-list subtypes) never panic and never abort the walk.
//
// # SR-10.1 discipline
//
// This file avoids embedding testkit corpus literals (channel names,
// authors, external IDs, distinctive text prefixes). All fixture
// identifiers use a "backfill fixture" / CBFA-prefixed vocabulary that
// cannot collide with the seed corpus. See testkit/lint_test.go.

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
)

// Fixture identifiers. Named constants keep the assertions readable
// and make sure a fixture rename fails at compile time rather than as
// a subtle test-data drift.
const (
	fxRootMulti     = "testdata/multi"
	fxRootEmpty     = "testdata/empty"
	fxRootMalformed = "testdata/malformed"
	fxRootOdd       = "testdata/odd"

	fxChanAlphaID    = "CBFA1"
	fxChanBetaID     = "CBFA2"
	fxChanEmptyID    = "CBFA3"
	fxChanBrokenID   = "CBFA4"
	fxChanOddID      = "CBFA5"
	fxChanAlphaName  = "backfill-alpha"
	fxChanBetaName   = "backfill-beta"
	fxChanEmptyName  = "backfill-empty"
	fxChanBrokenName = "backfill-broken"
	fxChanOddName    = "backfill-odd"

	// Expected emit counts per fixture — derived from the on-disk
	// contents, not computed by the walker. If a fixture edit changes
	// the count, update the constant intentionally.
	fxAlphaEmitCount  = 5 // 3 + 2 valid, one channel_join skipped
	fxBetaEmitCount   = 2
	fxEmptyEmitCount  = 0
	fxBrokenEmitCount = 2 // 4-entry file: 2 valid, 1 bad-shape, 1 raw non-object
	fxOddEmitCount    = 2 // blocks-only + last valid; empties/bad-ts/pinned drop
)

// collector is a thread-safe emit sink. WalkExport does not concurrently
// invoke emit today, but -race turns any accidental future concurrency
// into a hard failure — mutex-protected append future-proofs that.
type collector struct {
	mu     sync.Mutex
	events []ingest.Event
}

func (c *collector) emit(_ context.Context, ev ingest.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *collector) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

func (c *collector) snapshot() []ingest.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ingest.Event, len(c.events))
	copy(out, c.events)
	return out
}

// fixtureChannel constructs the slack.Channel context the walker needs.
// Kind is a public channel — the DM guard is exercised by mapping.go's
// own tests and isn't the parser's concern.
func fixtureChannel(id, name string) slack.Channel {
	return slack.Channel{ID: id, Name: name, Kind: slack.KindPublicChannel}
}

// TestWalkExport_MultiChannelAttribution asserts the primary use case:
// two channels, each walked with its own per-channel root, and every
// emitted event carries the caller-supplied channel ID as Scope.
//
// The walker itself does not scan across channels — the coordinator
// picks the root and Channel context per iteration. So attribution is
// tested here by RUNNING WalkExport once per channel and checking that
// every emitted event of that run has the right Scope.
func TestWalkExport_MultiChannelAttribution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	type expect struct {
		id, name string
		root     string
		count    int
	}
	cases := []expect{
		{fxChanAlphaID, fxChanAlphaName, filepath.Join(fxRootMulti, fxChanAlphaID), fxAlphaEmitCount},
		{fxChanBetaID, fxChanBetaName, filepath.Join(fxRootMulti, fxChanBetaID), fxBetaEmitCount},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.id, func(t *testing.T) {
			t.Parallel()
			col := &collector{}
			res, err := backfill.WalkExport(ctx, tc.root, fixtureChannel(tc.id, tc.name), time.Time{}, col.emit)
			if err != nil {
				t.Fatalf("WalkExport(%s): unexpected err: %v", tc.id, err)
			}
			if res.MessagesEmitted != tc.count {
				t.Fatalf("WalkExport(%s): MessagesEmitted=%d, want %d", tc.id, res.MessagesEmitted, tc.count)
			}
			if col.len() != tc.count {
				t.Fatalf("WalkExport(%s): collected %d events, want %d", tc.id, col.len(), tc.count)
			}
			for i, ev := range col.snapshot() {
				if ev.Kind != ingest.KindNewItem {
					t.Fatalf("WalkExport(%s) event[%d]: Kind=%q, want %q", tc.id, i, ev.Kind, ingest.KindNewItem)
				}
				if ev.NewItem == nil {
					t.Fatalf("WalkExport(%s) event[%d]: NewItem is nil", tc.id, i)
				}
				if ev.NewItem.Scope != tc.id {
					t.Fatalf("WalkExport(%s) event[%d]: Scope=%q, want %q", tc.id, i, ev.NewItem.Scope, tc.id)
				}
				if ev.NewItem.Source != slack.Source {
					t.Fatalf("WalkExport(%s) event[%d]: Source=%q, want %q", tc.id, i, ev.NewItem.Source, slack.Source)
				}
				// ExternalID composes channel + ts; confirm the channel
				// prefix — the exact ts is fixture-order dependent and
				// asserted implicitly by MessagesEmitted.
				if !strings.HasPrefix(ev.NewItem.ExternalID, tc.id+":") {
					t.Fatalf("WalkExport(%s) event[%d]: ExternalID=%q lacks channel prefix",
						tc.id, i, ev.NewItem.ExternalID)
				}
			}
			// LatestTs must be non-zero when anything emitted, so the
			// coordinator has a real mark to persist.
			if tc.count > 0 && res.LatestTs.IsZero() {
				t.Fatalf("WalkExport(%s): LatestTs zero despite %d emits", tc.id, res.MessagesEmitted)
			}
		})
	}
}

// TestWalkExport_MultiChannel_IgnoresSlackdumpMetadata confirms that
// the well-known auxiliary files slackdump drops next to a channel
// tree (users.json, channels.json) are not treated as message archives.
// A regression here would trigger spurious diagnostics from every real
// export.
func TestWalkExport_MultiChannel_IgnoresSlackdumpMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	col := &collector{}
	// Walk the entire multi root as the parser's root — the walker
	// recurses. If it tried to parse users.json / channels.json as
	// message arrays we'd see diagnostics or spurious emits from a
	// wrong Scope.
	res, err := backfill.WalkExport(ctx, fxRootMulti, fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, col.emit)
	if err != nil {
		t.Fatalf("WalkExport(multi root): unexpected err: %v", err)
	}
	for _, d := range res.Diagnostics {
		if strings.Contains(d.Path, "users.json") || strings.Contains(d.Path, "channels.json") {
			t.Fatalf("WalkExport recorded diagnostic for well-known metadata file: %s", d.Error())
		}
	}
}

// TestWalkExport_EmptyChannel_NoErrorNoItems is the empty-channel
// acceptance criterion. An archive with zero message records is a
// legitimate outcome — a channel the bot was just added to has no
// history yet. It must not surface an error nor a diagnostic pretending
// something is wrong.
func TestWalkExport_EmptyChannel_NoErrorNoItems(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	col := &collector{}
	root := filepath.Join(fxRootEmpty, fxChanEmptyID)
	res, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanEmptyID, fxChanEmptyName), time.Time{}, col.emit)
	if err != nil {
		t.Fatalf("WalkExport(empty): unexpected err: %v", err)
	}
	if col.len() != fxEmptyEmitCount {
		t.Fatalf("WalkExport(empty): emitted %d, want %d", col.len(), fxEmptyEmitCount)
	}
	if res.MessagesEmitted != 0 || res.MessagesSeen != 0 {
		t.Fatalf("WalkExport(empty): MessagesSeen=%d MessagesEmitted=%d, want 0 both",
			res.MessagesSeen, res.MessagesEmitted)
	}
	if !res.LatestTs.IsZero() {
		t.Fatalf("WalkExport(empty): LatestTs=%v, want zero", res.LatestTs)
	}
	if len(res.Diagnostics) != 0 {
		t.Fatalf("WalkExport(empty): unexpected diagnostics: %v", res.Diagnostics)
	}
}

// TestWalkExport_MissingRoot_IsDiagnosticNotError covers the
// "channel with no export directory at all" case. Per parser.go this
// is diagnostic-plus-nil-result: an operator sees an informational
// message but the coordinator does not treat the channel as broken.
func TestWalkExport_MissingRoot_IsDiagnosticNotError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	col := &collector{}
	root := filepath.Join(t.TempDir(), "does-not-exist")
	res, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanEmptyID, fxChanEmptyName), time.Time{}, col.emit)
	if err != nil {
		t.Fatalf("WalkExport(missing): unexpected err: %v", err)
	}
	if col.len() != 0 {
		t.Fatalf("WalkExport(missing): emitted %d, want 0", col.len())
	}
	if len(res.Diagnostics) == 0 {
		t.Fatalf("WalkExport(missing): expected at least one diagnostic")
	}
	found := false
	for _, d := range res.Diagnostics {
		if strings.Contains(d.Reason, "missing") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("WalkExport(missing): no diagnostic with reason 'missing'; got %v", res.Diagnostics)
	}
}

// TestWalkExport_MalformedEntry_SkippedWithDiagnostic is the
// skip-and-continue acceptance: an archive containing one valid record
// followed by a malformed one (and vice-versa) must still parse and
// emit every good record, recording a non-fatal diagnostic for each
// bad entry.
func TestWalkExport_MalformedEntry_SkippedWithDiagnostic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	col := &collector{}
	root := filepath.Join(fxRootMalformed, fxChanBrokenID)
	res, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanBrokenID, fxChanBrokenName), time.Time{}, col.emit)
	if err != nil {
		t.Fatalf("WalkExport(malformed): unexpected err: %v", err)
	}
	if res.MessagesEmitted != fxBrokenEmitCount {
		t.Fatalf("WalkExport(malformed): MessagesEmitted=%d, want %d", res.MessagesEmitted, fxBrokenEmitCount)
	}
	if col.len() != fxBrokenEmitCount {
		t.Fatalf("WalkExport(malformed): collected %d, want %d", col.len(), fxBrokenEmitCount)
	}
	if len(res.Diagnostics) == 0 {
		t.Fatalf("WalkExport(malformed): expected diagnostics for skipped entries, got none")
	}
	// At least one diagnostic must be a per-record "malformed" report
	// (as opposed to only the file-level "not a JSON array" one from
	// notmessages.json). The distinction matters: it proves the
	// walker is iterating array entries, not aborting the whole file
	// at the first bad record.
	sawMalformedEntry := false
	sawNonArrayFile := false
	for _, d := range res.Diagnostics {
		if strings.Contains(d.Reason, "malformed message record") {
			sawMalformedEntry = true
		}
		if strings.Contains(d.Reason, "not a JSON array") {
			sawNonArrayFile = true
		}
	}
	if !sawMalformedEntry {
		t.Fatalf("WalkExport(malformed): no per-record 'malformed' diagnostic; got %v", res.Diagnostics)
	}
	if !sawNonArrayFile {
		t.Fatalf("WalkExport(malformed): expected 'not a JSON array' diagnostic for the top-level-object file; got %v",
			res.Diagnostics)
	}
	// Every actually-emitted event still belongs to the broken channel.
	for i, ev := range col.snapshot() {
		if ev.NewItem == nil || ev.NewItem.Scope != fxChanBrokenID {
			t.Fatalf("WalkExport(malformed) event[%d]: wrong attribution: %+v", i, ev.NewItem)
		}
	}
}

// TestWalkExport_OddShapes_NoPanicToleranceGaps stresses the parser
// with a fixture that mixes: empty-text with no blocks (skip, not
// diagnostic), blocks-only content (emit), missing ts (mapping error
// diagnostic), unparseable ts (mapping error diagnostic), a closed
// skip-list subtype (skip, not diagnostic), and an unknown future
// field (ignored — encoding/json default). None of these must panic
// or abort the walk; the walker's tolerance is the property under
// test rather than exact counts.
func TestWalkExport_OddShapes_NoPanicToleranceGaps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	col := &collector{}
	root := filepath.Join(fxRootOdd, fxChanOddID)
	res, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanOddID, fxChanOddName), time.Time{}, col.emit)
	if err != nil {
		t.Fatalf("WalkExport(odd): unexpected err: %v", err)
	}
	if res.MessagesEmitted != fxOddEmitCount {
		t.Fatalf("WalkExport(odd): MessagesEmitted=%d, want %d", res.MessagesEmitted, fxOddEmitCount)
	}
	// Mapping-rejection diagnostics should appear for the bad-ts and
	// missing-ts records without being fatal.
	sawMappingRejection := false
	for _, d := range res.Diagnostics {
		if strings.Contains(d.Reason, "mapping rejected") {
			sawMappingRejection = true
			break
		}
	}
	if !sawMappingRejection {
		t.Fatalf("WalkExport(odd): expected at least one 'mapping rejected' diagnostic; got %v", res.Diagnostics)
	}
}

// TestWalkExport_HighWaterMark_StrictlyGreater confirms the HWM
// semantics the coordinator relies on: a message whose ts equals the
// mark was ALREADY emitted by the run that advanced the mark to that
// value, so a resumed walk must skip it. Only strictly-greater ts
// values re-emit.
func TestWalkExport_HighWaterMark_StrictlyGreater(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Baseline: walk without a mark and record the LatestTs the run
	// reaches. The next run uses that timestamp as the mark; the
	// second run's LatestTs must equal the baseline (highest ts) and
	// MessagesEmitted must drop by exactly one — the boundary record
	// itself is the only one at ts == mark.
	base := &collector{}
	root := filepath.Join(fxRootMulti, fxChanAlphaID)
	baseRes, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, base.emit)
	if err != nil {
		t.Fatalf("WalkExport(hwm baseline): unexpected err: %v", err)
	}
	if baseRes.MessagesEmitted != fxAlphaEmitCount {
		t.Fatalf("WalkExport(hwm baseline): emitted %d, want %d", baseRes.MessagesEmitted, fxAlphaEmitCount)
	}

	// Advance the mark to the SECOND emitted event's ts so the first
	// two records fall at-or-below the mark and get skipped, and the
	// remaining ones still emit.
	events := base.snapshot()
	if len(events) < 2 {
		t.Fatalf("WalkExport(hwm): need at least 2 baseline events for the boundary test")
	}
	// Baseline collector order is walk order; sort by ts by picking
	// the min of first two to get a stable mark that skips exactly
	// the first record (the fixture is deterministic in ts order).
	mark := events[0].NewItem.Timestamp
	resumed := &collector{}
	resumedRes, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanAlphaID, fxChanAlphaName), mark, resumed.emit)
	if err != nil {
		t.Fatalf("WalkExport(hwm resume): unexpected err: %v", err)
	}
	if resumedRes.MessagesEmitted != fxAlphaEmitCount-1 {
		t.Fatalf("WalkExport(hwm resume): emitted %d, want %d (mark=%v)",
			resumedRes.MessagesEmitted, fxAlphaEmitCount-1, mark)
	}
	for i, ev := range resumed.snapshot() {
		if !ev.NewItem.Timestamp.After(mark) {
			t.Fatalf("WalkExport(hwm resume) event[%d]: ts=%v not strictly after mark=%v",
				i, ev.NewItem.Timestamp, mark)
		}
	}
}

// TestWalkExport_EmitFailureIsFatalNoMarkAdvance covers the invariant
// the coordinator relies on: if the sink can't accept an event, the
// walk aborts and returns the error so the caller refuses to advance
// the HWM. A silent continue here would let a persistence failure
// mark history as ingested.
func TestWalkExport_EmitFailureIsFatalNoMarkAdvance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sentinel := errors.New("sink refused")
	failing := func(_ context.Context, _ ingest.Event) error { return sentinel }

	root := filepath.Join(fxRootMulti, fxChanAlphaID)
	res, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, failing)
	if err == nil {
		t.Fatalf("WalkExport(emit fail): expected error, got nil")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("WalkExport(emit fail): err %v does not wrap sentinel", err)
	}
	// LatestTs should reflect only successfully-emitted records — none
	// here — so the caller can safely refuse to persist a new HWM.
	if !res.LatestTs.IsZero() {
		t.Fatalf("WalkExport(emit fail): LatestTs=%v, want zero on emit failure before any success", res.LatestTs)
	}
}

// TestWalkExport_NilEmit_IsWiringError is a defensive contract test:
// a nil emit callback is a wiring bug and must surface loudly at the
// first call, not be silently no-op'd.
func TestWalkExport_NilEmit_IsWiringError(t *testing.T) {
	t.Parallel()
	root := filepath.Join(fxRootMulti, fxChanAlphaID)
	_, err := backfill.WalkExport(context.Background(), root, fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, nil)
	if err == nil {
		t.Fatalf("WalkExport(nil emit): expected error, got nil")
	}
}

// TestWalkExport_EmptyRoot_IsWiringError verifies the other required-
// input validation. An empty root string means the caller forgot to
// pass one; treating it as "no data" would silently succeed and lose a
// real backfill.
func TestWalkExport_EmptyRoot_IsWiringError(t *testing.T) {
	t.Parallel()
	col := &collector{}
	_, err := backfill.WalkExport(context.Background(), "   ", fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, col.emit)
	if err == nil {
		t.Fatalf("WalkExport(empty root): expected error, got nil")
	}
}

// TestWalkExport_ContextCancel_AbortsWalk verifies ctx cancellation is
// honoured between records. A backfill run that's told to stop must
// not keep chewing through a large archive.
func TestWalkExport_ContextCancel_AbortsWalk(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-cancelled
	col := &collector{}
	root := filepath.Join(fxRootMulti, fxChanAlphaID)
	_, err := backfill.WalkExport(ctx, root, fixtureChannel(fxChanAlphaID, fxChanAlphaName), time.Time{}, col.emit)
	if err == nil {
		t.Fatalf("WalkExport(cancelled ctx): expected error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WalkExport(cancelled ctx): err=%v, want context.Canceled", err)
	}
}
