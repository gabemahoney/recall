package backfill_test

// Unit tests for backfill.Coordinator.Run.
//
// # Scope
//
// These tests exercise the coordinator against fake-able seams: a
// fakeRunner replaces the slackdump subprocess (returning canned
// ChannelExport roots that point at parser_test.go's on-disk fixture
// archives), a failingSink stands in for the core Sink, and
// StubChannelLister lets each case pick its own channel set. The real
// slack.DisallowSource is used unchanged — it reads a temp file.
//
// The properties under test come directly from the ticket:
//
//  1. Fresh channel (no mark) enqueues everything.
//  2. Re-run with a mark enqueues only strictly newer messages with
//     ZERO duplicates observed at the fake sink.
//  3. Interrupted run (mid-channel emit failure) leaves the prior mark
//     intact; the next run resumes covering the remaining messages
//     exactly.
//  4. Mark advances ONLY after a successful full-channel handoff.
//  5. Disallow-listed channels never reach the fake runner.
//
// # SR-10.1 discipline
//
// The fixture identifiers are the backfill-package CBFA*-prefixed
// constants introduced in parser_test.go; they do not collide with the
// testkit corpus and are outside the SR-10.1 deny set.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
)

// fakeRunner is the coordinator's Runner seam. It returns canned
// ChannelExport roots for known channel IDs and records every Export
// invocation so tests can assert that disallow/DM guards prevent the
// runner from ever being asked to touch a forbidden channel.
type fakeRunner struct {
	mu     sync.Mutex
	roots  map[string]string // channelID → export root passed to WalkExport
	failOn map[string]error  // channelID → error returned before touching roots
	calls  []string
}

// Export mirrors the production ExecRunner's signature. Concurrent
// safety matters even though today's coordinator loop is sequential:
// -race turns any accidental future concurrency into a hard failure.
func (r *fakeRunner) Export(_ context.Context, channelID string) (backfill.ChannelExport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, channelID)
	if r.failOn != nil {
		if err, ok := r.failOn[channelID]; ok {
			return backfill.ChannelExport{}, err
		}
	}
	root, ok := r.roots[channelID]
	if !ok {
		return backfill.ChannelExport{}, errors.New("fakeRunner: no configured root for " + channelID)
	}
	return backfill.ChannelExport{ChannelID: channelID, Root: root}, nil
}

func (r *fakeRunner) called() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.calls))
	copy(out, r.calls)
	return out
}

// failingSink is a fake ingest.Sink that collects every event and
// optionally injects a failure on the Nth event of a target scope. The
// (scope, N) shape lets a test say "fail mid-channel B on emit #2"
// without introducing time-based flakiness.
type failingSink struct {
	mu         sync.Mutex
	events     []ingest.Event
	counts     map[string]int
	failScope  string
	failAfterN int   // fail once counts[failScope] >= failAfterN
	err        error // the injected error
}

// Emit records the event unless the injection matches, in which case
// it returns the sentinel WITHOUT recording (mirroring a real sink
// that rejects a write it could not persist).
func (s *failingSink) Emit(_ context.Context, ev ingest.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts = map[string]int{}
	}
	scope := ""
	if ev.NewItem != nil {
		scope = ev.NewItem.Scope
	}
	if s.err != nil && scope == s.failScope && s.counts[scope] >= s.failAfterN {
		return s.err
	}
	s.counts[scope]++
	s.events = append(s.events, ev)
	return nil
}

// countFor returns how many events for scope the sink actually
// persisted. Used to assert "zero duplicates" on re-run.
func (s *failingSink) countFor(scope string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, ev := range s.events {
		if ev.NewItem != nil && ev.NewItem.Scope == scope {
			n++
		}
	}
	return n
}

// externalIDs returns every ExternalID the sink accepted, in emit
// order. Used by the re-run test to prove uniqueness across two passes.
func (s *failingSink) externalIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.events))
	for _, ev := range s.events {
		if ev.NewItem != nil {
			out = append(out, ev.NewItem.ExternalID)
		}
	}
	return out
}

// slackPublicChannels wraps a set of channel IDs as public-channel
// slack.Channel values in the ID order provided. The Name is left
// empty — coordinator does not care about it, and MapNewMessage's
// metadata channel field is not what these tests assert on.
func slackPublicChannels(ids ...string) []slack.Channel {
	out := make([]slack.Channel, 0, len(ids))
	for _, id := range ids {
		out = append(out, slack.Channel{ID: id, Kind: slack.KindPublicChannel})
	}
	return out
}

// TestCoordinator_FreshRun_EnqueuesEverything covers property (1). No
// prior marks: every listed channel should walk to completion, all
// fixture messages should reach the fake sink, and each channel's
// mark should advance exactly once.
func TestCoordinator_FreshRun_EnqueuesEverything(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
		fxChanBetaID:  filepath.Join(fxRootMulti, fxChanBetaID),
	}}
	sink := &failingSink{}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID, fxChanBetaID)}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res, err := co.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if got := sink.countFor(fxChanAlphaID); got != fxAlphaEmitCount {
		t.Fatalf("alpha emitted %d, want %d", got, fxAlphaEmitCount)
	}
	if got := sink.countFor(fxChanBetaID); got != fxBetaEmitCount {
		t.Fatalf("beta emitted %d, want %d", got, fxBetaEmitCount)
	}
	if res.ChannelsWalked != 2 {
		t.Fatalf("ChannelsWalked=%d, want 2", res.ChannelsWalked)
	}
	if res.ChannelsSkipped != 0 {
		t.Fatalf("ChannelsSkipped=%d, want 0", res.ChannelsSkipped)
	}
	if marks.Get(fxChanAlphaID).IsZero() {
		t.Fatalf("alpha mark did not advance")
	}
	if marks.Get(fxChanBetaID).IsZero() {
		t.Fatalf("beta mark did not advance")
	}
	for _, o := range res.Outcomes {
		if o.Skipped {
			t.Fatalf("outcome for %s: unexpected Skipped=true", o.ChannelID)
		}
		if !o.Advanced {
			t.Fatalf("outcome for %s: Advanced=false on fresh run", o.ChannelID)
		}
		if o.Err != nil {
			t.Fatalf("outcome for %s: unexpected err: %v", o.ChannelID, o.Err)
		}
	}
}

// TestCoordinator_ReRunWithMarks_ZeroDuplicates covers property (2).
// Run the coordinator once (marks advance), then run it again against
// a FRESH sink. The second sink must receive nothing — every fixture
// message satisfies ts <= mark and is dropped by the strictly-greater
// bound. Marks must be unchanged after the second pass (no messages
// emitted → LatestTs zero → Set no-op).
func TestCoordinator_ReRunWithMarks_ZeroDuplicates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
		fxChanBetaID:  filepath.Join(fxRootMulti, fxChanBetaID),
	}}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID, fxChanBetaID)}

	sink1 := &failingSink{}
	co1, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink1,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if _, err := co1.Run(ctx); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	priorAlpha := marks.Get(fxChanAlphaID)
	priorBeta := marks.Get(fxChanBetaID)
	if priorAlpha.IsZero() || priorBeta.IsZero() {
		t.Fatalf("marks not set after first run: alpha=%v beta=%v", priorAlpha, priorBeta)
	}
	// The union of all external IDs the sink accepted in run 1 forms
	// the baseline. Any external ID reappearing on the second sink
	// would be a duplicate — the property we forbid.
	firstIDs := map[string]struct{}{}
	for _, id := range sink1.externalIDs() {
		firstIDs[id] = struct{}{}
	}
	if len(firstIDs) == 0 {
		t.Fatalf("first run produced no events — fixture problem")
	}

	sink2 := &failingSink{}
	co2, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink2,
	})
	if err != nil {
		t.Fatalf("NewCoordinator (2): %v", err)
	}
	if _, err := co2.Run(ctx); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if got := sink2.countFor(fxChanAlphaID) + sink2.countFor(fxChanBetaID); got != 0 {
		t.Fatalf("second run enqueued %d events (duplicates); want 0", got)
	}
	for _, id := range sink2.externalIDs() {
		if _, dup := firstIDs[id]; dup {
			t.Fatalf("second run duplicated external ID %q", id)
		}
	}
	if !marks.Get(fxChanAlphaID).Equal(priorAlpha) {
		t.Fatalf("alpha mark drifted on no-op re-run: %v → %v", priorAlpha, marks.Get(fxChanAlphaID))
	}
	if !marks.Get(fxChanBetaID).Equal(priorBeta) {
		t.Fatalf("beta mark drifted on no-op re-run: %v → %v", priorBeta, marks.Get(fxChanBetaID))
	}
}

// TestCoordinator_InterruptedMidChannel_PriorMarkIntactResumeCoversRemaining
// covers property (3) with a two-phase scenario:
//
//  1. First run: alpha walks cleanly (mark advances). Beta walks
//     partially — the sink rejects beta's second emit — so beta's
//     WalkExport returns an error and beta's mark does NOT advance.
//  2. Second run: sink no longer fails. Alpha should emit nothing
//     (mark holds); beta should emit its full fixture count (mark was
//     zero, so the whole channel re-enters).
//
// This is the "at-least-once for a crash-interrupted channel, zero
// duplicates for a cleanly-completed channel" trade-off the ticket
// documents.
func TestCoordinator_InterruptedMidChannel_PriorMarkIntactResumeCoversRemaining(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
		fxChanBetaID:  filepath.Join(fxRootMulti, fxChanBetaID),
	}}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID, fxChanBetaID)}

	// First run: fail on beta's second emit (mid-channel).
	sentinel := errors.New("sink refused mid-channel")
	sink1 := &failingSink{failScope: fxChanBetaID, failAfterN: 1, err: sentinel}
	co1, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink1,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res1, err := co1.Run(ctx)
	if err != nil {
		// Run itself returns nil on per-channel failure; a non-nil
		// here would signal the coordinator escalated a per-channel
		// error into a pass-level abort, which is the wrong policy.
		t.Fatalf("first Run: unexpected top-level err: %v", err)
	}
	alphaMark := marks.Get(fxChanAlphaID)
	if alphaMark.IsZero() {
		t.Fatalf("alpha mark did not advance despite clean full-channel handoff")
	}
	if !marks.Get(fxChanBetaID).IsZero() {
		t.Fatalf("beta mark advanced despite mid-channel failure: %v", marks.Get(fxChanBetaID))
	}

	var alphaOK, betaFailed bool
	for _, o := range res1.Outcomes {
		switch o.ChannelID {
		case fxChanAlphaID:
			alphaOK = o.Walked && o.Advanced && o.Err == nil
		case fxChanBetaID:
			betaFailed = o.Err != nil && !o.Advanced && !o.Walked
		}
	}
	if !alphaOK {
		t.Fatalf("first-run alpha outcome not clean: %+v", res1.Outcomes)
	}
	if !betaFailed {
		t.Fatalf("first-run beta outcome does not report failure: %+v", res1.Outcomes)
	}

	// Second run: sink no longer fails. Alpha is at the mark and must
	// emit nothing; beta re-enters and emits everything (mark zero).
	sink2 := &failingSink{}
	co2, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink2,
	})
	if err != nil {
		t.Fatalf("NewCoordinator (2): %v", err)
	}
	if _, err := co2.Run(ctx); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if got := sink2.countFor(fxChanAlphaID); got != 0 {
		t.Fatalf("resume re-emitted %d events for alpha (mark should hold at %v)", got, alphaMark)
	}
	if got := sink2.countFor(fxChanBetaID); got != fxBetaEmitCount {
		t.Fatalf("resume emitted %d events for beta, want %d (mark was zero → full re-walk)",
			got, fxBetaEmitCount)
	}
	if !marks.Get(fxChanAlphaID).Equal(alphaMark) {
		t.Fatalf("alpha mark moved on resume: %v → %v", alphaMark, marks.Get(fxChanAlphaID))
	}
	if marks.Get(fxChanBetaID).IsZero() {
		t.Fatalf("beta mark did not advance after clean resume walk")
	}
}

// TestCoordinator_MarkAdvancesOnlyOnCleanHandoff covers property (4)
// in the simplest form: a sink that rejects the FIRST emit for a
// channel causes WalkExport to return an error immediately. The mark
// must remain untouched and the outcome must carry the error.
func TestCoordinator_MarkAdvancesOnlyOnCleanHandoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
	}}
	sentinel := errors.New("sink refused")
	sink := &failingSink{failScope: fxChanAlphaID, failAfterN: 0, err: sentinel}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID)}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res, err := co.Run(ctx)
	if err != nil {
		t.Fatalf("Run: unexpected top-level err: %v", err)
	}
	if !marks.Get(fxChanAlphaID).IsZero() {
		t.Fatalf("mark advanced despite emit failure: %v", marks.Get(fxChanAlphaID))
	}
	if len(res.Outcomes) != 1 {
		t.Fatalf("Outcomes len=%d, want 1", len(res.Outcomes))
	}
	o := res.Outcomes[0]
	if o.Advanced {
		t.Fatalf("outcome shows Advanced=true after failure: %+v", o)
	}
	if o.Err == nil {
		t.Fatalf("outcome missing error after emit failure: %+v", o)
	}
	if !errors.Is(o.Err, sentinel) {
		t.Fatalf("outcome err %v does not wrap sentinel", o.Err)
	}
	// The sink recorded no successful events for the channel — a mark
	// advance without any accepted emit would be the worst-case bug.
	if got := sink.countFor(fxChanAlphaID); got != 0 {
		t.Fatalf("sink accepted %d events for a channel that failed on emit 0", got)
	}
}

// TestCoordinator_DisallowedChannel_NeverReachesRunner covers property
// (5). Beta is on the operator's disallow file; the coordinator must
// see it in Lister output but NEVER call Runner.Export for it. The
// outcome must show Skipped and no mark should ever be set.
func TestCoordinator_DisallowedChannel_NeverReachesRunner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	disallowPath := filepath.Join(t.TempDir(), "disallow.txt")
	if err := os.WriteFile(disallowPath, []byte(fxChanBetaID+"\n"), 0o644); err != nil {
		t.Fatalf("write disallow file: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
		// Beta's root is intentionally configured too — a bug that
		// let beta slip past the disallow gate would then EXPORT it,
		// making the leak observable via the sink.
		fxChanBetaID: filepath.Join(fxRootMulti, fxChanBetaID),
	}}
	sink := &failingSink{}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID, fxChanBetaID)}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
		Disallow: &slack.DisallowSource{Path: disallowPath},
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res, err := co.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, c := range runner.called() {
		if c == fxChanBetaID {
			t.Fatalf("disallowed channel %s reached Runner.Export", fxChanBetaID)
		}
	}
	if got := sink.countFor(fxChanBetaID); got != 0 {
		t.Fatalf("disallowed channel produced %d events at the sink", got)
	}
	if !marks.Get(fxChanBetaID).IsZero() {
		t.Fatalf("disallowed channel got a mark: %v", marks.Get(fxChanBetaID))
	}
	var betaSkipped bool
	for _, o := range res.Outcomes {
		if o.ChannelID == fxChanBetaID {
			betaSkipped = o.Skipped
			if o.Exported || o.Walked || o.Advanced {
				t.Fatalf("skipped outcome carries non-skip flags: %+v", o)
			}
		}
	}
	if !betaSkipped {
		t.Fatalf("beta outcome not marked skipped: %+v", res.Outcomes)
	}
	if res.ChannelsSkipped != 1 {
		t.Fatalf("ChannelsSkipped=%d, want 1", res.ChannelsSkipped)
	}
	// Alpha must still be walked as usual.
	if got := sink.countFor(fxChanAlphaID); got != fxAlphaEmitCount {
		t.Fatalf("allowed channel alpha emitted %d, want %d", got, fxAlphaEmitCount)
	}
}

// TestCoordinator_DMChannel_SkippedBeforeRunner is the belt-and-
// suspenders DM guard: a Lister that surfaces a DM (a mis-scoped
// token would) must not cause a slackdump export. The coordinator's
// Kind.IsDM check should catch it before Runner.Export.
func TestCoordinator_DMChannel_SkippedBeforeRunner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
	}}
	sink := &failingSink{}
	// DM channel ID uses a D-prefixed value; not a testkit corpus
	// literal.
	dm := slack.Channel{ID: "DBFA9", Kind: slack.KindDM}
	lister := backfill.StubChannelLister{Channels: []slack.Channel{
		dm,
		{ID: fxChanAlphaID, Kind: slack.KindPublicChannel},
	}}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res, err := co.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, c := range runner.called() {
		if c == dm.ID {
			t.Fatalf("DM channel reached Runner.Export")
		}
	}
	var dmSkipped bool
	for _, o := range res.Outcomes {
		if o.ChannelID == dm.ID {
			dmSkipped = o.Skipped
		}
	}
	if !dmSkipped {
		t.Fatalf("DM outcome not marked skipped: %+v", res.Outcomes)
	}
}

// TestCoordinator_RunnerExportError_IsolatedToChannel confirms that a
// slackdump-side failure on one channel does not stop the pass. The
// failed channel gets an outcome carrying the error and no mark; the
// healthy channel still walks and advances.
func TestCoordinator_RunnerExportError_IsolatedToChannel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	exportErr := errors.New("fakeRunner: slackdump broken")
	runner := &fakeRunner{
		roots: map[string]string{
			fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
		},
		failOn: map[string]error{fxChanBetaID: exportErr},
	}
	sink := &failingSink{}
	// Beta first so alpha proves the loop continues past a failure.
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanBetaID, fxChanAlphaID)}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	res, err := co.Run(ctx)
	if err != nil {
		t.Fatalf("Run: unexpected top-level err: %v", err)
	}
	if marks.Get(fxChanAlphaID).IsZero() {
		t.Fatalf("alpha mark not advanced after beta export failure")
	}
	if !marks.Get(fxChanBetaID).IsZero() {
		t.Fatalf("beta mark advanced despite export failure: %v", marks.Get(fxChanBetaID))
	}
	if got := sink.countFor(fxChanAlphaID); got != fxAlphaEmitCount {
		t.Fatalf("alpha emitted %d, want %d after neighbouring failure", got, fxAlphaEmitCount)
	}
	if got := sink.countFor(fxChanBetaID); got != 0 {
		t.Fatalf("beta produced %d events despite export failure", got)
	}
	if len(res.Outcomes) != 2 {
		t.Fatalf("Outcomes len=%d, want 2", len(res.Outcomes))
	}
}

// TestCoordinator_ContextCancel_AbortsPass verifies ctx cancellation
// is honoured between channels. A shutdown signal during a long
// backfill must not cause the coordinator to keep exporting.
func TestCoordinator_ContextCancel_AbortsPass(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := t.TempDir()
	marks, err := backfill.LoadMarks(dir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	runner := &fakeRunner{roots: map[string]string{
		fxChanAlphaID: filepath.Join(fxRootMulti, fxChanAlphaID),
	}}
	sink := &failingSink{}
	lister := backfill.StubChannelLister{Channels: slackPublicChannels(fxChanAlphaID)}
	co, err := backfill.NewCoordinator(backfill.Config{
		Runner: runner, Lister: lister, Marks: marks, Sink: sink,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	_, err = co.Run(ctx)
	if err == nil {
		t.Fatalf("Run(cancelled ctx): expected error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(cancelled ctx): err=%v, want context.Canceled", err)
	}
	if len(runner.called()) != 0 {
		t.Fatalf("runner invoked despite cancelled ctx: %v", runner.called())
	}
}
