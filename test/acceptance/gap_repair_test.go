package acceptance

// E13 Task 7 acceptance: induced-downtime recovery via the Slack tail's
// gap-repair machinery (ticket t3.o7w.jy.it.tw).
//
// # What this file proves
//
// The Epic-level "events during induced downtime are recovered on
// reconnect via the gap-repair pass" invariant. Concretely, exercised
// end-to-end against the real store, the real Dispatcher, the real
// Reconciler, the real GapFetcher, and the real GapRepairer — the same
// wiring cmd/recall's serve path uses — with only three things faked
// (per the ticket's "fake Socket Mode source, fake history client, and
// fake model backends" contract):
//
//   - the history client (slack-go's GetConversationHistoryContext),
//   - the embedder + LLM chunker/summariser (testkit's fakes),
//   - a fake TailConnectedSource so Health.IngestHealthy() can be
//     asserted without spinning up a WebSocket (which the ticket
//     explicitly says we do not need — GapRepairer is driven directly).
//
// # Scenario
//
//  1. Two channels are visible to the bot:
//       * HWM channel — has a stored high-water mark; live-ingested two
//         pre-existing items (edit target + delete target) before the
//         downtime starts.
//       * No-HWM channel — the bot joined AFTER cold backfill so the
//         Marks store has no entry for it (amended D3 initial-fetch
//         path).
//  2. Downtime accrual — represented in the fake history API:
//       * HWM channel: (a) EditTarget with NEW text (edit), (b) a
//         fresh Downtime NEW message (new), (c) DeleteTarget is
//         OMITTED from the fetched slice (delete).
//       * No-HWM channel: one fresh Downtime NEW message.
//  3. On (re)connect the GapRepairer's OnConnect hook fires; while the
//     repair pass is in flight (blocked on a test gate inside the fake
//     history API), the ingest-health composite must be false; once the
//     pass completes, the composite must be true.
//  4. After the repair drains, queries must:
//       * surface the downtime NEW message in the HWM channel;
//       * surface the downtime NEW message in the no-HWM channel
//         (proving the amended-D3 bounded initial fetch worked);
//       * surface the edit target with POST-edit content and NOT the
//         pre-edit content;
//       * NOT surface the delete target through any mode/filter combo.
//
// # SR-10.1 posture
//
// Every distinctive string (channel ID/name, user ID, workspace URL,
// lexical sentinels, message bodies, ts values, HWM ts value) is a
// SlackGapRepair* constant in testkit/slack_ingest_fixtures.go — this
// file has zero corpus-family literals.
//
// # Synchronization
//
// The fake history API's `gate` channel is the deterministic sync point
// that keeps the repair goroutine blocked while we assert the
// "unhealthy during repair" transition. After the gate opens, the test
// polls GapRepairComplete (the repairer exposes no completion channel)
// with a short sleep between checks, bounded by a real wall-clock
// deadline (gapRepairWait); no assertion depends on how long the repair
// takes. Both fetcher and repairer use a pinned clock so the amended-D3
// lower-bound math is exact and repeatable; the wait's deadline never
// reads that clock.

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	slackingest "github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------
// Test doubles
// -----------------------------------------------------------------------

// gapAcceptResolver is a table-backed ChannelResolver satisfying the
// slackingest.ChannelResolver interface for the two acceptance channels.
// Any unknown channel ID surfaces as an error rather than a zero-value
// Channel so a wire-crossing in the reconciler's ch.ID → Channel path
// fails loudly.
type gapAcceptResolver struct {
	entries map[string]slackingest.Channel
}

// Resolve satisfies slackingest.ChannelResolver.
func (r *gapAcceptResolver) Resolve(_ context.Context, channelID string) (slackingest.Channel, error) {
	if ch, ok := r.entries[channelID]; ok {
		return ch, nil
	}
	return slackingest.Channel{}, errors.New("gap-repair acceptance: unknown channel ID")
}

// gapAcceptHistoryAPI implements the narrow historyAPI interface the
// GapFetcher depends on (structural typing — the type itself is
// unexported inside internal/ingest/slack, but a caller in another
// package can still satisfy it by supplying the exported method).
//
// The gate channel is the deterministic sync point: the first call
// blocks until close(gate) so the test can observe the "repair in
// flight" health-signal state without any wall-clock timing dependency.
type gapAcceptHistoryAPI struct {
	mu        sync.Mutex
	gate      chan struct{}
	byChannel map[string][]slack.Message
	calls     int
}

// GetConversationHistoryContext returns the scripted per-channel newest-
// first message slice for the requested channel. The first call blocks
// on the gate (subsequent calls do not — the gate serves only the
// "unhealthy during repair" assertion window).
func (g *gapAcceptHistoryAPI) GetConversationHistoryContext(ctx context.Context, params *slack.GetConversationHistoryParameters) (*slack.GetConversationHistoryResponse, error) {
	g.mu.Lock()
	first := g.calls == 0
	g.calls++
	g.mu.Unlock()
	if first && g.gate != nil {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	msgs := g.byChannel[params.ChannelID]
	// GapFetcher expects Slack's newest-first shape and reverses to
	// oldest-first internally. Reverse our oldest-first fixture slice
	// here so the reconciler sees the same order live tail would.
	reversed := make([]slack.Message, len(msgs))
	for i, m := range msgs {
		reversed[len(msgs)-1-i] = m
	}
	resp := &slack.GetConversationHistoryResponse{}
	resp.Ok = true
	resp.Messages = reversed
	resp.HasMore = false
	return resp, nil
}

// gapAcceptTail is a trivial TailConnected source. Set connected=true at
// the start so IngestHealthy() is gated only by the GapRepairComplete
// signal — precisely what the ticket AC asks us to prove.
type gapAcceptTail struct{ connected atomic.Bool }

func (t *gapAcceptTail) TailConnected() bool { return t.connected.Load() }

// -----------------------------------------------------------------------
// TestAcceptance_SlackGapRepair drives the end-to-end recovery scenario.
// Layered as one top-level test with a shared setup and sequential
// assertion phases so a failure in any phase names its own subject
// directly in the -run selector.
// -----------------------------------------------------------------------

// TestAcceptance_SlackGapRepair runs in parallel: its one wait on the
// repair goroutine (waitForGapRepairComplete) is bounded by wall-clock
// time, not by a count of scheduler yields, so parallel load can slow
// the repair but cannot use up the wait.
func TestAcceptance_SlackGapRepair(t *testing.T) {
	t.Parallel()
	// -----------------------------------------------------------------
	// Harness — real Store / Sink / Embedder / worker fleet.
	// -----------------------------------------------------------------
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker: &testkit.ChunkerOptions{
			Kind:        testkit.LLMFake,
			FakeOptions: testkit.StandupSummaryFakeOptions(),
		},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	ctx := context.Background()

	// -----------------------------------------------------------------
	// Store-touching StoredItemsLister — the real one, obtained through
	// the same Runtime.NewSlackStoredItemsLister() adapter the serve
	// wiring uses in cmd/recall. Runtime's only observable field for the
	// adapter is Store; the other Runtime fields (workers, embedder) are
	// irrelevant here so a bare struct is legal and matches the "reuse
	// serve.slackStoredItemsLister" instruction on the ticket.
	// -----------------------------------------------------------------
	rt := &serve.Runtime{Store: h.Store}
	lister := rt.NewSlackStoredItemsLister()
	if lister == nil {
		t.Fatalf("Runtime.NewSlackStoredItemsLister returned nil")
	}

	// -----------------------------------------------------------------
	// Two-channel resolver + real Permalinker + real Dispatcher.
	// The Dispatcher is the emit path for BOTH the pre-downtime seeding
	// and the gap-repair reconciler; sharing it proves the tail's
	// disallow/resolve/mapping pipeline runs identically for both.
	// -----------------------------------------------------------------
	hwmChannel := slackingest.Channel{
		ID:   testkit.SlackGapRepairChannelID,
		Name: testkit.SlackGapRepairChannelName,
		Kind: slackingest.KindPublicChannel,
	}
	noHWMChannel := slackingest.Channel{
		ID:   testkit.SlackGapRepairNoHWMChannelID,
		Name: testkit.SlackGapRepairNoHWMChannelName,
		Kind: slackingest.KindPublicChannel,
	}
	resolver := &gapAcceptResolver{entries: map[string]slackingest.Channel{
		hwmChannel.ID:   hwmChannel,
		noHWMChannel.ID: noHWMChannel,
	}}
	permalink := slackingest.NewPermalinker(testkit.SlackGapRepairWorkspaceBaseURL)
	dispatcher, err := slackingest.NewDispatcher(slackingest.DispatcherConfig{
		Sink:      h.Sink,
		Resolver:  resolver,
		Permalink: permalink,
	})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// -----------------------------------------------------------------
	// Pre-downtime seeding. Emit two live-message items into the HWM
	// channel directly through h.Sink using slackingest.MapNewMessage:
	// that is the same shape the tail's Dispatcher produces so the
	// reconciler's stored-item view (LookupItemByExternalID / ListItems)
	// sees exactly the fields a live-ingested item carries.
	// -----------------------------------------------------------------
	editTargetTime := time.Unix(testkit.SlackGapRepairEditTargetSecs, testkit.SlackGapRepairEditTargetNsec).UTC()
	deleteTargetTime := time.Unix(testkit.SlackGapRepairDeleteTargetSecs, testkit.SlackGapRepairDeleteTargetNsec).UTC()
	preseedItem(t, ctx, h, hwmChannel,
		testkit.SlackGapRepairEditTargetTs, editTargetTime,
		testkit.SlackGapRepairEditPreText)
	preseedItem(t, ctx, h, hwmChannel,
		testkit.SlackGapRepairDeleteTargetTs, deleteTargetTime,
		testkit.SlackGapRepairDeleteText)
	drainGapRepairQueues(t, ctx, h)

	// Sanity: the two preseeded items are queryable via their tokens
	// BEFORE any downtime / repair. If this fails, the harness itself
	// is wrong and every later "post-repair unreachability" assertion
	// would be a false negative.
	editExtID := slackingest.ExternalID(hwmChannel.ID, testkit.SlackGapRepairEditTargetTs)
	deleteExtID := slackingest.ExternalID(hwmChannel.ID, testkit.SlackGapRepairDeleteTargetTs)
	preEditItem, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, editExtID)
	if err != nil {
		t.Fatalf("pre-repair edit target lookup: %v", err)
	}
	preDeleteItem, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, deleteExtID)
	if err != nil {
		t.Fatalf("pre-repair delete target lookup: %v", err)
	}
	if !queryReturns(t, h, gapRepairFilterSpec(),
		testkit.SlackGapRepairEditPreToken,
		coretype.RetrievalModeLexical, 20, preEditItem.ID) {
		t.Fatalf("pre-repair: pre-edit token failed to surface edit target (harness bug)")
	}
	if !queryReturns(t, h, gapRepairFilterSpec(),
		testkit.SlackGapRepairDeleteToken,
		coretype.RetrievalModeLexical, 20, preDeleteItem.ID) {
		t.Fatalf("pre-repair: delete token failed to surface delete target (harness bug)")
	}

	// -----------------------------------------------------------------
	// Marks — real backfill.Marks in a temp state directory. Set the
	// HWM channel's mark to a time BEFORE both preseeded items (so both
	// fall inside the repair window (hwm, now]) but AFTER the origin so
	// the fetch is not degenerate. The no-HWM channel is left with no
	// mark to exercise amended D3's bounded initial fetch.
	// -----------------------------------------------------------------
	marksDir := t.TempDir()
	marks, err := backfill.LoadMarks(marksDir)
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	hwmTime := time.Unix(testkit.SlackGapRepairHWMSecs, 0).UTC()
	if err := marks.Set(hwmChannel.ID, hwmTime); err != nil {
		t.Fatalf("marks.Set: %v", err)
	}

	// -----------------------------------------------------------------
	// Fake history API — the accrued downtime events. Scripted per
	// channel; the gate blocks the first fetch so the "unhealthy during
	// repair" transition is observable without wall-clock timing.
	// -----------------------------------------------------------------
	gate := make(chan struct{})
	hist := &gapAcceptHistoryAPI{
		gate: gate,
		byChannel: map[string][]slack.Message{
			hwmChannel.ID: {
				// Edit target with NEW text — hashText mismatch → ClassEdit.
				gapRepairMsg(testkit.SlackGapRepairEditTargetTs, testkit.SlackGapRepairEditPostText),
				// Fresh downtime NEW message — unknown external ID → ClassNew.
				gapRepairMsg(testkit.SlackGapRepairDowntimeNewTs, testkit.SlackGapRepairNewText),
				// NOTE: delete target intentionally OMITTED → ClassDelete.
			},
			noHWMChannel.ID: {
				// Amended-D3 bounded initial fetch: unknown external ID → ClassNew.
				gapRepairMsg(testkit.SlackGapRepairDowntimeNoHWMNewTs, testkit.SlackGapRepairNoHWMText),
			},
		},
	}

	// -----------------------------------------------------------------
	// Pinned clock + real fetcher / real reconciler.
	// -----------------------------------------------------------------
	clock := func() time.Time { return time.Unix(testkit.SlackGapRepairClockNowSecs, 0).UTC() }
	fetcher, err := slackingest.NewGapFetcher(slackingest.GapFetcherConfig{
		API:                hist,
		InitialFetchWindow: 30 * 24 * time.Hour,
		Clock:              clock,
	})
	if err != nil {
		t.Fatalf("NewGapFetcher: %v", err)
	}
	reconciler, err := slackingest.NewReconciler(slackingest.ReconcilerConfig{
		Dispatcher: dispatcher,
		Lister:     lister,
		// Wire the SAME Permalinker the Dispatcher uses so gap-recovered
		// ClassNew items land with byte-identical SourceRef + metadata
		// permalink to what a live-tail message on the same (channel,
		// ts) would produce. Absent this seam the reconciler's
		// messageFromSlackGo drops Permalink → MapNewMessage stores an
		// empty SourceRef, which lost the "click here" affordance E11's
		// UI depends on. Verified by the SourceRef assertion below.
		Permalink: permalink,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	// -----------------------------------------------------------------
	// GapRepairer — real orchestrator. StaticChannelLister exposes
	// both channels so the amended-D3 union (HWM ∪ visible-no-HWM) has
	// something to enumerate for each side of the AC.
	// -----------------------------------------------------------------
	channelLister := slackingest.StaticChannelLister{Channels: []slackingest.Channel{hwmChannel, noHWMChannel}}
	// repairLog captures the repairer's per-channel diagnostics so a
	// repair that fails (and so never flips GapRepairComplete) names its
	// cause in the wait's failure message.
	repairLog := &testkit.SafeBuffer{}
	repairer, err := slackingest.NewGapRepairer(slackingest.GapRepairerConfig{
		Fetcher:    fetcher,
		Reconciler: reconciler,
		Marks:      marks,
		Lister:     channelLister,
		Dispatcher: dispatcher,
		Clock:      clock,
		LogSink:    repairLog,
	})
	if err != nil {
		t.Fatalf("NewGapRepairer: %v", err)
	}

	// -----------------------------------------------------------------
	// Health composite — TailConnected(true) AND GapRepairComplete.
	// Setting connected=true at the top means IngestHealthy() cleanly
	// tracks the repair signal alone, which is what the AC pins.
	// -----------------------------------------------------------------
	tail := &gapAcceptTail{}
	tail.connected.Store(true)
	health := slackingest.NewHealth(tail, repairer)

	// -----------------------------------------------------------------
	// Assertion phase 1 — pre-reconnect signal state.
	//
	// The initial GapRepairComplete is false (no repair has yet run),
	// so the composite is false even though TailConnected is true. This
	// pins the "signal starts red" half of the AC.
	// -----------------------------------------------------------------
	t.Run("initial_signal_unhealthy", func(t *testing.T) {
		if repairer.GapRepairComplete() {
			t.Errorf("initial GapRepairComplete = true; want false (no repair has run)")
		}
		if health.IngestHealthy() {
			t.Errorf("initial IngestHealthy = true; want false (GapRepairComplete is false)")
		}
	})

	// -----------------------------------------------------------------
	// Reconnect. OnConnect synchronously flips gapComplete=false and
	// launches the repair goroutine, which immediately blocks on the
	// history API's gate — so between OnConnect returning and
	// close(gate), IngestHealthy MUST be false.
	// -----------------------------------------------------------------
	repairer.OnConnect(ctx)

	t.Run("during_repair_signal_unhealthy", func(t *testing.T) {
		if repairer.GapRepairComplete() {
			t.Errorf("during repair: GapRepairComplete = true; want false")
		}
		if health.IngestHealthy() {
			t.Errorf("during repair: IngestHealthy = true; want false")
		}
	})

	// Release the gate — the repair goroutine now proceeds through
	// fetch → reconcile → HWM advance for each channel. Poll for the
	// gapComplete flip under a wall-clock deadline: how long the repair
	// takes depends on host load, so only the flip itself is asserted.
	close(gate)
	waitForGapRepairComplete(t, repairer, repairLog)

	t.Run("post_repair_signal_healthy", func(t *testing.T) {
		if !repairer.GapRepairComplete() {
			t.Errorf("post-repair: GapRepairComplete = false; want true")
		}
		if !health.IngestHealthy() {
			t.Errorf("post-repair: IngestHealthy = false; want true")
		}
	})

	// -----------------------------------------------------------------
	// Drain the propagation workers. The reconciler's ClassEdit /
	// ClassDelete emissions enqueue PendingEditPropagate /
	// PendingDeletePropagate rows into the store; the real edit /
	// delete workers turn those into text updates and tombstones. Then
	// drain the embed / chunk / summary queues so the new items (and
	// re-embedded edit target) become queryable.
	// -----------------------------------------------------------------
	editWorker, err := propagate.NewEditWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewEditWorker: %v", err)
	}
	if _, err := editWorker.Drain(ctx); err != nil {
		t.Fatalf("EditWorker.Drain: %v", err)
	}
	deleteWorker, err := propagate.NewDeleteWorker(propagate.Options{Store: h.Store})
	if err != nil {
		t.Fatalf("NewDeleteWorker: %v", err)
	}
	if _, err := deleteWorker.Drain(ctx); err != nil {
		t.Fatalf("DeleteWorker.Drain: %v", err)
	}
	drainGapRepairQueues(t, ctx, h)

	// -----------------------------------------------------------------
	// Assertion phase 2 — post-repair query surface.
	// -----------------------------------------------------------------
	hwmNewExtID := slackingest.ExternalID(hwmChannel.ID, testkit.SlackGapRepairDowntimeNewTs)
	noHWMNewExtID := slackingest.ExternalID(noHWMChannel.ID, testkit.SlackGapRepairDowntimeNoHWMNewTs)

	// AC 1 — downtime NEW message in the HWM channel is queryable AND
	// carries the constructed Slack permalink (workspace + channel + ts)
	// both as SourceRef and as the metadata "permalink" key. The
	// permalink assertion pins PM's must-fix on Finding 1: gap-repair-
	// recovered items must land with byte-identical SourceRef to what a
	// live-tail message would produce, otherwise the sink loses the
	// deep-link affordance downstream UIs depend on.
	t.Run("downtime_new_hwm_channel", func(t *testing.T) {
		it, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, hwmNewExtID)
		if err != nil {
			t.Fatalf("downtime new item lookup: %v", err)
		}
		if it.Scope != hwmChannel.ID {
			t.Errorf("Scope = %q; want %q", it.Scope, hwmChannel.ID)
		}
		if it.Text != testkit.SlackGapRepairNewText {
			t.Errorf("Text = %q; want %q", it.Text, testkit.SlackGapRepairNewText)
		}
		wantPermalink := slackingest.BuildPermalink(
			testkit.SlackGapRepairWorkspaceBaseURL,
			hwmChannel.ID,
			testkit.SlackGapRepairDowntimeNewTs,
		)
		if it.SourceRef != wantPermalink {
			t.Errorf("SourceRef = %q; want %q (gap-recovered NEW item must carry the constructed permalink)",
				it.SourceRef, wantPermalink)
		}
		assertMetadataPermalink(t, it.MetadataJSON, wantPermalink)
		if !queryReturns(t, h, gapRepairFilterSpec(),
			testkit.SlackGapRepairNewToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("lexical query for downtime NEW token did not surface item")
		}
	})

	// AC 2 — downtime NEW message in the no-HWM channel is queryable
	// via the amended-D3 bounded initial fetch.
	t.Run("downtime_new_no_hwm_channel", func(t *testing.T) {
		it, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, noHWMNewExtID)
		if err != nil {
			t.Fatalf("no-HWM channel downtime new item lookup: %v", err)
		}
		if it.Scope != noHWMChannel.ID {
			t.Errorf("Scope = %q; want %q", it.Scope, noHWMChannel.ID)
		}
		if it.Text != testkit.SlackGapRepairNoHWMText {
			t.Errorf("Text = %q; want %q", it.Text, testkit.SlackGapRepairNoHWMText)
		}
		// Permalink AC — same must-fix as the HWM-channel leg. The
		// amended-D3 bounded-initial-fetch path runs through the same
		// reconciler → Dispatcher → MapNewMessage seam, so a Permalinker
		// regression that skipped one path would still surface here.
		wantPermalink := slackingest.BuildPermalink(
			testkit.SlackGapRepairWorkspaceBaseURL,
			noHWMChannel.ID,
			testkit.SlackGapRepairDowntimeNoHWMNewTs,
		)
		if it.SourceRef != wantPermalink {
			t.Errorf("SourceRef = %q; want %q (no-HWM channel gap-recovered NEW item must carry the constructed permalink)",
				it.SourceRef, wantPermalink)
		}
		assertMetadataPermalink(t, it.MetadataJSON, wantPermalink)
		if !queryReturns(t, h, gapRepairFilterSpec(),
			testkit.SlackGapRepairNoHWMToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("lexical query for no-HWM NEW token did not surface item")
		}
		// Filter narrowed to the no-HWM channel proves the scope
		// (channel ID) survived the amended-D3 path end-to-end.
		scopeSpec := core.FilterSpec{Source: slackingest.Source, Scope: noHWMChannel.ID}
		if !queryReturns(t, h, scopeSpec,
			testkit.SlackGapRepairNoHWMToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("scope-narrowed query for no-HWM NEW token did not surface item")
		}
	})

	// AC 3 — edit target: post-edit content queryable, pre-edit token
	// unreachable through every filter combo the pre-repair sanity
	// check surfaced it under.
	t.Run("downtime_edit_propagated", func(t *testing.T) {
		it, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, editExtID)
		if err != nil {
			t.Fatalf("post-repair edit target lookup: %v", err)
		}
		if it.Text != testkit.SlackGapRepairEditPostText {
			t.Errorf("post-edit canonical text = %q; want %q",
				it.Text, testkit.SlackGapRepairEditPostText)
		}
		if !queryReturns(t, h, gapRepairFilterSpec(),
			testkit.SlackGapRepairEditPostToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("post-edit token failed to surface edit target")
		}
		// Pre-edit token unreachable under source-only AND
		// scope-narrowed filters (the two combos preseed proved it
		// surfaced under). Each combo is its own subtest so a failure
		// names the offending narrowing.
		absentFilters := map[string]core.FilterSpec{
			"unfiltered": gapRepairFilterSpec(),
			"scope": {
				Source: slackingest.Source,
				Scope:  hwmChannel.ID,
			},
		}
		for name, spec := range absentFilters {
			name := name
			spec := spec
			t.Run("pre_edit_absent/"+name, func(t *testing.T) {
				if queryReturns(t, h, spec,
					testkit.SlackGapRepairEditPreToken,
					coretype.RetrievalModeLexical, 50, it.ID) {
					t.Errorf("pre-edit token still surfaces edit target under filter %s", name)
				}
			})
		}
	})

	// AC 4 — delete target unreachable via any query or filter.
	// LookupItemByExternalID errors; browse + lexical over multiple
	// filter shapes returns zero hits with the item's pre-delete ID.
	t.Run("downtime_delete_unreachable", func(t *testing.T) {
		deletedItemID := preDeleteItem.ID
		if _, err := h.Store.LookupItemByExternalID(ctx, slackingest.Source, deleteExtID); err == nil {
			t.Errorf("delete target still resolvable by ExternalID; want lookup error")
		}
		absentFilters := map[string]core.FilterSpec{
			"unfiltered": gapRepairFilterSpec(),
			"scope": {
				Source: slackingest.Source,
				Scope:  hwmChannel.ID,
			},
			"author": {
				Source: slackingest.Source,
				Author: testkit.SlackGapRepairAuthorUserID,
			},
		}
		for name, spec := range absentFilters {
			name := name
			spec := spec
			t.Run("lexical/"+name, func(t *testing.T) {
				if queryReturns(t, h, spec,
					testkit.SlackGapRepairDeleteToken,
					coretype.RetrievalModeLexical, 50, deletedItemID) {
					t.Errorf("delete target still surfaces via lexical + %s", name)
				}
			})
			t.Run("browse/"+name, func(t *testing.T) {
				f, err := core.NewFilter(spec)
				if err != nil {
					t.Fatalf("core.NewFilter: %v", err)
				}
				envs, err := core.Query(ctx, h.Store,
					core.QueryRequest{Filter: f, K: 50, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility,
					core.WithEmbedder(h.Embedder))
				if err != nil {
					t.Fatalf("core.Query: %v", err)
				}
				for _, e := range envs {
					for _, c := range e.Constituents {
						if c.ItemID == deletedItemID {
							t.Errorf("delete target present in browse + %s results", name)
						}
					}
				}
			})
		}
	})
}

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

// assertMetadataPermalink decodes MetadataJSON as a map and asserts the
// "permalink" key equals wantPermalink. A key rename here surfaces as an
// explicit field-name mismatch rather than a substring-in-blob check,
// matching the discipline the ingest-query acceptance test uses.
func assertMetadataPermalink(t *testing.T, metadataJSON string, wantPermalink string) {
	t.Helper()
	var meta map[string]any
	if err := json.Unmarshal([]byte(metadataJSON), &meta); err != nil {
		t.Fatalf("unmarshal metadata_json %q: %v", metadataJSON, err)
	}
	got, _ := meta["permalink"].(string)
	if got != wantPermalink {
		t.Errorf("metadata permalink = %q; want %q", got, wantPermalink)
	}
}

// gapRepairFilterSpec is the source-only FilterSpec every gap-repair
// assertion starts from — explicitly narrowed to slackingest.Source so
// no seed-corpus item can ever surface in these queries.
func gapRepairFilterSpec() core.FilterSpec {
	return core.FilterSpec{Source: slackingest.Source}
}

// gapRepairMsg builds a slack-go Web-API Message with only the fields
// the reconciler reads. Author is the acceptance user ID so every
// author-filter narrowing in the assertions has one authoritative value
// to check against.
func gapRepairMsg(ts, text string) slack.Message {
	m := slack.Message{}
	m.Type = "message"
	m.User = testkit.SlackGapRepairAuthorUserID
	m.Text = text
	m.Timestamp = ts
	return m
}

// preseedItem synthesises a pre-downtime live-ingested item by building
// the exact ingest.NewItem the tail's Dispatcher would produce for a
// fresh MessageEvent on this channel, then feeding it directly through
// h.Sink. Using h.Sink (rather than fabricating socketmode envelopes)
// keeps the preseed helper focused on state setup — the Dispatcher /
// mapping seam already has full coverage in ingest_query_test.go and
// dispatch_test.go.
func preseedItem(t *testing.T, ctx context.Context, h *testkit.Handle, ch slackingest.Channel, ts string, tsTime time.Time, text string) {
	t.Helper()
	permalink := slackingest.BuildPermalink(testkit.SlackGapRepairWorkspaceBaseURL, ch.ID, ts)
	metaBlob, err := json.Marshal(map[string]any{
		"channel":        ch.Name,
		"author_user_id": testkit.SlackGapRepairAuthorUserID,
		"permalink":      permalink,
	})
	if err != nil {
		t.Fatalf("preseedItem: marshal metadata: %v", err)
	}
	ev := ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:       slackingest.Source,
			ExternalID:   slackingest.ExternalID(ch.ID, ts),
			Scope:        ch.ID,
			Timestamp:    tsTime,
			Author:       testkit.SlackGapRepairAuthorUserID,
			SourceRef:    permalink,
			Text:         text,
			MetadataJSON: string(metaBlob),
		},
	}
	if err := h.Sink.Emit(ctx, ev); err != nil {
		t.Fatalf("preseedItem: Sink.Emit(%s): %v", ts, err)
	}
}

// drainGapRepairQueues drives the harness workers to Drain completion
// in dependency order: embed → chunk → summary. Called after every
// batch of emit / propagate work so post-batch state is deterministic
// before assertions run.
func drainGapRepairQueues(t *testing.T, ctx context.Context, h *testkit.Handle) {
	t.Helper()
	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain: %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)
}

const (
	// gapRepairWait bounds, in real wall-clock time, the wait for the
	// repair goroutine to flip GapRepairComplete once the gate opens. An
	// idle host finishes the repair in a few milliseconds; only a repair
	// that never completes (or fails) pays the full budget.
	gapRepairWait = 30 * time.Second

	// gapRepairPoll is the pause between GapRepairComplete checks.
	gapRepairPoll = 5 * time.Millisecond
)

// waitForGapRepairComplete polls GapRepairComplete until the repair
// pass flips it true, and fails the test if gapRepairWait of wall-clock
// time (time.Now, never the pinned clock the fetcher and repairer read)
// passes first. The repairer exposes no completion channel, so the flag
// is the observable condition. A count of scheduler yields is no
// substitute: each yield costs about 100ns on an idle host, so a yield
// budget is an unstated wall-clock budget that host load uses up. The
// failure message carries the repairer's log, which names the cause
// when the repair failed rather than ran slow.
func waitForGapRepairComplete(t *testing.T, r *slackingest.GapRepairer, repairLog *testkit.SafeBuffer) {
	t.Helper()
	deadline := time.Now().Add(gapRepairWait)
	for !r.GapRepairComplete() {
		if !time.Now().Before(deadline) {
			t.Fatalf("gap repair did not complete within %s\n--- repairer log ---\n%s", gapRepairWait, repairLog.String())
		}
		time.Sleep(gapRepairPoll)
	}
}
