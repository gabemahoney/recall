package acceptance

// End-to-end acceptance for `recall ingest slack forget <channel-id>`
// (E12 subtask t3.o7w.ve.7z.mc), in open mode and, run by admin, in a
// connector deployment (SR-12.6, SR-2.3).
//
// # What this file pins
//
// The forget subcommand is the operator-facing retroactive prune. It
// must remove EVERY layer of storage the target channel populated —
// canonical items, chunks, per-item and per-chunk FTS rows, per-item
// and per-chunk embeddings, and annotations — while leaving every
// unrelated scope untouched. It must also clear the Slack backfill
// high-water mark for the pruned channel so a subsequent re-add
// re-ingests from origin (PM-required assertion, verbatim: "HWM clear
// is part of the forget cascade so re-add re-ingests").
//
// In a connector deployment forget still acts on legacy Slack items
// only (TestAcceptance_ForgetChannel_ConnectorDeploymentLegacyOnly): a
// state directory holding legacy items for a channel and the JSONL
// connector's items (one in-process cycle of the main fixture, as
// instance `work`, with a conversation whose native ID is that same
// channel ID) is made a connector deployment (connectors.yaml naming the
// instance, an empty visibility.yaml), and admin runs forget, declaring
// a run-time admin secret through `--principal-env`. Every legacy layer
// for the channel goes and its HWM is cleared, as in open mode; every
// connector item, chunk, embedding, FTS row, annotation and
// connector_items row, and every poster, name, conversation, ingest
// state and membership row, is counted before and after and survives.
//
// Not covered here: who the admin gate on `recall ingest …` lets
// through, and its refusal (cmd/recall's ingest admin-gate test).
//
// # Harness shape
//
// The suite uses the testkit harness with fakes (fake embedder + fake
// chunker, DrainFull) so every layer of the five-layer cascade is
// populated pre-forget without a TEI/llama-server dependency. The
// forget subcommand itself runs through the REAL `recall` binary
// (built by requireRecallBin) against the harness-prepared state dir
// — the CLI surface the ticket pins IS the assertion target, so
// short-circuiting through serve.ForgetSlackChannel in-process would
// miss the cobra wiring + exit-code contract on the operator side. The
// connector-deployment case loads through the JSONL path of the same
// harness and runs forget through testkit.RunCLICommandOutcome, which
// carries the admin declaration and the secrets file's pins.
//
// # No corpus literals (SR-10.1)
//
// Every identifier below is test-owned: no channel name, external ID,
// author, or distinctive text fragment overlaps the seed corpus. The
// test emits its own new-item events via h.Sink through the SAME
// core.IngestSink discipline the corpus loader uses, so ingest and
// propagation semantics are identical to a live operator run.

import (
	"context"
	"database/sql"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Test-owned identifiers. None of these overlap the seed corpus, so
// the SR-10.1 lint stays clean and the harness can ingest them
// alongside the corpus rows without collision.
const (
	forgetChannelA       = "e12-forget-channel-a"
	forgetChannelB       = "e12-forget-channel-b"
	forgetUnknownChannel = "e12-forget-unknown-channel"

	forgetAItemOneExtID = "e12-forget-a-item-one"
	forgetAItemTwoExtID = "e12-forget-a-item-two"
	forgetBItemOneExtID = "e12-forget-b-item-one"
	forgetBItemTwoExtID = "e12-forget-b-item-two"

	forgetAAuthor = "e12-forget-a-author"
	forgetBAuthor = "e12-forget-b-author"

	// Item bodies are chunker-friendly: same-scope items authored by
	// the same author with adjacent timestamps within tier-1's ~10m
	// gap so the chunker fake groups them into one chunk per scope.
	// The unique sentinel tokens give each item a distinctive lexical
	// fingerprint the FTS assertions can key off.
	forgetAItemOneText = "standup notes tuesday morning e12ForgetTokenAlphaSentinelOne"
	forgetAItemTwoText = "follow up on tuesday sync e12ForgetTokenAlphaSentinelTwo"
	forgetBItemOneText = "review pass wednesday afternoon e12ForgetTokenBetaSentinelOne"
	forgetBItemTwoText = "closeout notes wednesday review e12ForgetTokenBetaSentinelTwo"

	forgetASourceRefOne = "https://example.test/e12-forget-a-one"
	forgetASourceRefTwo = "https://example.test/e12-forget-a-two"
	forgetBSourceRefOne = "https://example.test/e12-forget-b-one"
	forgetBSourceRefTwo = "https://example.test/e12-forget-b-two"

	forgetAAnnotationTag = "e12-forget-a-annotation-tag"
	forgetBAnnotationTag = "e12-forget-b-annotation-tag"
)

// forgetHWMSentinelA / forgetHWMSentinelB are the pre-populated HWM
// values for the two channels. The exact instants do not matter; what
// matters is that Get(A) after forget must be zero and Get(B) must be
// UNCHANGED. Fixed literals (not time.Now()) keep the assertion
// deterministic under -race.
var (
	forgetHWMSentinelA = time.Unix(1_800_000_000, 0).UTC()
	forgetHWMSentinelB = time.Unix(1_800_000_600, 0).UTC()
)

// TestAcceptance_ForgetChannel_EndToEnd is the PM-required E12
// acceptance: forget one channel end-to-end, leave a control channel
// intact, and confirm the HWM re-add pin.
func TestAcceptance_ForgetChannel_EndToEnd(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Build a harness with fake embedder + fake chunker + full drain
	// so the five-layer cascade is populated pre-forget with no real
	// backend dependency.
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

	// ------------------------------------------------------------------
	// Ingest: two items per channel, source="slack" (production
	// value — the forget driver hard-codes slack.Source when it
	// enumerates the items to prune, so the fixture must match).
	// Adjacent timestamps + same author per channel activate the
	// tier-1 chunker so a chunk row lands per scope.
	// ------------------------------------------------------------------
	baseTS := time.Unix(1_800_100_000, 0).UTC()
	emit := func(scope, extID, author, sourceRef, text string, tsOffset time.Duration) {
		t.Helper()
		if err := h.Sink.Emit(ctx, ingest.Event{
			Kind: ingest.KindNewItem,
			NewItem: &ingest.NewItem{
				Source:     slack.Source,
				ExternalID: extID,
				Scope:      scope,
				Timestamp:  baseTS.Add(tsOffset),
				Author:     author,
				SourceRef:  sourceRef,
				Text:       text,
			},
		}); err != nil {
			t.Fatalf("Sink.Emit(%s): %v", extID, err)
		}
	}
	emit(forgetChannelA, forgetAItemOneExtID, forgetAAuthor, forgetASourceRefOne, forgetAItemOneText, 0)
	emit(forgetChannelA, forgetAItemTwoExtID, forgetAAuthor, forgetASourceRefTwo, forgetAItemTwoText, 3*time.Minute)
	emit(forgetChannelB, forgetBItemOneExtID, forgetBAuthor, forgetBSourceRefOne, forgetBItemOneText, 0)
	emit(forgetChannelB, forgetBItemTwoExtID, forgetBAuthor, forgetBSourceRefTwo, forgetBItemTwoText, 3*time.Minute)

	if _, err := h.Worker.Drain(ctx); err != nil {
		t.Fatalf("Worker.Drain: %v", err)
	}
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	// Annotations on A's items — every one must be cascade-deleted.
	for _, extID := range []string{forgetAItemOneExtID, forgetAItemTwoExtID} {
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal(slack.Source, extID),
			Tags: []string{forgetAAnnotationTag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("core.Annotate(A/%s): %v", extID, err)
		}
	}
	// Annotations on B's items — every one must SURVIVE forget of A.
	for _, extID := range []string{forgetBItemOneExtID, forgetBItemTwoExtID} {
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal(slack.Source, extID),
			Tags: []string{forgetBAnnotationTag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("core.Annotate(B/%s): %v", extID, err)
		}
	}

	// Capture pre-forget IDs for both channels so post-forget layer
	// assertions can address rows by primary key rather than by
	// filter-scope (which, for A, is expected to return zero after
	// the prune — reading the deleted row set by ID is the strict
	// belt-and-braces).
	aItemIDs := itemIDsForScope(t, ctx, h.Store, forgetChannelA)
	bItemIDs := itemIDsForScope(t, ctx, h.Store, forgetChannelB)
	if len(aItemIDs) != 2 || len(bItemIDs) != 2 {
		t.Fatalf("precondition: expected 2 items per scope; got A=%d B=%d", len(aItemIDs), len(bItemIDs))
	}
	aChunkIDs := chunkIDsForScope(t, h.Store, forgetChannelA)
	bChunkIDs := chunkIDsForScope(t, h.Store, forgetChannelB)
	if len(aChunkIDs) == 0 || len(bChunkIDs) == 0 {
		t.Fatalf("precondition: expected chunker to produce ≥1 chunk per scope; got A=%d B=%d "+
			"(the chunker fake fixture may have drifted from the ingest shape)",
			len(aChunkIDs), len(bChunkIDs))
	}

	// Pre-populate HWM for both channels. The forget driver must
	// clear A's mark and leave B's untouched. Pre-seeding B lets the
	// post-forget assertion prove non-target channels are not
	// side-swept by the clear.
	stagingRoot := filepath.Join(h.StateDir, backfill.StagingDirName)
	marks, err := backfill.LoadMarks(stagingRoot)
	if err != nil {
		t.Fatalf("backfill.LoadMarks (seed): %v", err)
	}
	if err := marks.Set(forgetChannelA, forgetHWMSentinelA); err != nil {
		t.Fatalf("marks.Set(A): %v", err)
	}
	if err := marks.Set(forgetChannelB, forgetHWMSentinelB); err != nil {
		t.Fatalf("marks.Set(B): %v", err)
	}

	// Close the harness's store handle BEFORE the subprocess opens
	// the same SQLite file — same discipline serve_lifecycle_test.go
	// uses to avoid a double-open collision.
	stateDir := h.StateDir
	if err := h.Close(); err != nil {
		t.Fatalf("Handle.Close: %v", err)
	}

	// ------------------------------------------------------------------
	// Run `recall ingest slack forget <A>` as a subprocess. Assert
	// exit 0 and the operator-facing stdout format the ticket pins.
	// ------------------------------------------------------------------
	{
		bin := requireRecallBin(t)
		runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(runCtx, bin,
			"--state-dir", stateDir,
			"ingest", "slack", "forget", forgetChannelA)
		cmd.Env = serveEnv()
		testkit.RequireSidecarEnv(t, cmd.Env)
		out, runErr := cmd.CombinedOutput()
		if runErr != nil {
			t.Fatalf("recall ingest slack forget %s: %v\n--- output ---\n%s",
				forgetChannelA, runErr, string(out))
		}
		// Stdout format pinned by cmd/recall/ingest.go: "channel %s: forgot %d item(s)".
		wantSubstr := "channel " + forgetChannelA + ": forgot "
		if !strings.Contains(string(out), wantSubstr) {
			t.Errorf("forget stdout missing %q substring\n--- output ---\n%s", wantSubstr, string(out))
		}
	}

	// ------------------------------------------------------------------
	// Reopen the store and assert all five layers are empty for A
	// and fully intact for B.
	// ------------------------------------------------------------------
	s2, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open (post-forget): %v", err)
	}
	defer func() { _ = s2.Close() }()

	// Layer 1: canonical items.
	if got := itemIDsForScope(t, ctx, s2, forgetChannelA); len(got) != 0 {
		t.Errorf("layer=items scope=A: %d rows remain post-forget; want 0", len(got))
	}
	for _, id := range aItemIDs {
		exists, err := s2.ItemExistsByID(ctx, id)
		if err != nil {
			t.Fatalf("ItemExistsByID(%d): %v", id, err)
		}
		if exists {
			t.Errorf("layer=items scope=A: item id=%d survived forget", id)
		}
	}
	if got := itemIDsForScope(t, ctx, s2, forgetChannelB); len(got) != len(bItemIDs) {
		t.Errorf("layer=items scope=B: got %d rows; want %d (control channel must be intact)",
			len(got), len(bItemIDs))
	}

	// Layer 2: chunks. Every A chunk row (captured pre-forget by id)
	// must be gone; every B chunk id must still be present.
	assertChunkRowsAbsent(t, s2, aChunkIDs)
	assertChunkRowsPresent(t, s2, bChunkIDs)

	// Layer 3: item + chunk embeddings. The vec0 table stores one
	// row per (kind, ref_id); after PropagateDelete every A ref_id
	// must be gone from BOTH kinds. B's rows must remain.
	assertNoEmbeddings(t, s2, store.EmbeddingKindItem, aItemIDs)
	assertNoEmbeddings(t, s2, store.EmbeddingKindChunk, aChunkIDs)
	assertEmbeddingsPresent(t, s2, store.EmbeddingKindItem, bItemIDs)
	assertEmbeddingsPresent(t, s2, store.EmbeddingKindChunk, bChunkIDs)

	// Layer 4: FTS entries (per-item and per-chunk).
	assertNoFTSRows(t, s2, "item", aItemIDs)
	assertNoFTSRows(t, s2, "chunk", aChunkIDs)
	assertFTSRowsPresent(t, s2, "item", bItemIDs)
	assertFTSRowsPresent(t, s2, "chunk", bChunkIDs)

	// Layer 5: annotations. The annotations table has ON DELETE
	// CASCADE on item_id, so the row-by-id absence is the direct
	// pin; a browse-by-tag double-check catches an orphaned index.
	assertNoAnnotationsForItems(t, s2, aItemIDs)
	assertAnnotationsPresent(t, s2, bItemIDs)

	// ------------------------------------------------------------------
	// HWM: A's mark cleared (re-add would re-ingest from origin —
	// PM-required assertion). B's mark preserved.
	// ------------------------------------------------------------------
	marks2, err := backfill.LoadMarks(stagingRoot)
	if err != nil {
		t.Fatalf("backfill.LoadMarks (post-forget): %v", err)
	}
	if got := marks2.Get(forgetChannelA); !got.IsZero() {
		t.Errorf("HWM(A) = %s post-forget; want zero (PM-required: re-add must re-ingest from origin)",
			got.Format(time.RFC3339Nano))
	}
	if got := marks2.Get(forgetChannelB); got.IsZero() {
		t.Errorf("HWM(B) = zero post-forget; want preserved sentinel (control channel side-swept by forget)")
	} else if !got.Equal(forgetHWMSentinelB) {
		t.Errorf("HWM(B) mutated: got %s, want %s (control channel HWM must be untouched)",
			got.Format(time.RFC3339Nano), forgetHWMSentinelB.Format(time.RFC3339Nano))
	}
}

// TestAcceptance_ForgetChannel_UnknownChannel pins the unknown/empty
// channel branch: non-zero exit + identifiable operator message. The
// cobra RunE returns fmt.Errorf("channel %s: no items to forget", …)
// which cmd/recall/main.go's Execute wrapper prefixes with "recall: "
// on stderr. Either surface satisfies the "clear error" pin — we look
// for the distinctive substring so a wording tweak that keeps the
// pin explicit still passes.
func TestAcceptance_ForgetChannel_UnknownChannel(t *testing.T) {
	t.Parallel()
	stateDir := prepareStateDir(t) // fresh testkit-loaded state dir
	bin := requireRecallBin(t)

	runCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, bin,
		"--state-dir", stateDir,
		"ingest", "slack", "forget", forgetUnknownChannel)
	cmd.Env = serveEnv()
	testkit.RequireSidecarEnv(t, cmd.Env)
	out, runErr := cmd.CombinedOutput()
	if runErr == nil {
		t.Fatalf("expected non-zero exit for unknown channel %q; got exit 0\n--- output ---\n%s",
			forgetUnknownChannel, string(out))
	}
	// Non-zero exit code is required; the identifiable message pin.
	wantSubstr := "no items to forget"
	if !strings.Contains(string(out), wantSubstr) {
		t.Errorf("forget on unknown channel: output missing %q substring\n--- output ---\n%s",
			wantSubstr, string(out))
	}
	// The channel ID itself should appear so an operator scanning
	// stderr can identify which invocation failed.
	if !strings.Contains(string(out), forgetUnknownChannel) {
		t.Errorf("forget on unknown channel: output does not name the channel ID %q\n--- output ---\n%s",
			forgetUnknownChannel, string(out))
	}
}

// Test-owned identifiers of the connector-deployment case's legacy
// items. The channel itself is testkit.JSONLChannelOne, a connector
// conversation's native ID.
const (
	forgetConnLegacyOneExtID = "e14-forget-legacy-item-one"
	forgetConnLegacyTwoExtID = "e14-forget-legacy-item-two"
	forgetConnLegacyAuthor   = "e14-forget-legacy-author"
	forgetConnLegacyOneText  = "standup notes thursday morning e14ForgetTokenLegacySentinelOne"
	forgetConnLegacyTwoText  = "follow up on thursday sync e14ForgetTokenLegacySentinelTwo"
	forgetConnLegacyRefOne   = "https://example.test/e14-forget-legacy-one"
	forgetConnLegacyRefTwo   = "https://example.test/e14-forget-legacy-two"
	forgetConnLegacyTag      = "e14-forget-legacy-annotation-tag"
	forgetConnConnectorTag   = "e14-forget-connector-annotation-tag"
	forgetConnRunTimeout     = 30 * time.Second
)

// TestAcceptance_ForgetChannel_ConnectorDeploymentLegacyOnly: in a
// connector deployment, admin's forget of a channel removes every legacy
// layer for it and clears its HWM, and leaves every connector record in
// place, including the items of the connector conversation with the
// same native ID (SR-12.6, SR-2.3).
func TestAcceptance_ForgetChannel_ConnectorDeploymentLegacyOnly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	instance := testkit.ConnectorsInstanceWork
	channel := testkit.JSONLChannelOne

	// One in-process cycle of the main fixture as `work`, then the
	// legacy items for the same channel ID through the same sink, and
	// every queue drained with the fakes so each layer is populated.
	stateDir := t.TempDir()
	h := testkit.Load(t, testkit.Options{
		StateDir:   stateDir,
		JSONL:      &testkit.JSONLOptions{Instance: instance},
		Visibility: ptr(testkit.VisibilityEmpty()),
		Chunker: &testkit.ChunkerOptions{
			Kind:        testkit.LLMFake,
			FakeOptions: testkit.StandupSummaryFakeOptions(),
		},
	})
	j := h.JSONL
	baseTS := time.Unix(1_800_200_000, 0).UTC()
	for i, it := range []struct{ extID, ref, text string }{
		{forgetConnLegacyOneExtID, forgetConnLegacyRefOne, forgetConnLegacyOneText},
		{forgetConnLegacyTwoExtID, forgetConnLegacyRefTwo, forgetConnLegacyTwoText},
	} {
		if err := h.Sink.Emit(ctx, ingest.Event{
			Kind: ingest.KindNewItem,
			NewItem: &ingest.NewItem{
				Source:     slack.Source,
				ExternalID: it.extID,
				Scope:      channel,
				Timestamp:  baseTS.Add(time.Duration(i) * 3 * time.Minute),
				Author:     forgetConnLegacyAuthor,
				SourceRef:  it.ref,
				Text:       it.text,
			},
		}); err != nil {
			t.Fatalf("Sink.Emit(%s): %v", it.extID, err)
		}
	}
	j.DrainQueues(t)
	testkit.DrainSummaryQueue(t, h)

	for _, extID := range []string{forgetConnLegacyOneExtID, forgetConnLegacyTwoExtID} {
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal(slack.Source, extID),
			Tags: []string{forgetConnLegacyTag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("core.Annotate(legacy %s): %v", extID, err)
		}
	}
	for _, msg := range []string{testkit.JSONLMsgBotOneNoName, testkit.JSONLMsgHumanMention} {
		it, ok := j.Item(t, channel, msg)
		if !ok {
			t.Fatalf("precondition: connector item %s is not stored", testkit.JSONLExternalID(channel, msg))
		}
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByID(it.ID),
			Tags: []string{forgetConnConnectorTag},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("core.Annotate(connector %d): %v", it.ID, err)
		}
	}

	legacyItemIDs := itemIDsForScope(t, ctx, h.Store, channel)
	legacyChunkIDs := chunkIDsForScope(t, h.Store, channel)
	if len(legacyItemIDs) != 2 || len(legacyChunkIDs) == 0 {
		t.Fatalf("precondition: legacy items=%d chunks=%d for the channel; want 2 and at least 1",
			len(legacyItemIDs), len(legacyChunkIDs))
	}
	if got := currentMembers(t, ctx, h.Store, instance, channel); len(got) == 0 {
		t.Fatalf("precondition: connector conversation %s:%s has no current members", instance, channel)
	}
	connItemIDs := make([]int64, 0)
	for _, it := range j.Items(t) {
		connItemIDs = append(connItemIDs, it.ID)
	}
	connChunkIDs := chunkIDsForSource(t, h.Store, instance)
	before := countConnectorData(t, h.Store, connItemIDs, connChunkIDs)
	before.requireEveryLayer(t)

	stagingRoot := filepath.Join(stateDir, backfill.StagingDirName)
	marks, err := backfill.LoadMarks(stagingRoot)
	if err != nil {
		t.Fatalf("backfill.LoadMarks (seed): %v", err)
	}
	if err := marks.Set(channel, forgetHWMSentinelA); err != nil {
		t.Fatalf("marks.Set: %v", err)
	}

	if err := h.Close(); err != nil {
		t.Fatalf("Handle.Close: %v", err)
	}
	testkit.ConnectorsSingle(j.Path).Write(t, stateDir)
	d, err := core.ResolveDeploymentStateDirReadOnly(ctx, stateDir)
	if err != nil {
		t.Fatalf("core.ResolveDeploymentStateDirReadOnly: %v", err)
	}
	if d.Kind != core.DeploymentConnector {
		t.Fatalf("precondition: deployment kind %q; want %q", d.Kind, core.DeploymentConnector)
	}

	// Admin runs forget: the run-time secret is in the secrets file and
	// declared only through a run-time-named variable.
	secrets := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	cli, err := testkit.NewCLIOnlyHarness(stateDir, secrets.Env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	admin := testkit.CallerEnv(callerVarName(t), secrets.AdminSecret.Reveal())
	runCtx, cancel := context.WithTimeout(ctx, forgetConnRunTimeout)
	defer cancel()
	out, err := testkit.RunCLICommandOutcome(runCtx, cli, admin, "ingest", "slack", "forget", channel)
	if err != nil {
		t.Fatalf("recall ingest slack forget %s: %v", channel, err)
	}
	all := []byte(out.Stdout + out.Stderr)
	if testkit.CountSecretMatches(all, secrets.AdminSecret) > 0 {
		testkit.AssertNoSecrets(t, "forget output", all, secrets.AdminSecret)
		t.FailNow()
	}
	if out.ExitCode != 0 {
		t.Fatalf("recall ingest slack forget %s as admin: exit %d; want 0\nstderr: %s", channel, out.ExitCode, out.Stderr)
	}
	// Only the legacy items are counted (format: cmd/recall/ingest.go).
	if want := fmt.Sprintf("channel %s: forgot %d item(s)\n", channel, len(legacyItemIDs)); out.Stdout != want {
		t.Errorf("forget stdout %q; want %q", out.Stdout, want)
	}

	s2 := openStore(t, stateDir)
	defer func() { _ = s2.Close() }()

	// Every legacy layer for the channel is gone.
	if got := itemIDsForScope(t, ctx, s2, channel); len(got) != 0 {
		t.Errorf("layer=items legacy: %d rows remain post-forget; want 0", len(got))
	}
	for _, id := range legacyItemIDs {
		exists, err := s2.ItemExistsByID(ctx, id)
		if err != nil {
			t.Fatalf("ItemExistsByID(%d): %v", id, err)
		}
		if exists {
			t.Errorf("layer=items legacy: item id=%d survived forget", id)
		}
	}
	assertChunkRowsAbsent(t, s2, legacyChunkIDs)
	assertNoEmbeddings(t, s2, store.EmbeddingKindItem, legacyItemIDs)
	assertNoEmbeddings(t, s2, store.EmbeddingKindChunk, legacyChunkIDs)
	assertNoFTSRows(t, s2, "item", legacyItemIDs)
	assertNoFTSRows(t, s2, "chunk", legacyChunkIDs)
	assertNoAnnotationsForItems(t, s2, legacyItemIDs)

	marks2, err := backfill.LoadMarks(stagingRoot)
	if err != nil {
		t.Fatalf("backfill.LoadMarks (post-forget): %v", err)
	}
	if got := marks2.Get(channel); !got.IsZero() {
		t.Errorf("HWM = %s post-forget; want zero", got.Format(time.RFC3339Nano))
	}

	// Every connector record survives.
	if after := countConnectorData(t, s2, connItemIDs, connChunkIDs); after != before {
		t.Errorf("connector data changed by forget:\n before %+v\n after  %+v", before, after)
	}
}

// forgetConnectorCounts counts the connector instance's records across
// every layer: its items, chunks, embeddings, FTS rows, annotations and
// connector_items rows (over the item and chunk IDs captured before
// forget), and every poster, poster name, conversation, ingest state and
// membership row.
type forgetConnectorCounts struct {
	Items, Chunks                   int
	ItemEmbeddings, ChunkEmbeddings int
	ItemFTS, ChunkFTS               int
	Annotations, ConnectorItems     int
	Posters, PosterNames            int
	Conversations, IngestStates     int
	Memberships                     int
}

// requireEveryLayer fails t unless every layer holds something, so a
// survival check over it is not vacuous.
func (c forgetConnectorCounts) requireEveryLayer(t *testing.T) {
	t.Helper()
	for name, n := range map[string]int{
		"items": c.Items, "chunks": c.Chunks,
		"item embeddings": c.ItemEmbeddings, "chunk embeddings": c.ChunkEmbeddings,
		"item fts": c.ItemFTS, "chunk fts": c.ChunkFTS,
		"annotations": c.Annotations, "connector_items": c.ConnectorItems,
		"posters": c.Posters, "poster_names": c.PosterNames,
		"conversations": c.Conversations, "conversation_ingest_state": c.IngestStates,
		"memberships": c.Memberships,
	} {
		if n == 0 {
			t.Fatalf("precondition: connector layer %s is empty: %+v", name, c)
		}
	}
}

// countConnectorData returns the connector counts of s over itemIDs and
// chunkIDs.
func countConnectorData(t *testing.T, s *store.Store, itemIDs, chunkIDs []int64) forgetConnectorCounts {
	t.Helper()
	ctx := context.Background()
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := s.DB().QueryRow(query, args...).Scan(&n); err != nil {
			t.Fatalf("count %q: %v", query, err)
		}
		return n
	}
	has := func(kind store.EmbeddingKind, id int64) int {
		t.Helper()
		ok, err := s.HasEmbedding(ctx, kind, id)
		if err != nil {
			t.Fatalf("HasEmbedding(kind=%s id=%d): %v", kind, id, err)
		}
		if ok {
			return 1
		}
		return 0
	}
	var c forgetConnectorCounts
	for _, id := range itemIDs {
		c.Items += count(`SELECT COUNT(*) FROM items WHERE id = ?`, id)
		c.ItemEmbeddings += has(store.EmbeddingKindItem, id)
		c.ItemFTS += count(`SELECT COUNT(*) FROM search_fts WHERE kind = 'item' AND ref_id = ?`, id)
		c.Annotations += count(`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, id)
		c.ConnectorItems += count(`SELECT COUNT(*) FROM connector_items WHERE item_id = ?`, id)
	}
	for _, id := range chunkIDs {
		c.Chunks += count(`SELECT COUNT(*) FROM chunks WHERE id = ?`, id)
		c.ChunkEmbeddings += has(store.EmbeddingKindChunk, id)
		c.ChunkFTS += count(`SELECT COUNT(*) FROM search_fts WHERE kind = 'chunk' AND ref_id = ?`, id)
	}
	c.Posters = count(`SELECT COUNT(*) FROM posters`)
	c.PosterNames = count(`SELECT COUNT(*) FROM poster_names`)
	c.Conversations = count(`SELECT COUNT(*) FROM conversations`)
	c.IngestStates = count(`SELECT COUNT(*) FROM conversation_ingest_state`)
	c.Memberships = count(`SELECT COUNT(*) FROM memberships`)
	return c
}

// chunkIDsForSource enumerates the chunk row IDs of source, ordered by
// id.
func chunkIDsForSource(t *testing.T, s *store.Store, source string) []int64 {
	t.Helper()
	rows, err := s.DB().Query(`SELECT id FROM chunks WHERE source = ? ORDER BY id ASC`, source)
	if err != nil {
		t.Fatalf("chunkIDsForSource(%s) query: %v", source, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("chunkIDsForSource(%s) scan: %v", source, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("chunkIDsForSource(%s) rows: %v", source, err)
	}
	return out
}

// ---------------------------------------------------------------------
// Direct-SQL helpers. The forget cascade touches five tables; the
// public store API exposes probes for items but not for the internal
// FTS / embeddings / chunks vec0 shape at the row-by-id granularity
// this test needs. Each helper stays scoped to one layer + one
// direction (absent vs. present) so a failing assertion names the
// layer without ambiguity.
// ---------------------------------------------------------------------

// itemIDsForScope returns the item IDs currently stored for the given
// (source=slack, scope). Ordered by id ASC (matching
// ListItemIdentifiersBySourceScope).
func itemIDsForScope(t *testing.T, ctx context.Context, s *store.Store, scope string) []int64 {
	t.Helper()
	ids, err := s.ListItemIdentifiersBySourceScope(ctx, slack.Source, scope)
	if err != nil {
		t.Fatalf("ListItemIdentifiersBySourceScope(%s): %v", scope, err)
	}
	out := make([]int64, 0, len(ids))
	for _, it := range ids {
		out = append(out, it.ID)
	}
	return out
}

// chunkIDsForScope enumerates the chunk row IDs for (source=slack, scope).
func chunkIDsForScope(t *testing.T, s *store.Store, scope string) []int64 {
	t.Helper()
	rows, err := s.DB().Query(
		`SELECT id FROM chunks WHERE source = ? AND scope = ? ORDER BY id ASC`,
		slack.Source, scope)
	if err != nil {
		t.Fatalf("chunkIDsForScope(%s) query: %v", scope, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("chunkIDsForScope(%s) scan: %v", scope, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("chunkIDsForScope(%s) rows: %v", scope, err)
	}
	return out
}

// assertChunkRowsAbsent asserts no row remains in `chunks` for any id
// in ids. Used against A's chunk id set post-forget.
func assertChunkRowsAbsent(t *testing.T, s *store.Store, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var one int
		err := s.DB().QueryRow(`SELECT 1 FROM chunks WHERE id = ?`, id).Scan(&one)
		if err == nil {
			t.Errorf("layer=chunks: row id=%d survived forget", id)
			continue
		}
		if err != sql.ErrNoRows {
			t.Errorf("layer=chunks: unexpected error probing id=%d: %v", id, err)
		}
	}
}

// assertChunkRowsPresent is the survivor pin for the control channel's
// chunks — every id must still be readable post-forget.
func assertChunkRowsPresent(t *testing.T, s *store.Store, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var one int
		err := s.DB().QueryRow(`SELECT 1 FROM chunks WHERE id = ?`, id).Scan(&one)
		if err != nil {
			t.Errorf("layer=chunks (control): row id=%d missing post-forget: %v", id, err)
		}
	}
}

// assertNoEmbeddings asserts no row remains in `embeddings` for any
// (kind, id) pair in the given id set. Goes through the store's
// public HasEmbedding probe rather than raw SQL: the vec0 table's
// row_key encodes (kind, id) into a single string primary key
// (embeddingRowKey in internal/store/embeddings.go), so a raw SELECT
// on the ref_id column would target a nonexistent schema field.
func assertNoEmbeddings(t *testing.T, s *store.Store, kind store.EmbeddingKind, ids []int64) {
	t.Helper()
	ctx := context.Background()
	for _, id := range ids {
		has, err := s.HasEmbedding(ctx, kind, id)
		if err != nil {
			t.Fatalf("HasEmbedding(kind=%s id=%d): %v", kind, id, err)
		}
		if has {
			t.Errorf("layer=embeddings kind=%s: id=%d survived forget", kind, id)
		}
	}
}

// assertEmbeddingsPresent is the survivor pin for the control channel.
func assertEmbeddingsPresent(t *testing.T, s *store.Store, kind store.EmbeddingKind, ids []int64) {
	t.Helper()
	ctx := context.Background()
	for _, id := range ids {
		has, err := s.HasEmbedding(ctx, kind, id)
		if err != nil {
			t.Fatalf("HasEmbedding(kind=%s id=%d): %v", kind, id, err)
		}
		if !has {
			t.Errorf("layer=embeddings (control) kind=%s id=%d: missing post-forget", kind, id)
		}
	}
}

// assertNoFTSRows probes the contentless FTS5 table by ref_id. The
// per-kind rowid encoding (positive for items, negated for chunks —
// see internal/store/migrations/003_chunks.sql) is opaque here; we
// query by the ref_id + kind columns the store maintains in sync.
func assertNoFTSRows(t *testing.T, s *store.Store, kind string, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var one int
		err := s.DB().QueryRow(
			`SELECT 1 FROM search_fts WHERE kind = ? AND ref_id = ?`, kind, id).Scan(&one)
		if err == nil {
			t.Errorf("layer=fts kind=%s: ref_id=%d survived forget", kind, id)
			continue
		}
		if err != sql.ErrNoRows {
			t.Errorf("layer=fts kind=%s ref_id=%d: unexpected error: %v", kind, id, err)
		}
	}
}

func assertFTSRowsPresent(t *testing.T, s *store.Store, kind string, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var one int
		err := s.DB().QueryRow(
			`SELECT 1 FROM search_fts WHERE kind = ? AND ref_id = ?`, kind, id).Scan(&one)
		if err != nil {
			t.Errorf("layer=fts (control) kind=%s ref_id=%d: missing post-forget: %v",
				kind, id, err)
		}
	}
}

// assertNoAnnotationsForItems asserts the annotations table holds no
// rows referencing any of the given item IDs. ON DELETE CASCADE on
// item_id makes this the direct pin; a hit here would signal a
// missing FK trigger or a store bug.
func assertNoAnnotationsForItems(t *testing.T, s *store.Store, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var count int
		if err := s.DB().QueryRow(
			`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, id).Scan(&count); err != nil {
			t.Fatalf("annotation count(item_id=%d): %v", id, err)
		}
		if count != 0 {
			t.Errorf("layer=annotations: %d rows remain for item_id=%d post-forget", count, id)
		}
	}
}

func assertAnnotationsPresent(t *testing.T, s *store.Store, ids []int64) {
	t.Helper()
	for _, id := range ids {
		var count int
		if err := s.DB().QueryRow(
			`SELECT COUNT(*) FROM annotations WHERE item_id = ?`, id).Scan(&count); err != nil {
			t.Fatalf("annotation count(item_id=%d): %v", id, err)
		}
		if count == 0 {
			t.Errorf("layer=annotations (control): item_id=%d has zero rows post-forget", id)
		}
	}
}
