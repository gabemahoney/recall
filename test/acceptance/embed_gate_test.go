package acceptance

// The embedder gate in a served `recall serve` (served workload).
//
// Each test runs serve with the RECALL_EMBED_GATE_LOG seam
// (embedgate.EnvLog) set, through ServeOptions.Env, to a test-owned
// path, and reads the log with testkit.ReadGateLogFile once serve's
// work has settled. These are the only tests of serve's gate wiring:
//
//   - Backfill: a state directory whose messages still have their embed
//     and chunk work queued (testkit.Load, DrainNone), served on the fake
//     embedder tier with the chunker on testkit.StartFakeLlamaServer.
//     The log shows only message batches, one per item embed and one per
//     chunk-text embed, the item embed worker's and the chunk worker's
//     stretches all ended, and testkit.GateNoTopicViolations holds. A
//     semantic query and status on both surfaces (MCP against serve, and
//     the CLI with the same harness environment, which carries the
//     seam) then leave the log byte-identical: query embeds and
//     availability probes never pass the gate.
//   - Upgrade: a corpus seeded under one model, served with
//     model_config.yaml naming another (as the upgrade acceptance tests
//     do). Once the upgrade completes, the log shows the re-embed loop's
//     batches as message batches, one per upgrade_reembed stretch, each
//     within the loop's batch bound and together covering the corpus,
//     with no wait behind Topic work. This is cmd/recall/serve.go handing
//     the runtime's gate to the upgrade engine.
//
// The no-Topic cases retain message-only admission. The additional Topic
// case checks both producers while a real served message backfill drains.
// Both sidecars stay pinned closed by
// testkit's launchers apart from the fake llama-server each test starts;
// the embedder is the in-process fake tier.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/testkit"
)

// embedGatePollInterval is the pause between two reads of a poll; every
// poll fails at testkit.GatePollDeadline.
const embedGatePollInterval = 25 * time.Millisecond

// embedGateInputsPerMessageEmbed is the input count of each batch the
// item embed worker and the chunk worker admit: each embeds one text
// per call (one item's text, one chunk's text).
const embedGateInputsPerMessageEmbed = 1

// TestEmbedGate_ServedBackfill_OnlyMessageBatchesAndQueriesBypass is the
// sprint-demo run: serve drains a fake-embedder backfill with the seam
// on, and its log shows only message batches, each admitted with no wait
// behind Topic work; queries and status then add nothing to it.
func TestEmbedGate_ServedBackfill_OnlyMessageBatchesAndQueriesBypass(t *testing.T) {
	t.Parallel()

	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainNone},
	})
	queuedEmbeds := countWork(t, h.Store, coretype.PendingEmbed)
	queuedChunks := countWork(t, h.Store, coretype.PendingChunk)
	if queuedEmbeds.Pending == 0 || queuedChunks.Pending == 0 {
		t.Fatalf("loaded fixture queues %d embed and %d chunk rows; want both queued (DrainNone)",
			queuedEmbeds.Pending, queuedChunks.Pending)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}

	llama := testkit.StartFakeLlamaServer(t)
	logPath := embedGateLogPath(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: h.StateDir,
		Env: []string{
			config.LLMEndpointEnvVar + "=" + llama.URL,
			embedgate.EnvLog + "=" + logPath,
		},
	})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}
	insp := testkit.OpenStateForInspection(t, h.StateDir)

	raw, rec := waitEmbedGateBackfillSettled(t, srv, insp, logPath)
	t.Logf("backfill gate log: %s", embedGateLogSummary(rec))

	// Every row the fixture queued was worked once: no retry, no
	// dead-letter, so one item embed stretch per queued embed row.
	embeds := countWork(t, insp, coretype.PendingEmbed)
	if embeds.Done != queuedEmbeds.Pending || embeds.Failed != 0 {
		t.Errorf("embed queue after the backfill: %d done, %d failed; want the %d the fixture queued done, none failed",
			embeds.Done, embeds.Failed, queuedEmbeds.Pending)
	}
	if llama.Completions() == 0 {
		t.Errorf("the fake chunker answered no /completion request; the chunk drain did not go through it")
	}

	// What the backfill wrote: one vector per embedded item and one per
	// chunk, all under the fake tier's model.
	chunkIDs, err := insp.ListChunkIDs(context.Background(), store.ListFilter{}, nil)
	if err != nil {
		t.Fatalf("ListChunkIDs: %v", err)
	}
	vectors := 0
	for _, n := range testkit.CountEmbeddingsByModel(t, insp.DB()) {
		vectors += n
	}
	itemVectors := vectors - len(chunkIDs)
	if len(chunkIDs) == 0 || itemVectors <= 0 {
		t.Fatalf("backfill wrote %d chunks and %d item vectors; want both", len(chunkIDs), itemVectors)
	}

	// The whole record: message side only, every batch admitted at once
	// (so zero wait behind Topic work), every stretch ended.
	testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)

	// Only message batches, one per item embed and one per chunk-text
	// embed, each of one text.
	for _, b := range rec.Batches {
		if b.Kind != embedgate.KindMessage {
			t.Errorf("batch %d is a %s batch; want only %s batches", b.Seq, b.Kind, embedgate.KindMessage)
		}
		if b.Inputs != embedGateInputsPerMessageEmbed {
			t.Errorf("batch %d holds %d inputs; want %d (one text per item or chunk embed)", b.Seq, b.Inputs, embedGateInputsPerMessageEmbed)
		}
		if w := testkit.GateWaitBehindTopic(rec, b); w != 0 {
			t.Errorf("batch %d waited %s behind Topic work; want none", b.Seq, w)
		}
	}
	if want := itemVectors + len(chunkIDs); len(rec.Batches) != want {
		t.Errorf("log holds %d batches; want %d: one per item embed (%d) and one per chunk embed (%d)",
			len(rec.Batches), want, itemVectors, len(chunkIDs))
	}

	// Both producers' stretches, and no other producer's: one item embed
	// stretch per queued row, one chunk stretch per chunk written.
	byProducer := gateStretchesByProducer(rec)
	if got := byProducer[embedgate.ProducerItemEmbed]; got != queuedEmbeds.Pending {
		t.Errorf("%d %s stretches; want %d, one per queued embed row", got, embedgate.ProducerItemEmbed, queuedEmbeds.Pending)
	}
	if got := byProducer[embedgate.ProducerChunk]; got != len(chunkIDs) {
		t.Errorf("%d %s stretches; want %d, one per chunk written", got, embedgate.ProducerChunk, len(chunkIDs))
	}
	for p, n := range byProducer {
		if p != embedgate.ProducerItemEmbed && p != embedgate.ProducerChunk {
			t.Errorf("%d stretches of producer %q in a backfill; want only %s and %s", n, p, embedgate.ProducerItemEmbed, embedgate.ProducerChunk)
		}
	}
	t.Logf("backfill: %d message batches for %d item embeds (%s) and %d chunk embeds (%s)",
		len(rec.Batches), itemVectors, embedgate.ProducerItemEmbed, len(chunkIDs), embedgate.ProducerChunk)

	// Query embeds and availability probes never pass the gate: a
	// semantic query (which embeds its text) and status (which probes
	// the embedder) on both surfaces leave the log as it was. The CLI
	// child carries the seam too (ServeHarness.Env), so a gated CLI
	// embed would land in the same file.
	ctx, cancel := context.WithTimeout(context.Background(), testkit.GatePollDeadline)
	defer cancel()
	query := testkit.SurfaceRequest{Text: testkit.ConceptQueryCostSurprise, Mode: string(coretype.RetrievalModeSemantic)}
	for _, run := range []struct {
		surface string
		query   func(context.Context, *testkit.ServeHarness, testkit.SurfaceRequest) (*core.Page, error)
	}{
		{testkit.StatusSurfaceMCP, testkit.RunMCP},
		{testkit.StatusSurfaceCLI, testkit.RunCLI},
	} {
		page, err := run.query(ctx, srv, query)
		if err != nil {
			t.Fatalf("%s semantic query: %v\n--- serve output ---\n%s", run.surface, err, srv.Output.String())
		}
		if len(page.Results) == 0 {
			t.Fatalf("%s semantic query returned no results; want the query embedded and ranked", run.surface)
		}
	}
	if _, err := testkit.RunMCPStatus(ctx, srv); err != nil {
		t.Fatalf("MCP status: %v\n--- serve output ---\n%s", err, srv.Output.String())
	}
	if _, err := testkit.RunCLIStatus(ctx, srv); err != nil {
		t.Fatalf("CLI status: %v\n--- serve output ---\n%s", err, srv.Output.String())
	}
	after, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("re-read the gate log: %v", err)
	}
	if !bytes.Equal(after, raw) {
		t.Errorf("queries and status changed the gate log (%d bytes before, %d after); want it unchanged. Added:\n%s",
			len(raw), len(after), strings.TrimPrefix(string(after), string(raw)))
	}
}

// TestEmbedGate_ServedUpgrade_ReembedBatchesAreMessageBatches: a served
// upgrade's re-embed loop passes the runtime's gate, one message batch
// per upgrade_reembed stretch, batched as without the gate.
func TestEmbedGate_ServedUpgrade_ReembedBatchesAreMessageBatches(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, oldModel)
	// More entries than one batch holds, so the loop runs several.
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, buildDurableProgressCorpus(durableProgressCorpusSize))
	if seed.EmbeddingCount <= upgrade.DefaultBatchSize {
		t.Fatalf("seeded %d entries; want more than one re-embed batch (%d)", seed.EmbeddingCount, upgrade.DefaultBatchSize)
	}
	testkit.WithConfigModel(t, dir, newModel)

	llama := testkit.StartFakeLlamaServer(t)
	logPath := embedGateLogPath(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         dir,
		ReadinessTimeout: reembedUpgradeReadinessTimeout,
		Env: []string{
			fake.EnvFakeModelID + "=" + newModel,
			fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedBeta),
			config.LLMEndpointEnvVar + "=" + llama.URL,
			embedgate.EnvLog + "=" + logPath,
		},
	})
	if err != nil {
		t.Fatalf("StartServe (post-swap): %v", err)
	}
	waitForUpgradeAbsent(t, srv, newModel)
	_, rec := waitEmbedGateLog(t, srv, logPath, "the re-embed loop's batches logged and its stretches ended", func(rec testkit.GateRecord) bool {
		return len(rec.Batches) > 0 && openGateStretches(rec) == 0
	})
	t.Logf("upgrade gate log: %s", embedGateLogSummary(rec))

	testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)

	// The seeded store queues no worker rows, so every stretch is the
	// loop's, each holding exactly the one batch it admitted.
	var reembed []embedgate.BatchRecord
	inStretch := map[uint64]bool{}
	for _, s := range rec.Stretches {
		if s.Producer != embedgate.ProducerUpgradeReembed {
			t.Errorf("stretch %d is of producer %q; want only %s stretches in an upgrade of a settled store", s.ID, s.Producer, embedgate.ProducerUpgradeReembed)
			continue
		}
		var held []embedgate.BatchRecord
		for _, b := range rec.Batches {
			if !b.Reached.Before(s.Start) && !b.Completed.After(s.End) {
				held = append(held, b)
				inStretch[b.Seq] = true
			}
		}
		if len(held) != 1 {
			t.Errorf("%s stretch %d holds %d batches; want exactly one", s.Producer, s.ID, len(held))
			continue
		}
		reembed = append(reembed, held[0])
	}
	for _, b := range rec.Batches {
		if !inStretch[b.Seq] {
			t.Errorf("batch %d lies in no %s stretch", b.Seq, embedgate.ProducerUpgradeReembed)
		}
	}

	// Message batches covering the corpus, each within the loop's bound
	// and batched as without the gate: full batches, then the remainder.
	sort.Slice(reembed, func(i, j int) bool { return reembed[i].Seq < reembed[j].Seq })
	if want := (seed.EmbeddingCount + upgrade.DefaultBatchSize - 1) / upgrade.DefaultBatchSize; len(reembed) != want {
		t.Errorf("%d re-embed batches; want %d for %d entries at %d per batch", len(reembed), want, seed.EmbeddingCount, upgrade.DefaultBatchSize)
	}
	covered := 0
	for i, b := range reembed {
		if b.Kind != embedgate.KindMessage {
			t.Errorf("re-embed batch %d is a %s batch; want %s", b.Seq, b.Kind, embedgate.KindMessage)
		}
		if b.Inputs <= 0 || b.Inputs > upgrade.MaxBatchSize {
			t.Errorf("re-embed batch %d holds %d inputs; want 1 to %d (the loop's batch bound)", b.Seq, b.Inputs, upgrade.MaxBatchSize)
		}
		if i < len(reembed)-1 && b.Inputs != upgrade.DefaultBatchSize {
			t.Errorf("re-embed batch %d (not the last) holds %d inputs; want a full batch of %d", b.Seq, b.Inputs, upgrade.DefaultBatchSize)
		}
		if w := testkit.GateWaitBehindTopic(rec, b); w != 0 {
			t.Errorf("re-embed batch %d waited %s behind Topic work; want none", b.Seq, w)
		}
		covered += b.Inputs
	}
	if covered != seed.EmbeddingCount {
		t.Errorf("re-embed batches cover %d entries; want the corpus's %d (items and chunk)", covered, seed.EmbeddingCount)
	}
}

// Hold Topic batch 2 until a real message stretch opens; batch 3 must then
// follow a message admission, with all five fairness checks over the full run.
func TestEmbedGate_ServedBackfill_AlternatesWithTopicWork(t *testing.T) {
	t.Parallel()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	h := testkit.Load(t, testkit.Options{
		JSONL:    &testkit.JSONLOptions{NoFile: true},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainNone},
	})
	requireNoServeWork(t, h.Store)
	if err := h.Store.ApplyPosterReport(t.Context(), testkit.JSONLPosterID(testkit.JSONLBotOne), testkit.JSONLBotOneName,
		testkit.JSONLBool(true), testkit.JSONLBool(false), testkit.ContractEpoch); err != nil {
		t.Fatalf("seed accepted Topic caller: %v", err)
	}
	connectors := testkit.ConnectorsSingleDisabled(filepath.Join(t.TempDir(), "source.jsonl"))
	connectors.Write(t, h.StateDir)
	visibility := testkit.VisibilityEnforced()
	visibility.Write(t, h.StateDir)
	cli, err := testkit.NewCLIOnlyHarness(h.StateDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	values := testkit.TopicItemStrings(testkit.TopicStoreBulkValues(2*testkit.GateTopicWorkInputs + testkit.TopicEmbedSingle))
	caller := testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))
	added, err := testkit.RunCLITopic(t.Context(), cli, topicAddReq(testkit.TopicStoreKeys[0].Written, values...), caller)
	if err != nil || added.Rejected() {
		t.Fatalf("queue Topic work: %v %s", err, added.ErrorText)
	}
	llama := testkit.StartFakeLlamaServer(t)
	logPath := embedGateLogPath(t)
	pause := testkit.NewTopicEmbedPause(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: h.StateDir, Env: append([]string{
		config.LLMEndpointEnvVar + "=" + llama.URL,
		embedgate.EnvLog + "=" + logPath,
	}, pause.Env...)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if t.Failed() {
			raw, err := os.ReadFile(logPath)
			t.Logf("Topic/message backfill gate record (read error: %v):\n%s", err, raw)
		}
	}()
	pause.Wait(t)
	_, held := waitEmbedGateLog(t, srv, logPath, "the first Topic batch completed before message ingestion", func(rec testkit.GateRecord) bool {
		return len(rec.Batches) > 0
	})
	if len(held.Batches) != 1 || held.Batches[0].Kind != embedgate.KindTopicWork ||
		held.Batches[0].Inputs != testkit.GateTopicWorkInputs || len(held.Stretches) != 0 {
		t.Fatalf("want only the first Topic batch before ingestion: %s", embedGateLogSummary(held))
	}

	h.JSONL.RewriteFixture(t, testkit.JSONLFixtureMain)
	h.JSONL.Clock.Advance(time.Minute) // Recover the initial missing-source cycle on the connector clock.
	if rep := h.JSONL.Cycle(t); rep.InstanceError != nil || rep.Aborted || rep.Gated || len(rep.ConversationErrors) != 0 {
		t.Fatalf("ingest message backfill: %+v", rep)
	}
	queued := countWork(t, h.Store, coretype.PendingEmbed)
	if queued.Pending+queued.InProgress == 0 {
		t.Fatal("message backfill was not queued while the Topic batch was held")
	}
	var witness testkit.GateStretch
	_, held = waitEmbedGateLog(t, srv, logPath, "an item embed stretch open while Topic batch 2 is held", func(rec testkit.GateRecord) bool {
		for _, stretch := range rec.Stretches {
			if stretch.Producer == embedgate.ProducerItemEmbed && !stretch.Start.IsZero() && stretch.Open() {
				witness = stretch
				return true
			}
		}
		return false
	})
	if len(held.Batches) != 1 {
		t.Fatalf("want only the first completed Topic batch before release: %s", embedGateLogSummary(held))
	}
	t.Logf("before Topic release: item stretch %d started %s; %s", witness.ID, witness.Start.Format(time.RFC3339Nano), embedGateLogSummary(held))
	pause.Release(t)
	testkit.WaitTopicEmbedded(t, h.StateDir)
	insp := testkit.OpenStateForInspection(t, h.StateDir)
	_, rec := waitEmbedGateBackfillSettled(t, srv, insp, logPath)
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	inputs, messages := 0, 0
	var topics []embedgate.BatchRecord
	for _, batch := range rec.Batches {
		if batch.Kind == embedgate.KindMessage {
			messages++
		}
		if batch.Kind != embedgate.KindTopicWork {
			continue
		}
		topics = append(topics, batch)
		inputs += batch.Inputs
	}
	wantInputs := []int{testkit.GateTopicWorkInputs, testkit.GateTopicWorkInputs, testkit.TopicEmbedSingle}
	if inputs != len(values) || len(topics) != len(wantInputs) || messages == 0 {
		t.Fatalf("want all Topic inputs in three batches and completed message work: %s", embedGateLogSummary(rec))
	}
	for i, batch := range topics {
		if batch.Inputs != wantInputs[i] {
			t.Errorf("Topic batch %d holds %d inputs; want %d", batch.Seq, batch.Inputs, wantInputs[i])
		}
	}
	for _, stretch := range rec.Stretches {
		if stretch.ID == witness.ID {
			witness.End = stretch.End
		}
	}
	heldTopic, nextTopic := topics[1], topics[2]
	if !heldTopic.Admitted.Before(witness.Start) || !witness.Start.Before(heldTopic.Completed) || !heldTopic.Completed.Before(witness.End) {
		t.Fatalf("item stretch %d [%s, %s] must overlap held Topic batch %d [%s, %s]", witness.ID,
			witness.Start.Format(time.RFC3339Nano), witness.End.Format(time.RFC3339Nano), heldTopic.Seq,
			heldTopic.Admitted.Format(time.RFC3339Nano), heldTopic.Completed.Format(time.RFC3339Nano))
	}
	// An open stretch need not have reached AdmitMessage yet; require the
	// intervening admission, not a positive recorded wait behind Topic work.
	var messageSeq uint64
	for _, batch := range rec.Batches {
		if batch.Kind == embedgate.KindMessage && heldTopic.Seq < batch.Seq && batch.Seq < nextTopic.Seq {
			messageSeq = batch.Seq
			break
		}
	}
	if messageSeq == 0 {
		t.Fatalf("no message admission between Topic batches %d and %d: %s", heldTopic.Seq, nextTopic.Seq, embedGateLogSummary(rec))
	}
	t.Logf("overlap witness: Topic %d admitted %s < item stretch %d started %s < Topic completed %s < stretch ended %s; admission sequence Topic %d < message %d < Topic %d; Topic inputs %v",
		heldTopic.Seq, heldTopic.Admitted.Format(time.RFC3339Nano), witness.ID, witness.Start.Format(time.RFC3339Nano),
		heldTopic.Completed.Format(time.RFC3339Nano), witness.End.Format(time.RFC3339Nano), heldTopic.Seq, messageSeq, nextTopic.Seq, wantInputs)
	t.Logf("Topic/message backfill gate log: %s", embedGateLogSummary(rec))
}

// embedGateLogPath is a test-owned path for serve's RECALL_EMBED_GATE_LOG
// file, named after the seam. Serve creates the file.
func embedGateLogPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), embedgate.EnvLog)
}

// countWork returns s's pending-work counts of kind, failing t on error.
func countWork(t *testing.T, s *store.Store, kind coretype.PendingKind) store.PendingCounts {
	t.Helper()
	c, err := s.CountPending(context.Background(), kind)
	if err != nil {
		t.Fatalf("count %s work: %v", kind, err)
	}
	return c
}

// waitEmbedGateBackfillSettled polls until serve has no work of any kind
// its workers drain (serveWorkKinds) left pending or claimed and, read
// after that, the gate log decodes with every stretch ended. It returns
// the log's bytes and record.
func waitEmbedGateBackfillSettled(t *testing.T, srv *testkit.ServeHarness, s *store.Store, logPath string) ([]byte, testkit.GateRecord) {
	t.Helper()
	return waitEmbedGateLog(t, srv, logPath, "serve's queues drained and every stretch ended", func(rec testkit.GateRecord) bool {
		return openGateStretches(rec) == 0
	}, func() string {
		for _, kind := range serveWorkKinds {
			if c := countWork(t, s, kind); c.Pending != 0 || c.InProgress != 0 {
				return fmt.Sprintf("%d pending and %d claimed %s rows", c.Pending, c.InProgress, kind)
			}
		}
		return ""
	})
}

// waitEmbedGateLog polls until each of busy (checked first, in order)
// reports nothing left to do and then the gate log at logPath decodes and
// satisfies cond, failing t at testkit.GatePollDeadline with what it
// waited for and the last thing missing. It returns the log's bytes and
// record.
func waitEmbedGateLog(t *testing.T, srv *testkit.ServeHarness, logPath, what string, cond func(testkit.GateRecord) bool, busy ...func() string) ([]byte, testkit.GateRecord) {
	t.Helper()
	deadline := time.Now().Add(testkit.GatePollDeadline)
	for {
		missing := ""
		for _, b := range busy {
			if missing = b(); missing != "" {
				break
			}
		}
		if missing == "" {
			raw, err := os.ReadFile(logPath)
			if err != nil {
				missing = err.Error()
			} else if rec, err := testkit.ReadGateLog(bytes.NewReader(raw)); err != nil {
				missing = err.Error()
			} else if !cond(rec) {
				missing = "the log does not show it yet: " + embedGateLogSummary(rec)
			} else {
				return raw, rec
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("embedder gate log: %s: not seen within %s (last: %s)\n--- serve output ---\n%s",
				what, testkit.GatePollDeadline, missing, srv.Output.String())
		}
		time.Sleep(embedGatePollInterval)
	}
}

// openGateStretches counts rec's stretches that have not ended.
func openGateStretches(rec testkit.GateRecord) int {
	n := 0
	for _, s := range rec.Stretches {
		if s.Open() {
			n++
		}
	}
	return n
}

// gateStretchesByProducer counts rec's stretches per producer.
func gateStretchesByProducer(rec testkit.GateRecord) map[embedgate.Producer]int {
	out := map[embedgate.Producer]int{}
	for _, s := range rec.Stretches {
		out[s.Producer]++
	}
	return out
}

// embedGateLogSummary renders rec for the log and for a failure: batches
// and inputs by kind, stretches by producer (and how many are open), and
// the largest gate wait and wait behind Topic work over all batches.
func embedGateLogSummary(rec testkit.GateRecord) string {
	batches := map[embedgate.Kind]int{}
	inputs := map[embedgate.Kind]int{}
	var maxWait, maxBehind time.Duration
	for _, b := range rec.Batches {
		batches[b.Kind]++
		inputs[b.Kind] += b.Inputs
		maxWait = max(maxWait, b.Admitted.Sub(b.Reached))
		maxBehind = max(maxBehind, testkit.GateWaitBehindTopic(rec, b))
	}
	var parts []string
	for _, k := range []embedgate.Kind{embedgate.KindMessage, embedgate.KindTopicWork, embedgate.KindBacklog} {
		parts = append(parts, fmt.Sprintf("%s batches %d (inputs %d)", k, batches[k], inputs[k]))
	}
	byProducer := gateStretchesByProducer(rec)
	producers := make([]string, 0, len(byProducer))
	for p := range byProducer {
		producers = append(producers, string(p))
	}
	sort.Strings(producers)
	for _, p := range producers {
		parts = append(parts, fmt.Sprintf("%s stretches %d", p, byProducer[embedgate.Producer(p)]))
	}
	parts = append(parts,
		fmt.Sprintf("open stretches %d", openGateStretches(rec)),
		fmt.Sprintf("max gate wait %s", maxWait),
		fmt.Sprintf("max wait behind Topic work %s", maxBehind))
	return strings.Join(parts, "; ")
}
