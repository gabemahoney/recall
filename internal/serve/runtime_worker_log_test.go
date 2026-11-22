package serve_test

// Scope: semantic-off runtime worker selection through durable outcomes and
// sidecar request counts, plus logSink forwarding to the chunk and summary
// workers it starts, so their row failure lines reach the sink
// recall serve passes (its stderr) while the workers run. One malformed
// row of each kind is enough to make each worker write a line. What the
// workers log, and when, is pinned in internal/worker (retry_test.go).
// The runtime's own startup warnings to the same sink are not covered
// here.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Serial because this in-process runtime sets its hermetic sidecar environment.
// Positive propagation and Topic maintenance outcomes bound the observation;
// joined shutdown ends it, without a timed negative window.
func TestOpenRuntime_SemanticOffWorkerSplit(t *testing.T) {
	dir := t.TempDir()
	h := testkit.Load(t, testkit.Options{StateDir: dir, JSONL: &testkit.JSONLOptions{}})
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	testkit.SeedUpgradeCorpus(t, dir, ct, testkit.UpgradeFakeModelIDAlpha, testkit.DefaultUpgradeCorpusItems())
	testkit.SeedTopicBackgroundWork(t, dir)
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testkit.RecordTopicTx(t, s)
	rtpSeed(t, s, false)
	before := map[coretype.PendingKind]store.PendingCounts{}
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingSummary, coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		before[kind], err = s.CountPending(t.Context(), kind)
		if err != nil || before[kind].Pending == 0 {
			t.Fatalf("premise %s: %+v %v", kind, before[kind], err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	testkit.SetClosedSidecarEnv(t)
	tei, llama := testkit.StartFakeTEIServer(t), testkit.StartFakeLlamaServer(t)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierTEI)
	t.Setenv(config.TEIEndpointEnvVar, tei.URL)
	t.Setenv(config.LLMEndpointEnvVar, llama.URL)
	sink := &lockedBuffer{}
	rt, err := serve.OpenRuntime(t.Context(), dir, sink, serve.WithSemanticSearch(false))
	if err != nil {
		t.Fatal(err)
	}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	rec := testkit.RecordTopicTx(t, rt.Store)
	if err := rt.StartTopicBackground(t.Context(), startup.Decision{}, sink); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicCondition(t, "edit and delete propagation completed", func() (bool, string) {
		edit, err := rt.Store.LookupItemByExternalID(t.Context(), testkit.JSONLInstance, testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgEdited))
		if err != nil {
			t.Fatal(err)
		}
		_, delErr := rt.Store.LookupItemByExternalID(t.Context(), testkit.JSONLInstance, testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgDeleted))
		if delErr != nil && !errors.Is(delErr, store.ErrNotFound) {
			t.Fatal(delErr)
		}
		done := true
		for _, kind := range []coretype.PendingKind{coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
			n, err := rt.Store.CountPending(t.Context(), kind)
			if err != nil {
				t.Fatal(err)
			}
			done = done && n == (store.PendingCounts{Done: before[kind].Pending})
		}
		return done && edit.Text == testkit.JSONLTextEditedFinal && errors.Is(delErr, store.ErrNotFound), fmt.Sprintf("edit=%q delete=%v propagation done=%v", edit.Text, delErr, done)
	})
	rtcWaitNoStaging(t, dir)
	testkit.WaitTopicCleanupDone(t, dir)
	rtpDone(t, rt.Store)
	// Close joins even the allowed workers before any final negative assertion.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingSummary} {
		n, err := s.CountPending(t.Context(), kind)
		if err != nil {
			t.Fatal(err)
		}
		if n.Pending < before[kind].Pending || n.InProgress != 0 || n.Done != 0 || n.Failed != 0 {
			t.Errorf("off consumed %s: before=%+v after=%+v", kind, before[kind], n)
		}
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		n, err := s.CountPending(t.Context(), kind)
		if err != nil || n != (store.PendingCounts{Done: before[kind].Pending}) {
			t.Errorf("propagation %s: %+v %v", kind, n, err)
		}
	}
	if n := testkit.TopicEmbeddingCounts(t, dir); n.Pending != 1 || n.Failed != 0 {
		t.Errorf("Topic work consumed: %+v", n)
	}
	if model := testkit.TopicCurrentModel(t, dir); model != testkit.UpgradeFakeModelIDBeta {
		t.Errorf("Topic model changed: %q", model)
	}
	if n := testkit.TopicVectorCount(t, dir, testkit.UpgradeFakeModelIDAlpha); n != 0 {
		t.Errorf("obsolete vectors not reclaimed: %d", n)
	}
	if rtcBatches(rec) == 0 || len(rtpPasses(rec.Records())) == 0 {
		t.Fatal("cleanup and passes did not both commit")
	}
	if !hasLine(sink.String(), rtcSweepPrefix+"1", rtcSweepSuffix) {
		t.Fatalf("expired lease was not swept: %s", sink.String())
	}
	for _, tx := range rec.Records() {
		if tx.Kind == store.TopicTxEmbeddingState || tx.Kind == store.TopicTxWorker || tx.Kind == store.TopicTxWorkerSelection || tx.Kind == store.TopicTxPhaseCheck || tx.Kind == store.TopicTxPhaseEnd {
			t.Errorf("forbidden Topic work: %+v", tx)
		}
	}
	testkit.CheckTopicConsistency(t, dir)
	if tei.Requests() != 0 || llama.Requests() != 0 {
		t.Fatalf("off sidecar requests: TEI=%d LLM=%d", tei.Requests(), llama.Requests())
	}
}

// TestOpenRuntime_ChunkAndSummaryWorkersLogToTheLogSink seeds a state
// directory with a pending_chunk and a pending_summary row whose
// payloads do not decode, opens the runtime over it with a buffer as
// the log sink, and waits for each worker's malformed-payload line in
// that buffer. The embedder is the fake tier and the chunker a fake
// llama-server, so nothing dials a real sidecar. It calls t.Setenv, so
// it does not run in parallel.
func TestOpenRuntime_ChunkAndSummaryWorkersLogToTheLogSink(t *testing.T) {
	path, err := testkit.EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatalf("EnsureFakeConceptTablePath: %v", err)
	}
	// Both sidecar endpoints pinned closed first, then the chunker's
	// pointed at the fake: TEI never falls back to the production default.
	testkit.SetClosedSidecarEnv(t)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, path)
	t.Setenv(config.LLMEndpointEnvVar, testkit.StartFakeLlamaServer(t).URL)

	ctx := context.Background()
	stateDir := t.TempDir()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	// Startup routing sets the active model before serve's workers run;
	// the chunk worker claims nothing without it.
	if err := s.SetActiveModelID(ctx, fake.ModelID); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingSummary} {
		if err := s.EnqueuePending(ctx, store.PendingWork{Kind: kind, PayloadJSON: "not a payload"}); err != nil {
			t.Fatalf("EnqueuePending(%s): %v", kind, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}

	sink := &lockedBuffer{}
	rt, err := serve.OpenRuntime(ctx, stateDir, sink)
	if err != nil {
		t.Fatalf("OpenRuntime: %v", err)
	}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})

	want := []string{
		"recall chunk worker: row ",
		"recall summary worker: row ",
	}
	deadline := time.Now().Add(time.Minute)
	for {
		out := sink.String()
		missing := ""
		for _, prefix := range want {
			if !hasLine(out, prefix, ": malformed payload, marked failed") {
				missing = prefix
				break
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("log sink has no %q malformed-payload line after a minute; sink:\n%s", missing, out)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// hasLine reports whether out has a line that starts with prefix and
// ends with suffix.
func hasLine(out, prefix, suffix string) bool {
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, prefix) && strings.HasSuffix(line, suffix) {
			return true
		}
	}
	return false
}
