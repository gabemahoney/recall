package serve_test

// Scope: serve.OpenRuntime hands its logSink to the chunk and summary
// workers it starts (b.pg9), so their row failure lines reach the sink
// recall serve passes (its stderr) while the workers run. One malformed
// row of each kind is enough to make each worker write a line. What the
// workers log, and when, is pinned in internal/worker (retry_test.go).
// The runtime's own startup warnings to the same sink are not covered
// here.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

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
