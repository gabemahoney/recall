package acceptance

// SR-8 failure-matrix row: chunker down (E14 Task 3, t3.o7w.kh.hh.k7).
//
// Contract (from the ticket / SR-8 aggregator):
//
//   - Query path OPERATIONAL and all four query modes succeed while the
//     chunker is down — SR-8 evaluates chunker/tail independently on the
//     ingest path only (D5).
//   - Ingest path NOT_OPERATIONAL with availability.ReasonChunkerDown
//     across all three surfaces; parity honoured (byte-identical reason).
//   - Events accepted during the outage remain in the pending-work queue
//     (durable enqueue per SR-1.7, nothing dropped) — proven by a
//     store-side count that no chunk row is lost between enqueue and
//     the count re-read.
//   - After restore, the chunker signal clears from the SR-8 status
//     (ingest reason is no longer ReasonChunkerDown) AND the
//     pending-chunk queue drains within a bounded deadline. The full
//     ingest=operational transition additionally requires a live Slack
//     tail (E13's TailConnected + GapRepairComplete composite), which
//     the subprocess-mode harness intentionally does not wire — task #4
//     covers the tail-recovery half of the ingest lifecycle. Here the
//     property under test is chunker RECOVERY on the SR-8 side, plus
//     the queue-drain property; the tail's contribution to ingest.state
//     is out of scope.
//
// The scenario runs a `recall serve` subprocess with the FAKE embedder
// tier (so the embedder probe reports up in-process without a network
// dependency) and a FakeLlamaServer that STARTS SetHealthy(false) so
// the chunker probe genuinely fails end-to-end. The test opens a
// second SQLite handle against the same state directory (WAL journal
// mode makes cross-process reads/writes safe) to enqueue and count
// pending-chunk rows without waiting for a Slack tail.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// chunkerDownQueryText is the ranked-mode text payload. Content is
// irrelevant to this row — the query path is operational and the
// modes succeed on the empty state — but a constant here keeps the
// mode table self-describing.
const chunkerDownQueryText = "hello"

// chunkerDownDrainDeadline bounds the post-restore drain wait. The
// chunk worker polls every worker.DefaultPollInterval (250ms), so a
// handful of no-op rows drain well within one second; 30s is generous
// enough to keep -race noise from flaking the assertion.
const chunkerDownDrainDeadline = 30 * time.Second

// chunkerDownDurableEnqueueN is the number of PendingChunk rows the
// test enqueues to prove durability. Chosen small enough that every
// row committing is a strong signal, large enough that a "silently
// drop half" regression would surface.
const chunkerDownDurableEnqueueN = 5

// TestStatus_ChunkerDown_Row exercises the whole SR-8 row: status
// parity across surfaces, per-mode query success, durable enqueue on
// the pending-work queue, and drain-plus-status-transition on restore.
func TestStatus_ChunkerDown_Row(t *testing.T) {
	llama := testkit.StartFakeLlamaServer(t)
	llama.SetHealthy(false)

	// Fake embedder tier: startStatusHarness's sanitisedServeEnv default
	// primes RECALL_EMBEDDER=fake plus RECALL_FAKE_CONCEPT_TABLE, so the
	// embedder probe returns up in-process without touching TEI. We only
	// override RECALL_LLM_ENDPOINT — the chunker probe hits the fake
	// llama /health and reports down because SetHealthy(false).
	h := startStatusHarness(t, []string{
		config.LLMEndpointEnvVar + "=" + llama.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// (1) Status parity — query operational, ingest down w/ ReasonChunkerDown.
	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}
	for _, surface := range []string{
		testkit.StatusSurfaceCLI,
		testkit.StatusSurfaceREST,
		testkit.StatusSurfaceMCP,
	} {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing", surface)
		}
		if s.Query.State != availability.StateOperational {
			t.Errorf("surface %q: query state = %q; want %q (D5: chunker gates ingest only)",
				surface, s.Query.State, availability.StateOperational)
		}
		if s.Query.Reason != "" {
			t.Errorf("surface %q: query reason = %q; want empty on operational path",
				surface, s.Query.Reason)
		}
		if s.Ingest.State != availability.StateNotOperational {
			t.Errorf("surface %q: ingest state = %q; want %q",
				surface, s.Ingest.State, availability.StateNotOperational)
		}
		if s.Ingest.Reason != availability.ReasonChunkerDown {
			t.Errorf("surface %q: ingest reason = %q; want %q",
				surface, s.Ingest.Reason, availability.ReasonChunkerDown)
		}
	}

	// (2) All four query modes succeed on every surface — chunker is an
	// ingest-only signal, so browse/lexical/semantic/hybrid must ALL
	// return a decoded page (empty or not — success is the property).
	modes := []struct {
		name string
		req  testkit.SurfaceRequest
	}{
		{"browse", testkit.SurfaceRequest{Mode: "browse"}},
		{"lexical", testkit.SurfaceRequest{Text: chunkerDownQueryText, Mode: "lexical"}},
		{"semantic", testkit.SurfaceRequest{Text: chunkerDownQueryText, Mode: "semantic"}},
		{"hybrid", testkit.SurfaceRequest{Text: chunkerDownQueryText, Mode: "hybrid"}},
	}
	for _, m := range modes {
		m := m
		t.Run("cli_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			if _, err := testkit.RunCLI(runCtx, h, m.req); err != nil {
				t.Fatalf("CLI %s failed while chunker down (query path should be operational): %v",
					m.name, err)
			}
		})
		t.Run("rest_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			if _, err := testkit.RunREST(runCtx, h, m.req); err != nil {
				t.Fatalf("REST %s failed while chunker down: %v", m.name, err)
			}
		})
		t.Run("mcp_"+m.name, func(t *testing.T) {
			runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer runCancel()
			if _, err := testkit.RunMCP(runCtx, h, m.req); err != nil {
				t.Fatalf("MCP %s failed while chunker down: %v", m.name, err)
			}
		})
	}

	// (3) Durable-enqueue proof. Open a second SQLite handle against the
	// same state dir (WAL journal mode → cross-process safe) and enqueue
	// N chunk rows. Count all rows of kind=chunk regardless of status
	// (pending + in_progress + done + failed) — the durability property
	// is "nothing dropped", not "no worker touched them yet".
	testStore, err := store.Open(h.StateDir)
	if err != nil {
		t.Fatalf("open test-side store: %v", err)
	}
	t.Cleanup(func() { _ = testStore.Close() })

	before, err := testStore.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("count pending chunk (baseline): %v", err)
	}
	baselineTotal := totalPendingRows(before)

	for i := 0; i < chunkerDownDurableEnqueueN; i++ {
		if err := testStore.EnqueuePending(ctx, store.PendingWork{
			Kind:        coretype.PendingChunk,
			PayloadJSON: chunkerDownPayloadJSON(i),
		}); err != nil {
			t.Fatalf("EnqueuePending row %d while chunker down: %v", i, err)
		}
	}

	afterEnqueue, err := testStore.CountPending(ctx, coretype.PendingChunk)
	if err != nil {
		t.Fatalf("count pending chunk (post-enqueue): %v", err)
	}
	postEnqueueTotal := totalPendingRows(afterEnqueue)
	if delta := postEnqueueTotal - baselineTotal; delta < chunkerDownDurableEnqueueN {
		t.Fatalf("durable enqueue lost rows: baseline total=%d post-enqueue total=%d delta=%d want>=%d",
			baselineTotal, postEnqueueTotal, delta, chunkerDownDurableEnqueueN)
	}

	// (4) Restore + drain + status transition. Flip the fake healthy so
	// the chunker probe returns up on the next Status fan-out; poll
	// status until ingest is operational under a bounded deadline; then
	// poll the pending count until Pending==0 (queue drain).
	llama.SetHealthy(true)

	pollCtx, pollCancel := context.WithTimeout(ctx, chunkerDownDrainDeadline)
	defer pollCancel()

	// Status transition: the chunker signal clears — ingest.reason is
	// no longer ReasonChunkerDown. Full ingest=operational requires a
	// live Slack tail (task #4); this subprocess-mode test only proves
	// the chunker probe recovered.
	if err := pollUntilChunkerSignalCleared(pollCtx, h); err != nil {
		t.Fatalf("post-restore ingest reason still names the chunker: %v\n--- serve output ---\n%s",
			err, h.Output.String())
	}

	// Queue drain: no pending-chunk rows remain. The chunk worker
	// consumes each row: LookupItemByExternalID returns ErrNotFound for
	// our synthetic payloads, and processRow completes the row as a
	// no-op (matches the deleted-item path in worker/chunk.go). The
	// exact per-row terminal status (done vs failed) is not asserted —
	// the ticket asks for "queue drains", i.e. no row stays 'pending'.
	if err := pollUntilChunkQueueDrained(pollCtx, testStore); err != nil {
		t.Fatalf("post-restore chunk queue did not drain: %v", err)
	}
}

// totalPendingRows returns the count-of-all-statuses total for a
// PendingCounts snapshot. Used for the durability delta so a
// concurrently-running chunk worker draining rows out of 'pending'
// while the test is counting does not race-flake the assertion.
func totalPendingRows(c store.PendingCounts) int {
	return c.Pending + c.InProgress + c.Done + c.Failed
}

// chunkerDownPayloadJSON returns a well-formed but item-referentially
// unmatched PendingChunk payload. The chunk worker unmarshals the
// two-field shape and then calls LookupItemByExternalID, which
// returns ErrNotFound for the synthetic (source, external_id) tuple —
// the deleted-item no-op path in worker/chunk.go::processRow. That
// path returns nil, so the row is completed as a no-op WITHOUT
// invoking the Resolver (which would call the fake llama-server).
// This keeps the drain assertion independent of the LLM's actual
// call-time behaviour (SetHealthy toggles /health only).
func chunkerDownPayloadJSON(i int) string {
	// Inline JSON so the helper stays literal-free of encoded escapes.
	// The i-suffixed external_id keeps each row unique so the store
	// does not treat them as a single deduplicated payload.
	return `{"source":"testkit-chunker-down","external_id":"` +
		chunkerDownExternalIDPrefix + itoa(i) + `"}`
}

// chunkerDownExternalIDPrefix is the synthetic (never-inserted)
// external-ID prefix. A row referencing an item that does not exist
// in the store is drained by the chunk worker as a no-op — see
// chunkerDownPayloadJSON.
const chunkerDownExternalIDPrefix = "recall-testkit-chunker-down-"

// itoa avoids importing strconv for this one call site (keeps the
// acceptance file's import surface small).
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// pollUntilChunkerSignalCleared polls the CLI status surface until
// availability.Status.Ingest.Reason no longer equals
// ReasonChunkerDown, or the context deadline elapses. The CLI is the
// polling probe because its subprocess overhead is the highest of
// the three — if CLI sees the transition, REST and MCP have too.
//
// Full ingest=operational would additionally require the tail to be
// up; the tail is intentionally not wired in this subprocess harness
// (task #4 owns tail-recovery). Once the chunker recovers, D5's
// aggregator falls through to the tail's contribution — the reason
// text CHANGES away from the chunker constant, which is the signal
// this poller watches for.
func pollUntilChunkerSignalCleared(ctx context.Context, h *testkit.ServeHarness) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		s, err := testkit.RunCLIStatus(callCtx, h)
		cancel()
		if err == nil && s.Ingest.Reason != availability.ReasonChunkerDown {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// pollUntilChunkQueueDrained polls until CountPending shows zero
// rows still in 'pending' state for kind=chunk. Rows may complete or
// (in future revisions) fail; both are drained-from-the-queue outcomes.
// A row stuck in in_progress past the deadline would be a chunk-worker
// bug the test surfaces as a deadline error.
func pollUntilChunkQueueDrained(ctx context.Context, s *store.Store) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		c, err := s.CountPending(ctx, coretype.PendingChunk)
		if err == nil && c.Pending == 0 && c.InProgress == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
