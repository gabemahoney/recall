package testkit_test

// Unit-level checks that each fault control flips its probe result.
// Race-clean under concurrent flip + polling (go test -race).
//
// Coverage:
//
//   - FakeTEIServer.SetHealthy flips ProbeEmbedder up/down.
//   - FakeTEIServer.SetHang blocks longer than DefaultProbeTimeout
//     without wedging /embed.
//   - FakeTEIServer.SetEmbedOutage: on, /embed answers a 5xx the
//     production TEI client classifies as unreachable (never rejected
//     input) while /info stays up; off, vectors again; EmbedRequests
//     counts refused and answered requests alike. SetHealthy(false)
//     alone leaves /embed answering.
//   - FakeLlamaServer.SetHealthy flips ProbeChunker up/down.
//   - FakeLlamaServer.SetHang blocks longer than DefaultProbeTimeout.
//   - FakeLlamaServer /completion: answers the boundary-decision and
//     summary schemas through the production llm client in
//     llama-server's wire shape, deterministically; rejects a non-POST
//     (405) and a bad body, empty prompt, missing or unknown schema
//     (400) in llama-server's error envelope; ignores SetHealthy and
//     SetHang; Completions counts only answered requests.
//   - FakeTail.SetConnected / SetGapRepairComplete flip ProbeTail.
//   - SeedUpgradeState round-trips through the availability reader.
//   - DBFault.SetDown flips ProbeDB up/down while other probes still
//     answer.
//   - Concurrent flip + Status polling is race-clean.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/store"
)

// probeCtx returns a context bounded well above DefaultProbeTimeout so
// a hung probe surfaces via the per-probe budget, not the caller's
// context deadline.
func probeCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func TestFakeTEIServer_SetHealthy_FlipsProbeEmbedder(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	p := &availability.Probes{Embedder: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	if got := p.ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("healthy default: ProbeEmbedder = %+v; want up", got)
	}
	f.SetHealthy(false)
	if got := p.ProbeEmbedder(ctx); got.Up || got.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("after SetHealthy(false): ProbeEmbedder = %+v; want down/%q", got, availability.ReasonEmbedderDown)
	}
	f.SetHealthy(true)
	if got := p.ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("after SetHealthy(true): ProbeEmbedder = %+v; want up", got)
	}
}

func TestFakeTEIServer_SetHang_ExceedsProbeTimeout_ButEmbedStillWorks(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	f.SetHang(true)
	defer f.SetHang(false)

	p := &availability.Probes{Embedder: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	start := time.Now()
	got := p.ProbeEmbedder(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatalf("hung TEI: ProbeEmbedder = %+v; want down", got)
	}
	if elapsed < availability.DefaultProbeTimeout {
		t.Fatalf("hang mode returned in %s; want >= DefaultProbeTimeout=%s", elapsed, availability.DefaultProbeTimeout)
	}

	// /embed must still answer while /info is hanging — the hang is
	// scoped to the health endpoint.
	body, _ := json.Marshal(map[string]any{"inputs": []string{"hello"}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.URL+"/embed", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build /embed request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /embed while /info hung: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /embed while /info hung: status = %d; want 200", resp.StatusCode)
	}
	// The probe above is not an embed request; the POST is.
	if got := f.EmbedRequests(); got != 1 {
		t.Errorf("EmbedRequests = %d after one POST /embed and one /info probe; want 1", got)
	}
}

// teiClient is the production TEI client pointed at f.
func teiClient(t *testing.T, f *testkit.FakeTEIServer) *tei.Client {
	t.Helper()
	c, err := tei.New(tei.Options{BaseURL: f.URL})
	if err != nil {
		t.Fatalf("tei.New(%s): %v", f.URL, err)
	}
	return c
}

// embedInputs is what the /embed tests send.
var embedInputs = []string{"alpha bravo", "charlie delta"}

// assertEmbedAnswers embeds embedInputs through c and fails t unless one
// vector of the store's dimension comes back per input.
func assertEmbedAnswers(t *testing.T, ctx context.Context, c *tei.Client, when string) {
	t.Helper()
	vecs, err := c.Embed(ctx, embedInputs)
	if err != nil {
		t.Fatalf("%s: Embed: %v; want vectors", when, err)
	}
	if len(vecs) != len(embedInputs) {
		t.Fatalf("%s: Embed returned %d vectors for %d inputs", when, len(vecs), len(embedInputs))
	}
	for i, v := range vecs {
		if len(v) != store.EmbeddingDim {
			t.Fatalf("%s: vector %d has dimension %d; want %d", when, i, len(v), store.EmbeddingDim)
		}
	}
}

func TestFakeTEIServer_SetEmbedOutage_FailsEmbedUntilCleared(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	c := teiClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	assertEmbedAnswers(t, ctx, c, "default")

	f.SetEmbedOutage(true)
	_, err := c.Embed(ctx, embedInputs)
	if !core.IsBackendUnreachable(err) || core.IsBackendRejectedInput(err) {
		t.Fatalf("Embed during the outage: err = %v; want a backend-unreachable error, not rejected input", err)
	}
	body, _ := json.Marshal(map[string]any{"inputs": embedInputs})
	resp, err := http.Post(f.URL+"/embed", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /embed during the outage: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode < http.StatusInternalServerError {
		t.Fatalf("POST /embed during the outage: status %d; want a 5xx", resp.StatusCode)
	}
	// The outage leaves the health switch alone.
	if got := (&availability.Probes{Embedder: f.HealthChecker()}).ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("ProbeEmbedder during the embed outage alone = %+v; want up", got)
	}

	f.SetEmbedOutage(false)
	assertEmbedAnswers(t, ctx, c, "after the outage cleared")

	// One answered, two refused, one answered; the /info probe is not counted.
	if got := f.EmbedRequests(); got != 4 {
		t.Fatalf("EmbedRequests = %d; want 4", got)
	}
}

func TestFakeTEIServer_SetHealthyFalse_LeavesEmbedAnswering(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	f.SetHealthy(false)
	ctx, cancel := probeCtx(t)
	defer cancel()

	assertEmbedAnswers(t, ctx, teiClient(t, f), "health switch off")
	if got := f.EmbedRequests(); got != 1 {
		t.Fatalf("EmbedRequests = %d; want 1", got)
	}
}

func TestFakeLlamaServer_SetHealthy_FlipsProbeChunker(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	p := &availability.Probes{Chunker: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	if got := p.ProbeChunker(ctx); !got.Up {
		t.Fatalf("healthy default: ProbeChunker = %+v; want up", got)
	}
	f.SetHealthy(false)
	if got := p.ProbeChunker(ctx); got.Up || got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("after SetHealthy(false): ProbeChunker = %+v; want down/%q", got, availability.ReasonChunkerDown)
	}
}

func TestFakeLlamaServer_SetHang_ExceedsProbeTimeout(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	f.SetHang(true)
	defer f.SetHang(false)

	p := &availability.Probes{Chunker: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	start := time.Now()
	got := p.ProbeChunker(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatalf("hung llama-server: ProbeChunker = %+v; want down", got)
	}
	if elapsed < availability.DefaultProbeTimeout {
		t.Fatalf("hang returned in %s; want >= DefaultProbeTimeout=%s", elapsed, availability.DefaultProbeTimeout)
	}
}

// decisionsSchema and summarySchema have the shape of the chunker's
// boundary-batch and topic-summary schemas (internal/worker), which
// the fake dispatches on.
func decisionsSchema(n int) map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"decisions": map[string]any{
				"type": "array", "minItems": n, "maxItems": n,
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"index": map[string]any{"type": "integer", "minimum": 1, "maximum": n},
						"split": map[string]any{"type": "boolean"},
					},
					"required": []string{"index", "split"},
				},
			},
		},
		"required": []string{"decisions"},
	}
}

func summarySchema() map[string]any {
	return map[string]any{
		"type":       "object",
		"properties": map[string]any{"summary": map[string]any{"type": "string"}},
		"required":   []string{"summary"},
	}
}

// completionClient is the production llama-server client pointed at f.
func completionClient(t *testing.T, f *testkit.FakeLlamaServer) *llm.HTTPClient {
	t.Helper()
	c, err := llm.New(llm.Options{BaseURL: f.URL})
	if err != nil {
		t.Fatalf("llm.New(%s): %v", f.URL, err)
	}
	return c
}

type decisionsAnswer struct {
	Decisions []struct {
		Index int  `json:"index"`
		Split bool `json:"split"`
	} `json:"decisions"`
}

type summaryAnswer struct {
	Summary string `json:"summary"`
}

func TestFakeLlamaServer_Completion_AnswersWorkerSchemas(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	c := completionClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	var d decisionsAnswer
	if err := c.Complete(ctx, llm.CompletionRequest{Prompt: "boundary batch prompt", Schema: decisionsSchema(3)}, &d); err != nil {
		t.Fatalf("Complete(decisions): %v", err)
	}
	if len(d.Decisions) != 3 {
		t.Fatalf("decisions = %+v; want exactly minItems (3)", d.Decisions)
	}
	for i, dec := range d.Decisions {
		if dec.Index != i+1 || !dec.Split {
			t.Fatalf("decision %d = %+v; want index %d, split true", i, dec, i+1)
		}
	}

	prompt := "summarise the alpha bravo charlie exchange"
	var s1, s2, other summaryAnswer
	for _, call := range []struct {
		prompt string
		dst    *summaryAnswer
	}{{prompt, &s1}, {prompt, &s2}, {"summarise the delta echo foxtrot exchange", &other}} {
		if err := c.Complete(ctx, llm.CompletionRequest{Prompt: call.prompt, Schema: summarySchema()}, call.dst); err != nil {
			t.Fatalf("Complete(summary, %q): %v", call.prompt, err)
		}
	}
	if s1.Summary == "" || strings.ContainsAny(s1.Summary, "\r\n") {
		t.Fatalf("summary %q; want a non-empty single line", s1.Summary)
	}
	if s1 != s2 {
		t.Fatalf("one prompt, two summaries: %q vs %q", s1.Summary, s2.Summary)
	}
	if other == s1 {
		t.Fatalf("different prompts gave the same summary %q; it must derive from the prompt", s1.Summary)
	}
	if got := f.Completions(); got != 4 {
		t.Fatalf("Completions() = %d; want 4", got)
	}
}

func TestFakeLlamaServer_Completion_WireShape(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	body, _ := json.Marshal(map[string]any{"prompt": "p", "json_schema": decisionsSchema(2), "n_predict": 64})
	resp, err := http.Post(f.URL+"/completion", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /completion: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("status %d, content type %q; want 200 application/json", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var wire struct {
		Content    *string `json:"content"`
		Stop       bool    `json:"stop"`
		StoppedEOS bool    `json:"stopped_eos"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if wire.Content == nil || !wire.Stop || !wire.StoppedEOS {
		t.Fatalf("response %+v; want a content string with stop and stopped_eos true", wire)
	}
	var d decisionsAnswer
	if err := json.Unmarshal([]byte(*wire.Content), &d); err != nil || len(d.Decisions) != 2 {
		t.Fatalf("content %q is not two decisions as a JSON string (err %v)", *wire.Content, err)
	}
}

func TestFakeLlamaServer_Completion_RejectsBadRequests(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	cases := []struct {
		name   string
		method string
		body   string
		want   int
	}{
		{"GET", http.MethodGet, "", http.StatusMethodNotAllowed},
		{"PUT", http.MethodPut, `{"prompt":"p","json_schema":{}}`, http.StatusMethodNotAllowed},
		{"undecodable body", http.MethodPost, `{"prompt":`, http.StatusBadRequest},
		{"empty prompt", http.MethodPost, `{"prompt":"","json_schema":{"properties":{"summary":{"type":"string"}}}}`, http.StatusBadRequest},
		{"missing json_schema", http.MethodPost, `{"prompt":"p"}`, http.StatusBadRequest},
		{"null json_schema", http.MethodPost, `{"prompt":"p","json_schema":null}`, http.StatusBadRequest},
		{"schema with neither property", http.MethodPost, `{"prompt":"p","json_schema":{"properties":{"other":{"type":"string"}}}}`, http.StatusBadRequest},
		{"decisions schema without a count", http.MethodPost, `{"prompt":"p","json_schema":{"properties":{"decisions":{"type":"array"}}}}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, f.URL+"/completion", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("%s /completion: %v", tc.method, err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status %d; want %d", resp.StatusCode, tc.want)
			}
			if tc.want == http.StatusMethodNotAllowed && resp.Header.Get("Allow") != http.MethodPost {
				t.Fatalf("Allow header %q; want POST", resp.Header.Get("Allow"))
			}
			var env struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&env); err != nil || env.Error.Message == "" {
				t.Fatalf("body is not llama-server's error envelope with a message (err %v)", err)
			}
		})
	}
	if got := f.Completions(); got != 0 {
		t.Fatalf("Completions() = %d after only rejected requests; want 0", got)
	}

	// The production client sees a rejection, not a malformed answer.
	err := completionClient(t, f).Complete(context.Background(), llm.CompletionRequest{
		Prompt: "p", Schema: map[string]any{"properties": map[string]any{"other": map[string]any{}}},
	}, &summaryAnswer{})
	if !llm.IsBackendRejectedRequest(err) {
		t.Fatalf("client error for an unknown schema = %v; want a backend-rejected-request error", err)
	}
}

func TestFakeLlamaServer_Completion_IgnoresHealthFaults(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	f.SetHealthy(false)
	f.SetHang(true)
	defer f.SetHang(false)
	c := completionClient(t, f)

	// Well under the hang's safety bound: a hung /completion would miss it.
	ctx, cancel := context.WithTimeout(context.Background(), availability.DefaultProbeTimeout)
	defer cancel()
	var s summaryAnswer
	if err := c.Complete(ctx, llm.CompletionRequest{Prompt: "still answering", Schema: summarySchema()}, &s); err != nil {
		t.Fatalf("Complete while /health is down and hung: %v", err)
	}
	if f.Completions() != 1 {
		t.Fatalf("Completions() = %d; want 1", f.Completions())
	}
	// The faults still hold on /health.
	hctx, hcancel := probeCtx(t)
	defer hcancel()
	if got := (&availability.Probes{Chunker: f.HealthChecker()}).ProbeChunker(hctx); got.Up {
		t.Fatalf("ProbeChunker = %+v while down and hung; want down", got)
	}
}

func TestFakeTail_SettersFlipProbeTail(t *testing.T) {
	t.Parallel()
	tail := testkit.NewFakeTail()
	p := &availability.Probes{Tail: tail}
	ctx, cancel := probeCtx(t)
	defer cancel()

	// Zero value: both signals false → down.
	if got := p.ProbeTail(ctx); got.Up {
		t.Fatalf("initial: ProbeTail = %+v; want down", got)
	}
	// Connected only → still down (E13 two-step recovery: gap-repair
	// must also be complete before tail is up).
	tail.SetConnected(true)
	if got := p.ProbeTail(ctx); got.Up {
		t.Fatalf("connected-only: ProbeTail = %+v; want down", got)
	}
	// Both set → up.
	tail.SetGapRepairComplete(true)
	if got := p.ProbeTail(ctx); !got.Up {
		t.Fatalf("both signals true: ProbeTail = %+v; want up", got)
	}
	// Drop connection → down again.
	tail.SetConnected(false)
	if got := p.ProbeTail(ctx); got.Up {
		t.Fatalf("connected cleared: ProbeTail = %+v; want down", got)
	}
}

// openTestStore opens a store at a fresh temp dir and registers cleanup.
func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open(%q): %v", dir, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// Belt-and-braces sanity: path resolves under dir.
	if !filepath.IsAbs(dir) {
		t.Fatalf("temp dir not absolute: %q", dir)
	}
	return s
}

func TestSeedUpgradeState_RoundTripsThroughReader(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	testkit.SeedUpgradeState(t, s.DB(), 3, 7)

	reader := availability.NewUpgradeStateReader(s.DB())
	ctx, cancel := probeCtx(t)
	defer cancel()

	row, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after seed: %v", err)
	}
	if !row.InProgress || row.Done != 3 || row.Total != 7 {
		t.Fatalf("Read after seed: got %+v; want {InProgress:true Done:3 Total:7}", row)
	}

	// Re-seed with new counters — INSERT OR REPLACE overwrites.
	testkit.SeedUpgradeState(t, s.DB(), 6, 7)
	row2, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after re-seed: %v", err)
	}
	if !row2.InProgress || row2.Done != 6 || row2.Total != 7 {
		t.Fatalf("Read after re-seed: got %+v; want {InProgress:true Done:6 Total:7}", row2)
	}

	// Clear → reader reports not in progress.
	testkit.ClearUpgradeState(t, s.DB())
	row3, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after clear: %v", err)
	}
	if row3.InProgress {
		t.Fatalf("Read after clear: got %+v; want InProgress=false", row3)
	}
}

func TestDBFault_FlipsProbeDB_StatusStillAnswers(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	fault := testkit.NewDBFault(t, s.DB())
	// Second probe wired healthy so we can prove the aggregator still
	// runs (the status surface stays answerable) while DB is down.
	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)
	tail := testkit.NewFakeTail()
	tail.SetConnected(true)
	tail.SetGapRepairComplete(true)

	build := func() *availability.Probes {
		return &availability.Probes{
			DB:       fault.DB(),
			Embedder: tei.HealthChecker(),
			Chunker:  llama.HealthChecker(),
			Tail:     tail,
		}
	}

	ctx, cancel := probeCtx(t)
	defer cancel()

	// Up: DB probe passes.
	if got := build().ProbeDB(ctx); !got.Up {
		t.Fatalf("fault-up: ProbeDB = %+v; want up", got)
	}
	// Down: DB probe reports down with the expected reason.
	fault.SetDown(true)
	if got := build().ProbeDB(ctx); got.Up || got.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("fault-down: ProbeDB = %+v; want down/%q", got, availability.ReasonDatabaseUnavailable)
	}
	// Status fan-out still answers under DB fault — this is the
	// "status path stays answerable" property.
	stat := build().Status(ctx)
	if stat.Query.State != availability.StateNotOperational || stat.Query.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("status with DB down: Query = %+v; want not_operational/%q", stat.Query, availability.ReasonDatabaseUnavailable)
	}
	if stat.Ingest.State != availability.StateNotOperational || stat.Ingest.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("status with DB down: Ingest = %+v; want not_operational/%q", stat.Ingest, availability.ReasonDatabaseUnavailable)
	}
	// Restore.
	fault.SetDown(false)
	if got := build().ProbeDB(ctx); !got.Up {
		t.Fatalf("post-restore: ProbeDB = %+v; want up", got)
	}
}

// TestFaultControls_ConcurrentFlip_RaceClean drives every fault flag
// from N goroutines while another goroutine polls the aggregator's
// Status fan-out. Under -race any lock discipline gap surfaces here.
// The assertion is intentionally weak on VALUES — the race detector is
// the primary observable; the loop count is picked to be long enough
// for the scheduler to interleave many flips.
func TestFaultControls_ConcurrentFlip_RaceClean(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	fault := testkit.NewDBFault(t, s.DB())
	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)
	tail := testkit.NewFakeTail()

	build := func() *availability.Probes {
		return &availability.Probes{
			DB:       fault.DB(),
			Embedder: tei.HealthChecker(),
			Chunker:  llama.HealthChecker(),
			Tail:     tail,
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Flipper goroutines — one per fault control.
	flippers := []func(bool){
		func(v bool) { fault.SetDown(v) },
		func(v bool) { tei.SetHealthy(v) },
		func(v bool) { llama.SetHealthy(v) },
		func(v bool) { tail.SetConnected(v) },
		func(v bool) { tail.SetGapRepairComplete(v) },
	}
	for _, fn := range flippers {
		fn := fn
		wg.Add(1)
		go func() {
			defer wg.Done()
			toggle := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				fn(toggle)
				toggle = !toggle
			}
		}()
	}

	// Poller goroutine — repeatedly invokes Status until stop closes.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = build().Status(ctx)
		}
	}()

	// Let the interleaving run for a bounded time.
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}
