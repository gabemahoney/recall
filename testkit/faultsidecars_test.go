package testkit_test

// Unit-level checks that each fault control flips its probe result.
// Race-clean under concurrent flip + polling (go test -race).
//
// Coverage:
//
//   - FakeTEIServer.SetHealthy flips ProbeEmbedder up/down.
//   - FakeTEIServer.SetHang blocks longer than DefaultProbeTimeout
//     without wedging /embed.
//   - FakeLlamaServer.SetHealthy flips ProbeChunker up/down.
//   - FakeLlamaServer.SetHang blocks longer than DefaultProbeTimeout.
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
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"

	"github.com/gabemahoney/recall/internal/availability"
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
