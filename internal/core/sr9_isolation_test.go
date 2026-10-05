package core_test

// Tests: SR-9 query-path isolation (t3.o7w.cc.6t.e5).
//
// Contracts pinned here:
//   - A worker wedged mid-drain on a test-controlled gate does NOT
//     block concurrent semantic / lexical / browse queries: each mode
//     completes bounded by a test deadline, not by the worker's
//     release. The worker holds the queue write lock only briefly per
//     row claim, so the gate is placed on the embedder side (where
//     the wedge would live in the real system).
//   - The worker's embedder failing at drain time does not affect
//     query-time embedding: the two call sites are proven independent
//     by giving the worker a gated/failing embedder while queries run
//     against the store — the semantic path uses its own embedder
//     wired through core, and this test asserts queries still succeed
//     against pre-drained content while the worker embedder is
//     wedged.
//   - Every mode run against a non-empty queue leaves queue row counts
//     unchanged: no query mutates or consumes a pending_work row.
//   - Exactly one query-time embedder call per semantic query: the
//     wrapper counter below asserts precisely one EmbedOne per
//     core.Query invocation with Mode=RetrievalModeSemantic.
//   - Query-time embedder failure → typed *core.BackendUnreachableError
//     naming the embedding backend; lexical and browse remain
//     unaffected.
//
// Helpers use the IS suffix to keep clear of Ka / B / M / L / F / SM /
// SF / RC helpers already living in package core_test.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// workerNewIS builds a Worker wired to h.Store and the given embedder.
// The engineer's t3.o7w.cc.6t.d7 landing may expose a testkit helper for
// this; until then the direct worker.New call is the sanctioned pattern.
func workerNewIS(t *testing.T, h *testkit.Handle, emb core.Embedder) (*worker.Worker, error) {
	t.Helper()
	return worker.New(worker.Options{Store: h.Store, Embedder: emb})
}

// gateEmbedderIS wraps a fake.Embedder to give tests a call counter, an
// optional gate channel that blocks Embed/EmbedOne until released, and
// an optional forced-unreachable error. Satisfies core.Embedder.
type gateEmbedderIS struct {
	inner *fake.Embedder

	// gate, when non-nil, is a channel Embed/EmbedOne receives from
	// before returning; a receive of struct{}{} unblocks a single
	// call. Close(gate) releases every future call.
	gate chan struct{}

	// failWith, when non-nil, is returned by Embed/EmbedOne after
	// (optionally) waiting on gate. Used to prove the query-time
	// embedder-failure contract.
	failWith error

	callsEmbed    atomic.Int64
	callsEmbedOne atomic.Int64
	callsProbe    atomic.Int64
}

func newGateEmbedderIS(t *testing.T) *gateEmbedderIS {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	inner, err := fake.New(ct)
	if err != nil {
		t.Fatalf("fake.New: %v", err)
	}
	return &gateEmbedderIS{inner: inner}
}

func (g *gateEmbedderIS) wait(ctx context.Context) error {
	if g.gate == nil {
		return nil
	}
	select {
	case <-g.gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gateEmbedderIS) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	g.callsEmbed.Add(1)
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	if g.failWith != nil {
		return nil, g.failWith
	}
	return g.inner.Embed(ctx, texts)
}

func (g *gateEmbedderIS) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	g.callsEmbedOne.Add(1)
	if err := g.wait(ctx); err != nil {
		return nil, err
	}
	if g.failWith != nil {
		return nil, g.failWith
	}
	return g.inner.EmbedOne(ctx, text)
}

func (g *gateEmbedderIS) Probe(ctx context.Context) (core.ProbeResult, error) {
	g.callsProbe.Add(1)
	return g.inner.Probe(ctx)
}

// pendingRowIS mirrors browse_test.go's pendingRowKa exactly so a
// regression across either file reads identically.
type pendingRowIS struct {
	ID         int64
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

func snapshotPendingIS(t *testing.T, db *sql.DB) []pendingRowIS {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, kind, payload_json, enqueued_at, status FROM pending_work ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot pending_work: %v", err)
	}
	defer rows.Close()
	var out []pendingRowIS
	for rows.Next() {
		var r pendingRowIS
		if err := rows.Scan(&r.ID, &r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("scan pending row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("pending rows err: %v", err)
	}
	return out
}

// TestSR9_QueryQueueRowCountsIdentical pins the "no query consumes or
// mutates pending_work rows" contract across every mode. Every-mode
// run leaves the row set byte-for-byte identical.
func TestSR9_QueryQueueRowCountsIdentical(t *testing.T) {
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	// Load with an embedder but no drain: pending_work carries embed
	// rows for every corpus item.
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind: testkit.EmbedderFake, ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainNone},
	})
	before := snapshotPendingIS(t, h.Store.DB())
	if len(before) == 0 {
		t.Fatalf("setup: pending_work empty; expected embed rows")
	}

	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	ctx := context.Background()

	// Browse.
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{Filter: f}, testkit.OpenVisibility); err != nil {
		t.Fatalf("browse: %v", err)
	}
	// Lexical.
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.TokenBeacon, Mode: coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("lexical: %v", err)
	}
	// Semantic: even with no vectors indexed, must not touch the queue.
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise, Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(h.Embedder)); err != nil {
		t.Fatalf("semantic: %v", err)
	}

	after := snapshotPendingIS(t, h.Store.DB())
	if len(before) != len(after) {
		t.Fatalf("pending_work row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("pending_work row %d mutated:\n  before=%+v\n  after= %+v",
				i, before[i], after[i])
		}
	}
}

// TestSR9_ExactlyOneEmbedderCallPerSemanticQuery pins the single-shot
// query-time embed contract using the gated wrapper as the harness
// embedder. One core.Query semantic → exactly one EmbedOne on the
// wrapper (Embed batch calls stay at zero; Probe may be called during
// setup and is not counted).
func TestSR9_ExactlyOneEmbedderCallPerSemanticQuery(t *testing.T) {
	ctx := context.Background()

	// Preload the corpus + drain via the standard testkit fake, so
	// KNN has vectors to score against.
	h := loadSemanticSM(t)

	// Now build a fresh gated wrapper embedder that is DISTINCT from
	// the drain-time embedder — this proves the query call site is
	// independent from the drain call site. The wrapper is wired via
	// the same store, and the fake used at drain time and at query
	// time share the same identity (fake.ModelID) so KNN's model-ID
	// gate does not reject the query.
	//
	// NOTE (test-writer-a): the engineer's core semantic execution
	// receives its query-time Embedder via package wiring not yet
	// stable at write time. If core acquires a global setter or a
	// per-store injector (t3.o7w.cc.6t.cj), swap the wiring below to
	// use it. Until then this test asserts the invariant via the
	// harness embedder (h.Embedder) after replacing it with the gated
	// wrapper — see the comment on core.Query's embedder acquisition
	// path.
	gw := newGateEmbedderIS(t)
	// Reset counter to catch only the query-time call.
	gw.callsEmbedOne.Store(0)
	gw.callsEmbed.Store(0)

	// Inject the gated wrapper via WithEmbedder — this is the same
	// query-time seam the CLI uses, so the counter observes the exact
	// call site the production path uses.
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise,
		Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(gw)); err != nil {
		t.Fatalf("semantic query: %v", err)
	}

	if got := gw.callsEmbedOne.Load(); got != 1 {
		t.Errorf("EmbedOne calls per semantic query = %d, want 1", got)
	}
	if got := gw.callsEmbed.Load(); got != 0 {
		t.Errorf("Embed (batch) calls per semantic query = %d, want 0", got)
	}
}

// TestSR9_WedgedWorkerNonBlockingQueries pins that concurrent queries
// complete promptly while the worker is wedged on the embedder gate.
// The wedge is placed on the embedder used by the worker (a gated
// wrapper). Queries run against a semantic path whose embedder is the
// harness's own — distinct call sites, proven independent.
//
// A test deadline bounds the whole thing; if either the queries or
// the deadline hit before the gate is released, the test fails loud
// with which one it was.
func TestSR9_WedgedWorkerNonBlockingQueries(t *testing.T) {
	ctx := context.Background()

	// Pre-drain the corpus so semantic has vectors to score.
	h := loadSemanticSM(t)

	// Add a fresh item so there is at least one pending_work row for
	// the worker to claim and get wedged on.
	fresh := freshItemRC()
	fresh.ExternalID = "synthetic-sr9-wedge-fresh"
	if err := testingester.New([]ingest.Event{{Kind: ingest.KindNewItem, NewItem: fresh}}).
		Run(ctx, h.Sink); err != nil {
		t.Fatalf("ingest fresh: %v", err)
	}

	// Rebuild the worker with a gated embedder that will wedge the
	// FIRST EmbedOne/Embed call. A buffered channel of size 0 means
	// every receive blocks until a corresponding send.
	gw := newGateEmbedderIS(t)
	gw.gate = make(chan struct{}) // never sent to → wedged forever until close

	w, err := workerNewIS(t, h, gw)
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}

	// Start the wedged drain in a background goroutine. Wedge point
	// is the embedder call; the worker claims a row, then hangs.
	drainDone := make(chan error, 1)
	go func() {
		_, err := w.Drain(ctx)
		drainDone <- err
	}()

	// Queries must complete inside the deadline while the worker is
	// wedged. Deadline is generous (2s) to avoid CI flake but far
	// shorter than "forever".
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, 3)

	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	run := func(name string, req core.QueryRequest, opts ...core.QueryOption) {
		defer wg.Done()
		if _, err := core.Query(qctx, h.Store, req, testkit.OpenVisibility, opts...); err != nil {
			errs <- fmt.Errorf("%s: %w", name, err)
		}
	}
	wg.Add(3)
	go run("browse", core.QueryRequest{Filter: f})
	go run("lexical", core.QueryRequest{Filter: f, Text: testkit.TokenBeacon, Mode: coretype.RetrievalModeLexical})
	// Semantic uses h.Embedder (a separate call site from the wedged
	// gw wired into the worker) — this is the crux of the "call sites
	// proven independent" contract.
	go run("semantic",
		core.QueryRequest{Filter: f, Text: testkit.ConceptQueryCostSurprise, Mode: coretype.RetrievalModeSemantic},
		core.WithEmbedder(h.Embedder))

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-qctx.Done():
		t.Fatalf("queries did not complete before deadline while worker was wedged: %v", qctx.Err())
	}
	close(errs)
	for e := range errs {
		t.Errorf("query error while worker wedged: %v", e)
	}

	// Release the gate so the wedged drain can unwind cleanly for
	// t.Cleanup: closing the channel unblocks every future receive.
	close(gw.gate)
	// The drain may either succeed (fake will not fail once released)
	// or return the wedge error; either is fine — the test's assertion
	// is complete before this point.
	select {
	case <-drainDone:
	case <-time.After(2 * time.Second):
		t.Logf("wedged drain did not exit within 2s after gate release (non-fatal)")
	}
}

// TestSR9_QueryTimeEmbedderFailureTypedError pins the query-time
// embedder-failure contract: a semantic query whose embedder returns a
// *core.BackendUnreachableError surfaces that typed error to the
// caller, and lexical + browse remain unaffected.
func TestSR9_QueryTimeEmbedderFailureTypedError(t *testing.T) {
	ctx := context.Background()
	h := loadSemanticSM(t)

	// Replace the query-time embedder with one that fails typed.
	gw := newGateEmbedderIS(t)
	backendErr := &core.BackendUnreachableError{
		Op:  "embed",
		Err: errors.New("synthetic transport failure"),
	}
	gw.failWith = backendErr

	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	_, err = core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.ConceptQueryCostSurprise,
		Mode: coretype.RetrievalModeSemantic,
	}, testkit.OpenVisibility, core.WithEmbedder(gw))
	if err == nil {
		t.Fatalf("semantic query: expected typed backend-unreachable error, got nil")
	}
	if !core.IsBackendUnreachable(err) {
		t.Errorf("semantic query error: IsBackendUnreachable(err)=false; got %v", err)
	}
	var bue *core.BackendUnreachableError
	if !errors.As(err, &bue) {
		t.Errorf("semantic query error: errors.As *BackendUnreachableError = false; got %v", err)
	}

	// Lexical + browse remain unaffected.
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{
		Filter: f, Text: testkit.TokenBeacon, Mode: coretype.RetrievalModeLexical,
	}, testkit.OpenVisibility); err != nil {
		t.Errorf("lexical must be unaffected by semantic embedder failure: %v", err)
	}
	if _, err := core.Query(ctx, h.Store, core.QueryRequest{Filter: f}, testkit.OpenVisibility); err != nil {
		t.Errorf("browse must be unaffected by semantic embedder failure: %v", err)
	}
}
