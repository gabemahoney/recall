package upgrade_test

// E15 Task-3 subtask t3.o7w.zn.yg.xc — cross-process durable-gate test.
//
// # Contract under test (SR-4.2, D7)
//
// The durable upgrade gate must ride on WAL-mode concurrent opens
// (SR-1.1) — not on a file lock. That means: with an upgrade recorded
// as in-progress against ONE open handle of the state directory's
// SQLite file, any INDEPENDENTLY-opened second handle against the SAME
// file MUST refuse:
//
//   - core.Query — via *core.QueryRefusalError with the "upgrade in
//     progress" reason (byte-identical to FormatUpgradeReason on the
//     row read through the second handle);
//   - core.Annotate — via *core.IngestRefusalError with the same reason;
//   - core.IngestSink.Emit — via *core.IngestRefusalError with the
//     same reason.
//
// The refusal must never manifest as a SQLite lock error, a probe
// timeout, or a process crash — only as the typed refusal errors above.
// The property must hold both when the "writer" handle is idle after
// SetInProgress AND while it is actively churning updates (simulating
// the resident serve mid-re-embed vs. paused-before-flip).
//
// # Two independent opens = cross-process semantics
//
// The spec says "second independently-opened context (simulating a
// standalone CLI)". In-process we simulate that by calling store.Open
// twice against the same directory: each Open registers its own
// *sql.DB (its own connection pool, its own WAL reader), so the
// second handle observes the upgrade row via the shared WAL exactly
// the way a separate `recall` binary process would (see
// testkit.SpawnStandaloneCLI's siblings in the acceptance layer).
//
// # No externally-visible refusal state on the second handle
//
// The second handle's availability.Probes bundle wires only DB +
// Upgrade (leaving Embedder/Chunker nil and no ingest source, which
// would normally project "down" reasons on their own). D5 upgrade precedence pre-
// empts every other down signal, so the observed refusal text on both
// query and ingest paths is unambiguously the upgrade reason — a lock
// error or a probe timeout would break precedence and surface a
// different reason (or, worse, a raw driver error), which this file
// asserts against.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// crossProcGateFixture bundles the two independent openers plus their
// writer/probes. The two *store.Store handles point at the SAME
// on-disk file (WAL journal); each holds its own connection pool.
type crossProcGateFixture struct {
	dir string

	// writerStore is the "serve" side: the process that entered the
	// upgrade and holds the durable state. Test drives SetInProgress /
	// Clear through the writer bound to this handle.
	writerStore *store.Store
	writer      *availability.UpgradeStateSQLWriter

	// readerStore is the "standalone CLI" side: a second, entirely
	// independent open of the same file. Its Probes bundle is what the
	// core gates read.
	readerStore *store.Store
	readerProbe availability.Probes
}

// setupCrossProcGate builds the two-handle fixture on a fresh temp
// directory. WAL is the default in store.Open (see
// internal/store/store.go); no explicit PRAGMA is issued from the test.
func setupCrossProcGate(t *testing.T) *crossProcGateFixture {
	t.Helper()
	dir := t.TempDir()

	writerStore, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open (writer handle) at %q: %v", dir, err)
	}
	t.Cleanup(func() { _ = writerStore.Close() })

	readerStore, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open (reader handle) at %q: %v", dir, err)
	}
	t.Cleanup(func() { _ = readerStore.Close() })

	return &crossProcGateFixture{
		dir:         dir,
		writerStore: writerStore,
		writer:      availability.NewUpgradeStateWriter(writerStore.DB()),
		readerStore: readerStore,
		readerProbe: availability.Probes{
			DB:      readerStore.DB(),
			Upgrade: availability.NewUpgradeStateReader(readerStore.DB()),
			// Embedder / Chunker are intentionally nil and no ingest
			// source is configured. D5 upgrade precedence must pre-empt
			// those "down" reasons — asserting the reason IS the
			// upgrade reason (not ReasonEmbedderDown /
			// ReasonNoIngestSource / etc.) proves the precedence in
			// play. A lock still fails a read at store.BusyTimeout (5s),
			// well inside the backstop.
			Timeout: testkit.ProbeBackstopTimeout,
		},
	}
}

// wantUpgradeReason renders the reason string the reader handle
// should see for the currently-set upgrade row (done/total). Uses the
// canonical FormatUpgradeReason so a wording change in availability
// lands on this test in exactly one place.
func wantUpgradeReason(done, total int) string {
	return availability.FormatUpgradeReason(availability.UpgradeProgress{
		InProgress: true,
		Done:       done,
		Total:      total,
	})
}

// dummyRef is a valid ItemRef so Annotate's request passes the
// discriminator check — the gate must refuse BEFORE resolveItemRef
// touches the store. The (source, external ID) pair need not exist:
// the refusal short-circuits before lookup.
func dummyRef() core.ItemRef {
	return core.ItemRefByExternal(testkit.SourceSlackfake, "cross-proc-gate-nonexistent")
}

// dummyAnnotateReq is a well-formed AnnotateRequest so the gate is the
// only refusal path exercised — a malformed request would return
// ErrInvalidItemRef / EmptyAnnotateError first and mask the gate.
func dummyAnnotateReq() core.AnnotateRequest {
	return core.AnnotateRequest{
		Ref:  dummyRef(),
		Tags: []string{"cross-proc-gate-tag"},
	}
}

// dummyIngestEvent is a well-formed NewItem event: real Source and
// non-empty ExternalID / Text so the Emit path would proceed to the
// store IF the gate did not refuse. The refusal MUST fire before any
// store write.
func dummyIngestEvent() ingest.Event {
	return ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:     testkit.SourceSlackfake,
			ExternalID: "cross-proc-gate-item",
			Scope:      testkit.ChannelEngInfraEmberwatch,
			Timestamp:  time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
			Author:     "cross-proc-gate",
			SourceRef:  "cross-proc-gate-ref",
			Text:       "cross-proc-gate ingest event payload",
		},
	}
}

// assertQueryRefusedWithUpgradeReason drives core.Query through the
// reader-side gate and asserts the refusal shape + reason.
//
// req is a browse-mode request so Query dispatches to the branch that
// runs entirely off the store, but the refusal short-circuits the
// dispatcher — passing s=nil is legal because the gate never reaches
// the store on the refuse path.
func assertQueryRefusedWithUpgradeReason(t *testing.T, ctx context.Context, prov availability.Probes, wantReason string) {
	t.Helper()
	req := core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}
	envs, err := core.Query(ctx, nil, req, testkit.OpenVisibility, core.WithAvailability(prov))
	if envs != nil {
		t.Fatalf("query: expected nil envelopes on refusal, got %d", len(envs))
	}
	var refusal *core.QueryRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("query: expected *core.QueryRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrQueryRefused) {
		t.Fatalf("query: refusal must unwrap to core.ErrQueryRefused; got %v", err)
	}
	if refusal.Reason != wantReason {
		t.Fatalf("query: refusal reason = %q; want %q", refusal.Reason, wantReason)
	}
}

// assertAnnotateRefusedWithUpgradeReason drives core.Annotate.
func assertAnnotateRefusedWithUpgradeReason(t *testing.T, ctx context.Context, prov availability.Probes, wantReason string) {
	t.Helper()
	res, err := core.Annotate(ctx, nil, dummyAnnotateReq(), testkit.OpenVisibility, core.WithIngestAvailability(prov))
	if res.ItemID != 0 || len(res.NewTags) != 0 || len(res.NewEntries) != 0 {
		t.Fatalf("annotate: expected zero-value result on refusal, got %+v", res)
	}
	var refusal *core.IngestRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("annotate: expected *core.IngestRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrIngestRefused) {
		t.Fatalf("annotate: refusal must unwrap to core.ErrIngestRefused; got %v", err)
	}
	if refusal.Reason != wantReason {
		t.Fatalf("annotate: refusal reason = %q; want %q", refusal.Reason, wantReason)
	}
}

// assertIngestEmitRefusedWithUpgradeReason drives core.IngestSink.Emit
// against the reader-side store (a real store — Emit early-returns on
// a nil store BEFORE the gate check, so the sink must hold a real
// handle to prove the gate refuses). The reader store is the shared
// file — a Emit that reached the store would land a new item; the
// gate must refuse first.
func assertIngestEmitRefusedWithUpgradeReason(t *testing.T, ctx context.Context, s *store.Store, prov availability.Probes, wantReason string) {
	t.Helper()
	sink := core.NewIngestSink(s, core.WithSinkIngestAvailability(prov))
	err := sink.Emit(ctx, dummyIngestEvent())
	var refusal *core.IngestRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("ingest emit: expected *core.IngestRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrIngestRefused) {
		t.Fatalf("ingest emit: refusal must unwrap to core.ErrIngestRefused; got %v", err)
	}
	if refusal.Reason != wantReason {
		t.Fatalf("ingest emit: refusal reason = %q; want %q", refusal.Reason, wantReason)
	}
}

// TestCrossProcess_DurableGate_RefusesSecondHandleWhenInProgress
// pins the core SR-4.2 property: writer handle records
// InProgress=(done=3,total=10); reader handle (an entirely separate
// store.Open of the same file) refuses query, annotate, and ingest
// emit — all with the byte-identical FormatUpgradeReason(3, 10) text.
func TestCrossProcess_DurableGate_RefusesSecondHandleWhenInProgress(t *testing.T) {
	f := setupCrossProcGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	const wantDone, wantTotal = 3, 10
	if err := f.writer.SetInProgress(wantDone, wantTotal); err != nil {
		t.Fatalf("writer SetInProgress: %v", err)
	}
	want := wantUpgradeReason(wantDone, wantTotal)

	// Sanity: the reader's own aggregator reads the same row through
	// its independent connection pool. Any disagreement between the
	// two handles here proves WAL isolation is broken, not the gate.
	readRow, err := f.readerProbe.Upgrade.Read(ctx)
	if err != nil {
		t.Fatalf("reader-side Upgrade.Read: %v", err)
	}
	if !readRow.InProgress || readRow.Done != wantDone || readRow.Total != wantTotal {
		t.Fatalf("reader-side row = %+v; want InProgress=true done=%d total=%d",
			readRow, wantDone, wantTotal)
	}

	assertQueryRefusedWithUpgradeReason(t, ctx, f.readerProbe, want)
	assertAnnotateRefusedWithUpgradeReason(t, ctx, f.readerProbe, want)
	assertIngestEmitRefusedWithUpgradeReason(t, ctx, f.readerStore, f.readerProbe, want)
}

// TestCrossProcess_DurableGate_RefusalStandsWhileWriterChurns proves
// the SR-4.2 property "works whether or not the serve process is
// actively re-embedding at the moment of the call". A background
// goroutine on the writer handle bumps Done from 0..Total in tight
// SetInProgress calls (mimicking the resident engine's per-batch
// progress publisher) while the reader-side test loop repeatedly
// asks for a refusal. Every refusal MUST carry an upgrade reason (any
// live done/total is acceptable, since the two sides are racing) and
// NEVER a lock error, timeout, or crash.
func TestCrossProcess_DurableGate_RefusalStandsWhileWriterChurns(t *testing.T) {
	f := setupCrossProcGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	const total = 40
	// Seed the initial row so the reader sees InProgress the very
	// first tick.
	if err := f.writer.SetInProgress(0, total); err != nil {
		t.Fatalf("seed SetInProgress(0,%d): %v", total, err)
	}

	var writerStopped atomic.Bool
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for done := 1; done <= total; done++ {
			if ctx.Err() != nil {
				return
			}
			if err := f.writer.SetInProgress(done, total); err != nil {
				// A writer-side error is a bug in the writer, not
				// the gate. Signal the reader loop to stop by
				// setting writerStopped, then let the reader loop's
				// deadline surface the error.
				writerStopped.Store(true)
				t.Errorf("writer SetInProgress(%d,%d): %v", done, total, err)
				return
			}
		}
		writerStopped.Store(true)
	}()
	// Do NOT wait for writerDone in the reader loop — the test needs
	// to prove refusal DURING active churn. The Cleanup below
	// rendezvous.
	t.Cleanup(func() {
		cancel()
		select {
		case <-writerDone:
		case <-time.After(5 * time.Second):
		}
	})

	// Reader loop: assert one refusal per surface on every iteration.
	// Loop until the writer has finished its churn (writerStopped) OR
	// we've made a bounded number of assertions — whichever comes
	// first. A minimum of 5 successful passes proves the property is
	// not a lucky first-tick observation.
	const minPasses = 5
	passes := 0
	for {
		if ctx.Err() != nil {
			t.Fatalf("reader loop: ctx expired after %d passes", passes)
		}
		row, err := f.readerProbe.Upgrade.Read(ctx)
		if err != nil {
			t.Fatalf("reader-side Upgrade.Read on pass %d: %v", passes, err)
		}
		if !row.InProgress {
			// Writer completed and (in a real system) the engine
			// would Clear() the row on flip. This test's writer
			// never clears — so !InProgress here would be a bug.
			// Guard: only accept exit AFTER the writer stopped AND
			// we've hit minPasses.
			if writerStopped.Load() && passes >= minPasses {
				return
			}
			t.Fatalf("reader-side row not InProgress on pass %d (writerStopped=%v): %+v",
				passes, writerStopped.Load(), row)
		}
		// Do NOT pin an exact done/total — the writer is racing our
		// reader. Assert the CONTRACT: refusal shape + reason
		// contains the upgrade wording (byte-identical prefix per
		// FormatUpgradeReason). A raw lock error, timeout, or
		// unrelated reason would fail here.
		assertQueryRefusedWithUpgradeText(t, ctx, f.readerProbe)
		assertAnnotateRefusedWithUpgradeText(t, ctx, f.readerProbe)
		assertIngestEmitRefusedWithUpgradeText(t, ctx, f.readerStore, f.readerProbe)
		passes++
		if writerStopped.Load() && passes >= minPasses {
			return
		}
	}
}

// TestCrossProcess_DurableGate_ClearAllowsSecondHandleAgain pins the
// complement: once the writer clears the row (mimicking the flip
// transaction's DELETE-then-commit), the reader handle's gate no
// longer refuses on the upgrade path. The reader still has nil
// Embedder/Chunker probes and no ingest source, so the aggregator still projects a
// down reason on other paths — but that reason is NOT the upgrade
// reason (D5 upgrade precedence is off now), which is what this test
// asserts: any residual refusal reason must NOT contain
// "upgrade in progress".
func TestCrossProcess_DurableGate_ClearAllowsSecondHandleAgain(t *testing.T) {
	f := setupCrossProcGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	if err := f.writer.SetInProgress(1, 4); err != nil {
		t.Fatalf("SetInProgress: %v", err)
	}
	// Confirm refusal is in force.
	want := wantUpgradeReason(1, 4)
	assertQueryRefusedWithUpgradeReason(t, ctx, f.readerProbe, want)

	if err := f.writer.Clear(); err != nil {
		t.Fatalf("writer.Clear: %v", err)
	}

	// Reader's independent row read must observe the clear.
	row, err := f.readerProbe.Upgrade.Read(ctx)
	if err != nil {
		t.Fatalf("reader Upgrade.Read after Clear: %v", err)
	}
	if row.InProgress {
		t.Fatalf("reader row still InProgress after writer Clear: %+v", row)
	}

	// Reader-side gate: still refuses (other probes are nil), but the
	// reason MUST NOT be the upgrade reason.
	qReason, qRefuse := f.readerProbe.QueryRefusalReason(ctx)
	if !qRefuse {
		// Query might legitimately be up if all non-upgrade probes
		// were operational — but they aren't here. If the aggregator
		// changes so nil probes are treated operationally, this test
		// harness assumption must be revisited.
		t.Fatalf("reader-side QueryRefusalReason: expected refusal on non-upgrade path (nil probes), got refuse=false")
	}
	if qReason == availability.ReasonUpgradeInProgress ||
		containsUpgradeText(qReason) {
		t.Fatalf("reader-side query reason after Clear = %q; must not contain the upgrade wording",
			qReason)
	}

	iReason, iRefuse := f.readerProbe.IngestRefusalReason(ctx)
	if iRefuse {
		// IngestRefusalReason is scoped ONLY to Upgrade.InProgress
		// (see aggregator.IngestRefusalReason). After Clear it must
		// return refuse=false — a chunker-down state or no ingest
		// source does not gate annotate.
		t.Fatalf("reader-side IngestRefusalReason after Clear: reason=%q refuse=true; want refuse=false (non-upgrade projections must not gate ingest)",
			iReason)
	}
}

// assertQueryRefusedWithUpgradeText is the churn-safe variant of the
// byte-identical assertion. It pins the refusal shape + that the
// reason CONTAINS the ReasonUpgradeInProgress wording — either as
// the bare constant or the "<constant>: re-embedded X of Y" form.
// Under active writer churn the (X, Y) counters advance between the
// row read and the gate call, so a byte-identical check would race.
func assertQueryRefusedWithUpgradeText(t *testing.T, ctx context.Context, prov availability.Probes) {
	t.Helper()
	req := core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}
	envs, err := core.Query(ctx, nil, req, testkit.OpenVisibility, core.WithAvailability(prov))
	if envs != nil {
		t.Fatalf("query (churn): expected nil envelopes on refusal, got %d", len(envs))
	}
	var refusal *core.QueryRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("query (churn): expected *core.QueryRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrQueryRefused) {
		t.Fatalf("query (churn): refusal must unwrap to core.ErrQueryRefused; got %v", err)
	}
	if !containsUpgradeText(refusal.Reason) {
		t.Fatalf("query (churn): refusal reason = %q; want to contain %q",
			refusal.Reason, availability.ReasonUpgradeInProgress)
	}
}

func assertAnnotateRefusedWithUpgradeText(t *testing.T, ctx context.Context, prov availability.Probes) {
	t.Helper()
	_, err := core.Annotate(ctx, nil, dummyAnnotateReq(), testkit.OpenVisibility, core.WithIngestAvailability(prov))
	var refusal *core.IngestRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("annotate (churn): expected *core.IngestRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrIngestRefused) {
		t.Fatalf("annotate (churn): refusal must unwrap to core.ErrIngestRefused; got %v", err)
	}
	if !containsUpgradeText(refusal.Reason) {
		t.Fatalf("annotate (churn): refusal reason = %q; want to contain %q",
			refusal.Reason, availability.ReasonUpgradeInProgress)
	}
}

func assertIngestEmitRefusedWithUpgradeText(t *testing.T, ctx context.Context, s *store.Store, prov availability.Probes) {
	t.Helper()
	sink := core.NewIngestSink(s, core.WithSinkIngestAvailability(prov))
	err := sink.Emit(ctx, dummyIngestEvent())
	var refusal *core.IngestRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("ingest emit (churn): expected *core.IngestRefusalError, got %T (%v)", err, err)
	}
	if !errors.Is(err, core.ErrIngestRefused) {
		t.Fatalf("ingest emit (churn): refusal must unwrap to core.ErrIngestRefused; got %v", err)
	}
	if !containsUpgradeText(refusal.Reason) {
		t.Fatalf("ingest emit (churn): refusal reason = %q; want to contain %q",
			refusal.Reason, availability.ReasonUpgradeInProgress)
	}
}

// containsUpgradeText is the byte-content check for the SR-4.2
// wording contract. FormatUpgradeReason renders either the bare
// constant or the "<constant>: re-embedded X of Y" form — both
// contain the constant as a substring, so a substring check catches
// both without hard-coding the format.
func containsUpgradeText(s string) bool {
	needle := availability.ReasonUpgradeInProgress
	if len(needle) == 0 {
		return false
	}
	for i := 0; i+len(needle) <= len(s); i++ {
		if s[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
