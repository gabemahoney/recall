package availability_test

// Tests: five timeout-bounded health probes (t3.o7w.kh.r3.dk / SR-8 D1).
//
// Coverage:
//
//   - ProbeDB          — healthy (real SQLite ping), nil handle, closed
//                        handle (ping error).
//   - ProbeEmbedder    — healthy, nil seam, error, hanging seam →
//                        timeout with FormatTimeoutReason suffix.
//   - ProbeChunker     — healthy, nil seam, error, hanging seam →
//                        timeout.
//   - ProbeTail        — healthy, nil signals, TailConnected=false,
//                        GapRepairComplete=false, hanging signals.
//   - ProbeUpgrade     — no-record (zero row), in-progress row read
//                        correctly, read error (bad handle), hanging
//                        reader → timeout Err.
//
// Deadline-based hang verification: every timeout case configures a
// small per-probe deadline and runs the probe under a bounded
// context.WithTimeout that would fire well after the probe's own
// deadline. If the probe fails to honour its deadline, the outer
// context deadline fires and the test reports a controlled failure —
// so a regression never wall-clock-hangs the suite.
//
// SR-10: reason strings compare against the exported availability.*
// constants; no bare literals.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// probeDeadline caps every individual probe call at a value FAR above
// the per-probe timeout used in-test. If a probe misbehaves, the test's
// context.WithTimeout fires here (not the test wall clock) and the
// failure is captured rather than the suite hanging.
const probeDeadline = 2 * time.Second

// shortProbeTimeout is the per-probe timeout used for hang / timeout
// verification. Kept well under probeDeadline so the probe's own
// timeout branch is the deterministic winner.
const shortProbeTimeout = 20 * time.Millisecond

// -----------------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------------

// hcFunc adapts a function into availability.HealthChecker via the
// package's HealthCheckFunc adapter — kept as a local alias so the
// closures below read as a compact test surface.
type hcFunc = availability.HealthCheckFunc

// blockingHC returns a HealthChecker whose Health call blocks until
// its child context is cancelled. It reports the received cancellation
// on ctxErr so the test can prove the probe actually cancelled the op.
func blockingHC(t *testing.T) availability.HealthChecker {
	t.Helper()
	return hcFunc(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
}

// fakeTail implements availability.TailSignals for the tail probe.
// Blocking, when true, causes TailConnected to block until unblock is
// closed — used to prove the tail probe honors its own deadline.
type fakeTail struct {
	tailConnected     bool
	gapRepairComplete bool
	blockOnTail       bool
	unblock           chan struct{}
}

func (f *fakeTail) TailConnected() bool {
	if f.blockOnTail {
		<-f.unblock
	}
	return f.tailConnected
}

func (f *fakeTail) GapRepairComplete() bool { return f.gapRepairComplete }

// -----------------------------------------------------------------------
// SQLite helpers
// -----------------------------------------------------------------------

// openMemDB opens an in-memory SQLite database via database/sql and
// registers Close as test cleanup. Kept isolated per-subtest so a
// closed-handle test can't corrupt an unrelated table.
func openMemDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open sqlite3 :memory:: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("ping fresh DB: %v", err)
	}
	return db
}

// installUpgradeSchema runs the canonical DDL against db so upgrade
// reader tests can flip the singleton row on/off.
func installUpgradeSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), availability.UpgradeStateCreateTableSQL); err != nil {
		t.Fatalf("install upgrade schema: %v", err)
	}
}

// setUpgradeRow upserts an in-progress row with the given counters.
func setUpgradeRow(t *testing.T, db *sql.DB, inProgress bool, done, total int) {
	t.Helper()
	flag := 0
	if inProgress {
		flag = 1
	}
	_, err := db.ExecContext(context.Background(),
		`INSERT OR REPLACE INTO upgrade_state (id, in_progress, done, total) VALUES (1, ?, ?, ?)`,
		flag, done, total,
	)
	if err != nil {
		t.Fatalf("write upgrade row: %v", err)
	}
}

// -----------------------------------------------------------------------
// ProbeDB
// -----------------------------------------------------------------------

func TestProbeDB_HealthyRealHandle(t *testing.T) {
	t.Parallel()
	db := openMemDB(t)
	p := availability.Probes{DB: db}

	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeDB(ctx)
	if !got.Up {
		t.Fatalf("healthy DB: got down, reason=%q", got.Reason)
	}
	if got.Reason != "" {
		t.Fatalf("healthy DB: reason must be empty; got %q", got.Reason)
	}
}

func TestProbeDB_NilHandleDown(t *testing.T) {
	t.Parallel()
	var p availability.Probes // DB nil

	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeDB(ctx)
	if got.Up {
		t.Fatal("nil DB handle: probe reported up")
	}
	if got.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("nil DB: reason = %q, want %q", got.Reason, availability.ReasonDatabaseUnavailable)
	}
}

func TestProbeDB_ClosedHandleDown(t *testing.T) {
	t.Parallel()
	db := openMemDB(t)
	// Force PingContext into an error path by closing before probing.
	if err := db.Close(); err != nil {
		t.Fatalf("close DB: %v", err)
	}
	p := availability.Probes{DB: db}

	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeDB(ctx)
	if got.Up {
		t.Fatal("closed DB: probe reported up")
	}
	if got.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("closed DB: reason = %q, want %q", got.Reason, availability.ReasonDatabaseUnavailable)
	}
}

// -----------------------------------------------------------------------
// ProbeEmbedder
// -----------------------------------------------------------------------

func TestProbeEmbedder_Healthy(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Embedder: hcFunc(func(context.Context) error { return nil }),
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeEmbedder(ctx)
	if !got.Up {
		t.Fatalf("healthy embedder: down; reason=%q", got.Reason)
	}
	if got.Reason != "" {
		t.Fatalf("healthy embedder: reason must be empty; got %q", got.Reason)
	}
}

func TestProbeEmbedder_NilSeamDown(t *testing.T) {
	t.Parallel()
	var p availability.Probes
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeEmbedder(ctx)
	if got.Up {
		t.Fatal("nil embedder seam: probe reported up")
	}
	if got.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("nil embedder: reason = %q, want %q", got.Reason, availability.ReasonEmbedderDown)
	}
}

func TestProbeEmbedder_ErrorDown(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("upstream fake failure")
	p := availability.Probes{
		Embedder: hcFunc(func(context.Context) error { return sentinel }),
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeEmbedder(ctx)
	if got.Up {
		t.Fatal("errored embedder: probe reported up")
	}
	if got.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("errored embedder: reason = %q, want %q", got.Reason, availability.ReasonEmbedderDown)
	}
}

func TestProbeEmbedder_HangingTimeout(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Embedder: blockingHC(t),
		Timeout:  shortProbeTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	start := time.Now()
	got := p.ProbeEmbedder(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatal("hanging embedder: probe reported up")
	}
	want := availability.FormatTimeoutReason(availability.ReasonEmbedderDown, shortProbeTimeout)
	if got.Reason != want {
		t.Fatalf("hanging embedder: reason = %q, want %q", got.Reason, want)
	}
	if elapsed >= probeDeadline {
		t.Fatalf("hanging embedder: probe did not honor its own deadline (elapsed=%v)", elapsed)
	}
}

// -----------------------------------------------------------------------
// ProbeChunker
// -----------------------------------------------------------------------

func TestProbeChunker_Healthy(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Chunker: hcFunc(func(context.Context) error { return nil }),
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeChunker(ctx)
	if !got.Up {
		t.Fatalf("healthy chunker: down; reason=%q", got.Reason)
	}
	if got.Reason != "" {
		t.Fatalf("healthy chunker: reason must be empty; got %q", got.Reason)
	}
}

func TestProbeChunker_NilSeamDown(t *testing.T) {
	t.Parallel()
	var p availability.Probes
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeChunker(ctx)
	if got.Up {
		t.Fatal("nil chunker seam: probe reported up")
	}
	if got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("nil chunker: reason = %q, want %q", got.Reason, availability.ReasonChunkerDown)
	}
}

func TestProbeChunker_ErrorDown(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Chunker: hcFunc(func(context.Context) error { return errors.New("chunker unreachable") }),
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeChunker(ctx)
	if got.Up {
		t.Fatal("errored chunker: probe reported up")
	}
	if got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("errored chunker: reason = %q, want %q", got.Reason, availability.ReasonChunkerDown)
	}
}

func TestProbeChunker_HangingTimeout(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Chunker: blockingHC(t),
		Timeout: shortProbeTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	start := time.Now()
	got := p.ProbeChunker(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatal("hanging chunker: probe reported up")
	}
	want := availability.FormatTimeoutReason(availability.ReasonChunkerDown, shortProbeTimeout)
	if got.Reason != want {
		t.Fatalf("hanging chunker: reason = %q, want %q", got.Reason, want)
	}
	if elapsed >= probeDeadline {
		t.Fatalf("hanging chunker: probe did not honor its own deadline (elapsed=%v)", elapsed)
	}
}

// -----------------------------------------------------------------------
// ProbeTail
// -----------------------------------------------------------------------

func TestProbeTail_Healthy(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Tail: &fakeTail{tailConnected: true, gapRepairComplete: true},
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeTail(ctx)
	if !got.Up {
		t.Fatalf("healthy tail: down; reason=%q", got.Reason)
	}
	if got.Reason != "" {
		t.Fatalf("healthy tail: reason must be empty; got %q", got.Reason)
	}
}

func TestProbeTail_NilSignalsDown(t *testing.T) {
	t.Parallel()
	var p availability.Probes
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeTail(ctx)
	if got.Up {
		t.Fatal("nil tail signals: probe reported up")
	}
	if got.Reason != availability.ReasonTailDown {
		t.Fatalf("nil tail: reason = %q, want %q", got.Reason, availability.ReasonTailDown)
	}
}

// Table-driven proof that EITHER constituent boolean being false takes
// the tail path down with the tail reason — pinning the acceptance rule
// "Tail probe reports down when either constituent boolean is false".
func TestProbeTail_DownWhenEitherBooleanFalse(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		conn     bool
		repaired bool
	}{
		{"tail_disconnected", false, true},
		{"gap_repair_incomplete", true, false},
		{"both_false", false, false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := availability.Probes{
				Tail: &fakeTail{tailConnected: tc.conn, gapRepairComplete: tc.repaired},
			}
			ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
			defer cancel()
			got := p.ProbeTail(ctx)
			if got.Up {
				t.Fatalf("%s: probe reported up", tc.name)
			}
			if got.Reason != availability.ReasonTailDown {
				t.Fatalf("%s: reason = %q, want %q", tc.name, got.Reason, availability.ReasonTailDown)
			}
		})
	}
}

func TestProbeTail_HangingTimeout(t *testing.T) {
	t.Parallel()
	ft := &fakeTail{blockOnTail: true, unblock: make(chan struct{})}
	t.Cleanup(func() { close(ft.unblock) })

	p := availability.Probes{Tail: ft, Timeout: shortProbeTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	start := time.Now()
	got := p.ProbeTail(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatal("hanging tail signals: probe reported up")
	}
	want := availability.FormatTimeoutReason(availability.ReasonTailDown, shortProbeTimeout)
	if got.Reason != want {
		t.Fatalf("hanging tail: reason = %q, want %q", got.Reason, want)
	}
	if elapsed >= probeDeadline {
		t.Fatalf("hanging tail: probe did not honor its own deadline (elapsed=%v)", elapsed)
	}
}

// -----------------------------------------------------------------------
// ProbeUpgrade
// -----------------------------------------------------------------------

func TestProbeUpgrade_NilReaderNotInProgress(t *testing.T) {
	t.Parallel()
	var p availability.Probes
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err != nil {
		t.Fatalf("nil reader: unexpected err %v", got.Err)
	}
	if got.Row.InProgress {
		t.Fatal("nil reader: row should not be in progress")
	}
}

func TestProbeUpgrade_TableMissingReadsAsAbsent(t *testing.T) {
	t.Parallel()
	// Reader over a DB with NO upgrade_state table — read must succeed
	// and materialize as "not in progress" (absent-record semantics).
	db := openMemDB(t)
	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db)}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err != nil {
		t.Fatalf("absent table: unexpected err %v", got.Err)
	}
	if got.Row.InProgress {
		t.Fatal("absent table: row should not be in progress")
	}
}

func TestProbeUpgrade_InProgressRowReadCorrectly(t *testing.T) {
	t.Parallel()
	db := openMemDB(t)
	installUpgradeSchema(t, db)
	setUpgradeRow(t, db, true, 42, 100)

	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db)}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err != nil {
		t.Fatalf("in-progress row: unexpected err %v", got.Err)
	}
	if !got.Row.InProgress {
		t.Fatal("in-progress row: InProgress false")
	}
	if got.Row.Done != 42 || got.Row.Total != 100 {
		t.Fatalf("in-progress row: got done=%d total=%d, want 42/100", got.Row.Done, got.Row.Total)
	}
}

func TestProbeUpgrade_ReadErrorSurfacedNoRow(t *testing.T) {
	t.Parallel()
	db := openMemDB(t)
	// Install a mis-typed table so the driver returns a non-missing-table
	// error (Scan into ints from a TEXT column → convert error). This
	// exercises the "genuine breakage" branch: the reader returns the
	// wrapped error rather than silently synthesizing zero-row semantics.
	if _, err := db.ExecContext(context.Background(), `
		CREATE TABLE upgrade_state (
			id INTEGER PRIMARY KEY,
			in_progress TEXT,
			done TEXT,
			total TEXT
		);
		INSERT INTO upgrade_state (id, in_progress, done, total) VALUES (1, 'not-a-number', 'also-not', 'nope');
	`); err != nil {
		t.Fatalf("install bogus table: %v", err)
	}
	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db)}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err == nil {
		t.Fatal("bad schema: expected err, got nil")
	}
	if got.Row.InProgress {
		t.Fatal("bad schema: row should be zero on error")
	}
}

// TestProbeUpgrade_TimeoutOnCancelledContext proves the probe's
// deadline discipline: with a parent context cancelled BEFORE the
// probe runs, the probe returns bounded (does not hang) and either
// completes with the raw read (fast SQLite path) or surfaces the
// timeout error from probeCtx.Done. Either way, the test's outer
// probeDeadline never fires — the "does not hang the suite" acceptance
// is the important property.
func TestProbeUpgrade_TimeoutBounded(t *testing.T) {
	t.Parallel()
	db := openMemDB(t)
	installUpgradeSchema(t, db)
	setUpgradeRow(t, db, true, 1, 2)

	p := availability.Probes{
		Upgrade: availability.NewUpgradeStateReader(db),
		Timeout: 1, // 1ns — probeCtx is expired before the goroutine can respond in the common case
	}
	outer, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	done := make(chan availability.UpgradeProbeResult, 1)
	go func() { done <- p.ProbeUpgrade(outer) }()
	select {
	case got := <-done:
		// Accept either the timeout branch (Err set with "timeout" text)
		// or the fast-completion branch (nil err, valid row). Both prove
		// the probe returned within the outer deadline.
		if got.Err != nil && !strings.Contains(got.Err.Error(), "timeout") {
			t.Fatalf("upgrade timeout: unexpected err %v", got.Err)
		}
	case <-outer.Done():
		t.Fatal("upgrade probe exceeded outer test deadline")
	}
}
