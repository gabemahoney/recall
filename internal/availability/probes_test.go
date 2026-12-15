package availability_test

// Tests: the timeout-bounded health probes
// and the ingest-source signal.
//
// Coverage:
//
//   - ProbeDB          — healthy (real SQLite ping), nil handle, closed
//                        handle (ping error).
//   - ProbeEmbedder    — healthy, nil seam, error, hanging seam →
//                        timeout with FormatTimeoutReason suffix.
//   - ProbeChunker     — healthy, nil seam, error, hanging seam →
//                        timeout.
//   - ProbeIngestSource — up with IngestSourceConfigured, down with
//                        ReasonNoIngestSource without it (the zero
//                        value); Status carries it into the ingest path
//                        only, behind the chunker.
//   - ProbeUpgrade     — no-record (zero row), in-progress row read
//                        correctly, read error (bad handle), hanging
//                        reader → timeout Err.
//   - Catch-Up — snapshot mapping, failure omission, panic logging,
//     cancellation and joined late completion, once per status and never
//     from a query or ingest gate.
//   - ProbeConnectors — nil seam, records judged on the
//                        injected clock (and the wall clock when none is
//                        injected), read error, hanging source → timeout
//                        Err, panicking source → Err and a log entry; a
//                        time-dependent source (ConnectorHealthAtSource)
//                        read at the injected clock's time.
//   - Connector fan-out — Status applies the connector rules (with an
//                        ingest source configured, as in every
//                        connector deployment); the query and ingest
//                        refusal gates (and QueryVerdict) never read
//                        connector health.
//   - Semantic search off — status and both gates skip sidecars while
//                        preserving DB, upgrade and status connector reads.
//   - Panic recovery — a dependency call that panics inside
//                        each probe's supervised goroutine. A bool probe
//                        reports down with its usual reason, and the
//                        upgrade probe reports an Err. Each writes one
//                        entry, with a stack, to Probes.Log, and a nil Log
//                        is safe. With every dependency panicking at once,
//                        Status still returns: the upgrade signal is not
//                        read as in progress, and the five concurrent
//                        entries (connector health included) arrive as
//                        five whole Writes.
//   - Repeated panics — one stack per probe, concurrent burst suppression,
//                        and recurring single-line summaries on the probe clock.
//
// Deadline-based hang verification: every timeout case configures a
// small per-probe deadline and runs the probe under a bounded
// context.WithTimeout that would fire well after the probe's own
// deadline. If the probe fails to honour its deadline, the outer
// context deadline fires and the test reports a controlled failure —
// so a regression never wall-clock-hangs the suite.
//
// Reason strings compare against the exported availability.*
// constants; no bare literals.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// probeDeadline caps each probe call that testkit.ProbeBackstopTimeout
// does not bound at a value FAR above shortProbeTimeout, the per-probe
// timeout of the hang / timeout tests. If a probe misbehaves, the test's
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

// fakeConnectorHealth implements availability.ConnectorHealthSource. It
// counts its reads and returns records and err; when block is set it
// blocks until its context ends, to prove the probe's own deadline.
type fakeConnectorHealth struct {
	records []availability.ConnectorHealthRecord
	err     error
	block   bool
	reads   atomic.Int32
}

func (f *fakeConnectorHealth) ConnectorHealth(ctx context.Context) ([]availability.ConnectorHealthRecord, error) {
	f.reads.Add(1)
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.records, f.err
}

// fixedClock returns a Probes.Now that always reads now.
func fixedClock(now time.Time) func() time.Time { return func() time.Time { return now } }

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
	p := availability.Probes{DB: db, Timeout: testkit.ProbeBackstopTimeout}

	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
	p := availability.Probes{DB: db, Timeout: testkit.ProbeBackstopTimeout}

	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
		Timeout:  testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
		Timeout:  testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
		Timeout: testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
		Timeout: testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
// ProbeIngestSource
// -----------------------------------------------------------------------

// TestProbeIngestSource pins the signal: up with no reason when the
// deployment has an ingest source, down with ReasonNoIngestSource when
// it has none. The zero value has none, as open mode, a config error
// and a provider built without a deployment do.
func TestProbeIngestSource(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		probe *availability.Probes
		want  availability.ProbeResult
	}{
		{"configured_up", &availability.Probes{IngestSourceConfigured: true}, availability.ProbeResult{Up: true}},
		{"zero_value_down", &availability.Probes{}, availability.ProbeResult{Reason: availability.ReasonNoIngestSource}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.probe.ProbeIngestSource(); got != tc.want {
				t.Fatalf("ProbeIngestSource = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestProbesStatus_IngestSource runs the full fan-out with every I/O
// dependency healthy apart from the chunker where a row says so. With
// no ingest source the ingest path reads ReasonNoIngestSource and the
// query path stays operational, a down chunker names the ingest path
// ahead of it, and an ingest source leaves both operational. Neither
// refusal gate fires on it: a query is served, and an ingest write (an
// annotate in open mode) is not refused.
func TestProbesStatus_IngestSource(t *testing.T) {
	t.Parallel()
	ok := hcFunc(func(context.Context) error { return nil })
	down := hcFunc(func(context.Context) error { return errors.New("upstream fake failure") })
	operational := availability.PathStatus{State: availability.StateOperational}
	cases := []struct {
		name       string
		configured bool
		chunker    availability.HealthChecker
		wantIngest availability.PathStatus
	}{
		{"configured_all_up", true, ok, operational},
		{"no_ingest_source", false, ok,
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}},
		{"chunker_down_beats_no_ingest_source", false, down,
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := availability.Probes{
				DB:                     openMemDB(t),
				Embedder:               ok,
				Chunker:                tc.chunker,
				IngestSourceConfigured: tc.configured,
				Timeout:                testkit.ProbeBackstopTimeout,
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			got := p.Status(ctx)
			if got.Ingest != tc.wantIngest {
				t.Errorf("Ingest = %+v, want %+v", got.Ingest, tc.wantIngest)
			}
			if got.Query != operational {
				t.Errorf("Query = %+v, want operational: the ingest source never gates the query path", got.Query)
			}
			if reason, refuse := p.QueryRefusalReason(ctx); refuse {
				t.Errorf("QueryRefusalReason refused (%q), want no refusal", reason)
			}
			if reason, refuse := p.IngestRefusalReason(ctx); refuse {
				t.Errorf("IngestRefusalReason refused (%q), want no refusal", reason)
			}
		})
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

// Catch-Up is status-only I/O: failures omit just its block, and gates do
// not read it. Compare whole statuses so unrelated metadata cannot drift.
func TestProbes_CatchUpReadOutcomesAndGates(t *testing.T) {
	t.Parallel()
	for _, outcome := range []string{"nil", "absent", "progress", "error", "panic"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
			defer cancel()
			log := &probeLog{}
			db := openMemDB(t)
			provider := func(reader availability.CatchUpReader) *availability.Probes {
				return &availability.Probes{
					DB: db, Embedder: hcFunc(func(context.Context) error { return nil }),
					Chunker:                hcFunc(func(context.Context) error { return nil }),
					IngestSourceConfigured: true, Timeout: testkit.ProbeBackstopTimeout,
					Connectors: &fakeConnectorHealth{records: []availability.ConnectorHealthRecord{connRec(instWork, stateAuth, time.Minute)}},
					Now:        fixedClock(connNow), Log: log, CatchUp: reader,
				}
			}
			baseline := provider(nil).Status(ctx)
			snapshot := availability.CatchUpSnapshot{InProgress: true, Total: 11, Remaining: 4}
			var calls atomic.Int32
			var reader availability.CatchUpReader
			if outcome != "nil" {
				reader = func(context.Context) (availability.CatchUpSnapshot, error) {
					calls.Add(1)
					switch outcome {
					case "absent":
						return availability.CatchUpSnapshot{}, nil
					case "error":
						return snapshot, errors.New("private Catch-Up read detail")
					case "panic":
						raiseProbePanic()
					}
					return snapshot, nil
				}
			}
			p := provider(reader)
			want := baseline
			if outcome == "progress" {
				want.CatchUp = &availability.CatchUpProgress{InProgress: true, Done: 7, Total: 11}
			}
			for read := 1; read <= 2; read++ {
				got := p.Status(ctx)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("status = %+v, want %+v", got, want)
				}
				// The exact JSON comparison also excludes private error/panic details.
				gotJSON, _ := decode(t, got)
				wantJSON, _ := decode(t, want)
				if gotJSON != wantJSON {
					t.Fatalf("status JSON = %s, want %s", gotJSON, wantJSON)
				}
				wantCalls := int32(read)
				if outcome == "nil" {
					wantCalls = 0
				}
				if calls.Load() != wantCalls {
					t.Fatalf("reader calls = %d, want %d", calls.Load(), wantCalls)
				}
			}
			before := calls.Load()
			if got := p.QueryVerdict(ctx); got != availability.QueryVerdictOf(baseline) {
				t.Errorf("query verdict = %+v, want baseline", got)
			}
			wantReason, wantRefuse := availability.QueryRefusalReason(baseline)
			if reason, refuse := p.QueryRefusalReason(ctx); reason != wantReason || refuse != wantRefuse {
				t.Errorf("query refusal = (%q, %v), want (%q, %v)", reason, refuse, wantReason, wantRefuse)
			}
			wantReason, wantRefuse = availability.IngestRefusalReason(baseline)
			if reason, refuse := p.IngestRefusalReason(ctx); reason != wantReason || refuse != wantRefuse {
				t.Errorf("ingest refusal = (%q, %v), want (%q, %v)", reason, refuse, wantReason, wantRefuse)
			}
			if calls.Load() != before {
				t.Fatalf("gates invoked Catch-Up reader %d times", calls.Load()-before)
			}
			entries := log.entries()
			if outcome == "panic" {
				if len(entries) != 1 {
					t.Fatalf("panic log entries = %d, want one stack", len(entries))
				}
				assertProbePanicEntry(t, entries[0], "catch-up")
			} else if len(entries) != 0 {
				t.Fatalf("unexpected probe logs: %v", entries)
			}
		})
	}
}

// The bubble joins the supervised goroutine, including delivery after the
// caller has left. An unbuffered late send would deadlock this test.
func TestProbes_CatchUpCancellationAndLateCompletion(t *testing.T) {
	for _, cause := range []string{"deadline", "cancel", "late panic"} {
		t.Run(cause, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
				defer cancel()
				baseline := (&availability.Probes{Timeout: testkit.ProbeBackstopTimeout}).Status(ctx)
				log := &probeLog{}
				p := &availability.Probes{Timeout: testkit.ProbeBackstopTimeout, Log: log}
				if cause != "cancel" {
					p.Timeout = shortProbeTimeout
				}
				started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
				releaseReader := sync.OnceFunc(func() { close(release) })
				defer func() { releaseReader(); <-returned }()
				observed := make(chan error, 1)
				p.CatchUp = func(cctx context.Context) (availability.CatchUpSnapshot, error) {
					defer close(returned)
					close(started)
					_ = blockingHC(t).Health(cctx)
					observed <- cctx.Err()
					<-release
					if cause == "late panic" {
						raiseProbePanic()
					}
					return availability.CatchUpSnapshot{InProgress: true, Total: 9, Remaining: 2}, nil
				}
				result := make(chan availability.Status, 1)
				go func() { result <- p.Status(ctx) }()
				<-started
				if cause == "cancel" {
					cancel()
				}
				if got := <-result; !reflect.DeepEqual(got, baseline) {
					t.Errorf("cancelled read changed status: %+v, want %+v", got, baseline)
				}
				wantErr := context.DeadlineExceeded
				if cause == "cancel" {
					wantErr = context.Canceled
				} else if ctx.Err() != nil {
					t.Error("Catch-Up waited for the outer deadline instead of its per-probe deadline")
				}
				if err := <-observed; !errors.Is(err, wantErr) {
					t.Errorf("reader context = %v, want %v", err, wantErr)
				}
				releaseReader()
				<-returned
				synctest.Wait()
				if cause == "late panic" {
					entries := log.entries()
					if len(entries) != 1 {
						t.Fatalf("late panic log entries = %d, want one", len(entries))
					}
					assertProbePanicEntry(t, entries[0], "catch-up")
				}
			})
		})
	}
}

func TestProbeUpgrade_TableMissingReadsAsAbsent(t *testing.T) {
	t.Parallel()
	// Reader over a DB with NO upgrade_state table — read must succeed
	// and materialize as "not in progress" (absent-record semantics).
	db := openMemDB(t)
	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db), Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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

	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db), Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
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
	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(db), Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err == nil {
		t.Fatal("bad schema: expected err, got nil")
	}
	if !strings.Contains(got.Err.Error(), "read upgrade state") {
		t.Errorf("bad schema: Err = %v, want the reader's read error, not a timeout", got.Err)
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

// -----------------------------------------------------------------------
// ProbeConnectors
// -----------------------------------------------------------------------

// probeNow is the injected connector-health clock's time.
var probeNow = time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)

// TestProbeConnectors_ReadOutcome pins what the probe hands the
// aggregator: nothing at all without a seam (no block, no rule), and
// otherwise the source's records or its error, stamped with the
// injected clock's time.
func TestProbeConnectors_ReadOutcome(t *testing.T) {
	t.Parallel()
	records := []availability.ConnectorHealthRecord{
		{Name: testkit.ConnectorsInstanceHome, Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: probeNow.Add(-time.Minute)},
		{Name: testkit.ConnectorsInstanceWork},
	}
	readErr := errors.New("connector health read failed")
	cases := []struct {
		name   string
		source availability.ConnectorHealthSource
		want   availability.ConnectorProbeResult
	}{
		{"nil_seam_zero_result", nil, availability.ConnectorProbeResult{}},
		{"records_on_injected_clock", &fakeConnectorHealth{records: records}, availability.ConnectorProbeResult{Records: records, Now: probeNow}},
		{"no_enabled_instance", &fakeConnectorHealth{}, availability.ConnectorProbeResult{Now: probeNow}},
		{"read_error_surfaced", &fakeConnectorHealth{err: readErr}, availability.ConnectorProbeResult{Now: probeNow, Err: readErr}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := availability.Probes{Connectors: tc.source, Now: fixedClock(probeNow), Timeout: testkit.ProbeBackstopTimeout}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			got := p.ProbeConnectors(ctx)
			if !slices.Equal(got.Records, tc.want.Records) || !got.Now.Equal(tc.want.Now) || !errors.Is(got.Err, tc.want.Err) {
				t.Fatalf("ProbeConnectors = %+v, want %+v", got, tc.want)
			}
			if tc.want.Err == nil && got.Err != nil {
				t.Fatalf("ProbeConnectors Err = %v, want nil", got.Err)
			}
		})
	}
}

// fakeConnectorHealthAt is a fakeConnectorHealth that also implements
// availability.ConnectorHealthAtSource: it records the time it was read
// at and returns atRecords (and err) from that read.
type fakeConnectorHealthAt struct {
	fakeConnectorHealth
	atRecords []availability.ConnectorHealthRecord
	mu        sync.Mutex
	at        []time.Time
}

func (f *fakeConnectorHealthAt) ConnectorHealthAt(_ context.Context, now time.Time) ([]availability.ConnectorHealthRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = append(f.at, now)
	return f.atRecords, f.err
}

// TestProbeConnectors_TimeDependentSourceReadAtTheProbesClock pins the
// optional time-dependent read (the request counts' 60-minute window): a source implementing ConnectorHealthAtSource is read once,
// through ConnectorHealthAt, at the injected clock's time (the same time
// the result is stamped with), and its plain ConnectorHealth is never
// read; an error is surfaced as from a plain source.
func TestProbeConnectors_TimeDependentSourceReadAtTheProbesClock(t *testing.T) {
	t.Parallel()
	counts := []availability.ConnectorRequestCount{{Method: "test.history", Last60Minutes: 5, BusiestMinute: 2}}
	credentials := []availability.ConnectorCredentialStatus{{Key: testkit.SecretsTokenKey, RequestCounts: counts}}
	atRecords := []availability.ConnectorHealthRecord{{Name: testkit.ConnectorsInstanceWork, Credentials: &credentials}}
	plain := []availability.ConnectorHealthRecord{{Name: testkit.ConnectorsInstanceHome}}
	readErr := errors.New("connector health read failed")
	cases := []struct {
		name string
		err  error
		want []availability.ConnectorHealthRecord
	}{
		{"records", nil, atRecords},
		{"read_error_surfaced", readErr, atRecords},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := &fakeConnectorHealthAt{fakeConnectorHealth: fakeConnectorHealth{records: plain, err: tc.err}, atRecords: atRecords}
			p := availability.Probes{Connectors: src, Now: fixedClock(probeNow), Timeout: testkit.ProbeBackstopTimeout}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			got := p.ProbeConnectors(ctx)
			src.mu.Lock()
			at := slices.Clone(src.at)
			src.mu.Unlock()
			if len(at) != 1 || !at[0].Equal(probeNow) || src.reads.Load() != 0 {
				t.Fatalf("reads: ConnectorHealthAt at %v, ConnectorHealth %d times; want one ConnectorHealthAt at %v and no plain read",
					at, src.reads.Load(), probeNow)
			}
			if !got.Now.Equal(probeNow) || !errors.Is(got.Err, tc.err) || (tc.err == nil && (got.Err != nil || !slices.Equal(got.Records, tc.want))) {
				t.Fatalf("ProbeConnectors = %+v, want records %+v (err %v) stamped %v", got, tc.want, tc.err, probeNow)
			}
		})
	}
}

// TestProbeConnectors_NilClockUsesWallClock pins the default clock: with
// no Now injected, the records are judged on the wall clock.
func TestProbeConnectors_NilClockUsesWallClock(t *testing.T) {
	t.Parallel()
	p := availability.Probes{Connectors: &fakeConnectorHealth{}}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()
	before := time.Now()
	got := p.ProbeConnectors(ctx)
	after := time.Now()
	if got.Now.Before(before) || got.Now.After(after) {
		t.Fatalf("ProbeConnectors Now = %v, want the wall clock (between %v and %v)", got.Now, before, after)
	}
}

func TestProbeConnectors_HangingTimeout(t *testing.T) {
	t.Parallel()
	p := availability.Probes{
		Connectors: &fakeConnectorHealth{block: true},
		Timeout:    shortProbeTimeout,
		Now:        fixedClock(probeNow),
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeDeadline)
	defer cancel()

	start := time.Now()
	got := p.ProbeConnectors(ctx)
	elapsed := time.Since(start)

	if got.Err == nil {
		t.Fatal("hanging connector health: Err is nil, want a probe error")
	}
	if got.Records != nil {
		t.Fatalf("hanging connector health: Records = %+v, want none", got.Records)
	}
	if elapsed >= probeDeadline {
		t.Fatalf("hanging connector health: probe did not honor its own deadline (elapsed=%v)", elapsed)
	}
	// The aggregator turns the failed read into its reason, whatever the
	// error text.
	status := availability.AggregateConnectors(availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}, got)
	if status.Ingest.Reason != availability.ReasonConnectorHealthUnavailable {
		t.Fatalf("hanging connector health: ingest reason = %q, want %q", status.Ingest.Reason, availability.ReasonConnectorHealthUnavailable)
	}
}

// TestStatus_AppliesConnectorRules runs the full fan-out with the
// connector seam wired and an ingest source configured, as in every
// connector deployment: the health block is attached and the connector
// records alone decide the ingest path.
func TestStatus_AppliesConnectorRules(t *testing.T) {
	t.Parallel()
	recent := probeNow.Add(-time.Minute)
	cases := []struct {
		name       string
		records    []availability.ConnectorHealthRecord
		wantIngest availability.PathStatus
	}{
		{"healthy_instance_operational",
			[]availability.ConnectorHealthRecord{{Name: testkit.ConnectorsInstanceWork, Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: recent}},
			availability.PathStatus{State: availability.StateOperational}},
		{"auth_instance_not_operational",
			[]availability.ConnectorHealthRecord{{Name: testkit.ConnectorsInstanceWork, Recorded: true, State: availability.ConnectorStateAuth, LastSuccessfulCycleAt: recent}},
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatConnectorAuthReason(testkit.ConnectorsInstanceWork)}},
	}
	ok := hcFunc(func(context.Context) error { return nil })
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := availability.Probes{
				DB:                     openMemDB(t),
				Embedder:               ok,
				Chunker:                ok,
				IngestSourceConfigured: true,
				Connectors:             &fakeConnectorHealth{records: tc.records},
				Now:                    fixedClock(probeNow),
				Timeout:                testkit.ProbeBackstopTimeout,
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			got := p.Status(ctx)
			if got.Ingest != tc.wantIngest {
				t.Fatalf("Ingest = %+v, want %+v", got.Ingest, tc.wantIngest)
			}
			if got.Query.State != availability.StateOperational {
				t.Fatalf("Query = %+v, want operational", got.Query)
			}
			if len(got.Connectors) != 1 || got.Connectors[0].Name != testkit.ConnectorsInstanceWork {
				t.Fatalf("Connectors = %+v, want the one work entry", got.Connectors)
			}
		})
	}
}

// TestRefusalGates_SkipConnectorHealthRead pins that the query and
// ingest refusal gates, which run on every query and every ingest Emit,
// never read connector health, and that an instance in auth error
// refuses neither. Status reads it once.
func TestRefusalGates_SkipConnectorHealthRead(t *testing.T) {
	t.Parallel()
	ok := hcFunc(func(context.Context) error { return nil })
	src := &fakeConnectorHealth{records: []availability.ConnectorHealthRecord{
		{Name: testkit.ConnectorsInstanceWork, Recorded: true, State: availability.ConnectorStateAuth, LastSuccessfulCycleAt: probeNow},
	}}
	p := availability.Probes{
		DB:                     openMemDB(t),
		Embedder:               ok,
		Chunker:                ok,
		IngestSourceConfigured: true,
		Connectors:             src,
		Now:                    fixedClock(probeNow),
		Timeout:                testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	if reason, refuse := p.QueryRefusalReason(ctx); refuse {
		t.Errorf("QueryRefusalReason refused (%q), want no refusal", reason)
	}
	if reason, refuse := p.IngestRefusalReason(ctx); refuse {
		t.Errorf("IngestRefusalReason refused (%q), want no refusal", reason)
	}
	if n := src.reads.Load(); n != 0 {
		t.Fatalf("refusal gates read connector health %d times, want 0", n)
	}
	if v := p.QueryVerdict(ctx); v != (availability.QueryVerdict{}) {
		t.Errorf("QueryVerdict = %+v, want the zero verdict", v)
	}
	if n := src.reads.Load(); n != 0 {
		t.Fatalf("QueryVerdict read connector health %d times, want 0", n)
	}
	_ = p.Status(ctx)
	if n := src.reads.Load(); n != 1 {
		t.Fatalf("Status read connector health %d times, want 1", n)
	}
}

// TestProbes_QueryVerdict pins Probes.QueryVerdict, the core query
// gate's checker, on the one case its own wiring decides: an
// embedder outage reported by the real probe fan-out reaches the verdict
// as a refusal with the embedder's reason and the embedder-only fact.
// The verdict's other rows (timeout reason, precedence, operational) are
// QueryVerdictOf's, pinned in aggregator_test.go.
func TestProbes_QueryVerdict(t *testing.T) {
	t.Parallel()
	ok := hcFunc(func(context.Context) error { return nil })
	down := hcFunc(func(context.Context) error { return errors.New("upstream fake failure") })
	p := availability.Probes{DB: openMemDB(t), Embedder: down, Chunker: ok, IngestSourceConfigured: true, Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	want := availability.QueryVerdict{Reason: availability.ReasonEmbedderDown, Refuse: true, EmbedderOnlyOutage: true}
	if got := p.QueryVerdict(ctx); got != want {
		t.Fatalf("QueryVerdict = %+v, want %+v", got, want)
	}
}

// Off skips expensive sidecar calls, but preserves every remaining signal
// and the ingest gate's narrower upgrade-only refusal.
func TestProbes_SemanticSearchOffFanoutAndGates(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		dbDown       bool
		upgrading    bool
		noSource     bool
		queryReason  string
		ingestReason string
	}{
		{name: "connector auth", ingestReason: availability.FormatConnectorAuthReason(testkit.ConnectorsInstanceWork)},
		{name: "no ingest source", noSource: true, ingestReason: availability.ReasonNoIngestSource},
		{name: "database down", dbDown: true, queryReason: availability.ReasonDatabaseUnavailable, ingestReason: availability.ReasonDatabaseUnavailable},
		{name: "upgrade beats database", dbDown: true, upgrading: true, queryReason: availability.ReasonUpgradeInProgress, ingestReason: availability.ReasonUpgradeInProgress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := openMemDB(t)
			upgradeDB := openMemDB(t)
			installUpgradeSchema(t, upgradeDB)
			setUpgradeRow(t, upgradeDB, tc.upgrading, 0, 0)
			if tc.dbDown {
				db = nil
			}
			var embedCalls, chunkCalls, catchUpCalls atomic.Int32
			connectors := &fakeConnectorHealth{records: []availability.ConnectorHealthRecord{
				{Name: testkit.ConnectorsInstanceWork, Recorded: true, State: availability.ConnectorStateAuth, LastSuccessfulCycleAt: probeNow},
			}}
			p := &availability.Probes{
				SemanticSearchOff: true, DB: db, Upgrade: availability.NewUpgradeStateReader(upgradeDB),
				Embedder: hcFunc(func(context.Context) error { embedCalls.Add(1); return nil }),
				Chunker:  hcFunc(func(context.Context) error { chunkCalls.Add(1); return nil }),
				CatchUp: func(context.Context) (availability.CatchUpSnapshot, error) {
					catchUpCalls.Add(1)
					return availability.CatchUpSnapshot{InProgress: true, Total: 3, Remaining: 1}, nil
				},
				IngestSourceConfigured: !tc.noSource, Connectors: connectors,
				Now: fixedClock(probeNow), Timeout: testkit.ProbeBackstopTimeout,
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			got := p.Status(ctx)
			wantQuery := availability.PathStatus{State: availability.StateOperational}
			if tc.queryReason != "" {
				wantQuery = availability.PathStatus{State: availability.StateNotOperational, Reason: tc.queryReason}
			}
			wantIngest := availability.PathStatus{State: availability.StateNotOperational, Reason: tc.ingestReason}
			if got.Query != wantQuery || got.Ingest != wantIngest {
				t.Errorf("paths = {%+v, %+v}, want {%+v, %+v}", got.Query, got.Ingest, wantQuery, wantIngest)
			}
			if got.SemanticSearch == nil || *got.SemanticSearch != (availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff}) {
				t.Errorf("semantic search = %+v, want off with its exact reason", got.SemanticSearch)
			}
			if len(got.Connectors) != 1 || got.Connectors[0].State != availability.ConnectorStateAuth {
				t.Errorf("connector status = %+v, want the auth record", got.Connectors)
			}
			wantVerdict := availability.QueryVerdict{SemanticSearchOff: true, Refuse: tc.queryReason != "", Reason: tc.queryReason}
			if got := p.QueryVerdict(ctx); got != wantVerdict {
				t.Errorf("query verdict = %+v, want %+v", got, wantVerdict)
			}
			if reason, refuse := p.QueryRefusalReason(ctx); reason != tc.queryReason || refuse != wantVerdict.Refuse {
				t.Errorf("query gate = (%q, %v), want (%q, %v)", reason, refuse, tc.queryReason, wantVerdict.Refuse)
			}
			wantIngestReason := ""
			if tc.upgrading {
				wantIngestReason = availability.ReasonUpgradeInProgress
			}
			if reason, refuse := p.IngestRefusalReason(ctx); reason != wantIngestReason || refuse != tc.upgrading {
				t.Errorf("ingest gate = (%q, %v), want (%q, %v)", reason, refuse, wantIngestReason, tc.upgrading)
			}
			if embedCalls.Load() != 0 || chunkCalls.Load() != 0 {
				t.Errorf("off called sidecars: embedder=%d chunker=%d", embedCalls.Load(), chunkCalls.Load())
			}
			if calls := catchUpCalls.Load(); calls != 0 {
				t.Errorf("off status/gates called Catch-Up %d times, want zero", calls)
			}
			if got := connectors.reads.Load(); got != 1 {
				t.Errorf("connector reads = %d, want one status read and no gate reads", got)
			}
		})
	}
}

// -----------------------------------------------------------------------
// Panic recovery
// -----------------------------------------------------------------------

// injectedProbePanic is the value every panicking dependency panics with.
// A regression that stops recovering crashes the test binary, and this
// value in the crash output names the cause.
const injectedProbePanic = "injected probe panic"

// probePanicFrame is how raiseProbePanic appears in a goroutine stack. A
// logged entry must contain it: it shows the stack was taken while the
// panicking frames were still live.
const probePanicFrame = "availability_test.raiseProbePanic("

// raiseProbePanic is the named frame every injected probe panic comes from.
func raiseProbePanic() { panic(injectedProbePanic) }

// panicHC is a health seam whose check panics.
var panicHC = hcFunc(func(context.Context) error { raiseProbePanic(); return nil })

// panicConnector is a database driver whose every connection attempt
// panics. It stands in for a driver that panics mid-call, which ProbeDB
// (Ping) and ProbeUpgrade (Read) both reach through the *sql.DB they hold.
type panicConnector struct{}

func (panicConnector) Connect(context.Context) (driver.Conn, error) {
	raiseProbePanic()
	return nil, nil
}

func (c panicConnector) Driver() driver.Driver { return c }

func (panicConnector) Open(string) (driver.Conn, error) { raiseProbePanic(); return nil, nil }

// openPanicDB returns a *sql.DB whose every connection attempt panics.
func openPanicDB(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(panicConnector{})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// probeLog is a race-safe Probes.Log that keeps each Write call as a
// separate entry, so a test can assert that one recovered panic is one
// whole Write even when probes panic concurrently.
type probeLog struct {
	mu     sync.Mutex
	writes []string
}

func (l *probeLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.writes = append(l.writes, string(p))
	return len(p), nil
}

func (l *probeLog) entries() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.writes...)
}

// assertProbePanicEntry asserts entry names probe in its header line and
// carries the panic value and a stack reaching the panic site.
func assertProbePanicEntry(t *testing.T, entry, probe string) {
	t.Helper()
	header, _, _ := strings.Cut(entry, "\n")
	if !strings.Contains(header, probe) {
		t.Errorf("entry header %q does not name the %s probe", header, probe)
	}
	if !strings.Contains(header, injectedProbePanic) {
		t.Errorf("entry header %q does not carry the panic value %q", header, injectedProbePanic)
	}
	if !strings.Contains(entry, probePanicFrame) {
		t.Errorf("%s entry stack does not reach the panic site %q:\n%s", probe, probePanicFrame, entry)
	}
}

// Repeated calls share a per-probe log budget, including concurrent calls.
// Moving the existing probe clock permits a summary, never another stack.
func TestProbes_RepeatedPanicsLogOneStackThenSummaries(t *testing.T) {
	// Each provider owns an independent budget, even for the same probe names.
	for owner := range 2 {
		t.Run(fmt.Sprint(owner), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()
			clk := testkit.NewTestClock(time.Time{})
			log := &probeLog{}
			var healthy atomic.Bool
			hc := hcFunc(func(ctx context.Context) error {
				if healthy.Load() {
					return nil
				}
				return panicHC.Health(ctx)
			})
			p := &availability.Probes{
				Embedder: hc, Chunker: hc, Log: log,
				Now: clk.Now, Timeout: testkit.ProbeBackstopTimeout,
			}
			probes := []struct {
				name, reason string
				run          func(context.Context) availability.ProbeResult
			}{
				{"embedder", availability.ReasonEmbedderDown, p.ProbeEmbedder},
				{"chunker", availability.ReasonChunkerDown, p.ProbeChunker},
			}
			call := func(i int) {
				want := availability.ProbeResult{Reason: probes[i].reason}
				if healthy.Load() {
					want = availability.ProbeResult{Up: true}
				}
				if got := probes[i].run(ctx); got != want {
					t.Errorf("%s: result = %+v, want %+v", probes[i].name, got, want)
				}
			}
			burst := func() {
				var wg sync.WaitGroup
				for range 8 {
					for i := range probes {
						wg.Go(func() { call(i) })
					}
				}
				wg.Wait()
			}
			burst() // Race first use: exactly one stack and seven pending panics each.
			entries := log.entries()
			if len(entries) != len(probes) {
				t.Fatalf("first burst: log writes = %d, want %d", len(entries), len(probes))
			}
			slices.Sort(entries) // chunker before embedder, regardless of goroutine order.
			assertProbePanicEntry(t, entries[0], "chunker")
			assertProbePanicEntry(t, entries[1], "embedder")
			burst()
			if got := len(log.entries()); got != 2 {
				t.Fatalf("same-time burst: log writes = %d, want 2", got)
			}
			checkSummary := func(count int, since time.Time) {
				t.Helper()
				before := len(log.entries())
				for i := range probes {
					call(i)
				}
				var want []string
				for _, probe := range probes {
					want = append(want, fmt.Sprintf("recall availability: %s probe still panicking: %d additional panics since %s\n", probe.name, count, since.Format(time.RFC3339Nano)))
				}
				if got := log.entries()[before:]; !slices.Equal(got, want) {
					t.Errorf("summary entries = %q, want %q", got, want)
				}
			}
			for round, count := range []int{17, 10} {
				since := clk.Now()
				before := len(log.entries())
				clk.Advance(time.Minute - time.Nanosecond)
				for i := range probes {
					call(i)
				}
				if got := len(log.entries()); got != before {
					t.Fatalf("round %d: summary before one minute: %q", round, log.entries()[before:])
				}
				clk.Advance(time.Nanosecond)
				checkSummary(count, since) // Count includes the triggering panic.
				before = len(log.entries())
				burst()
				if got := len(log.entries()); got != before {
					t.Fatalf("round %d: same-time burst produced extra entries", round)
				}
			}
			since := clk.Now()
			before := len(log.entries())
			healthy.Store(true)
			clk.Advance(time.Hour)
			burst()
			if got := len(log.entries()); got != before {
				t.Fatal("quiet/success period emitted diagnostics")
			}
			healthy.Store(false)
			checkSummary(9, since) // Success preserves pending counts and never renews a stack.
		})
	}
}

// TestProbes_PanicReportsDownWithUsualReason pins recovery in the three
// bool probes. A panicking dependency reports the probe down with the same
// reason a failed check gives (not a timeout-suffixed one, so the result
// comes from the recovery, not the deadline), and logs one entry with a
// stack. A nil Log still contains the panic.
func TestProbes_PanicReportsDownWithUsualReason(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		probe      string
		probes     func(t *testing.T) *availability.Probes
		run        func(*availability.Probes, context.Context) availability.ProbeResult
		wantReason string
		nilLog     bool
	}{
		{
			name:       "database",
			probe:      "database",
			probes:     func(t *testing.T) *availability.Probes { return &availability.Probes{DB: openPanicDB(t)} },
			run:        (*availability.Probes).ProbeDB,
			wantReason: availability.ReasonDatabaseUnavailable,
		},
		{
			name:       "embedder",
			probe:      "embedder",
			probes:     func(*testing.T) *availability.Probes { return &availability.Probes{Embedder: panicHC} },
			run:        (*availability.Probes).ProbeEmbedder,
			wantReason: availability.ReasonEmbedderDown,
		},
		{
			name:       "chunker",
			probe:      "chunker",
			probes:     func(*testing.T) *availability.Probes { return &availability.Probes{Chunker: panicHC} },
			run:        (*availability.Probes).ProbeChunker,
			wantReason: availability.ReasonChunkerDown,
		},
		{
			name:       "embedder with nil Log",
			probe:      "embedder",
			probes:     func(*testing.T) *availability.Probes { return &availability.Probes{Embedder: panicHC} },
			run:        (*availability.Probes).ProbeEmbedder,
			wantReason: availability.ReasonEmbedderDown,
			nilLog:     true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			log := &probeLog{}
			p := tc.probes(t)
			p.Timeout = testkit.ProbeBackstopTimeout
			if !tc.nilLog {
				p.Log = log
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()

			got := tc.run(p, ctx)
			if got.Up {
				t.Fatalf("panicking %s: probe reported up", tc.probe)
			}
			if got.Reason != tc.wantReason {
				t.Fatalf("panicking %s: reason = %q, want %q", tc.probe, got.Reason, tc.wantReason)
			}
			if tc.nilLog {
				return
			}
			entries := log.entries()
			if len(entries) != 1 {
				t.Fatalf("panicking %s: Log got %d writes, want exactly 1 entry: %q", tc.probe, len(entries), entries)
			}
			assertProbePanicEntry(t, entries[0], tc.probe)
		})
	}
}

// TestProbeUpgrade_PanicReportsErr pins recovery in the upgrade probe. A
// reader that panics yields a probe error and a zero (not in progress) row,
// and one entry with a stack. The aggregator treats a probe error as "no
// upgrade in progress" (UpgradeProbeResult).
func TestProbeUpgrade_PanicReportsErr(t *testing.T) {
	t.Parallel()
	log := &probeLog{}
	p := availability.Probes{Upgrade: availability.NewUpgradeStateReader(openPanicDB(t)), Log: log, Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	got := p.ProbeUpgrade(ctx)
	if got.Err == nil {
		t.Fatal("panicking upgrade reader: Err is nil, want a probe error")
	}
	if !strings.Contains(got.Err.Error(), "panic") {
		t.Errorf("panicking upgrade reader: Err = %v, want the recovered-panic error, not a timeout or read error", got.Err)
	}
	if got.Row != (availability.UpgradeStateRow{}) {
		t.Errorf("panicking upgrade reader: Row = %+v, want the zero row", got.Row)
	}
	entries := log.entries()
	if len(entries) != 1 {
		t.Fatalf("panicking upgrade reader: Log got %d writes, want exactly 1 entry: %q", len(entries), entries)
	}
	assertProbePanicEntry(t, entries[0], "upgrade")
}

// panicConnectorHealth is a connector health source whose read panics.
type panicConnectorHealth struct{}

func (panicConnectorHealth) ConnectorHealth(context.Context) ([]availability.ConnectorHealthRecord, error) {
	raiseProbePanic()
	return nil, nil
}

// TestProbeConnectors_PanicReportsErr pins recovery in the connector
// health probe: a panicking source yields a probe error and no records,
// and one entry with a stack.
func TestProbeConnectors_PanicReportsErr(t *testing.T) {
	t.Parallel()
	log := &probeLog{}
	p := availability.Probes{Connectors: panicConnectorHealth{}, Log: log, Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	got := p.ProbeConnectors(ctx)
	if got.Err == nil || !strings.Contains(got.Err.Error(), "panic") {
		t.Fatalf("panicking connector health: Err = %v, want the recovered-panic error, not a timeout or read error", got.Err)
	}
	if got.Records != nil {
		t.Errorf("panicking connector health: Records = %+v, want none", got.Records)
	}
	entries := log.entries()
	if len(entries) != 1 {
		t.Fatalf("panicking connector health: Log got %d writes, want exactly 1 entry: %q", len(entries), entries)
	}
	assertProbePanicEntry(t, entries[0], "connector health")
}

// TestStatus_EveryProbePanickingIsContained runs the full Status fan-out
// with every dependency panicking at once. Status must still return, with
// the query and ingest paths down for the database. That reason also shows
// the upgrade probe's panic was not read as an upgrade in progress, which
// would outrank it, and that the connector health probe's panic did not
// replace it. The five concurrent entries must arrive as five whole
// Writes, one per probe (the ingest-source signal reads no dependency).
func TestStatus_EveryProbePanickingIsContained(t *testing.T) {
	t.Parallel()
	log := &probeLog{}
	db := openPanicDB(t)
	p := availability.Probes{
		DB:                     db,
		Embedder:               panicHC,
		Chunker:                panicHC,
		IngestSourceConfigured: true,
		Upgrade:                availability.NewUpgradeStateReader(db),
		Connectors:             panicConnectorHealth{},
		Log:                    log,
		Timeout:                testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()

	got := p.Status(ctx)
	want := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable}
	if got.Query != want || got.Ingest != want {
		t.Errorf("Status paths = query %+v, ingest %+v; want both %+v", got.Query, got.Ingest, want)
	}
	if got.Upgrade != nil {
		t.Errorf("Status.Upgrade = %+v, want nil: a panicking upgrade reader is not an upgrade in progress", got.Upgrade)
	}
	if got.Connectors != nil {
		t.Errorf("Status.Connectors = %+v, want nil: a panicking health read leaves the block out", got.Connectors)
	}

	entries := log.entries()
	probes := []string{"chunker", "connector health", "database", "embedder", "upgrade"} // sorted
	if len(entries) != len(probes) {
		t.Fatalf("Log got %d writes, want %d whole entries (one per probe): %q", len(entries), len(probes), entries)
	}
	var named []string
	for _, entry := range entries {
		header, _, _ := strings.Cut(entry, "\n")
		for _, probe := range probes {
			if strings.Contains(header, " "+probe+" ") {
				named = append(named, probe)
				assertProbePanicEntry(t, entry, probe)
			}
		}
	}
	slices.Sort(named)
	if !slices.Equal(named, probes) {
		t.Errorf("entries name probes %q, want each of %q exactly once", named, probes)
	}
}
