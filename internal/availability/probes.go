package availability

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/paniclog"
)

// DefaultProbeTimeout is the per-probe deadline. 500ms is long
// enough for a healthy loopback HTTP round-trip on a warm sidecar and
// a SQLite ping, and short enough that a hung dependency cannot stall
// the surface. Callers that need a different budget construct Probes
// with a non-zero Timeout field; the aggregator uses the default.
const DefaultProbeTimeout = 500 * time.Millisecond

// ProbeResult is the outcome of one binary health probe: up/down plus
// the operator-facing reason when down. Reason is empty when Up is
// true. The DB, embedder, chunker and ingest-source probes share this
// shape; the upgrade probe carries the durable row instead (see
// UpgradeProbeResult).
type ProbeResult struct {
	Up     bool
	Reason string
}

// UpgradeProbeResult is the upgrade probe's outcome: the durable row
// (zero when no upgrade) and a probe-level error when the read itself
// failed under the deadline. When Err is non-nil the caller treats the
// upgrade signal as unknown; the aggregator conservatively falls back
// to "no upgrade in progress" so a probe outage cannot itself trigger
// the upgrade-in-progress refusal path.
//
// Timeouts on this probe do NOT synthesize an upgrade — an in-progress
// upgrade is a POSITIVE signal (the writer set the flag), and a probe
// timeout means we couldn't read the state, not that a new upgrade
// started.
type UpgradeProbeResult struct {
	Row UpgradeStateRow
	Err error
}

// CatchUpSnapshot is the status input from one read snapshot of the semantic
// Catch-Up record and both outstanding counts. The store-backed adapter owns
// reading and summing those counts; availability owns only display projection.
type CatchUpSnapshot struct {
	InProgress bool
	Total      int64
	Remaining  int64
}

// CatchUpReader reads semantic Catch-Up without writing or migrating state.
// It must honour ctx; serve wires the same adapter for both provider lifetimes.
type CatchUpReader func(ctx context.Context) (CatchUpSnapshot, error)

// CatchUpProbeResult carries the snapshot, or an error that omits only progress.
// Neither the read's outcome nor its detail affects an availability gate.
type CatchUpProbeResult struct {
	Snapshot CatchUpSnapshot
	Err      error
}

// HealthChecker is the narrow interface a probe uses for a sidecar
// health check. The TEI and llama-server clients' Health methods satisfy
// this interface at the wiring layer, so this package holds no HTTP concern
// itself. Any error → down; nil error → up.
type HealthChecker interface {
	Health(ctx context.Context) error
}

// HealthCheckFunc adapts an ordinary function into a HealthChecker.
// The wiring layer uses this for in-process health checks through the
// same narrow shape as the sidecar clients' Health methods.
type HealthCheckFunc func(ctx context.Context) error

// Health implements HealthChecker.
func (f HealthCheckFunc) Health(ctx context.Context) error { return f(ctx) }

// ConnectorHealthSource is the connector-health seam: it
// reads the durable per-instance health of the deployment's enabled
// instances. The serve package implements it over the store (this
// package imports neither core nor store). It returns one record per
// enabled instance, sorted by name, including instances with no
// recorded health; disabled instances are never returned.
type ConnectorHealthSource interface {
	ConnectorHealth(ctx context.Context) ([]ConnectorHealthRecord, error)
}

// ConnectorHealthAtSource is an optional extension of
// ConnectorHealthSource for a source whose records depend on the time
// they are read at (the per-method request counts of the last 60
// minutes). ProbeConnectors calls ConnectorHealthAt with the
// probes' clock (Probes.Now), the same time the connector rules are
// judged on, instead of ConnectorHealth.
type ConnectorHealthAtSource interface {
	ConnectorHealthSource
	ConnectorHealthAt(ctx context.Context, now time.Time) ([]ConnectorHealthRecord, error)
}

// ConnectorHealthRecord is one enabled instance's durable health as the
// source reads it.
type ConnectorHealthRecord struct {
	// Name is the instance name.
	Name string

	// Recorded reports whether the instance has recorded health. When
	// false, State, Line, LastSuccessfulCycleAt and RateLimited are zero.
	Recorded bool

	// State is the recorded state: ConnectorStateOK,
	// ConnectorStateDegraded, ConnectorStateBackfilling or an error class.
	State string

	// Line is the source line of a malformed_source state, or 0.
	Line int

	// LastSuccessfulCycleAt is zero when no cycle has succeeded.
	LastSuccessfulCycleAt time.Time

	// RateLimited is the recorded rate-limited flag.
	RateLimited bool

	// ThreadHorizon and ThreadRereadWindow are the instance's configured
	// thread-reply horizon and re-read window D, or zero when its kind
	// has none. They do not depend on Recorded.
	ThreadHorizon      time.Duration
	ThreadRereadWindow time.Duration

	// RescanWindow and RescanPeriod are the instance's configured
	// trailing-rescan window and period, or zero when its kind runs no
	// rescan. They do not depend on Recorded.
	RescanWindow time.Duration
	RescanPeriod time.Duration

	// Credentials are the configured names in configuration order, with
	// their recorded reports and per-method request figures. They do not
	// depend on Recorded. Aggregation derives the all-audience configured
	// and failing counts from this list before core applies admin scoping.
	// Nil (or empty) means the instance has no Credentials. A pointer
	// keeps the record comparable with ==.
	Credentials *[]ConnectorCredentialStatus

	// TenantID is the durably bound native Tenant, or empty when unbound.
	// It does not depend on Recorded or Credentials. Core scopes it to admin.
	TenantID string

	// CutoverPurge is the applicable kind's purge status, including pending
	// before a record exists. Nil means not applicable. It is independent of
	// Recorded and Credentials; core withholds the block from non-admins.
	// A pointer preserves record comparability; aggregation copies its data.
	CutoverPurge *ConnectorCutoverPurgeStatus

	// DMListExcluded are the poster IDs behind the instance's DM-list
	// warning, ascending; nil (or empty) when no bot is excluded. Only a
	// recorded instance has them. A pointer, so the record stays
	// comparable with ==.
	DMListExcluded *[]string
}

// ConnectorProbeResult is the connector-health probe's outcome: the
// records, the probe clock's time they are judged against, and a
// probe-level error when the read failed, timed out or panicked.
type ConnectorProbeResult struct {
	Records []ConnectorHealthRecord
	Now     time.Time
	Err     error
}

// Probes bundles the signal sources with the per-probe timeout.
// The zero value is not usable (no DB, no sidecars); the caller
// constructs it explicitly and passes it to the aggregator's Status
// fan-out. Any field may be nil — an unwired dependency probes down
// with the appropriate reason, so an early-boot process can still
// answer Status(). Use a *Probes for providers and gates; a Probes must
// not be copied after first use. Its fields must not change during use.
type Probes struct {
	// SemanticSearchOff holds the explicit process/invocation choice. Status
	// and both gates skip sidecar probes while off; zero preserves on behavior.
	SemanticSearchOff bool

	// DB is the SQLite handle. When nil, ProbeDB reports down with
	// ReasonDatabaseUnavailable.
	DB *sql.DB

	// Embedder is the TEI health seam. When nil, ProbeEmbedder reports
	// down with ReasonEmbedderDown.
	Embedder HealthChecker

	// Chunker is the llama-server health seam. When nil, ProbeChunker
	// reports down with ReasonChunkerDown.
	Chunker HealthChecker

	// IngestSourceConfigured reports that the deployment has an ingest
	// source: at least one connector instance is configured, enabled or
	// not, so the connector rules judge its ingest path. When
	// false (the zero value, like an unwired dependency: open mode, a
	// config error, and a provider built without a deployment),
	// ProbeIngestSource reports down with ReasonNoIngestSource.
	IngestSourceConfigured bool

	// Connectors reads the connector health of a connector deployment.
	// When nil there is no connector health block and no
	// connector ingest rule: open mode, and a config problem where the
	// enabled set is unknown.
	Connectors ConnectorHealthSource

	// Now is the clock for connector-health rules and panic summaries.
	// Nil uses time.Now. Tests inject a fixed clock.
	Now func() time.Time

	// Upgrade reads the canonical durable upgrade record. When nil,
	// ProbeUpgrade reports "no upgrade in progress" with no error.
	Upgrade *UpgradeStateReader

	// CatchUp reads semantic Catch-Up progress for full status only. A nil
	// reader, error, timeout or panic omits the block; refusal gates skip it.
	CatchUp CatchUpReader

	// Supervisor reads the supervisor block for the status
	// surfaces. When nil, Status carries no supervisor block. It is not
	// an availability signal: it never affects the query or ingest
	// path, and the refusal gates never read it.
	Supervisor *SupervisorStateReader

	// Timeout is the per-probe deadline. Zero uses
	// DefaultProbeTimeout.
	Timeout time.Duration

	// Log receives the first recovered panic's stack per named probe,
	// then counted summaries at paniclog.SummaryInterval (see recoverProbe).
	// Nil discards entries; recovery itself is installed either way.
	// The writer must support concurrent writes from different probes.
	Log io.Writer

	// Only the fixed probe names are keys; no process-global state survives
	// this provider. Pointer receivers keep method values and fan-out calls
	// on the same map instead of copying its synchronization state.
	panicLogs sync.Map // string -> *paniclog.Limiter
}

// timeout returns the effective per-probe deadline.
func (p *Probes) timeout() time.Duration {
	if p.Timeout > 0 {
		return p.Timeout
	}
	return DefaultProbeTimeout
}

// recoverProbe is deferred first in each supervised probe goroutine
// (including runBool, ProbeUpgrade, ProbeCatchUp and ProbeSupervisor) — where every dependency call
// runs. Status runs on every query, annotate and status request, and on
// every ingest Emit through the ingest availability gate
// (IngestRefusalReason). A panic in these goroutines would otherwise
// escape any per-request recovery upstream and kill the resident process.
// The first panic per named probe is logged with its stack to p.Log.
// Later panics produce counted summaries, at most once a minute, with no
// reset after success. Every panic reports the ordinary failed result.
//
// Probe recovery therefore also covers the ingest gate's Status call.
// After a recovered probe panic, ingest proceeds: IngestRefusalReason
// refuses only on a successful read of an upgrade-in-progress record, so a
// recovered panic behaves exactly like a probe read error or timeout.
// Recovery stops at these probe goroutines: the startup, ingest and worker
// code that calls Status still crashes on its own panics, deliberately.
func (p *Probes) recoverProbe(probe string, fail func()) {
	v := recover()
	if v == nil {
		return
	}
	if p.Log != nil {
		state, _ := p.panicLogs.LoadOrStore(probe, &paniclog.Limiter{})
		entry := state.(*paniclog.Limiter).Record(p.now())
		// One Write per entry so concurrent probes cannot interleave; a
		// failed write is ignored because there is nowhere else to report it.
		if entry.First {
			_, _ = fmt.Fprintf(p.Log, "recall availability: recovered panic in %s probe: %v\n%s", probe, v, debug.Stack())
		} else if entry.Count > 0 {
			_, _ = fmt.Fprintf(p.Log, "recall availability: %s probe still panicking: %d additional panics since %s\n", probe, entry.Count, entry.Since.Format(time.RFC3339Nano))
		}
	}
	fail()
}

// runBool runs op under a per-probe deadline. When op returns before
// the deadline, its (up, reason) is returned verbatim. When the
// deadline fires first, the probe is reported down with a
// FormatTimeoutReason string built from downReason. Cancelling the
// outer ctx also aborts the probe — the returned reason names the
// dependency and the timeout so operator logs point at the actual
// dependency, not a bare "context deadline exceeded".
//
// # Goroutine discipline
//
// The op runs in a supervised goroutine. If op honours the child
// context (which every HTTP client and SQL driver in this repo does),
// the goroutine returns promptly after the deadline. If it does NOT
// (a wedged custom checker), the goroutine is orphaned but never leaks
// state into ProbeResult — the outer function returns via the timeout
// branch with a bounded delay. The caller never sees a partial result.
//
// A panic in op is recovered (recoverProbe) and reported down with
// downReason, the same shape as an op that returned down. probe names the
// dependency in the panic log entry.
func (p *Probes) runBool(ctx context.Context, probe, downReason string, op func(context.Context) (bool, string)) ProbeResult {
	to := p.timeout()
	probeCtx, cancel := context.WithTimeout(ctx, to)
	defer cancel()

	type outcome struct {
		up     bool
		reason string
	}
	ch := make(chan outcome, 1)
	go func() {
		defer p.recoverProbe(probe, func() { ch <- outcome{up: false, reason: downReason} })
		up, reason := op(probeCtx)
		ch <- outcome{up: up, reason: reason}
	}()

	select {
	case o := <-ch:
		return ProbeResult{Up: o.up, Reason: o.reason}
	case <-probeCtx.Done():
		return ProbeResult{Up: false, Reason: FormatTimeoutReason(downReason, to)}
	}
}

// ProbeDB pings the SQLite handle under the per-probe deadline. A nil
// handle, ping error, or timeout each report down with
// ReasonDatabaseUnavailable (with the timeout suffix when applicable).
func (p *Probes) ProbeDB(ctx context.Context) ProbeResult {
	if p.DB == nil {
		return ProbeResult{Up: false, Reason: ReasonDatabaseUnavailable}
	}
	return p.runBool(ctx, "database", ReasonDatabaseUnavailable, func(cctx context.Context) (bool, string) {
		if err := p.DB.PingContext(cctx); err != nil {
			return false, ReasonDatabaseUnavailable
		}
		return true, ""
	})
}

// ProbeEmbedder invokes the TEI health seam under the per-probe
// deadline. A nil seam, non-nil error, or timeout each report down
// with ReasonEmbedderDown.
func (p *Probes) ProbeEmbedder(ctx context.Context) ProbeResult {
	if p.Embedder == nil {
		return ProbeResult{Up: false, Reason: ReasonEmbedderDown}
	}
	return p.runBool(ctx, "embedder", ReasonEmbedderDown, func(cctx context.Context) (bool, string) {
		if err := p.Embedder.Health(cctx); err != nil {
			return false, ReasonEmbedderDown
		}
		return true, ""
	})
}

// ProbeChunker invokes the llama-server health seam under the
// per-probe deadline. A nil seam, non-nil error, or timeout each
// report down with ReasonChunkerDown.
func (p *Probes) ProbeChunker(ctx context.Context) ProbeResult {
	if p.Chunker == nil {
		return ProbeResult{Up: false, Reason: ReasonChunkerDown}
	}
	return p.runBool(ctx, "chunker", ReasonChunkerDown, func(cctx context.Context) (bool, string) {
		if err := p.Chunker.Health(cctx); err != nil {
			return false, ReasonChunkerDown
		}
		return true, ""
	})
}

// ProbeIngestSource reports whether the deployment has an ingest
// source (IngestSourceConfigured): up when it has, down with
// ReasonNoIngestSource when it has none. It reads only that field, set
// once when the provider is built, so it needs no deadline and no
// goroutine.
func (p *Probes) ProbeIngestSource() ProbeResult {
	if !p.IngestSourceConfigured {
		return ProbeResult{Up: false, Reason: ReasonNoIngestSource}
	}
	return ProbeResult{Up: true}
}

// ProbeUpgrade reads the canonical upgrade record under the per-probe
// deadline. See UpgradeProbeResult for the timeout/error semantics.
func (p *Probes) ProbeUpgrade(ctx context.Context) UpgradeProbeResult {
	if p.Upgrade == nil {
		return UpgradeProbeResult{}
	}
	to := p.timeout()
	probeCtx, cancel := context.WithTimeout(ctx, to)
	defer cancel()

	type outcome struct {
		row UpgradeStateRow
		err error
	}
	ch := make(chan outcome, 1)
	go func() {
		// A recovered panic reports a probe error, which the aggregator
		// already treats as "no upgrade in progress" (see UpgradeProbeResult).
		defer p.recoverProbe("upgrade", func() { ch <- outcome{err: errors.New("upgrade probe: recovered panic")} })
		row, err := p.Upgrade.Read(probeCtx)
		ch <- outcome{row: row, err: err}
	}()

	select {
	case o := <-ch:
		return UpgradeProbeResult{Row: o.row, Err: o.err}
	case <-probeCtx.Done():
		return UpgradeProbeResult{Err: errors.New("upgrade probe: timeout")}
	}
}

// ProbeCatchUp reads one semantic Catch-Up snapshot under the per-probe
// deadline. Failures carry no progress and never become a path refusal.
func (p *Probes) ProbeCatchUp(ctx context.Context) CatchUpProbeResult {
	if p.CatchUp == nil {
		return CatchUpProbeResult{}
	}
	probeCtx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()

	ch := make(chan CatchUpProbeResult, 1)
	go func() {
		defer p.recoverProbe("catch-up", func() {
			ch <- CatchUpProbeResult{Err: errors.New("catch-up probe: recovered panic")}
		})
		snapshot, err := p.CatchUp(probeCtx)
		ch <- CatchUpProbeResult{Snapshot: snapshot, Err: err}
	}()

	select {
	case result := <-ch:
		return result
	case <-probeCtx.Done():
		return CatchUpProbeResult{Err: errors.New("catch-up probe: timeout")}
	}
}

// now returns the connector-health and panic-summary clock's time.
func (p *Probes) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

// ProbeConnectors reads the connector health under the per-probe
// deadline. A nil seam returns the zero result (no block, no rule). A
// read error, timeout or recovered panic is reported in Err; the
// aggregator then leaves the block out and reports the ingest path not
// operational with ReasonConnectorHealthUnavailable.
func (p *Probes) ProbeConnectors(ctx context.Context) ConnectorProbeResult {
	if p.Connectors == nil {
		return ConnectorProbeResult{}
	}
	to := p.timeout()
	probeCtx, cancel := context.WithTimeout(ctx, to)
	defer cancel()

	type outcome struct {
		records []ConnectorHealthRecord
		err     error
	}
	now := p.now()
	ch := make(chan outcome, 1)
	go func() {
		defer p.recoverProbe("connector health", func() {
			ch <- outcome{err: errors.New("connector health probe: recovered panic")}
		})
		var (
			records []ConnectorHealthRecord
			err     error
		)
		if at, ok := p.Connectors.(ConnectorHealthAtSource); ok {
			records, err = at.ConnectorHealthAt(probeCtx, now)
		} else {
			records, err = p.Connectors.ConnectorHealth(probeCtx)
		}
		ch <- outcome{records: records, err: err}
	}()

	select {
	case o := <-ch:
		return ConnectorProbeResult{Records: o.records, Now: now, Err: o.err}
	case <-probeCtx.Done():
		return ConnectorProbeResult{Now: now, Err: errors.New("connector health probe: timeout")}
	}
}
