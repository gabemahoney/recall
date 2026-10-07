//go:build release

package testkit

// The release-tier visibility-overhead measurement (SR-20, Epic 13 T5).
//
// SR-20 as amended (Epic 13): in each query mode (browse, lexical,
// semantic, hybrid) an accepted caller's enforced p95 is at most
// max(1.2x open p95, open p95 + 1 ms), the open-mode p95 measured on the
// same corpus, which has at least 50,000 messages in at least 50
// conversations with the caller a member of 10. VisibilityOverheadMaxRatio
// and VisibilityOverheadAllowance name the bound and
// VisibilityOverheadBound applies it. The 1 ms allowance is the
// amendment: a sub-millisecond open browse cannot absorb the caller
// gate's and the restricted page's fixed cost within a pure ratio.
// MeasureVisibilityOverhead takes the numbers; the release-tagged test
// asserts on them.
//
// # Where it is measured
//
// In process, at core, over one store handle opened the way `recall
// serve` opens its state directory: no CLI process, no MCP transport and
// no HTTP inside the timing. Through serve, open mode is unreachable
// once the enforcement latch is set, and transport noise would swamp a
// bound of 20% or 1 ms. Both arms run core.QueryPage on that handle with the same
// request and the same options:
//
//   - open: OpenVisibility, the one explicit open decision in-process
//     suites pass (SR-18.2), the decision every caller gets in open
//     mode;
//   - enforced: the accepted caller's full per-request path, exactly as
//     serve's query closure runs it: the request carries the caller's
//     declaration (PageRequest.Caller) and the decision is
//     core.GatedVisibility of the deployment resolved the way serve
//     resolves it at start (core.LoadDeploymentConfig, then
//     core.ResolveDeployment over the handle). Inside the timer, core
//     runs the caller gate (steps 1 to 4), resolves the caller (poster
//     record, configured instance, gone and bot flags) and builds its
//     visible set from its fresh current memberships, then runs the
//     query restricted to that set.
//
// What is the same in both arms, and so outside the comparison:
//
//   - the query embedding. Each query text is embedded once, live,
//     through the release harness's embedder (RECALL_TEI_ENDPOINT); the
//     timed calls get that vector from an in-memory table, so a shared
//     live sidecar's network and GPU jitter never enters either arm, and
//     the live sidecar sees one request per distinct query text;
//   - query logging, off in both (core.WithQueryLogging(false)): its
//     write is identical in both arms and its fsync jitter would only
//     add noise;
//   - the availability gate, not installed in either arm: it probes the
//     sidecars per query;
//   - the admin secret: never loaded (the helper never reads the user's
//     secrets file), so the gate's admin step is the disabled branch.
//
// The deployment's clock (core.Deployment.Clock) is fixed one minute
// after the corpus's membership snapshots, so the caller's memberships
// stay fresh however long the run takes; reading a fixed clock costs
// what reading the wall clock costs.
//
// # Sampling
//
// A fixed, seeded query set (backlog.Plan.QueryTexts: one or two words
// of a message in one of the caller's conversations) is run per mode.
// Browse has no text: its "queries" are the same default browse page,
// so every mode has the same sample count. After WarmupRounds untimed
// rounds (the first of which also checks that both arms answer, that
// every enforced envelope lies in the caller's conversations and that
// the gate restricts the caller), Rounds timed rounds follow; within a
// round each query runs in both arms back to back, the order alternating
// (open first, then enforced first), so drift and caching affect both
// arms alike. p50 and p95 are nearest-rank percentiles over each arm's
// samples, and Ratio is the enforced p95 over the open p95.
//
// # The corpus and its directory
//
// The corpus is backlog's connector shape (test/perf/backlog), generated
// into a fresh test-owned directory (os.MkdirTemp under Parent, named
// recall-visperf-*) after a free-space check: the filesystem must hold
// the 8 GB floor plus the projected test database, and the run must not
// take it past the disk watchdog's 70%. Otherwise nothing is created
// and the error wraps ErrVisibilityPerfPendingDisk. The directory is
// removed by its exact path when the helper returns (success or
// failure), and on SIGINT, SIGTERM or SIGHUP while it runs (the signal
// is then re-raised). The helper bounds its own work by the test's
// deadline, so `go test -timeout` ends it with an error, and the
// removal, rather than a panic. Nothing is written into the repository.
//
// The untagged suite never compiles this file.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/test/perf/backlog"
	"github.com/gabemahoney/recall/test/perf/drainrun"
)

// SR-20 as amended (Epic 13): enforced p95 <= max(1.2x open p95, open
// p95 + 1 ms), in every mode. VisibilityOverheadMaxRatio is the ratio
// term and VisibilityOverheadAllowance the absolute term; an enforced
// p95 within either is within the bound.
const (
	VisibilityOverheadMaxRatio  = 1.2
	VisibilityOverheadAllowance = time.Millisecond
)

// VisibilityOverheadBoundText names the amended bound in log, summary
// and failure lines: "max(1.20 x open p95, open p95 + 1ms)".
var VisibilityOverheadBoundText = fmt.Sprintf("max(%.2f x open p95, open p95 + %s)",
	VisibilityOverheadMaxRatio, VisibilityOverheadAllowance)

// VisibilityOverheadBound is the largest enforced p95 SR-20 as amended
// allows for an open p95 of open: max(VisibilityOverheadMaxRatio x
// open, open + VisibilityOverheadAllowance).
func VisibilityOverheadBound(open time.Duration) time.Duration {
	return max(time.Duration(float64(open)*VisibilityOverheadMaxRatio), open+VisibilityOverheadAllowance)
}

// VisibilityPerfSeed is the seed of the SR-20 visibility-overhead
// corpus and its query set.
const VisibilityPerfSeed uint64 = 20261006

// Measurement defaults.
const (
	// DefaultVisibilityPerfQueries is the query-set size.
	DefaultVisibilityPerfQueries = 20
	// DefaultVisibilityPerfRounds is how often each query is timed in
	// each arm: with the default query set, 200 samples per arm and
	// mode.
	DefaultVisibilityPerfRounds = 10
	// DefaultVisibilityPerfWarmupRounds is the untimed rounds first.
	DefaultVisibilityPerfWarmupRounds = 2
)

// visibilityPerfDeadlineMargin is how long before the test's deadline
// the helper stops, so its own removal runs before `go test -timeout`
// panics.
const visibilityPerfDeadlineMargin = 2 * time.Minute

// visibilityPerfDirPattern names the test-owned directory under Parent.
const visibilityPerfDirPattern = "recall-visperf-"

// visibilityPerfRemoveWait bounds, in wall-clock time, how long one
// removal pass retries while a writer that is still unwinding keeps
// adding files; visibilityPerfRemovePoll separates the retries.
const (
	visibilityPerfRemoveWait = 10 * time.Second
	visibilityPerfRemovePoll = 50 * time.Millisecond
)

// VisibilityPerfModes are the query modes measured by default, in
// order.
var VisibilityPerfModes = []coretype.RetrievalMode{
	coretype.RetrievalModeBrowse,
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// ErrVisibilityPerfPendingDisk is wrapped by the error returned when the
// free-space check fails: nothing was created and nothing ran.
var ErrVisibilityPerfPendingDisk = errors.New("visibility perf: pending: disk")

// VisibilityPerfOptions configures MeasureVisibilityOverhead. The zero
// value measures the SR-20 corpus with the defaults.
type VisibilityPerfOptions struct {
	// Params sizes the corpus. Shape is always backlog.ShapeConnector;
	// a zero Seed means VisibilityPerfSeed (Params.Seed cannot select
	// seed 0), and zero sizes take backlog's defaults: 50,000 messages
	// over 50 conversations, the caller a member of 10.
	Params backlog.Params

	// Parent is the directory the test-owned corpus directory is
	// created in. Empty means os.TempDir().
	Parent string

	// Queries is the query-set size. Zero means
	// DefaultVisibilityPerfQueries.
	Queries int

	// Rounds is how often each query is timed in each arm. Zero means
	// DefaultVisibilityPerfRounds.
	Rounds int

	// WarmupRounds is the untimed rounds before timing. Zero means
	// DefaultVisibilityPerfWarmupRounds; it is at least one, because
	// the first warm-up round checks the premises.
	WarmupRounds int

	// Modes are the query modes measured, in order. Nil means
	// VisibilityPerfModes.
	Modes []coretype.RetrievalMode
}

// VisibilityPerfStats are one arm's latencies in one mode.
type VisibilityPerfStats struct {
	P50, P95, Max time.Duration
}

// VisibilityPerfMode is one mode's result.
type VisibilityPerfMode struct {
	// Mode is the query mode.
	Mode coretype.RetrievalMode
	// Samples is the number of timed calls per arm.
	Samples int
	// Open is the explicit open decision; Enforced the accepted
	// caller's full path.
	Open, Enforced VisibilityPerfStats
	// Ratio is Enforced.P95 / Open.P95.
	Ratio float64
	// OpenResults and EnforcedResults are the envelopes the timed calls
	// returned in each arm, summed (both non-zero, or the warm-up would
	// have failed).
	OpenResults, EnforcedResults int
}

// VisibilityPerfResult is one measurement.
type VisibilityPerfResult struct {
	// Corpus is the generator's summary of the corpus measured on (its
	// StateDir no longer exists).
	Corpus backlog.Summary
	// Build is how long generating the corpus took.
	Build time.Duration
	// EmbeddingModelID and EmbeddingDim are what the live embedder
	// reported; model_config.yaml named the ID.
	EmbeddingModelID string
	EmbeddingDim     int
	// Queries, Rounds and WarmupRounds are the sampling actually used.
	Queries, Rounds, WarmupRounds int
	// Modes are the per-mode results, in the order measured.
	Modes []VisibilityPerfMode
}

// Bound is the largest enforced p95 SR-20 as amended allows in this
// mode: VisibilityOverheadBound of the open p95.
func (m VisibilityPerfMode) Bound() time.Duration { return VisibilityOverheadBound(m.Open.P95) }

// WithinBound reports whether this mode's enforced p95 is within SR-20
// as amended (at most Bound).
func (m VisibilityPerfMode) WithinBound() bool { return m.Enforced.P95 <= m.Bound() }

// WithinBound reports whether every mode is within SR-20 as amended
// (VisibilityPerfMode.WithinBound); false when no mode was measured.
func (r *VisibilityPerfResult) WithinBound() bool {
	for _, m := range r.Modes {
		if !m.WithinBound() {
			return false
		}
	}
	return len(r.Modes) > 0
}

// Summary renders the result for the ticket: the corpus line, the
// sampling line, one row per mode (with the bound applied and its
// verdict) and the verdict line of SR-20 as amended.
func (r *VisibilityPerfResult) Summary() string {
	var b strings.Builder
	c := r.Corpus
	fmt.Fprintf(&b, "SR-20 visibility overhead: enforced accepted caller vs explicit open decision, in process at core.QueryPage\n")
	fmt.Fprintf(&b, "corpus: %d messages in %d conversations, %d chunks, %d posters; caller %s member of %d (seed %d)\n",
		c.Messages, c.Conversations, c.Chunks, c.Posters, c.CallerPosterID, c.CallerConversations, c.Seed)
	fmt.Fprintf(&b, "digest %s, membership %s; built in %s\n", c.Digest, c.MembershipDigest, r.Build.Round(time.Second))
	fmt.Fprintf(&b, "model %s (dim %d); %d queries x %d rounds per arm after %d warm-up rounds, arms interleaved\n",
		r.EmbeddingModelID, r.EmbeddingDim, r.Queries, r.Rounds, r.WarmupRounds)
	fmt.Fprintf(&b, "%-9s %7s %11s %11s %11s %11s %7s %11s %7s\n",
		"mode", "samples", "open p50", "open p95", "enf p50", "enf p95", "ratio", "bound", "verdict")
	for _, m := range r.Modes {
		fmt.Fprintf(&b, "%-9s %7d %11s %11s %11s %11s %7.3f %11s %7s\n", m.Mode, m.Samples,
			roundDur(m.Open.P50), roundDur(m.Open.P95), roundDur(m.Enforced.P50), roundDur(m.Enforced.P95), m.Ratio,
			roundDur(m.Bound()), withinText(m.WithinBound()))
	}
	fmt.Fprintf(&b, "SR-20 as amended: enforced p95 <= %s in every mode: %s",
		VisibilityOverheadBoundText, withinText(r.WithinBound()))
	return b.String()
}

func withinText(ok bool) string {
	if ok {
		return "within"
	}
	return "OVER"
}

func roundDur(d time.Duration) time.Duration { return d.Round(time.Microsecond) }

// MeasureVisibilityOverhead builds the SR-20 corpus in a test-owned
// directory, measures every mode's enforced and open latencies over it
// and removes the directory (see the file comment). The embedder is the
// release harness's: RECALL_TEI_ENDPOINT must be set (`make
// release-validate` sets it). It is used for /info and for the query
// texts' embeddings only; the corpus's vectors are synthetic.
func MeasureVisibilityOverhead(tb testing.TB, opts VisibilityPerfOptions) (*VisibilityPerfResult, error) {
	tb.Helper()
	endpoint, err := requiredEnv(config.TEIEndpointEnvVar)
	if err != nil {
		return nil, err
	}
	if _, err := config.ResolveTEIEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("visibility perf: invalid %s: %w", config.TEIEndpointEnvVar, err)
	}
	client, err := tei.New(tei.Options{BaseURL: endpoint})
	if err != nil {
		return nil, fmt.Errorf("visibility perf: TEI client: %w", err)
	}
	return measureVisibilityOverhead(tb, opts, client)
}

// measureVisibilityOverhead is MeasureVisibilityOverhead with the query
// embedder given.
func measureVisibilityOverhead(tb testing.TB, opts VisibilityPerfOptions, live core.Embedder) (*VisibilityPerfResult, error) {
	tb.Helper()
	opts, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	plan, err := backlog.NewPlan(opts.Params)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: %w", err)
	}
	texts, err := plan.QueryTexts(opts.Queries)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if dl, ok := tb.(interface{ Deadline() (time.Time, bool) }); ok {
		if deadline, set := dl.Deadline(); set {
			var cancelDeadline context.CancelFunc
			ctx, cancelDeadline = context.WithDeadline(ctx, deadline.Add(-visibilityPerfDeadlineMargin))
			defer cancelDeadline()
		}
	}

	if err := checkVisibilityPerfDisk(tb, opts.Parent, plan); err != nil {
		return nil, err
	}

	probe, err := live.Probe(ctx)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: probe the embedder: %w", err)
	}
	if probe.Dim != store.EmbeddingDim {
		return nil, fmt.Errorf("visibility perf: the embedder serves dimension %d, the store holds %d", probe.Dim, store.EmbeddingDim)
	}

	dir, err := os.MkdirTemp(opts.Parent, visibilityPerfDirPattern)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: create the corpus directory: %w", err)
	}
	removeDir, stopSignals := ownVisibilityPerfDir(tb, dir, cancel)
	defer removeDir()
	defer stopSignals()

	tb.Logf("visibility perf: generating %d messages over %d conversations into %s", plan.MessageCount(), len(plan.Conversations), dir)
	start := time.Now()
	sum, err := plan.Write(ctx, dir, backlog.WriteOptions{EmbeddingModelID: probe.ModelID, EmbeddingDim: probe.Dim})
	if err != nil {
		return nil, fmt.Errorf("visibility perf: generate the corpus: %w", err)
	}
	res := &VisibilityPerfResult{
		Corpus:           sum,
		Build:            time.Since(start),
		EmbeddingModelID: probe.ModelID,
		EmbeddingDim:     probe.Dim,
		Queries:          len(texts),
		Rounds:           opts.Rounds,
		WarmupRounds:     opts.WarmupRounds,
	}
	tb.Logf("visibility perf: corpus built in %s: digest %s", res.Build.Round(time.Second), sum.Digest)

	// The deployment, resolved the way serve resolves it at start: the
	// config files first, then the store handle (which sets the latch).
	cfg, err := core.LoadDeploymentConfig(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: load the deployment config: %w", err)
	}
	s, err := store.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: open the store: %w", err)
	}
	defer func() { _ = s.Close() }()
	d, err := core.ResolveDeployment(ctx, s, cfg)
	if err != nil {
		return nil, fmt.Errorf("visibility perf: resolve the deployment: %w", err)
	}
	if d.Kind != core.DeploymentConnector || d.EnforcementDisabled() || d.VisibilityConfigMissing {
		return nil, fmt.Errorf("visibility perf: the corpus is not an enforced connector deployment (kind %s, mode %s)", d.Kind, d.Mode())
	}
	d.Clock = NewTestClock(sum.ObservedAt.Add(time.Minute))
	caller := core.DeclareCaller(sum.CallerPosterID)
	if err := checkVisibilityPerfCaller(ctx, s, dir, d, caller, plan, sum); err != nil {
		return nil, err
	}

	// The query embeddings: one live request per distinct text.
	emb := &memoEmbedder{probe: probe, vecs: make(map[string][]float32, len(texts))}
	for _, t := range texts {
		v, err := live.EmbedOne(ctx, t)
		if err != nil {
			return nil, fmt.Errorf("visibility perf: embed a query text: %w", err)
		}
		emb.vecs[t] = v
	}

	m := visibilityPerfRun{
		s:        s,
		instance: sum.Instance,
		member:   plan.CallerConversationIDs(),
		open:     OpenVisibility,
		enforced: core.GatedVisibility(d),
		caller:   caller,
		opts:     []core.QueryOption{core.WithSurface(core.SurfaceMCP), core.WithEmbedder(emb), core.WithQueryLogging(false)},
	}
	for _, mode := range opts.Modes {
		mr, err := m.measureMode(ctx, mode, texts, opts.WarmupRounds, opts.Rounds)
		if err != nil {
			return nil, err
		}
		tb.Logf("visibility perf: %s: open p95 %s, enforced p95 %s, ratio %.3f", mode, roundDur(mr.Open.P95), roundDur(mr.Enforced.P95), mr.Ratio)
		res.Modes = append(res.Modes, mr)
	}
	if err := s.Close(); err != nil {
		return nil, fmt.Errorf("visibility perf: close the store: %w", err)
	}
	return res, nil
}

// withDefaults fills the zero options and checks the rest.
func (o VisibilityPerfOptions) withDefaults() (VisibilityPerfOptions, error) {
	o.Params.Shape = backlog.ShapeConnector
	if o.Params.Seed == 0 {
		o.Params.Seed = VisibilityPerfSeed
	}
	if o.Parent == "" {
		o.Parent = os.TempDir()
	}
	if o.Queries == 0 {
		o.Queries = DefaultVisibilityPerfQueries
	}
	if o.Rounds == 0 {
		o.Rounds = DefaultVisibilityPerfRounds
	}
	if o.WarmupRounds == 0 {
		o.WarmupRounds = DefaultVisibilityPerfWarmupRounds
	}
	if o.Modes == nil {
		o.Modes = slices.Clone(VisibilityPerfModes)
	}
	switch {
	case o.Queries < 1, o.Rounds < 1, o.WarmupRounds < 1:
		return o, fmt.Errorf("visibility perf: Queries, Rounds and WarmupRounds must be positive, got %d, %d, %d", o.Queries, o.Rounds, o.WarmupRounds)
	case len(o.Modes) == 0:
		return o, errors.New("visibility perf: no mode to measure")
	}
	for _, m := range o.Modes {
		if !slices.Contains(VisibilityPerfModes, m) {
			return o, fmt.Errorf("visibility perf: unknown mode %q", m)
		}
	}
	return o, nil
}

// checkVisibilityPerfDisk refuses, before anything is created, when the
// parent's filesystem cannot hold the projected test database above the
// 8 GB floor, or the run would take it past the disk watchdog's level.
func checkVisibilityPerfDisk(tb testing.TB, parent string, plan *backlog.Plan) error {
	tb.Helper()
	disk, err := drainrun.StatfsUsage(parent)
	if err != nil {
		return fmt.Errorf("visibility perf: read free space of %s: %w", parent, err)
	}
	testDB := drainrun.TestDBBytes(plan.MessageCount(), len(plan.Conversations))
	required := drainrun.FloorBytes + testDB
	line := fmt.Sprintf("free %s on %s; required %s = floor %s + projected test database %s",
		gib(disk.Free), parent, gib(required), gib(drainrun.FloorBytes), gib(testDB))
	if disk.Free < required {
		return fmt.Errorf("%w: %s", ErrVisibilityPerfPendingDisk, line)
	}
	if disk.Total > 0 && disk.Total >= disk.Free {
		used := 100 * float64(disk.Total-disk.Free+testDB) / float64(disk.Total)
		if used > drainrun.WatchdogPercent {
			return fmt.Errorf("%w: projected disk use %.1f%% passes the watchdog's %.0f%%; %s",
				ErrVisibilityPerfPendingDisk, used, drainrun.WatchdogPercent, line)
		}
		line += fmt.Sprintf("; projected use %.1f%% (watchdog %.0f%%)", used, drainrun.WatchdogPercent)
	}
	tb.Logf("visibility perf: disk: ok: %s", line)
	return nil
}

func gib(b uint64) string { return fmt.Sprintf("%.2f GB", float64(b)/float64(drainrun.GB)) }

// ownVisibilityPerfDir makes dir the helper's: remove deletes exactly
// dir (idempotent, so every caller makes its own pass: the signal path
// runs while the run may still be unwinding, and the deferred and
// tb.Cleanup passes follow it), and until stop is called SIGINT, SIGTERM
// and SIGHUP cancel the run, remove dir and are re-raised with their
// default action. A pass that cannot remove dir within
// visibilityPerfRemoveWait reports dir and the last error: through
// tb.Logf on the deferred and tb.Cleanup passes, and on stderr on the
// signal path, which can run after tb has finished.
func ownVisibilityPerfDir(tb testing.TB, dir string, cancel context.CancelFunc) (remove, stop func()) {
	var mu sync.Mutex
	// removeErr returns nil once a pass removes dir, or the last
	// RemoveAll error when visibilityPerfRemoveWait passes first.
	removeErr := func() error {
		mu.Lock()
		defer mu.Unlock()
		// A writer that is still unwinding can create a file between
		// passes, so retry until a pass succeeds, bounded by wall-clock
		// time: a fixed count of short retries is used up before a slow
		// writer on a loaded host stops.
		deadline := time.Now().Add(visibilityPerfRemoveWait)
		for {
			err := os.RemoveAll(dir)
			if err == nil || !time.Now().Before(deadline) {
				return err
			}
			time.Sleep(visibilityPerfRemovePoll)
		}
	}
	remove = func() {
		if err := removeErr(); err != nil {
			tb.Logf("visibility perf: could not remove %s within %s: %v", dir, visibilityPerfRemoveWait, err)
		}
	}
	tb.Cleanup(remove)

	sigs := make(chan os.Signal, 1)
	done := make(chan struct{})
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		select {
		case sig := <-sigs:
			cancel()
			// Stop relaying first, so a second signal during the removal
			// retries takes its default action.
			signal.Stop(sigs)
			if err := removeErr(); err != nil {
				fmt.Fprintf(os.Stderr, "visibility perf: could not remove %s within %s: %v\n", dir, visibilityPerfRemoveWait, err)
			}
			if s, ok := sig.(syscall.Signal); ok {
				_ = syscall.Kill(os.Getpid(), s)
			}
		case <-done:
		}
	}()
	var stopOnce sync.Once
	stop = func() {
		stopOnce.Do(func() {
			signal.Stop(sigs)
			close(done)
		})
	}
	return remove, stop
}

// checkVisibilityPerfCaller checks the measurement's premises before any
// timing: the caller is accepted with a restricted decision, and its
// fresh current memberships, read the way the gate reads them, are
// exactly the corpus's caller conversations (CallerConversations of
// them).
func checkVisibilityPerfCaller(ctx context.Context, s *store.Store, dir string, d core.Deployment, caller core.CallerDeclaration, plan *backlog.Plan, sum backlog.Summary) error {
	vis, err := d.CallerVisibilityStateDir(ctx, dir, caller)
	if err != nil {
		return fmt.Errorf("visibility perf: the caller is not accepted: %w", err)
	}
	if !vis.IsRestricted() {
		return errors.New("visibility perf: the caller's decision is not restricted")
	}
	fresh, err := s.FreshCurrentMemberships(ctx, sum.CallerPosterID, d.Clock.Now(), d.Config.Visibility.MembershipMaxAge)
	if err != nil {
		return fmt.Errorf("visibility perf: the caller's fresh memberships: %w", err)
	}
	got := make([]string, 0, len(fresh))
	for _, m := range fresh {
		if m.Instance == sum.Instance {
			got = append(got, m.NativeID)
		}
	}
	sort.Strings(got)
	want := plan.CallerConversationIDs()
	if !slices.Equal(got, want) || len(want) != sum.CallerConversations {
		return fmt.Errorf("visibility perf: the caller's fresh memberships are %v, want the %d conversations %v", got, sum.CallerConversations, want)
	}
	return nil
}

// visibilityPerfRun is one measurement's fixed inputs.
type visibilityPerfRun struct {
	s        *store.Store
	instance string
	member   []string // the caller's conversations, ascending
	open     core.Visibility
	enforced core.Visibility
	caller   core.CallerDeclaration
	opts     []core.QueryOption
}

// measureMode warms up, then times every query of one mode in both arms,
// interleaved.
func (m visibilityPerfRun) measureMode(ctx context.Context, mode coretype.RetrievalMode, texts []string, warmup, rounds int) (VisibilityPerfMode, error) {
	reqs := make([]core.PageRequest, len(texts))
	for i, t := range texts {
		reqs[i] = core.PageRequest{Mode: mode}
		if mode != coretype.RetrievalModeBrowse {
			reqs[i].Text = t
		}
	}

	for w := 0; w < warmup; w++ {
		for i, req := range reqs {
			open, err := m.run(ctx, req, false)
			if err != nil {
				return VisibilityPerfMode{}, fmt.Errorf("visibility perf: %s warm-up, open, query %d: %w", mode, i, err)
			}
			enf, err := m.run(ctx, req, true)
			if err != nil {
				return VisibilityPerfMode{}, fmt.Errorf("visibility perf: %s warm-up, enforced, query %d: %w", mode, i, err)
			}
			if w == 0 {
				if err := m.checkPages(mode, i, open, enf); err != nil {
					return VisibilityPerfMode{}, err
				}
			}
		}
	}

	out := VisibilityPerfMode{Mode: mode}
	var openD, enfD []time.Duration
	for r := 0; r < rounds; r++ {
		for i, req := range reqs {
			for k := 0; k < 2; k++ {
				enforced := (r+i+k)%2 == 1
				t0 := time.Now()
				page, err := m.run(ctx, req, enforced)
				elapsed := time.Since(t0)
				if err != nil {
					return VisibilityPerfMode{}, fmt.Errorf("visibility perf: %s round %d query %d (enforced %t): %w", mode, r, i, enforced, err)
				}
				if enforced {
					enfD = append(enfD, elapsed)
					out.EnforcedResults += len(page.Results)
				} else {
					openD = append(openD, elapsed)
					out.OpenResults += len(page.Results)
				}
			}
		}
	}
	out.Samples = len(openD)
	out.Open = perfStats(openD)
	out.Enforced = perfStats(enfD)
	if out.Open.P95 > 0 {
		out.Ratio = float64(out.Enforced.P95) / float64(out.Open.P95)
	} else {
		out.Ratio = math.Inf(1)
	}
	return out, nil
}

// run is one timed call: the same request and options in both arms;
// the enforced arm declares the caller and passes the gated decision.
func (m visibilityPerfRun) run(ctx context.Context, req core.PageRequest, enforced bool) (*core.Page, error) {
	vis := m.open
	if enforced {
		req.Caller = m.caller
		vis = m.enforced
	}
	return core.QueryPage(ctx, m.s, req, vis, m.opts...)
}

// checkPages is the first warm-up round's check of one query: both arms
// answer, and every enforced envelope lies in the caller's
// conversations, so a fast wrong answer cannot pass.
func (m visibilityPerfRun) checkPages(mode coretype.RetrievalMode, i int, open, enf *core.Page) error {
	if len(open.Results) == 0 || len(enf.Results) == 0 {
		return fmt.Errorf("visibility perf: %s query %d: %d open and %d enforced results, want both non-empty",
			mode, i, len(open.Results), len(enf.Results))
	}
	for _, e := range enf.Results {
		if _, ok := slices.BinarySearch(m.member, e.Scope); e.Source != m.instance || !ok {
			return fmt.Errorf("visibility perf: %s query %d: an enforced result lies outside the caller's conversations", mode, i)
		}
	}
	return nil
}

// perfStats are nearest-rank p50 and p95 and the maximum.
func perfStats(ds []time.Duration) VisibilityPerfStats {
	if len(ds) == 0 {
		return VisibilityPerfStats{}
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	rank := func(p float64) time.Duration {
		i := int(math.Ceil(p/100*float64(len(s)))) - 1
		return s[max(0, min(i, len(s)-1))]
	}
	return VisibilityPerfStats{P50: rank(50), P95: rank(95), Max: s[len(s)-1]}
}

// memoEmbedder serves the query texts' vectors, embedded once live
// before timing. Any other text is an error: nothing reaches the live
// embedder inside the timing.
type memoEmbedder struct {
	probe core.ProbeResult
	vecs  map[string][]float32
}

func (e *memoEmbedder) EmbedOne(_ context.Context, text string) ([]float32, error) {
	v, ok := e.vecs[text]
	if !ok {
		return nil, errors.New("visibility perf: a text outside the query set reached the embedder")
	}
	return v, nil
}

func (e *memoEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		v, err := e.EmbedOne(ctx, t)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (e *memoEmbedder) Probe(context.Context) (core.ProbeResult, error) { return e.probe, nil }
