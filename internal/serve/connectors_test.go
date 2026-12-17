package serve_test

// Scope: the connector scheduler (serve wiring) through its
// seams: the runner factory, the scheduler clock and log, and
// Runtime.StartConnectors. Pinned here:
//
//   - settings pass-through: the configured cycle_interval,
//     backfill_budget and poster_refresh_period (or their defaults)
//     reach every enabled instance's runner, and the production factory
//     hands them, and the scheduler clock, to the real cycle runner;
//   - isolation: a panicking, failing or unbuildable instance is
//     logged (a panic with its stack), rebuilt one cycle_interval
//     later, and never disturbs another instance's loop;
//   - repeated panics: record internal health, preserve the last success,
//     preserve pending/refused and unfinished running purges across reopen,
//     increase restart delays and suppress duplicate stacks;
//   - real Slack clients keep the captured creation wait (a full rate
//     window by default) at startup and after panic recovery, then ingest;
//   - Slack instances share authentication capacity across rebuilds while
//     authenticated peers continue ingesting during another client's wait;
//   - every Reader uses its configured secrets-file key, including reload,
//     rotation and rejection, and puts the value only in Authorization;
//   - differently bound instances share auth capacity even for Readers
//     rejected as tenant_mismatch, with isolated data and request counts;
//   - stop: the loops end when the start context ends or Stop is
//     called, a restart wait included, and Stop is bounded by its own
//     context even when a loop ignores cancellation;
//   - nothing runs with no enabled instance, in open mode or under a
//     config error, and StartConnectors refuses until the ingest gate
//     is bound; Runtime.Close stops the loops.
//
// End-to-end cycling of real instances, disabled instances and health
// in status are pinned in test/acceptance. The runner's own cycle
// rules (budget, poster refresh, health) are pinned in
// internal/connector.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// waitBudget is a generous wall-clock backstop for scheduler goroutines;
// fake-clock advances and observed signals determine test progress.
const waitBudget = time.Minute

// testCycle is the non-default cycle_interval the tests configure.
const testCycle = 3 * time.Second

// ---------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------

// lockedBuffer is a log writer safe to read while scheduler goroutines
// write to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// loopFunc adapts a function to serve.ConnectorLoop.
type loopFunc func(ctx context.Context, interval time.Duration) error

func (f loopFunc) Run(ctx context.Context, interval time.Duration) error { return f(ctx, interval) }

// parkedLoop reports the interval it was run with, then runs until its
// context ends, as a healthy *connector.Runner loop does.
type parkedLoop struct {
	running  chan time.Duration
	returned chan struct{}
}

func newParkedLoop() *parkedLoop {
	return &parkedLoop{running: make(chan time.Duration, 1), returned: make(chan struct{})}
}

func (l *parkedLoop) Run(ctx context.Context, interval time.Duration) error {
	l.running <- interval
	<-ctx.Done()
	close(l.returned)
	return nil
}

// build is one call of the recording factory.
type build struct {
	sink     *core.IngestSink
	settings serve.ConnectorInstanceSettings
	clock    core.Clock
	log      io.Writer
}

// recordingFactory is a serve.ConnectorRunnerFactory that records each
// call and returns the loop behave picks for an instance's nth build
// (1-based).
type recordingFactory struct {
	behave func(name string, n int) (serve.ConnectorLoop, error)

	mu     sync.Mutex
	builds []build
	counts map[string]int
}

func (f *recordingFactory) factory(sink *core.IngestSink, s serve.ConnectorInstanceSettings, clock core.Clock, log io.Writer) (serve.ConnectorLoop, error) {
	f.mu.Lock()
	f.builds = append(f.builds, build{sink: sink, settings: s, clock: clock, log: log})
	if f.counts == nil {
		f.counts = map[string]int{}
	}
	f.counts[s.Instance.Name]++
	n := f.counts[s.Instance.Name]
	f.mu.Unlock()
	return f.behave(s.Instance.Name, n)
}

func (f *recordingFactory) Builds() []build {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]build(nil), f.builds...)
}

func (f *recordingFactory) Count(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.counts[name]
}

// parkedFactory returns a factory whose first build of each named
// instance is that instance's parked loop; any rebuild is a test
// failure.
func parkedFactory(t *testing.T, loops map[string]*parkedLoop) *recordingFactory {
	return &recordingFactory{behave: func(name string, n int) (serve.ConnectorLoop, error) {
		l, ok := loops[name]
		if !ok || n != 1 {
			t.Errorf("unexpected build %d of instance %q", n, name)
			return nil, errors.New("unexpected build")
		}
		return l, nil
	}}
}

// ---------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------

// connectorsSpec is two enabled jsonl instances, work then home, and
// one disabled one, with the given durations (empty = unset).
func connectorsSpec(t *testing.T, cycle, budget, refresh string) testkit.ConnectorsSpec {
	t.Helper()
	dir := t.TempDir()
	in := func(name string, enabled *bool) testkit.ConnectorsInstanceSpec {
		return testkit.ConnectorsInstanceSpec{
			Name: name, Kind: config.ConnectorKindJSONL, Enabled: enabled,
			Path: filepath.Join(dir, name+".jsonl"),
		}
	}
	return testkit.ConnectorsSpec{
		Instances: []testkit.ConnectorsInstanceSpec{
			in(testkit.ConnectorsInstanceWork, nil),
			in(testkit.ConnectorsInstanceHome, nil),
			in(testkit.ConnectorsInstanceDisabled, testkit.JSONLBool(false)),
		},
		CycleInterval: cycle, BackfillBudget: budget, PosterRefreshPeriod: refresh,
	}
}

// parseConnectors loads spec the way serve does (defaults filled in).
func parseConnectors(t *testing.T, spec testkit.ConnectorsSpec) config.ConnectorsConfig {
	t.Helper()
	cfg, err := config.ParseConnectorsConfig(config.ConnectorsConfigPath(t.TempDir()), spec.Render())
	if err != nil {
		t.Fatalf("ParseConnectorsConfig: %v\n%s", err, spec.Render())
	}
	return cfg
}

// threeInstances is connectorsSpec with a 3s cycle_interval and default
// budget and refresh.
func threeInstances(t *testing.T) config.ConnectorsConfig {
	t.Helper()
	return parseConnectors(t, connectorsSpec(t, testCycle.String(), "", ""))
}

func newScheduler(t *testing.T, sink *core.IngestSink, cfg config.ConnectorsConfig, opts ...serve.ConnectorSchedulerOption) *serve.ConnectorScheduler {
	t.Helper()
	s, err := serve.NewConnectorScheduler(sink, cfg, opts...)
	if err != nil {
		t.Fatalf("NewConnectorScheduler: %v", err)
	}
	return s
}

// stopScheduler stops s and requires every loop to have returned.
func stopScheduler(t *testing.T, s *serve.ConnectorScheduler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitBudget)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func recvInterval(t *testing.T, ch <-chan time.Duration, what string) time.Duration {
	t.Helper()
	select {
	case d := <-ch:
		return d
	case <-time.After(waitBudget):
		t.Fatalf("%s: loop never ran", what)
		return 0
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitBudget):
		t.Fatalf("%s: not done within %s", what, waitBudget)
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// waitFor polls cond until it holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitBudget)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within %s", what, waitBudget)
		}
		time.Sleep(time.Millisecond)
	}
}

// openRuntime is a Runtime over a fresh store in a temp directory with
// dep as its resolved deployment, and waitBudget as its per-worker stop budget.
// Cleanup closes it.
func openRuntime(t *testing.T, dep core.Deployment) *serve.Runtime {
	t.Helper()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	rt := &serve.Runtime{Store: s, Deployment: dep}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	return rt
}

func connectorDeployment(cfg config.ConnectorsConfig) core.Deployment {
	return core.Deployment{Kind: core.DeploymentConnector, Config: core.DeploymentConfig{Connectors: cfg}}
}

func startedLine(name string) string {
	return fmt.Sprintf("recall serve: connector instance %q (%s) started: cycle interval %s\n", name, config.ConnectorKindJSONL, testCycle)
}

// ---------------------------------------------------------------------
// Settings pass-through
// ---------------------------------------------------------------------

func TestConnectorScheduler_SettingsReachEveryEnabledInstance(t *testing.T) {
	// A Slack-only override must leave JSONL settings unchanged.
	t.Setenv(serve.SlackStartWaitEnvVar, "1")
	cases := []struct {
		name                         string
		cycle, budget, refresh       string
		wantCycle, wantBudget, wantP time.Duration
	}{
		{
			name:  "configured values",
			cycle: "3s", budget: "1s", refresh: "7m",
			wantCycle: 3 * time.Second, wantBudget: time.Second, wantP: 7 * time.Minute,
		},
		{
			name:       "unset values take the defaults",
			wantCycle:  config.DefaultConnectorCycleInterval,
			wantBudget: config.DefaultBackfillBudget(config.DefaultConnectorCycleInterval),
			wantP:      config.DefaultPosterRefreshPeriod,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := parseConnectors(t, connectorsSpec(t, tc.cycle, tc.budget, tc.refresh))
			h := testkit.OpenEmptyStore(t)
			clk := testkit.NewTestClock(time.Time{})
			log := &lockedBuffer{}
			loops := map[string]*parkedLoop{
				testkit.ConnectorsInstanceWork: newParkedLoop(),
				testkit.ConnectorsInstanceHome: newParkedLoop(),
			}
			f := parkedFactory(t, loops)
			sched := newScheduler(t, h.Sink, cfg,
				serve.WithConnectorRunnerFactory(f.factory),
				serve.WithConnectorSchedulerClock(clk),
				serve.WithConnectorSchedulerLog(log))

			// The enabled instances, in configuration order, each with
			// the deployment-wide settings.
			enabled := cfg.Enabled()
			want := make([]serve.ConnectorInstanceSettings, 0, len(enabled))
			for _, in := range enabled {
				want = append(want, serve.ConnectorInstanceSettings{
					Instance:      in,
					CycleInterval: tc.wantCycle,
					Settings:      connector.Settings{BackfillBudget: tc.wantBudget, PosterRefreshPeriod: tc.wantP},
				})
			}
			got := sched.Instances()
			if len(got) != 2 || !reflect.DeepEqual(got, want) {
				t.Fatalf("Instances() = %+v\nwant %+v", got, want)
			}

			if err := sched.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			for name, l := range loops {
				if d := recvInterval(t, l.running, name); d != tc.wantCycle {
					t.Errorf("instance %q loop run with interval %s, want %s", name, d, tc.wantCycle)
				}
			}
			stopScheduler(t, sched)
			for name, l := range loops {
				if !isClosed(l.returned) {
					t.Errorf("instance %q loop still running after Stop", name)
				}
			}

			builds := f.Builds()
			if len(builds) != len(want) {
				t.Fatalf("factory built %d loops, want %d (one per enabled instance)", len(builds), len(want))
			}
			byName := map[string]serve.ConnectorInstanceSettings{}
			for _, w := range want {
				byName[w.Instance.Name] = w
			}
			for _, b := range builds {
				w, ok := byName[b.settings.Instance.Name]
				if !ok {
					t.Errorf("factory built instance %q, which is not enabled", b.settings.Instance.Name)
					continue
				}
				if b.settings != w {
					t.Errorf("instance %q settings = %+v, want %+v", w.Instance.Name, b.settings, w)
				}
				if b.sink != h.Sink {
					t.Errorf("instance %q: factory got another sink, want the scheduler's", w.Instance.Name)
				}
				if b.clock != core.Clock(clk) {
					t.Errorf("instance %q: factory got clock %T, want the scheduler clock", w.Instance.Name, b.clock)
				}
				if b.log != io.Writer(log) {
					t.Errorf("instance %q: factory got log %T, want the scheduler log", w.Instance.Name, b.log)
				}
			}
			if n := f.Count(testkit.ConnectorsInstanceDisabled); n != 0 {
				t.Errorf("disabled instance built %d times, want 0", n)
			}
		})
	}
}

// TestNewConnectorRunner_HandsSettingsAndClockToTheCycleRunner pins the
// production factory's half of the pass-through: the runner it builds
// cycles on the scheduler clock, with the instance's backfill_budget
// and poster_refresh_period. Each is observed through one rule of the
// runner: a zero budget starts no backfill page, and a full
// poster refresh recurs once the period has passed on the clock.
func TestNewConnectorRunner_HandsSettingsAndClockToTheCycleRunner(t *testing.T) {
	const refresh = 7 * time.Minute
	newRunner := func(t *testing.T, budget time.Duration) (*connector.Runner, *testkit.TestClock) {
		t.Helper()
		h := testkit.OpenEmptyStore(t)
		path := testkit.WriteJSONLSource(t, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
		clk := testkit.NewTestClock(time.Time{})
		loop, err := serve.NewConnectorRunner(h.Sink, serve.ConnectorInstanceSettings{
			Instance: config.ConnectorInstanceConfig{
				Name: testkit.ConnectorsInstanceWork, Kind: config.ConnectorKindJSONL, Enabled: true, Path: path,
			},
			CycleInterval: testCycle,
			Settings:      connector.Settings{BackfillBudget: budget, PosterRefreshPeriod: refresh},
		}, clk, io.Discard)
		if err != nil {
			t.Fatalf("NewConnectorRunner: %v", err)
		}
		r, ok := loop.(*connector.Runner)
		if !ok {
			t.Fatalf("NewConnectorRunner returned %T, want *connector.Runner", loop)
		}
		if got := r.Instance().Name(); got != testkit.ConnectorsInstanceWork {
			t.Fatalf("runner instance = %q, want %q", got, testkit.ConnectorsInstanceWork)
		}
		return r, clk
	}
	ctx := context.Background()

	t.Run("backfill_budget and the clock", func(t *testing.T) {
		r, clk := newRunner(t, 0)
		rep := r.Cycle(ctx)
		if !rep.Started.Equal(clk.Now()) {
			t.Errorf("cycle started at %s, want the scheduler clock's %s", rep.Started, clk.Now())
		}
		if rep.BackfillPages != 0 || len(rep.Messages) != 0 {
			t.Errorf("zero budget: %d backfill pages, messages %v; want none", rep.BackfillPages, rep.Messages)
		}

		r, _ = newRunner(t, time.Second)
		if rep := r.Cycle(ctx); rep.BackfillPages == 0 || rep.Messages[core.MessageCreated] == 0 {
			t.Errorf("1s budget: %d backfill pages, messages %v; want the source backfilled", rep.BackfillPages, rep.Messages)
		}
	})

	t.Run("poster_refresh_period", func(t *testing.T) {
		r, clk := newRunner(t, time.Second)
		if got := r.Cycle(ctx).PosterRefresh; got != connector.PosterRefreshFull {
			t.Fatalf("first cycle poster refresh = %q, want %q", got, connector.PosterRefreshFull)
		}
		clk.Advance(refresh - time.Second)
		if got := r.Cycle(ctx).PosterRefresh; got != connector.PosterRefreshObserved {
			t.Errorf("cycle within the period: poster refresh = %q, want %q", got, connector.PosterRefreshObserved)
		}
		clk.Advance(time.Second)
		if got := r.Cycle(ctx).PosterRefresh; got != connector.PosterRefreshFull {
			t.Errorf("cycle once the period passed: poster refresh = %q, want %q", got, connector.PosterRefreshFull)
		}
	})
}

func TestNewConnectorRunner_RefusesUnknownKind(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	_, err := serve.NewConnectorRunner(h.Sink, serve.ConnectorInstanceSettings{
		Instance:      config.ConnectorInstanceConfig{Name: testkit.ConnectorsInstanceWork, Kind: "imap", Enabled: true, Path: "/dev/null"},
		CycleInterval: testCycle,
	}, testkit.NewTestClock(time.Time{}), io.Discard)
	if err == nil || !strings.Contains(err.Error(), `unsupported connector kind "imap"`) {
		t.Fatalf("NewConnectorRunner(kind imap) error = %v, want unsupported connector kind", err)
	}
}

// ---------------------------------------------------------------------
// Isolation and restart
// ---------------------------------------------------------------------

const injectedLoopPanic = "injected connector loop panic"

// slackSchedulerClock parks each real loop/pacer/restart sleep until the
// test releases it. Time still comes entirely from the harness TestClock.
type slackSchedulerClock struct {
	*testkit.TestClock
	waits chan slackSchedulerWait
}

type slackSchedulerWait struct {
	duration time.Duration
	until    time.Time
	instance string
	panicNow chan bool
}

type slackInstanceContextKey struct{}

func (c *slackSchedulerClock) Sleep(ctx context.Context, d time.Duration) {
	name, _ := ctx.Value(slackInstanceContextKey{}).(string)
	w := slackSchedulerWait{duration: d, until: c.Now().Add(d), instance: name, panicNow: make(chan bool, 1)}
	select {
	case c.waits <- w:
	case <-ctx.Done():
		return
	}
	select {
	case injectPanic := <-w.panicNow:
		if injectPanic {
			raiseLoopPanic()
		}
		// Another instance may have advanced the shared clock meanwhile.
		c.TestClock.Sleep(ctx, max(0, w.until.Sub(c.Now())))
	case <-ctx.Done():
	}
}

func (c *slackSchedulerClock) nextWait(t *testing.T, what string) slackSchedulerWait {
	t.Helper()
	select {
	case w := <-c.waits:
		return w
	case <-time.After(waitBudget):
		t.Fatalf("%s: no clock wait within %s", what, waitBudget)
		return slackSchedulerWait{}
	}
}

// Stop before a later diagnostic can render a secret-bearing observation.
func requireSchedulerNoSecrets(t *testing.T, location string, value any, secrets ...testkit.TestSecret) {
	t.Helper()
	data := []byte(fmt.Sprintf("%+v", value))
	if testkit.CountSecretMatches(data, secrets...) != 0 {
		testkit.AssertNoSecrets(t, location, data, secrets...)
		t.FailNow()
	}
}

// Observe real construction without changing its settings, client, or window.
// The context label only identifies a loop's controlled clock waits.
func slackProductionFactory(observe func(build)) serve.ConnectorRunnerFactory {
	return func(sink *core.IngestSink, s serve.ConnectorInstanceSettings, clock core.Clock, log io.Writer) (serve.ConnectorLoop, error) {
		observe(build{sink: sink, settings: s, clock: clock, log: log})
		loop, err := serve.NewConnectorRunner(sink, s, clock, log)
		if err != nil {
			return nil, err
		}
		return loopFunc(func(ctx context.Context, interval time.Duration) error {
			return loop.Run(context.WithValue(ctx, slackInstanceContextKey{}, s.Instance.Name), interval)
		}), nil
	}
}

func TestConnectorScheduler_SharedAuthHandleSurvivesEveryRebuild(t *testing.T) {
	t.Setenv(serve.SlackStartWaitEnvVar, "1")
	for _, failure := range []string{"construction", "returned loop", "panic"} {
		t.Run(failure, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			spec := testkit.ConnectorsSpec{CycleInterval: testCycle.String(), BackfillBudget: "1s", PosterRefreshPeriod: "7m"}
			for i, name := range []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome} {
				spec.Instances = append(spec.Instances, (testkit.SlackInstanceSpec{
					Name: name, Readers: []string{[]string{testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther}[i]},
				}).Entry())
			}
			cfg := parseConnectors(t, spec)
			loops := map[string]*parkedLoop{testkit.ConnectorsInstanceWork: newParkedLoop(), testkit.ConnectorsInstanceHome: newParkedLoop()}
			f := &recordingFactory{behave: func(name string, n int) (serve.ConnectorLoop, error) {
				if n > 1 {
					return loops[name], nil
				}
				switch failure {
				case "construction":
					return nil, errors.New("injected construction failure")
				case "returned loop":
					return loopFunc(func(context.Context, time.Duration) error { return errors.New("injected loop failure") }), nil
				default:
					return loopFunc(func(context.Context, time.Duration) error { raiseLoopPanic(); return nil }), nil
				}
			}}
			clock := testkit.NewTestClock(time.Time{})
			log := &lockedBuffer{}
			sched := newScheduler(t, h.Sink, cfg,
				serve.WithConnectorRunnerFactory(f.factory), serve.WithConnectorSchedulerClock(clock),
				serve.WithConnectorSchedulerLog(log))
			instances := sched.Instances()
			window := instances[0].SlackAuthWindow
			if window == nil || instances[1].SlackAuthWindow != window {
				t.Fatal("Slack instances do not share a non-nil window")
			}
			other := newScheduler(t, h.Sink, cfg, serve.WithConnectorSchedulerClock(clock))
			if other.Instances()[0].SlackAuthWindow == window {
				t.Fatal("independent schedulers share auth state")
			}
			want := map[string]serve.ConnectorInstanceSettings{}
			for _, in := range cfg.Enabled() {
				want[in.Name] = serve.ConnectorInstanceSettings{
					Instance: in, CycleInterval: testCycle, SlackAuthWindow: window,
					SlackStartWait: time.Millisecond,
					Settings:       connector.Settings{BackfillBudget: time.Second, PosterRefreshPeriod: 7 * time.Minute},
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			t.Cleanup(func() { cancel(); stopScheduler(t, sched) })
			if err := sched.Start(ctx); err != nil {
				t.Fatal(err)
			}
			for name, l := range loops {
				recvInterval(t, l.running, name)
			}
			stopScheduler(t, sched)
			if got := f.Builds(); len(got) != 2*len(loops) {
				t.Fatalf("builds = %d, want %d", len(got), 2*len(loops))
			}
			for _, b := range f.Builds() {
				if !reflect.DeepEqual(b.settings, want[b.settings.Instance.Name]) || b.clock != clock || b.sink != h.Sink || b.log != log {
					t.Errorf("build settings changed across %s: %+v, want %+v", failure, b.settings, want[b.settings.Instance.Name])
				}
			}
		})
	}
}

// Serial because each scheduler captures the process environment at construction.
func TestConnectorScheduler_SlackStartWaitBoundaries(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	spec := testkit.ConnectorsSpec{CycleInterval: testCycle.String(), Instances: []testkit.ConnectorsInstanceSpec{
		(testkit.SlackInstanceSpec{Name: testkit.ConnectorsInstanceWork, Readers: []string{testkit.SecretsTokenKey}}).Entry(),
	}}
	cfg := parseConnectors(t, spec)
	for _, tc := range []struct {
		name, value string
		want        time.Duration
	}{
		{name: "unset"},
		{name: "empty"},
		{name: "malformed", value: "private-input-marker"},
		{name: "fractional", value: "0.5"},
		{name: "zero", value: "0"},
		{name: "negative", value: "-1"},
		{name: "above default", value: strconv.FormatInt(slackconn.RateWindow.Milliseconds()+1, 10)},
		{name: "duration overflow", value: strconv.FormatUint(^uint64(0)/uint64(time.Millisecond)+1, 10)},
		{name: "integer overflow", value: "9223372036854775808"},
		{name: "shortest", value: "1", want: time.Millisecond},
		{name: "equal default", value: strconv.FormatInt(slackconn.RateWindow.Milliseconds(), 10), want: slackconn.RateWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(serve.SlackStartWaitEnvVar, tc.value)
			if tc.name == "unset" {
				if err := os.Unsetenv(serve.SlackStartWaitEnvVar); err != nil {
					t.Fatal(err)
				}
			}
			loop := newParkedLoop()
			f := parkedFactory(t, map[string]*parkedLoop{cfg.Enabled()[0].Name: loop})
			log := &lockedBuffer{}
			sched := newScheduler(t, h.Sink, cfg, serve.WithConnectorRunnerFactory(f.factory), serve.WithConnectorSchedulerLog(log))
			t.Cleanup(func() { stopScheduler(t, sched) })
			// The scheduler's captured setting reaches construction even when
			// the environment changes before its first loop starts.
			t.Setenv(serve.SlackStartWaitEnvVar, "2")
			if err := sched.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			recvInterval(t, loop.running, "captured start wait")
			stopScheduler(t, sched)
			if got := f.Builds(); len(got) != 1 || got[0].settings.SlackStartWait != tc.want {
				t.Fatalf("captured creation wait differs from %s", tc.want)
			}
			if log.String() != "" {
				t.Fatal("creation-wait parsing emitted a diagnostic")
			}
			later := newScheduler(t, h.Sink, cfg)
			if got := later.Instances()[0].SlackStartWait; got != 2*time.Millisecond {
				t.Fatalf("new scheduler captured %s, want 2ms", got)
			}
		})
	}
}

// Both generations run NewConnectorRunner and its real Run loop. The first
// is interrupted only once real traffic has ingested messages; the second
// must authenticate and ingest newly revealed messages after its own gate.
func TestConnectorScheduler_SlackStartupAndPanicRebuildWait(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		wait        time.Duration
	}{
		{"production", "", slackconn.RateWindow},
		{"shortened", "1", time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(serve.SlackStartWaitEnvVar, tc.value)
			testkit.SetClosedSidecarEnv(t)
			h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{}})
			sh := h.Slack
			sh.Secrets.Setenv(t)
			clk := &slackSchedulerClock{TestClock: sh.Clock, waits: make(chan slackSchedulerWait)}
			cfg := config.ConnectorsConfig{
				Instances: []config.ConnectorInstanceConfig{sh.Config}, CycleInterval: testCycle,
				BackfillBudget: sh.Settings.BackfillBudget, PosterRefreshPeriod: sh.Settings.PosterRefreshPeriod,
			}
			rt := &serve.Runtime{Store: h.Store, Deployment: connectorDeployment(cfg)}
			serve.SetWorkerStopTimeout(rt, waitBudget)
			rt.SetSinkAvailability(sh.Gate)
			t.Cleanup(func() {
				if err := rt.Close(); err != nil {
					t.Errorf("Runtime.Close: %v", err)
				}
			})
			type construction struct {
				at       time.Time
				requests int
			}
			constructed := make(chan construction, 2)
			factory := slackProductionFactory(func(b build) {
				constructed <- construction{at: b.clock.Now(), requests: sh.Fake.Total()}
			})
			log := &lockedBuffer{}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := rt.StartConnectors(ctx, log,
				serve.WithConnectorSchedulerClock(clk), serve.WithConnectorRunnerFactory(factory),
				serve.WithConnectorBaseURL(sh.Fake.URL())); err != nil {
				t.Fatalf("StartConnectors: %v", err)
			}
			var previousCount int64
			var panicAt time.Time
			for generation := 1; generation <= 2; generation++ {
				var built construction
				select {
				case built = <-constructed:
				case <-time.After(waitBudget):
					t.Fatalf("generation %d: runner was never constructed", generation)
				}
				created, before := built.at, built.requests
				if generation == 2 && !created.Equal(panicAt.Add(testCycle)) {
					t.Fatalf("rebuild at %s, want panic at %s plus scheduler backoff %s", created, panicAt, testCycle)
				}
				gate := clk.nextWait(t, fmt.Sprintf("generation %d startup", generation))
				if got := sh.Fake.Total(); got != before || gate.duration != tc.wait || !clk.Now().Equal(created) {
					t.Fatalf("generation %d before eligibility: requests +%d, wait %s, elapsed %s; want no requests and a fresh %s wait",
						generation, got-before, gate.duration, clk.Now().Sub(created), tc.wait)
				}
				gate.panicNow <- false
				// A full creation wait overruns the first cycle; a shortened wait
				// leaves the remainder of that cycle before the next one.
				parked := clk.nextWait(t, fmt.Sprintf("generation %d completed cycles", generation))
				wantPark := testCycle - tc.wait
				if wantPark <= 0 {
					wantPark = testCycle
				}
				if parked.duration != wantPark {
					t.Fatalf("generation %d completed-cycle wait = %s, want %s", generation, parked.duration, wantPark)
				}
				requests := sh.Fake.Requests()[before:]
				requireSchedulerNoSecrets(t, "startup requests", requests, sh.FakeToken, sh.Secrets.AdminSecret)
				if len(requests) == 0 || requests[0].Method != slackconn.MethodAuthTest {
					t.Fatalf("generation %d: first request must be auth.test", generation)
				}
				for _, req := range requests {
					if req.At.Before(created.Add(tc.wait)) {
						t.Errorf("generation %d: %s at %s precedes creation %s plus %s", generation, req.Method, req.At, created, tc.wait)
					}
				}
				if !requests[0].At.Equal(created.Add(tc.wait)) {
					t.Errorf("generation %d: first request at %s, want eligibility %s", generation, requests[0].At, created.Add(tc.wait))
				}
				count := sh.StoredCount(t, fakeslack.ChannelPublic)
				if count <= previousCount {
					t.Fatalf("generation %d stored %d messages, want progress beyond %d", generation, count, previousCount)
				}
				health, ok := sh.Health(t)
				requireSchedulerNoSecrets(t, "startup health", health, sh.FakeToken, sh.Secrets.AdminSecret)
				if !ok || health.State != "ok" || health.LastSuccessfulCycleAt.Before(created.Add(tc.wait).Truncate(time.Second)) {
					t.Fatalf("generation %d: health = %+v, present = %v; want successful cycle after eligibility", generation, health, ok)
				}
				if generation == 1 {
					// Rebuilds retain the scheduler's captured creation wait.
					t.Setenv(serve.SlackStartWaitEnvVar, "2")
					previousCount = count
					sh.Fake.AdvancePhase(t)
					panicAt = clk.Now()
					parked.panicNow <- true
					backoff := clk.nextWait(t, "scheduler panic backoff")
					output := log.String()
					requireSchedulerNoSecrets(t, "startup panic log", output, sh.FakeToken, sh.Secrets.AdminSecret)
					if backoff.duration != testCycle || !clk.Now().Equal(panicAt) || !strings.Contains(output, "recovered panic: "+injectedLoopPanic) {
						t.Fatalf("panic recovery: wait %s at %s, want scheduler backoff %s at %s; log %s", backoff.duration, clk.Now(), testCycle, panicAt, output)
					}
					backoff.panicNow <- false
				}
			}
			// Cancellation releases the rebuilt real loop from its parked sleep;
			// runtime cleanup joins it before the harness closes its store and fake.
			cancel()
		})
	}
}

func TestConnectorScheduler_SharedAuthPressureAndReplacement(t *testing.T) {
	t.Setenv(serve.SlackStartWaitEnvVar, "")
	testkit.SetClosedSidecarEnv(t)
	instances := testkit.SlackTwoWorkspaceInstances()
	instances[0].Readers[0].UserID = fakeslack.UserBot
	scenario := fakeslack.BotScenario()
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Instances: instances,
		// Auth admission is under pressure here; keep unrelated paging
		// below its own cap so the peer has eligible ingest work.
		Fake: fakeslack.Options{Scenario: &scenario, PageSize: len(scenario.Messages)},
	}})
	sh := h.Slack
	sh.Secrets.Setenv(t)
	sh.Clock.Advance(17*time.Second + time.Millisecond)
	clk := &slackSchedulerClock{TestClock: sh.Clock, waits: make(chan slackSchedulerWait)}
	cfg := config.ConnectorsConfig{
		Instances:     []config.ConnectorInstanceConfig{sh.Config, sh.ForInstance(t, testkit.ConnectorsInstanceHome).Config},
		CycleInterval: testCycle, BackfillBudget: sh.Settings.BackfillBudget, PosterRefreshPeriod: sh.Settings.PosterRefreshPeriod,
	}
	rt := &serve.Runtime{Store: h.Store, Deployment: connectorDeployment(cfg)}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	rt.SetSinkAvailability(sh.Gate)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	t.Cleanup(func() {
		cancel()
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	constructed := make(chan build, 3)
	log := &lockedBuffer{}
	if err := rt.StartConnectors(ctx, log,
		serve.WithConnectorSchedulerClock(testkit.NewTestClock(time.Time{})), // The final option must win.
		serve.WithConnectorSchedulerClock(clk), serve.WithConnectorBaseURL(sh.Fake.URL()),
		serve.WithConnectorRunnerFactory(slackProductionFactory(func(b build) { constructed <- b }))); err != nil {
		t.Fatal(err)
	}
	const work, home = testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome
	initial := map[string]slackSchedulerWait{}
	for range len(cfg.Instances) {
		w := clk.nextWait(t, "initial creation gate")
		if w.duration != slackconn.RateWindow {
			t.Fatalf("creation wait = %s, want %s", w.duration, slackconn.RateWindow)
		}
		initial[w.instance] = w
	}
	if len(initial) != 2 || sh.Fake.Total() != 0 {
		t.Fatal("both real clients must wait before any traffic")
	}
	next := func(name string, duration time.Duration) slackSchedulerWait {
		t.Helper()
		w := clk.nextWait(t, name)
		if w.instance != name || w.duration != duration {
			t.Fatalf("wait = %q %s, want %q %s", w.instance, w.duration, name, duration)
		}
		return w
	}
	nextUntil := func(name string, until time.Time) slackSchedulerWait {
		t.Helper()
		w := clk.nextWait(t, name)
		if w.instance != name || !w.until.Equal(until) || w.duration != until.Sub(clk.Now()) {
			t.Fatalf("wait = %q until %v (%s), want %q until %v", w.instance, w.until, w.duration, name, until)
		}
		return w
	}
	count := func(name string) int64 {
		t.Helper()
		n, err := h.Store.CountItems(ctx, store.ListFilter{Source: name, Scope: fakeslack.ChannelPublic})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	initial[work].panicNow <- false
	workParked := next(work, testCycle)
	workBefore := count(work)
	if workBefore == 0 || count(home) != 0 || sh.Fake.Count(slackconn.MethodAuthTest) != 1 {
		t.Fatal("first instance must authenticate and ingest while the second is still at startup")
	}
	first := clk.Now()
	tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
	// The first client's send plus the other's retries fill the shared
	// window. Each 429 first gets a 1s connector hold wait; after the last
	// hold, the shared window adds its separate pacing wait.
	sh.Fake.RateLimitNext(t, slackconn.MethodAuthTest, tier.Cap()-1, 1)
	initial[home].panicNow <- false
	for i := 1; i < tier.Cap(); i++ {
		next(home, time.Second).panicNow <- false
	}
	homeWaiting := nextUntil(home, first.Add(slackconn.RateWindow))
	if sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap() || count(home) != 0 {
		t.Fatal("shared auth pressure did not bind before the second instance ingested")
	}
	// Publish after the shared wait is observed. This must be new ingest
	// while the other instance still has no auth room, not old progress.
	sh.Fake.AdvancePhase(t)
	clk.Advance(time.Second)
	beforeNonAuth := sh.Fake.Total() - sh.Fake.Count(slackconn.MethodAuthTest)
	workParked.panicNow <- false
	workParked = next(work, testCycle)
	if count(work) <= workBefore || !clk.Now().Before(homeWaiting.until) || sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap() || sh.Fake.Total()-sh.Fake.Count(slackconn.MethodAuthTest) <= beforeNonAuth {
		t.Fatal("authenticated peer did not make new non-auth and durable ingest progress during shared admission waiting")
	}
	homeWaiting.panicNow <- false
	homeParked := next(home, testCycle)
	if count(home) == 0 || sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap()+1 {
		t.Fatal("second instance failed to authenticate and ingest after shared expiry")
	}
	// Make work require reauthentication through the real connector's auth
	// failure handling, then rebuild home while work is still retrying.
	// Each 429 again gets its 1s hold before the shared-window pacing wait.
	sh.Fake.SetTokenFault(t, testkit.SecretsTokenKey, slackconn.MethodUsersConversations, "", fakeslack.TokenFault{Error: fakeslack.ErrInvalidAuth})
	workParked.panicNow <- false
	workParked = next(work, testCycle)
	blockedAt := clk.Now()
	sh.Fake.ClearTokenFault(t, testkit.SecretsTokenKey, slackconn.MethodUsersConversations, "")
	homeParked.panicNow <- true
	backoff := next("", testCycle)
	backoff.panicNow <- false
	replacementStart := next(home, slackconn.RateWindow)
	// Leave the replacement at its genuine startup wait while the peer
	// generates still-live history. Merely retaining pre-build timestamps
	// would prove nothing: the startup delay would expire all of them.
	clk.Advance(blockedAt.Add(ingest.AuthRetryInterval).Sub(clk.Now()))
	beforeReauth := sh.Fake.Count(slackconn.MethodAuthTest)
	reauthAt := clk.Now()
	sh.Fake.RateLimitNext(t, slackconn.MethodAuthTest, tier.Cap(), 1)
	workParked.panicNow <- false
	for i := 1; i <= tier.Cap(); i++ {
		next(work, time.Second).panicNow <- false
	}
	workWaiting := nextUntil(work, reauthAt.Add(slackconn.RateWindow))
	if sh.Fake.Count(slackconn.MethodAuthTest)-beforeReauth != tier.Cap() || clk.Now().Before(replacementStart.until) {
		t.Fatal("replacement premise: need a full live auth window after its creation deadline")
	}
	replacementStart.panicNow <- false
	replacementWaiting := nextUntil(home, workWaiting.until)
	if sh.Fake.Count(slackconn.MethodAuthTest)-beforeReauth != tier.Cap() {
		t.Fatal("replacement reset shared history and sent before expiry")
	}
	replacementWaiting.panicNow <- false
	next(home, testCycle)
	if count(home) == 0 || sh.Fake.Count(slackconn.MethodAuthTest)-beforeReauth != tier.Cap()+1 {
		t.Fatal("replacement failed to resume at shared expiry")
	}
	workWaiting.panicNow <- false
	// The replacement used the one expired slot. Work must recheck the
	// shared gate on wakeup and wait for the next original send to expire.
	next(work, time.Second).panicNow <- false
	next(work, testCycle)
	if count(work) <= workBefore || sh.Fake.Count(slackconn.MethodAuthTest) != 2*tier.Cap()+3 {
		t.Fatal("peer reauthentication failed to finish with exact attempt accounting")
	}
	var window *slackconn.AuthWindow
	for range 3 {
		select {
		case b := <-constructed:
			if window == nil {
				window = b.settings.SlackAuthWindow
			}
			if window == nil || b.settings.SlackAuthWindow != window || b.clock != clk {
				t.Fatal("real construction changed the shared handle or final scheduler clock")
			}
		case <-time.After(waitBudget):
			t.Fatal("missing real construction observation")
		}
	}
	var times []time.Time
	limited, successful := 0, 0
	requests := sh.Fake.Requests()
	requireSchedulerNoSecrets(t, "shared auth requests", requests, sh.ReaderTokens[testkit.SecretsTokenKey], sh.ReaderTokens[testkit.SecretsTokenKeyOther], sh.Secrets.AdminSecret)
	for _, req := range requests {
		if req.Method == slackconn.MethodAuthTest {
			times = append(times, req.At)
			switch req.Status {
			case http.StatusTooManyRequests:
				limited++
			case http.StatusOK:
				successful++
			default:
				t.Errorf("unexpected auth response: status %d, error %q", req.Status, req.Error)
			}
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() || limited != 2*tier.Cap()-1 || successful != 4 || !times[tier.Cap()].Equal(first.Add(slackconn.RateWindow)) {
		t.Errorf("rolling max %d, limited %d, successful %d, first expiry %v; want %d, %d, 4, %v", got, limited, successful, times[tier.Cap()], tier.Cap(), 2*tier.Cap()-1, first.Add(slackconn.RateWindow))
	}
	cancel()
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	testkit.AssertNoSecrets(t, "scheduler log", []byte(log.String()), sh.ReaderTokens[testkit.SecretsTokenKey], sh.ReaderTokens[testkit.SecretsTokenKeyOther], sh.Secrets.AdminSecret)
}

// More keys for the same bot than the process cap, spread over differently
// bound instances. Foreign identities still consume auth capacity, but cannot
// contribute data. Every rebuilt Reader must pass its own creation gate.
func TestConnectorScheduler_ManyReadersAcrossBoundInstances(t *testing.T) {
	t.Setenv(serve.SlackStartWaitEnvVar, "")
	testkit.SetClosedSidecarEnv(t)
	tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
	const work, home = testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome
	instances := []testkit.SlackInstanceOptions{
		{Name: work, Readers: []testkit.SlackReaderOptions{{Key: testkit.SecretsTokenKey, TeamID: fakeslack.BotTeamID, UserID: fakeslack.BotWorkspaceUser}}},
		{Name: home, Readers: []testkit.SlackReaderOptions{{Key: testkit.SecretsTokenKeyOther, UserID: fakeslack.UserBot}}},
	}
	for i := 0; i <= tier.Cap(); i++ {
		instances[0].Readers = append(instances[0].Readers, testkit.SlackReaderOptions{
			Key: fmt.Sprintf("%s_%d", testkit.SecretsUnusedKey, i), UserID: fakeslack.UserBot,
		})
	}
	scenario := fakeslack.BotScenario()
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Instances: instances, Fake: fakeslack.Options{Scenario: &scenario, PageSize: len(scenario.Messages)},
	}})
	sh := h.Slack
	peer := sh.ForInstance(t, home)
	sh.Secrets.Setenv(t)
	for name, tenant := range map[string]string{work: fakeslack.BotTeamID, home: fakeslack.TeamID} {
		if _, err := h.Store.BindConnectorTenant(t.Context(), name, tenant, sh.Clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	clk := &slackSchedulerClock{TestClock: sh.Clock, waits: make(chan slackSchedulerWait)}
	cfg := config.ConnectorsConfig{
		Instances: []config.ConnectorInstanceConfig{sh.Config, peer.Config}, CycleInterval: testCycle,
		BackfillBudget: sh.Settings.BackfillBudget, PosterRefreshPeriod: sh.Settings.PosterRefreshPeriod,
	}
	rt := &serve.Runtime{Store: h.Store, Deployment: connectorDeployment(cfg)}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	rt.SetSinkAvailability(sh.Gate)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	constructed := make(chan build, 3)
	log := &lockedBuffer{}
	if err := rt.StartConnectors(ctx, log, serve.WithConnectorSchedulerClock(clk), serve.WithConnectorBaseURL(sh.Fake.URL()),
		serve.WithConnectorRunnerFactory(slackProductionFactory(func(b build) { constructed <- b }))); err != nil {
		t.Fatal(err)
	}
	next := func(instance string, duration time.Duration) slackSchedulerWait {
		t.Helper()
		w := clk.nextWait(t, instance)
		if w.instance != instance || w.duration != duration {
			t.Fatalf("wait = %q %s; want %q %s", w.instance, w.duration, instance, duration)
		}
		return w
	}
	initial := map[string]slackSchedulerWait{}
	for range 2 {
		w := clk.nextWait(t, "initial Reader creation")
		if w.duration != slackconn.RateWindow {
			t.Fatalf("initial creation wait = %s", w.duration)
		}
		initial[w.instance] = w
	}
	if len(initial) != 2 || sh.Fake.Total() != 0 {
		t.Fatal("both instances must wait without sending any request")
	}
	initial[home].panicNow <- false
	peerWait := next(home, testCycle)
	peerBefore := peer.StoredCount(t, fakeslack.ChannelPublic)
	if peerBefore == 0 || sh.Fake.Count(slackconn.MethodAuthTest) != 1 {
		t.Fatal("correctly bound peer did not authenticate and ingest")
	}
	initial[work].panicNow <- false
	pressure := next(work, slackconn.RateWindow)
	if sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap() || sh.StoredCount(t, fakeslack.ChannelPublic) != 0 {
		t.Fatal("foreign Tenant authentications did not consume the shared process window")
	}
	// Home is still eligible while work is blocked on its next Reader.
	sh.Fake.AdvancePhase(t)
	peerWait.panicNow <- false
	next(home, testCycle)
	if peer.StoredCount(t, fakeslack.ChannelPublic) <= peerBefore || !clk.Now().Before(pressure.until) || sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap() {
		t.Fatal("healthy peer did not make new ingest progress during the shared auth wait")
	}
	pressure.panicNow <- false
	workWait := next(work, testCycle)
	if sh.Fake.Count(slackconn.MethodAuthTest) != tier.Cap()+3 {
		t.Fatal("the first cycle did not attempt every configured Reader exactly once")
	}
	workWait.panicNow <- true
	next("", testCycle).panicNow <- false
	creation := next(work, slackconn.RateWindow)
	before := sh.Fake.Count(slackconn.MethodAuthTest)
	beforeRequests := sh.Fake.Total()
	creation.panicNow <- false
	next(work, slackconn.RateWindow).panicNow <- false
	next(work, testCycle)
	if sh.Fake.Count(slackconn.MethodAuthTest)-before != len(instances[0].Readers) {
		t.Fatal("rebuilt first cycle did not attempt every configured Reader")
	}
	var shared *slackconn.AuthWindow
	for range 3 {
		select {
		case b := <-constructed:
			if shared == nil {
				shared = b.settings.SlackAuthWindow
			}
			if shared == nil || b.settings.SlackAuthWindow != shared || b.clock != clk {
				t.Fatal("a key, instance or rebuild received a different process auth window")
			}
		case <-time.After(waitBudget):
			t.Fatal("missing production construction")
		}
	}
	secrets := []testkit.TestSecret{sh.Secrets.AdminSecret}
	for _, token := range sh.ReaderTokens {
		secrets = append(secrets, token)
	}
	snapshots, err := h.Store.ListConnectorStatusSnapshots(ctx)
	requireSchedulerNoSecrets(t, "snapshot read error", err, secrets...)
	requireSchedulerNoSecrets(t, "snapshots", snapshots, secrets...)
	if err != nil || len(snapshots) != 2 {
		t.Fatalf("snapshots: %d, error %v", len(snapshots), err)
	}
	for _, snapshot := range snapshots {
		wantTenant, wantReaders := fakeslack.TeamID, instances[1].Readers
		if snapshot.Instance == work {
			wantTenant, wantReaders = fakeslack.BotTeamID, instances[0].Readers
		}
		if snapshot.Tenant == nil || snapshot.Tenant.TenantID != wantTenant || len(snapshot.Credentials) != len(wantReaders) {
			t.Fatalf("Tenant or Reader attribution changed for %q", snapshot.Instance)
		}
		states := map[string]ingest.CredentialState{}
		for _, credential := range snapshot.Credentials {
			states[credential.Credential] = credential.State
			if credential.State == ingest.CredentialStateTenantMismatch && credential.PosterID != "" {
				t.Fatal("foreign Reader contributed a poster identity")
			}
		}
		for i, reader := range wantReaders {
			wantState, attempts := ingest.CredentialStateOK, 1
			if snapshot.Instance == work {
				attempts = 2
				if i > 0 {
					wantState = ingest.CredentialStateTenantMismatch
				}
			}
			if states[reader.Key] != wantState || sh.Fake.TokenCount(reader.Key, slackconn.MethodAuthTest) != attempts {
				t.Fatalf("Reader %q: state %s or auth attempts differ from %s / %d", reader.Key, states[reader.Key], wantState, attempts)
			}
			if i > 0 && sh.Fake.TokenCount(reader.Key, slackconn.MethodUsersConversations) != 0 {
				t.Fatal("foreign Reader was allowed to list conversations")
			}
		}
	}
	if sh.StoredCount(t, fakeslack.ChannelPublic) != 1 || sh.StoredCount(t, fakeslack.BotWorkspaceChannel) != 1 || peer.StoredCount(t, fakeslack.BotWorkspaceChannel) != 0 {
		t.Fatal("workspace data crossed instance boundaries")
	}
	var times []time.Time
	for _, req := range sh.Fake.Requests() {
		if req.Method == slackconn.MethodAuthTest {
			times = append(times, req.At)
			if req.TokenName != testkit.SecretsTokenKeyOther && sh.Fake.TokenCount(req.TokenName, slackconn.MethodAuthTest) != 2 {
				t.Fatal("rebuilt Reader did not use its own configured key")
			}
			if req.Seq > beforeRequests && req.At.Before(creation.until) {
				t.Fatal("rebuilt Reader sent before its creation deadline")
			}
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() {
		t.Fatalf("process auth rolling maximum = %d, want %d", got, tier.Cap())
	}
	for _, instance := range []*testkit.SlackHarness{sh, peer} {
		counts := map[string]map[string]int{}
		for _, row := range instance.RequestCounts(t) {
			if counts[row.Credential] == nil {
				counts[row.Credential] = map[string]int{}
			}
			counts[row.Credential][row.Method] = row.Last60Minutes
		}
		if len(counts) != len(instance.Config.Slack.Readers) {
			t.Fatal("durable counts include a missing or foreign Reader key")
		}
		for _, key := range instance.Config.Slack.Readers {
			if !reflect.DeepEqual(counts[key], sh.Fake.TokenCounts(key)) {
				t.Fatalf("durable per-Reader counts for %q differ from attributed fake requests", key)
			}
		}
	}
	testkit.AssertNoSecrets(t, "scheduler log", []byte(log.String()), secrets...)
	testkit.AssertNoSecrets(t, "request counts", []byte(fmt.Sprintf("%+v", sh.Fake.Requests())), secrets...)
}

// raiseLoopPanic is the named frame the injected panic comes from, so
// the logged stack can be checked for the panic site.
func raiseLoopPanic() { panic(injectedLoopPanic) }

type slackRequestObserver struct {
	base    http.RoundTripper
	observe func(*http.Request) error
}

func (o slackRequestObserver) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := o.observe(r); err != nil {
		return nil, err
	}
	return o.base.RoundTrip(r)
}

// Serial: the production provider resolves the test-owned secrets environment,
// and the default transport is observed and restored for this test.
// Capture its real runner at the scheduler seam, then drive cycles explicitly
// so retries use injected time and no background cycle races a file change.
func TestConnectorScheduler_ReaderSecretsReloadByKey(t *testing.T) {
	t.Setenv(serve.SlackStartWaitEnvVar, "")
	testkit.SetClosedSidecarEnv(t)
	readers := testkit.SlackDMRosterReaders()
	readers[0].NoToken = true
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Readers: readers, Fake: testkit.SlackDMListFake(),
	}})
	sh := h.Slack
	sh.Secrets.Setenv(t)
	const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	secrets := []testkit.TestSecret{sh.ReaderTokens[first], sh.ReaderTokens[second], sh.Secrets.AdminSecret}
	accepted := []testkit.TestSecret{sh.ReaderTokens[first], sh.ReaderTokens[second]}
	base := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = base })
	http.DefaultTransport = slackRequestObserver{base: base, observe: func(r *http.Request) error {
		if !strings.HasPrefix(r.URL.String(), sh.Fake.URL()) {
			t.Error("Reader request left the fake Slack API")
			return errors.New("unexpected Reader request destination")
		}
		matched := false
		for _, token := range accepted {
			matched = matched || r.Header.Get("Authorization") == "Bearer "+token.Reveal()
		}
		if !matched {
			t.Error("Reader Authorization header does not hold its registered token")
		}
		testkit.AssertNoSecrets(t, "request URL", []byte(r.URL.String()), secrets...)
		testkit.AssertNoSecrets(t, "decoded request query", []byte(fmt.Sprint(r.URL.Query())), secrets...)
		if r.Body != nil {
			body, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				return errors.New("cannot inspect Reader request body")
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			testkit.AssertNoSecrets(t, "request body", body, secrets...)
		}
		headers := r.Header.Clone()
		headers.Del("Authorization")
		testkit.AssertNoSecrets(t, "other request headers", []byte(fmt.Sprint(headers)), secrets...)
		return nil
	}}
	cfg := config.ConnectorsConfig{
		Instances: []config.ConnectorInstanceConfig{sh.Config}, CycleInterval: testCycle,
		BackfillBudget: sh.Settings.BackfillBudget, PosterRefreshPeriod: sh.Settings.PosterRefreshPeriod,
	}
	rt := &serve.Runtime{Store: h.Store, Deployment: connectorDeployment(cfg)}
	serve.SetWorkerStopTimeout(rt, waitBudget)
	rt.SetSinkAvailability(sh.Gate)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	ready := make(chan *connector.Runner, 1)
	log := &lockedBuffer{}
	err := rt.StartConnectors(t.Context(), log, serve.WithConnectorSchedulerClock(sh.Clock),
		serve.WithConnectorBaseURL(sh.Fake.URL()),
		serve.WithConnectorRunnerFactory(func(sink *core.IngestSink, settings serve.ConnectorInstanceSettings, clock core.Clock, log io.Writer) (serve.ConnectorLoop, error) {
			loop, err := serve.NewConnectorRunner(sink, settings, clock, log)
			if err != nil {
				return nil, err
			}
			ready <- loop.(*connector.Runner)
			return loopFunc(func(ctx context.Context, _ time.Duration) error { <-ctx.Done(); return nil }), nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	var runner *connector.Runner
	select {
	case runner = <-ready:
	case <-time.After(waitBudget):
		t.Fatal("production runner was never constructed")
	}
	cycle := func(t *testing.T) {
		t.Helper()
		report := runner.Cycle(t.Context())
		requireSchedulerNoSecrets(t, "cycle report", report, secrets...)
		if report.InstanceError != nil || report.Aborted {
			t.Fatalf("healthy Reader must keep the cycle operational: %+v", report)
		}
	}
	checkStates := func(t *testing.T, wantFirst, wantSecond ingest.CredentialState) {
		t.Helper()
		snapshots, err := h.Store.ListConnectorStatusSnapshots(t.Context())
		requireSchedulerNoSecrets(t, "credential snapshot read error", err, secrets...)
		requireSchedulerNoSecrets(t, "credential snapshots", snapshots, secrets...)
		if err != nil || len(snapshots) != 1 {
			t.Fatalf("credential snapshots: %d entries, error %v", len(snapshots), err)
		}
		got := map[string]ingest.CredentialState{}
		for _, credential := range snapshots[0].Credentials {
			got[credential.Credential] = credential.State
		}
		if want := (map[string]ingest.CredentialState{first: wantFirst, second: wantSecond}); !reflect.DeepEqual(got, want) {
			t.Fatalf("Reader states = %v, want %v", got, want)
		}
		if snapshots[0].Tenant == nil || snapshots[0].Tenant.TenantID != fakeslack.TeamID {
			t.Fatal("Readers did not retain the instance Tenant")
		}
	}
	cycle(t)
	checkStates(t, ingest.CredentialStateAuth, ingest.CredentialStateOK)
	if sh.Fake.TokenCount(first, slackconn.MethodAuthTest) != 0 || sh.Fake.TokenCount(second, slackconn.MethodAuthTest) != 1 || sh.StoredCount(t, fakeslack.ChannelPrivate) == 0 || sh.StoredCount(t, fakeslack.ChannelPublic) != 0 {
		t.Fatal("missing first key must send nothing while the second Reader ingests its private channel")
	}
	for _, variant := range []testkit.SecretsVariant{
		testkit.SecretsAbsent, testkit.SecretsGroupBits, testkit.SecretsOtherBits,
		testkit.SecretsDirectory, testkit.SecretsSymlink, testkit.SecretsParseFailure, testkit.SecretsDuplicateKey,
	} {
		t.Run(variant.String(), func(t *testing.T) {
			bad := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: variant, Tokens: []testkit.SecretsToken{
				{Key: first, Value: sh.ReaderTokens[first]}, {Key: second, Value: sh.ReaderTokens[second]},
			}})
			bad.Setenv(t)
			secrets = append(secrets, bad.AdminSecret)
			before := sh.Fake.TokenCount(second, slackconn.MethodUsersConversations)
			sh.Clock.Advance(ingest.AuthRetryInterval)
			cycle(t)
			checkStates(t, ingest.CredentialStateAuth, ingest.CredentialStateOK)
			if sh.Fake.Count(slackconn.MethodAuthTest) != 1 || sh.Fake.TokenCount(second, slackconn.MethodUsersConversations) <= before {
				t.Fatal("rejected file must send no auth request; the accepted peer must keep listing")
			}
		})
	}
	wrong := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenUser)
	secrets = append(secrets, wrong)
	sh.RotateReaderToken(t, first, wrong)
	sh.Clock.Advance(ingest.AuthRetryInterval)
	cycle(t)
	checkStates(t, ingest.CredentialStateAuth, ingest.CredentialStateOK)
	if sh.Fake.Count(slackconn.MethodAuthTest) != 1 {
		t.Fatal("wrong-shaped first value reached auth.test")
	}
	sh.RotateReaderToken(t, first, sh.ReaderTokens[first])
	sh.Clock.Advance(ingest.AuthRetryInterval)
	cycle(t)
	checkStates(t, ingest.CredentialStateOK, ingest.CredentialStateOK)
	if sh.Fake.TokenCount(first, slackconn.MethodAuthTest) != 1 || sh.Fake.TokenCount(second, slackconn.MethodAuthTest) != 1 || sh.StoredCount(t, fakeslack.ChannelPublic) == 0 {
		t.Fatal("restored first key did not authenticate independently and ingest its public channel")
	}
	rotated := testkit.NewSlackBotToken(t)
	secrets = append(secrets, rotated)
	accepted = append(accepted, rotated)
	const replacement = first + "_rotated"
	sh.Fake.RotateToken(t, first, fakeslack.Token{Name: replacement, Value: rotated.Reveal(), TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPublic})
	sh.RotateReaderToken(t, first, rotated)
	sh.RemoveReaderToken(t, second)
	// The accepted peer retains its value even after its file entry is removed.
	cycle(t)
	checkStates(t, ingest.CredentialStateAuth, ingest.CredentialStateOK)
	sh.Clock.Advance(ingest.AuthRetryInterval)
	cycle(t)
	checkStates(t, ingest.CredentialStateOK, ingest.CredentialStateOK)
	if sh.Fake.TokenCount(replacement, slackconn.MethodAuthTest) != 1 || sh.Fake.TokenCount(second, slackconn.MethodAuthTest) != 1 {
		t.Fatal("rotation reloaded the wrong key or reauthenticated the accepted peer")
	}
	sh.Fake.RevokeNamedToken(t, second)
	cycle(t)
	sh.Clock.Advance(ingest.AuthRetryInterval)
	cycle(t)
	checkStates(t, ingest.CredentialStateOK, ingest.CredentialStateAuth)
	if sh.Fake.Count(slackconn.MethodAuthTest) != 3 {
		t.Fatal("removed second key sent an authentication request")
	}
	for _, req := range sh.Fake.Requests() {
		if req.TokenName == fakeslack.UnknownTokenName || req.TokenName == fakeslack.OwnerTokenName {
			t.Fatal("a production Reader used an unregistered credential")
		}
	}
	testkit.AssertNoSecrets(t, "requests", []byte(fmt.Sprintf("%+v", sh.Fake.Requests())), secrets...)
	testkit.AssertNoSecrets(t, "scheduler log", []byte(log.String()), secrets...)
}

// A repeatedly panicking instance must lose its stale healthy state,
// retry less often and retain just its first stack. Both recovery entry
// points use the real scheduler and store with the existing fake clock.
// Recovery, including a suppressed repeat, must preserve Credential reports,
// Tenant bindings, purge state and both cycle timestamps on the instance/peer.
func TestConnectorScheduler_RepeatedPanicsRecordHealthBackOffAndLimitStacks(t *testing.T) {
	for _, site := range []string{"loop", "factory"} {
		t.Run(site, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			clk := testkit.NewTestClock(time.Time{})
			started := clk.Now()
			log := &lockedBuffer{}
			work, home := testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome
			lastOK := clk.Now().Add(-time.Minute)
			lastPosters := lastOK.Add(-time.Minute)
			credentials := make(map[string][]store.ConnectorCredential)
			tenants := make(map[string]*store.ConnectorTenant)
			purges := make(map[string]store.ConnectorPurge)
			purgeRows := make(map[string][]string)
			cc, err := core.NewConnectorCore(h.Sink, core.WithConnectorClock(clk))
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{work, home} {
				credentials[name] = []store.ConnectorCredential{
					{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, PosterID: name + ":" + testkit.ContractPosterNative},
					{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateDuplicate, DuplicateOf: testkit.SecretsTokenKey},
				}
				writeHealth(t, h.Store, name, store.HealthUpdate{State: "ok", LastSuccessfulCycleAt: lastOK,
					LastFullPosterRefreshAt: lastPosters, ReplaceCredentials: true, Credentials: credentials[name]})
				tenants[name] = &store.ConnectorTenant{Instance: name, TenantID: name + "-tenant", BoundAt: lastPosters}
				if _, err := h.Store.BindConnectorTenant(t.Context(), name, tenants[name].TenantID, tenants[name].BoundAt); err != nil {
					t.Fatalf("seed Tenant for %s: %v", name, err)
				}
				ci, err := cc.Instance(name)
				if err != nil {
					t.Fatal(err)
				}
				a, b := testkit.ContractConversationNative, testkit.ContractConversationNativeOther
				initial := []ingest.Conversation{testkit.FakeConversation(a)}
				listed := b
				purgeRows[name] = []string{"population:" + name + ":" + a}
				if name == work {
					initial = append(initial, testkit.FakeConversation(b))
					listed = a
					purgeRows[name] = []string{"unfinished:" + name + ":" + b}
				}
				if err := ci.SyncConversations(t.Context(), initial); err != nil {
					t.Fatal(err)
				}
				if _, err := ci.EnsurePurge(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := ci.SyncConversations(t.Context(), []ingest.Conversation{testkit.FakeConversation(listed)}); err != nil {
					t.Fatal(err)
				}
				purges[name], err = ci.FixPurge(t.Context(), []string{listed})
				if err != nil {
					t.Fatal(err)
				}
				p := purges[name]
				if name == work {
					if p.State != core.ConnectorPurgeRunning || p.ConversationCount != 1 || p.FixedAt != clk.Now() {
						t.Fatalf("running panic premise: %+v", p)
					}
				} else if p.State != core.ConnectorPurgePending || p.RefusedPopulationSize != 1 || p.RefusedAt != clk.Now() {
					t.Fatalf("pending peer premise: %+v", p)
				}
			}
			checkBindings := func() {
				snapshots, err := h.Store.ListConnectorStatusSnapshots(context.Background())
				if err != nil {
					t.Errorf("panic recovery snapshots: %v", err)
					return
				}
				got := make(map[string][]store.ConnectorCredential)
				gotTenants := make(map[string]*store.ConnectorTenant)
				for _, snapshot := range snapshots {
					got[snapshot.Instance] = snapshot.Credentials
					gotTenants[snapshot.Instance] = snapshot.Tenant
				}
				if !reflect.DeepEqual(got, credentials) {
					t.Errorf("Credentials after panic: %+v, want %+v", got, credentials)
				}
				if !reflect.DeepEqual(gotTenants, tenants) {
					t.Errorf("Tenants after panic: %+v, want %+v", gotTenants, tenants)
				}
				for _, name := range []string{work, home} {
					p, err := h.Store.GetConnectorPurge(context.Background(), name)
					if err != nil || p != purges[name] {
						t.Errorf("panic changed purge for %s: %+v, %v", name, p, err)
					}
					rows, err := h.Store.DB().Query(`SELECT 'population:' || conversation_ref FROM connector_purge_population WHERE instance = ? UNION ALL SELECT 'unfinished:' || conversation_ref FROM connector_purge_conversations WHERE instance = ? ORDER BY 1`, name, name)
					if err != nil {
						t.Errorf("purge rows: %v", err)
						continue
					}
					var got []string
					for rows.Next() {
						var ref string
						if err := rows.Scan(&ref); err != nil {
							t.Errorf("purge row: %v", err)
						}
						got = append(got, ref)
					}
					if err := rows.Err(); err != nil {
						t.Errorf("purge rows: %v", err)
					}
					rows.Close()
					if !reflect.DeepEqual(got, purgeRows[name]) {
						t.Errorf("panic changed purge relations for %s: %v, want %v", name, got, purgeRows[name])
					}
				}
			}
			restarted, other := newParkedLoop(), newParkedLoop()
			var firstPanicLog string
			f := &recordingFactory{behave: func(name string, n int) (serve.ConnectorLoop, error) {
				if name == home {
					return other, nil
				}
				if n == 2 {
					checkBindings()
					// Restore health before the suppressed panic at 20s.
					if err := h.Store.UpdateConnectorHealth(context.Background(), work, store.HealthUpdate{State: "ok"}); err != nil {
						t.Errorf("restore health before second panic: %v", err)
						return restarted, nil
					}
					firstPanicLog = log.String()
				}
				if n == 3 {
					// Observe the second recovery before the third panic at 60s
					// can update health or emit the first summary.
					got, err := h.Store.GetConnectorHealth(context.Background(), work)
					if err != nil {
						t.Errorf("health after suppressed panic: %v", err)
					} else if got.State != string(ingest.ClassInternal) || !got.LastSuccessfulCycleAt.Equal(lastOK) || !got.LastFullPosterRefreshAt.Equal(lastPosters) {
						t.Errorf("health after suppressed panic: %+v; want internal, last success %v, last poster refresh %v", got, lastOK, lastPosters)
					}
					checkBindings()
					if got := log.String(); got != firstPanicLog {
						t.Errorf("suppressed second panic changed diagnostics: before = %q, after = %q", firstPanicLog, got)
					}
				}
				if n > 10 {
					return restarted, nil
				}
				if site == "factory" {
					raiseLoopPanic()
				}
				return loopFunc(func(context.Context, time.Duration) error { raiseLoopPanic(); return nil }), nil
			}}
			cfg := threeInstances(t)
			cfg.CycleInterval = 20 * time.Second
			sched := newScheduler(t, h.Sink, cfg,
				serve.WithConnectorRunnerFactory(f.factory),
				serve.WithConnectorSchedulerClock(clk),
				serve.WithConnectorSchedulerLog(log))
			if err := sched.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() { stopScheduler(t, sched) })
			for name, loop := range map[string]*parkedLoop{work: restarted, home: other} {
				recvInterval(t, loop.running, name)
			}
			stopScheduler(t, sched)
			checkBindings()
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			checkBindings()
			for _, name := range []string{work, home} {
				got, err := h.Store.GetConnectorHealth(context.Background(), name)
				if err != nil {
					t.Fatalf("GetConnectorHealth(%q): %v", name, err)
				}
				want := "ok"
				if name == work {
					want = string(ingest.ClassInternal)
				}
				if got.State != want || !got.LastSuccessfulCycleAt.Equal(lastOK) || !got.LastFullPosterRefreshAt.Equal(lastPosters) {
					t.Errorf("%s health: %+v; want %s, last success %v, last poster refresh %v", name, got, want, lastOK, lastPosters)
				}
			}
			wantWaits := []time.Duration{20, 40, 80, 160, 300, 300, 300, 300, 300, 300}
			for i := range wantWaits {
				wantWaits[i] *= time.Second
			}
			if got := clk.Sleeps(); !reflect.DeepEqual(got, wantWaits) {
				t.Errorf("panic restart waits = %v, want %v", got, wantWaits)
			}
			out := log.String()
			if got := strings.Count(out, "serve_test.raiseLoopPanic("); got != 1 {
				t.Errorf("panic stacks = %d, want 1 for ten consecutive panics", got)
			}
			var summaries []string
			for _, line := range strings.Split(out, "\n") {
				if strings.Contains(line, "still panicking:") {
					summaries = append(summaries, line)
				}
			}
			// Panics occur at 0,20,60,140,300,600,900,1200,1500,1800 seconds.
			// The first summary lands exactly at one minute, including its trigger.
			var wantSummaries []string
			for i, sinceSeconds := range []int{0, 60, 140, 300, 600, 900, 1200, 1500} {
				count := 1
				if i == 0 {
					count = 2
				}
				wantSummaries = append(wantSummaries, fmt.Sprintf("recall serve: connector instance %q: still panicking: %d additional panics since %s", work, count, started.Add(time.Duration(sinceSeconds)*time.Second).Format(time.RFC3339Nano)))
			}
			if !reflect.DeepEqual(summaries, wantSummaries) {
				t.Errorf("summaries = %q, want %q", summaries, wantSummaries)
			}
			if got := strings.Count(out, "loop stopped; restarting"); got != 1 {
				t.Errorf("restart log lines = %d, want 1", got)
			}
			if f.Count(work) != 11 || f.Count(home) != 1 {
				t.Errorf("factory calls: work = %d, home = %d; want 11 and 1", f.Count(work), f.Count(home))
			}
		})
	}
}

// A successful attempt or one lasting the cap resets retry delay, while
// diagnostics retain their lifetime stack budget across either reset.
func TestConnectorScheduler_PanicBackoffReset(t *testing.T) {
	for _, tc := range []struct {
		name            string
		cycle, duration time.Duration
		nonpanic        bool
		waits           []time.Duration
	}{
		{"nonpanic attempt", time.Minute, 0, true, []time.Duration{1, 2, 1, 1, 2}},
		{"panic at cap", time.Minute, 5 * time.Minute, false, []time.Duration{1, 2, 1, 2, 4}},
		{"panic before cap", time.Minute, 5*time.Minute - time.Nanosecond, false, []time.Duration{1, 2, 4, 5, 5}},
		{"cycle above cap", 6 * time.Minute, 0, false, []time.Duration{6, 6, 6, 6, 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			clk := testkit.NewTestClock(time.Time{})
			log := &lockedBuffer{}
			cfg := threeInstances(t)
			cfg.Instances = cfg.Instances[:1]
			cfg.CycleInterval = tc.cycle
			parked := newParkedLoop()
			f := &recordingFactory{behave: func(_ string, n int) (serve.ConnectorLoop, error) {
				if n > 5 {
					return parked, nil
				}
				return loopFunc(func(context.Context, time.Duration) error {
					if n == 3 {
						clk.Advance(tc.duration)
						if tc.nonpanic {
							return nil
						}
					}
					raiseLoopPanic()
					return nil
				}), nil
			}}
			sched := newScheduler(t, h.Sink, cfg,
				serve.WithConnectorRunnerFactory(f.factory),
				serve.WithConnectorSchedulerClock(clk),
				serve.WithConnectorSchedulerLog(log))
			if err := sched.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { stopScheduler(t, sched) })
			recvInterval(t, parked.running, "after reset")
			stopScheduler(t, sched)
			for i := range tc.waits {
				tc.waits[i] *= time.Minute
			}
			if got := clk.Sleeps(); !reflect.DeepEqual(got, tc.waits) {
				t.Errorf("restart waits = %v, want %v", got, tc.waits)
			}
			if got := strings.Count(log.String(), "serve_test.raiseLoopPanic("); got != 1 {
				t.Errorf("panic stacks across reset = %d, want 1", got)
			}
		})
	}
}

func TestConnectorScheduler_FailedInstanceRestartsAndOthersKeepCycling(t *testing.T) {
	work, home := testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome
	prefix := fmt.Sprintf("recall serve: connector instance %q: ", work)
	cases := []struct {
		name string
		// fail is work's first build: it returns the failing loop, or
		// fails (or panics) itself.
		fail    func() (serve.ConnectorLoop, error)
		wantLog string
		stack   bool
	}{
		{
			name: "loop panics",
			fail: func() (serve.ConnectorLoop, error) {
				return loopFunc(func(context.Context, time.Duration) error { raiseLoopPanic(); return nil }), nil
			},
			wantLog: prefix + "recovered panic: " + injectedLoopPanic + "\n",
			stack:   true,
		},
		{
			name:    "factory panics",
			fail:    func() (serve.ConnectorLoop, error) { raiseLoopPanic(); return nil, nil },
			wantLog: prefix + "recovered panic: " + injectedLoopPanic + "\n",
			stack:   true,
		},
		{
			name: "loop returns an error",
			fail: func() (serve.ConnectorLoop, error) {
				return loopFunc(func(context.Context, time.Duration) error { return errors.New("planted loop failure") }), nil
			},
			wantLog: prefix + "planted loop failure\n",
		},
		{
			name:    "factory fails",
			fail:    func() (serve.ConnectorLoop, error) { return nil, errors.New("planted build failure") },
			wantLog: prefix + "start: planted build failure\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			clk := testkit.NewTestClock(time.Time{})
			log := &lockedBuffer{}

			// home runs one cycle per step the test sends, until
			// stopped; work fails only once home has cycled, so the
			// failure lands mid-run.
			homeStep := make(chan struct{})
			homeCycled := make(chan struct{})
			homeReturned := make(chan struct{})
			homeLoop := loopFunc(func(ctx context.Context, _ time.Duration) error {
				defer close(homeReturned)
				for cycles := 0; ; cycles++ {
					if cycles == 1 {
						close(homeCycled)
					}
					select {
					case <-ctx.Done():
						return nil
					case <-homeStep:
					}
				}
			})
			stepHome := func(what string) {
				t.Helper()
				select {
				case homeStep <- struct{}{}:
				case <-time.After(waitBudget):
					t.Fatalf("home loop not cycling %s", what)
				}
			}
			restarted := newParkedLoop()

			f := &recordingFactory{behave: func(name string, n int) (serve.ConnectorLoop, error) {
				switch {
				case name == home && n == 1:
					return homeLoop, nil
				case name == work && n == 1:
					select {
					case <-homeCycled:
					case <-time.After(waitBudget):
						t.Errorf("home instance never cycled")
					}
					return tc.fail()
				case name == work && n == 2:
					return restarted, nil
				}
				t.Errorf("unexpected build %d of instance %q", n, name)
				return nil, errors.New("unexpected build")
			}}
			sched := newScheduler(t, h.Sink, threeInstances(t),
				serve.WithConnectorRunnerFactory(f.factory),
				serve.WithConnectorSchedulerClock(clk),
				serve.WithConnectorSchedulerLog(log))
			if err := sched.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			stepHome("before work's failure")

			// work is rebuilt and run again with its interval.
			if d := recvInterval(t, restarted.running, "restarted work"); d != testCycle {
				t.Errorf("restarted loop interval = %s, want %s", d, testCycle)
			}
			// home keeps cycling after work's failure.
			for i := 0; i < 3; i++ {
				stepHome("after work's restart")
			}
			if isClosed(homeReturned) {
				t.Errorf("home loop returned after work's failure")
			}

			stopScheduler(t, sched)
			if !isClosed(homeReturned) || !isClosed(restarted.returned) {
				t.Errorf("a loop is still running after Stop")
			}

			// The restart waited exactly one cycle_interval on the
			// scheduler clock (fake loops never sleep on it).
			if got := clk.Sleeps(); len(got) != 1 || got[0] != testCycle {
				t.Errorf("restart waits on the scheduler clock = %v, want [%s]", got, testCycle)
			}
			if n := f.Count(work); n != 2 {
				t.Errorf("work built %d times, want 2 (start, restart)", n)
			}
			if n := f.Count(home); n != 1 {
				t.Errorf("home built %d times, want 1: another instance's failure must not restart it", n)
			}

			out := log.String()
			if !strings.Contains(out, tc.wantLog) {
				t.Errorf("log lacks %q:\n%s", tc.wantLog, out)
			}
			restartLine := prefix + "loop stopped; restarting in " + testCycle.String() + "\n"
			if c := strings.Count(out, restartLine); c != 1 {
				t.Errorf("log has %d restart lines %q, want 1:\n%s", c, restartLine, out)
			}
			if tc.stack && !strings.Contains(out, "serve_test.raiseLoopPanic(") {
				t.Errorf("panic entry has no stack reaching the panic site:\n%s", out)
			}
			if strings.Contains(out, fmt.Sprintf("%q", home)) {
				t.Errorf("log mentions the healthy instance %q:\n%s", home, out)
			}
		})
	}
}

// ---------------------------------------------------------------------
// Stop
// ---------------------------------------------------------------------

func TestConnectorScheduler_LoopsEndWithTheStartContext(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	loops := map[string]*parkedLoop{
		testkit.ConnectorsInstanceWork: newParkedLoop(),
		testkit.ConnectorsInstanceHome: newParkedLoop(),
	}
	f := parkedFactory(t, loops)
	sched := newScheduler(t, h.Sink, threeInstances(t),
		serve.WithConnectorRunnerFactory(f.factory),
		serve.WithConnectorSchedulerClock(testkit.NewTestClock(time.Time{})))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for name, l := range loops {
		recvInterval(t, l.running, name)
	}
	cancel()
	for name, l := range loops {
		waitClosed(t, l.returned, name+" loop after the start context ended")
	}
	stopScheduler(t, sched)
}

// Cancellation interrupts ordinary failure and panic retry waits alike.
func TestConnectorScheduler_StopEndsARestartWait(t *testing.T) {
	for _, panics := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%v", panics), func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			cfg := threeInstances(t)
			cfg.CycleInterval = time.Hour
			cfg.Instances = cfg.Instances[:1]
			log := &lockedBuffer{}
			f := &recordingFactory{behave: func(string, int) (serve.ConnectorLoop, error) {
				if panics {
					raiseLoopPanic()
				}
				return nil, errors.New("planted build failure")
			}}
			// The real cancellable clock starts an hour-long retry timer.
			sched := newScheduler(t, h.Sink, cfg,
				serve.WithConnectorRunnerFactory(f.factory),
				serve.WithConnectorSchedulerLog(log))
			if err := sched.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() { stopScheduler(t, sched) })
			waitFor(t, "restart wait", func() bool { return strings.Contains(log.String(), "restarting in 1h0m0s") })
			stopScheduler(t, sched)
			if n := f.Count(testkit.ConnectorsInstanceWork); n != 1 {
				t.Errorf("instance built %d times, want 1 (no restart after Stop)", n)
			}
		})
	}
}

// TestConnectorScheduler_StopIsBoundedByItsContext: a loop that ignores
// cancellation cannot hold Stop past its context.
func TestConnectorScheduler_StopIsBoundedByItsContext(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	cfg := threeInstances(t)
	release := make(chan struct{})
	running := make(chan struct{})
	f := &recordingFactory{behave: func(name string, _ int) (serve.ConnectorLoop, error) {
		return loopFunc(func(ctx context.Context, _ time.Duration) error {
			if name == testkit.ConnectorsInstanceWork {
				close(running)
				<-release // wedged: ignores its context
				return nil
			}
			<-ctx.Done()
			return nil
		}), nil
	}}
	sched := newScheduler(t, h.Sink, cfg,
		serve.WithConnectorRunnerFactory(f.factory),
		serve.WithConnectorSchedulerClock(testkit.NewTestClock(time.Time{})))
	if err := sched.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Unwedge and drain the loops before the store closes.
	t.Cleanup(func() {
		close(release)
		stopScheduler(t, sched)
	})
	waitClosed(t, running, "wedged loop start")

	const bound = 50 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	deadline, _ := ctx.Deadline()
	began := time.Now()
	err := sched.Stop(ctx)
	returned := time.Now()
	took := returned.Sub(began)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop with a wedged loop = %v, want the deadline error", err)
	}
	// Context creation precedes the stopwatch; use its actual deadline.
	if returned.Before(deadline) {
		t.Errorf("Stop returned before its context deadline by %s", deadline.Sub(returned))
	}
	if took > bound+time.Second {
		t.Errorf("Stop returned after %s, want about its %s deadline", took, bound)
	}
}

// ---------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------

func TestConnectorScheduler_NoEnabledInstanceStartsNothing(t *testing.T) {
	disabledOnly := func(t *testing.T) config.ConnectorsConfig {
		spec := connectorsSpec(t, "", "", "")
		spec.Instances = spec.Instances[2:]
		return parseConnectors(t, spec)
	}
	cases := []struct {
		name string
		cfg  func(t *testing.T) config.ConnectorsConfig
	}{
		{"every instance disabled", disabledOnly},
		{"no instance", func(t *testing.T) config.ConnectorsConfig { return parseConnectors(t, testkit.ConnectorsSpec{}) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			f := parkedFactory(t, nil)
			sched := newScheduler(t, h.Sink, tc.cfg(t), serve.WithConnectorRunnerFactory(f.factory))
			if got := sched.Instances(); len(got) != 0 {
				t.Errorf("Instances() = %+v, want none", got)
			}
			if err := sched.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			stopScheduler(t, sched)
			if b := f.Builds(); len(b) != 0 {
				t.Errorf("factory built %d loops, want none", len(b))
			}
		})
	}
}

func TestNewConnectorScheduler_RefusesInvalidArguments(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	cfg := threeInstances(t)
	if _, err := serve.NewConnectorScheduler(nil, cfg); err == nil {
		t.Errorf("nil sink: got no error")
	}
	zero := cfg
	zero.CycleInterval = 0
	if _, err := serve.NewConnectorScheduler(h.Sink, zero); err == nil {
		t.Errorf("zero cycle interval: got no error")
	}
}

func TestConnectorScheduler_StartTwiceAndStopUnstarted(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	loops := map[string]*parkedLoop{
		testkit.ConnectorsInstanceWork: newParkedLoop(),
		testkit.ConnectorsInstanceHome: newParkedLoop(),
	}
	f := parkedFactory(t, loops)
	sched := newScheduler(t, h.Sink, threeInstances(t), serve.WithConnectorRunnerFactory(f.factory))
	stopScheduler(t, sched) // never started: a no-op
	if err := sched.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := sched.Start(context.Background()); err == nil {
		t.Errorf("second Start: got no error")
	}
	for name, l := range loops {
		recvInterval(t, l.running, name)
	}
	stopScheduler(t, sched)
	if n := len(f.Builds()); n != 2 {
		t.Errorf("factory built %d loops, want 2 (the second Start runs nothing)", n)
	}
}

// ---------------------------------------------------------------------
// Runtime.StartConnectors
// ---------------------------------------------------------------------

func TestRuntimeStartConnectors_StartsNothingWithoutAnEnabledInstance(t *testing.T) {
	cases := []struct {
		name string
		dep  func(t *testing.T) core.Deployment
	}{
		{"open mode", func(t *testing.T) core.Deployment {
			// Kind decides: instances in the config are not run.
			return core.Deployment{Kind: core.DeploymentOpen, Config: core.DeploymentConfig{Connectors: threeInstances(t)}}
		}},
		{"config error", func(*testing.T) core.Deployment {
			return core.Deployment{Kind: core.DeploymentConfigError}
		}},
		{"connector deployment, every instance disabled", func(t *testing.T) core.Deployment {
			spec := connectorsSpec(t, "", "", "")
			spec.Instances = spec.Instances[2:]
			return connectorDeployment(parseConnectors(t, spec))
		}},
		{"connector deployment, no instance (latch only)", func(t *testing.T) core.Deployment {
			return connectorDeployment(parseConnectors(t, testkit.ConnectorsSpec{}))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := openRuntime(t, tc.dep(t))
			rt.SetSinkAvailability(&testkit.FakeIngestGate{})
			log := &lockedBuffer{}
			f := parkedFactory(t, nil)
			if err := rt.StartConnectors(context.Background(), log, serve.WithConnectorRunnerFactory(f.factory)); err != nil {
				t.Fatalf("StartConnectors: %v", err)
			}
			if b := f.Builds(); len(b) != 0 {
				t.Errorf("factory built %d loops, want none", len(b))
			}
			if out := log.String(); out != "" {
				t.Errorf("log = %q, want nothing", out)
			}
		})
	}
}

func TestRuntimeStartConnectors_RefusesUntilTheIngestGateIsBound(t *testing.T) {
	cases := []struct {
		name string
		bind func(rt *serve.Runtime)
	}{
		{"never bound", func(*serve.Runtime) {}},
		{"bound to nil", func(rt *serve.Runtime) { rt.SetSinkAvailability(nil) }},
		{"bound then unbound", func(rt *serve.Runtime) {
			rt.SetSinkAvailability(&testkit.FakeIngestGate{})
			rt.SetSinkAvailability(nil)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := openRuntime(t, connectorDeployment(threeInstances(t)))
			tc.bind(rt)
			f := parkedFactory(t, nil)
			err := rt.StartConnectors(context.Background(), io.Discard, serve.WithConnectorRunnerFactory(f.factory))
			if err == nil || !strings.Contains(err.Error(), "ingest gate not bound") {
				t.Fatalf("StartConnectors = %v, want the gate-not-bound refusal", err)
			}
			if b := f.Builds(); len(b) != 0 {
				t.Errorf("factory built %d loops, want none", len(b))
			}
		})
	}

	t.Run("no store", func(t *testing.T) {
		rt := &serve.Runtime{Deployment: connectorDeployment(threeInstances(t))}
		if err := rt.StartConnectors(context.Background(), io.Discard); err == nil {
			t.Fatalf("StartConnectors without a store: got no error")
		}
	})
}

func TestRuntimeStartConnectors_RunsEnabledInstancesBehindTheGateUntilClose(t *testing.T) {
	ctx := context.Background()
	rt := openRuntime(t, connectorDeployment(threeInstances(t)))
	gate := &testkit.FakeIngestGate{}
	rt.SetSinkAvailability(gate)
	log := &lockedBuffer{}
	loops := map[string]*parkedLoop{
		testkit.ConnectorsInstanceWork: newParkedLoop(),
		testkit.ConnectorsInstanceHome: newParkedLoop(),
	}
	f := parkedFactory(t, loops)
	if err := rt.StartConnectors(ctx, log,
		serve.WithConnectorRunnerFactory(f.factory),
		serve.WithConnectorSchedulerClock(testkit.NewTestClock(time.Time{}))); err != nil {
		t.Fatalf("StartConnectors: %v", err)
	}
	for name, l := range loops {
		recvInterval(t, l.running, name)
	}

	// One startup line per enabled instance, none for the disabled one.
	out := log.String()
	for _, name := range []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome} {
		if !strings.Contains(out, startedLine(name)) {
			t.Errorf("log lacks %q:\n%s", startedLine(name), out)
		}
	}
	if strings.Contains(out, fmt.Sprintf("%q", testkit.ConnectorsInstanceDisabled)) {
		t.Errorf("log mentions the disabled instance:\n%s", out)
	}

	// Every loop emits through the runtime's sink, behind its gate.
	gate.Close()
	for _, b := range f.Builds() {
		if err := b.sink.Emit(ctx, ingest.Event{}); !errors.Is(err, core.ErrIngestRefused) {
			t.Errorf("instance %q sink with the gate closed: Emit = %v, want the ingest refusal", b.settings.Instance.Name, err)
		}
	}

	// Close stops the scheduler: every loop has returned when it does.
	if err := rt.Close(); err != nil {
		t.Fatalf("Runtime.Close: %v", err)
	}
	for name, l := range loops {
		if !isClosed(l.returned) {
			t.Errorf("instance %q loop still running after Close", name)
		}
	}
}
