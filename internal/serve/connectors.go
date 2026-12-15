package serve

// Connector scheduler (serve wiring): serve runs the generic
// cycle loop (internal/connector) for every enabled connector instance
// of the configuration it loaded at start (Runtime.Deployment).
//
// # Shape
//
//   - One goroutine per enabled instance, each running that instance's
//     Runner.Run loop with the configured cycle_interval, and the
//     configured backfill_budget and poster_refresh_period, and the
//     deployment's effective membership_max_age, as its
//     connector.Settings. Disabled instances never run. connector.RunAll
//     is not used: it recovers no panic.
//   - Isolation: each goroutine recovers its own panic, logs the first
//     stack and then rate-limited counts, and rebuilds its connector and
//     runner after a cancellable, bounded exponential delay. A runner
//     that cannot be built, or whose loop returns an error, is logged and
//     retried after cycle_interval. One instance's failure or panic never
//     reaches another.
//   - Health: the runner records each instance's durable cycle health.
//     The scheduler records internal health after a recovered panic,
//     preserving successful-cycle and poster-refresh timestamps. Failed
//     writes are logged; panic-write errors share the panic log cadence.
//   - Gate: messages are emitted through the runtime's canonical
//     core.IngestSink, so the ingest gate applies. The scheduler
//     starts only once that gate is bound (Runtime.SetSinkAvailability),
//     on the normal and the upgrade startup paths alike.
//   - Stop: the scheduler is a runtime worker. Runtime.Close stops it
//     first (it is registered last), within the per-worker stop budget,
//     before the downstream embed and chunk workers.
//   - Kinds: NewConnectorRunner builds the instance's connector by kind
//     (jsonl over its source file, slack over the Web API). A connector
//     that needs a secret reads it through the instance's SecretStore
//     (Runtime.StartConnectors supplies one over the secrets file, read
//     at each call, so a fixed token is picked up on re-authentication);
//     one that reads a web API uses the instance's BaseURL, the
//     loopback-only test override serve resolved at start
//     (config.ResolveConnectorBaseURL), or its production URL when that
//     is empty.
//   - Authentication pacing: one shared auth.test window outlives every
//     Slack connector build and restart. Other methods use per-client pacing.
//
// cmd/recall reaches all of this through Runtime.StartConnectors only:
// it imports neither internal/connector nor any connector package.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/paniclog"
)

// ConnectorPanicBackoffCap bounds repeated panic retries. An instance's
// effective cap is max(CycleInterval, ConnectorPanicBackoffCap), so even a
// longer configured cycle keeps its first retry at CycleInterval.
const ConnectorPanicBackoffCap = 5 * time.Minute

// SecretStore reads the secrets file for a connector that needs a
// secret. It is an interface, so ConnectorInstanceSettings stays
// comparable with ==.
type SecretStore interface {
	// Lookup reads key at call time: the value and whether the file
	// holds the key (false when the file or the key is absent), or an
	// error when the file exists but failed its load checks
	// (*config.SecretsFileError, which names the path and the problem
	// and never content).
	Lookup(key string) (config.Secret, bool, error)
}

// ConnectorInstanceSettings is what the scheduler hands the runner
// factory for one enabled instance: its configuration entry and the
// deployment-wide cycle settings.
type ConnectorInstanceSettings struct {
	// Instance is the instance's configuration entry (name, kind,
	// source path). It is always enabled.
	Instance config.ConnectorInstanceConfig

	// CycleInterval is cycle_interval: the loop's start-to-start
	// interval, the wait after an ordinary failure, and the initial
	// wait before a panicked loop restarts.
	CycleInterval time.Duration

	// Settings carries backfill_budget, poster_refresh_period and the
	// effective membership_max_age (WithConnectorMembershipMaxAge).
	Settings connector.Settings

	// BaseURL is the base URL of the source's web API for a connector
	// that reads one, or "" for its production URL. Serve sets it only
	// from the loopback-only override (config.ConnectorBaseURLEnvVar).
	BaseURL string

	// Secrets reads the secrets file for a connector that needs a
	// secret (the slack kind's token). Nil means no secret is
	// available: such a connector reports auth.
	Secrets SecretStore

	// SlackAuthWindow is the scheduler-owned auth.test window, shared by
	// every Slack instance and retained through rebuilds. Nil for JSONL.
	SlackAuthWindow *slackconn.AuthWindow
}

// ConnectorLoop is one instance's cycle loop. *connector.Runner
// satisfies it: Run runs cycles every interval until ctx ends and
// returns nil then.
type ConnectorLoop interface {
	Run(ctx context.Context, interval time.Duration) error
}

// ConnectorRunnerFactory builds one instance's loop. sink is the
// runtime's canonical ingest sink (its gate bound), clock the
// scheduler's clock and log the scheduler's log. The scheduler calls it
// at start and again before each restart, so a restarted loop never
// reuses a panicked one's connector state. Its shared auth window survives.
type ConnectorRunnerFactory func(sink *core.IngestSink, s ConnectorInstanceSettings, clock core.Clock, log io.Writer) (ConnectorLoop, error)

// ConnectorSchedulerOption tunes NewConnectorScheduler.
type ConnectorSchedulerOption func(*ConnectorScheduler)

// WithConnectorRunnerFactory replaces the production factory
// (NewConnectorRunner). It is the unit-test seam: a test factory sees
// every instance's settings and can return a loop that fails or
// panics.
func WithConnectorRunnerFactory(f ConnectorRunnerFactory) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) {
		if f != nil {
			s.factory = f
		}
	}
}

// WithConnectorSchedulerClock sets the clock the scheduler waits on
// before a restart, and that the production factory gives each
// instance's connector core (its observation clock and the runner's
// interval and budget clock). Nil keeps core.WallClock.
func WithConnectorSchedulerClock(c core.Clock) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) {
		if c != nil {
			s.clock = c
		}
	}
}

// WithConnectorSchedulerLog sets the writer that receives the
// scheduler's lines (initial panic stacks, counted panic summaries,
// failed starts and restarts) and health-write failures. The writer must
// support concurrent instances. Nil discards the entries.
func WithConnectorSchedulerLog(w io.Writer) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) {
		if w != nil {
			s.log = w
		}
	}
}

// WithConnectorBaseURL sets every instance's BaseURL: the web-API
// base-URL override serve resolved at start
// (config.ResolveConnectorBaseURL). Empty keeps the production URLs.
func WithConnectorBaseURL(baseURL string) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) { s.baseURL = baseURL }
}

// WithConnectorMembershipMaxAge sets every instance's
// Settings.MembershipMaxAge: the deployment's effective
// membership_max_age (visibility.yaml's value, or its default when unset
// or absent), which Runtime.StartConnectors passes from
// rt.Deployment.Config.Visibility. Unset, the instances' value is zero,
// which the runner takes as core.DefaultMembershipMaxAge.
func WithConnectorMembershipMaxAge(d time.Duration) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) { s.membershipMaxAge = d }
}

// WithConnectorSecrets sets every instance's SecretStore. Nil keeps
// the one already set (Runtime.StartConnectors sets one over the
// secrets file).
func WithConnectorSecrets(store SecretStore) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) {
		if store != nil {
			s.secrets = store
		}
	}
}

// ConnectorScheduler runs every enabled instance's cycle loop.
// Construct with NewConnectorScheduler, then Start once and Stop once.
type ConnectorScheduler struct {
	sink      *core.IngestSink
	instances []ConnectorInstanceSettings
	factory   ConnectorRunnerFactory
	clock     core.Clock
	log       io.Writer
	baseURL   string
	secrets   SecretStore
	// membershipMaxAge is every instance's Settings.MembershipMaxAge.
	membershipMaxAge time.Duration

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewConnectorScheduler builds the scheduler of cfg's enabled
// instances, emitting through sink. It starts nothing.
func NewConnectorScheduler(sink *core.IngestSink, cfg config.ConnectorsConfig, opts ...ConnectorSchedulerOption) (*ConnectorScheduler, error) {
	if sink == nil {
		return nil, errors.New("serve.NewConnectorScheduler: nil ingest sink")
	}
	if cfg.CycleInterval <= 0 {
		return nil, errors.New("serve.NewConnectorScheduler: cycle interval must be positive")
	}
	s := &ConnectorScheduler{
		sink:    sink,
		factory: NewConnectorRunner,
		clock:   core.WallClock{},
		log:     io.Discard,
	}
	for _, o := range opts {
		o(s)
	}
	authWindow, err := slackconn.NewAuthWindow(s.clock)
	if err != nil {
		return nil, fmt.Errorf("serve.NewConnectorScheduler: %w", err)
	}
	for _, in := range cfg.Enabled() {
		inst := ConnectorInstanceSettings{
			Instance:      in,
			CycleInterval: cfg.CycleInterval,
			Settings: connector.Settings{
				BackfillBudget:      cfg.BackfillBudget,
				PosterRefreshPeriod: cfg.PosterRefreshPeriod,
				MembershipMaxAge:    s.membershipMaxAge,
			},
			BaseURL: s.baseURL,
			Secrets: s.secrets,
		}
		if in.Kind == config.ConnectorKindSlack {
			inst.SlackAuthWindow = authWindow
		}
		s.instances = append(s.instances, inst)
	}
	return s, nil
}

// Instances returns the settings of the instances the scheduler runs,
// in configuration order.
func (s *ConnectorScheduler) Instances() []ConnectorInstanceSettings {
	return append([]ConnectorInstanceSettings(nil), s.instances...)
}

// Start starts one loop goroutine per enabled instance under ctx. A
// second call is an error.
func (s *ConnectorScheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("serve.ConnectorScheduler.Start: already started")
	}
	s.started = true
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	for _, inst := range s.instances {
		s.wg.Add(1)
		go s.runInstance(runCtx, inst)
	}
	return nil
}

// Stop cancels every loop and waits for them to return, or for ctx to
// end, whichever comes first. A loop still running when ctx ends is
// left to finish on its own; Stop then returns ctx's error.
func (s *ConnectorScheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	cancel := s.cancel
	s.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("serve.ConnectorScheduler.Stop: %w", ctx.Err())
	}
}

// runInstance owns this instance's panic diagnostics and restart delay.
// Consecutive panic delays are CycleInterval, 2x, 4x, ... up to the
// effective cap. A non-panicking attempt, or an attempt lasting at least
// the cap before it panics, resets the next delay to CycleInterval. Sleep
// and health-write time do not count toward that stable-attempt window.
// Ordinary failures retain their fixed delay. Neither kind of reset
// renews the stack allowance, which lasts for the scheduler's lifetime.
func (s *ConnectorScheduler) runInstance(ctx context.Context, inst ConnectorInstanceSettings) {
	defer s.wg.Done()
	var panics paniclog.Limiter
	cap := max(inst.CycleInterval, ConnectorPanicBackoffCap)
	panicDelay := inst.CycleInterval
	for ctx.Err() == nil {
		result := s.runOnce(ctx, inst, &panics)
		if ctx.Err() != nil {
			return
		}
		if !result.panicked || result.elapsed >= cap {
			panicDelay = inst.CycleInterval
		}
		delay := inst.CycleInterval
		if result.panicked {
			delay = panicDelay
			// Bound before doubling, including durations close to MaxInt64.
			if panicDelay >= cap-panicDelay {
				panicDelay = cap
			} else {
				panicDelay *= 2
			}
		}
		// A repeated panic has only its counted summary, not a second
		// unbounded stream of restart lines. Keep the initial restart line.
		if !result.panicked || result.firstPanic {
			s.logf("connector instance %q: loop stopped; restarting in %s", inst.Instance.Name, delay)
		}
		s.clock.Sleep(ctx, delay)
	}
}

type connectorAttempt struct {
	panicked   bool
	firstPanic bool
	elapsed    time.Duration
}

// runOnce builds the instance's loop and runs it until it returns or
// panics. Factory and loop panics share one limiter and health path;
// nothing outside this existing recovery boundary is recovered.
func (s *ConnectorScheduler) runOnce(ctx context.Context, inst ConnectorInstanceSettings, panics *paniclog.Limiter) (result connectorAttempt) {
	started := s.clock.Now()
	defer func() {
		result.elapsed = s.clock.Now().Sub(started)
		if v := recover(); v != nil {
			result.panicked = true
			entry := panics.Record(s.clock.Now())
			result.firstPanic = entry.First
			if entry.First {
				s.logf("connector instance %q: recovered panic: %v\n%s", inst.Instance.Name, v, debug.Stack())
			} else if entry.Count > 0 {
				s.logf("connector instance %q: still panicking: %d additional panics since %s", inst.Instance.Name, entry.Count, entry.Since.Format(time.RFC3339Nano))
			}
			// Every recovered panic attempts durable health, even if its
			// diagnostic was suppressed. A store outage must not create a
			// separate flood of error lines on this recovery path.
			if err := s.recordPanicHealth(ctx, inst.Instance.Name); err != nil && (entry.First || entry.Count > 0) {
				s.logf("connector instance %q: panic health write: %v", inst.Instance.Name, err)
			}
		}
	}()
	loop, err := s.factory(s.sink, inst, s.clock, s.log)
	if err != nil {
		s.logf("connector instance %q: start: %v", inst.Instance.Name, err)
		return
	}
	if err := loop.Run(ctx, inst.CycleInterval); err != nil {
		s.logf("connector instance %q: %v", inst.Instance.Name, err)
	}
	return
}

// recordPanicHealth uses core's existing atomic health update. With no
// success or refresh stamp it preserves those timestamps and list warnings;
// internal replaces the state and detail, and clears the rate-limited flag.
// Panic values and stacks never enter durable health. The scheduler context
// also cancels this write during shutdown.
func (s *ConnectorScheduler) recordPanicHealth(ctx context.Context, name string) error {
	cc, err := core.NewConnectorCore(s.sink, core.WithConnectorClock(s.clock))
	if err != nil {
		return err
	}
	ci, err := cc.Instance(name)
	if err != nil {
		return err
	}
	// The default replacement flags keep Credential reports and the list
	// warning, as the unset cycle timestamps keep the last completed cycle.
	return ci.RecordHealth(ctx, core.HealthReport{State: string(ingest.ClassInternal)})
}

// logf writes one line to the scheduler's log. One Write per entry, so
// concurrent instances cannot interleave within a line.
func (s *ConnectorScheduler) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(s.log, "recall serve: "+format+"\n", args...)
}

// NewConnectorRunner is the production ConnectorRunnerFactory: the
// instance's connector by kind (newConnector), a connector core over
// sink on clock, and a cycle runner with the instance's settings whose
// health-write failures go to log. A test factory may wrap it to
// observe the settings and still run the real loop.
func NewConnectorRunner(sink *core.IngestSink, s ConnectorInstanceSettings, clock core.Clock, log io.Writer) (ConnectorLoop, error) {
	conn, err := newConnector(s, clock)
	if err != nil {
		return nil, err
	}
	cc, err := core.NewConnectorCore(sink, core.WithConnectorClock(clock))
	if err != nil {
		return nil, err
	}
	return connector.NewRunner(cc, s.Instance.Name, conn, s.Settings, connector.WithLog(log))
}

// newConnector builds the instance's connector for its kind: a JSONL
// connector over its source file, or a Slack connector over the Web API
// (at s.BaseURL, or the production URL) whose token is read through
// s.Secrets under the instance's token_key on every authentication.
// Any other kind is refused.
func newConnector(s ConnectorInstanceSettings, clock core.Clock) (ingest.Connector, error) {
	switch s.Instance.Kind {
	case config.ConnectorKindJSONL:
		return jsonl.New(s.Instance.Path)
	case config.ConnectorKindSlack:
		sc := s.Instance.Slack
		if sc == nil {
			return nil, errors.New("slack instance without slack settings")
		}
		if s.SlackAuthWindow == nil {
			return nil, errors.New("slack instance without shared auth window")
		}
		return slackconn.New(slackconn.Config{
			Channels:           sc.Channels,
			ThreadHorizon:      sc.ThreadHorizon,
			ThreadRereadWindow: sc.ThreadRereadWindow,
			RescanWindow:       sc.RescanWindow,
			RescanPeriod:       sc.RescanPeriod,
			DMInclude:          sc.DMInclude,
			DMBotsAdd:          sc.DMBotsAdd,
			DMBotsOnly:         sc.DMBotsOnly,
			Client: slackconn.ClientConfig{
				BaseURL:    s.BaseURL,
				TokenKey:   sc.TokenKey,
				Token:      secretTokenProvider(s.Secrets, sc.TokenKey),
				Clock:      clock,
				AuthWindow: s.SlackAuthWindow,
			},
		})
	}
	return nil, fmt.Errorf("unsupported connector kind %q", s.Instance.Kind)
}

// secretTokenProvider reads key through store at each call. A nil
// store has no secrets: the key is absent.
func secretTokenProvider(store SecretStore, key string) slackconn.TokenProvider {
	return func() (string, bool, error) {
		if store == nil {
			return "", false, nil
		}
		sec, ok, err := store.Lookup(key)
		if err != nil {
			return "", false, err
		}
		// The token's one use: the connector's Authorization header.
		return sec.Reveal(), ok, nil
	}
}

// secretsFile is the production SecretStore: each Lookup resolves the
// secrets file's path (config.SecretsFilePath) and loads it with every
// load check (config.LoadSecretsFile, checked against stateDir), so a
// token fixed in the file is used at the next authentication.
type secretsFile struct {
	stateDir string
}

// Lookup reads key from the secrets file as it is now.
func (f *secretsFile) Lookup(key string) (config.Secret, bool, error) {
	path, err := config.SecretsFilePath()
	if err != nil {
		return config.Secret{}, false, err
	}
	loaded, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{StateDir: f.stateDir})
	if err != nil {
		return config.Secret{}, false, err
	}
	sec, ok := loaded.Lookup(key)
	return sec, ok, nil
}

// StartConnectors starts the connector scheduler for the deployment
// serve resolved at start (rt.Deployment): one cycle loop per enabled
// instance. Open mode, and a connector deployment with no enabled
// instance, start nothing and return nil.
//
// It must be called after SetSinkAvailability bound the ingest gate,
// so no emission can bypass it; it returns an error otherwise. The
// scheduler joins the runtime's workers, so Close stops it (first,
// before the workers started by OpenRuntime). opts are for tests.
func (rt *Runtime) StartConnectors(ctx context.Context, logSink io.Writer, opts ...ConnectorSchedulerOption) error {
	if rt == nil || rt.Store == nil {
		return errors.New("serve.Runtime.StartConnectors: runtime has no open store")
	}
	if !rt.Deployment.IsConnectorDeployment() || len(rt.Deployment.Config.Connectors.Enabled()) == 0 {
		return nil
	}
	if rt.ingestSink == nil || !rt.sinkGateBound {
		return errors.New("serve.Runtime.StartConnectors: ingest gate not bound (call SetSinkAvailability first)")
	}
	all := append([]ConnectorSchedulerOption{
		WithConnectorSchedulerLog(logSink),
		WithConnectorSecrets(&secretsFile{stateDir: rt.stateDir}),
		WithConnectorMembershipMaxAge(rt.Deployment.Config.Visibility.MembershipMaxAge),
	}, opts...)
	sched, err := NewConnectorScheduler(rt.ingestSink, rt.Deployment.Config.Connectors, all...)
	if err != nil {
		return fmt.Errorf("serve.Runtime.StartConnectors: %w", err)
	}
	if err := sched.Start(ctx); err != nil {
		return fmt.Errorf("serve.Runtime.StartConnectors: %w", err)
	}
	rt.workers = append(rt.workers, sched)
	for _, inst := range sched.instances {
		warn(logSink, "connector instance %q (%s) started: cycle interval %s", inst.Instance.Name, inst.Instance.Kind, inst.CycleInterval)
	}
	return nil
}
