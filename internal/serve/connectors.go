package serve

// Connector scheduler (SR-4.2 serve wiring): serve runs the generic
// cycle loop (internal/connector) for every enabled connector instance
// of the configuration it loaded at start (Runtime.Deployment).
//
// # Shape
//
//   - One goroutine per enabled instance, each running that instance's
//     Runner.Run loop with the configured cycle_interval, and the
//     configured backfill_budget and poster_refresh_period as its
//     connector.Settings. Disabled instances never run. connector.RunAll
//     is not used: it recovers no panic.
//   - Isolation: each goroutine recovers its own panic (b.f74), logs it
//     with a stack, waits one cycle_interval (or until the scheduler
//     stops), then rebuilds the instance's connector and runner and
//     restarts its loop. A runner that cannot be built, or whose loop
//     returns an error, is logged and retried the same way. One
//     instance's failure or panic never reaches another.
//   - Health: the runner records each instance's durable health
//     (Epic 9); the scheduler writes none. Its store-write failures are
//     logged through the runner's log (connector.WithLog).
//   - Gate: messages are emitted through the runtime's canonical
//     core.IngestSink, so the SR-4.4 ingest gate applies. The scheduler
//     starts only once that gate is bound (Runtime.SetSinkAvailability),
//     on the normal and the upgrade startup paths alike.
//   - Stop: the scheduler is a runtime worker. Runtime.Close stops it
//     first (it is registered last), within the per-worker stop budget,
//     before the downstream embed and chunk workers.
//
// cmd/recall reaches all of this through Runtime.StartConnectors only:
// it imports neither internal/connector nor internal/ingest/jsonl.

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
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// ConnectorInstanceSettings is what the scheduler hands the runner
// factory for one enabled instance: its configuration entry and the
// deployment-wide cycle settings.
type ConnectorInstanceSettings struct {
	// Instance is the instance's configuration entry (name, kind,
	// source path). It is always enabled.
	Instance config.ConnectorInstanceConfig

	// CycleInterval is cycle_interval: the loop's start-to-start
	// interval, and the wait before a failed or panicked loop restarts.
	CycleInterval time.Duration

	// Settings carries backfill_budget and poster_refresh_period.
	Settings connector.Settings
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
// reuses a panicked one's state.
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
// scheduler's lines (recovered panics with their stack, failed starts
// and restarts) and the runners' health-write failures. Nil discards
// them.
func WithConnectorSchedulerLog(w io.Writer) ConnectorSchedulerOption {
	return func(s *ConnectorScheduler) {
		if w != nil {
			s.log = w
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
	for _, in := range cfg.Enabled() {
		s.instances = append(s.instances, ConnectorInstanceSettings{
			Instance:      in,
			CycleInterval: cfg.CycleInterval,
			Settings: connector.Settings{
				BackfillBudget:      cfg.BackfillBudget,
				PosterRefreshPeriod: cfg.PosterRefreshPeriod,
			},
		})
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

// runInstance runs one instance's loop until ctx ends, restarting it
// one cycle_interval after a failure or a recovered panic.
func (s *ConnectorScheduler) runInstance(ctx context.Context, inst ConnectorInstanceSettings) {
	defer s.wg.Done()
	for ctx.Err() == nil {
		s.runOnce(ctx, inst)
		if ctx.Err() != nil {
			return
		}
		s.logf("connector instance %q: loop stopped; restarting in %s", inst.Instance.Name, inst.CycleInterval)
		s.clock.Sleep(ctx, inst.CycleInterval)
	}
}

// runOnce builds the instance's loop and runs it until it returns or
// panics. A panic is recovered and logged with its stack.
func (s *ConnectorScheduler) runOnce(ctx context.Context, inst ConnectorInstanceSettings) {
	defer func() {
		if v := recover(); v != nil {
			s.logf("connector instance %q: recovered panic: %v\n%s", inst.Instance.Name, v, debug.Stack())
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
}

// logf writes one line to the scheduler's log. One Write per entry, so
// concurrent instances cannot interleave within a line.
func (s *ConnectorScheduler) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(s.log, "recall serve: "+format+"\n", args...)
}

// NewConnectorRunner is the production ConnectorRunnerFactory: a JSONL
// connector over the instance's source file, a connector core over sink
// on clock, and a cycle runner with the instance's settings whose
// health-write failures go to log. A test factory may wrap it to
// observe the settings and still run the real loop.
func NewConnectorRunner(sink *core.IngestSink, s ConnectorInstanceSettings, clock core.Clock, log io.Writer) (ConnectorLoop, error) {
	if s.Instance.Kind != config.ConnectorKindJSONL {
		return nil, fmt.Errorf("unsupported connector kind %q", s.Instance.Kind)
	}
	conn, err := jsonl.New(s.Instance.Path)
	if err != nil {
		return nil, err
	}
	cc, err := core.NewConnectorCore(sink, core.WithConnectorClock(clock))
	if err != nil {
		return nil, err
	}
	return connector.NewRunner(cc, s.Instance.Name, conn, s.Settings, connector.WithLog(log))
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
	all := append([]ConnectorSchedulerOption{WithConnectorSchedulerLog(logSink)}, opts...)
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
