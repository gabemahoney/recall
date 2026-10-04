package supervise

// The supervisor: `recall supervise run` (SR-16.2, SR-16.4).
//
// Run takes the single-instance lock, refuses while the explicit-stop
// marker is set, records itself in the control record, then adopts or
// launches each child (only serve in this Epic) and supervises it until
// it is told to stop:
//
//   - adoption: a child recorded in the durable state whose PID is alive
//     with the recorded start identity is supervised again without being
//     relaunched; a recorded PID that is dead, or alive with another
//     identity (PID reuse), counts as an exit with unknown status and is
//     never signalled;
//   - an exit the supervisor did not ask for enters backoff
//     (RestartPolicy.EnterBackoff) and the child is relaunched when it
//     ends;
//   - SIGUSR1 makes it act on restart requests in the control directory;
//   - SIGTERM, SIGINT or the context ending stops every child (SIGTERM,
//     bounded grace, SIGKILL), records them stopped and the heartbeat's
//     clean stop, and returns nil.
//
// Meanwhile it writes the heartbeat every heartbeat_interval
// (RunHeartbeat) and enforces the children's log caps every
// LogCheckInterval. Every state change is written through WriteState;
// every decision is a line in <log_dir>/supervisor.log.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// ErrStopMarkerSet: the explicit-stop marker is set, so run starts
// nothing.
var ErrStopMarkerSet = errors.New("recall supervisor explicitly stopped")

// SupervisedChildren returns the children this version supervises and
// `recall supervise restart` accepts.
func SupervisedChildren() []string { return []string{ChildServe} }

// Options configures Run.
type Options struct {
	// Config is the loaded supervisor config.
	Config config.SupervisorConfig

	// ControlDir is the control directory
	// (config.SupervisorControlDir()).
	ControlDir string

	// Clock is the time source; nil means RealClock.
	Clock Clock

	// Stderr receives the supervisor log's own write failures; nil
	// discards them.
	Stderr io.Writer

	// Policy is the restart policy; the zero value means
	// DefaultRestartPolicy.
	Policy RestartPolicy

	// LogLimits are the per-writer log limits; the zero value means
	// DefaultRotationLimits.
	LogLimits RotationLimits

	// LookupEnv reads the supervisor's environment for the children's
	// allowlisted pass-through variables; nil means os.LookupEnv.
	LookupEnv func(string) (string, bool)
}

// Run supervises until stopped. It returns ErrSupervisorRunning when
// another supervisor holds the lock and ErrStopMarkerSet when the
// explicit-stop marker is set; in both cases nothing was started.
func Run(ctx context.Context, opts Options) error {
	clk := clockOrReal(opts.Clock)
	sigCh := make(chan os.Signal, 8)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT, syscall.SIGUSR1)
	defer signal.Stop(sigCh)

	lock, err := AcquireInstanceLock(opts.ControlDir)
	if err != nil {
		return err
	}
	defer lock.Release()

	if stopped, err := StopMarkerSet(opts.ControlDir); err != nil {
		return err
	} else if stopped {
		return ErrStopMarkerSet
	}

	cfg := opts.Config
	stateDir, err := config.ResolveStateDir(cfg.Serve.StateDir)
	if err != nil {
		return fmt.Errorf("supervisor state directory: %w", err)
	}
	cfg.Serve.StateDir = stateDir

	self, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve recall executable: %w", err)
	}
	selfIdentity, err := ProcessIdentity(os.Getpid())
	if err != nil {
		return fmt.Errorf("read supervisor identity: %w", err)
	}
	now := clk.Now()
	if err := WriteControlRecord(opts.ControlDir, ControlRecord{
		SupervisorPID: os.Getpid(),
		StartIdentity: selfIdentity,
		StateDir:      stateDir,
		LogDir:        cfg.LogDir,
		StartedAt:     now,
	}); err != nil {
		return err
	}
	// Restart requests left from an earlier supervisor are stale.
	if _, err := takeRestartRequests(opts.ControlDir, nil); err != nil {
		return err
	}

	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	s := newSupervisor(opts, clk, cfg, childExecutable(self), now)
	defer s.close()
	s.addChild(serveSpec(cfg, lookup))
	return s.run(ctx, sigCh)
}

// supervisor is one Run's state.
type supervisor struct {
	opts   Options
	clk    Clock
	cfg    config.SupervisorConfig
	exe    string
	policy RestartPolicy
	limits RotationLimits
	log    *RotatingWriter
	grace  time.Duration

	// bg outlives the run loop's context so stopping children during
	// shutdown still observes their exits; cancelled by close.
	bg       context.Context
	bgCancel context.CancelFunc

	events chan event

	mu       sync.Mutex // guards state and writeErr
	state    State
	writeErr bool

	children []*child // fixed after start; touched only by the run loop
}

// child is one supervised child's run-loop bookkeeping.
type child struct {
	spec          childSpec
	proc          *proc              // the watched process, nil when none
	cancelBackoff context.CancelFunc // pending relaunch, nil when none
	backoffToken  *int               // identifies the pending relaunch
}

// event is something the run loop reacts to.
type event struct {
	child *child
	kind  eventKind
	proc  *proc     // for exits and readiness: which process
	at    time.Time // for readiness
	token *int      // for relaunches: which backoff
}

type eventKind int

const (
	eventExited eventKind = iota + 1
	eventReady
	eventRelaunch
)

func newSupervisor(opts Options, clk Clock, cfg config.SupervisorConfig, exe string, now time.Time) *supervisor {
	bg, cancel := context.WithCancel(context.Background())
	s := &supervisor{
		opts:     opts,
		clk:      clk,
		cfg:      cfg,
		exe:      exe,
		policy:   opts.Policy.orDefault(),
		limits:   opts.LogLimits.orDefault(),
		grace:    stopGrace(),
		bg:       bg,
		bgCancel: cancel,
		events:   make(chan event, 16),
	}
	stderr := opts.Stderr
	s.log = NewRotatingWriter(filepath.Join(cfg.LogDir, LogFileName(LogWriterSupervisor)), s.limits, func(err error) {
		if stderr != nil {
			fmt.Fprintf(stderr, "recall supervise: supervisor log: %v\n", err)
		}
	})
	s.state = State{
		Version: StateSchemaVersion,
		Heartbeat: Heartbeat{
			BeatAt:        now,
			Interval:      Duration(cfg.HeartbeatInterval),
			Staleness:     Duration(cfg.HeartbeatStaleness),
			SupervisorPID: os.Getpid(),
			StartedAt:     now,
		},
		Children: map[string]ChildState{},
	}
	return s
}

func (s *supervisor) close() {
	s.bgCancel()
	_ = s.log.Close() // nothing further is logged
}

func (s *supervisor) addChild(spec childSpec) {
	s.children = append(s.children, &child{spec: spec})
}

// logf writes one supervisor log line.
func (s *supervisor) logf(format string, args ...any) {
	writeLogLine(s.log, s.clk.Now(), fmt.Sprintf(format, args...))
}

// update applies fn to child name's record under the lock and writes the
// state.
func (s *supervisor) update(name string, fn func(c *ChildState)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.state.Children[name]
	fn(&c)
	c.UpdatedAt = s.clk.Now()
	s.state.Children[name] = c
	s.persistLocked()
}

// persistLocked writes the state; failures are logged once per run of
// failures. s.mu must be held.
func (s *supervisor) persistLocked() {
	if err := WriteState(s.cfg.Serve.StateDir, s.state); err != nil {
		if !s.writeErr {
			s.logf("cannot write supervisor state: %v", err)
		}
		s.writeErr = true
		return
	}
	if s.writeErr {
		s.logf("supervisor state writable again")
	}
	s.writeErr = false
}

// beat is the heartbeat: refresh restart counts and write the state.
func (s *supervisor) beat(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Heartbeat.BeatAt = now
	for name, c := range s.state.Children {
		c.RefreshRestarts(now)
		s.state.Children[name] = c
	}
	s.persistLocked()
}

// run is the event loop.
func (s *supervisor) run(ctx context.Context, sigCh <-chan os.Signal) error {
	prior, err := ReadState(s.cfg.Serve.StateDir)
	switch {
	case err == nil:
	case errors.Is(err, ErrStateMissing):
	default:
		s.logf("ignoring unusable recorded state (%v); no recorded child will be adopted", err)
	}

	s.logf("supervisor started (pid %d); state directory %s", os.Getpid(), s.cfg.Serve.StateDir)
	hbCtx, hbCancel := context.WithCancel(s.bg)
	defer hbCancel()
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		RunHeartbeat(hbCtx, s.clk, s.cfg.HeartbeatInterval, s.beat)
	}()
	go s.enforceLogCaps(hbCtx)

	for _, c := range s.children {
		s.startOrAdopt(c, prior.Children[c.spec.name])
	}

	for {
		select {
		case <-ctx.Done():
			s.shutdown("context ended")
			hbCancel()
			<-hbDone
			s.recordCleanStop()
			return nil
		case sig := <-sigCh:
			if sig == syscall.SIGUSR1 {
				s.handleRestartRequests()
				continue
			}
			s.shutdown("received " + sig.String())
			hbCancel()
			<-hbDone
			s.recordCleanStop()
			return nil
		case ev := <-s.events:
			s.handle(ev)
		}
	}
}

// post delivers ev to the run loop unless the supervisor is closing.
func (s *supervisor) post(ev event) {
	select {
	case s.events <- ev:
	case <-s.bg.Done():
	}
}

// startOrAdopt brings one child under supervision at start, from its
// recorded state.
func (s *supervisor) startOrAdopt(c *child, prior ChildState) {
	name := c.spec.name
	// Carry the restart accounting across supervisor restarts; the
	// launch, adoption or backoff below sets the state.
	s.update(name, func(cs *ChildState) {
		cs.State, cs.Reason = ChildNotStarted, "supervisor starting"
		cs.RestartTimes = prior.RestartTimes
		cs.ConsecutiveFailures = prior.ConsecutiveFailures
		cs.LastExit = prior.LastExit
		cs.RefreshRestarts(s.clk.Now())
	})
	if prior.PID > 0 {
		if processMatches(prior.PID, prior.StartIdentity) {
			p := adoptChild(s.bg, s.clk, prior.PID, prior.StartIdentity)
			s.watch(c, p)
			s.update(name, func(cs *ChildState) {
				cs.State, cs.Reason = ChildWaiting, ""
				cs.PID, cs.StartIdentity, cs.Adopted = prior.PID, prior.StartIdentity, true
				cs.StartedAt, cs.ReadyAt, cs.Backoff = prior.StartedAt, nil, nil
			})
			s.logf("%s: adopted recorded pid %d", name, prior.PID)
			return
		}
		s.logf("%s: recorded pid %d is gone or now names another process; it is not signalled", name, prior.PID)
		s.enterBackoff(c, ExitStatus{Description: "exited while the supervisor was down (status unknown)"}, prior.StartedAt)
		return
	}
	pending := prior.State == ChildBackoff || prior.State == ChildNotStarted
	s.launch(c, pending)
}

// launch starts c's process now. counted records the launch as a
// relaunch in the restart accounting.
func (s *supervisor) launch(c *child, counted bool) {
	name := c.spec.name
	now := s.clk.Now()
	if counted {
		s.update(name, func(cs *ChildState) { cs.RecordRelaunch(now) })
	}
	p, logErr, err := launchChild(s.exe, c.spec)
	if logErr != nil {
		s.logf("%s: output discarded: %v", name, logErr)
	}
	if err != nil {
		s.logf("%s: %v", name, err)
		s.enterBackoff(c, ExitStatus{Description: "launch failed"}, nil)
		s.update(name, func(cs *ChildState) {
			cs.State, cs.Reason = ChildNotStarted, "launch failed"
		})
		return
	}
	s.watch(c, p)
	s.update(name, func(cs *ChildState) {
		cs.State, cs.Reason = ChildWaiting, ""
		cs.PID, cs.StartIdentity, cs.Adopted = p.pid, p.identity, false
		cs.StartedAt, cs.ReadyAt, cs.Backoff = &now, nil, nil
	})
	s.logf("%s: launched pid %d", name, p.pid)
}

// watch makes p c's process and starts its exit and readiness watchers.
func (s *supervisor) watch(c *child, p *proc) {
	c.proc = p
	go func() {
		select {
		case <-p.done:
			s.post(event{child: c, kind: eventExited, proc: p})
		case <-s.bg.Done():
		}
	}()
	go func() {
		if at, ok := waitReady(s.bg, s.clk, p, c.spec.port); ok {
			s.post(event{child: c, kind: eventReady, proc: p, at: at})
		}
	}()
}

// handle reacts to one event.
func (s *supervisor) handle(ev event) {
	c := ev.child
	switch ev.kind {
	case eventExited:
		if ev.proc != c.proc {
			return // a process the supervisor already stopped on purpose
		}
		c.proc = nil
		var started *time.Time
		s.mu.Lock()
		started = s.state.Children[c.spec.name].StartedAt
		s.mu.Unlock()
		s.enterBackoff(c, ev.proc.status, started)
	case eventReady:
		if ev.proc != c.proc || ev.proc.exited() {
			return // superseded, or exited since; its exit event follows
		}
		s.update(c.spec.name, func(cs *ChildState) {
			cs.State = ChildRunning
			at := ev.at
			cs.ReadyAt = &at
		})
		s.logf("%s: ready (pid %d)", c.spec.name, ev.proc.pid)
	case eventRelaunch:
		if ev.token != c.backoffToken || c.proc != nil {
			return // a relaunch that was cancelled after its timer fired
		}
		c.cancelBackoff, c.backoffToken = nil, nil
		s.launch(c, true)
	}
}

// enterBackoff records an exit and schedules the relaunch.
func (s *supervisor) enterBackoff(c *child, exit ExitStatus, startedAt *time.Time) {
	var delay time.Duration
	s.update(c.spec.name, func(cs *ChildState) {
		cs.StartedAt = startedAt
		delay = s.policy.EnterBackoff(c.spec.name, cs, exit, s.clk.Now(), s.log)
	})
	s.scheduleRelaunch(c, delay)
}

// scheduleRelaunch posts a relaunch event after delay unless cancelled.
func (s *supervisor) scheduleRelaunch(c *child, delay time.Duration) {
	s.cancelPending(c)
	ctx, cancel := context.WithCancel(s.bg)
	token := new(int)
	c.cancelBackoff, c.backoffToken = cancel, token
	go func() {
		t := s.clk.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C():
			s.post(event{child: c, kind: eventRelaunch, token: token})
		case <-ctx.Done():
		}
	}()
}

// cancelPending drops c's pending relaunch.
func (s *supervisor) cancelPending(c *child) {
	if c.cancelBackoff != nil {
		c.cancelBackoff()
	}
	c.cancelBackoff, c.backoffToken = nil, nil
}

// stopChild stops c's process (if any) and its pending relaunch, and
// records the child stopped.
func (s *supervisor) stopChild(c *child, why string) {
	s.cancelPending(c)
	p := c.proc
	c.proc = nil
	name := c.spec.name
	if p == nil {
		s.update(name, func(cs *ChildState) {
			cs.State, cs.Reason, cs.Backoff = ChildStopped, "", nil
		})
		return
	}
	s.logf("%s: stopping pid %d (%s)", name, p.pid, why)
	killed, err := p.stop(s.bg, s.clk, s.grace)
	if err != nil {
		s.logf("%s: stop pid %d: %v", name, p.pid, err)
	}
	// An adopted child is not ours to wait on, so its exit status is never
	// known; a launched child's is known once its exit has been observed
	// (not on every stop-error path).
	var exit ExitStatus
	switch {
	case p.adopted:
		exit = ExitStatus{Description: "status unknown: adopted"}
	case p.exited():
		exit = p.status
	default:
		exit = ExitStatus{Description: "status unknown: exit not observed"}
	}
	if killed {
		s.logf("%s: pid %d did not exit within %s of SIGTERM; sent SIGKILL", name, p.pid, s.grace)
	}
	now := s.clk.Now()
	exit.At = now
	s.update(name, func(cs *ChildState) {
		cs.State, cs.Reason, cs.Backoff = ChildStopped, "", nil
		cs.LastExit = &exit
		cs.clearProcess()
	})
	s.logf("%s: pid %d stopped (%s)", name, p.pid, exit.Description)
}

// handleRestartRequests acts on restart requests in the control
// directory: stop the child and launch it at once.
func (s *supervisor) handleRestartRequests() {
	names, err := takeRestartRequests(s.opts.ControlDir, SupervisedChildren())
	if err != nil {
		s.logf("restart requests: %v", err)
	}
	for _, name := range names {
		for _, c := range s.children {
			if c.spec.name != name {
				continue
			}
			s.logf("%s: restart requested", name)
			s.stopChild(c, "restart requested")
			s.update(name, func(cs *ChildState) { cs.ConsecutiveFailures = 0 })
			s.launch(c, true)
		}
	}
}

// shutdown stops every child.
func (s *supervisor) shutdown(why string) {
	s.logf("supervisor stopping (%s)", why)
	for _, c := range s.children {
		s.stopChild(c, "supervisor stopping")
	}
}

// recordCleanStop records the heartbeat's clean stop.
func (s *supervisor) recordCleanStop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clk.Now()
	s.state.Heartbeat.StoppedAt = &now
	s.persistLocked()
	s.logf("supervisor stopped")
}

// enforceLogCaps applies the children's log caps every
// LogCheckInterval until ctx is done.
func (s *supervisor) enforceLogCaps(ctx context.Context) {
	failing := map[string]bool{}
	for {
		for _, c := range s.children {
			err := EnforceLogCap(c.spec.logPath, s.limits)
			if err != nil && !failing[c.spec.name] {
				s.logf("%s: log rotation: %v", c.spec.name, err)
			}
			failing[c.spec.name] = err != nil
		}
		s.clk.Sleep(ctx, LogCheckInterval)
		if ctx.Err() != nil {
			return
		}
	}
}
