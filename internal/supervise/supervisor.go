package supervise

// The supervisor: `recall supervise run`.
//
// Run takes the single-instance lock, refuses while the explicit-stop
// marker is set, records itself in the control record, then adopts or
// launches each child — the embedder, the chunker, then serve — and
// supervises them until it is told to stop:
//
//   - start order: the sidecars are launched first; serve is launched as
//     soon as both sidecars are ready (they answer their health
//     endpoints), or when readiness_bound expires, whichever comes first.
//     In the second case serve starts degraded and its child state
//     records which sidecars were missing. Once serve has been launched
//     (or adopted, or restarted on request) it is never held again: a
//     later relaunch happens at once, recording the sidecars not ready at
//     that moment;
//   - with semantic search off at startup, verified leftover sidecars
//     are stopped and recorded off; serve has no sidecar readiness gate
//     or degraded-start markers, and no sidecar is launched or adopted;
//   - each child has its own restart policy: a sidecar's exit relaunches
//     only that sidecar, and serve is never stopped, signalled or
//     relaunched because of a sidecar;
//   - port conflicts: before every sidecar launch the sidecar's port is
//     checked; any listener there (a launch never has a recorded process
//     of the sidecar's own) makes the sidecar port_conflict (not ready, not launched, never signalled), rechecked
//     under the restart backoff;
//   - the embedder's device comes from the DeviceResolver at every
//     launch (the rule in device.go); a resolver error leaves it
//     not_started with that fixed reason, never launched on another
//     device, and rechecked under the restart backoff;
//   - the chunker's device follows chunker.device_mode (device.go): in
//     cpu mode it is launched with every CUDA device hidden and asks no
//     resolver;
//     in a GPU mode its device comes from the ChunkerDeviceResolver at
//     every launch, and a resolver error leaves it not_started exactly as
//     for the embedder, never launched on the CPU or another device;
//   - adoption: a child recorded in the durable state whose PID is alive
//     with the recorded start identity is supervised again without being
//     relaunched; a recorded PID that is dead, or alive with another
//     identity (PID reuse), counts as an exit with unknown status and is
//     never signalled;
//   - an exit the supervisor did not ask for enters backoff
//     (RestartPolicy.EnterBackoff) and the child is relaunched when it
//     ends;
//   - SIGUSR1 makes it act on restart requests in the control directory;
//   - SIGTERM, SIGINT or the context ending stops every child, serve
//     first (SIGTERM, bounded grace, SIGKILL), records enabled children stopped and
//     the heartbeat's clean stop, and returns nil.
//
// The supervisor launches only recall itself (serve) and the two
// configured binaries (embedder.binary, chunker.binary); it never runs any
// other program or script.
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
	"strings"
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
func SupervisedChildren() []string { return []string{ChildServe, ChildEmbedder, ChildChunker} }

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

	// DeviceResolver chooses the embedder's device at each launch
	// (production: NvidiaSMIDeviceResolver). nil runs no program and
	// refuses every embedder launch with ReasonDeviceListingUnavailable,
	// so a caller that wires no resolver never reaches the real
	// nvidia-smi and never launches the embedder without a device.
	DeviceResolver DeviceResolver

	// ChunkerDeviceResolver chooses the chunker's device at each launch in
	// a GPU mode (production: NvidiaSMIChunkerDeviceResolver). nil runs no
	// program and refuses every such launch with
	// ReasonDeviceListingUnavailable. A cpu-mode chunker never consults
	// it.
	ChunkerDeviceResolver ChunkerDeviceResolver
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

	s := newSupervisor(opts, clk, cfg, now)
	defer s.close()
	// Start order: the sidecars, then serve.
	s.addChild(embedderSpec(cfg, s.lookup))
	s.addChild(chunkerSpec(cfg, s.lookup))
	s.addChild(serveSpec(cfg, childExecutable(self), s.lookup))
	return s.run(ctx, sigCh)
}

// supervisor is one Run's state.
type supervisor struct {
	opts   Options
	clk    Clock
	cfg    config.SupervisorConfig
	lookup func(string) (string, bool)
	device DeviceResolver
	policy RestartPolicy
	limits RotationLimits
	log    *RotatingWriter
	grace  time.Duration

	// chunkerDevice chooses the chunker's device in a GPU mode.
	chunkerDevice ChunkerDeviceResolver

	// bg outlives the run loop's context so stopping children during
	// shutdown still observes their exits; cancelled by close.
	bg       context.Context
	bgCancel context.CancelFunc

	events chan event

	mu       sync.Mutex // guards state and writeErr
	state    State
	writeErr bool

	children []*child // fixed after start; touched only by the run loop

	// serveGateOpen: serve may be launched (semantic search is off, both
	// sidecars were ready, the readiness bound expired, serve was adopted
	// or a restart was requested). Touched only by the run loop.
	serveGateOpen bool
	cancelBound   context.CancelFunc // the pending bound expiry, nil when none
}

// child is one supervised child's run-loop bookkeeping.
type child struct {
	spec          childSpec
	proc          *proc              // the watched process, nil when none
	cancelBackoff context.CancelFunc // pending relaunch, nil when none
	backoffToken  *int               // identifies the pending relaunch

	// ready: proc has answered its readiness check (and not exited since).
	ready bool

	// awaitingGate (serve): a launch is held until the serve gate opens;
	// gateCounted says whether that launch counts as a relaunch.
	awaitingGate bool
	gateCounted  bool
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
	eventBoundExpired // readiness_bound ran out; no child
)

func newSupervisor(opts Options, clk Clock, cfg config.SupervisorConfig, now time.Time) *supervisor {
	bg, cancel := context.WithCancel(context.Background())
	lookup := opts.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	device := opts.DeviceResolver
	if device == nil {
		device = ListingDeviceResolver(nil)
	}
	chunkerDevice := opts.ChunkerDeviceResolver
	if chunkerDevice == nil {
		chunkerDevice = ListingChunkerDeviceResolver(nil)
	}
	s := &supervisor{
		opts:          opts,
		clk:           clk,
		cfg:           cfg,
		lookup:        lookup,
		device:        device,
		policy:        opts.Policy.orDefault(),
		limits:        opts.LogLimits.orDefault(),
		grace:         stopGrace(),
		chunkerDevice: chunkerDevice,
		bg:            bg,
		bgCancel:      cancel,
		events:        make(chan event, 16),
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
	if s.cfg.SemanticSearchOff {
		// Finish cleanup before the heartbeat can replace the prior state.
		// If a stop fails, retain that record and fail startup, so a later
		// run or stop can still identify the leftover process.
		if err := s.stopDisabledSidecars(prior); err != nil {
			return err
		}
		s.serveGateOpen = true
	}
	hbCtx, hbCancel := context.WithCancel(s.bg)
	defer hbCancel()
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		RunHeartbeat(hbCtx, s.clk, s.cfg.HeartbeatInterval, s.beat)
	}()
	go s.enforceLogCaps(hbCtx)

	if !s.cfg.SemanticSearchOff {
		s.startReadinessBound()
	}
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

// stopDisabledSidecars uses the same verified group-stop mechanism as
// orphan cleanup. Its temporary process watcher observes only the stop:
// it never becomes a supervised child or gets readiness/restart watchers.
// No prior bookkeeping survives in an off record.
func (s *supervisor) stopDisabledSidecars(prior State) error {
	for _, c := range s.children {
		if !c.spec.sidecar {
			continue
		}
		name := c.spec.name
		cs := prior.Children[name]
		if cs.PID > 0 && processMatches(cs.PID, cs.StartIdentity) {
			s.logf("%s: stopping recorded pid %d (%s)", name, cs.PID, ReasonSemanticSearchOff)
			p := adoptChild(s.bg, s.clk, cs.PID, cs.StartIdentity)
			killed, err := p.stop(s.bg, s.clk, s.grace)
			if err != nil {
				return fmt.Errorf("stop %s pid %d: %w", name, cs.PID, err)
			}
			if killed {
				s.logf("%s: pid %d did not exit within %s of SIGTERM; sent SIGKILL", name, cs.PID, s.grace)
			}
		} else if cs.PID > 0 {
			s.logf("%s: recorded pid %d is gone or now names another process; it is not signalled", name, cs.PID)
		}
		s.state.Children[name] = ChildState{
			State: ChildOff, Reason: ReasonSemanticSearchOff, UpdatedAt: s.clk.Now(),
		}
		s.logf("%s: off (%s)", name, ReasonSemanticSearchOff)
	}
	return nil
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
	if c.spec.sidecar && s.cfg.SemanticSearchOff {
		return
	}
	name := c.spec.name
	// Carry the restart accounting across supervisor restarts; the
	// launch, adoption or backoff below sets the state.
	s.update(name, func(cs *ChildState) {
		cs.State, cs.Reason = ChildNotStarted, ReasonSupervisorStarting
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
				// The adopted process's launch record stays with it.
				cs.StartedDegraded, cs.MissingSidecars = prior.StartedDegraded, prior.MissingSidecars
				if s.cfg.SemanticSearchOff {
					cs.StartedDegraded, cs.MissingSidecars = false, nil
				}
				cs.DeviceMode, cs.Device = prior.DeviceMode, prior.Device
			})
			s.logf("%s: adopted recorded pid %d", name, prior.PID)
			if !c.spec.sidecar {
				s.openServeGate("serve adopted")
			}
			return
		}
		s.logf("%s: recorded pid %d is gone or now names another process; it is not signalled", name, prior.PID)
		s.enterBackoff(c, ExitStatus{Description: "exited while the supervisor was down (status unknown)"}, prior.StartedAt)
		return
	}
	pending := prior.State == ChildBackoff || prior.State == ChildNotStarted || prior.State == ChildPortConflict
	s.launch(c, pending)
}

// launch starts c's process now, unless something holds it back:
//
//   - a sidecar while semantic search is off: never launched;
//   - serve while the serve gate is closed: held (not_started,
//     ReasonAwaitingSidecars) until the gate opens;
//   - a sidecar whose port another process holds: port_conflict, retried
//     under the restart backoff;
//   - the embedder, or the chunker in a GPU mode, when no device can be
//     used (resolveDevice, resolveChunkerDevice): not_started with the
//     resolver's fixed reason, retried under the restart backoff.
//
// counted records the launch as a relaunch in the restart accounting; it
// is recorded only when a process is actually launched.
func (s *supervisor) launch(c *child, counted bool) {
	if c.spec.sidecar && s.cfg.SemanticSearchOff {
		return
	}
	name := c.spec.name
	if !c.spec.sidecar && !s.serveGateOpen {
		c.awaitingGate = true
		c.gateCounted = c.gateCounted || counted
		s.update(name, func(cs *ChildState) {
			cs.State, cs.Reason, cs.Backoff = ChildNotStarted, ReasonAwaitingSidecars, nil
			cs.clearProcess()
		})
		s.logf("%s: held until both sidecars are ready or readiness_bound (%s) expires", name, s.readinessBound())
		return
	}
	spec := c.spec
	if spec.sidecar && s.refuseHeldPort(c) {
		return
	}
	var device *SelectedDevice
	var mode config.ChunkerDeviceMode
	switch name {
	case ChildEmbedder:
		d, ok := s.resolveDevice(c)
		if !ok {
			return
		}
		device = &d
		spec.env = EmbedderEnvironment(s.cfg, d.UUID, s.lookup)
	case ChildChunker:
		mode = s.chunkerDeviceMode()
		s.logf("%s: device_mode %s", name, mode)
		if mode.OnGPU() {
			d, ok := s.resolveChunkerDevice(c, mode)
			if !ok {
				return
			}
			device = &d
			spec.env = ChunkerEnvironment(s.cfg, d.UUID, s.lookup)
		}
	}

	now := s.clk.Now()
	if counted {
		s.update(name, func(cs *ChildState) { cs.RecordRelaunch(now) })
	}
	c.ready = false
	p, logErr, err := launchChild(spec)
	if logErr != nil {
		s.logf("%s: output discarded: %v", name, logErr)
	}
	if err != nil {
		s.logf("%s: %v", name, err)
		s.enterBackoff(c, ExitStatus{Description: "launch failed"}, nil)
		s.update(name, func(cs *ChildState) {
			cs.State, cs.Reason = ChildNotStarted, ReasonLaunchFailed
		})
		return
	}
	var missing []string
	if !spec.sidecar {
		missing = s.sidecarsNotReady()
	}
	s.watch(c, p)
	s.update(name, func(cs *ChildState) {
		cs.State, cs.Reason = ChildWaiting, ""
		cs.PID, cs.StartIdentity, cs.Adopted = p.pid, p.identity, false
		cs.StartedAt, cs.ReadyAt, cs.Backoff = &now, nil, nil
		cs.StartedDegraded, cs.MissingSidecars = len(missing) > 0, missing
		cs.DeviceMode, cs.Device = mode, device
	})
	if len(missing) > 0 {
		s.logf("%s: launched pid %d degraded (not ready: %s)", name, p.pid, strings.Join(missing, ", "))
		return
	}
	s.logf("%s: launched pid %d", name, p.pid)
}

// resolveDevice asks the DeviceResolver for the embedder's device before
// a launch (see placeDevice).
func (s *supervisor) resolveDevice(c *child) (SelectedDevice, bool) {
	return s.placeDevice(c, func() (SelectedDevice, error) {
		return s.device(s.bg, s.cfg.Embedder.Device)
	})
}

// resolveChunkerDevice asks the ChunkerDeviceResolver for the chunker's
// device before a launch in GPU mode mode (see placeDevice).
func (s *supervisor) resolveChunkerDevice(c *child, mode config.ChunkerDeviceMode) (SelectedDevice, bool) {
	return s.placeDevice(c, func() (SelectedDevice, error) {
		return s.chunkerDevice(s.bg, mode, s.cfg.Embedder.Device, s.cfg.Chunker.Device)
	})
}

// chunkerDeviceMode is the mode the chunker is launched in:
// chunker.device_mode when it is a GPU mode, else cpu (the loader's
// default, and the mode of a config built without one).
func (s *supervisor) chunkerDeviceMode() config.ChunkerDeviceMode {
	if s.cfg.Chunker.DeviceMode.OnGPU() {
		return s.cfg.Chunker.DeviceMode
	}
	return config.ChunkerDeviceModeCPU
}

// placeDevice runs resolve for sidecar c's device before a launch. On
// failure c is not launched: it is recorded not_started with the
// resolver's fixed reason, the cause (when any) goes to the supervisor
// log, and the listing is taken again at the next attempt under the
// restart backoff. A success with no UUID is treated as a failure, so a
// sidecar that needs a device never runs without one.
func (s *supervisor) placeDevice(c *child, resolve func() (SelectedDevice, error)) (SelectedDevice, bool) {
	name := c.spec.name
	d, err := resolve()
	if err == nil && d.UUID == "" {
		err = &DeviceError{Reason: ErrDeviceNoneListed, Cause: errors.New("device resolver returned no device")}
	}
	if err != nil {
		var de *DeviceError
		if errors.As(err, &de) && de.Cause != nil {
			s.logf("%s: device listing: %v", name, de.Cause)
		}
		s.deferLaunch(c, ChildNotStarted, err.Error())
		return SelectedDevice{}, false
	}
	if d.MIGDeviceIndex != nil {
		s.logf("%s: device %s (GPU %d, MIG device %d)", name, d.UUID, d.GPUIndex, *d.MIGDeviceIndex)
	} else {
		s.logf("%s: device %s (GPU %d)", name, d.UUID, d.GPUIndex)
	}
	return d, true
}

// refuseHeldPort checks sidecar c's port before a launch and reports
// whether the launch must not happen. No launch path has a recorded
// process for c (adoption of a recorded process happens only at start,
// in startOrAdopt, which returns without launching), so any listener on
// the port belongs to a process this supervisor did not start: a port
// conflict. c is not launched and the check is repeated under the
// restart backoff. The holder is never signalled. A port whose listeners
// cannot be read is not treated as held (the sidecar's own bind then
// decides).
func (s *supervisor) refuseHeldPort(c *child) bool {
	name, port := c.spec.name, c.spec.port
	listening, err := PortListening(port)
	if err != nil {
		s.logf("%s: cannot check port %d for another holder: %v", name, port, err)
		return false
	}
	if !listening {
		return false
	}
	s.deferLaunch(c, ChildPortConflict, PortConflictReason(port))
	return true
}

// deferLaunch records that c was not launched (state with reason) and
// schedules the next attempt under the restart backoff: the delay grows
// with ConsecutiveFailures as after a quick exit. Nothing exited, so the
// last exit is left as it was.
func (s *supervisor) deferLaunch(c *child, state ChildStatus, reason string) {
	var delay time.Duration
	var b BackoffState
	s.update(c.spec.name, func(cs *ChildState) {
		now := s.clk.Now()
		cs.ConsecutiveFailures++
		delay = s.policy.Delay(cs.ConsecutiveFailures)
		cs.State, cs.Reason = state, reason
		cs.clearProcess()
		b = BackoffState{Delay: Duration(delay), NextAttempt: now.Add(delay)}
		cs.Backoff = &b
		cs.RefreshRestarts(now)
	})
	writeLogLine(s.log, s.clk.Now(), FormatNotLaunchedLog(c.spec.name, reason, b))
	s.scheduleRelaunch(c, delay)
}

// FormatNotLaunchedLog is the supervisor log line for a launch that was
// held back (port conflict, no usable device):
//
//	<child> not launched (<reason>); backoff <delay>, next attempt at <RFC 3339 time>
//
// The substring "; backoff <delay>, next attempt at " is the same as
// FormatBackoffLog's.
func FormatNotLaunchedLog(name, reason string, b BackoffState) string {
	return fmt.Sprintf("%s not launched (%s); backoff %s, next attempt at %s",
		name, reason, time.Duration(b.Delay), b.NextAttempt.UTC().Format(time.RFC3339Nano))
}

// readinessBound is the effective readiness_bound.
func (s *supervisor) readinessBound() time.Duration {
	if s.cfg.ReadinessBound <= 0 {
		return config.DefaultReadinessBound
	}
	return s.cfg.ReadinessBound
}

// startReadinessBound starts the readiness_bound timer on the clock; its
// expiry opens the serve gate.
func (s *supervisor) startReadinessBound() {
	ctx, cancel := context.WithCancel(s.bg)
	s.cancelBound = cancel
	go func() {
		t := s.clk.NewTimer(s.readinessBound())
		defer t.Stop()
		select {
		case <-t.C():
			s.post(event{kind: eventBoundExpired})
		case <-ctx.Done():
		}
	}()
}

// sidecarsNotReady names enabled sidecars that are not ready, in start order.
func (s *supervisor) sidecarsNotReady() []string {
	if s.cfg.SemanticSearchOff {
		return nil
	}
	var out []string
	for _, c := range s.children {
		if c.spec.sidecar && !c.ready {
			out = append(out, c.spec.name)
		}
	}
	return out
}

// openServeGate lets serve launch from now on, and launches it if it was
// held. why is logged.
func (s *supervisor) openServeGate(why string) {
	if s.serveGateOpen {
		return
	}
	s.serveGateOpen = true
	if s.cancelBound != nil {
		s.cancelBound()
		s.cancelBound = nil
	}
	s.logf("serve gate open: %s", why)
	for _, c := range s.children {
		if c.awaitingGate {
			counted := c.gateCounted
			c.awaitingGate, c.gateCounted = false, false
			s.launch(c, counted)
		}
	}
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
		if at, ok := waitReady(s.bg, s.clk, p, c.spec); ok {
			s.post(event{child: c, kind: eventReady, proc: p, at: at})
		}
	}()
}

// handle reacts to one event.
func (s *supervisor) handle(ev event) {
	if ev.kind == eventBoundExpired {
		if !s.serveGateOpen {
			s.openServeGate(fmt.Sprintf("readiness_bound (%s) expired; not ready: %s",
				s.readinessBound(), strings.Join(s.sidecarsNotReady(), ", ")))
		}
		return
	}
	c := ev.child
	switch ev.kind {
	case eventExited:
		if ev.proc != c.proc {
			return // a process the supervisor already stopped on purpose
		}
		c.proc = nil
		c.ready = false
		var started *time.Time
		s.mu.Lock()
		started = s.state.Children[c.spec.name].StartedAt
		s.mu.Unlock()
		s.enterBackoff(c, ev.proc.status, started)
	case eventReady:
		if ev.proc != c.proc || ev.proc.exited() {
			return // superseded, or exited since; its exit event follows
		}
		c.ready = true
		s.update(c.spec.name, func(cs *ChildState) {
			cs.State = ChildRunning
			at := ev.at
			cs.ReadyAt = &at
		})
		s.logf("%s: ready (pid %d)", c.spec.name, ev.proc.pid)
		if c.spec.sidecar && !s.serveGateOpen && len(s.sidecarsNotReady()) == 0 {
			s.openServeGate("both sidecars ready")
		}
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
// records the child stopped. An off sidecar stays off, without stop work.
func (s *supervisor) stopChild(c *child, why string) {
	if c.spec.sidecar && s.cfg.SemanticSearchOff {
		return
	}
	s.cancelPending(c)
	p := c.proc
	c.proc = nil
	c.ready = false
	c.awaitingGate, c.gateCounted = false, false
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
// directory: stop the named child and launch it at once. Only that child
// is touched; a requested serve restart also ends any hold on serve.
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
			if c.spec.sidecar && s.cfg.SemanticSearchOff {
				s.logf("%s", &ChildOffError{Name: name})
				continue
			}
			s.logf("%s: restart requested", name)
			s.stopChild(c, "restart requested")
			s.update(name, func(cs *ChildState) { cs.ConsecutiveFailures = 0 })
			if !c.spec.sidecar {
				s.openServeGate("serve restart requested")
			}
			s.launch(c, true)
		}
	}
}

// shutdown stops every child, in reverse start order (serve first).
func (s *supervisor) shutdown(why string) {
	s.logf("supervisor stopping (%s)", why)
	if s.cancelBound != nil {
		s.cancelBound()
		s.cancelBound = nil
	}
	for i := len(s.children) - 1; i >= 0; i-- {
		s.stopChild(s.children[i], "supervisor stopping")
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
