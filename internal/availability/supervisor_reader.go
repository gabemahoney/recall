package availability

// Supervisor block reader (SR-16.4). The supervisor (internal/supervise)
// writes its heartbeat and per-child state to
// <state dir>/supervisor/state.json; this file reads that state through
// supervise.ReadState — the one reader of the one schema — and maps it
// to the status supervisor block.
//
// # Absent means no block
//
// A state directory no supervisor has written to (supervise.ErrStateMissing)
// yields a nil block, so open-mode status stays byte-identical to its
// pre-supervisor shape (SR-14.1). Any other read failure yields the
// SupervisorUnreadable verdict; status itself never fails on it.
//
// # Pure mapping
//
// NewSupervisorStatus is a pure function of the recorded state and the
// time the verdict is taken at. Only the verdict depends on that time;
// every other field is copied as recorded (restart counts included — the
// supervisor computes those, readers never do).
//
// # Bounds
//
// supervise.ReadState caps the bytes it reads. Probes.ProbeSupervisor
// additionally runs the read under the per-probe deadline in a recovering
// goroutine, so a wedged filesystem or a panic reports the unreadable
// verdict instead of stalling or crashing the status call.

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// SupervisorStateReader reads the supervisor block for one state
// directory, taking the heartbeat verdict at its clock's current time.
type SupervisorStateReader struct {
	stateDir string
	clock    supervise.Clock
}

// NewSupervisorStateReader returns a reader over the supervisor state in
// stateDir. A nil clk uses supervise.RealClock; tests inject a
// supervise.FakeClock to place the verdict either side of the recorded
// staleness.
func NewSupervisorStateReader(stateDir string, clk supervise.Clock) *SupervisorStateReader {
	if clk == nil {
		clk = supervise.RealClock{}
	}
	return &SupervisorStateReader{stateDir: stateDir, clock: clk}
}

// Read returns the supervisor block: nil when no supervisor state exists
// (or the reader is nil or has no state directory), the unreadable
// verdict when the state exists but cannot be used, and otherwise the
// block for the recorded state at the clock's current time.
func (r *SupervisorStateReader) Read() *SupervisorStatus {
	if r == nil || r.stateDir == "" {
		return nil
	}
	st, err := supervise.ReadState(r.stateDir)
	switch {
	case err == nil:
		return NewSupervisorStatus(st, r.clock.Now())
	case errors.Is(err, supervise.ErrStateMissing):
		return nil
	default:
		return unreadableSupervisorStatus()
	}
}

// NewSupervisorStatus maps a recorded supervisor state to the status
// block, with the heartbeat verdict taken at now
// (supervise.Heartbeat.Running: a beat exactly staleness old still counts
// as running; a recorded clean stop never does). Children are sorted by
// name.
func NewSupervisorStatus(st supervise.State, now time.Time) *SupervisorStatus {
	out := &SupervisorStatus{Heartbeat: SupervisorNotRunning}
	if st.Heartbeat.Running(now) {
		out.Heartbeat = SupervisorRunning
	}
	if !st.Heartbeat.BeatAt.IsZero() {
		beat := st.Heartbeat.BeatAt
		out.LastHeartbeatAt = &beat
	}
	if st.Heartbeat.StoppedAt != nil {
		stopped := *st.Heartbeat.StoppedAt
		out.StoppedAt = &stopped
	}

	names := make([]string, 0, len(st.Children))
	for name := range st.Children {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		out.Children = append(out.Children, newSupervisorChild(name, st.Children[name]))
	}
	return out
}

// newSupervisorChild copies one recorded child into its block entry.
func newSupervisorChild(name string, c supervise.ChildState) SupervisorChild {
	child := SupervisorChild{
		Name:             name,
		State:            string(c.State),
		Reason:           c.Reason,
		RestartsLastHour: c.RestartsLastHour,
		StartedDegraded:  c.StartedDegraded,
		DeviceMode:       string(c.DeviceMode),
	}
	if len(c.MissingSidecars) > 0 {
		child.MissingSidecars = append([]string(nil), c.MissingSidecars...)
	}
	if c.Device != nil {
		dev := SupervisorChildDevice{UUID: c.Device.UUID, GPUIndex: c.Device.GPUIndex}
		if c.Device.MIGDeviceIndex != nil {
			idx := *c.Device.MIGDeviceIndex
			dev.MIGDeviceIndex = &idx
		}
		child.Device = &dev
	}
	if c.LastExit != nil {
		exit := SupervisorChildExit{
			At:          c.LastExit.At,
			Signal:      c.LastExit.Signal,
			Description: c.LastExit.Description,
		}
		if c.LastExit.Code != nil {
			code := *c.LastExit.Code
			exit.Code = &code
		}
		child.LastExit = &exit
	}
	if c.Backoff != nil {
		child.Backoff = &SupervisorChildBackoff{
			Delay:       time.Duration(c.Backoff.Delay).String(),
			NextAttempt: c.Backoff.NextAttempt,
		}
	}
	return child
}

// unreadableSupervisorStatus is the block for a state that exists but
// cannot be used.
func unreadableSupervisorStatus() *SupervisorStatus {
	return &SupervisorStatus{Heartbeat: SupervisorUnreadable}
}

// ProbeSupervisor reads the supervisor block under the per-probe
// deadline. A nil Supervisor seam returns nil (no block). A read that
// times out or panics returns the unreadable verdict; a panic is logged
// to p.Log like any recovered probe panic.
func (p Probes) ProbeSupervisor(ctx context.Context) *SupervisorStatus {
	if p.Supervisor == nil {
		return nil
	}
	to := p.timeout()
	probeCtx, cancel := context.WithTimeout(ctx, to)
	defer cancel()

	ch := make(chan *SupervisorStatus, 1)
	go func() {
		defer p.recoverProbe("supervisor", func() { ch <- unreadableSupervisorStatus() })
		ch <- p.Supervisor.Read()
	}()

	select {
	case s := <-ch:
		return s
	case <-probeCtx.Done():
		return unreadableSupervisorStatus()
	}
}
