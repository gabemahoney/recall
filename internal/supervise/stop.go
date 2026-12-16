package supervise

// The operator side of the control protocol: `recall supervise stop` and
// `recall supervise restart <child>` (see control.go for the protocol).
// Neither reads supervisor.yaml: everything comes from the control
// directory and the state directory its control record names. Stop also
// cancels recovery of recall's installed user unit when loaded/reachable.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"sort"
	"syscall"
	"time"
)

// controlPollInterval is how often stop and restart re-check progress.
const controlPollInterval = 100 * time.Millisecond

// supervisorStopMargin is added to the children's stop bound when stop
// waits for a signalled supervisor to exit.
const supervisorStopMargin = 15 * time.Second

// restartMargin is added to the child's stop bound when restart waits
// for the relaunched child.
const restartMargin = 30 * time.Second

// ErrNoSupervisor: no live supervisor is recorded in the control
// directory.
var ErrNoSupervisor = errors.New("no recall supervisor is running")

// UnknownChildError: a restart named a child this version does not
// supervise.
type UnknownChildError struct {
	Name string
}

func (e *UnknownChildError) Error() string {
	return fmt.Sprintf("%q is not a supervised child", e.Name)
}

// ChildOffError is the restart refusal for a sidecar disabled by the
// running supervisor's startup switch.
type ChildOffError struct {
	Name string
}

func (e *ChildOffError) Error() string {
	return fmt.Sprintf("%s is off: semantic search is off in model_config.yaml", e.Name)
}

// CheckChild returns an *UnknownChildError unless name is in
// SupervisedChildren.
func CheckChild(name string) error {
	for _, c := range SupervisedChildren() {
		if c == name {
			return nil
		}
	}
	return &UnknownChildError{Name: name}
}

// StopOutcome is what Stop did.
type StopOutcome struct {
	// SupervisorPID is the running supervisor Stop signalled; 0 when
	// none was running.
	SupervisorPID int

	// Children lists each recorded child Stop itself stopped (children
	// a running supervisor stopped are not listed).
	Children []StoppedChild
}

// StoppedChild is one recorded child Stop stopped.
type StoppedChild struct {
	Name   string
	PID    int
	Killed bool // needed SIGKILL after the stop grace
}

// Stop sets the explicit-stop marker, stops the running supervisor (which
// stops its children), then stops every recorded child that is still
// alive with its recorded identity (children orphaned by a supervisor
// that died) and records enabled children stopped. Off children stay off.
// After signalling the recorded supervisor, it queues a nonblocking stop of
// recall's own installed user unit when reachable and loaded, cancelling a
// pending service restart before waiting for process cleanup.
// It works with no supervisor running and without supervisor.yaml. clk
// nil means RealClock.
func Stop(ctx context.Context, controlDir string, clk Clock) (out StopOutcome, retErr error) {
	clk = clockOrReal(clk)
	if err := SetStopMarker(controlDir, clk.Now()); err != nil {
		return out, err
	}
	var signalled ControlRecord
	signalSupervisor := func() error {
		if rec, err := ReadControlRecord(controlDir); err == nil && rec.SupervisorPID != signalled.SupervisorPID {
			sent, err := signalVerified(rec.SupervisorPID, rec.StartIdentity, syscall.SIGTERM, false)
			if err != nil {
				return err
			}
			if sent {
				signalled = rec
				out.SupervisorPID = rec.SupervisorPID
			}
		}
		return nil
	}
	// Start ordered shutdown before manager clients can stall during the
	// user manager's short shutdown window. An unrecorded PID is never safe
	// to signal; the wait loop retries when its control record appears.
	signalErr := signalSupervisor()
	// Cancel recovery promptly: a queued service restart clears the marker.
	// Even a signal error must not skip cancellation, nor a manager refusal
	// skip ordinary cleanup or let success claim recovery was cancelled.
	managerErr := stopInstalledService(ctx)
	defer func() { retErr = errors.Join(retErr, managerErr) }()
	if signalErr != nil {
		return out, signalErr
	}

	wait := stopGrace() + killWait + supervisorStopMargin
	deadline := clk.Now().Add(wait)
	escalated := false
	var lock *InstanceLock
	for {
		if err := signalSupervisor(); err != nil {
			return out, err
		}
		l, err := AcquireInstanceLock(controlDir)
		if err == nil {
			lock = l
			break
		}
		if !errors.Is(err, ErrSupervisorRunning) {
			return out, err
		}
		if !clk.Now().Before(deadline) {
			// A supervisor that ignores SIGTERM past the bound is
			// killed; its orphaned children are stopped below.
			if escalated || signalled.SupervisorPID == 0 {
				return out, fmt.Errorf("the supervisor did not stop within %s", wait)
			}
			escalated = true
			if _, err := signalVerified(signalled.SupervisorPID, signalled.StartIdentity, syscall.SIGKILL, false); err != nil {
				return out, err
			}
			deadline = clk.Now().Add(killWait)
		}
		clk.Sleep(ctx, controlPollInterval)
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
	}
	defer lock.Release()

	rec, err := ReadControlRecord(controlDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return out, nil // no supervisor has ever run here
		}
		return out, err
	}
	stopped, err := stopRecordedChildren(ctx, clk, rec.StateDir)
	out.Children = stopped
	return out, err
}

// stopRecordedChildren stops each child recorded in stateDir's state that
// is alive with its recorded identity, then records enabled children stopped.
// Off children are left unchanged.
// Children are stopped in reverse start order, as in the supervisor's own
// shutdown: serve first, then the chunker, then the embedder (any other
// recorded name after them, alphabetically). The caller holds the
// instance lock.
func stopRecordedChildren(ctx context.Context, clk Clock, stateDir string) ([]StoppedChild, error) {
	st, err := ReadState(stateDir)
	if errors.Is(err, ErrStateMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("recorded children cannot be checked: %w", err)
	}
	names := recordedStopOrder(st.Children)

	var out []StoppedChild
	var firstErr error
	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, name := range names {
		cs := st.Children[name]
		if cs.State == ChildOff {
			continue
		}
		if cs.PID > 0 && processMatches(cs.PID, cs.StartIdentity) {
			p := adoptChild(watchCtx, clk, cs.PID, cs.StartIdentity)
			killed, err := p.stop(ctx, clk, stopGrace())
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("stop %s pid %d: %w", name, cs.PID, err)
			}
			out = append(out, StoppedChild{Name: name, PID: cs.PID, Killed: killed})
			now := clk.Now()
			cs.LastExit = &ExitStatus{At: now, Description: "stopped (recall supervise stop)"}
		}
		if cs.State != ChildStopped || cs.PID > 0 || cs.Backoff != nil {
			cs.State, cs.Reason, cs.Backoff = ChildStopped, "", nil
			cs.clearProcess()
			cs.UpdatedAt = clk.Now()
		}
		st.Children[name] = cs
	}
	if st.Heartbeat.StoppedAt == nil {
		now := clk.Now()
		st.Heartbeat.StoppedAt = &now
	}
	if err := WriteState(stateDir, st); err != nil && firstErr == nil {
		firstErr = err
	}
	return out, firstErr
}

// childStopOrder is the reverse of the start order (embedder, chunker,
// serve): serve first, so it never runs on with its sidecars gone.
var childStopOrder = []string{ChildServe, ChildChunker, ChildEmbedder}

// recordedStopOrder returns the recorded child names in childStopOrder,
// followed by any other recorded name (from another version),
// alphabetically.
func recordedStopOrder(children map[string]ChildState) []string {
	names := make([]string, 0, len(children))
	for _, name := range childStopOrder {
		if _, ok := children[name]; ok {
			names = append(names, name)
		}
	}
	var other []string
	for name := range children {
		if !slices.Contains(childStopOrder, name) {
			other = append(other, name)
		}
	}
	sort.Strings(other)
	return append(names, other...)
}

// Restart asks the running supervisor to restart child name and waits,
// bounded, until the child's recorded PID changes. Only that child is
// restarted. It returns the old PID (0 when none was running) and the new
// one; a child the supervisor could not launch (launch failure, port
// conflict, no usable device) is an error naming the recorded reason. It returns an
// *UnknownChildError for a name not in SupervisedChildren and
// ErrNoSupervisor when no live supervisor is recorded. An off child returns
// *ChildOffError without writing a request or signalling the supervisor.
// clk nil means RealClock.
func Restart(ctx context.Context, controlDir, name string, clk Clock) (oldPID, newPID int, err error) {
	clk = clockOrReal(clk)
	if err := CheckChild(name); err != nil {
		return 0, 0, err
	}
	rec, err := ReadControlRecord(controlDir)
	if err != nil || !rec.supervisorAlive() {
		return 0, 0, ErrNoSupervisor
	}
	if st, err := ReadState(rec.StateDir); err == nil {
		cs := st.Children[name]
		if cs.State == ChildOff {
			return 0, 0, &ChildOffError{Name: name}
		}
		oldPID = cs.PID
	}
	requestedAt := clk.Now()
	if err := writeRestartRequest(controlDir, name, requestedAt); err != nil {
		return oldPID, 0, err
	}
	sent, err := signalVerified(rec.SupervisorPID, rec.StartIdentity, syscall.SIGUSR1, false)
	if err != nil || !sent {
		_ = os.Remove(restartRequestPath(controlDir, name)) // best effort: nobody will act on it
		if err != nil {
			return oldPID, 0, err
		}
		return oldPID, 0, ErrNoSupervisor
	}

	wait := stopGrace() + killWait + restartMargin
	deadline := clk.Now().Add(wait)
	for {
		consumed := false
		if _, err := os.Lstat(restartRequestPath(controlDir, name)); errors.Is(err, fs.ErrNotExist) {
			consumed = true
		}
		if st, err := ReadState(rec.StateDir); err == nil && consumed {
			cs := st.Children[name]
			if cs.State == ChildOff {
				return oldPID, 0, &ChildOffError{Name: name}
			}
			if cs.PID > 0 && cs.PID != oldPID && (cs.State == ChildWaiting || cs.State == ChildRunning) {
				return oldPID, cs.PID, nil
			}
			if (cs.State == ChildNotStarted || cs.State == ChildPortConflict) && !cs.UpdatedAt.Before(requestedAt) {
				if cs.Reason != "" && cs.Reason != ReasonLaunchFailed {
					return oldPID, 0, fmt.Errorf("%s was not launched: %s; the supervisor retries it under the restart backoff", name, cs.Reason)
				}
				return oldPID, 0, fmt.Errorf("%s could not be launched; see the supervisor log", name)
			}
		}
		if !rec.supervisorAlive() {
			return oldPID, 0, fmt.Errorf("the supervisor exited before %s restarted", name)
		}
		if !clk.Now().Before(deadline) {
			return oldPID, 0, fmt.Errorf("%s did not restart within %s", name, wait)
		}
		clk.Sleep(ctx, controlPollInterval)
		if ctx.Err() != nil {
			return oldPID, 0, ctx.Err()
		}
	}
}
