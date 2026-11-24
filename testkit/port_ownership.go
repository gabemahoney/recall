package testkit

// Port ownership for subprocess readiness.
//
// A port a harness picks is free only at that moment. The harness hands
// it to a subprocess, which binds it later, after its own startup, and
// meanwhile another process can take it. A PickFreePort port, from the
// kernel's ephemeral range, can go to anything: another test's listener
// on :0, the local end of an outgoing connection, another harness's
// subprocess. PickServePort and PickSupervisorPort draw from below that
// range (port_bands.go), which the kernel hands to no :0 listener and no
// outgoing connection, and reserve their port across test processes, so
// no other test process's picker returns it: only a process that binds
// the port by number without reserving it can take one of theirs.
// Either way the subprocess then cannot bind and exits, and whatever
// took the port answers there. A readiness probe that accepts any answer
// passes against that process, and the test's clients then talk to it.
//
// So readiness reads ownership from the kernel with the read the
// supervisor's own readiness makes (supervise.LoopbackListeners and
// supervise.ListenersOwnedBy, as in supervise.LoopbackListenerOwnedBy): a
// subprocess is ready only while it holds a listening socket a connection
// to 127.0.0.1:port reaches. The port is probed only while the subprocess
// held it at the last read, and an answer from a socket the subprocess
// lost or never held never counts. While that socket listens, the kernel
// refuses any other listener on 127.0.0.1:port.
//
// Reading ownership never signals or otherwise touches any process.

import (
	"errors"
	"fmt"
	"syscall"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// portOwnedPoll is how often WaitPortOwned reads ownership again.
const portOwnedPoll = 50 * time.Millisecond

var (
	// ErrPortLost marks a subprocess that lost its port to another
	// process. WaitPortOwned wraps it only at its deadline, with the
	// subprocess still running and holding no listener on the port while
	// another process holds one: the subprocess cannot bind it. Once the
	// subprocess has exited, WaitPortOwned never wraps it, since another
	// holder then does not say why the subprocess exited. Nor does it for
	// a holder that binds the port without listening, which the
	// socket-table read shows as no listener. A harness that reads the
	// subprocess's own output to tell (ServePortLost) wraps it itself, as
	// StartServe does.
	ErrPortLost = errors.New("another process holds the port")

	// ErrProcessExited marks a wait that ended because the subprocess
	// exited before it was ready.
	ErrProcessExited = errors.New("process exited before it was ready")
)

// PortHolder is who holds the listening socket a connection to
// 127.0.0.1:port reaches.
type PortHolder int

const (
	// PortHeldByNone: nothing a connection to 127.0.0.1:port reaches
	// listens there.
	PortHeldByNone PortHolder = iota
	// PortHeldByProcess: the process asked about holds it.
	PortHeldByProcess
	// PortHeldByOther: another process holds it.
	PortHeldByOther
)

// String names the holder for diagnostics.
func (h PortHolder) String() string {
	switch h {
	case PortHeldByProcess:
		return "the process"
	case PortHeldByOther:
		return "another process"
	}
	return "nothing"
}

// LoopbackPortHolder reports who holds a listening socket a connection to
// 127.0.0.1:port reaches (supervise.LoopbackListeners): process pid (or a
// process in the group pid leads), another process, or nothing. A
// listener on another address (127.0.0.2, ::1) counts as nothing. It is
// one read of the socket tables, so pid's hold and another's are the
// same instant's; pid holding any such socket wins, matching
// supervise.LoopbackListenerOwnedBy. A process that exits during the read
// can be reported as not holding the port, so a caller reads pid's
// liveness after it. Where the socket tables cannot be read the error is
// returned with PortHeldByNone, so a caller that waits on
// PortHeldByProcess fails closed.
func LoopbackPortHolder(pid, port int) (PortHolder, error) {
	ls, err := supervise.LoopbackListeners(port)
	switch {
	case err != nil:
		return PortHeldByNone, err
	case len(ls) == 0:
		return PortHeldByNone, nil
	case supervise.ListenersOwnedBy(pid, ls):
		return PortHeldByProcess, nil
	}
	return PortHeldByOther, nil
}

// WaitPortOwned waits up to timeout until process pid holds the listening
// socket on 127.0.0.1:port (LoopbackPortHolder) and ready reports the port
// ready. ready is called only while pid held the port at the last read,
// and the hold and pid's liveness are read again after it, so an answer
// from a socket pid lost or never held never counts. pid is a subprocess
// the caller started.
//
// The error wraps exactly one of the sentinels, or neither:
//
//   - pid exited before it was ready: wraps ErrProcessExited and never
//     ErrPortLost. An exit seen before the deadline ends the wait then;
//     at the deadline pid's liveness is read again first, so an exit
//     during the last ready call, or just after the last read, is still
//     an exit. The message names another holder of the port if one held
//     it at the last read, but another holder does not say why pid
//     exited (it may have refused to start for another reason and the
//     port been taken meanwhile), so a caller deciding whether pid lost
//     its port reads pid's own output for that (ServePortLost).
//   - pid's process state cannot be read and the kernel does not confirm
//     its exit: wraps the read error, neither sentinel, and ends the wait.
//   - pid still running at the deadline while another process holds the
//     port and pid holds none: wraps ErrPortLost.
//   - pid still running at the deadline otherwise (it holds the port but
//     ready never passed, nothing holds the port, or the socket tables
//     could not be read): wraps neither. "Nothing" includes a socket
//     bound to the port without listening, which can still refuse pid's
//     bind; a caller reads pid's own output for that too (ServePortLost).
func WaitPortOwned(pid, port int, timeout time.Duration, ready func() bool) error {
	return waitPortOwned(pid, port, timeout, ready, ReadProcStat, LoopbackPortHolder)
}

// The readers let tests reproduce an inaccessible proc filesystem without
// changing the host's mounts or permissions.
func waitPortOwned(pid, port int, timeout time.Duration, ready func() bool, readStat func(int) (ProcStat, error), portHolder func(int, int) (PortHolder, error)) error {
	checkProcess := func(holder PortHolder) error {
		gone, err := processGone(pid, readStat)
		if err != nil {
			return fmt.Errorf("pid %d not ready on 127.0.0.1:%d: read process state: %w", pid, port, err)
		}
		if gone {
			return processExitedError(pid, port, holder)
		}
		return nil
	}
	deadline := time.Now().Add(timeout)
	for {
		holder, err := portHolder(pid, port)
		if err := checkProcess(holder); err != nil {
			return err
		}
		if holder == PortHeldByProcess && ready() {
			again, _ := portHolder(pid, port)
			if err := checkProcess(again); err != nil {
				return err
			}
			if again == PortHeldByProcess {
				return nil
			}
		}
		if !time.Now().Before(deadline) {
			// pid may have exited since the liveness read above, during
			// ready or just after; that is an exit, never a lost port or a
			// timeout.
			if err := checkProcess(holder); err != nil {
				return err
			}
			switch {
			case err != nil:
				return fmt.Errorf("pid %d not ready on 127.0.0.1:%d within %s: read port ownership: %w", pid, port, timeout, err)
			case holder == PortHeldByOther:
				return fmt.Errorf("pid %d not ready on 127.0.0.1:%d within %s: %w", pid, port, timeout, ErrPortLost)
			}
			return fmt.Errorf("pid %d not ready on 127.0.0.1:%d within %s (port held by %s)", pid, port, timeout, holder)
		}
		time.Sleep(portOwnedPoll)
	}
}

// processExitedError is WaitPortOwned's error for pid seen exited: it
// wraps ErrProcessExited only, naming another process that held the port
// at the last read (holder).
func processExitedError(pid, port int, holder PortHolder) error {
	if holder == PortHeldByOther {
		return fmt.Errorf("pid %d: %w (%s holds 127.0.0.1:%d)", pid, ErrProcessExited, holder, port)
	}
	return fmt.Errorf("pid %d: %w", pid, ErrProcessExited)
}

// processGone recognizes zombies and dead processes. A missing /proc entry
// alone is not proof of exit: a sandbox can expose a different PID namespace.
// Signal zero sends no signal; ESRCH confirms that pid is actually gone.
func processGone(pid int, readStat func(int) (ProcStat, error)) (bool, error) {
	st, err := readStat(pid)
	if err != nil {
		if pid > 0 && errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return true, nil
		}
		return false, err
	}
	return st.State == 'Z' || st.State == 'X', nil
}
