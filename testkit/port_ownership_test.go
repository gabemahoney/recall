package testkit

// Tests: port ownership for subprocess readiness (port_ownership.go) and
// StartServe's use of it on a port another process took.
//
// A picked port can be taken before serve binds it. These
// tests take the port on purpose, either with a request-counting HTTP
// listener (another test's listener) or with a socket bound to the port
// that never listens or connects (which shows as no listener in the
// socket-table read), and pin that:
//
//   - StartServe never reports ready on another process's answer: it
//     probes serve's port only while serve held it at the last read, so
//     a process that holds the port from before serve's launch gets no
//     request. A pinned port fails with ErrPortLost; an unpinned one is
//     picked again, up to ServeStartAttempts launches, and the returned
//     serve holds its port; a failed pick after a lost port names the
//     port lost and wraps the pick's error, not ErrPortLost;
//   - a stale matrix deployment resets its readiness state before every
//     launch, even when an earlier port-losing launch left failed health;
//   - WaitPortOwned calls ready only while the pid held the port at the
//     last read, does not count an answer once the pid no longer holds
//     it, fails closed where the socket tables cannot be read, and wraps
//     ErrProcessExited (never ErrPortLost) once the pid exits, even
//     during the last ready call, and ErrPortLost only for a running pid
//     that holds nothing while another process listens;
//   - LoopbackPortHolder counts only listeners a connection to 127.0.0.1
//     reaches, the pid's as much as any other process's;
//   - ServePortLost counts a failed wait as a lost port when serve's
//     output reports its own port's bind refused as in use, whether
//     serve had exited by the deadline or was still running then (its
//     teardown after the refusal outlasting the wait), and otherwise
//     only for a serve still running whose wait wraps ErrPortLost.
//
// The serve cases run the real recall binary over a Load-prepared state
// directory. Against a readiness that accepts any answer on the port and
// never launches serve again, every serve case fails: it reports serve
// ready against the listening thief, after sending it a request, and
// times out against the bound one.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// Wait budgets for WaitPortOwned cases. shortPortWait is for cases that
// end at the deadline; longPortWait for cases that must end before it,
// so reaching it is a failure.
const (
	shortPortWait = 300 * time.Millisecond
	longPortWait  = 30 * time.Second
)

// portThief takes a loopback port before serve can bind it and reports
// the requests that reached it.
type portThief struct {
	name string
	take func(t *testing.T) (port int, requests func() int64)
}

// listeningThief is another test's HTTP listener on the port; it counts
// the requests it answers.
var listeningThief = portThief{"another process listens on it", func(t *testing.T) (int, func() int64) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().(*net.TCPAddr).Port, n.Load
}}

// boundThief binds the port without listening on it: no listener shows
// on the port and nothing answers there, yet serve's bind is refused as
// in use. Only serve's output tells that the port was lost, and serve
// prints it as it exits, which on a loaded host can be after the
// readiness deadline: the wait then ends with serve still running and
// the port held by nothing. The socket is ReserveClosedPort's, held until
// the test ends.
var boundThief = portThief{"another process has it bound without listening", func(t *testing.T) (int, func() int64) {
	return ReserveClosedPort(t), func() int64 { return 0 }
}}

// listenLoopback listens on addr (host:0) for the rest of the test and
// returns the port.
func listenLoopback(t *testing.T, network, addr string) int {
	t.Helper()
	l, err := net.Listen(network, addr)
	if err != nil {
		t.Fatalf("listen %s %s: %v", network, addr, err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().(*net.TCPAddr).Port
}

// listenOn127002Only listens on 127.0.0.2 for the rest of the test and
// returns the port, which nothing a connection to 127.0.0.1 reaches
// listens on. Linux can give a 127.0.0.2:0 bind a port another process
// listens on at 127.0.0.1, so 127.0.0.1 on the port is reserved by a
// socket bound there without SO_REUSEADDR and never listening, held
// until the test ends: no process can then listen on 127.0.0.1 or a
// wildcard on the port. A port whose reservation is refused as in use is
// given up for a new one.
func listenOn127002Only(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(longPortWait)
	for {
		l, err := net.Listen("tcp", "127.0.0.2:0")
		if err != nil {
			t.Fatalf("listen 127.0.0.2:0: %v", err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
		if err != nil {
			_ = l.Close()
			t.Fatalf("socket: %v", err)
		}
		err = syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}})
		if err == nil {
			t.Cleanup(func() {
				_ = l.Close()
				_ = syscall.Close(fd)
			})
			return port
		}
		_ = syscall.Close(fd)
		_ = l.Close()
		if !errors.Is(err, syscall.EADDRINUSE) || !time.Now().Before(deadline) {
			t.Fatalf("reserve 127.0.0.1:%d beside the 127.0.0.2 listener: %v", port, err)
		}
	}
}

// startSleeper starts a child that holds no socket and runs until the
// test ends: a subprocess that has not bound its port.
func startSleeper(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("sleep", "300")
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd.Process.Pid
}

// startExited starts a child that exits at once. reaped waits for it, so
// its pid leaves /proc; otherwise it stays a zombie until the test ends.
func startExited(t *testing.T, reaped bool) int {
	t.Helper()
	cmd := exec.Command("true")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start true: %v", err)
	}
	if reaped {
		_ = cmd.Wait()
	} else {
		t.Cleanup(func() { _ = cmd.Wait() })
	}
	return cmd.Process.Pid
}

// startListeningChild starts a child that alone holds a listening socket
// on 127.0.0.1 and runs until the test ends: this process listens on :0,
// hands the socket to a sleep child as an inherited descriptor and
// closes its own copies. It returns the child and the port once the
// child holds the port. The child is reaped only when the test ends.
func startListeningChild(t *testing.T) (*exec.Cmd, int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	f, err := l.(*net.TCPListener).File()
	_ = l.Close()
	if err != nil {
		t.Fatalf("listener file: %v", err)
	}
	cmd := exec.Command("sleep", "300")
	cmd.ExtraFiles = []*os.File{f}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	err = cmd.Start()
	_ = f.Close()
	if err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	deadline := time.Now().Add(longPortWait)
	for {
		holder, err := LoopbackPortHolder(cmd.Process.Pid, port)
		if err == nil && holder == PortHeldByProcess {
			return cmd, port
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("child pid %d does not hold 127.0.0.1:%d within %s: held by %s, %v",
				cmd.Process.Pid, port, longPortWait, holder, err)
		}
		time.Sleep(portOwnedPoll)
	}
}

// killToZombie kills cmd's process and waits until it is a zombie: it has
// exited and released its descriptors, and nothing has reaped it yet.
func killToZombie(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	pid := cmd.Process.Pid
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill pid %d: %v", pid, err)
	}
	deadline := time.Now().Add(longPortWait)
	for {
		st, err := ReadProcStat(pid)
		if err != nil {
			t.Fatalf("read pid %d's stat: %v; want it unreaped", pid, err)
		}
		if st.State == 'Z' {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("pid %d in state %c %s after SIGKILL; want a zombie", pid, st.State, longPortWait)
		}
		time.Sleep(portOwnedPoll)
	}
}

// TestStartServe_PortTakenByAnotherProcess runs serve on a port another
// process took before serve's bind, pinned or as the first (or every)
// port picked.
func TestStartServe_PortTakenByAnotherProcess(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		thief portThief
		// pinned hands serve the taken port as ServeOptions.MCPPort.
		pinned bool
		// takenPicks is how many picks return the taken port before
		// fresh ones (PickServePort, as StartServe picks).
		takenPicks int
		// failPick: every pick after the taken ones fails with errPick.
		failPick bool
		// wantReady: StartServe returns a serve on a fresh port; else an
		// error after wantPicks picks, wrapping errPick if failPick and
		// ErrPortLost otherwise.
		wantReady bool
		wantPicks int
	}{
		{name: "pinned port", thief: listeningThief, pinned: true},
		{name: "pinned port", thief: boundThief, pinned: true},
		{name: "first port picked", thief: listeningThief, takenPicks: 1, wantReady: true},
		{name: "first port picked", thief: boundThief, takenPicks: 1, wantReady: true},
		{name: "every port picked", thief: listeningThief, takenPicks: ServeStartAttempts, wantPicks: ServeStartAttempts},
		{name: "first port picked, next pick fails", thief: listeningThief, takenPicks: 1, failPick: true, wantPicks: 1},
	}
	errPick := errors.New("no port to pick")
	for _, c := range cases {
		t.Run(c.name+"/"+c.thief.name, func(t *testing.T) {
			t.Parallel()
			taken, requests := c.thief.take(t)
			// The store is closed before serve opens it.
			state := Load(t)
			if err := state.Close(); err != nil {
				t.Fatalf("Handle.Close: %v", err)
			}
			opts := ServeOptions{StateDir: state.StateDir}
			if c.pinned {
				opts.MCPPort = taken
			}
			var picked []int
			pick := func() (int, error) {
				p := taken
				if len(picked) >= c.takenPicks {
					if c.failPick {
						return 0, errPick
					}
					var err error
					if p, err = PickServePort(); err != nil {
						return 0, err
					}
				}
				picked = append(picked, p)
				return p, nil
			}

			h, err := startServe(t, opts, pick)
			switch {
			case c.wantReady && err != nil:
				t.Fatalf("startServe: %v; want a serve on a fresh port (picked %v)", err, picked)
			case c.wantReady:
				// A fresh port can be lost too, so a further pick is allowed.
				if len(picked) <= c.takenPicks || h.MCPPort != picked[len(picked)-1] {
					t.Errorf("serve on port %d after picks %v; want the last fresh port picked after the taken port %d",
						h.MCPPort, picked, taken)
				}
				holder, err := LoopbackPortHolder(h.Cmd.Process.Pid, h.MCPPort)
				if err != nil || holder != PortHeldByProcess {
					t.Errorf("LoopbackPortHolder(serve pid %d, port %d) = %s, %v; want %s",
						h.Cmd.Process.Pid, h.MCPPort, holder, err, PortHeldByProcess)
				}
			case err == nil:
				t.Errorf("startServe reported serve pid %d ready on port %d (taken port %d, picks %v); want an error",
					h.Cmd.Process.Pid, h.MCPPort, taken, picked)
			case c.failPick:
				// The relaunch's own failure, not a lost port, in the
				// context of the port the first launch lost.
				lostCtx := fmt.Sprintf("relaunch after serve lost MCP port(s) [%d]", taken)
				if !errors.Is(err, errPick) || errors.Is(err, ErrPortLost) || !strings.Contains(err.Error(), lostCtx) {
					t.Errorf("startServe error %v; want one wrapping %q and not ErrPortLost, containing %q", err, errPick, lostCtx)
				}
			default:
				if !errors.Is(err, ErrPortLost) {
					t.Errorf("startServe error does not wrap ErrPortLost: %v", err)
				}
			}
			if !c.wantReady && len(picked) != c.wantPicks {
				t.Errorf("ports picked %v; want %d", picked, c.wantPicks)
			}
			if n := requests(); n != 0 {
				t.Errorf("the process holding port %d got %d request(s); want none", taken, n)
			}
		})
	}
}

// TestStartServe_StaleMatrixPortLoss checks the matrix's real launch options
// with a forced first-port loss. Each pick seeds failed health while no serve
// runs, deterministically covering a failed launch that completed its cycle.
func TestStartServe_StaleMatrixPortLoss(t *testing.T) {
	t.Parallel()
	d := StartVisibilityMatrix(t, MatrixOptions{Membership: MatrixMembershipStale, NoStart: true})
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	taken, requests := listeningThief.take(t)
	picks := 0
	pick := func() (int, error) {
		picks++
		// A retry's picker runs after the previous process is reaped.
		// Seed its possible final state regardless of how far it got.
		if err := s.UpdateConnectorHealth(t.Context(), JSONLInstance, store.HealthUpdate{State: string(ingest.ClassSourceUnavailable)}); err != nil {
			return 0, err
		}
		if picks == 1 {
			return taken, nil
		}
		return PickServePort()
	}
	opts := d.serveOptions()
	prepare := opts.BeforeLaunch
	if prepare == nil {
		t.Fatal("stale matrix launch has no readiness preparation")
	}
	prepared := 0
	opts.BeforeLaunch = func() error {
		if picks != prepared+1 {
			return fmt.Errorf("launch preparation %d after %d port picks; want one preparation after each pick", prepared+1, picks)
		}
		if err := prepare(); err != nil {
			return err
		}
		health, err := s.GetConnectorHealth(t.Context(), JSONLInstance)
		if err != nil {
			return err
		}
		if health.State != core.ConnectorStateOK {
			return fmt.Errorf("pre-launch health = %q, want %q", health.State, core.ConnectorStateOK)
		}
		prepared++
		return nil
	}
	srv, err := startServe(t, opts, pick)
	if err != nil {
		t.Fatal(err)
	}
	d.Serve = srv
	defer d.Stop(t)
	if picks < 2 || prepared != picks || srv.MCPPort == taken {
		t.Fatalf("ports picked %d, launches prepared %d, returned port %d; want a prepared relaunch off port %d", picks, prepared, srv.MCPPort, taken)
	}
	// Only the returned serve can now restore source_unavailable, after
	// completing all of its failed membership writes.
	ctx, cancel := context.WithTimeout(t.Context(), MatrixWaitTimeout)
	defer cancel()
	d.WaitConnectorState(t, ctx, string(ingest.ClassSourceUnavailable))
	if n := requests(); n != 0 {
		t.Errorf("port thief received %d requests, want none", n)
	}
}

// TestWaitPortOwned pins when the wait ends, with which error, and that
// ready runs only while the pid holds the port and counts only if the
// pid still holds it afterwards.
func TestWaitPortOwned(t *testing.T) {
	t.Parallel()
	answers := func() bool { return true }
	silent := func() bool { return false }
	cases := []struct {
		name string
		// setup returns the pid waited for, its port and the ready probe.
		setup func(t *testing.T) (pid, port int, ready func() bool)
		// timeout is shortPortWait where the wait must reach its
		// deadline, longPortWait where it must end before, and zero where
		// the deadline has passed by the first ready call.
		timeout time.Duration
		// wantErr: the wait fails, wrapping every sentinel in wraps and
		// none in notWraps, with errHas (if set) in its message.
		wantErr  bool
		wraps    []error
		notWraps []error
		errHas   string
		// readyCalled: ready ran at least once; else it never ran.
		readyCalled bool
	}{
		{
			name: "pid listens on the port and answers",
			setup: func(t *testing.T) (int, int, func() bool) {
				return os.Getpid(), listenLoopback(t, "tcp", "127.0.0.1:0"), answers
			},
			timeout: longPortWait, readyCalled: true,
		},
		{
			name: "pid listens on the port and never answers",
			setup: func(t *testing.T) (int, int, func() bool) {
				return os.Getpid(), listenLoopback(t, "tcp", "127.0.0.1:0"), silent
			},
			timeout: shortPortWait, readyCalled: true,
			wantErr: true, notWraps: []error{ErrPortLost, ErrProcessExited},
		},
		{
			// The pid's answer came from a socket it no longer holds, so
			// it does not count. The freed port is open to any process, so
			// the error may wrap ErrPortLost.
			name: "pid releases the port while ready runs",
			setup: func(t *testing.T) (int, int, func() bool) {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("listen 127.0.0.1:0: %v", err)
				}
				t.Cleanup(func() { _ = l.Close() })
				// Only the call that closes the listener answers, so a later
				// listener of this test process on the freed port never
				// passes as the pid's.
				return os.Getpid(), l.Addr().(*net.TCPAddr).Port, func() bool { return l.Close() == nil }
			},
			timeout: shortPortWait, readyCalled: true,
			wantErr: true, notWraps: []error{ErrProcessExited},
		},
		{
			// An out-of-range port fails the socket-table read as a host
			// without /proc does: ownership is unknown, so ready never runs
			// and the wait fails saying so.
			name: "socket tables cannot be read",
			setup: func(t *testing.T) (int, int, func() bool) {
				return os.Getpid(), 0, answers
			},
			timeout: shortPortWait,
			wantErr: true, notWraps: []error{ErrPortLost, ErrProcessExited}, errHas: "read port ownership",
		},
		{
			// The pid holds the port when ready starts and exits during
			// it, past the deadline: an exit, not a timeout or a lost port.
			name: "pid exits during the last ready call",
			setup: func(t *testing.T) (int, int, func() bool) {
				cmd, port := startListeningChild(t)
				return cmd.Process.Pid, port, func() bool {
					killToZombie(t, cmd)
					return true
				}
			},
			timeout: 0, readyCalled: true,
			wantErr: true, wraps: []error{ErrProcessExited}, notWraps: []error{ErrPortLost},
		},
		{
			name: "running pid has not bound its port yet",
			setup: func(t *testing.T) (int, int, func() bool) {
				return startSleeper(t), ReserveClosedPort(t), answers
			},
			timeout: shortPortWait,
			wantErr: true, notWraps: []error{ErrPortLost, ErrProcessExited},
		},
		{
			name: "running pid holds nothing while another process listens",
			setup: func(t *testing.T) (int, int, func() bool) {
				return startSleeper(t), listenLoopback(t, "tcp", "127.0.0.1:0"), answers
			},
			timeout: shortPortWait,
			wantErr: true, wraps: []error{ErrPortLost}, notWraps: []error{ErrProcessExited},
		},
		{
			name: "pid exited while another process listens",
			setup: func(t *testing.T) (int, int, func() bool) {
				return startExited(t, false), listenLoopback(t, "tcp", "127.0.0.1:0"), answers
			},
			timeout: longPortWait,
			wantErr: true, wraps: []error{ErrProcessExited}, notWraps: []error{ErrPortLost},
		},
		{
			name: "pid exited (zombie) with nothing listening",
			setup: func(t *testing.T) (int, int, func() bool) {
				return startExited(t, false), ReserveClosedPort(t), answers
			},
			timeout: longPortWait,
			wantErr: true, wraps: []error{ErrProcessExited}, notWraps: []error{ErrPortLost},
		},
		{
			name: "pid exited and reaped with nothing listening",
			setup: func(t *testing.T) (int, int, func() bool) {
				return startExited(t, true), ReserveClosedPort(t), answers
			},
			timeout: longPortWait,
			wantErr: true, wraps: []error{ErrProcessExited}, notWraps: []error{ErrPortLost},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			pid, port, ready := c.setup(t)
			var calls atomic.Int64
			err := WaitPortOwned(pid, port, c.timeout, func() bool {
				calls.Add(1)
				return ready()
			})
			if (err != nil) != c.wantErr {
				t.Errorf("WaitPortOwned(pid %d, port %d) = %v; want error: %t", pid, port, err, c.wantErr)
			}
			for _, s := range c.wraps {
				if !errors.Is(err, s) {
					t.Errorf("WaitPortOwned error %v does not wrap %q", err, s)
				}
			}
			for _, s := range c.notWraps {
				if errors.Is(err, s) {
					t.Errorf("WaitPortOwned error %v wraps %q; want it not to", err, s)
				}
			}
			if c.errHas != "" && (err == nil || !strings.Contains(err.Error(), c.errHas)) {
				t.Errorf("WaitPortOwned error %v; want one containing %q", err, c.errHas)
			}
			if n := calls.Load(); (n > 0) != c.readyCalled {
				t.Errorf("ready called %d time(s); want called: %t", n, c.readyCalled)
			}
		})
	}
}

// TestLoopbackPortHolder pins that only a listener a connection to
// 127.0.0.1:port reaches has a holder: the pid's own listener elsewhere
// does not make it the holder.
func TestLoopbackPortHolder(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(t *testing.T) (pid, port int)
		want  PortHolder
	}{
		{"pid listens on 127.0.0.1", func(t *testing.T) (int, int) {
			return os.Getpid(), listenLoopback(t, "tcp", "127.0.0.1:0")
		}, PortHeldByProcess},
		{"another process listens on 127.0.0.1", func(t *testing.T) (int, int) {
			return startSleeper(t), listenLoopback(t, "tcp", "127.0.0.1:0")
		}, PortHeldByOther},
		{"another process listens on the IPv4 wildcard", func(t *testing.T) (int, int) {
			return startSleeper(t), listenLoopback(t, "tcp4", "0.0.0.0:0")
		}, PortHeldByOther},
		{"another process listens on 127.0.0.2 only", func(t *testing.T) (int, int) {
			return startSleeper(t), listenOn127002Only(t)
		}, PortHeldByNone},
		{"pid listens on 127.0.0.2 only", func(t *testing.T) (int, int) {
			return os.Getpid(), listenOn127002Only(t)
		}, PortHeldByNone},
		{"port bound without listening", func(t *testing.T) (int, int) {
			return startSleeper(t), ReserveClosedPort(t)
		}, PortHeldByNone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			pid, port := c.setup(t)
			got, err := LoopbackPortHolder(pid, port)
			if err != nil || got != c.want {
				t.Errorf("LoopbackPortHolder(pid %d, port %d) = %s, %v; want %s", pid, port, got, err, c.want)
			}
		})
	}
}

// TestServePortLost pins which failed readiness waits count as serve
// losing its port: serve's output reports its own port's bind refused as
// in use, whether serve had exited by the deadline or was still running
// then (a loaded host can stretch serve's teardown after the refusal
// past the deadline, and a socket bound without listening shows as no
// listener in the socket-table read, so the wait's error names no
// holder), or another process held the port at the deadline while serve
// still ran. Once serve has exited only its output counts, never
// ErrPortLost or another holder in the error. The bind line is serve's
// startup-failure line around a real refused net.Listen error; the
// bound-without-listening cases of
// TestStartServe_PortTakenByAnotherProcess match serve's actual output.
func TestServePortLost(t *testing.T) {
	t.Parallel()
	held := listenLoopback(t, "tcp", "127.0.0.1:0")
	addr := fmt.Sprintf("127.0.0.1:%d", held)
	_, listenErr := net.Listen("tcp", addr)
	if !errors.Is(listenErr, syscall.EADDRINUSE) {
		t.Fatalf("second listen on %s: %v; want EADDRINUSE", addr, listenErr)
	}
	bindLine := func(port int, cause error) string {
		return fmt.Sprintf("recall: serve.Host: startup: mcp: mcp: bind 127.0.0.1:%d: %v", port, cause)
	}
	inUse := bindLine(held, listenErr)
	exited := fmt.Errorf("pid 1: %w", ErrProcessExited)
	// WaitPortOwned's error for a pid that exited while another process
	// held its port.
	exitedOtherHolds := fmt.Errorf("pid 1: %w (%s holds %s)", ErrProcessExited, PortHeldByOther, addr)
	exitedAndLost := fmt.Errorf("pid 1: %w: %w", ErrProcessExited, ErrPortLost)
	// WaitPortOwned's error for a pid still running at the deadline with
	// nothing listening on its port: it wraps neither sentinel.
	timedOut := fmt.Errorf("pid 1 not ready on %s within 15s (port held by %s)", addr, PortHeldByNone)
	const otherRefusal = "refused: invalid configuration\n"
	cases := []struct {
		name   string
		err    error
		output string
		port   int
		want   bool
	}{
		{"exited after its bind was refused as in use", exited, "starting\n" + inUse + "\n", held, true},
		{"another process held the port at the deadline", fmt.Errorf("not ready: %w", ErrPortLost), "", held, true},
		// held/10 is held's decimal prefix: port 4600 against a refused 46007.
		{"exited after a refused bind of a longer port with its digits as prefix", exited, inUse, held / 10, false},
		{"exited after its bind failed otherwise", exited, bindLine(held, syscall.EACCES), held, false},
		{"exited without a bind error", exited, otherRefusal, held, false},
		{"exited without a bind error while another process held the port", exitedOtherHolds, otherRefusal, held, false},
		{"exited without a bind error, error wrapping ErrPortLost too", exitedAndLost, otherRefusal, held, false},
		// Serve still tearing down after its refused bind at the deadline,
		// against a socket bound without listening.
		{"timed out with a refused bind in its output", timedOut, "starting\n" + inUse + "\n", held, true},
		{"timed out after a refused bind of a longer port with its digits as prefix", timedOut, inUse, held / 10, false},
		{"timed out after its bind failed otherwise", timedOut, bindLine(held, syscall.EACCES), held, false},
		{"timed out without a bind error", timedOut, otherRefusal, held, false},
		{"no failure, with a refused bind in its output", nil, inUse, held, false},
	}
	for _, c := range cases {
		if got := ServePortLost(c.err, c.output, c.port); got != c.want {
			t.Errorf("%s: ServePortLost(%v, %q, %d) = %t; want %t", c.name, c.err, c.output, c.port, got, c.want)
		}
	}
}

// An inaccessible stat, including a PID missing only from proc, must never
// masquerade as an exited child. Cover every liveness read in readiness.
func TestWaitPortOwned_ProcReadFailure(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{os.ErrPermission, os.ErrNotExist, errors.New("malformed stat")} {
		for _, at := range []string{"before probe", "after probe", "at deadline"} {
			t.Run(cause.Error()+"/"+at, func(t *testing.T) {
				t.Parallel()
				pid := startSleeper(t)
				port := ReserveClosedPort(t)
				readErr := &os.PathError{Op: "read", Path: fmt.Sprintf("/proc/%d/stat", pid), Err: cause}
				reads, probes := 0, 0
				err := waitPortOwned(pid, port, 0, func() bool { probes++; return true }, func(int) (ProcStat, error) {
					reads++
					if at == "before probe" || reads > 1 {
						return ProcStat{}, readErr
					}
					return ProcStat{State: 'S'}, nil
				}, func(int, int) (PortHolder, error) {
					if at == "after probe" {
						return PortHeldByProcess, nil
					}
					return PortHeldByNone, nil
				})
				if !errors.Is(err, cause) || errors.Is(err, ErrProcessExited) || errors.Is(err, ErrPortLost) || !strings.Contains(err.Error(), "read process state") {
					t.Fatalf("readiness error = %v; want process-state read failure wrapping %v only", err, cause)
				}
				wantProbes := 0
				if at == "after probe" {
					wantProbes = 1
				}
				if probes != wantProbes {
					t.Fatalf("probes = %d, want %d", probes, wantProbes)
				}
			})
		}
	}
}

func TestWaitPortOwned_ConfirmedExit(t *testing.T) {
	t.Parallel()
	for _, state := range []byte{'Z', 'X', 0} {
		t.Run(fmt.Sprintf("state %d", state), func(t *testing.T) {
			t.Parallel()
			pid := startExited(t, true)
			err := waitPortOwned(pid, ReserveClosedPort(t), longPortWait, func() bool {
				t.Error("probed an exited child")
				return true
			}, func(int) (ProcStat, error) {
				if state == 0 {
					return ProcStat{}, os.ErrNotExist
				}
				return ProcStat{State: state}, nil
			}, func(int, int) (PortHolder, error) { return PortHeldByNone, nil })
			if !errors.Is(err, ErrProcessExited) || errors.Is(err, ErrPortLost) {
				t.Fatalf("readiness error = %v; want confirmed exit", err)
			}
		})
	}
}
