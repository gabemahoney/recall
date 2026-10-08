package drainrun

// Unit tests for the test serve's readiness wait (testServe.waitReady,
// serve.go): it probes the MCP port only while the test serve held it at
// the last read, counts an answer only if the test serve still holds the
// port after it, and fails closed, sending nothing, where the socket
// tables cannot be read (b.wi1). The test serve here is a stand-in
// process (sleep, or this test process), never recall; the end-to-end
// drain is test/acceptance's drain-tooling smoke test.

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// Wait budgets for waitReady cases: shortReadyWait for cases that end
// at the deadline, longReadyWait for cases that must end before it.
const (
	shortReadyWait = 300 * time.Millisecond
	longReadyWait  = 30 * time.Second
)

// sleepingServe starts a stand-in test serve that holds no socket and
// runs until the test ends.
func sleepingServe(t *testing.T) *testServe {
	t.Helper()
	cmd := exec.Command("sleep", "300")
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	s := &testServe{cmd: cmd, exited: make(chan struct{})}
	go func() {
		s.waitErr = cmd.Wait()
		close(s.exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-s.exited
	})
	return s
}

// thisProcessServe is a stand-in test serve that is this test process,
// so a listener the test opens is the test serve's. It never exits.
func thisProcessServe(t *testing.T) *testServe {
	t.Helper()
	p, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("find this process: %v", err)
	}
	return &testServe{cmd: &exec.Cmd{Process: p}, exited: make(chan struct{})}
}

// countingServer is an HTTP listener on 127.0.0.1 that counts the
// requests it answers.
func countingServer(t *testing.T) (port int, requests func() int64) {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().(*net.TCPAddr).Port, n.Load
}

// releasingServer is an HTTP listener on 127.0.0.1 whose first request
// closes the listener before it is answered with 200, so the port is
// released while that probe runs. It counts the requests it answers.
func releasingServer(t *testing.T) (port int, requests func() int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	var n atomic.Int64
	var release sync.Once
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		release.Do(func() { _ = l.Close() })
		n.Add(1)
		w.WriteHeader(http.StatusOK)
	})}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return l.Addr().(*net.TCPAddr).Port, n.Load
}

func TestWaitReady_CountsOnlyTheTestServesAnswer(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// setup returns the test serve, its MCP port and how many requests
		// reached the listener on that port.
		setup   func(t *testing.T) (*testServe, int, func() int64)
		timeout time.Duration
		// wantErr is a substring of the error; empty means ready.
		wantErr string
		// wantRequests: the listener on the port was probed.
		wantRequests bool
	}{
		{
			name: "the test serve holds the port and answers",
			setup: func(t *testing.T) (*testServe, int, func() int64) {
				port, requests := countingServer(t)
				return thisProcessServe(t), port, requests
			},
			timeout: longReadyWait, wantRequests: true,
		},
		{
			name: "another process holds the port and answers",
			setup: func(t *testing.T) (*testServe, int, func() int64) {
				port, requests := countingServer(t)
				return sleepingServe(t), port, requests
			},
			timeout: shortReadyWait, wantErr: "another process holds the port",
		},
		{
			// The test serve really holds a listener that answers, but the
			// socket-table read fails, as it does without /proc: the port
			// is never probed and the wait fails saying why.
			name: "the socket tables cannot be read",
			setup: func(t *testing.T) (*testServe, int, func() int64) {
				port, requests := countingServer(t)
				s := thisProcessServe(t)
				s.readLoopbackListeners = func(int) ([]supervise.PortListener, error) {
					return nil, errors.New("no socket tables here")
				}
				return s, port, requests
			},
			timeout: shortReadyWait, wantErr: "could not read the socket tables",
		},
		{
			// The test serve's answer came from a socket it no longer holds
			// once the answer is back, so it does not count.
			name: "the test serve releases the port while the probe runs",
			setup: func(t *testing.T) (*testServe, int, func() int64) {
				port, requests := releasingServer(t)
				return thisProcessServe(t), port, requests
			},
			timeout: shortReadyWait, wantErr: "did not come up", wantRequests: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s, port, requests := c.setup(t)
			err := s.waitReady(context.Background(), port, c.timeout)
			switch {
			case c.wantErr == "" && err != nil:
				t.Errorf("waitReady(port %d) = %v; want ready", port, err)
			case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
				t.Errorf("waitReady(port %d) = %v; want an error containing %q", port, err, c.wantErr)
			}
			if n := requests(); (n > 0) != c.wantRequests {
				t.Errorf("the listener on port %d got %d request(s); want probed: %t", port, n, c.wantRequests)
			}
		})
	}
}
