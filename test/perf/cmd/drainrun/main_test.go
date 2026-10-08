package main

// Unit tests for the drainrun command's own exit codes: bad flags (2),
// help (0), a refusal passed through from the driver (1), and a signal
// (SIGHUP, SIGINT or SIGTERM) during the run tearing it down with exit
// 5. The verdict-to-exit mapping (0, 3, 4) is drainrun.ExitCode's and
// is tested with the driver library in test/perf/drainrun; the command
// cannot inject a free-space reading, so "pending: disk" is not
// reachable here without depending on the host's disk.
//
// The signal test runs this test binary as the command (driverModeEnv)
// and, as the recall binary the driver launches, as a stand-in test
// serve (TestMain recognises serve's arguments) that never opens its
// MCP port, so the run waits for readiness until signalled. Every
// signal goes to a PID this test started.
//
// Every production path is pinned to a test-owned directory; the
// production MCP port is passed only as a value to be refused.

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/test/perf/drainrun"
	"github.com/gabemahoney/recall/testkit"
)

// driverModeEnv, set to "1", makes this test binary run the command
// (run(os.Args[1:])) instead of the tests.
const driverModeEnv = "DRAINRUN_TEST_RUN_COMMAND"

// The files, next to the state directory, the stand-in serve writes
// once it handles signals and when it receives one.
const (
	standInServeReady  = "stand-in-serve-ready"
	standInServeMarker = "stand-in-serve-signal"
)

// standInServeLifetime bounds the stand-in serve if no one stops it.
const standInServeLifetime = 2 * time.Minute

func TestMain(m *testing.M) {
	if os.Getenv(driverModeEnv) == "1" {
		os.Exit(run(os.Args[1:]))
	}
	// The driver starts `<recall> --state-dir <dir> serve --mcp-port <port>`.
	if a := os.Args; len(a) == 6 && a[1] == "--state-dir" && a[3] == "serve" && a[4] == "--mcp-port" {
		standInServe(a[2])
	}
	os.Exit(m.Run())
}

// standInServe waits for SIGTERM (or SIGINT), records it next to the
// state directory, and exits 0. It never listens, so the driver keeps
// waiting for readiness.
func standInServe(stateDir string) {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	_ = os.WriteFile(filepath.Join(filepath.Dir(stateDir), standInServeReady), nil, 0o600)
	select {
	case s := <-sig:
		_ = os.WriteFile(filepath.Join(filepath.Dir(stateDir), standInServeMarker), []byte(s.String()+"\n"), 0o600)
		os.Exit(0)
	case <-time.After(standInServeLifetime):
		os.Exit(3)
	}
}

func TestRun_ExitCodes(t *testing.T) {
	testkit.PinProductionPaths(t)
	bin := filepath.Join(t.TempDir(), "recall-stand-in")
	if err := os.WriteFile(bin, []byte("not a program\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)
	stateDir := filepath.Join(t.TempDir(), "drain-state")
	required := []string{
		"-recall-bin", bin,
		"-state-dir", stateDir,
		"-tei-endpoint", tei.URL,
		"-llm-endpoint", llama.URL,
		"-embedding-model-id", tei.ModelID(),
		"-messages", "10",
		"-conversations", "2",
	}

	cases := []struct {
		name string
		args []string
		want int
	}{
		{"unknown flag", []string{"-no-such-flag"}, 2},
		{"malformed flag value", []string{"-mcp-port", "not-a-port"}, 2},
		{"unexpected argument", append(append([]string{}, required...), "-mcp-port", "1", "extra"), 2},
		{"help", []string{"-h"}, 0},
		{"missing required flags", nil, 1},
		{"production MCP port refused", append(append([]string{}, required...), "-mcp-port", strconv.Itoa(config.DefaultMCPPort)), 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := run(tc.args); got != tc.want {
				t.Fatalf("run(%q) = %d; want %d", tc.args, got, tc.want)
			}
			if _, err := os.Lstat(stateDir); !os.IsNotExist(err) {
				t.Fatalf("%s exists after the run (stat err %v); nothing may be created", stateDir, err)
			}
		})
	}
}

var servePIDLine = regexp.MustCompile(`drainrun: test serve started: pid (\d+),`)

// pidWatcher is the command's stderr: it keeps everything written and
// sends the test serve's PID once the driver reports it.
type pidWatcher struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	sent bool
	pid  chan int
}

func (w *pidWatcher) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Write(p)
	if !w.sent {
		if m := servePIDLine.FindSubmatch(w.buf.Bytes()); m != nil {
			n, _ := strconv.Atoi(string(m[1]))
			w.pid <- n
			w.sent = true
		}
	}
	return len(p), nil
}

func (w *pidWatcher) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestCommand_SignalTearsDownAndExits5(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("locate the test binary: %v", err)
	}
	for _, sig := range []syscall.Signal{syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			testkit.PinProductionPaths(t)
			tei := testkit.StartFakeTEIServer(t)
			llama := testkit.StartFakeLlamaServer(t)
			parent := t.TempDir()
			stateDir := filepath.Join(parent, "drain-state")
			// The driver subprocess binds the MCP port (its port-in-use
			// check) and launches the stand-in serve on it, so it comes
			// from the serve band.
			port, err := testkit.PickServePort()
			if err != nil {
				t.Fatalf("pick a serve port: %v", err)
			}
			const messages, conversations = 10, 2
			// The command reads the real free space; skip rather than
			// depend on a host below the floor.
			if d, err := drainrun.StatfsUsage(parent); err != nil {
				t.Fatalf("read free space on %s: %v", parent, err)
			} else if p := drainrun.CheckDisk(parent, d, messages, conversations); !p.OK {
				t.Skipf("host below the pre-flight requirement, the run would stop at pending: disk: %s", p.Line())
			}

			cmd := exec.Command(self,
				"-recall-bin", self,
				"-state-dir", stateDir,
				"-mcp-port", strconv.Itoa(port),
				"-tei-endpoint", tei.URL,
				"-llm-endpoint", llama.URL,
				"-embedding-model-id", tei.ModelID(),
				"-messages", strconv.Itoa(messages),
				"-conversations", strconv.Itoa(conversations),
				"-progress-every", "-1s",
			)
			cmd.Env = append(os.Environ(), driverModeEnv+"=1")
			var stdout bytes.Buffer
			stderr := &pidWatcher{pid: make(chan int, 1)}
			cmd.Stdout = &stdout
			cmd.Stderr = stderr
			if err := cmd.Start(); err != nil {
				t.Fatalf("start the command: %v", err)
			}
			done := make(chan struct{})
			var servePID int
			t.Cleanup(func() {
				// Safety net only: both PIDs are this test's own.
				select {
				case <-done:
				default:
					_ = cmd.Process.Kill()
					<-done
				}
				killStandInServe(t, servePID, self, stateDir)
			})

			waitErr := make(chan error, 1)
			go func() {
				waitErr <- cmd.Wait()
				close(done)
			}()

			// Wait until the driver reports the test serve's PID: the
			// state directory exists and the run waits for readiness.
			select {
			case servePID = <-stderr.pid:
			case err := <-waitErr:
				waitErr <- err
				t.Fatalf("the command ended before starting the test serve: %v\nstderr:\n%s", err, stderr.String())
			case <-time.After(time.Minute):
				t.Fatalf("no test serve PID reported within a minute")
			}
			if _, err := os.Stat(stateDir); err != nil {
				t.Fatalf("state directory %s not there while the run waits: %v", stateDir, err)
			}
			// Signal only once the stand-in serve handles SIGTERM, so the
			// marker shows what teardown sent it.
			for deadline := time.Now().Add(time.Minute); ; time.Sleep(10 * time.Millisecond) {
				if _, err := os.Stat(filepath.Join(parent, standInServeReady)); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the stand-in serve (pid %d) did not get ready within a minute", servePID)
				}
			}

			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatalf("send %s to the command (pid %d): %v", sig, cmd.Process.Pid, err)
			}
			var exitErr error
			select {
			case exitErr = <-waitErr:
			case <-time.After(time.Minute):
				t.Fatalf("the command did not exit within a minute of %s", sig)
			}
			var ee *exec.ExitError
			if !errors.As(exitErr, &ee) || ee.ExitCode() != drainrun.ExitInterrupted {
				t.Fatalf("command exit after %s: %v; want status %d\nstdout:\n%s\nstderr:\n%s",
					sig, exitErr, drainrun.ExitInterrupted, stdout.String(), stderr.String())
			}
			out := stdout.String()
			if !strings.HasPrefix(out, "verdict: interrupted\n") || !strings.Contains(out, "state_dir_removed: true\n") {
				t.Errorf("summary after %s:\n%s", sig, out)
			}
			if _, err := os.Lstat(stateDir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("state directory %s left after %s (lstat err %v)", stateDir, sig, err)
			}
			if b, err := os.ReadFile(filepath.Join(parent, standInServeMarker)); err != nil || strings.TrimSpace(string(b)) != syscall.SIGTERM.String() {
				t.Errorf("the test serve was not stopped with SIGTERM (marker %q, err %v)", b, err)
			}
			if err := syscall.Kill(servePID, 0); !errors.Is(err, syscall.ESRCH) {
				t.Errorf("test serve pid %d still alive after the command exited (kill 0: %v)", servePID, err)
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 2 {
				t.Errorf("parent holds %d entries (err %v); want only the stand-in serve's two markers", len(entries), err)
			}
		})
	}
}

// killStandInServe SIGKILLs pid only when it is still this test's
// stand-in serve: its command line is this test binary on stateDir.
func killStandInServe(t *testing.T, pid int, self, stateDir string) {
	t.Helper()
	if pid <= 0 {
		return
	}
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return
	}
	args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
	if len(args) < 3 || args[0] != self || args[2] != stateDir {
		return
	}
	t.Errorf("stand-in serve pid %d outlived the command; killing it", pid)
	_ = syscall.Kill(pid, syscall.SIGKILL)
}
