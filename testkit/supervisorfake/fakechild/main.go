// Command fakechild is the supervisor tests' fake child (SR-18.4). The
// testkit supervisor harness builds it once per test process into a
// stable build dir, links its path into the recall hook binary (which
// then launches it in place of `recall serve`) and points the config's
// embedder.binary and chunker.binary at it. It is never built into
// anything shipped.
//
// One launch:
//
//  1. parses its argv (supervisorfake.ParseArgs: role, --state-dir,
//     --mcp-port or --port, the sidecar model flags; anything else is
//     recorded and ignored) and installs its signal handlers;
//  2. writes its supervisorfake.Record (PID, start identity, argv,
//     environment) in its role's fake directory and prints
//     supervisorfake.StartLine to stdout;
//  3. reads supervisorfake.Behavior, writes OutputBytes of filler to
//     stdout, and with ExitOnStart exits with ExitCode now;
//  4. binds 127.0.0.1:<port> (when a port is given and NoListen is not
//     set), exiting ExitPortTaken if it cannot, and answers every HTTP
//     request: 200 while healthy (the embedder's InfoPath with its
//     --model-id, other paths with ResponseBody), 503 while unhealthy
//     (Behavior.Unhealthy, Behavior.ReadyAfter, the health command);
//  5. runs until a SIGTERM or SIGINT (exit 0, unless IgnoreSIGTERM), an
//     exit command from the harness, or MaxLifetime. Every signal it
//     catches is appended to its signal log first.
//
// The protocol (paths, types) lives in package supervisorfake.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

// caughtSignals are the signals a launch records. SIGKILL and SIGSTOP
// cannot be caught; a test sees a SIGKILL as the process being gone.
var caughtSignals = []os.Signal{
	syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGQUIT,
	syscall.SIGUSR1, syscall.SIGUSR2,
}

func main() {
	os.Exit(run())
}

func run() int {
	// Handlers first, so a signal sent the moment the record appears is
	// recorded rather than killing the process by default.
	sigCh := make(chan os.Signal, 16)
	signal.Notify(sigCh, caughtSignals...)

	args := os.Args[1:]
	parsed := supervisorfake.ParseArgs(args)
	role, port := parsed.Role, parsed.Port
	dir := parsed.Dir()
	if dir == "" {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: argv %q names no state directory or sidecar model\n", args)
		return supervisorfake.ExitUsage
	}
	pid := os.Getpid()
	if err := os.MkdirAll(supervisorfake.RunsDir(dir), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: %v\n", err)
		return supervisorfake.ExitSetup
	}
	identity, err := supervise.ProcessIdentity(pid)
	if err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: own identity: %v\n", err)
		return supervisorfake.ExitSetup
	}
	rec := supervisorfake.Record{
		PID:       pid,
		PPID:      os.Getppid(),
		Identity:  identity,
		Role:      role,
		Args:      args,
		Env:       os.Environ(),
		StateDir:  parsed.StateDir,
		Port:      port,
		ModelID:   parsed.ModelID,
		Model:     parsed.Model,
		StartedAt: time.Now().UTC(),
	}
	if err := writeJSONAtomic(supervisorfake.RecordPath(dir, pid), rec); err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: %v\n", err)
		return supervisorfake.ExitSetup
	}
	fmt.Println(supervisorfake.StartLine(role, pid))

	behavior, err := readBehavior(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: %v\n", err)
		return supervisorfake.ExitSetup
	}
	if err := writeFiller(behavior.OutputBytes); err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: filler output: %v\n", err)
		return supervisorfake.ExitSetup
	}
	if behavior.ExitOnStart {
		return behavior.ExitCode
	}

	if port > 0 && !behavior.NoListen {
		ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			fmt.Fprintf(os.Stderr, "recall supervisor fake: listen on port %d: %v\n", port, err)
			return supervisorfake.ExitPortTaken
		}
		h := &handler{dir: dir, pid: pid, role: role, modelID: parsed.ModelID, behavior: behavior, boundAt: time.Now()}
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
	}

	lifetime := time.NewTimer(supervisorfake.MaxLifetime)
	defer lifetime.Stop()
	poll := time.NewTicker(supervisorfake.CommandPollInterval)
	defer poll.Stop()
	for {
		select {
		case sig := <-sigCh:
			appendSignal(dir, pid, sig)
			if (sig == syscall.SIGTERM || sig == syscall.SIGINT) && !behavior.IgnoreSIGTERM {
				return 0
			}
		case <-poll.C:
			if code, ok := exitCommand(dir, pid); ok {
				return code
			}
		case <-lifetime.C:
			fmt.Fprintf(os.Stderr, "recall supervisor fake: pid %d outlived %s; exiting\n", pid, supervisorfake.MaxLifetime)
			return supervisorfake.ExitLifetime
		}
	}
}

// handler answers a listening launch's HTTP requests (see the package
// comment for the health rules).
type handler struct {
	dir      string
	pid      int
	role     string
	modelID  string
	behavior supervisorfake.Behavior
	boundAt  time.Time
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.healthy() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(supervisorfake.ResponseBody))
		return
	}
	if h.role == supervisorfake.RoleEmbedder && r.URL.Path == supervisorfake.InfoPath {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(supervisorfake.Info{ModelID: h.modelID})
		return
	}
	_, _ = w.Write([]byte(supervisorfake.ResponseBody))
}

// healthy applies the health command, else the behavior.
func (h *handler) healthy() bool {
	if data, err := os.ReadFile(supervisorfake.HealthCommandPath(h.dir, h.pid)); err == nil {
		switch strings.TrimSpace(string(data)) {
		case supervisorfake.HealthHealthy:
			return true
		case supervisorfake.HealthUnhealthy:
			return false
		}
	}
	if h.behavior.Unhealthy {
		return false
	}
	return time.Since(h.boundAt) >= h.behavior.ReadyAfter
}

// writeFiller writes at least n bytes of filler lines to stdout.
func writeFiller(n int64) error {
	if n <= 0 {
		return nil
	}
	line := []byte(supervisorfake.FillerLine)
	chunk := make([]byte, 0, 64*len(line))
	for len(chunk)+len(line) <= cap(chunk) {
		chunk = append(chunk, line...)
	}
	for written := int64(0); written < n; {
		w, err := os.Stdout.Write(chunk)
		written += int64(w)
		if err != nil {
			return err
		}
	}
	return nil
}

// readBehavior reads the behavior file; absent means the zero Behavior.
func readBehavior(dir string) (supervisorfake.Behavior, error) {
	var b supervisorfake.Behavior
	data, err := os.ReadFile(supervisorfake.BehaviorPath(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return b, nil
	}
	if err != nil {
		return b, err
	}
	if err := json.Unmarshal(data, &b); err != nil {
		return b, fmt.Errorf("behavior: %w", err)
	}
	return b, nil
}

// exitCommand reports a pending exit command and its status.
func exitCommand(dir string, pid int) (int, bool) {
	data, err := os.ReadFile(supervisorfake.ExitCommandPath(dir, pid))
	if err != nil {
		return 0, false
	}
	code, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		return 0, false // a half-visible command; read it on the next poll
	}
	return code, true
}

// appendSignal appends one signal line to the launch's signal log.
func appendSignal(dir string, pid int, sig os.Signal) {
	f, err := os.OpenFile(supervisorfake.SignalsPath(dir, pid), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: record signal %v: %v\n", sig, err)
		return
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, sig.String()); err != nil {
		fmt.Fprintf(os.Stderr, "recall supervisor fake: record signal %v: %v\n", sig, err)
	}
	_ = f.Sync()
}

// writeJSONAtomic writes v to path via a temporary file and a rename, so
// a reader never sees a partial record.
func writeJSONAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return nil
}
