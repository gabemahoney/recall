package supervise

// Launching, watching and stopping one supervised child.
//
// A launched child runs in its own process group (so a stop reaches any
// process it spawned, and a terminal's signals to the supervisor do not
// reach it directly). Its stdin is /dev/null and its stdout and stderr are
// its own log file in log_dir (OpenChildLog), never the supervisor's
// terminal. It is not tied to the supervisor's life: when the supervisor
// dies, the child keeps running and the next supervisor adopts it.
//
// Readiness: a child is ready once it is alive, it (or its process group)
// owns the listening socket a connection to 127.0.0.1:<port> reaches
// (childOwnsLoopbackListener, portowner.go — only listeners bound to
// 127.0.0.1 or a wildcard address count), and that port answers ReadinessProbe — any
// HTTP response to GET / (serve's MCP Streamable HTTP surface answers
// every request). An answer from a listener the child does not own — a
// foreign process holding the port, which makes the child's own bind
// fail — never makes the child ready, and the foreign holder is never
// signalled. The supervisor polls every ReadinessPollInterval until the
// child is ready or exits.
//
// Stopping: SIGTERM to the child's process group, then SIGKILL to the
// group if it has not exited after the stop grace (DefaultStopGrace).
// Only processes the supervisor started are ever signalled: its own
// direct children, or an adopted child whose recorded PID still has the
// recorded start identity.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// Child supervision timing.
const (
	// ReadinessPollInterval is how often a waiting child's port is
	// probed.
	ReadinessPollInterval = 250 * time.Millisecond

	// readinessProbeTimeout bounds one readiness probe.
	readinessProbeTimeout = time.Second

	// AdoptedPollInterval is how often an adopted child's liveness is
	// checked (the supervisor is not its parent, so it cannot wait for
	// it).
	AdoptedPollInterval = time.Second

	// killWait bounds the wait for a child to disappear after SIGKILL.
	killWait = 10 * time.Second

	// probeHost is the loopback host readiness probes dial.
	probeHost = "127.0.0.1"
)

// ServeArgs returns serve's argv after the program name, from the
// supervisor config: serve --state-dir <serve.state_dir> --mcp-port
// <serve.mcp_port>.
func ServeArgs(cfg config.SupervisorConfig) []string {
	return []string{"serve", "--state-dir", cfg.Serve.StateDir, "--mcp-port", strconv.Itoa(cfg.Serve.MCPPort)}
}

// childSpec says how to launch one child.
type childSpec struct {
	name    string
	args    []string // argv after the program name
	env     []string // the complete environment
	port    int      // readiness port
	logPath string
}

// serveSpec builds serve's spec from the config and the supervisor's
// environment lookup.
func serveSpec(cfg config.SupervisorConfig, lookup func(string) (string, bool)) childSpec {
	return childSpec{
		name:    ChildServe,
		args:    ServeArgs(cfg),
		env:     ServeEnvironment(lookup),
		port:    cfg.Serve.MCPPort,
		logPath: filepath.Join(cfg.LogDir, LogFileName(LogWriterServe)),
	}
}

// proc is one child process the supervisor watches, launched or adopted.
type proc struct {
	pid      int
	identity string
	adopted  bool
	cmd      *exec.Cmd // nil when adopted

	done   chan struct{} // closed once the exit is observed
	status ExitStatus    // valid after done is closed
}

// exited reports whether the process's exit has been observed.
func (p *proc) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// launchChild starts spec's process with exe. Output goes to the child's
// log; when the log cannot be opened the child's output is discarded and
// logErr is returned beside the started process, so a log failure never
// blocks a child.
func launchChild(exe string, spec childSpec) (p *proc, logErr error, err error) {
	var out *os.File
	out, logErr = OpenChildLog(spec.logPath)
	if logErr != nil {
		out = nil // exec.Cmd connects a nil Stdout/Stderr to /dev/null
	}
	cmd := exec.Command(exe, spec.args...)
	cmd.Env = append([]string{}, spec.env...) // non-nil: an empty slice means an empty environment
	cmd.Dir = "/"
	if out != nil {
		cmd.Stdout, cmd.Stderr = out, out
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	startErr := cmd.Start()
	if out != nil {
		_ = out.Close() // the child holds its own descriptor; the parent's copy is not needed
	}
	if startErr != nil {
		return nil, logErr, fmt.Errorf("launch %s: %w", spec.name, startErr)
	}
	p = &proc{pid: cmd.Process.Pid, cmd: cmd, done: make(chan struct{})}
	// An identity that cannot be read (the child already exited) leaves
	// the record unadoptable, which is the safe outcome.
	p.identity, _ = ProcessIdentity(p.pid)
	go func() {
		waitErr := cmd.Wait()
		p.status = exitStatusOf(cmd.ProcessState, waitErr)
		close(p.done)
	}()
	return p, logErr, nil
}

// adoptChild watches a recorded, identity-verified live process the
// supervisor is not the parent of, polling its liveness on clk until it
// disappears or its identity changes, or ctx is done.
func adoptChild(ctx context.Context, clk Clock, pid int, identity string) *proc {
	p := &proc{pid: pid, identity: identity, adopted: true, done: make(chan struct{})}
	go func() {
		for processMatches(pid, identity) {
			clk.Sleep(ctx, AdoptedPollInterval)
			if ctx.Err() != nil {
				return
			}
		}
		p.status = ExitStatus{Description: "exited while adopted (status unknown)"}
		close(p.done)
	}()
	return p
}

// exitStatusOf describes a waited-for process's end.
func exitStatusOf(ps *os.ProcessState, waitErr error) ExitStatus {
	if ps == nil {
		return ExitStatus{Description: fmt.Sprintf("wait failed: %v", waitErr)}
	}
	st := ExitStatus{Description: ps.String()}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		st.Signal = ws.Signal().String()
		return st
	}
	code := ps.ExitCode()
	st.Code = &code
	return st
}

// signal sends sig to p's process group (p leads it) if p has not
// exited, only after re-verifying p's PID against its start identity. A
// launched child whose identity could not be read is signalled alone,
// through its own process handle, which never reaches a reused PID; an
// adopted child without an identity is never signalled (it is never
// adopted in the first place).
func (p *proc) signal(sig syscall.Signal) error {
	if p.exited() {
		return nil
	}
	if p.identity != "" {
		_, err := signalVerified(p.pid, p.identity, sig, true)
		return err
	}
	if p.adopted || p.cmd == nil {
		return nil
	}
	if err := p.cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("signal %d: %w", p.pid, err)
	}
	return nil
}

// stop asks p to exit: SIGTERM, then SIGKILL after grace. It returns once
// the exit is observed (or killWait after SIGKILL) and reports whether
// SIGKILL was needed.
func (p *proc) stop(ctx context.Context, clk Clock, grace time.Duration) (killed bool, err error) {
	if err := p.signal(syscall.SIGTERM); err != nil {
		return false, err
	}
	if waitDone(ctx, clk, p.done, grace) {
		return false, nil
	}
	if err := p.signal(syscall.SIGKILL); err != nil {
		return true, err
	}
	if !waitDone(ctx, clk, p.done, killWait) {
		return true, fmt.Errorf("process %d still present %s after SIGKILL", p.pid, killWait)
	}
	return true, nil
}

// waitDone waits up to d on clk for done; it reports whether done closed.
func waitDone(ctx context.Context, clk Clock, done <-chan struct{}, d time.Duration) bool {
	t := clk.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C():
		return false
	case <-ctx.Done():
		return false
	}
}

// ReadinessProbe reports whether something answers HTTP on
// 127.0.0.1:port: any HTTP response to GET / counts. It says nothing about
// which process answered; childReady pairs it with port ownership.
func ReadinessProbe(ctx context.Context, port int) bool {
	ctx, cancel := context.WithTimeout(ctx, readinessProbeTimeout)
	defer cancel()
	url := "http://" + net.JoinHostPort(probeHost, strconv.Itoa(port)) + "/"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	// A Transport with no Proxy func never consults proxy variables.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close() // only the status line matters
	return true
}

// alive reports whether p is still running: its exit has not been
// observed and its PID still names the same process. A launched child
// whose identity could not be read is judged by its exit alone.
func (p *proc) alive() bool {
	if p.exited() {
		return false
	}
	if p.identity == "" && !p.adopted {
		return true
	}
	return processMatches(p.pid, p.identity)
}

// childReady reports whether p is ready on port: alive, owning the
// listener a probe of 127.0.0.1:port reaches, and that port answering
// HTTP. Ownership and liveness are checked again after the probe, so an
// answer from a listener p lost (or never had) in the meantime does not
// count.
func childReady(ctx context.Context, p *proc, port int) bool {
	if !p.alive() || !childOwnsLoopbackListener(p.pid, port) {
		return false
	}
	if !ReadinessProbe(ctx, port) {
		return false
	}
	return p.alive() && childOwnsLoopbackListener(p.pid, port)
}

// waitReady polls childReady on clk until p is ready (returning the clock
// time), or p exits or ctx is done (returning false).
func waitReady(ctx context.Context, clk Clock, p *proc, port int) (time.Time, bool) {
	for {
		if p.exited() || ctx.Err() != nil {
			return time.Time{}, false
		}
		if childReady(ctx, p, port) {
			return clk.Now(), true
		}
		t := clk.NewTimer(ReadinessPollInterval)
		select {
		case <-t.C():
		case <-p.done:
			t.Stop()
			return time.Time{}, false
		case <-ctx.Done():
			t.Stop()
			return time.Time{}, false
		}
	}
}
