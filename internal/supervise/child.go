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
// 127.0.0.1 or a wildcard address count), and that port answers its
// health check:
//
//   - serve: ReadinessProbe, any HTTP response to GET / (serve's MCP
//     Streamable HTTP surface answers every request);
//   - embedder: HealthProbe on EmbedderHealthPath (TEI's /info) answering
//     2xx;
//   - chunker: HealthProbe on ChunkerHealthPath (llama-server's /health)
//     answering 2xx (it answers 503 while the model loads).
//
// These are the endpoints serve's own probes use. An answer from a
// listener the child does not own — a foreign process holding the port,
// which makes the child's own bind fail — never makes the child ready,
// and the foreign holder is never signalled. The supervisor polls every
// ReadinessPollInterval until the child is ready or exits.
//
// Programs: serve is recall's own executable (or the test-build
// substitute, hook.go); the sidecars are the configured embedder.binary
// and chunker.binary. Both sidecars are always given their loopback host
// and their configured port explicitly (neither binary's own default
// port is the configured default), followed by the operator's args. The
// chunker's argv ends with the GPU layer count its chunker.device_mode
// sets (ChunkerGPULayersFlag), after the operator's args, so the
// supervisor's value is the one the chunker applies.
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

// Sidecar health paths: the endpoints serve's own probes use.
const (
	// EmbedderHealthPath is TEI's model-info endpoint.
	EmbedderHealthPath = "/info"

	// ChunkerHealthPath is llama-server's health endpoint.
	ChunkerHealthPath = "/health"
)

// Sidecar flags the supervisor passes.
const (
	// EmbedderModelIDFlag carries embedder.model_id, the hub model ID the
	// embedder loads and reports.
	EmbedderModelIDFlag = "--model-id"

	// EmbedderHubCacheFlag carries embedder.model, the recall-owned hub
	// cache root the embedder loads from.
	EmbedderHubCacheFlag = "--huggingface-hub-cache"

	// EmbedderHostFlag carries the embedder's bind address.
	EmbedderHostFlag = "--hostname"

	// ChunkerModelFlag carries chunker.model (for a split model its first
	// part, which the chunker loads with the rest; never merged).
	ChunkerModelFlag = "--model"

	// ChunkerHostFlag carries the chunker's bind address.
	ChunkerHostFlag = "--host"

	// SidecarPortFlag carries embedder.port or chunker.port.
	SidecarPortFlag = "--port"

	// ChunkerGPULayersFlag carries how many of the chunker model's layers
	// are offloaded to its GPU: ChunkerCPUGPULayers in cpu mode,
	// ChunkerAllGPULayers in a GPU mode (dedicated or shared).
	ChunkerGPULayersFlag = config.ChunkerGPULayersFlag

	// ChunkerCPUGPULayers offloads no layer: the chunker runs on the CPU.
	ChunkerCPUGPULayers = "0"

	// ChunkerAllGPULayers offloads every layer of any model the chunker
	// loads to its GPU.
	ChunkerAllGPULayers = "999"
)

// ServeArgs returns serve's argv after the program name, from the
// supervisor config: serve --state-dir <serve.state_dir> --mcp-port
// <serve.mcp_port>.
func ServeArgs(cfg config.SupervisorConfig) []string {
	return []string{"serve", "--state-dir", cfg.Serve.StateDir, "--mcp-port", strconv.Itoa(cfg.Serve.MCPPort)}
}

// EmbedderArgs returns the embedder's argv after the program name:
//
//	--model-id <embedder.model_id> --huggingface-hub-cache <embedder.model>
//	--hostname 127.0.0.1 --port <embedder.port> <embedder.args...>
func EmbedderArgs(cfg config.SupervisorConfig) []string {
	args := []string{
		EmbedderModelIDFlag, cfg.Embedder.ModelID,
		EmbedderHubCacheFlag, cfg.Embedder.Model,
		EmbedderHostFlag, probeHost,
		SidecarPortFlag, strconv.Itoa(cfg.Embedder.Port),
	}
	return append(args, cfg.Embedder.Args...)
}

// ChunkerArgs returns the chunker's argv after the program name:
//
//	--model <chunker.model> --host 127.0.0.1 --port <chunker.port>
//	<chunker.args...> --n-gpu-layers <0 | 999>
//
// The layer count is ChunkerAllGPULayers when chunker.device_mode is a GPU
// mode and ChunkerCPUGPULayers otherwise (cpu, the default).
func ChunkerArgs(cfg config.SupervisorConfig) []string {
	layers := ChunkerCPUGPULayers
	if cfg.Chunker.DeviceMode.OnGPU() {
		layers = ChunkerAllGPULayers
	}
	args := []string{
		ChunkerModelFlag, cfg.Chunker.Model,
		ChunkerHostFlag, probeHost,
		SidecarPortFlag, strconv.Itoa(cfg.Chunker.Port),
	}
	args = append(args, cfg.Chunker.Args...)
	return append(args, ChunkerGPULayersFlag, layers)
}

// childSpec says how to launch one child.
type childSpec struct {
	name    string
	program string   // absolute path of the executable
	args    []string // argv after the program name
	env     []string // the complete environment (the embedder's, and a GPU-mode chunker's, are rebuilt per launch)
	port    int      // readiness port
	logPath string

	// healthPath is the sidecar health endpoint answering 2xx when ready;
	// "" for serve (ReadinessProbe).
	healthPath string

	// sidecar marks a sidecar: its port is checked for an unknown holder
	// before every launch, and serve's start waits for its readiness.
	sidecar bool
}

// serveSpec builds serve's spec from the config, the executable to run
// (recall's own, or the test-build substitute) and the supervisor's
// environment lookup.
func serveSpec(cfg config.SupervisorConfig, exe string, lookup func(string) (string, bool)) childSpec {
	return childSpec{
		name:    ChildServe,
		program: exe,
		args:    ServeArgs(cfg),
		env:     ServeEnvironment(cfg, lookup),
		port:    cfg.Serve.MCPPort,
		logPath: filepath.Join(cfg.LogDir, LogFileName(LogWriterServe)),
	}
}

// embedderSpec builds the embedder's spec. Its environment depends on the
// device chosen at each launch, so the supervisor sets env per launch
// (EmbedderEnvironment); here it is the environment with no device.
func embedderSpec(cfg config.SupervisorConfig, lookup func(string) (string, bool)) childSpec {
	return childSpec{
		name:       ChildEmbedder,
		program:    cfg.Embedder.Binary,
		args:       EmbedderArgs(cfg),
		env:        EmbedderEnvironment(cfg, "", lookup),
		port:       cfg.Embedder.Port,
		logPath:    filepath.Join(cfg.LogDir, LogFileName(LogWriterEmbedder)),
		healthPath: EmbedderHealthPath,
		sidecar:    true,
	}
}

// chunkerSpec builds the chunker's spec. Its environment here is the cpu
// one, every CUDA device hidden; in a GPU mode the supervisor sets env per
// launch for the device chosen then (ChunkerEnvironment).
func chunkerSpec(cfg config.SupervisorConfig, lookup func(string) (string, bool)) childSpec {
	return childSpec{
		name:       ChildChunker,
		program:    cfg.Chunker.Binary,
		args:       ChunkerArgs(cfg),
		env:        ChunkerEnvironment(cfg, "", lookup),
		port:       cfg.Chunker.Port,
		logPath:    filepath.Join(cfg.LogDir, LogFileName(LogWriterChunker)),
		healthPath: ChunkerHealthPath,
		sidecar:    true,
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

// launchChild starts spec's process. Output goes to the child's log; when
// the log cannot be opened the child's output is discarded and logErr is
// returned beside the started process, so a log failure never blocks a
// child.
func launchChild(spec childSpec) (p *proc, logErr error, err error) {
	var out *os.File
	out, logErr = OpenChildLog(spec.logPath)
	if logErr != nil {
		out = nil // exec.Cmd connects a nil Stdout/Stderr to /dev/null
	}
	cmd := exec.Command(spec.program, spec.args...)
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

// HealthProbe reports whether GET http://127.0.0.1:<port><path> answers
// with a 2xx status. Like ReadinessProbe it says nothing about which
// process answered.
func HealthProbe(ctx context.Context, port int, path string) bool {
	ctx, cancel := context.WithTimeout(ctx, readinessProbeTimeout)
	defer cancel()
	url := "http://" + net.JoinHostPort(probeHost, strconv.Itoa(port)) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close() // only the status line matters
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

// probe runs spec's health check against its port.
func (spec childSpec) probe(ctx context.Context) bool {
	if spec.healthPath == "" {
		return ReadinessProbe(ctx, spec.port)
	}
	return HealthProbe(ctx, spec.port, spec.healthPath)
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

// childReady reports whether p is ready as spec's child: alive, owning
// the listener a probe of 127.0.0.1:<port> reaches, and that port
// answering spec's health check. Ownership and liveness are checked again
// after the probe, so an answer from a listener p lost (or never had) in
// the meantime does not count.
func childReady(ctx context.Context, p *proc, spec childSpec) bool {
	if !p.alive() || !childOwnsLoopbackListener(p.pid, spec.port) {
		return false
	}
	if !spec.probe(ctx) {
		return false
	}
	return p.alive() && childOwnsLoopbackListener(p.pid, spec.port)
}

// waitReady polls childReady on clk until p is ready (returning the clock
// time), or p exits or ctx is done (returning false).
func waitReady(ctx context.Context, clk Clock, p *proc, spec childSpec) (time.Time, bool) {
	for {
		if p.exited() || ctx.Err() != nil {
			return time.Time{}, false
		}
		if childReady(ctx, p, spec) {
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
