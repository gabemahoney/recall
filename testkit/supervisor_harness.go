package testkit

// Supervisor test harness: runs `recall supervise...` from the hook binary
// (supervisor_fakes.go), or an opt-in real recall, against test-owned
// directories. It waits for child state transitions, inspects the fake child's
// records and reaps every process it started or observed.
//
// Scope. One SupervisorHarness is one isolated supervisor installation:
//
//   - a supervisor config from WriteSupervisorConfig (the full variant by
//     default) with both sidecar binaries pointing at the fake child and
//     serve.mcp_port, embedder.port and chunker.port three distinct free
//     ports below the ephemeral range (WithSupervisorFreePorts,
//     PickSupervisorPort), so serve's state directory and log directory
//     are test-owned and the supervisor runs all three children as fakes:
//     healthy sidecars become ready at once and serve starts as soon as
//     both are;
//   - test-owned HOME, TMPDIR, XDG_CONFIG_HOME (the fixture),
//     XDG_STATE_HOME (so the control directory is test-owned),
//     XDG_DATA_HOME, XDG_CACHE_HOME and RECALL_STATE_DIR (so nothing
//     resolves the developer's real directories), and both sidecar
//     endpoints on ClosedSidecarEndpoint (ClosedSidecarEnv), so a `recall`
//     the hook binary runs never falls back to a production sidecar. Every
//     subprocess gets exactly this environment (Env) plus
//     WithSupervisorHarnessEnv entries; nothing is inherited from the test
//     process except PATH, with systemctl shadowed by an unavailable-manager
//     stand-in (RespawnLoopKit replaces it with its owned client);
//   - a sidecar check at every launch of the hook binary: its final
//     environment must pass CheckSidecarEnv, and the supervisor config it
//     names must give serve endpoints that pass it too
//     (checkSupervisedSidecarEnv: the supervisor builds serve's endpoints
//     from embedder.port and chunker.port, which the harness picks free),
//     or the launch fails the test before anything starts;
//   - the `nvidia-smi -L` stand-in (supervisor_fakes.go) as the hook
//     binary's device-listing program, with its control directory
//     (NvidiaSMIDir, supervisorfake.NvidiaSMIDirEnvVar in Env) test-owned:
//     it serves supervisorfake.ListingDefault, which names the config
//     fixture's devices, until SetDeviceListing (or
//     WithSupervisorHarnessDeviceListing) picks another listing, and logs
//     every run (NvidiaSMICalls).
//
// Process tracking in default fake mode. Every process the harness starts (supervisors, CLI
// runs, foreign fakes) is its direct child, recorded at launch and tied
// to the test process's life (Pdeathsig). Supervised fakes are the
// supervisor's children, not the harness's; the harness finds them
// through the fake's own records (one fake directory per child:
// FakeDirOf) and the supervisor's state, both of which carry the start
// identity. Cleanup (registered by
// NewSupervisorHarness, so it runs before the test's temp dirs are
// removed, including on failure) SIGKILLs the harness's direct children,
// then every recorded fake still alive with its recorded identity, and
// waits until each is gone; Reap does the same at once, for a harness a
// test abandons early. Nothing is ever signalled by name or pattern.
//
// Per-child access: the methods named ...Of take a child name
// (supervise.ChildServe, ChildEmbedder, ChildChunker); the older methods
// without it (FakeRecords, KillFake, SetFakeBehavior, ...) are serve's.
//
// Extending: add methods; keep the environment and cleanup contract
// above.
// WithSupervisorHarnessRealServe omits all fake builds and uses the real
// supervisor's durable child identities instead of fake records. It restricts
// PATH to an empty test directory and gracefully stops the supervisor before
// the identity-aware cleanup sweep. An independent subreaper holds a lifetime
// pipe, so an abrupt test exit also kills and reaps unrecorded real children.
// StartSupervisedServe returns only the resident's connection metadata, with
// no second serve or cleanup owner.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

// SupervisorFakeBehavior and SupervisorFakeRecord are the fake child's
// protocol types (package supervisorfake).
type (
	SupervisorFakeBehavior = supervisorfake.Behavior
	SupervisorFakeRecord   = supervisorfake.Record
)

// Harness timing.
const (
	// supervisorHarnessPoll is how often waits re-check.
	supervisorHarnessPoll = 50 * time.Millisecond

	// supervisorReapWait is a backstop on a wait for a killed process to
	// go, far beyond what that takes on a loaded host (a SIGKILLed process
	// can take a while to exit while another of its threads finishes a
	// write to slow storage).
	supervisorReapWait = time.Minute

	// supervisorReapQuietPasses is how many consecutive cleanup scans must
	// find no live fake before cleanup stops scanning: a fake the
	// supervisor launched just before it was killed may not have written
	// its record yet.
	//
	// This scan count is exempt from the rule that a wait polls an
	// observable condition under a wall-clock deadline: the sweep is
	// best-effort cleanup, no assertion depends on it (a fake it misses is
	// never in reap's killed set), and nothing observable signals "no more
	// fakes", so a wall-clock quiet period would be just as much a guess.
	// A fake the sweep misses exits on its own after
	// supervisorfake.MaxLifetime.
	supervisorReapQuietPasses = 3

	// supervisorReapScanInterval separates cleanup scans.
	supervisorReapScanInterval = 100 * time.Millisecond

	// supervisorRecordWait bounds the wait for a fake's record.
	supervisorRecordWait = 10 * time.Second
)

// Directory names inside a harness's root.
const (
	supervisorHarnessHomeName       = "home"
	supervisorHarnessTmpName        = "tmp"
	supervisorHarnessStateHomeName  = "state-home"
	supervisorHarnessDataHomeName   = "data-home"
	supervisorHarnessCacheHomeName  = "cache-home"
	supervisorHarnessDefaultStateNm = "default-state"
	supervisorHarnessForeignPrefix  = "foreign-"
	supervisorHarnessNvidiaSMIName  = "fake-nvidia-smi"
	xdgDataHomeEnvVar               = "XDG_DATA_HOME"
	xdgCacheHomeEnvVar              = "XDG_CACHE_HOME"
)

// SupervisorHarness is one isolated supervisor installation. Fields are
// read-only after NewSupervisorHarness.
type SupervisorHarness struct {
	tb   testing.TB
	Bins SupervisorFakeBinaries

	// Root is the harness's test-owned root.
	Root string

	// Port is serve.mcp_port; EmbedderPort and ChunkerPort are
	// embedder.port and chunker.port (all PickSupervisorPort, distinct; 0
	// for a refused variant that writes none).
	Port, EmbedderPort, ChunkerPort int

	// Config is the supervisor config fixture in use (BreakConfig
	// replaces it). ConfigRoot is the fixture's own root (the parent of
	// its config home), where its state and log directories are spelled.
	Config     SupervisorConfigFixture
	ConfigRoot string

	// Test-owned directories the environment points at. Home and TmpDir
	// exist; the others are created only by what runs.
	Home, TmpDir, StateHome, DataHome, CacheHome, DefaultStateDir string

	// ControlDir is the supervisor control directory under StateHome.
	ControlDir string

	// StateDir and LogDir are serve's state directory and the log
	// directory the config names ("" for a variant that names none, or
	// leaves it to the default state directory).
	StateDir, LogDir string

	// NvidiaSMIDir is the nvidia-smi stand-in's control directory.
	NvidiaSMIDir string

	// FakeDir is the supervised serve fake's directory below StateDir.
	// EmbedderFakeDir and ChunkerFakeDir are the sidecar fakes'
	// directories beside their models ("" when the config names none).
	FakeDir, EmbedderFakeDir, ChunkerFakeDir string

	mu        sync.Mutex
	env       []string
	procs     []*SupervisorProcess
	foreign   []*ForeignFake
	observed  map[int]string // supervised child pid -> identity, for cleanup
	binary    string
	realServe bool
}

// SupervisorHarnessOption adjusts NewSupervisorHarness.
type SupervisorHarnessOption func(*supervisorHarnessOptions)

type supervisorHarnessOptions struct {
	variant        SupervisorConfigVariant
	env            []string
	behaviors      map[string]SupervisorFakeBehavior
	readinessBound time.Duration
	listing        supervisorfake.DeviceListing
	configOpts     []SupervisorConfigOption
	realServe      bool
}

// WithSupervisorHarnessRealServe uses EnsureRecallBinary without building any
// fake or sidecar binary. It requires the sidecar-free ServeOnly variant and
// puts an empty, test-owned directory on PATH. The default remains fake serve
// with the nvidia-smi stand-in; real mode never installs that stand-in.
func WithSupervisorHarnessRealServe() SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.realServe = true }
}

// WithSupervisorHarnessConfig passes opts to WriteSupervisorConfig after
// the harness's own (the fake sidecar binary, the free ports), for
// example a chunker.device_mode (WithSupervisorChunkerDeviceMode).
func WithSupervisorHarnessConfig(opts ...SupervisorConfigOption) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.configOpts = append(o.configOpts, opts...) }
}

// WithSupervisorHarnessVariant writes variant v instead of the full
// variant (the fake sidecar binary and the free ports still apply).
func WithSupervisorHarnessVariant(v SupervisorConfigVariant) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.variant = v }
}

// WithSupervisorHarnessEnv appends "NAME=value" entries to every
// subprocess's environment; a later entry for a name replaces an earlier
// one.
func WithSupervisorHarnessEnv(kv ...string) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.env = append(o.env, kv...) }
}

// WithSupervisorHarnessFakeBehavior sets the supervised serve fake's
// behavior before anything starts (SetFakeBehavior).
func WithSupervisorHarnessFakeBehavior(b SupervisorFakeBehavior) SupervisorHarnessOption {
	return WithSupervisorHarnessChildBehavior(supervise.ChildServe, b)
}

// WithSupervisorHarnessChildBehavior sets child's fake behavior before
// anything starts (SetFakeBehaviorOf).
func WithSupervisorHarnessChildBehavior(child string, b SupervisorFakeBehavior) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) {
		if o.behaviors == nil {
			o.behaviors = map[string]SupervisorFakeBehavior{}
		}
		o.behaviors[child] = b
	}
}

// WithSupervisorHarnessReadinessBound writes readiness_bound d instead of
// the fixture's (SupervisorFixtureReadinessBound), for the cases where it
// must expire.
func WithSupervisorHarnessReadinessBound(d time.Duration) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.readinessBound = d }
}

// WithSupervisorHarnessDeviceListing makes the nvidia-smi stand-in serve
// listing l from the start (SetDeviceListing).
func WithSupervisorHarnessDeviceListing(l supervisorfake.DeviceListing) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.listing = l }
}

// NewSupervisorHarness builds the binaries (once per process), writes
// the config and lays out the test-owned directories. It starts nothing.
func NewSupervisorHarness(tb testing.TB, opts ...SupervisorHarnessOption) *SupervisorHarness {
	tb.Helper()
	o := supervisorHarnessOptions{variant: SupervisorVariantFull}
	for _, opt := range opts {
		opt(&o)
	}
	var bins SupervisorFakeBinaries
	var binary string
	var err error
	cfgOpts := []SupervisorConfigOption{WithSupervisorFreePorts()}
	if o.realServe {
		if o.variant != SupervisorVariantServeOnly {
			tb.Fatal("real supervised serve requires SupervisorVariantServeOnly")
		}
		binary, err = EnsureRecallBinary()
	} else {
		bins, err = EnsureSupervisorFakeBinaries()
		binary = bins.RecallHook
		cfgOpts = append(cfgOpts, WithSupervisorSidecarBinary(bins.FakeChild))
	}
	if err != nil {
		tb.Fatalf("testkit.NewSupervisorHarness: build recall: %v", err)
	}
	if o.readinessBound != 0 {
		cfgOpts = append(cfgOpts, WithSupervisorReadinessBound(o.readinessBound))
	}
	cfgOpts = append(cfgOpts, o.configOpts...)
	cfg := WriteSupervisorConfig(tb, o.variant, cfgOpts...)
	root := tb.TempDir()
	h := &SupervisorHarness{
		tb:              tb,
		Bins:            bins,
		Root:            root,
		Port:            cfg.MCPPort,
		EmbedderPort:    cfg.Embedder.Port,
		ChunkerPort:     cfg.Chunker.Port,
		Config:          cfg,
		ConfigRoot:      filepath.Dir(cfg.ConfigHome),
		Home:            filepath.Join(root, supervisorHarnessHomeName),
		TmpDir:          filepath.Join(root, supervisorHarnessTmpName),
		StateHome:       filepath.Join(root, supervisorHarnessStateHomeName),
		DataHome:        filepath.Join(root, supervisorHarnessDataHomeName),
		CacheHome:       filepath.Join(root, supervisorHarnessCacheHomeName),
		DefaultStateDir: filepath.Join(root, supervisorHarnessDefaultStateNm),
		NvidiaSMIDir:    filepath.Join(root, supervisorHarnessNvidiaSMIName),
		StateDir:        cfg.StateDir,
		LogDir:          cfg.LogDir,
		observed:        map[int]string{},
		binary:          binary,
		realServe:       o.realServe,
	}
	h.ControlDir = config.SupervisorControlDirIn(h.StateHome)
	if h.LogDir == "" && h.StateDir != "" {
		h.LogDir = filepath.Join(h.StateDir, config.DefaultSupervisorLogDirName)
	}
	if h.StateDir != "" {
		h.FakeDir = supervisorfake.Dir(h.StateDir)
	}
	if cfg.Embedder.Model != "" {
		h.EmbedderFakeDir = supervisorfake.SidecarDir(cfg.Embedder.Model, supervisorfake.RoleEmbedder)
	}
	if cfg.Chunker.Model != "" {
		h.ChunkerFakeDir = supervisorfake.SidecarDir(cfg.Chunker.Model, supervisorfake.RoleChunker)
	}
	for _, d := range []string{h.Home, h.TmpDir, h.NvidiaSMIDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			tb.Fatalf("testkit.NewSupervisorHarness: %v", err)
		}
	}
	h.env = []string{
		"HOME=" + h.Home,
		"PATH=" + UnavailableSystemdPath(tb, os.Getenv("PATH")),
		"TMPDIR=" + h.TmpDir,
		recallCompileCacheEnv(),
		cfg.Env(),
		config.StateHomeEnvVar + "=" + h.StateHome,
		xdgDataHomeEnvVar + "=" + h.DataHome,
		xdgCacheHomeEnvVar + "=" + h.CacheHome,
		config.StateDirEnvVar + "=" + h.DefaultStateDir,
		supervisorfake.NvidiaSMIDirEnvVar + "=" + h.NvidiaSMIDir,
	}
	h.env = append(h.env, ClosedSidecarEnv()...)
	for _, kv := range o.env {
		h.setEnv(kv)
	}
	if o.realServe {
		emptyPath := filepath.Join(root, "empty-bin")
		if err := os.Mkdir(emptyPath, 0o755); err != nil {
			tb.Fatal(err)
		}
		h.setEnv("PATH=" + emptyPath)
	}
	// Registered after every temp dir above, so it runs before they are
	// removed.
	tb.Cleanup(h.reap)
	for child, b := range o.behaviors {
		h.SetFakeBehaviorOf(child, b)
	}
	if o.listing != "" {
		h.SetDeviceListing(o.listing)
	}
	return h
}

// SetDeviceListing makes every later nvidia-smi stand-in run serve
// listing l (a supervisorfake Listing* name).
func (h *SupervisorHarness) SetDeviceListing(l supervisorfake.DeviceListing) {
	h.tb.Helper()
	if _, ok := supervisorfake.NvidiaSMIOutputOf(l); !ok {
		h.tb.Fatalf("testkit.SupervisorHarness.SetDeviceListing: unknown listing %q", l)
	}
	if err := WriteFileAtomic(supervisorfake.NvidiaSMIListingPath(h.NvidiaSMIDir), []byte(l), 0o644); err != nil {
		h.tb.Fatalf("set the nvidia-smi stand-in's listing: %v", err)
	}
}

// NvidiaSMICalls returns every nvidia-smi stand-in run under this
// harness's environment so far, in order.
func (h *SupervisorHarness) NvidiaSMICalls() []supervisorfake.NvidiaSMICall {
	h.tb.Helper()
	data, err := os.ReadFile(supervisorfake.NvidiaSMICallsPath(h.NvidiaSMIDir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		h.tb.Fatalf("read the nvidia-smi stand-in's runs: %v", err)
	}
	var calls []supervisorfake.NvidiaSMICall
	for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if line == "" {
			continue
		}
		var c supervisorfake.NvidiaSMICall
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			h.tb.Fatalf("nvidia-smi stand-in run %q: %v", line, err)
		}
		calls = append(calls, c)
	}
	return calls
}

// WaitNvidiaSMICalls waits until the stand-in has run at least n times
// and returns the runs; it fails the test after timeout.
func (h *SupervisorHarness) WaitNvidiaSMICalls(n int, timeout time.Duration) []supervisorfake.NvidiaSMICall {
	h.tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		calls := h.NvidiaSMICalls()
		if len(calls) >= n {
			return calls
		}
		if !time.Now().Before(deadline) {
			h.tb.Fatalf("nvidia-smi stand-in ran %d times within %s; want at least %d\nsupervisor log:\n%s", len(calls), timeout, n, h.SupervisorLog())
		}
		time.Sleep(supervisorHarnessPoll)
	}
}

// setEnv sets one "NAME=value" entry, replacing an earlier one.
func (h *SupervisorHarness) setEnv(kv string) {
	name, _, _ := strings.Cut(kv, "=")
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.env[:0]
	for _, e := range h.env {
		if n, _, _ := strings.Cut(e, "="); n != name {
			out = append(out, e)
		}
	}
	h.env = append(out, kv)
}

// Env returns a copy of every subprocess's environment.
func (h *SupervisorHarness) Env() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.env...)
}

// LookupEnv reads name from the subprocesses' environment, as
// os.LookupEnv would inside them.
func (h *SupervisorHarness) LookupEnv(name string) (string, bool) {
	for _, e := range h.Env() {
		if n, v, _ := strings.Cut(e, "="); n == name {
			return v, true
		}
	}
	return "", false
}

// BreakConfig replaces the config with refused variant v for every later
// subprocess (for example to show `supervise stop` needs no valid
// config). StateDir, LogDir and FakeDir keep naming the original
// fixture's directories. An accepted variant fails the test: its own
// state directory would be outside the harness's cleanup.
func (h *SupervisorHarness) BreakConfig(v SupervisorConfigVariant) {
	h.tb.Helper()
	refused := false
	for _, c := range SupervisorConfigRefusalCases {
		refused = refused || c.Variant == v
	}
	if !refused {
		h.tb.Fatalf("testkit.SupervisorHarness.BreakConfig(%s): not a refused variant", v)
	}
	cfg := WriteSupervisorConfig(h.tb, v, WithSupervisorMCPPort(h.Port),
		WithSupervisorSidecarPorts(h.EmbedderPort, h.ChunkerPort), WithSupervisorSidecarBinary(h.Bins.FakeChild))
	h.mu.Lock()
	h.Config = cfg
	h.mu.Unlock()
	h.setEnv(cfg.Env())
}

// SupervisorProcess is a `recall` subprocess the harness started.
type SupervisorProcess struct {
	// PID and Identity (supervise.ProcessIdentity) are recorded at
	// launch.
	PID      int
	Identity string
	Args     []string

	cmd        *exec.Cmd
	stdout     *SafeBuffer
	stderr     *SafeBuffer
	done       chan struct{}
	exitCode   int
	signalPipe *os.File // real mode: signals/lifetime to the independent guardian
}

// Done is closed once the process has exited and been reaped.
func (p *SupervisorProcess) Done() <-chan struct{} { return p.done }

// Exited reports whether the process has exited.
func (p *SupervisorProcess) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// ExitCode is the exit status once Done (-1 when a signal ended a direct
// child; real mode's guardian reports 128 plus the signal number).
func (p *SupervisorProcess) ExitCode() int {
	<-p.done
	return p.exitCode
}

// Stdout and Stderr return what the process has written so far.
func (p *SupervisorProcess) Stdout() string { return p.stdout.String() }
func (p *SupervisorProcess) Stderr() string { return p.stderr.String() }

// Wait waits up to timeout for the process to exit and returns its exit
// status; it fails the test on timeout (cleanup still kills it).
func (p *SupervisorProcess) Wait(tb testing.TB, timeout time.Duration) int {
	tb.Helper()
	select {
	case <-p.done:
		return p.exitCode
	case <-time.After(timeout):
		tb.Fatalf("recall %s (pid %d) did not exit within %s", strings.Join(p.Args, " "), p.PID, timeout)
		return 0
	}
}

// Signal sends sig to the process if it has not been reaped. Fake mode uses
// the harness's own process handle; real mode forwards through the guardian's
// pipe to its own process handle. Neither can signal a reused PID or kill the
// guardian before it has reaped the real children.
func (p *SupervisorProcess) Signal(sig syscall.Signal) error {
	if p.Exited() {
		return nil
	}
	if p.signalPipe != nil {
		_, err := p.signalPipe.Write([]byte{byte(sig)})
		return err
	}
	err := p.cmd.Process.Signal(sig)
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

// Kill SIGKILLs the process and waits until it is reaped.
func (p *SupervisorProcess) Kill(tb testing.TB) {
	tb.Helper()
	if err := p.Signal(syscall.SIGKILL); err != nil {
		tb.Fatalf("SIGKILL recall pid %d: %v", p.PID, err)
	}
	p.Wait(tb, supervisorReapWait)
}

// start launches the selected recall binary with args and records it. It fails the
// test, starting nothing, when the child's environment or the supervisor
// config it names could reach a live sidecar (see the file comment).
func (h *SupervisorHarness) start(args ...string) *SupervisorProcess {
	h.tb.Helper()
	return h.startBinary(h.binary, args...)
}

// startBinary also runs a service fixture's rendered shell guard and
// installed recall symlink, with the same environment checks and cleanup.
func (h *SupervisorHarness) startBinary(binary string, args ...string) *SupervisorProcess {
	h.tb.Helper()
	cmd := exec.Command(binary, args...)
	cmd.Env = h.Env()
	if err := errors.Join(CheckSidecarEnv(cmd.Env), checkSupervisedSidecarEnv(cmd.Env)); err != nil {
		h.tb.Fatalf("start recall %s: %v", strings.Join(args, " "), err)
	}
	cmd.Dir = h.Root
	p := &SupervisorProcess{Args: args, cmd: cmd, stdout: &SafeBuffer{}, stderr: &SafeBuffer{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = p.stdout, p.stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	var ready *os.File
	if h.realServe {
		var err error
		p.signalPipe, ready, err = supervisorGuardianCommand(cmd)
		if err != nil {
			h.tb.Fatal(err)
		}
		defer ready.Close()
	}
	if err := cmd.Start(); err != nil {
		for _, f := range cmd.ExtraFiles {
			_ = f.Close()
		}
		if p.signalPipe != nil {
			_ = p.signalPipe.Close()
		}
		h.tb.Fatalf("start recall %s: %v", strings.Join(args, " "), err)
	}
	for _, f := range cmd.ExtraFiles {
		_ = f.Close()
	}
	p.PID = cmd.Process.Pid
	p.Identity, _ = supervise.ProcessIdentity(p.PID) // "" if it already exited; it is reaped by Wait either way
	h.mu.Lock()
	h.procs = append(h.procs, p)
	h.mu.Unlock()
	go func() {
		_ = cmd.Wait()
		p.exitCode = cmd.ProcessState.ExitCode()
		close(p.done)
		if p.signalPipe != nil {
			_ = p.signalPipe.Close()
		}
	}()
	if ready != nil {
		// Registered in procs before waiting, so failed handshakes still
		// have normal cleanup as well as the independent lifetime pipe.
		type identity struct {
			PID      int
			Identity string
		}
		var child identity
		read := make(chan error, 1)
		go func() { read <- json.NewDecoder(ready).Decode(&child) }()
		select {
		case err := <-read:
			if err != nil {
				h.tb.Fatalf("supervisor guardian startup: %v; %s", err, p.Stderr())
			}
		case <-time.After(supervisorReapWait):
			h.tb.Fatal("supervisor guardian startup timed out")
		}
		p.PID, p.Identity = child.PID, child.Identity
	}
	return p
}

// The guardian is a re-execution of the test binary, never a replacement
// recall. Its sole pipe writer stays in the test process (close-on-exec).
// EOF therefore works even on SIGKILL or a go test timeout without Cleanup.
// Becoming a subreaper BEFORE launch also owns children orphaned before the
// supervisor can write their identities to state. It intentionally has no
// parent-death signal: it must survive long enough to reap the real tree.
const (
	supervisorGuardianArg     = "--recall-test-supervisor-guardian"
	supervisorGuardianFailure = 125
)

func init() {
	if len(os.Args) >= 3 && os.Args[1] == supervisorGuardianArg {
		os.Exit(runSupervisorGuardian())
	}
}

func supervisorGuardianCommand(cmd *exec.Cmd) (*os.File, *os.File, error) {
	testBin, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	ready, report, err := os.Pipe()
	if err != nil {
		_ = reader.Close()
		_ = writer.Close()
		return nil, nil, err
	}
	cmd.Args = append([]string{testBin, supervisorGuardianArg, cmd.Path}, cmd.Args[1:]...)
	cmd.Path = testBin
	cmd.ExtraFiles = []*os.File{reader, report}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return writer, ready, nil
}

func runSupervisorGuardian() int {
	control := os.NewFile(3, "supervisor-lifetime")
	report := os.NewFile(4, "supervisor-identity")
	syscall.CloseOnExec(3)
	syscall.CloseOnExec(4)
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		fmt.Fprintln(os.Stderr, "supervisor guardian subreaper:", err)
		return supervisorGuardianFailure // fail before starting any real process
	}
	cmd := exec.Command(os.Args[2], os.Args[3:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "supervisor guardian launch:", err)
		return supervisorGuardianFailure
	}
	id, _ := supervise.ProcessIdentity(cmd.Process.Pid)
	if err := json.NewEncoder(report).Encode(struct {
		PID      int
		Identity string
	}{cmd.Process.Pid, id}); err != nil {
		_ = cmd.Process.Kill() // own unreaped child, including failed handshake
	}
	_ = report.Close()
	go func() {
		var sig [1]byte
		for {
			if _, err := control.Read(sig[:]); err != nil {
				_ = cmd.Process.Kill() // EOF: prevent further launches first
				return
			}
			_ = cmd.Process.Signal(syscall.Signal(sig[0]))
		}
	}()
	_ = cmd.Wait()
	// With the supervisor reaped, its surviving children are now ours.
	// Reuse the existing /proc helpers, verify both start identity and
	// direct parentage, and reap only our children. Re-scan for descendants
	// reparented by each kill; ECHILD, never an empty scan, proves completion.
	deadline := time.Now().Add(supervisorReapWait)
	for {
		for {
			pid, err := syscall.Wait4(-1, nil, syscall.WNOHANG, nil)
			if errors.Is(err, syscall.ECHILD) {
				if cmd.ProcessState.ExitCode() < 0 {
					return 128 + int(cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())
				}
				return cmd.ProcessState.ExitCode()
			}
			if err != nil || pid == 0 {
				break
			}
		}
		for pid, id := range ProcessDescendants(os.Getpid()) {
			st, err := ReadProcStat(pid)
			if err == nil && st.PPID == os.Getpid() && ProcessMatches(pid, id) {
				// No concurrent Wait reaps an adopted child, so its PID
				// cannot be reused between verification and this signal.
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		if !time.Now().Before(deadline) {
			fmt.Fprintln(os.Stderr, "supervisor guardian: children remain after cleanup deadline")
			return supervisorGuardianFailure
		}
		time.Sleep(supervisorHarnessPoll)
	}
}

// StartSupervisor starts `recall supervise run` and returns at once.
func (h *SupervisorHarness) StartSupervisor() *SupervisorProcess {
	h.tb.Helper()
	return h.start("supervise", "run")
}

// StartSupervisedServe launches the real supervisor and waits for its recorded
// serve to own the listener with the recorded start identity. The returned
// ServeHarness is connection metadata only: Cmd is nil, Close is a no-op, and
// SupervisorHarness alone owns teardown, including failed readiness. Write all
// deployment config before calling; secrets must share the supervisor's config
// home so every CLI and resident process uses the same files.
func (h *SupervisorHarness) StartSupervisedServe(secrets *WrittenSecrets) *ServeHarness {
	h.tb.Helper()
	if !h.realServe || secrets == nil || secrets.ConfigHome != h.Config.ConfigHome {
		h.tb.Fatal("StartSupervisedServe requires real mode and secrets in the supervisor config home")
	}
	for _, kv := range secrets.Env {
		h.setEnv(kv)
	}
	p := h.StartSupervisor()
	h.WaitServe("real serve owns its listener", DefaultReadinessTimeout, func(cs supervise.ChildState) bool {
		if p.Exited() {
			h.tb.Fatalf("supervisor exited before serve readiness: %s", p.Stderr())
		}
		if cs.State != supervise.ChildRunning || !ProcessMatches(cs.PID, cs.StartIdentity) {
			return false
		}
		holder, err := LoopbackPortHolder(cs.PID, h.Port)
		return err == nil && holder == PortHeldByProcess && ProcessMatches(cs.PID, cs.StartIdentity)
	})
	return &ServeHarness{
		StateDir: h.StateDir, MCPPort: h.Port, MCPURL: supervise.LoopbackURL(h.Port),
		BinPath: h.binary, Env: h.Env(), Secrets: secrets, Output: &SafeBuffer{},
	}
}

// SupervisorCLIResult is one finished `recall` run.
type SupervisorCLIResult struct {
	PID      int
	Stdout   string
	Stderr   string
	ExitCode int
	Elapsed  time.Duration
}

// RunCLI runs `recall <args>` to completion, failing the test if it
// takes longer than timeout.
func (h *SupervisorHarness) RunCLI(timeout time.Duration, args ...string) SupervisorCLIResult {
	h.tb.Helper()
	began := time.Now()
	p := h.start(args...)
	code := p.Wait(h.tb, timeout)
	return SupervisorCLIResult{PID: p.PID, Stdout: p.Stdout(), Stderr: p.Stderr(), ExitCode: code, Elapsed: time.Since(began)}
}

// ReadState reads the supervisor's durable state in StateDir.
func (h *SupervisorHarness) ReadState() (supervise.State, error) {
	return supervise.ReadState(h.StateDir)
}

// WaitState polls the durable state until pred holds and returns it; it
// fails the test after timeout, naming want and showing the last state
// and the supervisor log. The state and the supervisor log hold no
// environment value.
func (h *SupervisorHarness) WaitState(want string, timeout time.Duration, pred func(supervise.State) bool) supervise.State {
	h.tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		st, err := h.ReadState()
		if err == nil {
			h.observeState(st)
			if pred(st) {
				return st
			}
		}
		if !time.Now().Before(deadline) {
			shown, _ := json.MarshalIndent(st, "", "  ")
			h.tb.Fatalf("supervisor state never reached %q within %s (last read error: %v)\nlast state:\n%s\nsupervisor log:\n%s",
				want, timeout, err, shown, h.SupervisorLog())
		}
		time.Sleep(supervisorHarnessPoll)
	}
}

// WaitServe waits until serve's record satisfies pred and returns it.
func (h *SupervisorHarness) WaitServe(want string, timeout time.Duration, pred func(supervise.ChildState) bool) supervise.ChildState {
	h.tb.Helper()
	return h.WaitChild(supervise.ChildServe, want, timeout, pred)
}

// WaitChild waits until child's record satisfies pred and returns it.
func (h *SupervisorHarness) WaitChild(child, want string, timeout time.Duration, pred func(supervise.ChildState) bool) supervise.ChildState {
	h.tb.Helper()
	st := h.WaitState(child+" "+want, timeout, func(st supervise.State) bool {
		cs, ok := st.Children[child]
		return ok && pred(cs)
	})
	return st.Children[child]
}

// WaitServeRunning waits until serve is recorded running (ready) with a
// PID whose fake record carries the same start identity, and returns its
// record.
func (h *SupervisorHarness) WaitServeRunning(timeout time.Duration) supervise.ChildState {
	h.tb.Helper()
	return h.WaitChildRunning(supervise.ChildServe, timeout)
}

// WaitChildRunning is WaitServeRunning for child.
func (h *SupervisorHarness) WaitChildRunning(child string, timeout time.Duration) supervise.ChildState {
	h.tb.Helper()
	cs := h.WaitChild(child, "running", timeout, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildRunning && cs.PID > 0
	})
	if rec := h.FakeRecordOf(child, cs.PID); rec.Identity != cs.StartIdentity {
		h.tb.Fatalf("%s pid %d: state start identity %q, fake's own identity %q", child, cs.PID, cs.StartIdentity, rec.Identity)
	}
	return cs
}

// WaitAllRunning waits until serve and both sidecars are recorded running
// and returns the state.
func (h *SupervisorHarness) WaitAllRunning(timeout time.Duration) supervise.State {
	h.tb.Helper()
	st := h.WaitState("every child running", timeout, func(st supervise.State) bool {
		for _, child := range supervise.SupervisedChildren() {
			if cs := st.Children[child]; cs.State != supervise.ChildRunning || cs.PID <= 0 {
				return false
			}
		}
		return true
	})
	for _, child := range supervise.SupervisedChildren() {
		cs := st.Children[child]
		if rec := h.FakeRecordOf(child, cs.PID); rec.Identity != cs.StartIdentity {
			h.tb.Fatalf("%s pid %d: state start identity %q, fake's own identity %q", child, cs.PID, cs.StartIdentity, rec.Identity)
		}
	}
	return st
}

// observeState remembers each recorded child PID for cleanup.
func (h *SupervisorHarness) observeState(st supervise.State) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, cs := range st.Children {
		if cs.PID > 0 && cs.StartIdentity != "" {
			h.observed[cs.PID] = cs.StartIdentity
		}
	}
}

// FakeDirOf returns child's fake directory; it fails the test for an
// unknown child or one the config gives no directory.
func (h *SupervisorHarness) FakeDirOf(child string) string {
	h.tb.Helper()
	var dir string
	switch child {
	case supervise.ChildServe:
		dir = h.FakeDir
	case supervise.ChildEmbedder:
		dir = h.EmbedderFakeDir
	case supervise.ChildChunker:
		dir = h.ChunkerFakeDir
	default:
		h.tb.Fatalf("testkit.SupervisorHarness: %q is not a supervised child", child)
	}
	if dir == "" {
		h.tb.Fatalf("testkit.SupervisorHarness: config %s gives %s no fake directory", h.Config.Variant, child)
	}
	return dir
}

// SetFakeBehavior sets how every later supervised serve fake launch
// behaves.
func (h *SupervisorHarness) SetFakeBehavior(b SupervisorFakeBehavior) {
	h.tb.Helper()
	h.SetFakeBehaviorOf(supervise.ChildServe, b)
}

// SetFakeBehaviorOf sets how every later launch of child's fake behaves.
func (h *SupervisorHarness) SetFakeBehaviorOf(child string, b SupervisorFakeBehavior) {
	h.tb.Helper()
	writeFakeBehavior(h.tb, h.FakeDirOf(child), b)
}

func writeFakeBehavior(tb testing.TB, dir string, b SupervisorFakeBehavior) {
	tb.Helper()
	data, err := json.Marshal(b)
	if err != nil {
		tb.Fatalf("encode fake behavior: %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		tb.Fatalf("create fake dir: %v", err)
	}
	if err := WriteFileAtomic(supervisorfake.BehaviorPath(dir), data, 0o644); err != nil {
		tb.Fatalf("write fake behavior: %v", err)
	}
}

// SetFakeHealth makes launch pid of child's fake answer healthy (200) or
// unhealthy (503) from now on, whatever its behavior said.
func (h *SupervisorHarness) SetFakeHealth(child string, pid int, healthy bool) {
	h.tb.Helper()
	cmd := supervisorfake.HealthUnhealthy
	if healthy {
		cmd = supervisorfake.HealthHealthy
	}
	if err := WriteFileAtomic(supervisorfake.HealthCommandPath(h.FakeDirOf(child), pid), []byte(cmd), 0o644); err != nil {
		h.tb.Fatalf("command %s fake pid %d health: %v", child, pid, err)
	}
}

// FakeRecords returns every supervised serve fake launch's record, oldest
// first.
func (h *SupervisorHarness) FakeRecords() []SupervisorFakeRecord {
	h.tb.Helper()
	return h.FakeRecordsOf(supervise.ChildServe)
}

// FakeRecordsOf returns every launch record of child's fake, oldest
// first.
func (h *SupervisorHarness) FakeRecordsOf(child string) []SupervisorFakeRecord {
	h.tb.Helper()
	recs, err := readFakeRecords(h.FakeDirOf(child))
	if err != nil {
		h.tb.Fatalf("read supervised %s fake records: %v", child, err)
	}
	h.mu.Lock()
	for _, r := range recs {
		h.observed[r.PID] = r.Identity
	}
	h.mu.Unlock()
	return recs
}

// LiveFakes returns the records of supervised serve fake launches still
// alive with their recorded identity.
func (h *SupervisorHarness) LiveFakes() []SupervisorFakeRecord {
	h.tb.Helper()
	return h.LiveFakesOf(supervise.ChildServe)
}

// LiveFakesOf is LiveFakes for child.
func (h *SupervisorHarness) LiveFakesOf(child string) []SupervisorFakeRecord {
	h.tb.Helper()
	var live []SupervisorFakeRecord
	for _, r := range h.FakeRecordsOf(child) {
		if ProcessMatches(r.PID, r.Identity) {
			live = append(live, r)
		}
	}
	return live
}

// FakeRecord waits for supervised serve fake launch pid's record and
// returns it.
func (h *SupervisorHarness) FakeRecord(pid int) SupervisorFakeRecord {
	h.tb.Helper()
	return h.FakeRecordOf(supervise.ChildServe, pid)
}

// FakeRecordOf is FakeRecord for child.
func (h *SupervisorHarness) FakeRecordOf(child string, pid int) SupervisorFakeRecord {
	h.tb.Helper()
	rec := waitFakeRecord(h.tb, h.FakeDirOf(child), pid)
	h.mu.Lock()
	h.observed[rec.PID] = rec.Identity
	h.mu.Unlock()
	return rec
}

// FakeSignals returns the signals supervised serve fake launch pid
// recorded, in arrival order (Signal.String() form).
func (h *SupervisorHarness) FakeSignals(pid int) []string {
	h.tb.Helper()
	return h.FakeSignalsOf(supervise.ChildServe, pid)
}

// FakeSignalsOf is FakeSignals for child.
func (h *SupervisorHarness) FakeSignalsOf(child string, pid int) []string {
	h.tb.Helper()
	return readFakeSignals(h.tb, h.FakeDirOf(child), pid)
}

// FakeExit tells supervised serve fake launch pid to exit with code.
func (h *SupervisorHarness) FakeExit(pid, code int) {
	h.tb.Helper()
	h.FakeExitOf(supervise.ChildServe, pid, code)
}

// FakeExitOf is FakeExit for child.
func (h *SupervisorHarness) FakeExitOf(child string, pid, code int) {
	h.tb.Helper()
	writeFakeExit(h.tb, h.FakeDirOf(child), pid, code)
}

// KillFake SIGKILLs supervised serve fake launch pid after checking it
// still has its recorded identity, and waits until it is gone.
func (h *SupervisorHarness) KillFake(pid int) {
	h.tb.Helper()
	h.KillFakeOf(supervise.ChildServe, pid)
}

// KillFakeOf is KillFake for child.
func (h *SupervisorHarness) KillFakeOf(child string, pid int) {
	h.tb.Helper()
	rec := h.FakeRecordOf(child, pid)
	if !ProcessMatches(rec.PID, rec.Identity) {
		h.tb.Fatalf("%s fake pid %d is not alive with its recorded identity", child, pid)
	}
	if err := syscall.Kill(rec.PID, syscall.SIGKILL); err != nil {
		h.tb.Fatalf("SIGKILL %s fake pid %d: %v", child, pid, err)
	}
	WaitProcessGone(h.tb, rec.PID, rec.Identity, supervisorReapWait)
}

// ServeLog, ChildLog and SupervisorLog return the live log files'
// content ("" when absent).
func (h *SupervisorHarness) ServeLog() string { return h.ChildLog(supervise.ChildServe) }

func (h *SupervisorHarness) ChildLog(child string) string {
	return readFileOrEmpty(filepath.Join(h.LogDir, supervise.LogFileName(child)))
}

func (h *SupervisorHarness) SupervisorLog() string {
	if h.LogDir == "" {
		return ""
	}
	return readFileOrEmpty(filepath.Join(h.LogDir, supervise.LogFileName(supervise.LogWriterSupervisor)))
}

func readFileOrEmpty(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(data)
}

// ForeignFake is a fake the test started itself: a process the
// supervisor did not start and must never signal.
type ForeignFake struct {
	PID      int
	Identity string
	Port     int

	// Dir is its fake directory.
	Dir string

	cmd  *exec.Cmd
	done chan struct{}
}

// Alive reports whether the foreign fake is still running.
func (f *ForeignFake) Alive() bool {
	select {
	case <-f.done:
		return false
	default:
		return ProcessMatches(f.PID, f.Identity)
	}
}

// Signals returns the signals the foreign fake recorded.
func (f *ForeignFake) Signals(tb testing.TB) []string {
	tb.Helper()
	return readFakeSignals(tb, f.Dir, f.PID)
}

// Kill SIGKILLs the foreign fake and waits until it is reaped. It is the
// harness's own unreaped child until then, so its PID cannot have been
// reused. Afterwards PID and Identity name a dead process (a stale
// record).
func (f *ForeignFake) Kill(tb testing.TB) {
	tb.Helper()
	select {
	case <-f.done:
		return
	default:
	}
	if err := f.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		tb.Fatalf("SIGKILL foreign fake pid %d: %v", f.PID, err)
	}
	select {
	case <-f.done:
	case <-time.After(supervisorReapWait):
		tb.Fatalf("foreign fake pid %d not reaped within %s", f.PID, supervisorReapWait)
	}
}

// StartForeignFake starts a fake directly (role "foreign", its own fake
// directory under Root) leading its own process group. With port > 0 it
// waits until the fake holds the listener there and answers HTTP
// (WaitPortOwned), failing the test if it cannot bind, for example
// because another process holds the port. It never runs under a
// supervisor; cleanup kills it.
func (h *SupervisorHarness) StartForeignFake(port int) *ForeignFake {
	h.tb.Helper()
	return h.StartForeignFakeInGroup(port, 0)
}

// StartForeignFakeInGroup is StartForeignFake with the fake joining
// process group pgid (an existing group, such as another foreign fake's
// PID) instead of leading its own; pgid 0 means its own group.
func (h *SupervisorHarness) StartForeignFakeInGroup(port, pgid int) *ForeignFake {
	h.tb.Helper()
	h.mu.Lock()
	stateDir := filepath.Join(h.Root, supervisorHarnessForeignPrefix+strconv.Itoa(len(h.foreign)))
	h.mu.Unlock()
	cmd := exec.Command(h.Bins.FakeChild, supervisorfake.RoleForeign,
		supervisorfake.StateDirFlag, stateDir, supervisorfake.PortFlag, strconv.Itoa(port))
	cmd.Env = h.Env()
	cmd.Dir = h.Root
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: pgid, Pdeathsig: syscall.SIGKILL}
	f := &ForeignFake{Port: port, Dir: supervisorfake.Dir(stateDir), cmd: cmd, done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		h.tb.Fatalf("start foreign fake: %v", err)
	}
	f.PID = cmd.Process.Pid
	h.mu.Lock()
	h.foreign = append(h.foreign, f)
	h.mu.Unlock()
	go func() {
		_ = cmd.Wait()
		close(f.done)
	}()
	f.Identity = waitFakeRecord(h.tb, f.Dir, f.PID).Identity
	if port > 0 {
		answers := func() bool { return supervise.ReadinessProbe(context.Background(), port) }
		if err := WaitPortOwned(f.PID, port, supervisorRecordWait, answers); err != nil {
			h.tb.Fatalf("foreign fake pid %d never held and answered on port %d: %v", f.PID, port, err)
		}
	}
	return f
}

// ProcessMatches reports whether pid is alive (not a zombie) with start
// identity (supervise.ProcessIdentity).
func ProcessMatches(pid int, identity string) bool {
	if pid <= 0 || identity == "" {
		return false
	}
	got, err := supervise.ProcessIdentity(pid)
	return err == nil && got == identity
}

// WaitProcessGone waits until pid no longer has identity, failing the
// test after timeout.
func WaitProcessGone(tb testing.TB, pid int, identity string, timeout time.Duration) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for ProcessMatches(pid, identity) {
		if !time.Now().Before(deadline) {
			tb.Fatalf("pid %d still alive %s after it should have gone", pid, timeout)
		}
		time.Sleep(supervisorHarnessPoll)
	}
}

// readFakeRecords reads every record in fake directory dir, oldest
// first. A missing directory has none.
func readFakeRecords(dir string) ([]SupervisorFakeRecord, error) {
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(supervisorfake.RunsDir(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var recs []SupervisorFakeRecord
	for _, e := range entries {
		pid, ok := supervisorfake.RecordPID(e.Name())
		if !ok {
			continue
		}
		rec, err := readFakeRecord(dir, pid)
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].StartedAt.Before(recs[j].StartedAt) })
	return recs, nil
}

func readFakeRecord(dir string, pid int) (SupervisorFakeRecord, error) {
	var rec SupervisorFakeRecord
	data, err := os.ReadFile(supervisorfake.RecordPath(dir, pid))
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, fmt.Errorf("fake record %d: %w", pid, err)
	}
	return rec, nil
}

func waitFakeRecord(tb testing.TB, dir string, pid int) SupervisorFakeRecord {
	tb.Helper()
	deadline := time.Now().Add(supervisorRecordWait)
	for {
		rec, err := readFakeRecord(dir, pid)
		if err == nil {
			return rec
		}
		if !errors.Is(err, fs.ErrNotExist) || !time.Now().Before(deadline) {
			tb.Fatalf("fake pid %d record: %v", pid, err)
		}
		time.Sleep(supervisorHarnessPoll)
	}
}

func readFakeSignals(tb testing.TB, dir string, pid int) []string {
	tb.Helper()
	data, err := os.ReadFile(supervisorfake.SignalsPath(dir, pid))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		tb.Fatalf("fake pid %d signals: %v", pid, err)
	}
	text := strings.TrimRight(string(data), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

func writeFakeExit(tb testing.TB, dir string, pid, code int) {
	tb.Helper()
	if err := WriteFileAtomic(supervisorfake.ExitCommandPath(dir, pid), []byte(strconv.Itoa(code)), 0o644); err != nil {
		tb.Fatalf("command fake pid %d to exit: %v", pid, err)
	}
}

// Reap does at once what the harness's cleanup does (reap): every process
// the harness started or observed is killed and gone when it returns, so
// their ports and load are freed. A test that abandons a harness before
// it ends (to run the case again on a fresh one) calls it; the cleanup
// still runs and finds nothing left.
func (h *SupervisorHarness) Reap() {
	h.tb.Helper()
	h.reap()
}

// reap is the harness's cleanup: SIGKILL every direct child, then every
// supervised fake still alive with its recorded identity, and wait until
// each is gone. Errors are reported, never skipped.
func (h *SupervisorHarness) reap() {
	h.mu.Lock()
	procs := append([]*SupervisorProcess(nil), h.procs...)
	foreign := append([]*ForeignFake(nil), h.foreign...)
	h.mu.Unlock()
	if h.realServe {
		// Let the real supervisor stop and reap its child, even when startup
		// failed. The identity-aware sweep below remains the fallback.
		for _, p := range procs {
			if !p.Exited() {
				_ = p.Signal(syscall.SIGTERM)
				select {
				case <-p.done:
				case <-time.After(supervisorReapWait):
				}
			}
		}
	}

	// Supervisors first, so none launches a fake behind the sweep below.
	for _, p := range procs {
		if !p.Exited() {
			_ = p.Signal(syscall.SIGKILL)
		}
	}
	for _, p := range procs {
		select {
		case <-p.done:
			if p.signalPipe != nil && p.exitCode == supervisorGuardianFailure {
				h.tb.Errorf("cleanup: supervisor guardian failed: %s", p.Stderr())
			}
		case <-time.After(supervisorReapWait):
			h.tb.Errorf("cleanup: recall pid %d (%s) not reaped within %s", p.PID, strings.Join(p.Args, " "), supervisorReapWait)
		}
	}
	for _, f := range foreign {
		select {
		case <-f.done:
			continue
		default:
		}
		_ = f.cmd.Process.Kill()
		select {
		case <-f.done:
		case <-time.After(supervisorReapWait):
			h.tb.Errorf("cleanup: foreign fake pid %d not reaped within %s", f.PID, supervisorReapWait)
		}
	}

	killed := map[int]string{}
	for quiet := 0; quiet < supervisorReapQuietPasses; {
		found := false
		for pid, id := range h.fakeCandidates() {
			if ProcessMatches(pid, id) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				killed[pid] = id
				found = true
			}
		}
		if found {
			quiet = 0
		} else {
			quiet++
		}
		time.Sleep(supervisorReapScanInterval)
	}
	for pid, id := range killed {
		deadline := time.Now().Add(supervisorReapWait)
		for ProcessMatches(pid, id) && time.Now().Before(deadline) {
			time.Sleep(supervisorHarnessPoll)
		}
		if ProcessMatches(pid, id) {
			h.tb.Errorf("cleanup: supervised fake pid %d still alive after SIGKILL", pid)
		}
	}

	seen := h.fakeCandidates()
	for _, p := range procs {
		seen[p.PID] = p.Identity
	}
	for _, f := range foreign {
		seen[f.PID] = f.Identity
	}
	pids := make([]int, 0, len(seen))
	for pid := range seen {
		pids = append(pids, pid)
	}
	sort.Ints(pids)
	h.tb.Logf("supervisor harness: processes started or observed: %v (killed at cleanup: %d)", pids, len(killed))
}

// fakeCandidates returns every supervised fake PID with its identity the
// harness knows of: observed ones, the fake's records and the state's
// recorded children.
func (h *SupervisorHarness) fakeCandidates() map[int]string {
	out := map[int]string{}
	h.mu.Lock()
	for pid, id := range h.observed {
		out[pid] = id
	}
	h.mu.Unlock()
	for _, dir := range []string{h.FakeDir, h.EmbedderFakeDir, h.ChunkerFakeDir} {
		if recs, err := readFakeRecords(dir); err == nil {
			for _, r := range recs {
				out[r.PID] = r.Identity
			}
		}
	}
	if h.StateDir != "" {
		if st, err := supervise.ReadState(h.StateDir); err == nil {
			for _, cs := range st.Children {
				if cs.PID > 0 && cs.StartIdentity != "" {
					out[cs.PID] = cs.StartIdentity
				}
			}
		}
	}
	return out
}
