package testkit

// Supervisor test harness (SR-18.4): runs `recall supervise ...` from the
// hook binary (supervisor_fakes.go) against test-owned directories, waits
// for child state transitions, inspects the fake child's records and
// reaps every process it started or observed.
//
// Scope. One SupervisorHarness is one isolated supervisor installation:
//
//   - a supervisor config from WriteSupervisorConfig (the full variant by
//     default) with serve.mcp_port from PickFreePort, so serve's state
//     directory and log directory are test-owned;
//   - test-owned HOME, TMPDIR, XDG_CONFIG_HOME (the fixture),
//     XDG_STATE_HOME (so the control directory is test-owned),
//     XDG_DATA_HOME, XDG_CACHE_HOME and RECALL_STATE_DIR (so nothing
//     resolves the developer's real directories). Every subprocess gets
//     exactly this environment (Env) plus WithSupervisorHarnessEnv
//     entries; nothing is inherited from the test process except PATH.
//
// Process tracking. Every process the harness starts (supervisors, CLI
// runs, foreign fakes) is its direct child, recorded at launch and tied
// to the test process's life (Pdeathsig). Supervised fakes are the
// supervisor's children, not the harness's; the harness finds them
// through the fake's own records and the supervisor's state, both of
// which carry the start identity. Cleanup (registered by
// NewSupervisorHarness, so it runs before the test's temp dirs are
// removed, including on failure) SIGKILLs the harness's direct children,
// then every recorded fake still alive with its recorded identity, and
// waits until each is gone. Nothing is ever signalled by name or pattern.
//
// Extending (T4's respawn-loop tests, Epic 4): add methods; keep the
// environment and cleanup contract above.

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

	// supervisorReapWait bounds the wait for a killed process to go.
	supervisorReapWait = 10 * time.Second

	// supervisorReapQuietPasses is how many consecutive cleanup scans must
	// find no live fake before cleanup stops scanning: a fake the
	// supervisor launched just before it was killed may not have written
	// its record yet.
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
	supervisorForeignRole           = "foreign"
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

	// Port is serve.mcp_port (PickFreePort).
	Port int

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

	// FakeDir is the supervised fake's directory below StateDir.
	FakeDir string

	mu       sync.Mutex
	env      []string
	procs    []*SupervisorProcess
	foreign  []*ForeignFake
	observed map[int]string // supervised fake pid -> identity, for cleanup
}

// SupervisorHarnessOption adjusts NewSupervisorHarness.
type SupervisorHarnessOption func(*supervisorHarnessOptions)

type supervisorHarnessOptions struct {
	variant  SupervisorConfigVariant
	env      []string
	behavior *SupervisorFakeBehavior
}

// WithSupervisorHarnessVariant writes variant v instead of the full
// variant (WithSupervisorMCPPort(Port) still applies).
func WithSupervisorHarnessVariant(v SupervisorConfigVariant) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.variant = v }
}

// WithSupervisorHarnessEnv appends "NAME=value" entries to every
// subprocess's environment; a later entry for a name replaces an earlier
// one.
func WithSupervisorHarnessEnv(kv ...string) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.env = append(o.env, kv...) }
}

// WithSupervisorHarnessFakeBehavior sets the supervised fake's behavior
// before anything starts (SetFakeBehavior).
func WithSupervisorHarnessFakeBehavior(b SupervisorFakeBehavior) SupervisorHarnessOption {
	return func(o *supervisorHarnessOptions) { o.behavior = &b }
}

// NewSupervisorHarness builds the binaries (once per process), writes
// the config and lays out the test-owned directories. It starts nothing.
func NewSupervisorHarness(tb testing.TB, opts ...SupervisorHarnessOption) *SupervisorHarness {
	tb.Helper()
	o := supervisorHarnessOptions{variant: SupervisorVariantFull}
	for _, opt := range opts {
		opt(&o)
	}
	bins, err := EnsureSupervisorFakeBinaries()
	if err != nil {
		tb.Fatalf("testkit.NewSupervisorHarness: build supervisor fakes: %v", err)
	}
	port, err := PickFreePort()
	if err != nil {
		tb.Fatalf("testkit.NewSupervisorHarness: %v", err)
	}
	cfg := WriteSupervisorConfig(tb, o.variant, WithSupervisorMCPPort(port))
	root := tb.TempDir()
	h := &SupervisorHarness{
		tb:              tb,
		Bins:            bins,
		Root:            root,
		Port:            port,
		Config:          cfg,
		ConfigRoot:      filepath.Dir(cfg.ConfigHome),
		Home:            filepath.Join(root, supervisorHarnessHomeName),
		TmpDir:          filepath.Join(root, supervisorHarnessTmpName),
		StateHome:       filepath.Join(root, supervisorHarnessStateHomeName),
		DataHome:        filepath.Join(root, supervisorHarnessDataHomeName),
		CacheHome:       filepath.Join(root, supervisorHarnessCacheHomeName),
		DefaultStateDir: filepath.Join(root, supervisorHarnessDefaultStateNm),
		StateDir:        cfg.StateDir,
		LogDir:          cfg.LogDir,
		observed:        map[int]string{},
	}
	h.ControlDir = config.SupervisorControlDirIn(h.StateHome)
	if h.LogDir == "" && h.StateDir != "" {
		h.LogDir = filepath.Join(h.StateDir, config.DefaultSupervisorLogDirName)
	}
	if h.StateDir != "" {
		h.FakeDir = supervisorfake.Dir(h.StateDir)
	}
	for _, d := range []string{h.Home, h.TmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			tb.Fatalf("testkit.NewSupervisorHarness: %v", err)
		}
	}
	h.env = []string{
		"HOME=" + h.Home,
		"PATH=" + os.Getenv("PATH"),
		"TMPDIR=" + h.TmpDir,
		cfg.Env(),
		config.StateHomeEnvVar + "=" + h.StateHome,
		xdgDataHomeEnvVar + "=" + h.DataHome,
		xdgCacheHomeEnvVar + "=" + h.CacheHome,
		config.StateDirEnvVar + "=" + h.DefaultStateDir,
	}
	for _, kv := range o.env {
		h.setEnv(kv)
	}
	// Registered after every temp dir above, so it runs before they are
	// removed.
	tb.Cleanup(h.reap)
	if o.behavior != nil {
		h.SetFakeBehavior(*o.behavior)
	}
	return h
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
	cfg := WriteSupervisorConfig(h.tb, v, WithSupervisorMCPPort(h.Port))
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

	cmd      *exec.Cmd
	stdout   *SafeBuffer
	stderr   *SafeBuffer
	done     chan struct{}
	exitCode int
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

// ExitCode is the exit status once Done (-1 when a signal ended it).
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

// Signal sends sig to the process if it has not been reaped. The
// process is the harness's own unreaped child, so its PID cannot have
// been reused.
func (p *SupervisorProcess) Signal(sig syscall.Signal) error {
	if p.Exited() {
		return nil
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

// start launches the hook binary with args and records it.
func (h *SupervisorHarness) start(args ...string) *SupervisorProcess {
	h.tb.Helper()
	cmd := exec.Command(h.Bins.RecallHook, args...)
	cmd.Env = h.Env()
	cmd.Dir = h.Root
	p := &SupervisorProcess{Args: args, cmd: cmd, stdout: &SafeBuffer{}, stderr: &SafeBuffer{}, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = p.stdout, p.stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		h.tb.Fatalf("start recall %s: %v", strings.Join(args, " "), err)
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
	}()
	return p
}

// StartSupervisor starts `recall supervise run` and returns at once.
func (h *SupervisorHarness) StartSupervisor() *SupervisorProcess {
	h.tb.Helper()
	return h.start("supervise", "run")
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
	st := h.WaitState("serve "+want, timeout, func(st supervise.State) bool {
		cs, ok := st.Children[supervise.ChildServe]
		return ok && pred(cs)
	})
	return st.Children[supervise.ChildServe]
}

// WaitServeRunning waits until serve is recorded running (ready) with a
// PID whose fake record carries the same start identity, and returns its
// record.
func (h *SupervisorHarness) WaitServeRunning(timeout time.Duration) supervise.ChildState {
	h.tb.Helper()
	cs := h.WaitServe("running", timeout, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildRunning && cs.PID > 0
	})
	if rec := h.FakeRecord(cs.PID); rec.Identity != cs.StartIdentity {
		h.tb.Fatalf("serve pid %d: state start identity %q, fake's own identity %q", cs.PID, cs.StartIdentity, rec.Identity)
	}
	return cs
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

// SetFakeBehavior sets how every later supervised fake launch behaves.
func (h *SupervisorHarness) SetFakeBehavior(b SupervisorFakeBehavior) {
	h.tb.Helper()
	if h.FakeDir == "" {
		h.tb.Fatalf("testkit.SupervisorHarness.SetFakeBehavior: config %s names no state directory", h.Config.Variant)
	}
	writeFakeBehavior(h.tb, h.FakeDir, b)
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

// FakeRecords returns every supervised fake launch's record, oldest
// first.
func (h *SupervisorHarness) FakeRecords() []SupervisorFakeRecord {
	h.tb.Helper()
	recs, err := readFakeRecords(h.FakeDir)
	if err != nil {
		h.tb.Fatalf("read supervised fake records: %v", err)
	}
	h.mu.Lock()
	for _, r := range recs {
		h.observed[r.PID] = r.Identity
	}
	h.mu.Unlock()
	return recs
}

// LiveFakes returns the records of supervised fake launches still alive
// with their recorded identity.
func (h *SupervisorHarness) LiveFakes() []SupervisorFakeRecord {
	h.tb.Helper()
	var live []SupervisorFakeRecord
	for _, r := range h.FakeRecords() {
		if ProcessMatches(r.PID, r.Identity) {
			live = append(live, r)
		}
	}
	return live
}

// FakeRecord waits for supervised fake launch pid's record and returns
// it.
func (h *SupervisorHarness) FakeRecord(pid int) SupervisorFakeRecord {
	h.tb.Helper()
	rec := waitFakeRecord(h.tb, h.FakeDir, pid)
	h.mu.Lock()
	h.observed[rec.PID] = rec.Identity
	h.mu.Unlock()
	return rec
}

// FakeSignals returns the signals supervised fake launch pid recorded,
// in arrival order (Signal.String() form).
func (h *SupervisorHarness) FakeSignals(pid int) []string {
	h.tb.Helper()
	return readFakeSignals(h.tb, h.FakeDir, pid)
}

// FakeExit tells supervised fake launch pid to exit with code.
func (h *SupervisorHarness) FakeExit(pid, code int) {
	h.tb.Helper()
	writeFakeExit(h.tb, h.FakeDir, pid, code)
}

// KillFake SIGKILLs supervised fake launch pid after checking it still
// has its recorded identity, and waits until it is gone.
func (h *SupervisorHarness) KillFake(pid int) {
	h.tb.Helper()
	rec := h.FakeRecord(pid)
	if !ProcessMatches(rec.PID, rec.Identity) {
		h.tb.Fatalf("fake pid %d is not alive with its recorded identity", pid)
	}
	if err := syscall.Kill(rec.PID, syscall.SIGKILL); err != nil {
		h.tb.Fatalf("SIGKILL fake pid %d: %v", pid, err)
	}
	WaitProcessGone(h.tb, rec.PID, rec.Identity, supervisorReapWait)
}

// ServeLog and SupervisorLog return the live log files' content ("" when
// absent).
func (h *SupervisorHarness) ServeLog() string {
	return readFileOrEmpty(filepath.Join(h.LogDir, supervise.LogFileName(supervise.LogWriterServe)))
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
// waits until the fake answers HTTP there, failing the test if it cannot
// bind. It never runs under a supervisor; cleanup kills it.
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
	cmd := exec.Command(h.Bins.FakeChild, supervisorForeignRole,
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
		deadline := time.Now().Add(supervisorRecordWait)
		for !supervise.ReadinessProbe(context.Background(), port) {
			select {
			case <-f.done:
				h.tb.Fatalf("foreign fake pid %d exited before answering on port %d (port taken?)", f.PID, port)
			default:
			}
			if !time.Now().Before(deadline) {
				h.tb.Fatalf("foreign fake pid %d did not answer on port %d within %s", f.PID, port, supervisorRecordWait)
			}
			time.Sleep(supervisorHarnessPoll)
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

// reap is the harness's cleanup: SIGKILL every direct child, then every
// supervised fake still alive with its recorded identity, and wait until
// each is gone. Errors are reported, never skipped.
func (h *SupervisorHarness) reap() {
	h.mu.Lock()
	procs := append([]*SupervisorProcess(nil), h.procs...)
	foreign := append([]*ForeignFake(nil), h.foreign...)
	h.mu.Unlock()

	// Supervisors first, so none launches a fake behind the sweep below.
	for _, p := range procs {
		if !p.Exited() {
			_ = p.cmd.Process.Kill()
		}
	}
	for _, p := range procs {
		select {
		case <-p.done:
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
	if recs, err := readFakeRecords(h.FakeDir); err == nil {
		for _, r := range recs {
			out[r.PID] = r.Identity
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
