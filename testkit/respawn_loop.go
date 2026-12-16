package testkit

// Respawn-loop launcher: runs recall's respawn loop
// (deploy/recall-supervise-loop) and its start command
// (deploy/recall-supervise-start) against one SupervisorHarness's
// test-owned directories, finds every process they start, and reaps them.
//
// Scope. One RespawnLoopKit belongs to one SupervisorHarness and shares
// its environment (test-owned HOME, TMPDIR, XDG_STATE_HOME, XDG_CONFIG_HOME,
// XDG_DATA_HOME, RECALL_STATE_DIR), so the loop's control directory, lock,
// log and stop marker are the harness's ControlDir, the supervisor it
// runs is the harness's hook binary, and serve is the harness's fake on
// its PickSupervisorPort port. The kit:
//
//   - writes the tracked loop script and start command (the embedded
//     deploy bytes) into a test-owned bin directory, beside a `recall`
//     symlink to the hook binary, so the start command's documented
//     no-argument form runs the hook binary;
//   - injects test-owned systemd clients for start-command runs (reachable
//     by default), never the developer's user manager; SetSystemd controls
//     availability, placement refusal and legacy argument handling;
//   - starts a loop directly (StartLoop, StartLoopScript, StartLoopBinary:
//     the test's own child, in a new session, with RespawnLoopTiming's
//     test-only timing overrides) or through the start command
//     (RunStartCommand, RunStartCommandAt, RunStartCommandArgs, and
//     RunRestartCommand, the documented `recall supervise stop &&
//     recall-supervise-start` step: a detached loop that is not the test's
//     child), failing the test first when the supervisor config the
//     environment names would give serve a sidecar endpoint
//     CheckSidecarEnv refuses (requireSupervisedSidecarEnv);
//   - reads the loop log for `started (pid N)` and `launched recall
//     supervise run (pid N)` lines and records each PID with its start
//     identity (supervise.ProcessIdentity) once the process is confirmed
//     to be a loop (its command line names a loop script the kit started)
//     or a supervisor (a child of a loop the kit recorded, or a process
//     running `... supervise run` whose executable is one the kit's loops
//     run: the hook binary, the `recall` beside a loop script the kit
//     started, or a binary given to StartLoopBinary; a real supervisor
//     elsewhere on the machine never qualifies);
//   - reads the supervisor exit lines and the backoffs they name
//     (SupervisorExits, WaitSupervisorExit), and waits for the relaunch
//     that follows one within
//     that backoff plus slack, counted from when the exit line was read
//     (WaitSupervisorRelaunch). A relaunch window is derived this way, not
//     counted from a kill: a killed supervisor can take a while to exit
//     on a loaded host (another of its threads finishing a write), and the
//     loop's backoff starts only at the exit.
//
// nvidia-smi: every supervisor a kit's loop runs is the harness's hook
// binary (or a test-owned StartLoopBinary stand-in, never a production
// recall), whose device listing is the nvidia-smi stand-in linked in at
// build time (supervisor_fakes.go), never the real nvidia-smi on the
// loop's PATH. Under the start command's minimal environment the
// stand-in's control variable is not carried, so it serves
// supervisorfake.ListingDefault (which names the config fixture's
// devices) and logs nothing; a directly started loop keeps the harness's
// environment and so the harness's SetDeviceListing.
//
// Process tracking and cleanup. Cleanup is registered by NewRespawnLoopKit
// after the harness's own, so it runs first (LIFO), including on failure:
// it re-reads the log, SIGSTOPs every recorded loop still alive with its
// identity (so none launches anything more), records every descendant of
// those loops with its identity, SIGKILLs the loops, then every recorded
// descendant and every recorded supervisor still alive with its identity,
// and waits until each is gone. The harness's cleanup then reaps serve
// fakes through their records. Nothing is ever signalled by name or
// pattern, and no PID is signalled without its recorded identity.
//
// Process inspection helpers used by the loop tests (ReadProcStat,
// ProcessDescendants, ProcessHoldsFile, ProcessEnviron, ProcessFDTarget)
// read /proc only.

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/supervise"
)

// Respawn-loop file names in the control directory and test-only timing
// override variables, as the loop script's header documents them.
const (
	RespawnLoopLockName = "loop.lock"
	RespawnLoopLogName  = "loop.log"

	RespawnLoopInitialDelayEnvVar = "RECALL_TEST_LOOP_INITIAL_DELAY_MS"
	RespawnLoopMaxDelayEnvVar     = "RECALL_TEST_LOOP_MAX_DELAY_MS"
	RespawnLoopResetAfterEnvVar   = "RECALL_TEST_LOOP_RESET_AFTER_MS"
	RespawnLoopPollEnvVar         = "RECALL_TEST_LOOP_POLL_MS"
	RespawnLoopLogCapEnvVar       = "RECALL_TEST_LOOP_LOG_CAP_BYTES"
)

// Respawn-loop exit codes, as the loop script's header documents them.
const (
	RespawnLoopExitStopped = 0
	RespawnLoopExitSetup   = 1
	RespawnLoopExitLocked  = 3
)

// Start command contract: the fixed minimal environment it gives the loop
// and the variables it carries from its caller when set and non-empty.
const (
	RespawnLoopMinimalPath = "/usr/local/bin:/usr/bin:/bin"
	RespawnLoopMinimalLang = "C.UTF-8"
)

// RespawnLoopCarriedEnv lists the variables the start command carries
// from its caller (besides HOME, which it always carries).
var RespawnLoopCarriedEnv = []string{
	"XDG_STATE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME",
	"RECALL_STATE_DIR",
	"TMPDIR", "RECALL_QUERY_LOG", "RECALL_INVOCATION_LOG_CAP",
	"RECALL_SECRETS_FILE",
	"RECALL_SQLITE_COMPILE_CACHE_DIR",
}

// Stable fragments of the loop's and start command's output.
const (
	// RespawnLoopStartedFragment starts the start command's stdout line
	// after it launched a loop.
	RespawnLoopStartedFragment = "started the recall respawn loop in a new session"
	// RespawnLoopAlreadyRunningFragment is in the start command's stdout
	// when a loop already holds the lock.
	RespawnLoopAlreadyRunningFragment = "already holds"
	// RespawnLoopLockedFragment is in a second loop's refusal.
	RespawnLoopLockedFragment = "another recall respawn loop holds"
)

// Kit timing.
const (
	respawnLoopBinDirName   = "loop-bin"
	respawnLoopOutputPrefix = "loop-output-"
	respawnLoopRecallLink   = "recall"
	respawnLoopStartTimeout = 30 * time.Second
	respawnLoopWaitPoll     = 20 * time.Millisecond
	respawnLoopIdentityWait = 2 * time.Second
	respawnLoopTextBusyWait = 5 * time.Second
	respawnLoopSupervisorCL = "supervise\x00run\x00"
)

var (
	respawnLoopStartedRe  = regexp.MustCompile(`recall respawn loop: started \(pid (\d+)\)`)
	respawnLoopLaunchedRe = regexp.MustCompile(`recall respawn loop: launched recall supervise run \(pid (\d+)\)`)
	// respawnLoopExitRe matches a supervisor exit followed by a backoff:
	// pid, outcome, backoff delay (parseExits reads it).
	respawnLoopExitRe = regexp.MustCompile(`recall respawn loop: supervisor \(pid (\d+)\) (exited with status \d+|was killed by signal \d+[^;]*) after [^;]+; backoff ([^,]+), next launch at [^\n]*`)
)

// RespawnLoopTiming is the loop's test-only timing. A zero field sets no
// override, so the zero value runs the loop with its production timing.
type RespawnLoopTiming struct {
	InitialDelay, MaxDelay, ResetAfter, Poll time.Duration
}

// Env returns the "NAME=ms" override entries for the non-zero fields.
func (tm RespawnLoopTiming) Env() []string {
	var env []string
	for _, o := range []struct {
		name string
		d    time.Duration
	}{
		{RespawnLoopInitialDelayEnvVar, tm.InitialDelay},
		{RespawnLoopMaxDelayEnvVar, tm.MaxDelay},
		{RespawnLoopResetAfterEnvVar, tm.ResetAfter},
		{RespawnLoopPollEnvVar, tm.Poll},
	} {
		if o.d > 0 {
			env = append(env, o.name+"="+strconv.FormatInt(o.d.Milliseconds(), 10))
		}
	}
	return env
}

// RespawnLoopKit runs respawn loops against one SupervisorHarness. Fields
// are read-only after NewRespawnLoopKit.
type RespawnLoopKit struct {
	tb testing.TB
	h  *SupervisorHarness

	// Systemd is the start command's test-owned user-manager boundary.
	Systemd *RespawnLoopSystemd

	// BinDir holds LoopScript, StartCommand and a `recall` symlink to the
	// harness's hook binary.
	BinDir, LoopScript, StartCommand string

	// ControlDir is the harness's control directory; LockPath, LogPath
	// and MarkerPath are the loop's files in it.
	ControlDir, LockPath, LogPath, MarkerPath string

	mu          sync.Mutex
	scripts     map[string]bool // loop scripts the kit started, by path
	binaries    map[string]bool // recall binaries the kit's loops run, by path
	loops       map[int]*RespawnLoop
	supervisors map[int]string // supervisor pid -> identity
	settled     map[int]bool   // logged supervisor pids already examined
	outputs     int
	// substitutionHold is attached to the next direct loop launch.
	substitutionHold *RespawnLoopSubstitutionHold
}

// RespawnLoop is one respawn-loop process the kit knows of.
type RespawnLoop struct {
	// PID and Identity are recorded at launch (direct start) or when its
	// `started (pid N)` line is first read (start command).
	PID      int
	Identity string
	// Script is the loop script it runs.
	Script string

	// cmd, output and done are set for a loop the test started directly
	// (the test process is its parent).
	cmd      *exec.Cmd
	output   string
	done     chan struct{}
	exitCode int
}

// Direct reports whether the test process is the loop's parent.
func (l *RespawnLoop) Direct() bool { return l.cmd != nil }

// Alive reports whether the loop is still running with its identity.
func (l *RespawnLoop) Alive() bool {
	if l.done != nil {
		select {
		case <-l.done:
			return false
		default:
		}
	}
	return ProcessMatches(l.PID, l.Identity)
}

// Exited reports whether a direct loop has exited and been reaped.
func (l *RespawnLoop) Exited() bool {
	if l.done == nil {
		return !l.Alive()
	}
	select {
	case <-l.done:
		return true
	default:
		return false
	}
}

// Output returns what a direct loop wrote on stdout and stderr.
func (l *RespawnLoop) Output() string {
	if l.output == "" {
		return ""
	}
	return readFileOrEmpty(l.output)
}

// Wait waits up to timeout for a direct loop to exit and returns its exit
// status (-1 when a signal ended it); it fails the test on timeout or for
// a loop the test did not start directly.
func (l *RespawnLoop) Wait(tb testing.TB, timeout time.Duration) int {
	tb.Helper()
	if l.done == nil {
		tb.Fatalf("respawn loop pid %d was not started directly; use WaitGone", l.PID)
	}
	select {
	case <-l.done:
		return l.exitCode
	case <-time.After(timeout):
		tb.Fatalf("respawn loop pid %d did not exit within %s", l.PID, timeout)
		return 0
	}
}

// WaitGone waits up to timeout until the loop no longer runs, failing
// the test on timeout.
func (l *RespawnLoop) WaitGone(tb testing.TB, timeout time.Duration) {
	tb.Helper()
	if l.done != nil {
		l.Wait(tb, timeout)
		return
	}
	WaitProcessGone(tb, l.PID, l.Identity, timeout)
}

// SignalDirect signals an owned direct child through its os/exec Process.
// Detached loops use the existing identity-checked Kill instead.
func (l *RespawnLoop) SignalDirect(tb testing.TB, sig syscall.Signal) {
	tb.Helper()
	if l.cmd == nil {
		tb.Fatal("SignalDirect requires an owned direct loop")
	}
	if err := l.cmd.Process.Signal(sig); err != nil {
		tb.Fatalf("signal direct loop: %v", err)
	}
}

// Kill SIGKILLs the loop after checking its identity and waits until it
// is gone. Its children are not signalled.
func (l *RespawnLoop) Kill(tb testing.TB) {
	tb.Helper()
	if !l.Alive() {
		tb.Fatalf("respawn loop pid %d is not alive with its recorded identity", l.PID)
	}
	if err := syscall.Kill(l.PID, syscall.SIGKILL); err != nil {
		tb.Fatalf("SIGKILL respawn loop pid %d: %v", l.PID, err)
	}
	l.WaitGone(tb, supervisorReapWait)
}

// NewRespawnLoopKit lays out the bin directory under the harness's root
// and registers cleanup. It starts nothing.
func NewRespawnLoopKit(h *SupervisorHarness) *RespawnLoopKit {
	tb := h.tb
	tb.Helper()
	k := &RespawnLoopKit{
		tb:          tb,
		h:           h,
		BinDir:      filepath.Join(h.Root, respawnLoopBinDirName),
		ControlDir:  h.ControlDir,
		LockPath:    filepath.Join(h.ControlDir, RespawnLoopLockName),
		LogPath:     filepath.Join(h.ControlDir, RespawnLoopLogName),
		MarkerPath:  supervise.StopMarkerPath(h.ControlDir),
		scripts:     map[string]bool{},
		binaries:    map[string]bool{h.Bins.RecallHook: true},
		loops:       map[int]*RespawnLoop{},
		supervisors: map[int]string{},
		settled:     map[int]bool{},
	}
	k.LoopScript = filepath.Join(k.BinDir, deploy.RespawnLoopFile)
	k.StartCommand = filepath.Join(k.BinDir, deploy.StartCommandFile)
	if err := os.MkdirAll(k.BinDir, 0o755); err != nil {
		tb.Fatalf("testkit.NewRespawnLoopKit: %v", err)
	}
	for path, content := range map[string][]byte{
		k.LoopScript:   deploy.RespawnLoopScript(),
		k.StartCommand: deploy.StartCommandScript(),
	} {
		if err := WriteExecutable(path, content, 0o755); err != nil {
			tb.Fatalf("testkit.NewRespawnLoopKit: %v", err)
		}
	}
	if err := os.Symlink(h.Bins.RecallHook, filepath.Join(k.BinDir, respawnLoopRecallLink)); err != nil {
		tb.Fatalf("testkit.NewRespawnLoopKit: %v", err)
	}
	k.SetSystemd(RespawnLoopSystemdOptions{Reachable: true})
	tb.Cleanup(k.reap)
	return k
}

// RespawnLoopSystemdOptions controls the optional manager boundary. Legacy
// models systemd 249, before --expand-environment=no; otherwise it models 254.
type RespawnLoopSystemdOptions struct {
	Reachable, RefuseScope, Legacy bool
	// LoadedUnit enables the installed service's stop boundary. RefuseStop
	// models a reachable manager rejecting that request.
	LoadedUnit, RefuseStop bool
	// StopSignalPID observes pending SIGTERM at the first unit query, then
	// resumes this test-owned, SIGSTOPped process. Zero disables observation.
	StopSignalPID int
	// UnitLoadState models an in-memory unit whose load state is not loaded.
	UnitLoadState string
	// MissingClients restricts PATH to required start-command tools only.
	MissingClients bool
	// Hangs ignore TERM, exercising the client's timeout and kill grace.
	HangQuery, FailHelp, HangScope bool
	// LaunchBeforeHang models a timed-out client whose scope already started.
	LaunchBeforeHang bool
}

// RespawnLoopSystemd records only client argv and the two connection variables.
// It never creates a real scope; process ownership stays with RespawnLoopKit.
type RespawnLoopSystemd struct {
	tb  testing.TB
	dir string
	// onlyPath excludes both optional clients, including the real host's.
	onlyPath string
}

// SetSystemd installs stand-ins on the start command's PATH. Call before the
// first start. A kit defaults to reachable modern systemd, with no real bus.
func (k *RespawnLoopKit) SetSystemd(o RespawnLoopSystemdOptions) *RespawnLoopSystemd {
	k.tb.Helper()
	m := &RespawnLoopSystemd{tb: k.tb, dir: filepath.Join(k.h.Root, "systemd-client")}
	if err := os.MkdirAll(filepath.Join(m.dir, "runtime"), 0o700); err != nil {
		k.tb.Fatal(err)
	}
	probeExit, scopeExit, version := 1, 0, 254
	if o.Reachable {
		probeExit = 0
	}
	if o.RefuseScope {
		scopeExit = 1
	}
	if o.Legacy {
		version = 249
	}
	header := "#!/bin/bash\nset -eu\ndir=" + shellQuote(m.dir) + "\n"
	header += `printf '%s\n' "$BASHPID" >> "$dir/client.pids"
hang_client() {
  printf '%s\n' "$1" >> "$dir/hangs"
  exec 8<> "$dir/hang.fifo"
  trap '' TERM
  # A blocking bash builtin creates no sleeper child for timeout to orphan.
  read -r -t 60 -u 8 unused
  exit 98
}
`
	if o.HangQuery || o.HangScope {
		if err := syscall.Mkfifo(filepath.Join(m.dir, "hang.fifo"), 0o600); err != nil {
			k.tb.Fatal(err)
		}
	}
	setsidPath, err := exec.LookPath("setsid")
	if err != nil {
		k.tb.Fatal(err)
	}
	setsidPath, err = filepath.Abs(setsidPath)
	if err != nil {
		k.tb.Fatal(err)
	}
	// Record launch attempts too: loop.lock could hide an exposed second
	// launch by rejecting it before it ever writes a loop start line.
	detach := "#!/bin/bash\nset -eu\ndir=" + shellQuote(m.dir) + "\n" +
		`printf '%s\n' "${RECALL_TEST_SCOPE_ENTERED-direct}" >> "$dir/placements"` + "\nexec " + shellQuote(setsidPath) + " \"$@\"\n"
	if err := WriteExecutable(filepath.Join(m.dir, "setsid"), []byte(detach), 0o755); err != nil {
		k.tb.Fatal(err)
	}
	if o.MissingClients {
		m.onlyPath = filepath.Join(m.dir, "required-tools")
		if err := os.Mkdir(m.onlyPath, 0o700); err != nil {
			k.tb.Fatal(err)
		}
		for _, tool := range []string{"bash", "env", "flock", "setsid", "timeout", "mkdir", "true", "sleep", "rm"} {
			path, err := exec.LookPath(tool)
			if err != nil {
				k.tb.Fatal(err)
			}
			path, err = filepath.Abs(path)
			if err != nil {
				k.tb.Fatal(err)
			}
			if tool == "setsid" {
				path = filepath.Join(m.dir, "setsid")
			}
			if err := os.Symlink(path, filepath.Join(m.onlyPath, tool)); err != nil {
				k.tb.Fatal(err)
			}
		}
	}
	connection := `printf '%s\0' "XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR-}" "DBUS_SESSION_BUS_ADDRESS=${DBUS_SESSION_BUS_ADDRESS-}" > "$dir/connection"` + "\n"
	probe := header + fmt.Sprintf("reachable=%d\nloaded=%t\nrefuse_stop=%t\nload_state=%s\nsignal_pid=%d\n", probeExit, o.LoadedUnit, o.RefuseStop, shellQuote(o.UnitLoadState), o.StopSignalPID) + `case "$*" in
  '--user list-units --all --plain --no-legend recall-supervise.service')
    if ((signal_pid > 0)); then
      pending=0
      while read -r key value rest; do
        case "$key" in
          SigPnd:|ShdPnd:) pending=$((pending | (16#$value & (1 << 14)))) ;;
        esac
      done < "/proc/$signal_pid/status"
      printf '%s\n' "$pending" > "$dir/stop-signal"
      kill -CONT "$signal_pid"
    fi
    printf '%s\0' "$@" '' >> "$dir/unit.argv"
    printf '%s\0' "HOME=$HOME" "PATH=$PATH" "LANG=${LANG-}" "XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR-}" "DBUS_SESSION_BUS_ADDRESS=${DBUS_SESSION_BUS_ADDRESS-}" "STOP_SENTINEL=${STOP_SENTINEL-}" > "$dir/unit.env"
    ((reachable == 0)) || exit 1
    if $loaded; then printf 'recall-supervise.service loaded activating auto-restart recall respawn loop\n'
    elif [[ -n $load_state ]]; then printf 'recall-supervise.service %s inactive dead recall respawn loop\n' "$load_state"; fi
    exit 0 ;;
  '--user --no-block stop recall-supervise.service')
    printf '%s\0' "$@" '' >> "$dir/unit.argv"
    if $refuse_stop; then exit 1; fi
    rm -f -- "$dir/pending-restart"
    exit 0 ;;
esac
printf '%s\0' "$@" '' >> "$dir/probe.argv"
if [[ "$*" != '--user show --property=Version --value' ]]; then
  printf '%s\n' 'test systemctl: unexpected query' >&2
  exit 97
fi
` + connection
	if o.HangQuery {
		probe += "hang_client query\n"
	}
	probe += fmt.Sprintf("exit %d\n", probeExit)
	run := header + fmt.Sprintf("version=%d\nscope_exit=%d\n", version, scopeExit)
	if o.FailHelp {
		run += "if [[ ${1-} == --help ]]; then exit 1; fi\n"
	}
	run += `case "${1-}" in
  --version) printf 'systemd %s\n' "$version"; exit 0 ;;
  --help)
    if ((version >= 254)); then printf '%s\n' ' --expand-environment=BOOL'; fi
    exit 0 ;;
esac
printf '%s\0' "$@" '' >> "$dir/scope.argv"
` + connection + `if ((scope_exit)); then
  printf '%s\n' 'test systemd-run: scope creation refused' >&2
  exit "$scope_exit"
fi
literal=0
while (($#)); do
  case "$1" in
    --expand-environment=no) literal=1; shift ;;
    --user|--scope|--no-ask-password|--quiet|--collect|--unit=*|--slice=*|--description=*) shift ;;
    --) shift; break ;;
    -*) printf '%s\n' 'test systemd-run: unexpected option' >&2; exit 97 ;;
    *) break ;;
  esac
done
if ((version >= 254 && !literal)); then
  printf '%s\n' 'test systemd-run: environment expansion was not disabled' >&2
  exit 97
fi
`
	if o.HangScope {
		if o.LaunchBeforeHang {
			run += `RECALL_TEST_SCOPE_ENTERED=scope INVOCATION_ID=test-manager-invocation DISPLAY=:test-manager "$@"
lock_path=` + shellQuote(k.LockPath) + `
deadline=$((SECONDS + 30))
while ((SECONDS < deadline)); do
  if flock -n -E 75 "$lock_path" true; then
    sleep 0.02
  else
    status=$?
    if ((status == 75)); then break; fi
    exit 97
  fi
done
`
		}
		run += "hang_client scope\n"
	}
	// Model environment a real manager can add. The loop's env -i must drop it.
	run += "RECALL_TEST_SCOPE_ENTERED=scope INVOCATION_ID=test-manager-invocation DISPLAY=:test-manager exec \"$@\"\n"
	for name, script := range map[string]string{"systemctl": probe, "systemd-run": run} {
		if err := WriteExecutable(filepath.Join(m.dir, name), []byte(script), 0o755); err != nil {
			k.tb.Fatal(err)
		}
	}
	k.tb.Cleanup(m.reapClients)
	k.Systemd = m
	// CLI stop uses the same owned client as start-command runs. Keep the
	// unit-query log separate from the existing placement-query assertions.
	basePath, _ := k.h.LookupEnv("PATH")
	k.h.setEnv("PATH=" + m.dir + string(os.PathListSeparator) + basePath)
	return m
}

// UnitCalls returns service-load queries and nonblocking service stops.
// The stand-in rejects any other stop form, including a blocking self-stop.
func (m *RespawnLoopSystemd) UnitCalls() [][]string {
	m.tb.Helper()
	return m.calls("unit.argv")
}

// SupervisorSignalBeforeUnitCalls reports the stopped target's pending
// SIGTERM snapshot at the first query, before its signal handler can run.
func (m *RespawnLoopSystemd) SupervisorSignalBeforeUnitCalls() bool {
	m.tb.Helper()
	data, err := os.ReadFile(filepath.Join(m.dir, "stop-signal"))
	if err != nil {
		m.tb.Fatal(err)
	}
	return strings.TrimSpace(string(data)) == "16384"
}

// UnitEnvironment returns only the named client-environment test fields.
func (m *RespawnLoopSystemd) UnitEnvironment() []string {
	m.tb.Helper()
	return m.readRecord("unit.env")
}

// QueueServiceRestart models a manager's queued RestartSec job after a real
// loop failure. Only the accepted unit stop clears it; no wall timer runs.
func (m *RespawnLoopSystemd) QueueServiceRestart() {
	m.tb.Helper()
	if err := os.WriteFile(filepath.Join(m.dir, "pending-restart"), nil, 0o600); err != nil {
		m.tb.Fatal(err)
	}
}

// ServiceRestartPending reports whether the stand-in still has that job.
func (m *RespawnLoopSystemd) ServiceRestartPending() bool {
	m.tb.Helper()
	_, err := os.Stat(filepath.Join(m.dir, "pending-restart"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		m.tb.Fatal(err)
	}
	return err == nil
}

// ScopeCalls returns the exact argv of every attempted scope creation, excluding
// help/version probes. An empty argument terminates each NUL-delimited record.
func (m *RespawnLoopSystemd) ScopeCalls() [][]string {
	m.tb.Helper()
	return m.calls("scope.argv")
}

// QueryCalls returns the exact argv of every manager reachability query.
func (m *RespawnLoopSystemd) QueryCalls() [][]string {
	m.tb.Helper()
	return m.calls("probe.argv")
}

// ClientHangs returns which injected waits were reached, without timing guesses.
func (m *RespawnLoopSystemd) ClientHangs() []string {
	m.tb.Helper()
	return strings.Fields(readFileOrEmpty(filepath.Join(m.dir, "hangs")))
}

// LaunchPlacements reports every setsid attempt, including attempts the loop
// lock would reject: scope (through the fake manager) or direct (fallback).
func (m *RespawnLoopSystemd) LaunchPlacements() []string {
	m.tb.Helper()
	return strings.Fields(readFileOrEmpty(filepath.Join(m.dir, "placements")))
}

func (m *RespawnLoopSystemd) calls(name string) [][]string {
	m.tb.Helper()
	var calls [][]string
	var args []string
	for _, arg := range m.readRecord(name) {
		if arg == "" {
			calls = append(calls, args)
			args = nil
		} else {
			args = append(args, arg)
		}
	}
	return calls
}

// Reap an injected hanging client even if the start-command backstop fires.
// Validate its script path and start identity before signalling any PID.
func (m *RespawnLoopSystemd) reapClients() {
	for _, value := range strings.Fields(readFileOrEmpty(filepath.Join(m.dir, "client.pids"))) {
		pid, err := strconv.Atoi(value)
		if err != nil {
			m.tb.Errorf("invalid systemd fixture client pid: %v", err)
			continue
		}
		id, err := supervise.ProcessIdentity(pid)
		if err != nil {
			continue // The short-lived client has already exited.
		}
		args, err := ProcessCmdline(pid)
		if err != nil || (!containsString(args, filepath.Join(m.dir, "systemctl")) && !containsString(args, filepath.Join(m.dir, "systemd-run"))) {
			continue // A reused PID or a client already exec'd its launch command.
		}
		if ProcessMatches(pid, id) {
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				m.tb.Errorf("reap systemd fixture client: %v", err)
			}
			WaitProcessGone(m.tb, pid, id, supervisorReapWait)
		}
	}
}

// ClientConnection returns the selected connection values seen by the client.
func (m *RespawnLoopSystemd) ClientConnection() []string {
	m.tb.Helper()
	return m.readRecord("connection")
}

func (m *RespawnLoopSystemd) readRecord(name string) []string {
	m.tb.Helper()
	b, err := os.ReadFile(filepath.Join(m.dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		m.tb.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(b), "\x00"), "\x00")
}

// StartLoop starts the kit's loop script with the harness's hook binary
// and returns at once. See StartLoopScript.
func (k *RespawnLoopKit) StartLoop(timing RespawnLoopTiming, extraEnv ...string) *RespawnLoop {
	k.tb.Helper()
	return k.StartLoopScript(k.LoopScript, timing, extraEnv...)
}

// RespawnLoopSubstitutionHold pauses a real command-substitution shell at
// a selected command, using a DEBUG trap supplied through BASH_ENV. The
// trap waits for a pipe helper whose FD9 is closed; it never changes the
// substitution shell's lock descriptors. Cleanup owns both orphanable processes.
type RespawnLoopSubstitutionHold struct {
	tb        testing.TB
	dir       string
	env       []string
	reader    *os.File
	ShellPID  int
	HelperPID int
	Processes map[int]string // PID -> start identity, populated by Wait
}

// HoldSubstitution configures the next direct loop launch to hold a command
// prefix and, optionally, a function on its call stack. Arm it after startup.
func (k *RespawnLoopKit) HoldSubstitution(command, caller string) *RespawnLoopSubstitutionHold {
	k.tb.Helper()
	h := &RespawnLoopSubstitutionHold{tb: k.tb, dir: k.tb.TempDir(), Processes: map[int]string{}}
	// Only the read end is inherited, as FD3. os.Pipe makes both ends
	// close-on-exec, so the test process alone owns the writer. Its death
	// gives the helper EOF even if the helper has not started reading yet.
	reader, writer, err := os.Pipe()
	if err != nil {
		k.tb.Fatal(err)
	}
	h.reader = reader
	k.tb.Cleanup(func() {
		_ = reader.Close()
		_ = writer.Close()
	})
	for name, content := range map[string]string{
		"helper": `#!/bin/sh
printf '%s %s\n' "$1" "$$" > "$RECALL_TEST_SUBSTITUTION_DIR/ready"
read -r release <&3
`,
		"env": `recall_test_substitution_hold() {
    if ((BASH_SUBSHELL > 0)) &&
        [[ $1 == "$RECALL_TEST_SUBSTITUTION_COMMAND "* ]] &&
        [[ -z $RECALL_TEST_SUBSTITUTION_CALLER || " $2 " == *" $RECALL_TEST_SUBSTITUTION_CALLER "* ]] &&
        [[ -e $RECALL_TEST_SUBSTITUTION_DIR/armed ]]; then
        "$RECALL_TEST_SUBSTITUTION_DIR/helper" "$BASHPID" 9>&-
    fi
    return 0
}
set -T
trap 'recall_test_substitution_hold "$BASH_COMMAND" "${FUNCNAME[*]}"' DEBUG
`,
	} {
		if err := WriteExecutable(filepath.Join(h.dir, name), []byte(content), 0o700); err != nil {
			k.tb.Fatal(err)
		}
	}
	h.env = []string{
		"BASH_ENV=" + filepath.Join(h.dir, "env"),
		"RECALL_TEST_SUBSTITUTION_DIR=" + h.dir,
		"RECALL_TEST_SUBSTITUTION_COMMAND=" + command,
		"RECALL_TEST_SUBSTITUTION_CALLER=" + caller,
	}
	k.tb.Cleanup(func() {
		for pid, id := range h.Processes {
			if ProcessMatches(pid, id) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		for pid, id := range h.Processes {
			WaitProcessGone(k.tb, pid, id, supervisorReapWait)
		}
	})
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.substitutionHold != nil {
		k.tb.Fatal("respawn loop already has a substitution hold awaiting launch")
	}
	k.substitutionHold = h
	return h
}

// Arm enables the hold for the next matching command substitution.
func (h *RespawnLoopSubstitutionHold) Arm() {
	h.tb.Helper()
	if err := WriteFileAtomic(filepath.Join(h.dir, "armed"), nil, 0o600); err != nil {
		h.tb.Fatal(err)
	}
}

// Wait records the held substitution and its helper before the loop can
// be killed, checking their parentage so a hold in the loop itself fails.
func (h *RespawnLoopSubstitutionHold) Wait(loop *RespawnLoop, timeout time.Duration) {
	h.tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ready := readFileOrEmpty(filepath.Join(h.dir, "ready"))
		if n, err := fmt.Sscanf(ready, "%d %d\n", &h.ShellPID, &h.HelperPID); n == 2 && err == nil {
			for _, pid := range []int{h.ShellPID, h.HelperPID} {
				id, err := supervise.ProcessIdentity(pid)
				if err != nil {
					h.tb.Fatalf("held process %d: %v", pid, err)
				}
				h.Processes[pid] = id
			}
			for pid, parent := range map[int]int{h.ShellPID: loop.PID, h.HelperPID: h.ShellPID} {
				st, err := ReadProcStat(pid)
				if err != nil || st.PPID != parent {
					h.tb.Fatalf("held process %d: stat %+v, err %v; want parent %d", pid, st, err, parent)
				}
			}
			return
		}
		if loop.Exited() || !time.Now().Before(deadline) {
			h.tb.Fatalf("loop %d never reached substitution hold (exited %t, ready %q)\noutput: %s", loop.PID, loop.Exited(), ready, loop.Output())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// StartLoopScript starts `script <hook binary>` as the test's own child
// in a new session (setsid), with the harness's environment, timing's
// overrides and extraEnv, stdin on /dev/null and stdout and stderr in a
// test-owned file. It records the PID and identity at launch and returns
// at once; WaitStarted waits for its start line.
func (k *RespawnLoopKit) StartLoopScript(script string, timing RespawnLoopTiming, extraEnv ...string) *RespawnLoop {
	k.tb.Helper()
	return k.startLoop(script, k.h.Bins.RecallHook, timing, extraEnv)
}

// StartLoopBinary starts the kit's loop script like StartLoop, but with
// bin (a test-owned stand-in for recall) as the binary it runs as `bin
// supervise run`. bin must never be a production recall build: one would
// run the real nvidia-smi.
func (k *RespawnLoopKit) StartLoopBinary(bin string, timing RespawnLoopTiming, extraEnv ...string) *RespawnLoop {
	k.tb.Helper()
	return k.startLoop(k.LoopScript, bin, timing, extraEnv)
}

// serviceCommand reads the unit's limited command form: a quoted executable
// followed by literal words, or the unit's guarded stop shell. It rejects
// other systemd syntax and substitutes only the manager-provided main PID.
func (k *RespawnLoopKit) serviceCommand(key, mainPID string) []string {
	k.tb.Helper()
	unit := strings.ReplaceAll(string(deploy.ServiceUnitTemplate()), deploy.AutostartBinDirPlaceholder, k.BinDir)
	for _, line := range strings.Split(unit, "\n") {
		value, ok := strings.CutPrefix(line, key+"=")
		if !ok {
			continue
		}
		if key == "ExecStop" {
			match := regexp.MustCompile(`^/bin/sh -c '([^']+)' sh "\$\{MAINPID\}" "([^"]+)" supervise stop$`).FindStringSubmatch(value)
			if match == nil || !filepath.IsAbs(match[2]) {
				k.tb.Fatalf("unsupported service %s command %q", key, value)
			}
			return []string{"/bin/sh", "-c", strings.ReplaceAll(match[1], "$$", "$"), "sh", mainPID, match[2], "supervise", "stop"}
		}
		match := regexp.MustCompile(`^"([^"]+)"((?: [a-z-]+)*)$`).FindStringSubmatch(value)
		if match == nil || !filepath.IsAbs(match[1]) {
			k.tb.Fatalf("unsupported service %s command %q", key, value)
		}
		return append([]string{match[1]}, strings.Fields(match[2])...)
	}
	k.tb.Fatalf("service unit has no %s command", key)
	return nil
}

// StartServiceCommand runs the rendered unit's ExecStart in the foreground.
// It uses the real start/loop scripts and the harness's test-only recall,
// with the usual process cleanup; it never contacts the real user manager.
func (k *RespawnLoopKit) StartServiceCommand() *RespawnLoop {
	k.tb.Helper()
	return k.startLoopCommand(k.LoopScript, filepath.Join(k.BinDir, respawnLoopRecallLink),
		RespawnLoopTiming{}, nil, k.serviceCommand("ExecStart", ""))
}

// RunServiceStop runs the rendered unit's ExecStop against its installed
// recall symlink, with the harness's environment and process ownership.
func (k *RespawnLoopKit) RunServiceStop(timeout time.Duration, mainPID int) SupervisorCLIResult {
	k.tb.Helper()
	var pid string
	if mainPID > 0 {
		pid = strconv.Itoa(mainPID)
	}
	argv := k.serviceCommand("ExecStop", pid)
	began := time.Now()
	p := k.h.startBinary(argv[0], argv[1:]...)
	code := p.Wait(k.tb, timeout)
	return SupervisorCLIResult{PID: p.PID, Stdout: p.Stdout(), Stderr: p.Stderr(), ExitCode: code, Elapsed: time.Since(began)}
}

func (k *RespawnLoopKit) startLoop(script, bin string, timing RespawnLoopTiming, extraEnv []string) *RespawnLoop {
	k.tb.Helper()
	return k.startLoopCommand(script, bin, timing, extraEnv, []string{script, bin})
}

func (k *RespawnLoopKit) startLoopCommand(script, bin string, timing RespawnLoopTiming, extraEnv []string, argv []string) *RespawnLoop {
	k.tb.Helper()
	k.mu.Lock()
	k.scripts[script] = true
	k.binaries[bin] = true
	k.outputs++
	outPath := filepath.Join(k.h.Root, respawnLoopOutputPrefix+strconv.Itoa(k.outputs))
	hold := k.substitutionHold
	k.substitutionHold = nil
	k.mu.Unlock()
	if hold != nil {
		defer hold.reader.Close()
		extraEnv = append(append([]string(nil), hold.env...), extraEnv...)
	}
	out, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		k.tb.Fatalf("create loop output file: %v", err)
	}
	defer out.Close()
	cmd := exec.Command(argv[0], argv[1:]...)
	if hold != nil {
		cmd.ExtraFiles = []*os.File{hold.reader}
	}
	cmd.Env = mergeEnv(k.h.Env(), append(timing.Env(), extraEnv...))
	k.requireSupervisedSidecarEnv(script, cmd.Env)
	cmd.Dir = k.h.Root
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL}
	if err := startRetryingTextBusy(cmd); err != nil {
		k.tb.Fatalf("start respawn loop %s: %v", script, err)
	}
	l := &RespawnLoop{PID: cmd.Process.Pid, Script: script, cmd: cmd, output: outPath, done: make(chan struct{})}
	l.Identity, _ = supervise.ProcessIdentity(l.PID) // "" if it already exited; Wait reaps it either way
	k.mu.Lock()
	k.loops[l.PID] = l
	k.mu.Unlock()
	go func() {
		_ = cmd.Wait()
		l.exitCode = cmd.ProcessState.ExitCode()
		close(l.done)
	}()
	return l
}

// requireSupervisedSidecarEnv fails the test, before what runs at path
// starts, when the supervisor its loop would run (under env) would give
// serve an endpoint on a live sidecar: checkSupervisedSidecarEnv on the
// supervisor config env names. That is the only sidecar check here.
// CheckSidecarEnv on env would check nothing that reaches recall: the
// start command hands its loop a minimal environment carrying no sidecar
// variable (RespawnLoopCarriedEnv), a direct loop's supervisor reads
// neither, and serve's endpoints come from the config's ports. A test
// passes the start command emptied endpoints to show they are not
// carried.
func (k *RespawnLoopKit) requireSupervisedSidecarEnv(path string, env []string) {
	k.tb.Helper()
	if err := checkSupervisedSidecarEnv(env); err != nil {
		k.tb.Fatalf("start %s: %v", path, err)
	}
}

// WaitStarted waits until the loop log holds l's `started (pid N)` line
// and returns the line. It fails the test if l exits first or the line
// does not appear within timeout.
func (k *RespawnLoopKit) WaitStarted(l *RespawnLoop, timeout time.Duration) string {
	k.tb.Helper()
	want := fmt.Sprintf("started (pid %d)", l.PID)
	deadline := time.Now().Add(timeout)
	for {
		for _, line := range k.LogLines() {
			if strings.Contains(line, want) {
				return line
			}
		}
		if l.Exited() {
			k.tb.Fatalf("respawn loop pid %d exited before its start line\noutput: %s\nloop log:\n%s", l.PID, l.Output(), k.Log())
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("respawn loop pid %d logged no start line within %s\nloop log:\n%s", l.PID, timeout, k.Log())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// StartCommandResult is one finished start-command run.
type StartCommandResult struct {
	PID      int
	ExitCode int
	Stdout   string
	Stderr   string
	// LockHeldAtExit is whether some process held the loop lock when the
	// command had just exited (probed before anything else is read).
	LockHeldAtExit bool
	// Loop is the loop it started (nil when it started none).
	Loop *RespawnLoop
}

// RunStartCommand runs the kit's start command with no argument. See
// RunStartCommandAt.
func (k *RespawnLoopKit) RunStartCommand(extraEnv ...string) StartCommandResult {
	k.tb.Helper()
	return k.RunStartCommandAt(k.StartCommand, extraEnv...)
}

// RunStartCommandAt runs the start command at path, with no argument and
// the harness's environment plus extraEnv, to completion. When its stdout
// says it started a loop, it waits for that loop's start line in the log
// and records the loop (its script is the recall-supervise-loop beside
// path).
func (k *RespawnLoopKit) RunStartCommandAt(path string, extraEnv ...string) StartCommandResult {
	k.tb.Helper()
	return k.runStarting(exec.Command(path), path, extraEnv)
}

// RunStartCommandArgs runs the kit's start command with args (it takes
// none; this is for its usage refusal). See RunStartCommandAt.
func (k *RespawnLoopKit) RunStartCommandArgs(args []string, extraEnv ...string) StartCommandResult {
	k.tb.Helper()
	return k.runStarting(exec.Command(k.StartCommand, args...), k.StartCommand, extraEnv)
}

// RunRestartCommand runs the documented restart step as one shell command
// line, `<BinDir>/recall supervise stop && <StartCommand>` (install prints
// exactly this form), with nothing between the two. The result is the
// line's: its exit status, the output of both commands, and the loop the
// start command started. See RunStartCommandAt.
func (k *RespawnLoopKit) RunRestartCommand(extraEnv ...string) StartCommandResult {
	k.tb.Helper()
	cmd := exec.Command("/bin/sh", "-c", `"$1" supervise stop && "$2"`, "sh",
		filepath.Join(k.BinDir, respawnLoopRecallLink), k.StartCommand)
	return k.runStarting(cmd, k.StartCommand, extraEnv)
}

// runStarting runs cmd, which runs the start command at startPath, to
// completion (see RunStartCommandAt).
func (k *RespawnLoopKit) runStarting(cmd *exec.Cmd, startPath string, extraEnv []string) StartCommandResult {
	k.tb.Helper()
	script := filepath.Join(filepath.Dir(startPath), deploy.RespawnLoopFile)
	k.mu.Lock()
	k.scripts[script] = true
	k.binaries[filepath.Join(filepath.Dir(startPath), respawnLoopRecallLink)] = true
	known := map[int]bool{}
	for pid := range k.loops {
		known[pid] = true
	}
	k.mu.Unlock()
	for _, pid := range k.loggedPIDs(respawnLoopStartedRe) {
		known[pid] = true
	}

	cmd.Env = mergeEnv(k.h.Env(), extraEnv)
	// The harness builds its environment from scratch. Pin manager discovery too,
	// and always shadow both optional clients, including for installed scripts.
	var callerPath string
	for _, entry := range cmd.Env {
		if value, ok := strings.CutPrefix(entry, "PATH="); ok {
			callerPath = value
		}
	}
	clientPath := k.Systemd.dir + ":" + callerPath
	if k.Systemd.onlyPath != "" {
		clientPath = k.Systemd.onlyPath
	}
	cmd.Env = mergeEnv(cmd.Env, []string{
		"PATH=" + clientPath,
		"XDG_RUNTIME_DIR=" + filepath.Join(k.Systemd.dir, "runtime"),
		"DBUS_SESSION_BUS_ADDRESS=unix:path=" + filepath.Join(k.Systemd.dir, "runtime", "bus"),
	})
	k.requireSupervisedSidecarEnv(startPath, cmd.Env)
	cmd.Dir = k.h.Root
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	cmd.WaitDelay = respawnLoopStartTimeout
	if err := startRetryingTextBusy(cmd); err != nil {
		k.tb.Fatalf("start %s: %v", startPath, err)
	}
	res := StartCommandResult{PID: cmd.Process.Pid}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(respawnLoopStartTimeout):
		_ = cmd.Process.Kill()
		<-done
		k.tb.Fatalf("%s did not return within %s", startPath, respawnLoopStartTimeout)
	}
	res.LockHeldAtExit = k.LockHeld()
	res.ExitCode = cmd.ProcessState.ExitCode()
	res.Stdout, res.Stderr = stdout.String(), stderr.String()
	if !strings.Contains(res.Stdout, RespawnLoopStartedFragment) {
		return res
	}
	deadline := time.Now().Add(respawnLoopStartTimeout)
	for res.Loop == nil {
		for _, pid := range k.loggedPIDs(respawnLoopStartedRe) {
			if !known[pid] {
				res.Loop = k.recordLoggedLoop(pid, script)
				break
			}
		}
		if res.Loop != nil {
			break
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("%s reported a started loop but the loop log has no new start line within %s\nloop log:\n%s",
				startPath, respawnLoopStartTimeout, k.Log())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
	return res
}

// recordLoggedLoop records loop pid read from a start line. Its identity
// is recorded only when its command line names script; a loop already
// gone is recorded without one (it is reported, never signalled).
func (k *RespawnLoopKit) recordLoggedLoop(pid int, script string) *RespawnLoop {
	l := &RespawnLoop{PID: pid, Script: script}
	if id, err := supervise.ProcessIdentity(pid); err == nil {
		if args, err := ProcessCmdline(pid); err == nil && containsString(args, script) {
			l.Identity = id
		} else {
			k.tb.Errorf("pid %d from the loop log runs %q, not the loop script %s; it is not tracked", pid, args, script)
		}
	}
	k.mu.Lock()
	if existing, ok := k.loops[pid]; ok {
		l = existing
	} else {
		k.loops[pid] = l
	}
	k.mu.Unlock()
	return l
}

// Log returns the loop log's content ("" when absent).
func (k *RespawnLoopKit) Log() string { return readFileOrEmpty(k.LogPath) }

// LogLines returns the loop log's lines.
func (k *RespawnLoopKit) LogLines() []string {
	text := strings.TrimRight(k.Log(), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

// WaitLog waits until the loop log contains want and returns the log; it
// fails the test after timeout.
func (k *RespawnLoopKit) WaitLog(want string, timeout time.Duration) string {
	k.tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		k.scan()
		if log := k.Log(); strings.Contains(log, want) {
			return log
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("loop log never contained %q within %s\nloop log:\n%s", want, timeout, k.Log())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// SupervisorLaunches returns the PIDs of every `launched recall supervise
// run (pid N)` line in the log, oldest first, recording each supervisor
// still alive.
func (k *RespawnLoopKit) SupervisorLaunches() []int {
	k.tb.Helper()
	k.scan()
	return k.loggedPIDs(respawnLoopLaunchedRe)
}

// WaitSupervisorLaunch waits until the log holds more than n supervisor
// launches and returns launch n's PID (0-based) once its identity is
// recorded or it is gone.
func (k *RespawnLoopKit) WaitSupervisorLaunch(n int, timeout time.Duration) int {
	k.tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if launches := k.SupervisorLaunches(); len(launches) > n {
			return launches[n]
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("loop log has no supervisor launch #%d within %s\nloop log:\n%s", n+1, timeout, k.Log())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// RespawnLoopExit is a supervisor exit the loop logged together with the
// backoff it waits before its next launch.
type RespawnLoopExit struct {
	PID int
	// Line is the log line from "recall respawn loop:" on; Outcome is its
	// "exited with status N" or "was killed by signal N (SIGNAME)" part.
	Line, Outcome string
	// Backoff is the delay the loop waits before its next launch.
	Backoff time.Duration
	// SeenAt is when the kit read the line (from WaitSupervisorExit: first
	// read it). The loop's backoff began before it.
	SeenAt time.Time
}

// SupervisorExits returns every supervisor exit the live loop log records
// with the backoff that follows it, oldest first, each seen now.
func (k *RespawnLoopKit) SupervisorExits() []RespawnLoopExit {
	k.tb.Helper()
	return k.parseExits(k.Log(), time.Now())
}

// parseExits returns every supervisor exit line in log, oldest first,
// each seen at seen.
func (k *RespawnLoopKit) parseExits(log string, seen time.Time) []RespawnLoopExit {
	k.tb.Helper()
	var exits []RespawnLoopExit
	for _, m := range respawnLoopExitRe.FindAllStringSubmatch(log, -1) {
		pid, err := strconv.Atoi(m[1])
		if err != nil {
			k.tb.Fatalf("loop exit line %q: pid %q: %v", m[0], m[1], err)
		}
		backoff, err := time.ParseDuration(m[3])
		if err != nil {
			k.tb.Fatalf("loop exit line %q: backoff %q is not a duration: %v", m[0], m[3], err)
		}
		exits = append(exits, RespawnLoopExit{PID: pid, Line: m[0], Outcome: m[2], Backoff: backoff, SeenAt: seen})
	}
	return exits
}

// WaitSupervisorExit waits until the loop log records supervisor pid's
// exit (the first exit line for pid after pid's last launch line) and the
// backoff that follows, and returns it. timeout is a backstop for however
// long the supervisor takes to exit; at it the test fails, showing the
// loop log and the output of every loop the test started directly.
func (k *RespawnLoopKit) WaitSupervisorExit(pid int, timeout time.Duration) RespawnLoopExit {
	k.tb.Helper()
	launched := fmt.Sprintf("launched recall supervise run (pid %d)\n", pid)
	deadline := time.Now().Add(timeout)
	for {
		log := k.Log()
		from := strings.LastIndex(log, launched)
		if from < 0 {
			from = 0 // its launch line was rotated out of the live log
		}
		for _, exit := range k.parseExits(log[from:], time.Now()) {
			if exit.PID == pid {
				return exit
			}
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("loop log records no exit of supervisor pid %d followed by a backoff within %s\nloop log:\n%s%s",
				pid, timeout, k.Log(), k.directOutputs())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// WaitSupervisorRelaunch waits for the first supervisor launch the loop
// logs after exit's line and returns its PID once its identity is recorded
// or it is gone (as WaitSupervisorLaunch does). The window follows the
// loop's backoff schedule: it opens when exit's line was read and lasts
// exit.Backoff plus slack, which covers a loaded host scheduling the
// backoff wait and the launch. The test fails if the window closes first,
// or if exit's line has left the live log (a rotation).
func (k *RespawnLoopKit) WaitSupervisorRelaunch(exit RespawnLoopExit, slack time.Duration) int {
	k.tb.Helper()
	window := exit.Backoff + slack
	deadline := exit.SeenAt.Add(window)
	for {
		log := k.Log()
		i := strings.Index(log, exit.Line)
		if i < 0 {
			k.tb.Fatalf("supervisor pid %d's exit line %q is no longer in the live loop log\nloop log:\n%s", exit.PID, exit.Line, log)
		}
		if m := respawnLoopLaunchedRe.FindStringSubmatch(log[i+len(exit.Line):]); m != nil {
			pid, err := strconv.Atoi(m[1])
			if err != nil {
				k.tb.Fatalf("loop launch line %q: %v", m[0], err)
			}
			k.scan()
			return pid
		}
		if !time.Now().Before(deadline) {
			k.tb.Fatalf("loop log has no supervisor launch within %s (backoff %s + slack %s) of reading supervisor pid %d's exit\nloop log:\n%s%s",
				window, exit.Backoff, slack, exit.PID, log, k.directOutputs())
		}
		time.Sleep(respawnLoopWaitPoll)
	}
}

// directOutputs returns, for a failure message, the output of every loop
// the test started directly ("" when there is none).
func (k *RespawnLoopKit) directOutputs() string {
	var b strings.Builder
	for _, l := range k.Loops() {
		if l.Direct() {
			fmt.Fprintf(&b, "\nloop pid %d output:\n%s", l.PID, l.Output())
		}
	}
	return b.String()
}

// SupervisorIdentity returns supervisor pid's recorded identity ("" when
// it was gone before it could be recorded).
func (k *RespawnLoopKit) SupervisorIdentity(pid int) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.supervisors[pid]
}

// SupervisorAlive reports whether supervisor pid is alive with its
// recorded identity.
func (k *RespawnLoopKit) SupervisorAlive(pid int) bool {
	return ProcessMatches(pid, k.SupervisorIdentity(pid))
}

// KillSupervisor SIGKILLs supervisor pid after checking its recorded
// identity, and waits until it is gone.
func (k *RespawnLoopKit) KillSupervisor(pid int) {
	k.tb.Helper()
	id := k.SupervisorIdentity(pid)
	if !ProcessMatches(pid, id) {
		k.tb.Fatalf("supervisor pid %d is not alive with a recorded identity", pid)
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		k.tb.Fatalf("SIGKILL supervisor pid %d: %v", pid, err)
	}
	WaitProcessGone(k.tb, pid, id, supervisorReapWait)
}

// LockHeld reports whether some process holds the loop lock: a
// non-blocking exclusive flock on it fails. An absent lock file is not
// held. The probe never creates the file and releases at once.
func (k *RespawnLoopKit) LockHeld() bool {
	k.tb.Helper()
	f, err := os.Open(k.LockPath)
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	if err != nil {
		k.tb.Fatalf("open loop lock: %v", err)
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return true
	}
	if err != nil {
		k.tb.Fatalf("probe loop lock: %v", err)
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false
}

// Loops returns every loop the kit knows of, by PID.
func (k *RespawnLoopKit) Loops() []*RespawnLoop {
	k.scan()
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make([]*RespawnLoop, 0, len(k.loops))
	for _, l := range k.loops {
		out = append(out, l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

// loggedPIDs returns the PIDs of every log line matching re, in order.
func (k *RespawnLoopKit) loggedPIDs(re *regexp.Regexp) []int {
	var pids []int
	for _, m := range re.FindAllStringSubmatch(k.Log(), -1) {
		if pid, err := strconv.Atoi(m[1]); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

// scan records every logged loop and supervisor not yet recorded.
func (k *RespawnLoopKit) scan() {
	k.mu.Lock()
	// known: every loop recorded; parents: those alive with their
	// recorded identity, whose children are supervisors of ours.
	known, parents := map[int]bool{}, map[int]bool{}
	for pid, l := range k.loops {
		known[pid] = true
		if l.Alive() {
			parents[pid] = true
		}
	}
	scripts := make([]string, 0, len(k.scripts))
	for s := range k.scripts {
		scripts = append(scripts, s)
	}
	binaries := make([]string, 0, len(k.binaries))
	for b := range k.binaries {
		binaries = append(binaries, b)
	}
	k.mu.Unlock()

	for _, pid := range k.loggedPIDs(respawnLoopStartedRe) {
		if known[pid] {
			continue
		}
		args, err := ProcessCmdline(pid)
		for _, s := range scripts {
			if err == nil && containsString(args, s) {
				if l := k.recordLoggedLoop(pid, s); l.Alive() {
					parents[pid] = true
				}
				known[pid] = true
				break
			}
		}
	}

	for _, pid := range k.loggedPIDs(respawnLoopLaunchedRe) {
		k.mu.Lock()
		done := k.settled[pid]
		k.mu.Unlock()
		if done {
			continue
		}
		deadline := time.Now().Add(respawnLoopIdentityWait)
		for {
			id, ok, gone := supervisorIdentity(pid, parents, binaries)
			if ok || gone || !time.Now().Before(deadline) {
				k.mu.Lock()
				if ok {
					k.supervisors[pid] = id
				}
				// Settled either way: a PID still unconfirmed after the
				// wait names a process that is not a supervisor of ours
				// (the logged one exited and its PID was reused).
				k.settled[pid] = true
				k.mu.Unlock()
				break
			}
			time.Sleep(respawnLoopWaitPoll)
		}
	}
}

// supervisorIdentity returns pid's identity when pid is ours: a child of a
// loop the kit recorded that is alive with its identity (parents), or a process running `... supervise run` whose
// executable is one of binaries (the same file as /proc/<pid>/exe, or
// argv[0] naming it exactly, for a binary since replaced by rename). A
// command line alone never qualifies, so a supervisor the kit did not
// start (another installation's on this machine) is never matched. gone
// is true when pid no longer runs.
func supervisorIdentity(pid int, parents map[int]bool, binaries []string) (id string, ok, gone bool) {
	id, err := supervise.ProcessIdentity(pid)
	if err != nil {
		return "", false, true
	}
	st, err := ReadProcStat(pid)
	if err == nil && parents[st.PPID] {
		return id, true, false
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil || !bytes.HasSuffix(raw, []byte(respawnLoopSupervisorCL)) {
		return "", false, false
	}
	argv0, _, _ := bytes.Cut(raw, []byte{0})
	exe, exeErr := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	for _, bin := range binaries {
		if string(argv0) == bin {
			return id, true, false
		}
		if exeErr != nil {
			continue
		}
		if info, err := os.Stat(bin); err == nil && os.SameFile(exe, info) {
			return id, true, false
		}
	}
	return "", false, false
}

// reap is the kit's cleanup (see the file comment).
func (k *RespawnLoopKit) reap() {
	k.scan()
	loops := k.Loops()
	var live []*RespawnLoop
	for _, l := range loops {
		if l.Alive() {
			_ = syscall.Kill(l.PID, syscall.SIGSTOP)
			live = append(live, l)
		}
	}
	victims := map[int]string{}
	for _, l := range live {
		for pid, id := range ProcessDescendants(l.PID) {
			victims[pid] = id
		}
	}
	for _, l := range live {
		if l.Alive() {
			_ = syscall.Kill(l.PID, syscall.SIGKILL)
		}
	}
	for _, l := range live {
		deadline := time.Now().Add(supervisorReapWait)
		for l.Alive() && time.Now().Before(deadline) {
			time.Sleep(supervisorHarnessPoll)
		}
		if l.Alive() {
			k.tb.Errorf("cleanup: respawn loop pid %d still alive after SIGKILL", l.PID)
		}
	}
	k.scan()
	k.mu.Lock()
	for pid, id := range k.supervisors {
		victims[pid] = id
	}
	k.mu.Unlock()
	killed := map[int]string{}
	for pid, id := range victims {
		if ProcessMatches(pid, id) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			killed[pid] = id
		}
	}
	for pid, id := range killed {
		deadline := time.Now().Add(supervisorReapWait)
		for ProcessMatches(pid, id) && time.Now().Before(deadline) {
			time.Sleep(supervisorHarnessPoll)
		}
		if ProcessMatches(pid, id) {
			k.tb.Errorf("cleanup: pid %d still alive after SIGKILL", pid)
		}
	}
	k.mu.Lock()
	loopPIDs := make([]int, 0, len(loops))
	for _, l := range loops {
		loopPIDs = append(loopPIDs, l.PID)
	}
	supPIDs := make([]int, 0, len(k.supervisors))
	for pid := range k.supervisors {
		supPIDs = append(supPIDs, pid)
	}
	k.mu.Unlock()
	sort.Ints(loopPIDs)
	sort.Ints(supPIDs)
	k.tb.Logf("respawn loop kit: loops %v, supervisors %v, live loops at cleanup %d, processes killed at cleanup %d",
		loopPIDs, supPIDs, len(live), len(killed))
}

// startRetryingTextBusy starts cmd, retrying while exec fails with
// ETXTBSY. A script a test wrote just before with a plain os.WriteFile,
// not WriteExecutable (which NewRespawnLoopKit uses), can be briefly
// "busy": a process forked concurrently by a parallel test inherits the
// write descriptor until that child execs, which closes it.
func startRetryingTextBusy(cmd *exec.Cmd) error {
	deadline := time.Now().Add(respawnLoopTextBusyWait)
	for {
		err := cmd.Start()
		if err == nil || !errors.Is(err, syscall.ETXTBSY) || !time.Now().Before(deadline) {
			return err
		}
		time.Sleep(respawnLoopWaitPoll)
		// A failed Start leaves cmd unusable; rebuild it with the same
		// settings.
		fresh := exec.Command(cmd.Path, cmd.Args[1:]...)
		fresh.Env, fresh.Dir = cmd.Env, cmd.Dir
		fresh.Stdin, fresh.Stdout, fresh.Stderr = cmd.Stdin, cmd.Stdout, cmd.Stderr
		fresh.ExtraFiles = cmd.ExtraFiles
		fresh.SysProcAttr, fresh.WaitDelay = cmd.SysProcAttr, cmd.WaitDelay
		*cmd = *fresh
	}
}

// mergeEnv returns base with every "NAME=value" in extra set, a later
// entry replacing an earlier one for the same name.
func mergeEnv(base, extra []string) []string {
	out := append([]string(nil), base...)
	for _, kv := range extra {
		name, _, _ := strings.Cut(kv, "=")
		kept := out[:0]
		for _, e := range out {
			if n, _, _ := strings.Cut(e, "="); n != name {
				kept = append(kept, e)
			}
		}
		out = append(kept, kv)
	}
	return out
}

func containsString(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

// ProcStat is the part of /proc/<pid>/stat the loop tests read.
type ProcStat struct {
	State                  byte
	PPID, PGID, SID, TTYNr int
}

// ReadProcStat reads pid's /proc/<pid>/stat.
func ReadProcStat(pid int) (ProcStat, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ProcStat{}, err
	}
	// The command name (field 2) is parenthesised and may hold spaces.
	i := bytes.LastIndexByte(raw, ')')
	if i < 0 {
		return ProcStat{}, fmt.Errorf("/proc/%d/stat: malformed", pid)
	}
	f := strings.Fields(string(raw[i+1:]))
	if len(f) < 5 || len(f[0]) != 1 {
		return ProcStat{}, fmt.Errorf("/proc/%d/stat: malformed", pid)
	}
	st := ProcStat{State: f[0][0]}
	for j, dst := range []*int{&st.PPID, &st.PGID, &st.SID, &st.TTYNr} {
		v, err := strconv.Atoi(f[j+1])
		if err != nil {
			return ProcStat{}, fmt.Errorf("/proc/%d/stat: %w", pid, err)
		}
		*dst = v
	}
	return st, nil
}

// ProcessDescendants returns every live descendant of pid (children,
// their children, ...) with its start identity, read from /proc. A
// process that exits mid-scan is left out.
func ProcessDescendants(pid int) map[int]string {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	children := map[int][]int{}
	for _, e := range entries {
		p, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		st, err := ReadProcStat(p)
		if err != nil {
			continue
		}
		children[st.PPID] = append(children[st.PPID], p)
	}
	out := map[int]string{}
	queue := []int{pid}
	for len(queue) > 0 {
		p := queue[0]
		queue = queue[1:]
		for _, c := range children[p] {
			if _, seen := out[c]; seen {
				continue
			}
			if id, err := supervise.ProcessIdentity(c); err == nil {
				out[c] = id
				queue = append(queue, c)
			}
		}
	}
	return out
}

// ProcessHoldsFile reports whether one of pid's open descriptors is the
// file at path (same device and inode).
func ProcessHoldsFile(pid int, path string) (bool, error) {
	want, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		got, err := os.Stat(filepath.Join(fdDir, e.Name()))
		if err != nil {
			continue // closed since the listing, or not a file
		}
		if os.SameFile(want, got) {
			return true, nil
		}
	}
	return false, nil
}

// ProcessFDTarget returns where pid's descriptor fd points
// (readlink /proc/<pid>/fd/<fd>).
func ProcessFDTarget(pid, fd int) (string, error) {
	return os.Readlink(fmt.Sprintf("/proc/%d/fd/%d", pid, fd))
}

// ProcessEnviron returns pid's initial environment
// (/proc/<pid>/environ), one "NAME=value" per entry, sorted.
func ProcessEnviron(pid int) ([]string, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		return nil, err
	}
	var env []string
	for _, e := range strings.Split(string(raw), "\x00") {
		if e != "" {
			env = append(env, e)
		}
	}
	sort.Strings(env)
	return env, nil
}

// ProcessCmdline returns pid's argv (/proc/<pid>/cmdline).
func ProcessCmdline(pid int) ([]string, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return nil, err
	}
	return strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00"), nil
}
