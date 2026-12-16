package supervise_test

// Scope: recall's respawn loop and start command as processes. Every test runs the tracked loop script
// (deploy/recall-supervise-loop) or start command
// (deploy/recall-supervise-start) through testkit's RespawnLoopKit, which
// points them at the SupervisorHarness's test-owned HOME, XDG and control
// directories (so the loop's lock, log and stop marker are test-owned),
// runs the harness's hook binary as `recall supervise run` and the fake as
// serve on a PickSupervisorPort port, and reaps every loop, supervisor and serve
// it started in cleanup. Direct loops run with scaled test timing (the
// RECALL_TEST_LOOP_* overrides); no test waits a production delay longer
// than the 2 s initial one. A relaunch is awaited within the backoff the
// loop logged with the supervisor's exit (plus scheduling slack), counted
// from that exit line, not from a kill; other waits are backstops.
// Covered here:
//
//   - a second loop on the same lock exits at once (exit 3, within the
//     loop's short lock wait) and starts nothing;
//   - a SIGKILLed supervisor's exit is logged with the initial backoff,
//     it is relaunched once that has passed, and the new one adopts serve:
//     serve's PID is unchanged and exactly one serve runs;
//   - a supervisor killed while the loop rotates its log (a tail stand-in
//     holds the rotation until the loop has reaped it) is noticed every
//     time: its exit is logged and it is relaunched, and the loop never
//     loses track of it ("no such job");
//   - backoff on config refusal: growing delays capped at the (scaled)
//     cap, each relaunch following its logged delay, never a tight spin;
//     with no override the start line shows the production defaults (2s,
//     cap 2m0s, reset 5m0s);
//   - explicit stop (`recall supervise stop`) ends the loop, the
//     supervisor and serve, with the supervisor running or with the loop
//     waiting in backoff; nothing respawns and the lock is released;
//   - the start command after a stop brings the loop, a supervisor and
//     serve back;
//   - the lock is never inherited: no descendant of the loop holds it,
//     and after the loop is killed with its supervisor left running a new
//     loop takes it;
//   - the start command detaches the loop into a new session with only the
//     documented minimal environment (a sentinel from the caller is
//     absent), reports it started only once the loop holds the lock, the
//     supervisor gets exactly the loop's environment, and a second start
//     while a loop runs starts nothing;
//   - reachable user-manager launches use a fresh background.slice scope
//     before setsid, keep client/manager variables outside the loop, and
//     preserve literal argv on modern and legacy systemd; an unavailable
//     manager warns and falls back, but refused placement starts nothing;
//   - query timeouts and absent optional clients fall back; help failure and
//     scope timeouts never fall back, including an ambiguous timeout after
//     a protected loop took its lock. Timeout cases use the real 5s+1s bound;
//   - the start command carries serve's settings (query log,
//     invocation-log cap) from its caller to the loop and on to serve,
//     and drops set-but-empty variables; it does not carry the caller's
//     TEI and LLM endpoints (serve gets the loopback URLs of the
//     configured sidecar ports instead); its carried list holds every
//     serve pass-through (drift check against
//     supervise.ServeEnvAllowlist);
//   - the start command refuses arguments, and reports failure (exit 1,
//     naming lock and log) when the loop it launched never takes the lock
//     within 5 s;
//   - the rendered service start/stop actions, ordered graceful shutdown,
//     harmless duplicate-start cleanup, and next-boot marker clearing;
//   - the documented restart step, `recall supervise stop &&
//     recall-supervise-start` as one command line, against a loop in a
//     long backoff with a slow poll: the old loop exits 0 on the explicit
//     stop before the new one starts, the marker is cleared, and exactly
//     one loop, supervisor and serve run afterwards;
//   - loop.log's own cap (with a small test cap): at most loop.log and
//     three generations, each generation within the cap, the oldest
//     dropped, the loop still running, both for a supervisor refusing its
//     config over and over and for a running supervisor writing output
//     (copy-truncate bounds the live file within the documented per-poll
//     overshoot; the supervisor keeps running and appending); and the
//     script's default cap and file count equal supervise.LogFileCap and
//     supervise.LogFilesPerWriter (drift check).
//
// Not here: the supervisor's own relaunch, adoption edge cases and stop
// semantics (supervisor_test.go); backoff arithmetic of the supervisor's
// child policy (backoff_test.go); install replacing the loop script
// under a running loop, the autostart entry and supervisor.yaml creation
// (test/acceptance/install_test.go).

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// loopTiming is the scaled timing direct loops run with: the production
// 2 s / 2 min / 5 min / 1 s divided down so a test sees several
// relaunches in a second or two.
var loopTiming = testkit.RespawnLoopTiming{
	InitialDelay: 200 * time.Millisecond,
	MaxDelay:     800 * time.Millisecond,
	ResetAfter:   time.Minute,
	Poll:         50 * time.Millisecond,
}

// Wall-clock bounds.
const (
	// loopEventBound is a backstop on a wait for one loop log event or
	// exit, far beyond what any takes on a loaded host. A wait whose
	// window follows the loop's own schedule derives it instead (a
	// relaunch: the logged backoff plus loopSchedulingSlack).
	loopEventBound = time.Minute

	// loopSchedulingSlack is added to a delay the loop waits (a logged
	// backoff, its lock wait) before calling what follows it late: a
	// loaded host's scheduling of the wait's sleeps and of what the loop
	// runs next.
	loopSchedulingSlack = 10 * time.Second

	// loopLongDelay is a backoff far longer than loopEventBound: a loop
	// that ends within a wait did not wait it out.
	loopLongDelay = 10 * time.Minute

	// loopWatchWindow outlasts several scaled backoff delays: a relaunch
	// that was going to happen has happened.
	loopWatchWindow = 2 * time.Second
)

// loopStartRunning starts a direct loop and waits until its first
// supervisor runs serve. It returns the loop, the supervisor's PID and
// serve's record.
func loopStartRunning(t *testing.T, h *testkit.SupervisorHarness, k *testkit.RespawnLoopKit, extraEnv ...string) (*testkit.RespawnLoop, int, supervise.ChildState) {
	t.Helper()
	loop := k.StartLoop(loopTiming, extraEnv...)
	k.WaitStarted(loop, loopEventBound)
	sup := k.WaitSupervisorLaunch(0, loopEventBound)
	serve := h.WaitServeRunning(supStartupBound)
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st.Heartbeat.SupervisorPID != sup {
		t.Fatalf("heartbeat names supervisor %d; the loop launched %d", st.Heartbeat.SupervisorPID, sup)
	}
	return loop, sup, serve
}

// loopRequireLockReleased fails unless no process holds the loop lock.
func loopRequireLockReleased(t *testing.T, k *testkit.RespawnLoopKit) {
	t.Helper()
	if k.LockHeld() {
		t.Errorf("loop lock %s is still held after the loop ended", k.LockPath)
	}
}

// loopRequireHolds fails unless pid holds the loop lock open.
func loopRequireHolds(t *testing.T, k *testkit.RespawnLoopKit, pid int, want bool) {
	t.Helper()
	held, err := testkit.ProcessHoldsFile(pid, k.LockPath)
	if err != nil {
		t.Fatalf("inspect pid %d descriptors: %v", pid, err)
	}
	if held != want {
		t.Errorf("pid %d holds the loop lock %s = %t, want %t", pid, k.LockPath, held, want)
	}
}

// loopBackoffs returns every backoff delay the live loop log records, in
// order, and the exit outcome before each.
func loopBackoffs(k *testkit.RespawnLoopKit) (delays []time.Duration, outcomes []string) {
	for _, e := range k.SupervisorExits() {
		delays = append(delays, e.Backoff)
		outcomes = append(outcomes, e.Outcome)
	}
	return delays, outcomes
}

func TestRespawnLoopSecondLoopExitsAtOnce(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	first, sup, serve := loopStartRunning(t, h, k)
	launches := len(k.SupervisorLaunches())
	records := len(h.FakeRecords())

	// At once: within the loop's own short lock wait (plus scheduling),
	// never queued behind the first loop, which holds the lock throughout.
	lockWait, err := time.ParseDuration(loopScriptValue(t, deploy.RespawnLoopScript(), "LOCK_WAIT_SECS") + "s")
	if err != nil {
		t.Fatalf("loop script LOCK_WAIT_SECS: %v", err)
	}
	second := k.StartLoop(loopTiming)
	code := second.Wait(t, lockWait+loopSchedulingSlack)
	if code != testkit.RespawnLoopExitLocked {
		t.Errorf("second loop exited %d, want %d (lock held)\noutput: %s", code, testkit.RespawnLoopExitLocked, second.Output())
	}
	if out := second.Output(); !strings.Contains(out, testkit.RespawnLoopLockedFragment) || !strings.Contains(out, k.LockPath) {
		t.Errorf("second loop's stderr %q does not say another loop holds %s", out, k.LockPath)
	}
	if log := k.Log(); strings.Contains(log, fmt.Sprintf("started (pid %d)", second.PID)) {
		t.Errorf("second loop logged a start line:\n%s", log)
	}

	time.Sleep(loopWatchWindow)
	if got := len(k.SupervisorLaunches()); got != launches {
		t.Errorf("%d supervisor launches after the second loop; want none\nloop log:\n%s", got-launches, k.Log())
	}
	if got := len(h.FakeRecords()); got != records {
		t.Errorf("%d serve launches after the second loop; want none", got-records)
	}
	if !first.Alive() || !k.SupervisorAlive(sup) {
		t.Errorf("first loop alive %t, its supervisor %d alive %t; the second loop must disturb neither", first.Alive(), sup, k.SupervisorAlive(sup))
	}
	loopRequireHolds(t, k, first.PID, true)
	if live := h.LiveFakes(); len(live) != 1 || live[0].PID != serve.PID {
		t.Errorf("live serve fakes = %v; want exactly pid %d", live, serve.PID)
	}
}

func TestRespawnLoopRelaunchesKilledSupervisor(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	loop, first, serve := loopStartRunning(t, h, k)

	// The loop logs the exit and relaunches once the logged backoff has
	// passed (the window counts from the exit line: the killed supervisor
	// may take a while to exit on a loaded host).
	killedAt := time.Now()
	k.KillSupervisor(first)
	exit := k.WaitSupervisorExit(first, loopEventBound)
	if want := fmt.Sprintf("was killed by signal %d (SIGKILL)", syscall.SIGKILL); exit.Outcome != want {
		t.Errorf("loop logged supervisor pid %d's exit as %q, want %q", first, exit.Outcome, want)
	}
	if exit.Backoff != loopTiming.InitialDelay {
		t.Errorf("loop logged backoff %s after the kill, want the initial delay %s", exit.Backoff, loopTiming.InitialDelay)
	}
	second := k.WaitSupervisorRelaunch(exit, loopSchedulingSlack)
	if second == first {
		t.Fatalf("relaunched supervisor has the killed pid %d", first)
	}
	if elapsed := time.Since(killedAt); elapsed < loopTiming.InitialDelay {
		t.Errorf("supervisor relaunched %s after the kill; want after the backoff delay %s", elapsed, loopTiming.InitialDelay)
	}
	if delays, _ := loopBackoffs(k); len(delays) != 1 || delays[0] != loopTiming.InitialDelay {
		t.Errorf("logged backoffs %v; want one of %s", delays, loopTiming.InitialDelay)
	}

	// The relaunched supervisor adopts serve rather than starting another.
	st := h.WaitState("serve adopted by the relaunched supervisor", supStartupBound, func(st supervise.State) bool {
		cs := st.Children[supervise.ChildServe]
		return st.Heartbeat.SupervisorPID == second && cs.PID == serve.PID && cs.Adopted && cs.State == supervise.ChildRunning
	})
	if got := st.Children[supervise.ChildServe].StartIdentity; got != serve.StartIdentity {
		t.Errorf("adopted serve identity %q, want %q", got, serve.StartIdentity)
	}
	time.Sleep(loopWatchWindow)
	if recs := h.FakeRecords(); len(recs) != 1 {
		t.Errorf("%d serve launches recorded; want 1 (adoption starts no second serve)", len(recs))
	}
	if live := h.LiveFakes(); len(live) != 1 || live[0].PID != serve.PID {
		t.Errorf("live serve fakes = %v; want exactly the original pid %d", live, serve.PID)
	}
	if sigs := h.FakeSignals(serve.PID); len(sigs) != 0 {
		t.Errorf("serve received %v across the supervisor relaunch", sigs)
	}
	if got := len(k.SupervisorLaunches()); got != 2 || !k.SupervisorAlive(second) || !loop.Alive() {
		t.Errorf("%d supervisor launches, relaunched supervisor alive %t, loop alive %t; want 2, true, true",
			got, k.SupervisorAlive(second), loop.Alive())
	}
}

func TestRespawnLoopBacksOffOnConfigRefusal(t *testing.T) {
	t.Parallel()
	timing := testkit.RespawnLoopTiming{
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     400 * time.Millisecond,
		ResetAfter:   time.Minute,
		Poll:         50 * time.Millisecond,
	}
	ms := time.Millisecond
	wantDelays := []time.Duration{100 * ms, 200 * ms, 400 * ms, 400 * ms, 400 * ms, 400 * ms}
	// The backoffs between launch 1 and launch len(wantDelays)+1.
	var minSpan time.Duration
	for _, d := range wantDelays {
		minSpan += d
	}

	h := testkit.NewSupervisorHarness(t)
	h.BreakConfig(testkit.SupervisorVariantMissing)
	k := testkit.NewRespawnLoopKit(h)
	// Launch 1 cannot precede the loop's start, so the time from here to
	// observing launch len(wantDelays)+1 is at least the backoffs in
	// between, however late either launch is observed.
	began := time.Now()
	loop := k.StartLoop(timing)
	startLine := k.WaitStarted(loop, loopEventBound)
	for _, want := range []string{"initial delay 100ms, cap 400ms, long-run reset 1m0s", "test overrides in effect:"} {
		if !strings.Contains(startLine, want) {
			t.Errorf("start line %q does not contain %q", startLine, want)
		}
	}

	// Launch by launch: each refusing supervisor's exit (however long its
	// run takes), then the relaunch within the backoff the loop logged.
	sup := k.WaitSupervisorLaunch(0, loopEventBound)
	for range wantDelays {
		sup = k.WaitSupervisorRelaunch(k.WaitSupervisorExit(sup, loopEventBound), loopSchedulingSlack)
	}
	if span := time.Since(began); span < minSpan {
		t.Errorf("%d launches within %s of the loop's start; the backoffs between them alone take %s (a spin?)", len(wantDelays)+1, span, minSpan)
	}
	delays, outcomes := loopBackoffs(k)
	if len(delays) < len(wantDelays) {
		t.Fatalf("logged backoffs %v; want at least %v\nloop log:\n%s", delays, wantDelays, k.Log())
	}
	if got := delays[:len(wantDelays)]; !slices.Equal(got, wantDelays) {
		t.Errorf("backoffs %v; want %v (doubling from the initial delay, capped)", got, wantDelays)
	}
	for i, o := range outcomes {
		if o != "exited with status 1" {
			t.Errorf("supervisor exit %d: %q; want exited with status 1 (config refusal)", i+1, o)
		}
	}
	if launches := len(k.SupervisorLaunches()); launches > len(delays)+1 {
		t.Errorf("%d launches for %d logged exits; every relaunch must follow a backoff", launches, len(delays))
	}
	if recs := h.FakeRecords(); len(recs) != 0 {
		t.Errorf("%d serve launches; a refused config starts none", len(recs))
	}
	if !loop.Alive() {
		t.Errorf("loop exited (code %d) while the supervisor kept refusing; it must keep retrying", loop.Wait(t, loopEventBound))
	}
}

func TestRespawnLoopProductionTimingWithoutOverrides(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	// The marker makes the loop log its start line and exit at once,
	// launching nothing, so no production delay is ever waited.
	if err := supervise.SetStopMarker(h.ControlDir, time.Now()); err != nil {
		t.Fatalf("set stop marker: %v", err)
	}

	loop := k.StartLoop(testkit.RespawnLoopTiming{})
	if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
		t.Errorf("loop exited %d, want %d\noutput: %s", code, testkit.RespawnLoopExitStopped, loop.Output())
	}
	log := k.Log()
	want := fmt.Sprintf("started (pid %d): runs %s supervise run; initial delay 2s, cap 2m0s, long-run reset 5m0s; lock %s",
		loop.PID, h.Bins.RecallHook, k.LockPath)
	if !strings.Contains(log, want) {
		t.Errorf("loop log has no production start line %q:\n%s", want, log)
	}
	if strings.Contains(log, "test overrides") {
		t.Errorf("loop log names test overrides with none set:\n%s", log)
	}
	if !strings.Contains(log, "nothing started") {
		t.Errorf("loop log does not say the marker stopped it before any launch:\n%s", log)
	}
	if launches := k.SupervisorLaunches(); len(launches) != 0 {
		t.Errorf("supervisor launches %v with the stop marker set; want none", launches)
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Errorf("stop marker set = %t (err %v); the loop must never clear it", set, err)
	}
	loopRequireLockReleased(t, k)
}

// TestServiceStopWithoutMainProcessIsNoop covers the ExecStop ownership
// guard and real stop command with no supervisor. No served child is launched.
func TestServiceStopWithoutMainProcessIsNoop(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	res := k.RunServiceStop(supCLIBound, 0)
	if res.ExitCode != 0 || res.Stdout != "" || res.Stderr != "" {
		t.Fatalf("stop with no main process: exit=%d, stdout=%q, stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
		t.Fatalf("no-op service stop changed the stop marker: set=%t, error=%v", set, err)
	}
	// A supplied MAINPID enables the installed recall command. It need not
	// name a real loop here: no supervisor has ever run in this control dir.
	res = k.RunServiceStop(supCLIBound, os.Getpid())
	if res.ExitCode != 0 || !strings.Contains(res.Stdout, "stop marker set") {
		t.Fatalf("owned service stop: exit=%d, stdout=%q, stderr=%q", res.ExitCode, res.Stdout, res.Stderr)
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Fatalf("owned service stop did not set marker: set=%t, error=%v", set, err)
	}
}

// The real loop fails before a served child starts; the owned manager models
// the resulting pending restart. CLI stop must cancel that job, not merely
// leave a marker that the next service start would clear.
func TestServiceStopCancelsPendingRestart(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	h.BreakConfig(testkit.SupervisorVariantMissing)
	k := testkit.NewRespawnLoopKit(h)
	m := k.SetSystemd(testkit.RespawnLoopSystemdOptions{Reachable: true, LoadedUnit: true})
	loop := k.StartServiceCommand()
	k.WaitStarted(loop, loopEventBound)
	k.WaitLog("backoff 2s, next launch", loopEventBound)
	loop.SignalDirect(t, syscall.SIGKILL)
	if code := loop.Wait(t, loopEventBound); code != -1 {
		t.Fatalf("loop exit=%d, want signal failure", code)
	}
	m.QueueServiceRestart()
	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode != 0 || res.Stderr != "" || !strings.Contains(res.Stdout, "stop marker set") {
		t.Fatalf("stop: %+v", res)
	}
	if m.ServiceRestartPending() {
		t.Fatal("CLI stop left the service restart queued")
	}
	serviceRequireUnitCalls(t, m, true)
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Fatalf("stop marker: set=%t error=%v", set, err)
	}
	loopRequireLockReleased(t, k)
	if len(h.FakeRecords()) != 0 {
		t.Fatal("pending-restart check unexpectedly launched a served child")
	}
}

// Execute the installed guarded stop directive with a loaded service. The
// stand-in accepts only --no-block: waiting on this same stop job from its
// own ExecStop would deadlock. No real manager or served child runs.
func TestServiceStopFromExecStopDoesNotWaitForOwnJob(t *testing.T) {
	t.Parallel()
	runtimeDir := t.TempDir()
	bus := "unix:path=" + filepath.Join(runtimeDir, "bus")
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessEnv(
		"XDG_RUNTIME_DIR="+runtimeDir, "DBUS_SESSION_BUS_ADDRESS="+bus, "STOP_SENTINEL=test-only"))
	k := testkit.NewRespawnLoopKit(h)
	m := k.SetSystemd(testkit.RespawnLoopSystemdOptions{Reachable: true, LoadedUnit: true})
	res := k.RunServiceStop(supCLIBound, os.Getpid())
	if res.ExitCode != 0 || res.Stderr != "" || !strings.Contains(res.Stdout, "stop marker set") {
		t.Fatalf("ExecStop: %+v", res)
	}
	serviceRequireUnitCalls(t, m, true)
	wantEnv := []string{"HOME=" + h.Home, "PATH=" + testkit.RespawnLoopMinimalPath,
		"LANG=" + testkit.RespawnLoopMinimalLang, "XDG_RUNTIME_DIR=" + runtimeDir,
		"DBUS_SESSION_BUS_ADDRESS=" + bus, "STOP_SENTINEL="}
	if got := m.UnitEnvironment(); !slices.Equal(got, wantEnv) {
		t.Fatalf("manager client environment=%q, want %q", got, wantEnv)
	}
}

// A stopped, test-owned process stands in for the recorded supervisor, with
// no served child. Pending SIGTERM proves signal submission before either
// manager call without racing a signal handler against client startup.
func TestServiceStopSignalsSupervisorBeforeManagerCalls(t *testing.T) {
	t.Parallel()
	for _, fromUnit := range []bool{false, true} {
		name := "cli"
		if fromUnit {
			name = "exec_stop"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			k := testkit.NewRespawnLoopKit(h)
			p := h.StartForeignFake(0)
			m := k.SetSystemd(testkit.RespawnLoopSystemdOptions{
				Reachable: true, LoadedUnit: true, StopSignalPID: p.PID,
			})
			if err := supervise.WriteControlRecord(h.ControlDir, supervise.ControlRecord{
				SupervisorPID: p.PID, StartIdentity: p.Identity, StateDir: h.StateDir,
			}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if testkit.ProcessMatches(p.PID, p.Identity) {
					if err := syscall.Kill(p.PID, syscall.SIGCONT); err != nil && !errors.Is(err, syscall.ESRCH) {
						t.Error(err)
					}
				}
			})
			if err := syscall.Kill(p.PID, syscall.SIGSTOP); err != nil {
				t.Fatal(err)
			}
			deadline := time.NewTimer(loopEventBound)
			defer deadline.Stop()
			poll := time.NewTicker(10 * time.Millisecond)
			defer poll.Stop()
			for {
				st, err := testkit.ReadProcStat(p.PID)
				if err != nil {
					t.Fatal(err)
				}
				if st.State == 'T' {
					break
				}
				select {
				case <-deadline.C:
					t.Fatal("recorded supervisor did not enter stopped state")
				case <-poll.C:
				}
			}
			var res testkit.SupervisorCLIResult
			if fromUnit {
				res = k.RunServiceStop(supCLIBound, os.Getpid())
			} else {
				res = h.RunCLI(supCLIBound, "supervise", "stop")
			}
			if !m.SupervisorSignalBeforeUnitCalls() {
				t.Error("supervisor SIGTERM was not pending before the first manager call")
			}
			want := fmt.Sprintf("supervisor (pid %d) stopped\nstop marker set; nothing is relaunched until the next start\n", p.PID)
			if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != want {
				t.Fatalf("stop: %+v; want stdout %q and success", res, want)
			}
			serviceRequireUnitCalls(t, m, true)
			testkit.WaitProcessGone(t, p.PID, p.Identity, loopEventBound)
		})
	}
}

func TestServiceStopWithoutLoadedUnit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts testkit.RespawnLoopSystemdOptions
	}{
		{"unreachable", testkit.RespawnLoopSystemdOptions{LoadedUnit: true}},
		{"not_installed_or_unloaded", testkit.RespawnLoopSystemdOptions{Reachable: true}},
		{"not_found", testkit.RespawnLoopSystemdOptions{Reachable: true, UnitLoadState: "not-found"}},
		{"masked", testkit.RespawnLoopSystemdOptions{Reachable: true, UnitLoadState: "masked"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			k := testkit.NewRespawnLoopKit(h)
			m := k.SetSystemd(tc.opts)
			res := h.RunCLI(supCLIBound, "supervise", "stop")
			const want = "no supervisor was running\nstop marker set; nothing is relaunched until the next start\n"
			if res.ExitCode != 0 || res.Stderr != "" || res.Stdout != want {
				t.Fatalf("stop without loaded unit changed its result: %+v", res)
			}
			serviceRequireUnitCalls(t, m, false)
			if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
				t.Fatalf("stop marker: set=%t error=%v", set, err)
			}
		})
	}
}

func TestServiceStopWithoutSystemctl(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessEnv("PATH="+t.TempDir()))
	res := h.RunCLI(supCLIBound, "supervise", "stop")
	const want = "no supervisor was running\nstop marker set; nothing is relaunched until the next start\n"
	if res.ExitCode != 0 || res.Stdout != want || res.Stderr != "" {
		t.Fatalf("stop without systemctl changed its result: %+v", res)
	}
}

func TestServiceStopManagerRefusalKeepsMarker(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	m := k.SetSystemd(testkit.RespawnLoopSystemdOptions{Reachable: true, LoadedUnit: true, RefuseStop: true})
	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode == 0 || !strings.Contains(res.Stderr, "recall-supervise.service") {
		t.Fatalf("manager refusal reported success: %+v", res)
	}
	serviceRequireUnitCalls(t, m, true)
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Fatalf("manager refusal lost stop marker: set=%t error=%v", set, err)
	}
}

func serviceRequireUnitCalls(t *testing.T, m *testkit.RespawnLoopSystemd, stopped bool) {
	t.Helper()
	want := [][]string{{"--user", "list-units", "--all", "--plain", "--no-legend", "recall-supervise.service"}}
	if stopped {
		want = append(want, []string{"--user", "--no-block", "stop", "recall-supervise.service"})
	}
	if got := m.UnitCalls(); !slices.EqualFunc(got, want, slices.Equal[[]string]) {
		t.Fatalf("manager unit calls=%q, want %q", got, want)
	}
}

// TestServiceStartupRefusalIsFailure covers both the start command's missing
// installed binary and the loop's own executable validation. No served child runs.
func TestServiceStartupRefusalIsFailure(t *testing.T) {
	t.Parallel()
	for _, direct := range []bool{false, true} {
		name := "start_command"
		if direct {
			name = "loop"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			k := testkit.NewRespawnLoopKit(h)
			var loop *testkit.RespawnLoop
			if direct {
				loop = k.StartLoopBinary(filepath.Join(k.BinDir, "missing"), testkit.RespawnLoopTiming{})
			} else {
				if err := os.Remove(filepath.Join(k.BinDir, "recall")); err != nil {
					t.Fatal(err)
				}
				loop = k.StartServiceCommand()
			}
			if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitSetup {
				t.Fatalf("startup refusal exit=%d, want setup failure", code)
			}
			if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
				t.Fatalf("startup refusal changed marker: set=%t error=%v", set, err)
			}
			loopRequireLockReleased(t, k)
		})
	}
}

// TestServiceLoopExitStatuses uses the existing loop/supervisor harness with
// missing config, so no served child is launched. The actual loop still runs:
// a real stop must exit 0, trapped signals must exit nonzero, and SIGKILL must
// retain its signal termination. This tests inputs to the native on-failure
// policy, not a stand-in implementation of systemd's restart scheduler.
func TestServiceLoopExitStatuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		signal syscall.Signal
		want   int
	}{
		{name: "clean_stop", want: 0},
		{name: "term", signal: syscall.SIGTERM, want: 143},
		{name: "int", signal: syscall.SIGINT, want: 130},
		{name: "hup", signal: syscall.SIGHUP, want: 129},
		{name: "kill", signal: syscall.SIGKILL, want: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			h.BreakConfig(testkit.SupervisorVariantMissing)
			k := testkit.NewRespawnLoopKit(h)
			loop := k.StartServiceCommand()
			k.WaitStarted(loop, loopEventBound)
			// Observe a refused supervisor and the loop's live backoff. This
			// guarantees its traps are installed without launching serve.
			k.WaitLog("backoff 2s, next launch", loopEventBound)
			if tc.signal == 0 {
				if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
					t.Fatalf("clean stop failed: %s %s", res.Stdout, res.Stderr)
				}
			} else {
				loop.SignalDirect(t, tc.signal)
			}
			if code := loop.Wait(t, loopEventBound); code != tc.want {
				t.Fatalf("loop exit=%d, want %d", code, tc.want)
			}
			if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set != (tc.signal == 0) {
				t.Fatalf("stop marker set=%t, error=%v", set, err)
			}
			loopRequireLockReleased(t, k)
			if len(h.FakeRecords()) != 0 {
				t.Fatal("exit-status check unexpectedly launched a served child")
			}
		})
	}
}

// TestRespawnLoopServiceStopAndNextBoot runs the unit's rendered ExecStart
// and ExecStop using the existing supervisor harness and fake children.
// It needs the process/readiness facilities of the scheduler; it never runs
// a real user manager, production serve, sidecar or shutdown on the host.
func TestRespawnLoopServiceStopAndNextBoot(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	for boot := 0; boot < 2; boot++ {
		if boot > 0 {
			if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
				t.Fatalf("shutdown marker before next boot: set=%t, error=%v", set, err)
			}
		}
		loop := k.StartServiceCommand()
		k.WaitStarted(loop, loopEventBound)
		sup := k.WaitSupervisorLaunch(boot, loopEventBound)
		supID := k.SupervisorIdentity(sup)
		running := h.WaitAllRunning(supStartupBound)
		if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
			t.Fatalf("boot start did not clear shutdown marker: set=%t, error=%v", set, err)
		}
		duplicate := k.StartServiceCommand()
		if code := duplicate.Wait(t, loopEventBound); code != 0 {
			t.Fatalf("duplicate service start exited %d", code)
		}
		// systemd runs ExecStop after the duplicate main process exits. Its
		// MAINPID is absent; that cleanup must not stop the original loop.
		noop := k.RunServiceStop(supCLIBound, 0)
		if noop.ExitCode != 0 || !loop.Alive() || !k.SupervisorAlive(sup) || !k.LockHeld() {
			t.Fatalf("duplicate service cleanup stopped the original loop: %v", noop)
		}
		if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
			t.Fatalf("duplicate service cleanup set stop marker: set=%t, error=%v", set, err)
		}
		// Execute the actual rendered stop directive, rather than signalling
		// the loop: all children must receive the ordered graceful shutdown.
		priorLog := len(h.SupervisorLog())
		res := k.RunServiceStop(supCLIBound, loop.PID)
		if res.ExitCode != 0 {
			t.Fatalf("service stop exited %d: %s\n%s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
			t.Fatalf("service loop exit=%d, want clean explicit stop", code)
		}
		testkit.WaitProcessGone(t, sup, supID, supExitBound)
		stopped, err := h.ReadState()
		if err != nil {
			t.Fatal(err)
		}
		if stopped.Heartbeat.StoppedAt == nil {
			t.Error("service stop did not record a clean supervisor stop")
		}
		log := h.SupervisorLog()[priorLog:]
		last := -1
		for _, name := range []string{supervise.ChildServe, supervise.ChildChunker, supervise.ChildEmbedder} {
			cs := running.Children[name]
			testkit.WaitProcessGone(t, cs.PID, cs.StartIdentity, supExitBound)
			if !slices.Contains(h.FakeSignalsOf(name, cs.PID), syscall.SIGTERM.String()) {
				t.Errorf("%s did not receive graceful termination", name)
			}
			if stopped.Children[name].State != supervise.ChildStopped || stopped.Children[name].PID != 0 {
				t.Errorf("%s not recorded stopped after service stop", name)
			}
			i := strings.Index(log, fmt.Sprintf("%s: stopping pid %d", name, cs.PID))
			if i <= last {
				t.Errorf("%s shutdown missing or out of order: %s", name, log)
			}
			last = i
		}
		loopRequireLockReleased(t, k)
	}
	if calls := k.Systemd.ScopeCalls(); len(calls) != 0 {
		t.Errorf("service lifecycle created scopes: %v", calls)
	}
}

func TestRespawnLoopExplicitStop(t *testing.T) {
	t.Parallel()
	t.Run("supervisor running", func(t *testing.T) {
		t.Parallel()
		h := testkit.NewSupervisorHarness(t)
		k := testkit.NewRespawnLoopKit(h)
		loop, sup, serve := loopStartRunning(t, h, k)
		supID := k.SupervisorIdentity(sup)

		res := h.RunCLI(supCLIBound, "supervise", "stop")
		if res.ExitCode != 0 {
			t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
			t.Errorf("loop exited %d after stop, want %d", code, testkit.RespawnLoopExitStopped)
		}
		testkit.WaitProcessGone(t, sup, supID, supExitBound)
		testkit.WaitProcessGone(t, serve.PID, serve.StartIdentity, supExitBound)
		if want := fmt.Sprintf("supervisor (pid %d) exited with status 0", sup); !strings.Contains(k.Log(), want) {
			t.Errorf("loop log does not record %q:\n%s", want, k.Log())
		}
		if !strings.Contains(k.Log(), "(explicit stop); loop exiting") {
			t.Errorf("loop log does not record the explicit stop:\n%s", k.Log())
		}
		loopRequireNothingRespawns(t, h, k, 1)
	})
	t.Run("loop waiting in backoff", func(t *testing.T) {
		t.Parallel()
		// A delay far longer than the test waits: only the marker check
		// during backoff can end the loop in time.
		timing := testkit.RespawnLoopTiming{InitialDelay: loopLongDelay, MaxDelay: loopLongDelay, ResetAfter: time.Minute, Poll: 50 * time.Millisecond}
		h := testkit.NewSupervisorHarness(t)
		h.BreakConfig(testkit.SupervisorVariantMissing)
		k := testkit.NewRespawnLoopKit(h)
		loop := k.StartLoop(timing)
		k.WaitLog("backoff "+loopLongDelay.String()+", next launch", loopEventBound)

		stoppedAt := time.Now()
		res := h.RunCLI(supCLIBound, "supervise", "stop")
		if res.ExitCode != 0 {
			t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
			t.Errorf("loop exited %d after stop, want %d", code, testkit.RespawnLoopExitStopped)
		}
		if elapsed := time.Since(stoppedAt); elapsed >= timing.InitialDelay {
			t.Errorf("loop ended %s after stop; it waited out the backoff instead of checking the marker", elapsed)
		}
		if !strings.Contains(k.Log(), "loop exiting during backoff") {
			t.Errorf("loop log does not record ending during backoff:\n%s", k.Log())
		}
		loopRequireNothingRespawns(t, h, k, 1)
	})
}

// loopRequireNothingRespawns watches for loopWatchWindow after the loop
// ended and fails if anything was launched: the supervisor launches stay
// at launches, no serve runs, no logged supervisor is alive, and the lock
// is free.
func loopRequireNothingRespawns(t *testing.T, h *testkit.SupervisorHarness, k *testkit.RespawnLoopKit, launches int) {
	t.Helper()
	records := len(h.FakeRecords())
	time.Sleep(loopWatchWindow)
	got := k.SupervisorLaunches()
	if len(got) != launches {
		t.Errorf("supervisor launches %v after stop; want %d in all\nloop log:\n%s", got, launches, k.Log())
	}
	for _, pid := range got {
		if k.SupervisorAlive(pid) {
			t.Errorf("supervisor pid %d alive after stop", pid)
		}
	}
	if n := len(h.FakeRecords()); n != records {
		t.Errorf("%d serve launches after stop; want none", n-records)
	}
	if live := h.LiveFakes(); len(live) != 0 {
		t.Errorf("serve fakes alive after stop: %v", live)
	}
	for _, l := range k.Loops() {
		if l.Alive() {
			t.Errorf("respawn loop pid %d alive after stop", l.PID)
		}
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Errorf("stop marker set = %t (err %v); want set until the next start", set, err)
	}
	loopRequireLockReleased(t, k)
}

func TestRespawnLoopStartCommandAfterStop(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)

	first := k.RunStartCommand()
	if first.ExitCode != 0 || first.Loop == nil {
		t.Fatalf("start command exited %d, loop %v\nstdout: %s\nstderr: %s", first.ExitCode, first.Loop, first.Stdout, first.Stderr)
	}
	firstUnit := loopRequireScope(t, h, k, 0, false)
	k.WaitSupervisorLaunch(0, loopEventBound)
	serve := h.WaitServeRunning(supStartupBound)

	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	first.Loop.WaitGone(t, loopEventBound)
	testkit.WaitProcessGone(t, serve.PID, serve.StartIdentity, supExitBound)
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Fatalf("stop marker set = %t (err %v) after stop", set, err)
	}

	again := k.RunStartCommand()
	if again.ExitCode != 0 || again.Loop == nil {
		t.Fatalf("start command after stop exited %d, loop %v\nstdout: %s\nstderr: %s", again.ExitCode, again.Loop, again.Stdout, again.Stderr)
	}
	if unit := loopRequireScope(t, h, k, 1, false); unit == firstUnit {
		t.Errorf("start after stop reused unit %q; want a fresh scope", unit)
	}
	if again.Loop.PID == first.Loop.PID {
		t.Errorf("start after stop reports the stopped loop's pid %d", first.Loop.PID)
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
		t.Errorf("stop marker set = %t (err %v) after the start command; it must clear it", set, err)
	}
	sup := k.WaitSupervisorLaunch(1, loopEventBound)
	back := h.WaitServe("running again after the start", supStartupBound, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildRunning && cs.PID > 0 && cs.PID != serve.PID
	})
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st.Heartbeat.SupervisorPID != sup || !k.SupervisorAlive(sup) {
		t.Errorf("heartbeat names supervisor %d; want the new loop's supervisor %d alive", st.Heartbeat.SupervisorPID, sup)
	}
	if !again.Loop.Alive() || !k.LockHeld() {
		t.Errorf("new loop alive %t, lock held %t; want both", again.Loop.Alive(), k.LockHeld())
	}
	if live := h.LiveFakes(); len(live) != 1 || live[0].PID != back.PID {
		t.Errorf("live serve fakes = %v; want exactly pid %d", live, back.PID)
	}
}

func TestRespawnLoopLockNotInherited(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, command, caller string
		killSupervisor        bool
	}{
		{name: "log_size", command: "stat", caller: "log", killSupervisor: true},
		{name: "poll_size", command: "stat", caller: "enforce_log_cap"},
		{name: "log_bytes", command: "echo", caller: "log", killSupervisor: true},
		{name: "signal_name", command: "kill -l", killSupervisor: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.NewSupervisorHarness(t)
			k := testkit.NewRespawnLoopKit(h)
			hold := k.HoldSubstitution(tc.command, tc.caller)
			first, sup, serve := loopStartRunning(t, h, k)
			hold.Arm()
			if tc.killSupervisor {
				// Exercise exit logging and signal-name lookup. The poll
				// case leaves both supervisor and serve alive; these paths
				// leave serve alive after its supervisor has been killed.
				k.KillSupervisor(sup)
			}
			hold.Wait(first, loopEventBound)

			// The hold closes FD9 only in its helper. The actual
			// substitution shell must have closed its own inherited copy.
			loopRequireHolds(t, k, first.PID, true)
			if !k.LockHeld() {
				t.Fatal("live loop lost its singleton lock during a substitution")
			}
			loopRequireHolds(t, k, hold.HelperPID, false)
			desc := testkit.ProcessDescendants(first.PID)
			wantDescendants := []int{hold.ShellPID, hold.HelperPID}
			if !tc.killSupervisor {
				wantDescendants = append(wantDescendants, sup, serve.PID)
			}
			for _, want := range wantDescendants {
				if _, ok := desc[want]; !ok {
					t.Errorf("pid %d is not a descendant of loop %d (descendants %v)", want, first.PID, desc)
				}
			}
			for pid, id := range desc {
				held, err := testkit.ProcessHoldsFile(pid, k.LockPath)
				if err != nil && !testkit.ProcessMatches(pid, id) {
					continue // a short-lived poll sleeper has exited
				}
				if err != nil {
					t.Fatalf("inspect pid %d descriptors: %v", pid, err)
				}
				if held {
					t.Errorf("descendant pid %d of loop %d holds the loop lock %s", pid, first.PID, k.LockPath)
				}
			}

			first.Kill(t)
			// One immediate, nonblocking probe: never release the hold
			// or retry until a forbidden inherited lock goes away.
			held := k.LockHeld()
			for pid, id := range hold.Processes {
				if !testkit.ProcessMatches(pid, id) {
					t.Fatalf("held process %d exited before the lock probe", pid)
				}
			}
			supAlive := k.SupervisorAlive(sup)
			serveAlive := testkit.ProcessMatches(serve.PID, serve.StartIdentity)
			if supAlive != !tc.killSupervisor || !serveAlive {
				t.Fatalf("after loop death: supervisor %d alive %t (want %t), serve %d alive %t (want true)",
					sup, supAlive, !tc.killSupervisor, serve.PID, serveAlive)
			}
			t.Logf("loop %d reaped; substitution %d and helper %d held; supervisor %d alive %t; serve %d alive %t; immediate lock held %t",
				first.PID, hold.ShellPID, hold.HelperPID, sup, supAlive, serve.PID, serveAlive, held)
			if held {
				t.Fatal("loop lock still held after loop death while the command-substitution shell and helper remain held")
			}
			second := k.StartLoop(loopTiming)
			k.WaitStarted(second, loopEventBound)
			loopRequireHolds(t, k, second.PID, true)
			if !second.Alive() || !k.LockHeld() {
				t.Fatalf("replacement loop %d alive %t, lock held %t; want both", second.PID, second.Alive(), k.LockHeld())
			}
		})
	}
}

func TestRespawnLoopStartCommandDetachesWithMinimalEnvironment(t *testing.T) {
	t.Parallel()
	for _, legacy := range []bool{false, true} {
		name := "modern"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			// Include literal expansion syntax and spaces in a carried directory.
			literalTmp := filepath.Join(t.TempDir(), "literal $USER ${HOME} directory")
			if err := os.Mkdir(literalTmp, 0o700); err != nil {
				t.Fatal(err)
			}
			h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessEnv("TMPDIR="+literalTmp))
			k := testkit.NewRespawnLoopKit(h)
			k.SetSystemd(testkit.RespawnLoopSystemdOptions{Reachable: true, Legacy: legacy})
			const sentinelName = "RECALL_LOOP_TEST_SENTINEL"
			sentinel := sentinelName + "=" + loopRandHex(t)

			// The caller's environment: the harness's (which also sets
			// XDG_CACHE_HOME, not carried), a sentinel and a test timing
			// override, neither of which may reach the loop.
			res := k.RunStartCommand(sentinel, testkit.RespawnLoopPollEnvVar+"=50")
			if res.ExitCode != 0 || res.Loop == nil {
				t.Fatalf("start command exited %d, loop %v\nstdout: %s\nstderr: %s", res.ExitCode, res.Loop, res.Stdout, res.Stderr)
			}
			loopRequireScope(t, h, k, 0, legacy)
			if res.Stderr != "" {
				t.Errorf("reachable-manager start stderr = %q; want empty", res.Stderr)
			}
			connection := k.Systemd.ClientConnection()
			runtimeDir := filepath.Join(h.Root, "systemd-client", "runtime")
			loopRequireEnv(t, "systemd client", connection, []string{
				"XDG_RUNTIME_DIR=" + runtimeDir,
				"DBUS_SESSION_BUS_ADDRESS=unix:path=" + filepath.Join(runtimeDir, "bus"),
			})
			if !strings.Contains(res.Stdout, k.LogPath) {
				t.Errorf("start command stdout %q does not name the loop log %s", res.Stdout, k.LogPath)
			}
			if !res.LockHeldAtExit {
				t.Errorf("loop lock not held when the start command returned; it must report started only once the new loop holds it")
			}
			loop := res.Loop

			// A new session: the loop leads it, has no controlling terminal, and
			// is not in the test's session.
			st, err := testkit.ReadProcStat(loop.PID)
			if err != nil {
				t.Fatalf("read loop stat: %v", err)
			}
			own, err := testkit.ReadProcStat(os.Getpid())
			if err != nil {
				t.Fatalf("read own stat: %v", err)
			}
			ownSID := own.SID
			if st.SID != loop.PID || st.SID == ownSID || st.TTYNr != 0 {
				t.Errorf("loop pid %d: session %d (test's %d), tty %d; want its own new session and no terminal", loop.PID, st.SID, ownSID, st.TTYNr)
			}
			if st.PPID == res.PID {
				t.Errorf("loop's parent is the start command %d; want it detached", res.PID)
			}
			for fd := 0; fd <= 2; fd++ {
				if target, err := testkit.ProcessFDTarget(loop.PID, fd); err != nil || target != "/dev/null" {
					t.Errorf("loop fd %d -> %q (err %v), want /dev/null", fd, target, err)
				}
			}

			// Exactly the documented minimal environment.
			want := loopMinimalEnv(h)
			got, err := testkit.ProcessEnviron(loop.PID)
			if err != nil {
				t.Fatalf("read loop environ: %v", err)
			}
			loopRequireEnv(t, "loop", got, want)
			for _, e := range got {
				if strings.HasPrefix(e, sentinelName+"=") {
					t.Errorf("caller's sentinel reached the loop: %s", e)
				}
			}
			if _, ok := h.LookupEnv("XDG_CACHE_HOME"); !ok {
				t.Fatalf("harness sets no XDG_CACHE_HOME; the not-carried check needs it")
			}
			if line := k.WaitStarted(loop, loopEventBound); strings.Contains(line, "test overrides") {
				t.Errorf("start line %q names test overrides; the start command must not carry them", line)
			}

			// The supervisor gets exactly the loop's environment.
			sup := k.WaitSupervisorLaunch(0, loopEventBound)
			if !k.SupervisorAlive(sup) {
				t.Fatalf("supervisor %d is not running\nloop log:\n%s", sup, k.Log())
			}
			supEnv, err := testkit.ProcessEnviron(sup)
			if err != nil {
				t.Fatalf("read supervisor environ: %v", err)
			}
			loopRequireEnv(t, "supervisor", supEnv, got)
			h.WaitServeRunning(supStartupBound)

			// A second start while the loop runs starts nothing.
			launches := len(k.SupervisorLaunches())
			again := k.RunStartCommand()
			if again.ExitCode != 0 || again.Loop != nil || !strings.Contains(again.Stdout, testkit.RespawnLoopAlreadyRunningFragment) {
				t.Errorf("second start: exit %d, loop %v, stdout %q; want exit 0, no new loop, already running",
					again.ExitCode, again.Loop, again.Stdout)
			}
			if n := strings.Count(k.Log(), "): runs "); n != 1 {
				t.Errorf("%d loop start lines; want 1\nloop log:\n%s", n, k.Log())
			}
			if n := len(k.SupervisorLaunches()); n != launches || !loop.Alive() {
				t.Errorf("%d supervisor launches after the second start, loop alive %t; want %d, true", n, loop.Alive(), launches)
			}
			if calls := k.Systemd.ScopeCalls(); len(calls) != 1 {
				t.Errorf("second start made %d scope calls; want only the first launch", len(calls))
			}
		})
	}
}

// loopRequireScope checks the OS-client argv boundary, including the exact
// env -i payload. It returns the unit name for freshness comparisons.
func loopRequireScope(t *testing.T, h *testkit.SupervisorHarness, k *testkit.RespawnLoopKit, index int, legacy bool) string {
	t.Helper()
	calls := k.Systemd.ScopeCalls()
	if len(calls) != index+1 {
		t.Fatalf("systemd-run scope calls = %d; want %d (the loop must launch through a scope)", len(calls), index+1)
	}
	args := calls[index]
	i := slices.IndexFunc(args, func(arg string) bool { return filepath.Base(arg) == "setsid" })
	if i < 0 || len(args) < i+6 {
		t.Fatalf("scope argv %q lacks setsid -f env -i followed by the loop launch", args)
	}
	options := args[:i]
	for _, required := range []string{"--user", "--scope", "--no-ask-password", "--slice=background.slice"} {
		if !slices.Contains(options, required) {
			t.Errorf("scope options %q lack %s", options, required)
		}
	}
	if got := slices.Contains(options, "--expand-environment=no"); got == legacy {
		t.Errorf("scope disables expansion = %t, legacy = %t", got, legacy)
	}
	var unit, description string
	for _, arg := range options {
		if value, ok := strings.CutPrefix(arg, "--unit="); ok {
			unit = value
		}
		if value, ok := strings.CutPrefix(arg, "--description="); ok {
			description = value
		}
	}
	if unit == "" || !regexp.MustCompile(`^[A-Za-z0-9_.:@-]+$`).MatchString(unit) {
		t.Errorf("scope unit %q must be a nonempty unit name", unit)
	}
	if description == "" || strings.Contains(description, h.Root) {
		t.Errorf("scope needs a fixed description without launch argv, got %q", description)
	}
	launch := args[i:]
	if launch[1] != "-f" || filepath.Base(launch[2]) != "env" || launch[3] != "-i" {
		t.Fatalf("scope command prefix = %q; want setsid -f env -i", launch[:4])
	}
	loopRequireEnv(t, "scope launch argv", launch[4:len(launch)-2], loopMinimalEnv(h))
	if want := []string{k.LoopScript, filepath.Join(k.BinDir, "recall")}; !slices.Equal(launch[len(launch)-2:], want) {
		t.Errorf("scope command tail = %q; want %q", launch[len(launch)-2:], want)
	}
	return unit
}

func TestRespawnLoopStartCommandManagerFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		options    testkit.RespawnLoopSystemdOptions
		fallback   bool
		scopeCalls int
		hang       string
		detail     string
	}{
		{name: "unreachable_falls_back", fallback: true},
		{name: "reachable_refusal_fails", options: testkit.RespawnLoopSystemdOptions{Reachable: true, RefuseScope: true}, scopeCalls: 1, detail: "scope launcher exited 1"},
		{name: "query_timeout_falls_back", options: testkit.RespawnLoopSystemdOptions{Reachable: true, HangQuery: true}, fallback: true, hang: "query"},
		{name: "help_failure_fails", options: testkit.RespawnLoopSystemdOptions{Reachable: true, FailHelp: true}, detail: "cannot query systemd-run options"},
		{name: "scope_timeout_before_launch", options: testkit.RespawnLoopSystemdOptions{Reachable: true, HangScope: true}, scopeCalls: 1, hang: "scope"},
		{name: "scope_timeout_after_launch", options: testkit.RespawnLoopSystemdOptions{Reachable: true, HangScope: true, LaunchBeforeHang: true}, scopeCalls: 1, hang: "scope"},
		{name: "missing_clients_fall_back", options: testkit.RespawnLoopSystemdOptions{MissingClients: true}, fallback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Independent test-owned managers let all three real timeout cases
			// spend their five-second deadline concurrently.
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			k := testkit.NewRespawnLoopKit(h)
			manager := k.SetSystemd(tc.options)
			started := time.Now()
			res := k.RunStartCommand()
			elapsed := time.Since(started)
			if tc.hang != "" {
				// User-requested timeout bound: 5s client deadline + 1s kill
				// grace, with slack for launch/readiness and scheduler load.
				if elapsed > 12*time.Second {
					t.Errorf("start command returned after %s; want a bounded timeout within 12s", elapsed)
				}
				if got := manager.ClientHangs(); !slices.Equal(got, []string{tc.hang}) {
					t.Errorf("injected client waits = %q; want [%s]", got, tc.hang)
				}
			}
			queries := manager.QueryCalls()
			if tc.options.MissingClients {
				if len(queries) != 0 {
					t.Errorf("missing clients received %d manager queries; want none", len(queries))
				}
			} else if len(queries) != 1 || !slices.Equal(queries[0], []string{"--user", "show", "--property=Version", "--value"}) {
				t.Errorf("manager queries = %q; want one reachability query", queries)
			}
			if calls := manager.ScopeCalls(); len(calls) != tc.scopeCalls {
				t.Errorf("scope creation calls = %d; want %d with no retry", len(calls), tc.scopeCalls)
			}
			wantLoop := tc.fallback || tc.options.LaunchBeforeHang
			wantLoopCount := 0
			var wantPlacements []string
			if wantLoop {
				wantLoopCount = 1
				placement := "scope"
				if tc.fallback {
					placement = "direct"
				}
				wantPlacements = []string{placement}
			}
			if got := manager.LaunchPlacements(); !slices.Equal(got, wantPlacements) {
				t.Errorf("setsid launch placements = %q; want %q (no unprotected retry)", got, wantPlacements)
			}
			if res.LockHeldAtExit != wantLoop || k.LockHeld() != wantLoop {
				t.Errorf("loop lock at exit %t, now %t; want %t", res.LockHeldAtExit, k.LockHeld(), wantLoop)
			}
			if loops := k.Loops(); len(loops) != wantLoopCount {
				t.Fatalf("loop starts = %d; want %d", len(loops), wantLoopCount)
			}
			if !tc.fallback {
				if res.ExitCode == 0 || res.Loop != nil || strings.Contains(res.Stdout, testkit.RespawnLoopStartedFragment) {
					t.Errorf("failed placement: exit %d, loop %v, stdout %q; want nonzero with no success line", res.ExitCode, res.Loop, res.Stdout)
				}
				state := "loop startup is unconfirmed"
				if tc.options.LaunchBeforeHang {
					state = "loop.lock is held"
				}
				for _, fragment := range []string{"cgroup placement failed", state, "no direct fallback attempted", k.LogPath, tc.detail} {
					if !strings.Contains(res.Stderr, fragment) {
						t.Errorf("placement diagnostic %q lacks %q", res.Stderr, fragment)
					}
				}
				if strings.Contains(res.Stderr, "cgroup isolation is unavailable") || strings.Contains(res.Stderr, "nothing started") {
					t.Errorf("placement diagnostic claims fallback or a confirmed absence: %q", res.Stderr)
				}
				if tc.hang == "scope" && !strings.Contains(res.Stderr, "scope launcher exited 124") && !strings.Contains(res.Stderr, "scope launcher exited 137") {
					t.Errorf("scope timeout diagnostic %q lacks timeout/forced-kill status", res.Stderr)
				}
			} else {
				if res.ExitCode != 0 || res.Loop == nil || !strings.Contains(res.Stdout, testkit.RespawnLoopStartedFragment) {
					t.Fatalf("fallback: exit %d, loop %v, stdout %q, stderr %q; want a working direct launch", res.ExitCode, res.Loop, res.Stdout, res.Stderr)
				}
				if lines := strings.Split(strings.TrimSpace(res.Stderr), "\n"); len(lines) != 1 || !strings.Contains(lines[0], "cgroup isolation is unavailable") {
					t.Errorf("fallback stderr = %q; want one cgroup-isolation warning", res.Stderr)
				}
			}
			if wantLoop {
				k.WaitSupervisorLaunch(0, loopEventBound)
				h.WaitServeRunning(supStartupBound)
			} else if launches := k.SupervisorLaunches(); len(launches) != 0 {
				t.Errorf("supervisor starts = %d; want none", len(launches))
			}
		})
	}
}

// loopRequireEnv fails unless got (sorted "NAME=value" entries) equals
// want as a set.
func loopRequireEnv(t *testing.T, who string, got, want []string) {
	t.Helper()
	wantSet := map[string]bool{}
	for _, e := range want {
		wantSet[e] = true
	}
	gotSet := map[string]bool{}
	for _, e := range got {
		gotSet[e] = true
		if !wantSet[e] {
			name, _, _ := strings.Cut(e, "=")
			t.Errorf("%s environment holds %s, not in the documented minimal set", who, name)
		}
	}
	for _, e := range want {
		if !gotSet[e] {
			t.Errorf("%s environment lacks %q", who, e)
		}
	}
}

func TestRespawnLoopRestartStepAsOneCommand(t *testing.T) {
	t.Parallel()
	// A long backoff and a slow poll: when the start command runs, right
	// after stop returns, the old loop is still in backoff holding the
	// lock and notices the marker only at its next poll slice. The start
	// command must wait for it rather than clear the marker under it.
	timing := testkit.RespawnLoopTiming{InitialDelay: loopLongDelay, MaxDelay: loopLongDelay, ResetAfter: time.Minute, Poll: 1500 * time.Millisecond}
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	old := k.StartLoop(timing)
	k.WaitStarted(old, loopEventBound)
	sup := k.WaitSupervisorLaunch(0, loopEventBound)
	serve := h.WaitServeRunning(supStartupBound)
	// The killed supervisor leaves serve running and the loop in its long
	// backoff.
	k.KillSupervisor(sup)
	if exit := k.WaitSupervisorExit(sup, loopEventBound); exit.Backoff != loopLongDelay {
		t.Fatalf("loop logged backoff %s after the kill, want %s\nloop log:\n%s", exit.Backoff, loopLongDelay, k.Log())
	}

	res := k.RunRestartCommand()
	if res.ExitCode != 0 || res.Loop == nil || !strings.Contains(res.Stdout, testkit.RespawnLoopStartedFragment) {
		t.Fatalf("restart step exited %d, loop %v\nstdout: %s\nstderr: %s\nloop log:\n%s", res.ExitCode, res.Loop, res.Stdout, res.Stderr, k.Log())
	}
	if !res.LockHeldAtExit {
		t.Errorf("loop lock not held when the start command returned; it must report started only once the new loop holds it")
	}
	if code := old.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
		t.Errorf("old loop exited %d, want %d (explicit stop)\noutput: %s", code, testkit.RespawnLoopExitStopped, old.Output())
	}
	log := k.Log()
	stopLine := fmt.Sprintf("stop marker %s present (explicit stop); loop exiting during backoff", k.MarkerPath)
	newStart := fmt.Sprintf("started (pid %d)", res.Loop.PID)
	if i, j := strings.Index(log, stopLine), strings.Index(log, newStart); i < 0 || j < 0 || i > j {
		t.Errorf("loop log does not record the old loop's explicit stop (%q) before the new loop's start (%q):\n%s", stopLine, newStart, log)
	}
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || set {
		t.Errorf("stop marker set = %t (err %v) after the restart step; the start command must clear it", set, err)
	}
	testkit.WaitProcessGone(t, serve.PID, serve.StartIdentity, supExitBound)

	newSup := k.WaitSupervisorLaunch(1, loopEventBound)
	back := h.WaitServe("running again after the restart step", supStartupBound, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildRunning && cs.PID > 0 && cs.PID != serve.PID
	})
	time.Sleep(loopWatchWindow)

	// Exactly one loop, one supervisor and one serve.
	var liveLoops []int
	for _, l := range k.Loops() {
		if l.Alive() {
			liveLoops = append(liveLoops, l.PID)
		}
	}
	if len(liveLoops) != 1 || liveLoops[0] != res.Loop.PID {
		t.Errorf("live respawn loops %v; want exactly the new loop %d", liveLoops, res.Loop.PID)
	}
	loopRequireHolds(t, k, res.Loop.PID, true)
	var liveSups []int
	for _, pid := range k.SupervisorLaunches() {
		if k.SupervisorAlive(pid) {
			liveSups = append(liveSups, pid)
		}
	}
	if len(liveSups) != 1 || liveSups[0] != newSup {
		t.Errorf("live supervisors %v; want exactly the new loop's %d\nloop log:\n%s", liveSups, newSup, k.Log())
	}
	if st, err := h.ReadState(); err != nil || st.Heartbeat.SupervisorPID != newSup {
		t.Errorf("heartbeat supervisor (err %v) is not the new loop's %d", err, newSup)
	}
	if live := h.LiveFakes(); len(live) != 1 || live[0].PID != back.PID {
		t.Errorf("live serve fakes = %v; want exactly pid %d", live, back.PID)
	}
}

func TestRespawnLoopStartCommandCarriesServeSettings(t *testing.T) {
	t.Parallel()
	serveVars := []string{config.QueryLogEnvVar, config.InvocationLogCapEnvVar, config.SecretsFileEnvVar}
	endpointVars := []string{config.TEIEndpointEnvVar, config.LLMEndpointEnvVar}

	t.Run("set", func(t *testing.T) {
		t.Parallel()
		h := testkit.NewSupervisorHarness(t)
		k := testkit.NewRespawnLoopKit(h)
		suffix := loopRandHex(t)
		carried := []string{
			config.QueryLogEnvVar + "=" + h.Root + "/query-log-" + suffix,
			config.InvocationLogCapEnvVar + "=4096",
			config.SecretsFileEnvVar + "=" + h.Root + "/secrets-" + suffix + ".env",
		}
		endpoints := []string{
			config.TEIEndpointEnvVar + "=http://127.0.0.1:1/tei-" + suffix,
			config.LLMEndpointEnvVar + "=http://127.0.0.1:1/llm-" + suffix,
		}
		res := k.RunStartCommand(append(append([]string{}, carried...), endpoints...)...)
		if res.ExitCode != 0 || res.Loop == nil {
			t.Fatalf("start command exited %d, loop %v\nstdout: %s\nstderr: %s", res.ExitCode, res.Loop, res.Stdout, res.Stderr)
		}
		// The caller's endpoints are not carried: the loop's environment is
		// the minimal one plus the carried settings, exactly.
		want := append(loopMinimalEnv(h), carried...)
		got, err := testkit.ProcessEnviron(res.Loop.PID)
		if err != nil {
			t.Fatalf("read loop environ: %v", err)
		}
		loopRequireEnv(t, "loop", got, want)

		// Through the supervisor's allowlist, serve gets the carried
		// settings, and endpoints on the configured sidecar ports.
		k.WaitSupervisorLaunch(0, loopEventBound)
		serve := h.WaitServeRunning(supStartupBound)
		serveEnv := map[string]bool{}
		for _, e := range h.FakeRecord(serve.PID).Env {
			serveEnv[e] = true
		}
		derived := []string{
			config.TEIEndpointEnvVar + "=" + supervise.LoopbackURL(h.EmbedderPort),
			config.LLMEndpointEnvVar + "=" + supervise.LoopbackURL(h.ChunkerPort),
		}
		for _, e := range append(append([]string{}, carried...), derived...) {
			if !serveEnv[e] {
				name, _, _ := strings.Cut(e, "=")
				t.Errorf("serve's environment lacks %s (the caller's setting, or the sidecar port's endpoint)", name)
			}
		}
		for _, e := range endpoints {
			if serveEnv[e] {
				name, _, _ := strings.Cut(e, "=")
				t.Errorf("serve's environment carries the caller's %s; the supervisor derives it from the sidecar port", name)
			}
		}
	})

	t.Run("set but empty", func(t *testing.T) {
		t.Parallel()
		h := testkit.NewSupervisorHarness(t)
		k := testkit.NewRespawnLoopKit(h)
		// Every serve setting and endpoint, plus two variables the harness
		// sets non-empty, set empty in the caller: none is carried.
		emptied := append(append([]string{xdgDataHome, "TMPDIR"}, serveVars...), endpointVars...)
		var caller []string
		for _, name := range emptied {
			caller = append(caller, name+"=")
		}
		res := k.RunStartCommand(caller...)
		if res.ExitCode != 0 || res.Loop == nil {
			t.Fatalf("start command exited %d, loop %v\nstdout: %s\nstderr: %s", res.ExitCode, res.Loop, res.Stdout, res.Stderr)
		}
		var want []string
		for _, e := range loopMinimalEnv(h) {
			name, _, _ := strings.Cut(e, "=")
			if !containsName(emptied, name) {
				want = append(want, e)
			}
		}
		got, err := testkit.ProcessEnviron(res.Loop.PID)
		if err != nil {
			t.Fatalf("read loop environ: %v", err)
		}
		loopRequireEnv(t, "loop", got, want)
	})
}

// xdgDataHome is the XDG data directory variable the harness sets.
const xdgDataHome = "XDG_DATA_HOME"

// loopMinimalEnv is the loop environment the start command builds from
// the harness's environment alone: the fixed entries, HOME and each
// carried variable the harness sets non-empty.
func loopMinimalEnv(h *testkit.SupervisorHarness) []string {
	env := []string{"HOME=" + h.Home, "PATH=" + testkit.RespawnLoopMinimalPath, "LANG=" + testkit.RespawnLoopMinimalLang}
	for _, name := range testkit.RespawnLoopCarriedEnv {
		if v, ok := h.LookupEnv(name); ok && v != "" {
			env = append(env, name+"="+v)
		}
	}
	return env
}

func containsName(names []string, name string) bool {
	for _, n := range names {
		if n == name {
			return true
		}
	}
	return false
}

func loopRandHex(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(raw)
}

// loopScriptValue returns the value of `readonly NAME=value` in script.
func loopScriptValue(t *testing.T, script []byte, name string) string {
	t.Helper()
	m := regexp.MustCompile(`(?m)^readonly ` + regexp.QuoteMeta(name) + `=(\S+)$`).FindSubmatch(script)
	if m == nil {
		t.Fatalf("script has no `readonly %s=` line", name)
	}
	return string(m[1])
}

// TestStartCommandCarriesEveryServePassThrough: the start command's
// carried list (parsed from the tracked script) is the kit's
// RespawnLoopCarriedEnv, and holds every name serve's allowlist passes
// through from the supervisor's environment (HOME is always carried), so
// a pass-through added to supervise.ServeEnvAllowlist cannot silently miss
// a loop started by the start command; and it holds no name the allowlist
// derives (the sidecar endpoints), which a caller must not override.
func TestStartCommandCarriesEveryServePassThrough(t *testing.T) {
	t.Parallel()
	script := deploy.StartCommandScript()
	m := regexp.MustCompile(`(?s)readonly CARRIED_VARS=\((.*?)\)`).FindSubmatch(script)
	if m == nil {
		t.Fatalf("start command has no `readonly CARRIED_VARS=(...)` list")
	}
	carried := strings.Fields(string(m[1]))
	if strings.Join(carried, " ") != strings.Join(testkit.RespawnLoopCarriedEnv, " ") {
		t.Errorf("start command carries %v; testkit.RespawnLoopCarriedEnv is %v", carried, testkit.RespawnLoopCarriedEnv)
	}
	for _, e := range supervise.ServeEnvAllowlist {
		if e.From != "" && containsName(carried, e.Name) {
			t.Errorf("serve's %s is derived from %s, yet the start command carries it from its caller", e.Name, e.From)
		}
		if !e.PassThrough || e.Name == "HOME" {
			continue
		}
		if !containsName(carried, e.Name) {
			t.Errorf("serve pass-through %s is not in the start command's carried list %v", e.Name, carried)
		}
	}
	if got := loopScriptValue(t, script, "MINIMAL_PATH"); got != testkit.RespawnLoopMinimalPath {
		t.Errorf("start command MINIMAL_PATH=%s, testkit.RespawnLoopMinimalPath=%s", got, testkit.RespawnLoopMinimalPath)
	}
	if got := loopScriptValue(t, script, "MINIMAL_LANG"); got != testkit.RespawnLoopMinimalLang {
		t.Errorf("start command MINIMAL_LANG=%s, testkit.RespawnLoopMinimalLang=%s", got, testkit.RespawnLoopMinimalLang)
	}
}

// TestRespawnLoopLogBudgetMatchesSupervisorLogs: the loop script's default
// per-file cap and file count for loop.log (the `loop` writer of the
// supervisor log budget) are supervise.LogFileCap and
// supervise.LogFilesPerWriter, and every test override the kit sets is one
// the script reads.
func TestRespawnLoopLogBudgetMatchesSupervisorLogs(t *testing.T) {
	t.Parallel()
	script := deploy.RespawnLoopScript()
	if got, want := loopScriptValue(t, script, "DEFAULT_LOG_CAP_BYTES"), strconv.FormatInt(supervise.LogFileCap, 10); got != want {
		t.Errorf("loop script DEFAULT_LOG_CAP_BYTES=%s, supervise.LogFileCap=%s", got, want)
	}
	if got, want := loopScriptValue(t, script, "LOG_FILES"), strconv.Itoa(supervise.LogFilesPerWriter); got != want {
		t.Errorf("loop script LOG_FILES=%s, supervise.LogFilesPerWriter=%s", got, want)
	}
	for _, name := range []string{
		testkit.RespawnLoopInitialDelayEnvVar, testkit.RespawnLoopMaxDelayEnvVar, testkit.RespawnLoopResetAfterEnvVar,
		testkit.RespawnLoopPollEnvVar, testkit.RespawnLoopLogCapEnvVar,
	} {
		if !regexp.MustCompile(`(?m)^override ` + name + ` `).Match(script) {
			t.Errorf("loop script reads no test override %s", name)
		}
	}
}

// Loop log cap tests: a small test cap (RECALL_TEST_LOOP_LOG_CAP_BYTES)
// stands in for the 4 MB production cap.
const (
	loopTestLogCap = 2048
	// loopCapBound bounds a wait for several rotations.
	loopCapBound = 30 * time.Second
	// loopCapPoll is how often the cap tests sample the log files.
	loopCapPoll = 10 * time.Millisecond
)

// loopCapEnv sets the test cap.
var loopCapEnv = testkit.RespawnLoopLogCapEnvVar + "=" + strconv.Itoa(loopTestLogCap)

// loopLogFiles reads the loop log and every rotated generation in the
// control directory, by name. A file rotated away between the listing and
// the read is left out. Before the loop has created the control directory
// (StartLoop returns before the loop runs) there are no files yet: the
// sample is empty and a bounded poll samples again. Waiting for the start
// line instead would race the rotation: a refusing supervisor's output
// rotates that line out of the live loop.log within a fraction of a second.
func loopLogFiles(t *testing.T, k *testkit.RespawnLoopKit) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(k.ControlDir)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string][]byte{}
	}
	if err != nil {
		t.Fatalf("list control dir: %v", err)
	}
	out := map[string][]byte{}
	for _, e := range entries {
		name := e.Name()
		if name != testkit.RespawnLoopLogName && !strings.HasPrefix(name, testkit.RespawnLoopLogName+".") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(k.ControlDir, name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		out[name] = b
	}
	return out
}

// loopRequireGenerations fails unless files are loop.log and rotated
// generations.1 to.(LogFilesPerWriter-1) only, each generation at most
// the cap and the live file at most liveMax.
func loopRequireGenerations(t *testing.T, files map[string][]byte, liveMax int) {
	t.Helper()
	allowed := map[string]bool{testkit.RespawnLoopLogName: true}
	for gen := 1; gen < supervise.LogFilesPerWriter; gen++ {
		allowed[fmt.Sprintf("%s.%d", testkit.RespawnLoopLogName, gen)] = true
	}
	for name, b := range files {
		switch {
		case !allowed[name]:
			t.Errorf("loop log file %s exists; want at most %s and %d generations", name, testkit.RespawnLoopLogName, supervise.LogFilesPerWriter-1)
		case name == testkit.RespawnLoopLogName && len(b) > liveMax:
			t.Errorf("live %s holds %d bytes, over the %d allowed", name, len(b), liveMax)
		case name != testkit.RespawnLoopLogName && len(b) > loopTestLogCap:
			t.Errorf("%s holds %d bytes, over the cap %d", name, len(b), loopTestLogCap)
		}
		if bytes.IndexByte(b, 0) >= 0 {
			t.Errorf("%s holds NUL bytes (a truncation under a non-appending writer)", name)
		}
	}
}

// loopWaitGenerationDropped samples the log files until the oldest
// generation has been dropped: it takes a complete line matching lineRe
// from loop.log.<LogFilesPerWriter-1> once that exists, then waits until
// no file holds the line. check runs on every sample; the loop must stay
// alive throughout. It returns the last sample.
func loopWaitGenerationDropped(t *testing.T, k *testkit.RespawnLoopKit, loop *testkit.RespawnLoop, lineRe *regexp.Regexp, check func(map[string][]byte) bool) map[string][]byte {
	t.Helper()
	oldest := fmt.Sprintf("%s.%d", testkit.RespawnLoopLogName, supervise.LogFilesPerWriter-1)
	var line []byte
	deadline := time.Now().Add(loopCapBound)
	for {
		files := loopLogFiles(t, k)
		if !check(files) {
			t.FailNow()
		}
		if line == nil {
			line = lineRe.Find(files[oldest])
		} else {
			held := false
			for _, b := range files {
				held = held || bytes.Contains(b, line)
			}
			if !held {
				return files
			}
		}
		if !loop.Alive() {
			t.Fatalf("loop exited while its log rotated\noutput: %s", loop.Output())
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("oldest generation not dropped within %s (oldest line %q)\nfiles: %v", loopCapBound, line, loopFileSizes(files))
		}
		time.Sleep(loopCapPoll)
	}
}

func loopFileSizes(files map[string][]byte) map[string]int {
	out := map[string]int{}
	for name, b := range files {
		out[name] = len(b)
	}
	return out
}

func TestRespawnLoopLogCap(t *testing.T) {
	t.Parallel()

	// A supervisor that keeps refusing its config, relaunched with a fast
	// backoff: its output and the loop's own lines fill loop.log, which
	// the loop rotates before its own lines.
	t.Run("supervisor refusing its config", func(t *testing.T) {
		t.Parallel()
		timing := testkit.RespawnLoopTiming{InitialDelay: 20 * time.Millisecond, MaxDelay: 40 * time.Millisecond, ResetAfter: time.Minute, Poll: 20 * time.Millisecond}
		h := testkit.NewSupervisorHarness(t)
		h.BreakConfig(testkit.SupervisorVariantMissing)
		k := testkit.NewRespawnLoopKit(h)
		// No WaitStarted: the start line leaves the live loop.log too soon
		// for it (see loopLogFiles), and the poll below waits for the loop.
		loop := k.StartLoop(timing, loopCapEnv)

		// While a supervisor runs its output may take the live file past
		// the cap until the loop's next line (each refusal is far below
		// the cap); rotated generations never pass it.
		files := loopWaitGenerationDropped(t, k, loop, regexp.MustCompile(`launched recall supervise run \(pid \d+\)\n`), func(files map[string][]byte) bool {
			loopRequireGenerations(t, files, 2*loopTestLogCap)
			return !t.Failed()
		})
		all := bytes.Join(func() [][]byte {
			var out [][]byte
			for _, b := range files {
				out = append(out, b)
			}
			return out
		}(), nil)
		if bytes.Contains(all, []byte(fmt.Sprintf("started (pid %d)", loop.PID))) {
			t.Errorf("the loop's start line survived %d+ rotations; the oldest generation was not dropped", supervise.LogFilesPerWriter)
		}
		if refusal := fmt.Sprintf("supervisor config %q refused", h.Config.Path); !bytes.Contains(all, []byte(refusal)) {
			t.Errorf("no supervisor refusal output in the loop log files; the test would not cover supervisor output\nloop log files:\n%s", all)
		}
		if !loop.Alive() {
			t.Fatalf("loop exited after rotating its log\noutput: %s", loop.Output())
		}

		// At rest after an explicit stop every file is within the cap.
		if err := supervise.SetStopMarker(h.ControlDir, time.Now()); err != nil {
			t.Fatalf("set stop marker: %v", err)
		}
		if code := loop.Wait(t, loopEventBound); code != testkit.RespawnLoopExitStopped {
			t.Errorf("loop exited %d after the stop marker, want %d", code, testkit.RespawnLoopExitStopped)
		}
		files = loopLogFiles(t, k)
		loopRequireGenerations(t, files, loopTestLogCap)
		if live := files[testkit.RespawnLoopLogName]; !bytes.Contains(live, []byte("(explicit stop); loop exiting")) {
			t.Errorf("live loop log does not end with the explicit stop:\n%s", live)
		}
	})

	// A supervisor that keeps running and writing: only the loop's
	// per-poll check bounds the live file (copy-truncate), and the
	// supervisor keeps running and appending at the new end.
	t.Run("supervisor writing while it runs", func(t *testing.T) {
		t.Parallel()
		const (
			// One output line is at most this many bytes, written at
			// most once per writerInterval.
			maxLine        = 128
			writerInterval = 20 * time.Millisecond
			// overshootWindow is how late the loop's per-poll check
			// (every 50 ms here) may be under a loaded machine.
			overshootWindow = time.Second
		)
		liveMax := loopTestLogCap + int(overshootWindow/writerInterval+1)*maxLine
		// A test-owned stand-in for recall: as `supervise run` it waits
		// until the test has seen the loop log its launch (the go file
		// appears), then writes numbered lines until it is killed. Its
		// output would otherwise rotate the launch line out of the live
		// log before a slow poll reads it.
		dir := t.TempDir()
		bin := filepath.Join(dir, "recall-writer")
		goFile := filepath.Join(dir, "go")
		pad := strings.Repeat("x", 80)
		writer := "#!/bin/sh\n# test-owned stand-in for recall supervise run: writes numbered lines until killed\n" +
			"while [ ! -e '" + goFile + "' ]; do sleep 0.05; done\ni=0\nwhile :; do\n\ti=$((i + 1))\n\tprintf 'writer output seq %d " + pad + "\\n' \"$i\"\n\tsleep 0.02\ndone\n"
		if err := testkit.WriteExecutable(bin, []byte(writer), 0o755); err != nil {
			t.Fatal(err)
		}
		h := testkit.NewSupervisorHarness(t)
		k := testkit.NewRespawnLoopKit(h)
		loop := k.StartLoopBinary(bin, testkit.RespawnLoopTiming{InitialDelay: 20 * time.Millisecond, MaxDelay: 40 * time.Millisecond, ResetAfter: time.Minute, Poll: 50 * time.Millisecond}, loopCapEnv)
		sup := k.WaitSupervisorLaunch(0, loopEventBound)
		if !k.SupervisorAlive(sup) {
			t.Fatalf("writer supervisor %d is not running\nloop log:\n%s", sup, k.Log())
		}
		if err := os.WriteFile(goFile, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		seqRe := regexp.MustCompile(`writer output seq (\d+) ` + pad + `\n`)
		maxSeq := 0
		check := func(files map[string][]byte) bool {
			loopRequireGenerations(t, files, liveMax)
			for _, b := range files {
				for _, m := range seqRe.FindAllSubmatch(b, -1) {
					if n, _ := strconv.Atoi(string(m[1])); n > maxSeq {
						maxSeq = n
					}
				}
			}
			return !t.Failed()
		}
		loopWaitGenerationDropped(t, k, loop, seqRe, check)
		// Keep sampling until the writer has written twice the live
		// file's allowance: the bound held over a run that would have
		// passed it without the per-poll check.
		minLine := len("writer output seq 1 " + pad + "\n") // the shortest line
		deadline := time.Now().Add(loopCapBound)
		for maxSeq*minLine < 2*liveMax {
			if !check(loopLogFiles(t, k)) {
				t.FailNow()
			}
			if !time.Now().Before(deadline) {
				t.Fatalf("writer reached seq %d only within %s", maxSeq, loopCapBound)
			}
			time.Sleep(loopCapPoll)
		}

		files := loopLogFiles(t, k)
		for name, b := range files {
			if bytes.Contains(b, []byte("supervisor (pid ")) {
				t.Errorf("%s records a supervisor exit; copy-truncate must not disturb the running supervisor:\n%s", name, b)
			}
		}
		if !loop.Alive() || !k.SupervisorAlive(sup) {
			t.Errorf("loop alive %t, writer supervisor %d alive %t; want both still running", loop.Alive(), sup, k.SupervisorAlive(sup))
		}
		live := files[testkit.RespawnLoopLogName]
		if len(seqRe.FindAll(live, -1)) == 0 {
			// Just truncated: the writer appends again within its interval.
			time.Sleep(10 * writerInterval)
			live = loopLogFiles(t, k)[testkit.RespawnLoopLogName]
		}
		if len(seqRe.FindAll(live, -1)) == 0 {
			t.Errorf("live loop log holds no writer line after rotations; the writer must keep appending at the new end:\n%s", live)
		}
	})
}

// TestRespawnLoopNoticesSupervisorKilledDuringLogRotation: a supervisor
// that dies while the loop copy-truncates its log is still noticed, every
// time. bash reaps it while it waits for the rotation's tail, a foreground
// command, and drops it from its job table once tail ends (bash drops a
// supervisor killed before or while a foreground command runs; see
// wait_supervisor in the script), so wait -n alone would answer "no such
// job" for it and the loop would poll forever, never logging the exit or
// relaunching. A test-owned writer stands in for
// recall: once the test lets a launch go, it writes past the small test
// cap at once, so the loop rotates at its next poll. A tail stand-in first
// on the loop's PATH holds that rotation, once armed, until the test has
// killed the supervisor and seen the loop reap it, so every kill lands
// inside a rotation.
func TestRespawnLoopNoticesSupervisorKilledDuringLogRotation(t *testing.T) {
	t.Parallel()
	const kills = 10
	realTail, err := exec.LookPath("tail")
	if err != nil {
		t.Fatalf("find tail: %v", err)
	}
	dir := t.TempDir()
	pathDir := filepath.Join(dir, "path")
	if err := os.Mkdir(pathDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A launch waits for go.<its pid>, so its output cannot rotate the
	// loop's launch line out of the live log before the test reads it.
	// Both stand-ins stop waiting once the loop that ran them is gone.
	burst := strings.Repeat("writer output "+strings.Repeat("x", 80)+"\n", 2*loopTestLogCap/80)
	scripts := map[string]string{
		filepath.Join(dir, "recall-writer"): "#!/bin/sh\n# test-owned stand-in for recall supervise run: once the test lets this launch go, writes past the loop log's cap, then idles until killed\n" +
			"while [ ! -e '" + dir + "/go.'$$ ]; do kill -0 \"$PPID\" 2> /dev/null || exit 1; sleep 0.02; done\nprintf '%s' '" + burst + "'\nexec sleep 600\n",
		// Armed by the hold file (holding the round number), it claims
		// that rotation (held.<round>) and runs the real tail only once
		// the test writes release.<round>.
		filepath.Join(pathDir, "tail"): "#!/bin/sh\n# test-owned stand-in for tail: holds an armed rotation until the test releases it\n" +
			"d='" + dir + "'\nif [ -e \"$d/hold\" ] && r=$(cat \"$d/hold\") && mv \"$d/hold\" \"$d/held.$r\" 2> /dev/null; then\n" +
			"\twhile [ ! -e \"$d/release.$r\" ]; do kill -0 \"$PPID\" 2> /dev/null || exit 1; sleep 0.01; done\nfi\nexec '" + realTail + "' \"$@\"\n",
	}
	for path, content := range scripts {
		if err := testkit.WriteExecutable(path, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	path, _ := h.LookupEnv("PATH")
	loop := k.StartLoopBinary(filepath.Join(dir, "recall-writer"),
		testkit.RespawnLoopTiming{InitialDelay: 20 * time.Millisecond, MaxDelay: 40 * time.Millisecond, ResetAfter: time.Minute, Poll: 50 * time.Millisecond},
		loopCapEnv, "PATH="+pathDir+":"+path)
	touch := func(name, content string) {
		t.Helper()
		if err := testkit.WriteFileAtomic(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	sup := k.WaitSupervisorLaunch(0, loopEventBound)
	for round := 0; round < kills; round++ {
		arm := strconv.Itoa(round)
		touch("hold", arm)
		touch("go."+strconv.Itoa(sup), "")
		held := filepath.Join(dir, "held."+arm)
		deadline := time.Now().Add(loopEventBound)
		for _, err := os.Stat(held); err != nil; _, err = os.Stat(held) {
			if loop.Exited() || !time.Now().Before(deadline) {
				t.Fatalf("round %d: the loop never rotated its log after supervisor pid %d wrote past the cap (loop exited %t)\nloop log:\n%s\noutput: %s",
					round, sup, loop.Exited(), k.Log(), loop.Output())
			}
			time.Sleep(loopCapPoll)
		}

		// The loop reaps the killed supervisor while it waits for tail.
		k.KillSupervisor(sup)
		deadline = time.Now().Add(loopEventBound)
		for st, err := testkit.ReadProcStat(sup); err == nil && (st.State == 'Z' || st.State == 'X'); st, err = testkit.ReadProcStat(sup) {
			if !time.Now().Before(deadline) {
				t.Fatalf("round %d: the loop did not reap supervisor pid %d within %s", round, sup, loopEventBound)
			}
			time.Sleep(loopCapPoll)
		}
		touch("release."+arm, "")

		exit := k.WaitSupervisorExit(sup, loopEventBound)
		if want := fmt.Sprintf("was killed by signal %d (SIGKILL)", syscall.SIGKILL); exit.Outcome != want {
			t.Errorf("round %d: loop logged supervisor pid %d's exit as %q, want %q", round, sup, exit.Outcome, want)
		}
		sup = k.WaitSupervisorRelaunch(exit, loopSchedulingSlack)
	}
	if out := loop.Output(); strings.Contains(out, "no such job") {
		t.Errorf("loop lost track of a supervisor it launched:\n%s", out)
	}
	if !loop.Alive() || !k.SupervisorAlive(sup) {
		t.Errorf("loop alive %t, its last supervisor %d alive %t; want both running", loop.Alive(), sup, k.SupervisorAlive(sup))
	}
}

// TestRespawnLoopStartCommandRefusesArguments: the start command refuses
// unknown arguments and starts and creates nothing.
func TestRespawnLoopStartCommandRefusesArguments(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	res := k.RunStartCommandArgs([]string{h.Bins.RecallHook})
	want := "recall-supervise-start: usage: recall-supervise-start [--service]; nothing started\n"
	if res.ExitCode != 1 || res.Stderr != want || res.Stdout != "" || res.Loop != nil {
		t.Errorf("start command with an argument: exit %d, stdout %q, stderr %q, loop %v; want exit 1, no stdout, stderr %q, no loop",
			res.ExitCode, res.Stdout, res.Stderr, res.Loop, want)
	}
	for _, p := range []string{k.LockPath, k.LogPath, k.MarkerPath} {
		if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s exists after a refused start (err %v)", p, err)
		}
	}
}

// TestRespawnLoopStartCommandReportsLoopNotTakingLock: when the loop it
// launches never takes the lock (a stand-in loop that exits at once), the
// start command waits its documented 5 s, then reports that the loop is
// not running, names the lock and the loop log, and exits 1.
func TestRespawnLoopStartCommandReportsLoopNotTakingLock(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	dir := t.TempDir()
	ran := filepath.Join(h.Home, "stand-in-loop-ran")
	for name, content := range map[string]string{
		deploy.StartCommandFile: string(deploy.StartCommandScript()),
		// HOME is carried, so the stand-in can leave proof it ran.
		deploy.RespawnLoopFile: "#!/bin/sh\n# test-owned stand-in for the respawn loop: exits at once, never taking the lock\n: > \"$HOME/stand-in-loop-ran\"\nexit 1\n",
	} {
		if err := testkit.WriteExecutable(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(h.Bins.RecallHook, filepath.Join(dir, "recall")); err != nil {
		t.Fatal(err)
	}

	began := time.Now()
	res := k.RunStartCommandAt(filepath.Join(dir, deploy.StartCommandFile))
	elapsed := time.Since(began)
	want := fmt.Sprintf("recall-supervise-start: the recall respawn loop did not take %s within 5s; it is not running (see its log: %s)\n", k.LockPath, k.LogPath)
	if res.ExitCode != 1 || res.Stderr != want || res.Stdout != "" || res.Loop != nil {
		t.Errorf("start command: exit %d, stdout %q, stderr %q, loop %v; want exit 1, no stdout, stderr %q, no loop",
			res.ExitCode, res.Stdout, res.Stderr, res.Loop, want)
	}
	if elapsed < 5*time.Second {
		t.Errorf("start command gave up after %s; want it to wait 5s for the lock", elapsed)
	}
	if _, err := os.Stat(ran); err != nil {
		t.Errorf("the stand-in loop did not run (%v); the case proves nothing", err)
	}
	if res.LockHeldAtExit || k.LockHeld() {
		t.Errorf("loop lock held (at exit %t); nothing should hold it", res.LockHeldAtExit)
	}
}
