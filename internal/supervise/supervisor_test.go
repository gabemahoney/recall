package supervise_test

// Scope: the supervisor as processes.
// Every test runs `recall supervise run | stop | restart` from the testkit
// hook binary against the fake child (as serve and as both healthy
// sidecars), in test-owned XDG, config, state and control directories, on
// PickSupervisorPort ports; testkit's harness reaps every process in cleanup.
// Covered here:
//
//   - serve relaunch after a SIGKILL (first relaunch within
//     10 s): the supervisor logs the exit with the production first delay
//     as its backoff and launches serve within that backoff plus
//     scheduling slack of the exit line, never before the delay; the
//     restart and last exit in the state, the child's output in its log
//     file in log_dir, and the log cap of every child (serve and both
//     sidecars) enforced by the running supervisor within the budget;
//   - single instance (no second serve or sidecar);
//   - adoption after the supervisor is SIGKILLed; an adopted serve that
//     later exits relaunched under the normal policy, and stopped by
//     `supervise stop`; relaunch when serve died while no supervisor ran;
//   - never signalling a stranger (a reused recorded PID, a foreign holder
//     of serve's port), and never reading serve ready from a foreign
//     process's answer on its port;
//   - explicit stop (every child stopped, SIGTERM-to-SIGKILL escalation,
//     no respawn, orphaned children with a valid and an invalid config,
//     stopped and reported serve first, then chunker, then embedder);
//   - `restart serve` (counted, resets the consecutive failures) and its
//     no-supervisor refusal, including a stale control record naming a
//     dead or reused PID;
//   - run's config refusal for every refused variant.
//
// Not here: the sidecars' start order, readiness bound, loss, adoption,
// restart and port conflicts (sidecar_*_test.go); backoff growth and
// state persistence with the fake clock
// (backoff_test.go, state_test.go), log rotation units and the in-process
// supervisor's injected log limits (logs_test.go), port ownership units
// (portowner_test.go),
// serve's environment (env_test.go), CLI argument handling and per-class
// refusal wording (cmd/recall), the respawn loop's relaunch of a killed
// supervisor.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

// Wall-clock bounds for the process-level tests.
const (
	// supStartupBound is a backstop on a wait for a fresh supervisor's
	// children to start and answer, far beyond what that takes on a
	// loaded host (the supervisor syncs state.json to disk at each change,
	// which slow storage can stretch to a second or more per write).
	supStartupBound = time.Minute

	// supRelaunchBound is the same kind of backstop on a wait for an exit
	// or a relaunch. The 10 s bound on a child's first relaunch
	// is checked from the supervisor log instead (supWaitExitLogged,
	// supWaitRelaunchLogged): the exit's logged backoff is the production
	// first delay, and the launch follows within that backoff plus
	// supRelaunchSlack of reading the exit line.
	supRelaunchBound = time.Minute

	// supRelaunchSlack is added to a backoff the supervisor logged before
	// calling the relaunch late: a loaded host's scheduling of the backoff
	// timer and of the launch.
	supRelaunchSlack = 10 * time.Second

	// supCLIBound bounds one `recall supervise stop|restart`: the hook
	// binary's stop grace plus the production kill wait and margins.
	supCLIBound = 60 * time.Second

	// supExitBound bounds a refusal or a stopped supervisor's exit.
	supExitBound = 10 * time.Second

	// supWatchWindow outlasts the production first relaunch delay, so a
	// respawn that was going to happen has happened.
	supWatchWindow = supervise.FirstRestartDelay + time.Second

	// supNotReadyWindow spans many readiness polls: a child that was
	// going to be read ready has been.
	supNotReadyWindow = 8 * supervise.ReadinessPollInterval
)

// supReadyLogFragment is the start of the supervisor log line recording
// serve ready.
const supReadyLogFragment = supervise.ChildServe + ": ready"

// supExitLogRe matches the supervisor log message recording a child's exit
// and the backoff before its relaunch (supervise.FormatBackoffLog): child,
// exit description, delay.
var supExitLogRe = regexp.MustCompile(`^(\S+) exited \((.*)\); backoff ([^,]+), next attempt at \S+$`)

// supLaunchLogRe matches the supervisor log message recording a child's
// launch, degraded or not: child, pid.
var supLaunchLogRe = regexp.MustCompile(`^(\S+): launched pid (\d+)(?: degraded \(not ready: [^)]*\))?$`)

// supLoggedExit is a child's exit the supervisor logged with the backoff
// before its relaunch.
type supLoggedExit struct {
	child string
	// msg is the log message (without its timestamp), at index line of
	// startLogMessages.
	msg  string
	line int
	// backoff is the logged delay before the relaunch.
	backoff time.Duration
	// seenAt is when the test first read the line; the backoff began
	// before it.
	seenAt time.Time
}

// supLaunchedPID returns the pid of the launch msg records for child, or
// 0 when msg records none.
func supLaunchedPID(msg, child string) int {
	m := supLaunchLogRe.FindStringSubmatch(msg)
	if m == nil || m[1] != child {
		return 0
	}
	pid, _ := strconv.Atoi(m[2])
	return pid
}

// supWaitExitLogged waits until the supervisor log records the exit of
// child's launch pid (the first exit line for child after the line
// launching pid) with its backoff, and returns it. timeout is a backstop
// for however long the exit takes to be noticed.
func supWaitExitLogged(t *testing.T, h *testkit.SupervisorHarness, child string, pid int, timeout time.Duration) supLoggedExit {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		msgs := startLogMessages(h)
		if launched := slices.IndexFunc(msgs, func(m string) bool { return supLaunchedPID(m, child) == pid }); launched >= 0 {
			for i := launched + 1; i < len(msgs); i++ {
				m := supExitLogRe.FindStringSubmatch(msgs[i])
				if m == nil || m[1] != child {
					continue
				}
				backoff, err := time.ParseDuration(m[3])
				if err != nil {
					t.Fatalf("supervisor exit line %q: backoff %q is not a duration: %v", msgs[i], m[3], err)
				}
				return supLoggedExit{child: child, msg: msgs[i], line: i, backoff: backoff, seenAt: time.Now()}
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("supervisor log records no exit of %s pid %d with a backoff within %s\nsupervisor log:\n%s", child, pid, timeout, h.SupervisorLog())
		}
		time.Sleep(supervisorPoll)
	}
}

// supWaitRelaunchLogged waits for the first launch of exit's child the
// supervisor log records after exit's line, and returns its pid. The
// window follows the restart backoff: it opens when exit's line was read
// and lasts exit.backoff plus supRelaunchSlack.
func supWaitRelaunchLogged(t *testing.T, h *testkit.SupervisorHarness, exit supLoggedExit) int {
	t.Helper()
	window := exit.backoff + supRelaunchSlack
	deadline := exit.seenAt.Add(window)
	for {
		msgs := startLogMessages(h)
		if len(msgs) <= exit.line || msgs[exit.line] != exit.msg {
			t.Fatalf("%s's exit line %q is no longer line %d of the live supervisor log\nsupervisor log:\n%s", exit.child, exit.msg, exit.line, h.SupervisorLog())
		}
		for _, m := range msgs[exit.line+1:] {
			if pid := supLaunchedPID(m, exit.child); pid > 0 {
				return pid
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("supervisor log has no %s launch within %s (backoff %s + slack %s) of reading its exit line %q\nsupervisor log:\n%s",
				exit.child, window, exit.backoff, supRelaunchSlack, exit.msg, h.SupervisorLog())
		}
		time.Sleep(supervisorPoll)
	}
}

// supRequireFirstRelaunchLogged checks from the supervisor log the
// relaunch after child's launch running exits, running being its record
// taken while it ran: the exit is logged with the
// backoff for one failure more than running's consecutive failures, and
// the launch follows within that backoff plus supRelaunchSlack of reading
// the exit line. It returns the relaunch's pid. The backoff is the
// production first delay unless running's launch came after a failed one,
// such as a sidecar launch refused because a parallel test process took
// its picked port: only an operator restart or an exit after a healthy
// run resets the count.
func supRequireFirstRelaunchLogged(t *testing.T, h *testkit.SupervisorHarness, child string, running supervise.ChildState) int {
	t.Helper()
	exit := supWaitExitLogged(t, h, child, running.PID, supRelaunchBound)
	if want := supervise.DefaultRestartPolicy.Delay(running.ConsecutiveFailures + 1); exit.backoff != want {
		t.Errorf("supervisor logged backoff %s after %s pid %d exited with %d earlier consecutive failures, want %s (the production first delay is %s)",
			exit.backoff, child, running.PID, running.ConsecutiveFailures, want, supervise.FirstRestartDelay)
	}
	return supWaitRelaunchLogged(t, h, exit)
}

// supSidecarPort is sidecar child's port in h's config.
func supSidecarPort(h *testkit.SupervisorHarness, child string) int {
	if child == supervise.ChildChunker {
		return h.ChunkerPort
	}
	return h.EmbedderPort
}

// supPortRefusals counts the launches of sidecar child that supLog, the
// supervisor log's content, records as refused because another process
// held its port: such a launch counts toward ConsecutiveFailures, yet
// launches nothing and reaches no device step.
func supPortRefusals(supLog, child string, port int) int {
	return strings.Count(supLog, child+" not launched ("+supervise.PortConflictReason(port)+")")
}

// supWaitSidecarFailures waits until sidecar child's record satisfies pred,
// is not port_conflict and has at least n consecutive failures besides the
// launches refused for a held port, and returns it with the refusals.
// Picked ports are released before use, and a sidecar's port is free
// whenever it is down, so a parallel test process can take it and have a
// launch refused (see waitNotStarted in device_test.go). The log is read
// after the state: every refusal the record counts is logged by then,
// unless it is the latest launch, and then the record is port_conflict.
func supWaitSidecarFailures(t *testing.T, h *testkit.SupervisorHarness, child, want string, timeout time.Duration, n int, pred func(supervise.ChildState) bool) (supervise.ChildState, int) {
	t.Helper()
	var refused int
	cs := h.WaitChild(child, want, timeout, func(cs supervise.ChildState) bool {
		refused = supPortRefusals(h.SupervisorLog(), child, supSidecarPort(h, child))
		return cs.State != supervise.ChildPortConflict && pred(cs) && cs.ConsecutiveFailures-refused >= n
	})
	return cs, refused
}

// supStartRunning starts a supervisor and waits until serve is running.
func supStartRunning(t *testing.T, h *testkit.SupervisorHarness) (*testkit.SupervisorProcess, supervise.ChildState) {
	t.Helper()
	sup := h.StartSupervisor()
	return sup, h.WaitServeRunning(supStartupBound)
}

// supContains reports whether want is among got.
func supContains(got []string, want string) bool {
	for _, g := range got {
		if g == want {
			return true
		}
	}
	return false
}

// supRequireUntouched fails unless the foreign fake is alive and was
// never signalled.
func supRequireUntouched(t *testing.T, f *testkit.ForeignFake) {
	t.Helper()
	if !f.Alive() {
		t.Errorf("foreign pid %d is gone; the supervisor must never signal a process it did not start", f.PID)
	}
	if sigs := f.Signals(t); len(sigs) != 0 {
		t.Errorf("foreign pid %d received %v; the supervisor must never signal a process it did not start", f.PID, sigs)
	}
}

// supRequireStopped fails unless every child is recorded stopped with no
// process.
func supRequireStopped(t *testing.T, h *testkit.SupervisorHarness) supervise.State {
	t.Helper()
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state after stop: %v", err)
	}
	for _, child := range supervise.SupervisedChildren() {
		cs := st.Children[child]
		if cs.State != supervise.ChildStopped || cs.PID != 0 || cs.Backoff != nil {
			t.Errorf("%s after stop: state %q pid %d backoff %v; want stopped, no pid, no backoff", child, cs.State, cs.PID, cs.Backoff)
		}
	}
	if st.Heartbeat.StoppedAt == nil {
		t.Errorf("heartbeat after stop has no stopped_at; readers would take the supervisor for running")
	}
	return st
}

func TestSupervisorRelaunchesKilledServe(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	sup, first := supStartRunning(t, h)
	// serve's launch is never held back for a port (only a sidecar's is),
	// so its first relaunch must come after the production first delay.
	if first.ConsecutiveFailures != 0 {
		t.Fatalf("serve running with consecutive_failures %d before the kill; want 0, so the first relaunch's backoff is the production first delay %s",
			first.ConsecutiveFailures, supervise.FirstRestartDelay)
	}

	killedAt := time.Now()
	h.KillFake(first.PID)
	relaunched := supRequireFirstRelaunchLogged(t, h, supervise.ChildServe, first)
	second := h.WaitServe("relaunched as the logged pid", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.PID == relaunched
	})
	if elapsed := time.Since(killedAt); elapsed < supervise.FirstRestartDelay {
		t.Errorf("serve relaunched %s after the kill; want the production first delay %s", elapsed, supervise.FirstRestartDelay)
	}
	running := h.WaitServeRunning(supStartupBound)
	if running.PID != second.PID {
		t.Fatalf("serve pid changed again: %d after relaunch, %d running", second.PID, running.PID)
	}

	if running.RestartsLastHour != 1 {
		t.Errorf("restarts_last_hour = %d, want 1", running.RestartsLastHour)
	}
	if running.LastExit == nil {
		t.Fatalf("last_exit missing after the relaunch")
	}
	if running.LastExit.Signal != syscall.SIGKILL.String() || running.LastExit.Code != nil {
		t.Errorf("last_exit = signal %q code %v; want signal %q and no code", running.LastExit.Signal, running.LastExit.Code, syscall.SIGKILL.String())
	}
	if sup.Exited() {
		t.Errorf("supervisor exited (code %d) while relaunching serve", sup.ExitCode())
	}

	// serve's argv is unchanged by the test-build hook, launch after launch.
	cfg, err := config.LoadSupervisorConfig(h.Config.Path)
	if err != nil {
		t.Fatalf("load the harness config: %v", err)
	}
	wantArgs := strings.Join(supervise.ServeArgs(cfg), " ")
	for _, pid := range []int{first.PID, second.PID} {
		if got := strings.Join(h.FakeRecord(pid).Args, " "); got != wantArgs {
			t.Errorf("serve pid %d argv = %q, want %q", pid, got, wantArgs)
		}
	}

	// Both launches' output landed in serve's log file in log_dir.
	serveLog := h.ServeLog()
	for _, pid := range []int{first.PID, second.PID} {
		if line := supervisorfake.StartLine(supervise.ChildServe, pid); !strings.Contains(serveLog, line) {
			t.Errorf("serve log in %s lacks %q", h.LogDir, line)
		}
	}
}

func TestSupervisorEnforcesChildLogCaps(t *testing.T) {
	t.Parallel()
	// One launch of each child writes more than the production per-file
	// cap; the running supervisor rotates every live file within a few log
	// checks, and all the children's files together stay inside the
	// budget.
	output := testkit.SupervisorFakeBehavior{OutputBytes: supervise.LogFileCap + supervise.LogFileCap/4}
	var opts []testkit.SupervisorHarnessOption
	for _, child := range supervise.SupervisedChildren() {
		opts = append(opts, testkit.WithSupervisorHarnessChildBehavior(child, output))
	}
	h := testkit.NewSupervisorHarness(t, opts...)
	h.StartSupervisor()
	h.WaitAllRunning(supStartupBound)

	deadline := time.Now().Add(5 * supervise.LogCheckInterval)
	for {
		var pending []string
		for _, child := range supervise.SupervisedChildren() {
			live := filepath.Join(h.LogDir, supervise.LogFileName(child))
			liveInfo, liveErr := os.Stat(live)
			_, rotErr := os.Stat(supervise.RotatedLogPath(live, 1))
			if liveErr != nil || rotErr != nil || liveInfo.Size() > supervise.LogFileCap {
				size := int64(-1)
				if liveErr == nil {
					size = liveInfo.Size()
				}
				pending = append(pending, fmt.Sprintf("%s (live %d bytes, cap %d, rotated file error %v)", child, size, supervise.LogFileCap, rotErr))
			}
		}
		if len(pending) == 0 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("child logs not capped within %s: %v", 5*supervise.LogCheckInterval, pending)
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Every capped writer keeps at most LogFilesPerWriter files within its
	// share, and the children's files together stay inside the budget.
	var total int64
	for _, child := range supervise.SupervisedChildren() {
		live := filepath.Join(h.LogDir, supervise.LogFileName(child))
		var writer int64
		for gen := 0; gen <= supervise.LogFilesPerWriter; gen++ {
			path := live
			if gen > 0 {
				path = supervise.RotatedLogPath(live, gen)
			}
			info, err := os.Stat(path)
			if err != nil {
				continue
			}
			if gen >= supervise.LogFilesPerWriter {
				t.Errorf("%s keeps generation %d; at most %d files per writer", child, gen, supervise.LogFilesPerWriter)
			}
			writer += info.Size()
		}
		if writer > supervise.LogWriterBudget {
			t.Errorf("%s logs hold %d bytes, past one writer's budget %d", child, writer, supervise.LogWriterBudget)
		}
		total += writer
	}
	if total > supervise.LogBudgetTotal {
		t.Errorf("the children's logs hold %d bytes, past the total budget %d", total, supervise.LogBudgetTotal)
	}
}

func TestSupervisorSingleInstance(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	sup, serve := supStartRunning(t, h)

	second := h.StartSupervisor()
	if code := second.Wait(t, supExitBound); code == 0 {
		t.Errorf("second supervisor exited 0; want non-zero")
	}
	if !strings.Contains(second.Stderr(), supervise.ErrSupervisorRunning.Error()) {
		t.Errorf("second supervisor stderr = %q; want it to say %q", second.Stderr(), supervise.ErrSupervisorRunning.Error())
	}

	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st.Heartbeat.SupervisorPID != sup.PID || st.Children[supervise.ChildServe].PID != serve.PID {
		t.Errorf("state names supervisor %d serve %d; want %d and %d unchanged",
			st.Heartbeat.SupervisorPID, st.Children[supervise.ChildServe].PID, sup.PID, serve.PID)
	}
	for _, child := range supervise.SupervisedChildren() {
		if recs := h.FakeRecordsOf(child); len(recs) != 1 {
			t.Errorf("%d %s launches recorded; want exactly 1 (the second supervisor must start nothing)", len(recs), child)
		}
		live := h.LiveFakesOf(child)
		if want := st.Children[child].PID; len(live) != 1 || live[0].PID != want {
			t.Errorf("live %s fakes = %d; want exactly the first supervisor's pid %d", child, len(live), want)
		}
	}
	if sup.Exited() {
		t.Errorf("first supervisor exited (code %d)", sup.ExitCode())
	}
}

// supStartAdopted starts a supervisor, SIGKILLs it once serve is running,
// and starts a second supervisor; it returns the second supervisor and
// serve's record once the second has adopted serve and reads it running.
func supStartAdopted(t *testing.T, h *testkit.SupervisorHarness) (*testkit.SupervisorProcess, supervise.ChildState) {
	t.Helper()
	first, serve := supStartRunning(t, h)

	first.Kill(t)
	if !testkit.ProcessMatches(serve.PID, serve.StartIdentity) {
		t.Fatalf("serve pid %d died with its supervisor; a child must outlive it to be adopted", serve.PID)
	}

	// The new supervisor takes the lock (the orphan does not hold it) and
	// adopts serve rather than launching another.
	second := h.StartSupervisor()
	st := h.WaitState("serve adopted by the new supervisor and running", supStartupBound, func(st supervise.State) bool {
		cs := st.Children[supervise.ChildServe]
		return st.Heartbeat.SupervisorPID == second.PID && cs.PID == serve.PID && cs.Adopted && cs.State == supervise.ChildRunning
	})
	adopted := st.Children[supervise.ChildServe]
	if adopted.StartIdentity != serve.StartIdentity {
		t.Errorf("adopted serve identity %q, want %q", adopted.StartIdentity, serve.StartIdentity)
	}
	return second, adopted
}

// supRequireAdoptedExitUnknown fails unless le records the end of an
// adopted serve: the supervisor is not its parent, so neither an exit
// code nor a signal is known, and the description says so.
func supRequireAdoptedExitUnknown(t *testing.T, le *supervise.ExitStatus) {
	t.Helper()
	if le == nil {
		t.Fatalf("last_exit missing after the adopted serve ended")
	}
	if le.Code != nil || le.Signal != "" {
		t.Errorf("last_exit = code %v signal %q; want neither (an adopted child's exit status is never observed)", le.Code, le.Signal)
	}
	if !strings.Contains(le.Description, "status unknown") || !strings.Contains(le.Description, "adopted") {
		t.Errorf("last_exit description %q; want it to say the status is unknown because serve was adopted", le.Description)
	}
}

func TestSupervisorAdoptsServeAfterSupervisorKilled(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	second, serve := supStartAdopted(t, h)

	time.Sleep(supWatchWindow)
	if recs := h.FakeRecords(); len(recs) != 1 {
		t.Errorf("%d serve launches recorded; want 1 (adoption starts no second serve)", len(recs))
	}
	if sigs := h.FakeSignals(serve.PID); len(sigs) != 0 {
		t.Errorf("adopted serve received %v", sigs)
	}
	if second.Exited() {
		t.Errorf("new supervisor exited (code %d): it did not get the lock while serve was orphaned?\nstderr: %s", second.ExitCode(), second.Stderr())
	}
	cs := h.WaitServeRunning(supStartupBound)
	if cs.PID != serve.PID || !cs.Adopted {
		t.Errorf("after the watch window serve is pid %d adopted=%v; want pid %d adopted", cs.PID, cs.Adopted, serve.PID)
	}
}

func TestSupervisorRelaunchesAdoptedServeThatExits(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	sup, adopted := supStartAdopted(t, h)

	// The adopted serve dies: the polling watcher must notice, and the
	// normal policy relaunch it (production first delay, within 10 s).
	killedAt := time.Now()
	h.KillFake(adopted.PID)
	relaunched := h.WaitServe("relaunched in place of the adopted pid", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0 && cs.PID != adopted.PID
	})
	if elapsed := time.Since(killedAt); elapsed < supervise.FirstRestartDelay {
		t.Errorf("serve relaunched %s after the kill; want the production first delay %s", elapsed, supervise.FirstRestartDelay)
	}
	if relaunched.Adopted {
		t.Errorf("serve pid %d recorded adopted; the supervisor launched it", relaunched.PID)
	}
	running := h.WaitServeRunning(supStartupBound)
	if running.PID != relaunched.PID {
		t.Fatalf("serve pid changed again: %d after relaunch, %d running", relaunched.PID, running.PID)
	}

	supRequireAdoptedExitUnknown(t, running.LastExit)
	if want := adopted.RestartsLastHour + 1; running.RestartsLastHour != want {
		t.Errorf("restarts_last_hour = %d, want %d (adopted %d plus this relaunch)", running.RestartsLastHour, want, adopted.RestartsLastHour)
	}
	if running.ConsecutiveFailures != 1 {
		t.Errorf("consecutive_failures = %d, want 1", running.ConsecutiveFailures)
	}
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st.Heartbeat.SupervisorPID != sup.PID || sup.Exited() {
		t.Errorf("heartbeat names supervisor %d (exited %v); want the adopting supervisor %d still running", st.Heartbeat.SupervisorPID, sup.Exited(), sup.PID)
	}
	live := h.LiveFakes()
	if len(live) != 1 || live[0].PID != running.PID {
		t.Errorf("live serve fakes = %v; want exactly the relaunched pid %d", live, running.PID)
	}
}

func TestSupervisorStopStopsAdoptedServe(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	sup, adopted := supStartAdopted(t, h)

	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, strconv.Itoa(sup.PID)) {
		t.Errorf("stop stdout %q does not name the stopped supervisor pid %d", res.Stdout, sup.PID)
	}
	if code := sup.Wait(t, supExitBound); code != 0 {
		t.Errorf("supervisor exited %d after stop; want 0", code)
	}
	testkit.WaitProcessGone(t, adopted.PID, adopted.StartIdentity, supExitBound)
	if sigs := h.FakeSignals(adopted.PID); !supContains(sigs, syscall.SIGTERM.String()) {
		t.Errorf("adopted serve received %v; want SIGTERM", sigs)
	}
	st := supRequireStopped(t, h)
	supRequireAdoptedExitUnknown(t, st.Children[supervise.ChildServe].LastExit)

	// Nothing respawns.
	launches := len(h.FakeRecords())
	time.Sleep(supWatchWindow)
	if got := len(h.FakeRecords()); got != launches {
		t.Errorf("%d serve launches after stop; want none", got-launches)
	}
	if live := h.LiveFakes(); len(live) != 0 {
		t.Errorf("%d serve fakes alive after stop", len(live))
	}
	supRequireStopped(t, h)
}

func TestSupervisorRelaunchesServeThatDiedWhileDown(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	first, serve := supStartRunning(t, h)
	first.Kill(t)
	h.KillFake(serve.PID)

	second := h.StartSupervisor()
	cs := h.WaitServe("relaunched in place of the dead recorded pid", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0 && cs.PID != serve.PID
	})
	if cs.Adopted {
		t.Errorf("serve pid %d recorded adopted; the new supervisor launched it", cs.PID)
	}
	running := h.WaitServeRunning(supStartupBound)
	if running.LastExit == nil || running.LastExit.Code != nil || running.LastExit.Signal != "" {
		t.Errorf("last_exit = %+v; want an exit with unknown status (it died while no supervisor ran)", running.LastExit)
	}
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st.Heartbeat.SupervisorPID != second.PID {
		t.Errorf("heartbeat names supervisor %d, want %d", st.Heartbeat.SupervisorPID, second.PID)
	}
	if live := h.LiveFakes(); len(live) != 1 {
		t.Errorf("%d live serve fakes; want 1", len(live))
	}
}

func TestSupervisorNeverSignalsRecordedPIDNowHeldByStranger(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	stranger := h.StartForeignFake(0)

	// A recorded serve whose PID now names the stranger: the identity is a
	// real one, but of another process (this test process).
	otherIdentity, err := supervise.ProcessIdentity(os.Getpid())
	if err != nil {
		t.Fatalf("read this process's identity: %v", err)
	}
	if otherIdentity == stranger.Identity {
		t.Fatalf("identities of two live processes are equal: %q", otherIdentity)
	}
	recorded := time.Now().Add(-time.Hour)
	if err := supervise.WriteState(h.StateDir, supervise.State{
		Heartbeat: supervise.Heartbeat{BeatAt: recorded, StartedAt: recorded},
		Children: map[string]supervise.ChildState{
			supervise.ChildServe: {
				State:         supervise.ChildRunning,
				PID:           stranger.PID,
				StartIdentity: otherIdentity,
				StartedAt:     &recorded,
				UpdatedAt:     recorded,
			},
		},
	}); err != nil {
		t.Fatalf("write the recorded state: %v", err)
	}

	h.StartSupervisor()
	cs := h.WaitServe("relaunched instead of adopting the stranger", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0 && cs.PID != stranger.PID
	})
	if cs.Adopted {
		t.Errorf("serve pid %d recorded adopted; want a fresh launch", cs.PID)
	}
	h.WaitServeRunning(supStartupBound)
	supRequireUntouched(t, stranger)

	if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	supRequireUntouched(t, stranger)
}

func TestSupervisorNeverSignalsForeignHolderOfServePort(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	holder := h.StartForeignFake(h.Port)

	sup := h.StartSupervisor()
	// The holder answers HTTP on serve's port the whole time; no state
	// read on the way to backoff may show serve running or ready.
	var readySeen []string
	cs := h.WaitServe("backing off after two launches failed to bind", supRelaunchBound, func(cs supervise.ChildState) bool {
		if cs.State == supervise.ChildRunning || cs.ReadyAt != nil {
			readySeen = append(readySeen, fmt.Sprintf("pid %d state %s ready_at %v", cs.PID, cs.State, cs.ReadyAt))
		}
		return cs.State == supervise.ChildBackoff && cs.ConsecutiveFailures >= 2
	})
	if len(readySeen) > 0 {
		t.Errorf("serve recorded running or ready while only the foreign holder answered on its port: %v", readySeen)
	}
	if strings.Contains(h.SupervisorLog(), supReadyLogFragment) {
		t.Errorf("supervisor log records serve ready (%q) while only the foreign holder answered:\n%s", supReadyLogFragment, h.SupervisorLog())
	}
	if cs.LastExit == nil || cs.LastExit.Code == nil || *cs.LastExit.Code != supervisorfake.ExitPortTaken {
		t.Errorf("last_exit = %+v; want the fake's port-taken status %d", cs.LastExit, supervisorfake.ExitPortTaken)
	}
	supRequireUntouched(t, holder)
	if !supervise.ReadinessProbe(context.Background(), h.Port) {
		t.Errorf("the foreign holder stopped answering on port %d", h.Port)
	}
	if live := h.LiveFakes(); len(live) != 0 {
		t.Errorf("%d serve fakes alive; every launch should have failed to bind", len(live))
	}

	if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	if code := sup.Wait(t, supExitBound); code != 0 {
		t.Errorf("supervisor exited %d after stop; want 0", code)
	}
	supRequireUntouched(t, holder)
}

func TestSupervisorServeNeverReadyFromForeignAnswerOnItsPort(t *testing.T) {
	t.Parallel()
	// serve stays alive without binding its port while a foreign process
	// answers HTTP there: the probe alone would read ready, ownership of
	// the listener must not.
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessFakeBehavior(testkit.SupervisorFakeBehavior{NoListen: true}))
	holder := h.StartForeignFake(h.Port)

	sup := h.StartSupervisor()
	serve := h.WaitServe("launched", supStartupBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0
	})
	rec := h.FakeRecord(serve.PID)

	deadline := time.Now().Add(supNotReadyWindow)
	for time.Now().Before(deadline) {
		st, err := h.ReadState()
		if err != nil {
			t.Fatalf("read state: %v", err)
		}
		cs := st.Children[supervise.ChildServe]
		if cs.PID != serve.PID || cs.State != supervise.ChildWaiting || cs.ReadyAt != nil {
			t.Fatalf("serve became pid %d state %q ready_at %v; want pid %d still waiting, never ready, while only the foreign holder answers",
				cs.PID, cs.State, cs.ReadyAt, serve.PID)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !testkit.ProcessMatches(serve.PID, rec.Identity) {
		t.Fatalf("serve pid %d exited; the test needs it alive and not listening", serve.PID)
	}
	if !supervise.ReadinessProbe(context.Background(), h.Port) {
		t.Fatalf("nothing answers on port %d; the foreign holder must answer for this test to mean anything", h.Port)
	}
	if strings.Contains(h.SupervisorLog(), supReadyLogFragment) {
		t.Errorf("supervisor log records serve ready (%q):\n%s", supReadyLogFragment, h.SupervisorLog())
	}
	supRequireUntouched(t, holder)

	if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	if code := sup.Wait(t, supExitBound); code != 0 {
		t.Errorf("supervisor exited %d after stop; want 0", code)
	}
	testkit.WaitProcessGone(t, serve.PID, rec.Identity, supExitBound)
	supRequireUntouched(t, holder)
}

func TestSupervisorStopStopsEverythingAndNothingRespawns(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	bystander := h.StartForeignFake(0)
	sup := h.StartSupervisor()
	running := h.WaitAllRunning(supStartupBound)

	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if !strings.Contains(res.Stdout, strconv.Itoa(sup.PID)) {
		t.Errorf("stop stdout %q does not name the stopped supervisor pid %d", res.Stdout, sup.PID)
	}
	if code := sup.Wait(t, supExitBound); code != 0 {
		t.Errorf("supervisor exited %d after stop; want 0", code)
	}
	launches := map[string]int{}
	for _, child := range supervise.SupervisedChildren() {
		cs := running.Children[child]
		testkit.WaitProcessGone(t, cs.PID, cs.StartIdentity, supExitBound)
		if sigs := h.FakeSignalsOf(child, cs.PID); !supContains(sigs, syscall.SIGTERM.String()) {
			t.Errorf("%s received %v; want SIGTERM first", child, sigs)
		}
		launches[child] = len(h.FakeRecordsOf(child))
	}
	supRequireStopped(t, h)
	if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
		t.Errorf("stop marker set = %v (err %v); want set", set, err)
	}
	supRequireUntouched(t, bystander)

	// Nothing respawns: no child, and not a new supervisor run.
	time.Sleep(supWatchWindow)
	rerun := h.RunCLI(supExitBound, "supervise", "run")
	if rerun.ExitCode == 0 {
		t.Errorf("supervise run after stop exited 0; want a refusal while the stop marker is set")
	}
	for _, child := range supervise.SupervisedChildren() {
		if got := len(h.FakeRecordsOf(child)); got != launches[child] {
			t.Errorf("%d %s launches after stop; want none", got-launches[child], child)
		}
		if live := h.LiveFakesOf(child); len(live) != 0 {
			t.Errorf("%d %s fakes alive after stop", len(live), child)
		}
	}
	supRequireStopped(t, h)
	supRequireUntouched(t, bystander)
}

func TestSupervisorStopEscalatesToSIGKILLAfterGrace(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessFakeBehavior(testkit.SupervisorFakeBehavior{IgnoreSIGTERM: true}))
	sup, serve := supStartRunning(t, h)

	res := h.RunCLI(supCLIBound, "supervise", "stop")
	if res.ExitCode != 0 {
		t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	if res.Elapsed < testkit.SupervisorHookStopGrace {
		t.Errorf("stop returned after %s; a child ignoring SIGTERM gets the full grace %s", res.Elapsed, testkit.SupervisorHookStopGrace)
	}
	if code := sup.Wait(t, supExitBound); code != 0 {
		t.Errorf("supervisor exited %d after stop; want 0", code)
	}
	testkit.WaitProcessGone(t, serve.PID, serve.StartIdentity, supExitBound)
	if sigs := h.FakeSignals(serve.PID); !supContains(sigs, syscall.SIGTERM.String()) {
		t.Errorf("serve received %v; want SIGTERM before the SIGKILL", sigs)
	}
	st := supRequireStopped(t, h)
	if le := st.Children[supervise.ChildServe].LastExit; le == nil || le.Signal != syscall.SIGKILL.String() {
		t.Errorf("serve last_exit = %+v; want ended by SIGKILL", le)
	}
}

func TestSupervisorStopStopsOrphanedChildren(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		brokenConfig  bool
		ignoreSIGTERM bool
	}{
		{name: "valid config"},
		{name: "invalid supervisor.yaml", brokenConfig: true},
		{name: "orphan ignores SIGTERM", ignoreSIGTERM: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessFakeBehavior(testkit.SupervisorFakeBehavior{IgnoreSIGTERM: tc.ignoreSIGTERM}))
			bystander := h.StartForeignFake(0)
			sup := h.StartSupervisor()
			running := h.WaitAllRunning(supStartupBound)
			serve := running.Children[supervise.ChildServe]
			sup.Kill(t)
			if tc.brokenConfig {
				h.BreakConfig(testkit.SupervisorVariantUnknownKey)
			}

			res := h.RunCLI(supCLIBound, "supervise", "stop")
			if res.ExitCode != 0 {
				t.Fatalf("supervise stop exited %d\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
			}
			// Every orphan is stopped and reported, serve first and then
			// the sidecars in reverse start order, one line each.
			var want []string
			for _, child := range supStopOrder {
				want = append(want, fmt.Sprintf("%s (pid %d)", child, running.Children[child].PID))
			}
			if got := supStoppedChildLines(res.Stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("stop reported the orphans as\n%s\nwant, in this order,\n%s\nstdout: %s", strings.Join(got, "\n"), strings.Join(want, "\n"), res.Stdout)
			}
			for _, child := range supStopOrder {
				cs := running.Children[child]
				testkit.WaitProcessGone(t, cs.PID, cs.StartIdentity, supExitBound)
				if sigs := h.FakeSignalsOf(child, cs.PID); !supContains(sigs, syscall.SIGTERM.String()) {
					t.Errorf("orphaned %s received %v; want SIGTERM", child, sigs)
				}
			}
			if sigs := h.FakeSignals(serve.PID); !supContains(sigs, syscall.SIGTERM.String()) {
				t.Errorf("orphaned serve received %v; want SIGTERM first", sigs)
			}
			if tc.ignoreSIGTERM && res.Elapsed < testkit.SupervisorHookStopGrace {
				t.Errorf("stop returned after %s; an orphan ignoring SIGTERM gets the full grace %s", res.Elapsed, testkit.SupervisorHookStopGrace)
			}
			supRequireStopped(t, h)
			supRequireUntouched(t, bystander)
		})
	}
}

// supStopOrder is the order `supervise stop` stops orphaned children in:
// the reverse of the start order (embedder, chunker, serve).
var supStopOrder = []string{supervise.ChildServe, supervise.ChildChunker, supervise.ChildEmbedder}

// supStoppedChildLines returns the "<child> (pid N)" prefix of each line
// of `supervise stop` output that reports a stopped or killed child, in
// output order.
func supStoppedChildLines(stdout string) []string {
	var out []string
	for _, line := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(line, "supervisor ") {
			continue
		}
		if i := strings.Index(line, ")"); i > 0 && (strings.HasSuffix(line, ") stopped") || strings.HasSuffix(line, ") killed after the stop grace")) {
			out = append(out, line[:i+1])
		}
	}
	return out
}

func TestSupervisorRestartServe(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	sup, first := supStartRunning(t, h)

	// One unrequested exit first, so the operator restart has a
	// consecutive-failure count to reset.
	h.KillFake(first.PID)
	old := h.WaitServe("relaunched after the kill and running", supRelaunchBound+supStartupBound, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildRunning && cs.PID > 0 && cs.PID != first.PID
	})
	h.FakeRecord(old.PID)
	if old.ConsecutiveFailures != 1 || old.RestartsLastHour != 1 {
		t.Fatalf("before restart: consecutive_failures %d restarts_last_hour %d; want 1 and 1", old.ConsecutiveFailures, old.RestartsLastHour)
	}

	res := h.RunCLI(supCLIBound, "supervise", "restart", supervise.ChildServe)
	if res.ExitCode != 0 {
		t.Fatalf("supervise restart serve exited %d\nstderr: %s", res.ExitCode, res.Stderr)
	}
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	newPID := st.Children[supervise.ChildServe].PID
	if newPID <= 0 || newPID == old.PID {
		t.Fatalf("serve pid after restart = %d; want a new pid (was %d)", newPID, old.PID)
	}
	for _, pid := range []int{old.PID, newPID} {
		if !strings.Contains(res.Stdout, strconv.Itoa(pid)) {
			t.Errorf("restart stdout %q does not name pid %d", res.Stdout, pid)
		}
	}
	if st.Heartbeat.SupervisorPID != sup.PID || sup.Exited() {
		t.Errorf("heartbeat names supervisor %d (exited %v); want the same supervisor %d still running", st.Heartbeat.SupervisorPID, sup.Exited(), sup.PID)
	}
	testkit.WaitProcessGone(t, old.PID, old.StartIdentity, supExitBound)
	if sigs := h.FakeSignals(old.PID); !supContains(sigs, syscall.SIGTERM.String()) {
		t.Errorf("old serve received %v; want SIGTERM", sigs)
	}
	running := h.WaitServeRunning(supStartupBound)
	if running.PID != newPID {
		t.Errorf("running serve pid %d, want the restarted pid %d", running.PID, newPID)
	}
	// The operator restart counts as a relaunch and resets the failures.
	if running.RestartsLastHour != 2 || running.ConsecutiveFailures != 0 {
		t.Errorf("after restart: restarts_last_hour %d consecutive_failures %d; want 2 and 0", running.RestartsLastHour, running.ConsecutiveFailures)
	}
}

func TestSupervisorRestartServeRefusedWithoutSupervisor(t *testing.T) {
	t.Parallel()
	refusal := "recall: supervise restart: " + supervise.ErrNoSupervisor.Error()
	const (
		staleNone   = ""
		staleDead   = "dead"   // control record names a supervisor PID that has exited
		staleReused = "reused" // control record's PID now names another process
	)
	cases := []struct {
		name string
		// orphan starts a supervisor and SIGKILLs it, leaving serve
		// running with no supervisor.
		orphan bool
		// stale writes a control record naming no live supervisor.
		stale string
	}{
		{name: "no supervisor ever ran"},
		{name: "supervisor killed, serve orphaned", orphan: true},
		{name: "control record names a dead pid", stale: staleDead},
		{name: "control record names a reused pid", stale: staleReused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			var serve supervise.ChildState
			if tc.orphan {
				var sup *testkit.SupervisorProcess
				sup, serve = supStartRunning(t, h)
				sup.Kill(t)
			}
			var stranger *testkit.ForeignFake
			if tc.stale != staleNone {
				rec := supervise.ControlRecord{StateDir: h.StateDir, LogDir: h.LogDir, StartedAt: time.Now().Add(-time.Hour)}
				switch tc.stale {
				case staleDead:
					gone := h.StartForeignFake(0)
					gone.Kill(t)
					rec.SupervisorPID, rec.StartIdentity = gone.PID, gone.Identity
				case staleReused:
					stranger = h.StartForeignFake(0)
					otherIdentity, err := supervise.ProcessIdentity(os.Getpid())
					if err != nil {
						t.Fatalf("read this process's identity: %v", err)
					}
					rec.SupervisorPID, rec.StartIdentity = stranger.PID, otherIdentity
				}
				if err := os.MkdirAll(h.ControlDir, 0o700); err != nil {
					t.Fatalf("create control dir: %v", err)
				}
				if err := supervise.WriteControlRecord(h.ControlDir, rec); err != nil {
					t.Fatalf("write the stale control record: %v", err)
				}
			}

			res := h.RunCLI(supCLIBound, "supervise", "restart", supervise.ChildServe)
			if res.ExitCode == 0 {
				t.Errorf("restart without a supervisor exited 0")
			}
			if !strings.Contains(res.Stderr, refusal) {
				t.Errorf("restart stderr = %q; want %q", res.Stderr, refusal)
			}
			request := filepath.Join(h.ControlDir, supervise.RestartRequestPrefix+supervise.ChildServe)
			if _, err := os.Lstat(request); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("refused restart left a restart request %s (lstat err %v)", request, err)
			}
			if stranger != nil {
				supRequireUntouched(t, stranger)
			}
			if tc.orphan {
				if !testkit.ProcessMatches(serve.PID, serve.StartIdentity) {
					t.Errorf("orphaned serve pid %d is gone; a refused restart must not touch it", serve.PID)
				}
				if sigs := h.FakeSignals(serve.PID); len(sigs) != 0 {
					t.Errorf("orphaned serve received %v", sigs)
				}
				if recs := h.FakeRecords(); len(recs) != 1 {
					t.Errorf("%d serve launches; a refused restart starts nothing", len(recs))
				}
			}
		})
	}
}

func TestSupervisorRunRefusesInvalidConfig(t *testing.T) {
	t.Parallel()
	for _, c := range testkit.SupervisorConfigRefusalCases {
		t.Run(c.Variant.String(), func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessVariant(c.Variant))

			res := h.RunCLI(supExitBound, "supervise", "run")
			if res.ExitCode == 0 {
				t.Errorf("supervise run exited 0 on a refused config")
			}
			if lines := strings.Split(strings.TrimSuffix(res.Stderr, "\n"), "\n"); len(lines) != 1 || lines[0] == "" || !strings.HasSuffix(res.Stderr, "\n") {
				t.Errorf("stderr = %q; want exactly one line", res.Stderr)
			}
			if res.Stdout != "" {
				t.Errorf("stdout = %q; want nothing", res.Stdout)
			}

			// Nothing beside the config home appears in the fixture's root
			// (where serve.state_dir, log_dir and the fake's directory would
			// be), and no default state directory is created.
			entries, err := os.ReadDir(h.ConfigRoot)
			if err != nil {
				t.Fatalf("read the fixture root: %v", err)
			}
			for _, e := range entries {
				if e.Name() != testkit.SupervisorFixtureConfigHomeName {
					t.Errorf("refused run created %s in the fixture root", e.Name())
				}
			}
			for _, dir := range []string{h.DefaultStateDir, h.DataHome, h.StateHome} {
				if _, err := os.Stat(dir); !os.IsNotExist(err) {
					t.Errorf("refused run created %s (stat err %v)", dir, err)
				}
			}
		})
	}
}

// Off is held for the supervisor's lifetime, including automatic serve
// relaunch and explicit serve restart after an on edit. Both stop paths
// preserve off records while stopping the only supervised process.
func TestSupervisorSemanticOffServeLifecycle(t *testing.T) {
	t.Parallel()
	for _, orphan := range []bool{false, true} {
		t.Run(strconv.FormatBool(orphan), func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t,
				testkit.WithSupervisorHarnessReadinessBound(startLongBound),
				testkit.WithSupervisorHarnessConfig(testkit.WithSupervisorStateDir(t.TempDir())))
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			sup, serve := supStartRunning(t, h)
			startRequireNotDegraded(t, serve)
			if !orphan {
				testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
				h.KillFake(serve.PID)
				pid := supRequireFirstRelaunchLogged(t, h, supervise.ChildServe, serve)
				serve = h.WaitServe("off-snapshot serve relaunched and ready", supStartupBound, func(cs supervise.ChildState) bool {
					return cs.PID == pid && cs.State == supervise.ChildRunning
				})
				startRequireNotDegraded(t, serve)
				res := h.RunCLI(supCLIBound, "supervise", "restart", supervise.ChildServe)
				if res.ExitCode != 0 || res.Stderr != "" {
					t.Fatalf("off-snapshot serve restart: %+v", res)
				}
				old := serve
				serve = h.WaitServeRunning(supStartupBound)
				if serve.PID == old.PID || serve.RestartsLastHour != old.RestartsLastHour+1 || serve.ConsecutiveFailures != 0 {
					t.Fatalf("serve restart: old=%+v new=%+v", old, serve)
				}
				startRequireNotDegraded(t, serve)
				testkit.WaitProcessGone(t, old.PID, old.StartIdentity, supExitBound)
				if sigs := h.FakeSignals(old.PID); !supContains(sigs, syscall.SIGTERM.String()) {
					t.Errorf("serve restart signals = %v, want SIGTERM", sigs)
				}
			}
			before, err := h.ReadState()
			if err != nil {
				t.Fatal(err)
			}
			requireSemanticOffChildren(t, before)
			model, err := os.ReadFile(config.ModelConfigPath(h.StateDir))
			if err != nil {
				t.Fatal(err)
			}
			if orphan {
				sup.Kill(t)
			}
			res := h.RunCLI(supCLIBound, "supervise", "stop")
			if res.ExitCode != 0 || res.Stderr != "" {
				t.Fatalf("off stop (orphan=%v): %+v", orphan, res)
			}
			if !orphan && sup.Wait(t, supExitBound) != 0 {
				t.Error("supervisor did not exit cleanly")
			}
			testkit.WaitProcessGone(t, serve.PID, serve.StartIdentity, supExitBound)
			if sigs := h.FakeSignals(serve.PID); !supContains(sigs, syscall.SIGTERM.String()) {
				t.Errorf("serve stop signals = %v, want SIGTERM", sigs)
			}
			after, err := h.ReadState()
			if err != nil {
				t.Fatal(err)
			}
			requireSemanticOffChildren(t, after)
			for _, child := range restartSidecars {
				if !reflect.DeepEqual(after.Children[child], before.Children[child]) || len(h.FakeRecordsOf(child)) != 0 {
					t.Errorf("stop changed or launched off %s", child)
				}
			}
			if cs := after.Children[supervise.ChildServe]; cs.State != supervise.ChildStopped || cs.PID != 0 || cs.LastExit == nil || cs.Backoff != nil {
				t.Errorf("serve after stop = %+v", cs)
			}
			if after.Heartbeat.StoppedAt == nil {
				t.Error("stop left a live heartbeat")
			}
			if set, err := supervise.StopMarkerSet(h.ControlDir); err != nil || !set {
				t.Errorf("stop marker: set=%v err=%v", set, err)
			}
			if calls := h.NvidiaSMICalls(); len(calls) != 0 {
				t.Errorf("off lifecycle did device work: %+v", calls)
			}
			if data, err := os.ReadFile(config.ModelConfigPath(h.StateDir)); err != nil || string(data) != string(model) {
				t.Errorf("stop changed model config: %v", err)
			}
		})
	}
}
