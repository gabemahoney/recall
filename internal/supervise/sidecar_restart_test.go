package supervise_test

// Scope: each sidecar's own supervision,
// table-driven over the embedder and the chunker. A real supervisor (the
// testkit hook binary) runs the fake as serve and as both sidecars;
// asserted from the fakes' records, the durable child state and the
// supervisor log:
//
//   - a killed sidecar is relaunched after the production first delay:
//     the supervisor logs its exit with that delay as the backoff and
//     launches it within the backoff plus scheduling slack of the exit
//     line, with its exit and restart in its record; repeated failure
//     puts it in backoff with growing consecutive failures, recording no
//     device mode or device; a relaunch refused because another process
//     holds its port is counted among those failures and in the delay,
//     but is none of the sidecar's own (a case holds the port across a
//     relaunch); a first launch so refused makes the launch after it a
//     relaunch and leaves its failure in the count, so the restarts and
//     the delay are measured from the record before the kill (a case
//     holds the port when the supervisor starts); serve and the other
//     sidecar keep their PIDs throughout and serve is never signalled or
//     relaunched;
//   - a supervisor SIGKILLed while the sidecars run is replaced by one
//     that adopts them: no second sidecar launch, never recorded as a
//     port conflict or not started, serve's PID unchanged, each sidecar's
//     recorded device mode and device kept (the chunker on the CPU and on
//     a dedicated device) without a new device listing;
//   - `recall supervise restart embedder|chunker` restarts only that
//     child: a new PID for it, the same PIDs for serve and the other
//     sidecar, one restart more than before it (a case holds the port
//     when the supervisor starts);
//   - serve relaunched while a sidecar is down (after serve's first
//     launch) is relaunched at once, never held for the readiness bound,
//     and its record names that sidecar as missing at that launch.
//
// Not here: single instance with sidecars (supervisor_test.go), start
// order and the readiness bound (sidecar_start_test.go), the
// port_conflict record of a sidecar whose port is held from before the
// supervisor starts, the restart command's refusal while it is held and
// the holder never being signalled (sidecar_portconflict_test.go), the
// CLI's restart argument handling (cmd/recall).

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// restartQuickExitCode is the status a sidecar fake exits with at once
// in the repeated-failure case.
const restartQuickExitCode = 7

// restartSidecars are the cases of every test here.
var restartSidecars = []string{supervise.ChildEmbedder, supervise.ChildChunker}

// restartOther returns the sidecar that is not child.
func restartOther(child string) string {
	if child == supervise.ChildEmbedder {
		return supervise.ChildChunker
	}
	return supervise.ChildEmbedder
}

// restartRequireUnchanged fails unless each named child still runs as the
// PID in before, and serve was never signalled or launched again.
func restartRequireUnchanged(t *testing.T, h *testkit.SupervisorHarness, before supervise.State, children ...string) {
	t.Helper()
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	for _, child := range children {
		want := before.Children[child]
		if got := st.Children[child]; got.PID != want.PID || got.State != supervise.ChildRunning {
			t.Errorf("%s: pid %d state %q; want pid %d still running", child, got.PID, got.State, want.PID)
		}
		if !testkit.ProcessMatches(want.PID, want.StartIdentity) {
			t.Errorf("%s pid %d is gone", child, want.PID)
		}
	}
	serve := before.Children[supervise.ChildServe]
	if sigs := h.FakeSignals(serve.PID); len(sigs) != 0 {
		t.Errorf("serve pid %d received %v; a sidecar's supervision must never touch serve", serve.PID, sigs)
	}
	if recs := h.FakeRecords(); len(recs) != 1 {
		t.Errorf("%d serve launches; want 1 (serve is never relaunched because of a sidecar)", len(recs))
	}
	if cs := st.Children[supervise.ChildServe]; cs.RestartsLastHour != 0 {
		t.Errorf("serve restarts_last_hour = %d; want 0", cs.RestartsLastHour)
	}
}

// restartHoldPort listens on child's port on 127.0.0.2 until the test
// closes the listener, beside a running sidecar's own 127.0.0.1 listener.
// The supervisor's check before a launch counts a listener on any
// address, so it refuses every launch of child while the hold lasts, as
// when a parallel test process takes the port; readiness counts only a
// listener 127.0.0.1 reaches, so the running sidecar is left alone.
func restartHoldPort(t *testing.T, h *testkit.SupervisorHarness, child string) net.Listener {
	t.Helper()
	l, err := restartListenPort(t, h, child)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// restartListenPort is restartHoldPort's listener, with its error
// returned: before the supervisor starts, another process can hold the
// port.
func restartListenPort(t *testing.T, h *testkit.SupervisorHarness, child string) (net.Listener, error) {
	port := supSidecarPort(h, child)
	l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.2", strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("hold %s's port %d on 127.0.0.2: %w", child, port, err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, nil
}

// restartStartAll makes a harness, starts a supervisor on it and waits
// until every child runs. With heldAtStart the test holds child's port
// from before the start until the supervisor refuses child's first
// launch, as when a parallel test process takes the picked port first:
// the launch after the refusal is counted as a relaunch, and the refusal
// stays in child's consecutive failures, so the returned record starts
// from both. In every case it requires child's running record to match
// the launches the supervisor log records as held back: none, no restart
// and no failure; otherwise one restart and a failure for each.
func restartStartAll(t *testing.T, child string, heldAtStart bool) (*testkit.SupervisorHarness, *testkit.SupervisorProcess, supervise.State) {
	t.Helper()
	h := testkit.NewSupervisorHarness(t)
	var holder net.Listener
	if heldAtStart {
		// Another process can take the picked port before the test holds
		// it, the race the hold stands in for; the case then takes fresh
		// ports.
		deadline := time.Now().Add(supStartupBound)
		for {
			l, err := restartListenPort(t, h, child)
			if err == nil {
				holder = l
				break
			}
			if !errors.Is(err, syscall.EADDRINUSE) || !time.Now().Before(deadline) {
				t.Fatal(err)
			}
			t.Logf("%v; taking fresh ports", err)
			h = testkit.NewSupervisorHarness(t)
		}
	}
	sup := h.StartSupervisor()
	if holder != nil {
		h.WaitChild(child, "first launch refused while the test holds its port", supStartupBound, func(cs supervise.ChildState) bool {
			return cs.State == supervise.ChildPortConflict
		})
		_ = holder.Close()
	}
	st := h.WaitAllRunning(supStartupBound)
	// The log is read after the state: each launch held back (a port
	// conflict or no usable device) is logged before the launch after it,
	// so every one before the running launch is logged by now. Held-back
	// launches count toward the consecutive failures but not the restarts,
	// and only the launch after them is a relaunch; with none held back,
	// the first launch is no relaunch and leaves no failure.
	cs := st.Children[child]
	deferred := strings.Count(h.SupervisorLog(), child+" not launched (")
	if heldAtStart && deferred == 0 {
		t.Fatalf("supervisor log records no %s launch held back for the port the test held; the held-at-start case shows nothing", child)
	}
	wantRestarts := 0
	if deferred > 0 {
		wantRestarts = 1
	}
	if cs.RestartsLastHour != wantRestarts || cs.ConsecutiveFailures != deferred {
		t.Fatalf("%s running after %d launches held back: restarts_last_hour %d consecutive_failures %d; want %d and %d",
			child, deferred, cs.RestartsLastHour, cs.ConsecutiveFailures, wantRestarts, deferred)
	}
	return h, sup, st
}

func TestSupervisorRelaunchesKilledSidecarLeavingServe(t *testing.T) {
	t.Parallel()
	cases := []struct {
		child string
		// heldAtStart: the test holds the sidecar's port from before the
		// supervisor starts until its first launch is refused.
		heldAtStart bool
		// held: the test holds the sidecar's port from before the second
		// kill until the relaunch after it is refused.
		held bool
	}{
		{child: supervise.ChildEmbedder},
		{child: supervise.ChildChunker},
		{child: supervise.ChildEmbedder, heldAtStart: true},
		{child: supervise.ChildChunker, heldAtStart: true},
		{child: supervise.ChildEmbedder, held: true},
		{child: supervise.ChildChunker, held: true},
	}
	for _, tc := range cases {
		child, name := tc.child, tc.child
		if tc.heldAtStart {
			name += ", port held at start"
		}
		if tc.held {
			name += ", port held at a relaunch"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// The restarts and the first delay are measured from first: a
			// first launch refused for a held port makes the launch after
			// it a restart and stays in the consecutive failures.
			h, sup, before := restartStartAll(t, child, tc.heldAtStart)
			first := before.Children[child]

			killedAt := time.Now()
			h.KillFakeOf(child, first.PID)
			relaunched := supRequireFirstRelaunchLogged(t, h, child, first)
			second := h.WaitChild(child, "relaunched as the logged pid", supRelaunchBound, func(cs supervise.ChildState) bool {
				return cs.PID == relaunched
			})
			if elapsed, want := time.Since(killedAt), supervise.DefaultRestartPolicy.Delay(first.ConsecutiveFailures+1); elapsed < want {
				t.Errorf("%s relaunched %s after the kill; want at least the backoff %s for one failure more than the %d before the kill",
					child, elapsed, want, first.ConsecutiveFailures)
			}
			running := h.WaitChildRunning(child, supStartupBound)
			if running.PID != second.PID {
				t.Fatalf("%s pid changed again: %d after relaunch, %d running", child, second.PID, running.PID)
			}
			if running.RestartsLastHour-first.RestartsLastHour != 1 || running.LastExit == nil || running.LastExit.Signal != syscall.SIGKILL.String() {
				t.Errorf("%s after the relaunch: restarts_last_hour %d (%d before the kill) last_exit %+v; want 1 more and a SIGKILL exit",
					child, running.RestartsLastHour, first.RestartsLastHour, running.LastExit)
			}
			restartRequireUnchanged(t, h, before, supervise.ChildServe, restartOther(child))

			// Repeated failure: from now on each launch exits at once.
			h.SetFakeBehaviorOf(child, testkit.SupervisorFakeBehavior{ExitOnStart: true, ExitCode: restartQuickExitCode})
			var holder net.Listener
			if tc.held {
				holder = restartHoldPort(t, h, child)
			}
			h.KillFakeOf(child, running.PID)
			if holder != nil {
				h.WaitChild(child, "refused while the test holds its port", supRelaunchBound, func(cs supervise.ChildState) bool {
					return cs.State == supervise.ChildPortConflict
				})
				_ = holder.Close()
			}
			// A launch refused for a held port, the first launch included,
			// counts toward the consecutive failures (and so the delay), but
			// is no failure of the sidecar's.
			const failures = 3 // the kill after a short run, the relaunch after it, and that relaunch's quick exit
			backoff, refused := supWaitSidecarFailures(t, h, child, "backing off after repeated failures", supRelaunchBound+supervise.FirstRestartDelay*2, failures, func(cs supervise.ChildState) bool {
				return cs.State == supervise.ChildBackoff
			})
			if backoff.ConsecutiveFailures-refused != failures || backoff.RestartsLastHour-first.RestartsLastHour != 2 {
				t.Errorf("%s in backoff: consecutive_failures %d (%d launches refused for a held port) restarts_last_hour %d (%d before the first kill); want %d besides the refusals, and 2 more",
					child, backoff.ConsecutiveFailures, refused, backoff.RestartsLastHour, first.RestartsLastHour, failures)
			}
			if tc.held && refused == 0 {
				t.Errorf("supervisor log records no %s launch refused for the held port; the held case shows nothing", child)
			}
			if want := supervise.DefaultRestartPolicy.Delay(backoff.ConsecutiveFailures); backoff.Backoff == nil || time.Duration(backoff.Backoff.Delay) != want {
				t.Errorf("%s backoff = %+v; want delay %s", child, backoff.Backoff, want)
			}
			if le := backoff.LastExit; le == nil || le.Code == nil || *le.Code != restartQuickExitCode {
				t.Errorf("%s last_exit = %+v; want code %d", child, le, restartQuickExitCode)
			}
			// The device mode and device describe a launch; a sidecar in
			// backoff has none, so it records neither (the running sidecar
			// had them: the chunker its cpu mode, the embedder its device).
			if running.DeviceMode == "" && running.Device == nil {
				t.Errorf("running %s records no device mode or device; the backoff check below would be vacuous", child)
			}
			if backoff.DeviceMode != "" || backoff.Device != nil {
				t.Errorf("%s in backoff records device mode %q device %+v; want neither", child, backoff.DeviceMode, backoff.Device)
			}
			restartRequireUnchanged(t, h, before, supervise.ChildServe, restartOther(child))
			if sup.Exited() {
				t.Errorf("supervisor exited (code %d)", sup.ExitCode())
			}
		})
	}
}

// TestSupervisorAdoptsSidecarsAfterSupervisorKilled runs with the chunker
// on the CPU (the default device mode) and on a dedicated device, so the
// adopted chunker's recorded mode is checked against a cpu and a GPU
// launch and its recorded device against none and one.
func TestSupervisorAdoptsSidecarsAfterSupervisorKilled(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// opts configure the chunker's device mode; none leaves the
		// default, cpu.
		opts []testkit.SupervisorConfigOption
		mode config.ChunkerDeviceMode
	}{
		{name: "chunker on the CPU", mode: config.ChunkerDeviceModeCPU},
		{name: "chunker on a dedicated device", mode: config.ChunkerDeviceModeDedicated,
			opts: []testkit.SupervisorConfigOption{testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			restartRequireAdoption(t, tc.opts, tc.mode)
		})
	}
}

// restartRequireAdoption is one case of
// TestSupervisorAdoptsSidecarsAfterSupervisorKilled: the chunker launched
// in mode (configured by opts), the supervisor SIGKILLed, and a new one
// adopting every child with its recorded launch kept.
func restartRequireAdoption(t *testing.T, opts []testkit.SupervisorConfigOption, mode config.ChunkerDeviceMode) {
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessConfig(opts...))
	first := h.StartSupervisor()
	before := h.WaitAllRunning(supStartupBound)
	// Not vacuous: the chunker was launched in the case's mode, with a
	// device exactly when that mode is a GPU mode, and the embedder on its
	// device.
	if ch := before.Children[supervise.ChildChunker]; ch.DeviceMode != mode || (ch.Device != nil) != mode.OnGPU() {
		t.Fatalf("chunker launched in mode %q on device %+v; the case needs mode %q, with a device only in a GPU mode", ch.DeviceMode, ch.Device, mode)
	}
	if before.Children[supervise.ChildEmbedder].Device == nil {
		t.Fatalf("embedder launched with no recorded device")
	}
	first.Kill(t)

	// The new supervisor adopts all three; no state read on the way may
	// show a sidecar refused or not started.
	second := h.StartSupervisor()
	var refused []string
	watch := func(st supervise.State) {
		for _, child := range restartSidecars {
			if cs := st.Children[child]; cs.State == supervise.ChildPortConflict || cs.State == supervise.ChildBackoff ||
				(cs.State == supervise.ChildNotStarted && cs.Reason != supervise.ReasonSupervisorStarting) {
				refused = append(refused, child+" "+string(cs.State)+" "+cs.Reason)
			}
		}
	}
	h.WaitState("every child adopted by the new supervisor and running", supStartupBound, func(st supervise.State) bool {
		watch(st)
		if st.Heartbeat.SupervisorPID != second.PID {
			return false
		}
		for _, child := range supervise.SupervisedChildren() {
			cs := st.Children[child]
			if cs.PID != before.Children[child].PID || !cs.Adopted || cs.State != supervise.ChildRunning {
				return false
			}
		}
		return true
	})
	deadline := time.Now().Add(supWatchWindow)
	for time.Now().Before(deadline) {
		if st, err := h.ReadState(); err == nil {
			watch(st)
		}
		time.Sleep(supervisorPoll)
	}
	if len(refused) > 0 {
		t.Errorf("adopted sidecars were recorded as %v; want adopted, never a port conflict", refused)
	}
	for _, child := range supervise.SupervisedChildren() {
		if recs := h.FakeRecordsOf(child); len(recs) != 1 {
			t.Errorf("%d %s launches; want 1 (adoption launches nothing)", len(recs), child)
		}
		if sigs := h.FakeSignalsOf(child, before.Children[child].PID); len(sigs) != 0 {
			t.Errorf("adopted %s received %v", child, sigs)
		}
	}
	restartRequireUnchanged(t, h, before, supervise.SupervisedChildren()...)
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	// Each sidecar keeps the device mode and device recorded at its launch.
	for _, child := range restartSidecars {
		got, want := st.Children[child], before.Children[child]
		if got.DeviceMode != want.DeviceMode {
			t.Errorf("adopted %s device mode %q; want the mode it was launched in, %q", child, got.DeviceMode, want.DeviceMode)
		}
		if !reflect.DeepEqual(got.Device, want.Device) {
			t.Errorf("adopted %s device %+v; want the device it was launched on, %+v", child, got.Device, want.Device)
		}
	}
	// One listing per first launch that takes one: the embedder's, and the
	// chunker's in a GPU mode.
	listings := 1
	if mode.OnGPU() {
		listings++
	}
	if calls := h.NvidiaSMICalls(); len(calls) != listings {
		t.Errorf("nvidia-smi stand-in ran %d times; want %d (the first launches; adoption takes no listing)", len(calls), listings)
	}
	if second.Exited() {
		t.Errorf("new supervisor exited (code %d)\nstderr: %s", second.ExitCode(), second.Stderr())
	}
}

func TestSupervisorRestartSidecar(t *testing.T) {
	t.Parallel()
	cases := []struct {
		child string
		// heldAtStart: the test holds the sidecar's port from before the
		// supervisor starts until its first launch is refused.
		heldAtStart bool
	}{
		{child: supervise.ChildEmbedder},
		{child: supervise.ChildChunker},
		{child: supervise.ChildEmbedder, heldAtStart: true},
		{child: supervise.ChildChunker, heldAtStart: true},
	}
	for _, tc := range cases {
		child, name := tc.child, tc.child
		if tc.heldAtStart {
			name += ", port held at start"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// The restart is counted from old: a first launch refused for a
			// held port makes the launch after it a restart.
			h, sup, before := restartStartAll(t, child, tc.heldAtStart)
			old := before.Children[child]

			res := h.RunCLI(supCLIBound, "supervise", "restart", child)
			if res.ExitCode != 0 {
				t.Fatalf("supervise restart %s exited %d\nstderr: %s", child, res.ExitCode, res.Stderr)
			}
			st, err := h.ReadState()
			if err != nil {
				t.Fatalf("read state: %v", err)
			}
			newPID := st.Children[child].PID
			if newPID <= 0 || newPID == old.PID {
				t.Fatalf("%s pid after restart = %d; want a new pid (was %d)", child, newPID, old.PID)
			}
			for _, pid := range []int{old.PID, newPID} {
				if !strings.Contains(res.Stdout, strconv.Itoa(pid)) {
					t.Errorf("restart stdout %q does not name pid %d", res.Stdout, pid)
				}
			}
			testkit.WaitProcessGone(t, old.PID, old.StartIdentity, supExitBound)
			if sigs := h.FakeSignalsOf(child, old.PID); !supContains(sigs, syscall.SIGTERM.String()) {
				t.Errorf("old %s received %v; want SIGTERM", child, sigs)
			}
			running := h.WaitChildRunning(child, supStartupBound)
			if running.PID != newPID {
				t.Errorf("running %s pid %d, want the restarted pid %d", child, running.PID, newPID)
			}
			if running.RestartsLastHour-old.RestartsLastHour != 1 || running.ConsecutiveFailures != 0 {
				t.Errorf("%s after restart: restarts_last_hour %d (%d before it) consecutive_failures %d; want 1 more and 0",
					child, running.RestartsLastHour, old.RestartsLastHour, running.ConsecutiveFailures)
			}
			if recs := h.FakeRecordsOf(child); len(recs) != 2 {
				t.Errorf("%d %s launches; want 2 (the first and the restart)", len(recs), child)
			}
			restartRequireUnchanged(t, h, before, supervise.ChildServe, restartOther(child))
			if st.Heartbeat.SupervisorPID != sup.PID || sup.Exited() {
				t.Errorf("heartbeat names supervisor %d (exited %v); want the same supervisor %d still running", st.Heartbeat.SupervisorPID, sup.Exited(), sup.PID)
			}
		})
	}
}

func TestSupervisorRelaunchesServeDegradedWhileSidecarDown(t *testing.T) {
	t.Parallel()
	for _, child := range restartSidecars {
		t.Run(child, func(t *testing.T) {
			t.Parallel()
			// A bound far beyond every wait here: a serve held for it would
			// time the waits out.
			const bound = 10 * time.Minute
			h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessReadinessBound(bound))
			h.StartSupervisor()
			before := h.WaitAllRunning(supStartupBound)
			first := before.Children[supervise.ChildServe]
			if first.StartedDegraded || len(first.MissingSidecars) != 0 {
				t.Fatalf("first serve start: started_degraded %v missing_sidecars %v; want a start with both sidecars ready", first.StartedDegraded, first.MissingSidecars)
			}

			// Take the sidecar down: its relaunch never answers its health
			// check, so it stays not ready.
			h.SetFakeBehaviorOf(child, testkit.SupervisorFakeBehavior{Unhealthy: true})
			h.KillFakeOf(child, before.Children[child].PID)
			down := h.WaitChild(child, "relaunched and not ready", supRelaunchBound, func(cs supervise.ChildState) bool {
				return cs.PID > 0 && cs.PID != before.Children[child].PID && cs.State == supervise.ChildWaiting
			})

			h.KillFake(first.PID)
			var held []string
			serve := h.WaitServe("relaunched with a new pid", supRelaunchBound, func(cs supervise.ChildState) bool {
				if cs.Reason == supervise.ReasonAwaitingSidecars {
					held = append(held, cs.Reason)
				}
				return cs.PID > 0 && cs.PID != first.PID
			})
			if len(held) > 0 {
				t.Errorf("serve was recorded %q while relaunching; a serve already launched once is never held again", held[0])
			}
			if !serve.StartedDegraded {
				t.Errorf("relaunched serve started_degraded is false; want a degraded start (%s was down)", child)
			}
			if got := strings.Join(serve.MissingSidecars, ","); got != child {
				t.Errorf("relaunched serve missing_sidecars = %q, want exactly %q", got, child)
			}
			// The state names the relaunch's PID before its fake writes its
			// record; wait for that record before counting launches.
			h.FakeRecord(serve.PID)
			if recs := h.FakeRecords(); len(recs) != 2 {
				t.Errorf("%d serve launches; want 2 (the first and the relaunch)", len(recs))
			}

			// The sidecar is still the not-ready relaunch: nothing about
			// serve's relaunch touched it.
			st, err := h.ReadState()
			if err != nil {
				t.Fatalf("read state: %v", err)
			}
			if cs := st.Children[child]; cs.PID != down.PID || cs.ReadyAt != nil {
				t.Errorf("%s pid %d ready_at %v; want the same not-ready pid %d", child, cs.PID, cs.ReadyAt, down.PID)
			}
		})
	}
}

func TestSupervisorSemanticOffRestartRequests(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	if err := os.MkdirAll(h.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
	sup, _ := supStartRunning(t, h)
	// Control obeys the running snapshot even after an operator edits on.
	testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
	before, err := h.ReadState()
	if err != nil {
		t.Fatal(err)
	}
	requireSemanticOffChildren(t, before)
	controlPath := filepath.Join(h.ControlDir, supervise.ControlRecordFileName)
	control, err := os.ReadFile(controlPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, child := range restartSidecars {
		res := h.RunCLI(supCLIBound, "supervise", "restart", child)
		want := child + " is off: semantic search is off in model_config.yaml\n"
		if res.ExitCode != 1 || res.Stdout != "" || res.Stderr != want {
			t.Fatalf("restart %s: %+v; want exit 1, empty stdout and stderr %q", child, res, want)
		}
		request := filepath.Join(h.ControlDir, supervise.RestartRequestPrefix+child)
		if _, err := os.Lstat(request); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("refused restart left a request: %v", err)
		}
	}
	// A stale/racing requester may already have queued a request. Use the
	// existing disk/signal protocol, and wait until the handler reports it.
	for _, child := range restartSidecars {
		path := filepath.Join(h.ControlDir, supervise.RestartRequestPrefix+child)
		if err := os.WriteFile(path, []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := sup.Signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	after := h.WaitState("both queued off restarts refused", supStartupBound, func(st supervise.State) bool {
		for _, child := range restartSidecars {
			if _, err := os.Lstat(filepath.Join(h.ControlDir, supervise.RestartRequestPrefix+child)); !errors.Is(err, os.ErrNotExist) {
				return false
			}
			if !strings.Contains(h.SupervisorLog(), child+" is off: semantic search is off in model_config.yaml") {
				return false
			}
		}
		return true
	})
	requireSemanticOffChildren(t, after)
	if !reflect.DeepEqual(after.Children, before.Children) {
		t.Errorf("off restart requests changed child records: before=%+v after=%+v", before.Children, after.Children)
	}
	if data, err := os.ReadFile(controlPath); err != nil || string(data) != string(control) {
		t.Errorf("off restart requests changed control record: %v", err)
	}
	restartRequireUnchanged(t, h, before, supervise.ChildServe)
	for _, child := range restartSidecars {
		if len(h.FakeRecordsOf(child)) != 0 {
			t.Errorf("off restart launched %s", child)
		}
	}
	if calls := h.NvidiaSMICalls(); len(calls) != 0 {
		t.Errorf("off restart did device work: %+v", calls)
	}
}

// A running on supervisor holds its decision through an off edit and a
// sidecar restart. Its replacement stops verified leftovers before off is
// published, discards every old field and adopts only serve.
func TestSupervisorSemanticOffRecovery(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessConfig(
		testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)))
	first := h.StartSupervisor()
	running := h.WaitAllRunning(supStartupBound)
	testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
	model, err := os.ReadFile(config.ModelConfigPath(h.StateDir))
	if err != nil {
		t.Fatal(err)
	}
	res := h.RunCLI(supCLIBound, "supervise", "restart", supervise.ChildChunker)
	if res.ExitCode != 0 {
		t.Fatalf("on snapshot lost after off edit: %+v", res)
	}
	chunker := h.WaitChildRunning(supervise.ChildChunker, supStartupBound)
	if chunker.PID == running.Children[supervise.ChildChunker].PID || chunker.Device == nil {
		t.Fatalf("on snapshot did not restart GPU chunker: %+v", chunker)
	}
	restartRequireUnchanged(t, h, running, supervise.ChildServe, supervise.ChildEmbedder)
	prior := h.WaitAllRunning(supStartupBound)
	listings := len(h.NvidiaSMICalls())
	first.Kill(t)
	// Seed leftover history without changing the processes' real identities.
	now := time.Now()
	for _, child := range restartSidecars {
		cs := prior.Children[child]
		cs.Adopted = true
		cs.RestartTimes, cs.RestartsLastHour, cs.ConsecutiveFailures = []time.Time{now}, 1, 2
		cs.LastExit = &supervise.ExitStatus{At: now, Description: "prior exit"}
		cs.Backoff = &supervise.BackoffState{Delay: supervise.Duration(time.Minute), NextAttempt: now.Add(time.Minute)}
		cs.StartedDegraded, cs.MissingSidecars = true, []string{restartOther(child)}
		prior.Children[child] = cs
	}
	if err := supervise.WriteState(h.StateDir, prior); err != nil {
		t.Fatal(err)
	}
	second := h.StartSupervisor()
	recovered := h.WaitState("replacement off supervisor with adopted serve", supStartupBound, func(st supervise.State) bool {
		if st.Heartbeat.SupervisorPID != second.PID {
			return false
		}
		requireSemanticOffChildren(t, st)
		for _, child := range restartSidecars {
			cs := prior.Children[child]
			if testkit.ProcessMatches(cs.PID, cs.StartIdentity) {
				t.Fatalf("%s recorded off while verified leftover %d is still alive", child, cs.PID)
			}
		}
		return st.Children[supervise.ChildServe].State == supervise.ChildRunning
	})
	for _, child := range restartSidecars {
		cs := prior.Children[child]
		testkit.WaitProcessGone(t, cs.PID, cs.StartIdentity, supExitBound)
		if got := h.FakeSignalsOf(child, cs.PID); !reflect.DeepEqual(got, []string{syscall.SIGTERM.String()}) {
			t.Errorf("%s leftover signals = %v, want one cooperative SIGTERM", child, got)
		}
		wantLaunches := 1
		if child == supervise.ChildChunker {
			wantLaunches++ // The on snapshot's explicit restart above.
		}
		if len(h.FakeRecordsOf(child)) != wantLaunches {
			t.Errorf("off recovery relaunched %s", child)
		}
		msgs := startLogMessages(h)
		stop := -1
		off := -1
		for i, msg := range msgs {
			if msg == fmt.Sprintf("%s: stopping recorded pid %d (semantic search is off)", child, cs.PID) {
				stop = i
			}
			if msg == child+": off (semantic search is off)" {
				off = i
			}
			if msg == fmt.Sprintf("%s: adopted recorded pid %d", child, cs.PID) {
				t.Errorf("off recovery adopted %s", child)
			}
		}
		if stop < 0 || off <= stop {
			t.Errorf("%s off log did not follow its verified stop: %s", child, h.SupervisorLog())
		}
	}
	serve := recovered.Children[supervise.ChildServe]
	if !serve.Adopted || serve.PID != prior.Children[supervise.ChildServe].PID {
		t.Errorf("serve not adopted across off recovery: %+v", serve)
	}
	startRequireNotDegraded(t, serve)
	restartRequireUnchanged(t, h, prior, supervise.ChildServe)
	if len(h.NvidiaSMICalls()) != listings {
		t.Error("off recovery did device work")
	}
	if data, err := os.ReadFile(config.ModelConfigPath(h.StateDir)); err != nil || string(data) != string(model) {
		t.Errorf("recovery changed model config: %v", err)
	}
}

func TestSupervisorSemanticOffIgnoresUnverifiedLeftovers(t *testing.T) {
	t.Parallel()
	for _, reused := range []bool{false, true} {
		t.Run(strconv.FormatBool(reused), func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t)
			stranger := h.StartForeignFake(0)
			pid, identity := stranger.PID, stranger.Identity
			if reused {
				boot, start, ok := strings.Cut(identity, "/")
				ticks, err := strconv.ParseUint(start, 10, 64)
				if !ok || err != nil {
					t.Fatalf("parse stranger's start identity %q: %v", identity, err)
				}
				// A different recorded start tick always mismatches this
				// live PID, even when other processes start in the same tick.
				identity = boot + "/" + strconv.FormatUint(ticks^1, 10)
			} else {
				gone := h.StartForeignFake(0)
				gone.Kill(t)
				pid, identity = gone.PID, gone.Identity
			}
			now := time.Now()
			st := supervise.State{Children: map[string]supervise.ChildState{}}
			for _, child := range restartSidecars {
				st.Children[child] = supervise.ChildState{State: supervise.ChildRunning, PID: pid, StartIdentity: identity, UpdatedAt: now}
			}
			if err := supervise.WriteState(h.StateDir, st); err != nil {
				t.Fatal(err)
			}
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			supStartRunning(t, h)
			after, err := h.ReadState()
			if err != nil {
				t.Fatal(err)
			}
			requireSemanticOffChildren(t, after)
			supRequireUntouched(t, stranger)
			if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
				t.Fatalf("stop: %+v", res)
			}
			supRequireUntouched(t, stranger)
		})
	}
}
