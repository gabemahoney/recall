package supervise_test

// Scope: start order and the readiness bound. A
// real supervisor (the testkit hook binary) runs the fake as serve and as
// both sidecars; each sidecar fake's health is set per case (ready after
// a delay, never ready, ready on command). Asserted from the fakes'
// recorded launches, the durable child state (state.json) and the order
// of the supervisor log's lines:
//
//   - healthy sidecars: both launch before serve, and serve launches as
//     soon as both answer, in the event that records the second one ready:
//     the log records the first sidecar ready, then, as its next lines,
//     the second one ready, the serve gate opening because both are and
//     serve's launch; the start is not degraded;
//   - a sidecar never ready (embedder, chunker, both): serve launches once
//     the bound expires, and its child state records a degraded start
//     naming exactly the missing sidecars;
//   - a sidecar that becomes ready during the wait: serve is held (with
//     its waiting reason) until then and launches on that readiness, not
//     at expiry.
//
// The bound-expiry cases use a short readiness_bound; none waits the
// default. Such a bound races the healthy sidecar's own readiness, which a
// loaded host can push past it; startDegradedRun runs such a case again
// with a longer bound until the healthy sidecar was ready first, so a
// degraded start always names exactly the never-ready sidecars. No case
// times how soon serve follows the readiness: the log's lines show what
// opened the gate and that nothing came between the readiness and serve's
// launch. Not here: how the status surfaces render a degraded
// start (the status tests), sidecar loss and restarts
// (sidecar_restart_test.go), port conflicts (sidecar_portconflict_test.go).

import (
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// startShortBound is the first readiness_bound of the expiry cases.
	startShortBound = 2 * time.Second

	// startLongBound is the readiness_bound of the cases where serve must
	// start on readiness: far beyond every wait in them.
	startLongBound = 10 * time.Minute

	// startSidecarDelay is how long the healthy sidecars answer 503 before
	// they are ready, so serve has something to wait for.
	startSidecarDelay = time.Second

	// startHoldWindow is how long the ready-on-command case watches serve
	// held before releasing the sidecar.
	startHoldWindow = time.Second

	// startRetryBound is a backstop on startDegradedRun's runs, far beyond
	// what a loaded host needs to get a healthy sidecar ready before a
	// bound.
	startRetryBound = 3 * time.Minute
)

// Supervisor log messages (without their timestamps) on the serve gate.
const (
	startGatePrefix    = "serve gate open: "
	startGateBothReady = startGatePrefix + "both sidecars ready"
)

// startGateExpiredRe matches the gate opening on readiness_bound's expiry;
// group 1 lists the sidecars not ready then, in start order.
var startGateExpiredRe = regexp.MustCompile(`^` + startGatePrefix + `readiness_bound \([^)]+\) expired; not ready: (.+)$`)

// startLogIOReportRe matches the supervisor log's reports of its own I/O
// failures: a state write failing (or succeeding again after one), a
// child log that cannot be rotated or opened. They are the only lines
// that can come between two lines the run loop logs while handling one
// event: the heartbeat and log-cap goroutines write them at any time, and
// the run loop writes them when a state write or serve's log fails during
// the launch.
var startLogIOReportRe = regexp.MustCompile(`^(cannot write supervisor state: |supervisor state writable again$|\S+: (log rotation|output discarded): )`)

// startLogMessages returns the supervisor log's complete messages, oldest
// first, each without its timestamp.
func startLogMessages(h *testkit.SupervisorHarness) []string {
	log := h.SupervisorLog()
	log = log[:strings.LastIndex(log, "\n")+1] // a line still being written is not read
	var out []string
	for _, line := range strings.Split(log, "\n") {
		if _, msg, ok := strings.Cut(line, " "); ok {
			out = append(out, msg)
		}
	}
	return out
}

// startLogIs matches a message equal to want.
func startLogIs(want string) func(string) bool {
	return func(m string) bool { return m == want }
}

// startRequireNotDegraded fails unless serve's record shows a start with
// every sidecar ready.
func startRequireNotDegraded(t *testing.T, serve supervise.ChildState) {
	t.Helper()
	if serve.StartedDegraded || len(serve.MissingSidecars) != 0 {
		t.Errorf("serve started_degraded %v missing_sidecars %v; want a start with both sidecars ready", serve.StartedDegraded, serve.MissingSidecars)
	}
}

// startRequireLaunchedOnReadiness fails unless the supervisor log shows
// serve launched as soon as both sidecars were ready, while the
// supervisor handled the second one's readiness (the run loop's handle:
// it logs the ready line, opens the gate and launches the held serve in
// that one event, so no timer or later check opened the gate): the first
// sidecar's ready line, then, as the next three lines, the second's
// ready line, the gate opening because both are and serve's launch (its
// pid in st, not degraded). Ready lines are for the sidecars' pids in
// st. Only I/O failure reports (startLogIOReportRe) may come between, as
// other goroutines write them at any time.
func startRequireLaunchedOnReadiness(t *testing.T, h *testkit.SupervisorHarness, st supervise.State) {
	t.Helper()
	msgs := slices.DeleteFunc(startLogMessages(h), startLogIOReportRe.MatchString)
	gate := slices.IndexFunc(msgs, func(m string) bool { return strings.HasPrefix(m, startGatePrefix) })
	if gate < 0 || msgs[gate] != startGateBothReady {
		t.Errorf("supervisor log does not record the serve gate opening on %q\nsupervisor log:\n%s", startGateBothReady, h.SupervisorLog())
		return
	}
	ready := map[string]int{}
	for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
		ready[child] = slices.IndexFunc(msgs, startLogIs(fmt.Sprintf("%s: ready (pid %d)", child, st.Children[child].PID)))
	}
	if e, c := ready[supervise.ChildEmbedder], ready[supervise.ChildChunker]; min(e, c) < 0 || max(e, c) != gate-1 {
		t.Errorf("supervisor log has the embedder ready at line %d, the chunker at line %d and the gate opening at line %d; want both before it, the second right before it\nsupervisor log:\n%s",
			e, c, gate, h.SupervisorLog())
	}
	want := fmt.Sprintf("%s: launched pid %d", supervise.ChildServe, st.Children[supervise.ChildServe].PID)
	if gate+1 >= len(msgs) || msgs[gate+1] != want {
		t.Errorf("supervisor log line after the gate opening (line %d) is not %q\nsupervisor log:\n%s", gate, want, h.SupervisorLog())
	}
}

// startDegradedAttempt is one supervisor run in which serve has started
// once readiness_bound expired.
type startDegradedAttempt struct {
	h   *testkit.SupervisorHarness
	sup *testkit.SupervisorProcess
	// st is the state read once serve was running.
	st supervise.State
	// bound is the run's readiness_bound (set by startDegradedRun).
	bound time.Duration
}

// startDegradedOn starts h's supervisor (its readiness_bound is bound) and
// returns the run once serve is running.
func startDegradedOn(t *testing.T, h *testkit.SupervisorHarness, bound time.Duration) startDegradedAttempt {
	t.Helper()
	sup := h.StartSupervisor()
	h.WaitServeRunning(supStartupBound + bound)
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	return startDegradedAttempt{h: h, sup: sup, st: st}
}

// startDegradedRun runs attempt (a fresh harness with readiness_bound
// bound, its supervisor started, serve running) and returns the first run
// in which the sidecar healthy ("" when no sidecar is meant to be ready)
// was ready before the bound expired. In every run serve's missing
// sidecars must be exactly those the log records not ready when the gate
// opened on the bound's expiry.
//
// Whether healthy is among them is a race between its readiness and the
// bound, so the log decides: when healthy's ready line does not precede
// the gate line (a host too slow for the bound), the run's processes are
// reaped (Reap) and attempt runs again with a bound twice as long, or
// twice the time healthy took to become ready if that is longer, until
// startRetryBound has passed.
func startDegradedRun(t *testing.T, healthy string, attempt func(bound time.Duration) startDegradedAttempt) startDegradedAttempt {
	t.Helper()
	deadline := time.Now().Add(startRetryBound)
	bound := startShortBound
	for {
		a := attempt(bound)
		a.bound = bound
		msgs := startLogMessages(a.h)
		gate := slices.IndexFunc(msgs, func(m string) bool { return strings.HasPrefix(m, startGatePrefix) })
		var notReady []string
		if gate >= 0 {
			if m := startGateExpiredRe.FindStringSubmatch(msgs[gate]); m != nil {
				notReady = strings.Split(m[1], ", ")
			}
		}
		if notReady == nil {
			t.Fatalf("supervisor log does not record the serve gate opening on readiness_bound's expiry\nsupervisor log:\n%s", a.h.SupervisorLog())
		}
		serve := a.st.Children[supervise.ChildServe]
		if got, want := strings.Join(serve.MissingSidecars, ","), strings.Join(notReady, ","); got != want {
			t.Fatalf("serve missing_sidecars = %q; the gate opened with %q not ready\nsupervisor log:\n%s", got, want, a.h.SupervisorLog())
		}
		if healthy == "" {
			return a
		}
		if ready := slices.IndexFunc(msgs, func(m string) bool { return strings.HasPrefix(m, healthy+": ready (pid ") }); ready >= 0 && ready < gate {
			return a
		}
		if !slices.Contains(notReady, healthy) {
			t.Fatalf("the gate opened with %v not ready, yet the log records %s ready only after it\nsupervisor log:\n%s", notReady, healthy, a.h.SupervisorLog())
		}
		took := bound
		if cs := a.h.WaitChildRunning(healthy, supStartupBound); cs.ReadyAt != nil {
			took = cs.ReadyAt.Sub(a.st.Heartbeat.StartedAt)
		}
		// Free the run's processes and ports (its supervisor, serve, both
		// sidecars, any foreign fake) before the next run adds its own.
		a.h.Reap()
		next := max(2*bound, (2 * took).Round(time.Second))
		if !time.Now().Add(next).Before(deadline) {
			t.Fatalf("%s was never ready before readiness_bound expired within %s (last bound %s; %s took %s)", healthy, startRetryBound, bound, healthy, took)
		}
		t.Logf("%s ready %s after the supervisor started, after readiness_bound %s expired (a loaded host); running again with readiness_bound %s", healthy, took, bound, next)
		bound = next
	}
}

func TestSupervisorStartsServeOnceBothSidecarsReady(t *testing.T) {
	t.Parallel()
	slow := testkit.SupervisorFakeBehavior{ReadyAfter: startSidecarDelay}
	h := testkit.NewSupervisorHarness(t,
		testkit.WithSupervisorHarnessChildBehavior(supervise.ChildEmbedder, slow),
		testkit.WithSupervisorHarnessChildBehavior(supervise.ChildChunker, slow))
	h.StartSupervisor()
	st := h.WaitAllRunning(supStartupBound + startSidecarDelay)
	serve := st.Children[supervise.ChildServe]

	// Order from the recorded launches: both sidecars before serve.
	serveRec := h.FakeRecordOf(supervise.ChildServe, serve.PID)
	for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
		cs := st.Children[child]
		if rec := h.FakeRecordOf(child, cs.PID); !rec.StartedAt.Before(serveRec.StartedAt) {
			t.Errorf("%s launch started at %s, not before serve's at %s", child, rec.StartedAt, serveRec.StartedAt)
		}
		if recs := h.FakeRecordsOf(child); len(recs) != 1 {
			t.Errorf("%d %s launches; want 1", len(recs), child)
		}
		if cs.ReadyAt == nil {
			t.Fatalf("%s running without ready_at", child)
		}
		if serve.StartedAt == nil || serve.StartedAt.Before(*cs.ReadyAt) {
			t.Errorf("serve started at %v, before %s was ready at %s", serve.StartedAt, child, cs.ReadyAt)
		}
	}
	startRequireLaunchedOnReadiness(t, h, st)
	startRequireNotDegraded(t, serve)
}

func TestSupervisorStartsServeDegradedWhenBoundExpires(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		missing []string // in start order
		healthy string   // the sidecar that becomes ready ("" for none)
	}{
		{name: "embedder never ready", missing: []string{supervise.ChildEmbedder}, healthy: supervise.ChildChunker},
		{name: "chunker never ready", missing: []string{supervise.ChildChunker}, healthy: supervise.ChildEmbedder},
		{name: "both never ready", missing: []string{supervise.ChildEmbedder, supervise.ChildChunker}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := startDegradedRun(t, tc.healthy, func(bound time.Duration) startDegradedAttempt {
				opts := []testkit.SupervisorHarnessOption{testkit.WithSupervisorHarnessReadinessBound(bound)}
				for _, child := range tc.missing {
					opts = append(opts, testkit.WithSupervisorHarnessChildBehavior(child, testkit.SupervisorFakeBehavior{Unhealthy: true}))
				}
				return startDegradedOn(t, testkit.NewSupervisorHarness(t, opts...), bound)
			})
			st := run.st
			serve := st.Children[supervise.ChildServe]

			if waited := serve.StartedAt.Sub(st.Heartbeat.StartedAt); waited < run.bound {
				t.Errorf("serve launched %s after the supervisor started; want only once readiness_bound %s expired", waited, run.bound)
			}
			if !serve.StartedDegraded {
				t.Errorf("serve started_degraded is false; want a degraded start")
			}
			if got, want := strings.Join(serve.MissingSidecars, ","), strings.Join(tc.missing, ","); got != want {
				t.Errorf("serve missing_sidecars = %q, want exactly %q", got, want)
			}
			for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
				cs := st.Children[child]
				missing := slices.Contains(tc.missing, child)
				switch {
				case missing && (cs.State != supervise.ChildWaiting || cs.ReadyAt != nil || cs.PID <= 0):
					t.Errorf("never-ready %s: state %q pid %d ready_at %v; want launched and still waiting", child, cs.State, cs.PID, cs.ReadyAt)
				case !missing && cs.State != supervise.ChildRunning:
					t.Errorf("healthy %s: state %q; want running", child, cs.State)
				}
			}
		})
	}
}

func TestSupervisorStartsServeWhenSidecarBecomesReadyDuringWait(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t,
		testkit.WithSupervisorHarnessReadinessBound(startLongBound),
		testkit.WithSupervisorHarnessChildBehavior(supervise.ChildChunker, testkit.SupervisorFakeBehavior{Unhealthy: true}))
	h.StartSupervisor()
	h.WaitChildRunning(supervise.ChildEmbedder, supStartupBound)
	chunker := h.WaitChild(supervise.ChildChunker, "launched", supStartupBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0
	})

	// Held: serve is not launched while the chunker is not ready, and its
	// record says why.
	h.WaitServe("held for the sidecars", supStartupBound, func(cs supervise.ChildState) bool {
		return cs.Reason == supervise.ReasonAwaitingSidecars
	})
	deadline := time.Now().Add(startHoldWindow)
	for time.Now().Before(deadline) {
		st, err := h.ReadState()
		if err != nil {
			t.Fatalf("read state: %v", err)
		}
		if cs := st.Children[supervise.ChildServe]; cs.State != supervise.ChildNotStarted || cs.PID != 0 || cs.Reason != supervise.ReasonAwaitingSidecars {
			t.Fatalf("serve while the chunker is not ready: state %q pid %d reason %q; want not_started, no pid, reason %q",
				cs.State, cs.PID, cs.Reason, supervise.ReasonAwaitingSidecars)
		}
		time.Sleep(supervisorPoll)
	}
	if recs := h.FakeRecords(); len(recs) != 0 {
		t.Fatalf("%d serve launches while the chunker was not ready; want none", len(recs))
	}

	h.SetFakeHealth(supervise.ChildChunker, chunker.PID, true)
	serve := h.WaitServeRunning(supStartupBound)
	st, err := h.ReadState()
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	ready := st.Children[supervise.ChildChunker]
	if ready.PID != chunker.PID || ready.ReadyAt == nil {
		t.Fatalf("chunker pid %d ready_at %v; want the same pid %d ready", ready.PID, ready.ReadyAt, chunker.PID)
	}
	if serve.StartedAt.Before(*ready.ReadyAt) {
		t.Errorf("serve launched at %s, before the chunker was ready at %s", serve.StartedAt, ready.ReadyAt)
	}
	startRequireLaunchedOnReadiness(t, h, st)
	startRequireNotDegraded(t, serve)
}

// supervisorPoll is how often the tests in this package re-read the
// state while watching for something that must not happen.
const supervisorPoll = 50 * time.Millisecond

// requireSemanticOffChildren checks the entire durable record, including
// internal restart bookkeeping that public status deliberately omits.
func requireSemanticOffChildren(t *testing.T, st supervise.State) {
	t.Helper()
	for _, child := range restartSidecars {
		got := st.Children[child]
		want := supervise.ChildState{State: supervise.ChildOff, Reason: "semantic search is off", UpdatedAt: got.UpdatedAt}
		if got.UpdatedAt.IsZero() || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s off record = %+v; want only state, fixed reason and updated_at", child, got)
		}
	}
}

func TestSupervisorSemanticOffStartup(t *testing.T) {
	t.Parallel()
	for _, variant := range []testkit.SupervisorConfigVariant{testkit.SupervisorVariantServeOnly, testkit.SupervisorVariantFull} {
		t.Run(variant.String(), func(t *testing.T) {
			t.Parallel()
			h := testkit.NewSupervisorHarness(t,
				testkit.WithSupervisorHarnessVariant(variant),
				testkit.WithSupervisorHarnessReadinessBound(startLongBound),
				testkit.WithSupervisorHarnessConfig(testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)))
			if err := os.MkdirAll(h.StateDir, 0o700); err != nil {
				t.Fatal(err)
			}
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			model, err := os.ReadFile(config.ModelConfigPath(h.StateDir))
			if err != nil {
				t.Fatal(err)
			}
			sup, serve := supStartRunning(t, h)
			startRequireNotDegraded(t, serve)
			st, err := h.ReadState()
			if err != nil {
				t.Fatal(err)
			}
			requireSemanticOffChildren(t, st)
			// Observe later heartbeat writes rather than sleeping to infer
			// that no readiness/restart work was scheduled.
			later := h.WaitState("two further off heartbeats", supStartupBound, func(next supervise.State) bool {
				requireSemanticOffChildren(t, next)
				return next.Heartbeat.BeatAt.Sub(st.Heartbeat.BeatAt) >= 2*time.Duration(st.Heartbeat.Interval)
			})
			if later.Heartbeat.SupervisorPID != sup.PID || sup.Exited() {
				t.Fatal("off supervisor did not stay running")
			}
			for _, child := range restartSidecars {
				if variant != testkit.SupervisorVariantServeOnly && len(h.FakeRecordsOf(child)) != 0 {
					t.Errorf("off %s was launched", child)
				}
				want := child + ": off (semantic search is off)"
				count := 0
				for _, msg := range startLogMessages(h) {
					if strings.HasPrefix(msg, child+":") {
						count++
						if msg != want {
							t.Errorf("off %s did lifecycle work: %s", child, msg)
						}
					}
				}
				if count != 1 {
					t.Errorf("%s off messages = %d, want 1", child, count)
				}
			}
			for _, msg := range startLogMessages(h) {
				if strings.Contains(msg, "held until") || strings.HasPrefix(msg, startGatePrefix) {
					t.Errorf("off startup used the sidecar readiness gate: %s", msg)
				}
			}
			if calls := h.NvidiaSMICalls(); len(calls) != 0 {
				t.Errorf("off startup performed device work: %+v", calls)
			}
			after, err := os.ReadFile(config.ModelConfigPath(h.StateDir))
			if err != nil || string(after) != string(model) {
				t.Fatalf("supervisor changed model config: %v", err)
			}
		})
	}
}
