package supervise_test

// Scope: start order and the readiness bound (SR-16.4, Epic 4 AC 1). A
// real supervisor (the testkit hook binary) runs the fake as serve and as
// both sidecars; each sidecar fake's health is set per case (ready after
// a delay, never ready, ready on command). Asserted from the fakes'
// recorded launches and the durable child state (state.json):
//
//   - healthy sidecars: both launch before serve, serve launches only
//     after both answer their health checks and promptly after the
//     second, well before the bound, and serve's start is not degraded;
//   - a sidecar never ready (embedder, chunker, both): serve launches once
//     the bound expires, and its child state records a degraded start
//     naming exactly the missing sidecars;
//   - a sidecar that becomes ready during the wait: serve is held (with
//     its waiting reason) until then and launches on that readiness, not
//     at expiry.
//
// The bound-expiry cases use a short readiness_bound; none waits the
// default. Not here: how the status surfaces render a degraded start
// (the status tests), sidecar loss and restarts (sidecar_restart_test.go),
// port conflicts (sidecar_portconflict_test.go).

import (
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// startShortBound is the readiness_bound of the expiry cases.
	startShortBound = 2 * time.Second

	// startLongBound is the readiness_bound of the cases where serve must
	// start on readiness: far beyond every wait in them.
	startLongBound = time.Minute

	// startPromptBound is how soon after the second sidecar's readiness
	// serve must be launched (a few readiness polls).
	startPromptBound = 4 * supervise.ReadinessPollInterval

	// startSidecarDelay is how long the healthy sidecars answer 503 before
	// they are ready, so serve has something to wait for.
	startSidecarDelay = time.Second

	// startHoldWindow is how long the ready-on-command case watches serve
	// held before releasing the sidecar.
	startHoldWindow = time.Second
)

// startRequireNotDegraded fails unless serve's record shows a start with
// every sidecar ready.
func startRequireNotDegraded(t *testing.T, serve supervise.ChildState) {
	t.Helper()
	if serve.StartedDegraded || len(serve.MissingSidecars) != 0 {
		t.Errorf("serve started_degraded %v missing_sidecars %v; want a start with both sidecars ready", serve.StartedDegraded, serve.MissingSidecars)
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
	var lastReady time.Time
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
		if cs.ReadyAt.After(lastReady) {
			lastReady = *cs.ReadyAt
		}
	}
	if serve.StartedAt != nil {
		if lag := serve.StartedAt.Sub(lastReady); lag > startPromptBound {
			t.Errorf("serve launched %s after the second sidecar was ready; want within %s", lag, startPromptBound)
		}
		if waited := serve.StartedAt.Sub(st.Heartbeat.StartedAt); waited >= testkit.SupervisorFixtureReadinessBound {
			t.Errorf("serve launched %s after the supervisor started; want well before readiness_bound %s", waited, testkit.SupervisorFixtureReadinessBound)
		}
	}
	startRequireNotDegraded(t, serve)
}

func TestSupervisorStartsServeDegradedWhenBoundExpires(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		missing []string // in start order
	}{
		{name: "embedder never ready", missing: []string{supervise.ChildEmbedder}},
		{name: "chunker never ready", missing: []string{supervise.ChildChunker}},
		{name: "both never ready", missing: []string{supervise.ChildEmbedder, supervise.ChildChunker}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := []testkit.SupervisorHarnessOption{testkit.WithSupervisorHarnessReadinessBound(startShortBound)}
			for _, child := range tc.missing {
				opts = append(opts, testkit.WithSupervisorHarnessChildBehavior(child, testkit.SupervisorFakeBehavior{Unhealthy: true}))
			}
			h := testkit.NewSupervisorHarness(t, opts...)
			h.StartSupervisor()
			serve := h.WaitServeRunning(supStartupBound + startShortBound)
			st, err := h.ReadState()
			if err != nil {
				t.Fatalf("read state: %v", err)
			}

			if waited := serve.StartedAt.Sub(st.Heartbeat.StartedAt); waited < startShortBound {
				t.Errorf("serve launched %s after the supervisor started; want only once readiness_bound %s expired", waited, startShortBound)
			}
			if !serve.StartedDegraded {
				t.Errorf("serve started_degraded is false; want a degraded start")
			}
			if got, want := strings.Join(serve.MissingSidecars, ","), strings.Join(tc.missing, ","); got != want {
				t.Errorf("serve missing_sidecars = %q, want exactly %q", got, want)
			}
			for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
				cs := st.Children[child]
				missing := false
				for _, m := range tc.missing {
					missing = missing || m == child
				}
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
	if lag := serve.StartedAt.Sub(*ready.ReadyAt); lag > startPromptBound {
		t.Errorf("serve launched %s after the chunker became ready; want within %s", lag, startPromptBound)
	}
	if waited := serve.StartedAt.Sub(st.Heartbeat.StartedAt); waited >= startLongBound {
		t.Errorf("serve launched %s after the supervisor started: at expiry, not on readiness", waited)
	}
	startRequireNotDegraded(t, serve)
}

// supervisorPoll is how often the tests in this package re-read the
// state while watching for something that must not happen.
const supervisorPoll = 50 * time.Millisecond
