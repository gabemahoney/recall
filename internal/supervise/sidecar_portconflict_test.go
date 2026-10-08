package supervise_test

// Scope: an unknown holder of a sidecar's port (SR-16.4, Epic 4 AC 1),
// table-driven over the embedder's and the chunker's port. Before the
// supervisor starts, the test starts its own foreign fake listening on
// that port (it answers every request with 200, so only ownership tells
// it apart from the sidecar). Asserted from the durable child state, the
// sidecar fake's records and the holder itself:
//
//   - the sidecar is recorded port_conflict, naming the port, and never
//     ready; no launch of it is recorded while the port is held;
//   - serve still starts, degraded and naming that sidecar, once the
//     (short) readiness bound expires;
//   - `recall supervise restart` of that sidecar fails naming the
//     conflict and launches nothing;
//   - the holder is alive and never signalled after the supervisor ran
//     past the bound, after the refused restart and after
//     `recall supervise stop`;
//   - once the holder exits, the sidecar launches on the next backoff
//     attempt and becomes ready, serve keeping its PID.
//
// Not here: serve's own port held by a stranger (supervisor_test.go),
// how the status surfaces show a port conflict (the status tests).

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// conflictNextAttemptRe matches the supervisor log message recording a
// sidecar held back under the backoff; group 1 is its next attempt.
var conflictNextAttemptRe = regexp.MustCompile(` not launched \(.*\); backoff [^,]+, next attempt at (\S+)$`)

// conflictRequireLaunchedAt fails unless the supervisor log shows child's
// launch pid made by the attempt scheduled for next: the last time the
// supervisor held child back it scheduled that attempt, and the launch
// follows. (Timing the launch against next could not tell a late attempt
// from the following one on a loaded host.)
func conflictRequireLaunchedAt(t *testing.T, h *testkit.SupervisorHarness, child string, pid int, next time.Time) {
	t.Helper()
	msgs := startLogMessages(h)
	held := -1
	for i, m := range msgs {
		if strings.HasPrefix(m, child+" not launched (") {
			held = i
		}
	}
	launch := slices.IndexFunc(msgs, startLogIs(fmt.Sprintf("%s: launched pid %d", child, pid)))
	var scheduled time.Time
	if held >= 0 {
		if m := conflictNextAttemptRe.FindStringSubmatch(msgs[held]); m != nil {
			scheduled, _ = time.Parse(time.RFC3339Nano, m[1])
		}
	}
	if held < 0 || !scheduled.Equal(next) || launch < held {
		t.Errorf("%s launch pid %d (log line %d) is not the attempt at %s: the last hold-back (log line %d) scheduled %s\nsupervisor log:\n%s",
			child, pid, launch, next, held, scheduled, h.SupervisorLog())
	}
}

// conflictKillLead is how far away the recorded next attempt must be
// when the test kills the holder: far longer than killing and reaping it
// takes, so that attempt cannot have checked the port before the kill.
const conflictKillLead = time.Second

func TestSupervisorSidecarPortHeldByUnknownProcess(t *testing.T) {
	t.Parallel()
	cases := []struct {
		child string
		// holderExits: the holder is killed once the conflict is
		// recorded; otherwise the supervisor is stopped while it holds
		// the port.
		holderExits bool
	}{
		{child: supervise.ChildEmbedder},
		{child: supervise.ChildChunker},
		{child: supervise.ChildEmbedder, holderExits: true},
		{child: supervise.ChildChunker, holderExits: true},
	}
	for _, tc := range cases {
		name := tc.child + " port, stopped while held"
		if tc.holderExits {
			name = tc.child + " port, holder exits"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// The other sidecar must be ready before the short bound expires
			// for the degraded start to name this one alone; on a host too
			// slow for that the case runs again with a longer bound.
			var (
				port   int
				holder *testkit.ForeignFake
				// seen: every state read on the way to serve's degraded
				// start shows the sidecar refused: never launched, never
				// ready.
				seen []string
			)
			run := startDegradedRun(t, restartOther(tc.child), func(bound time.Duration) startDegradedAttempt {
				h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessReadinessBound(bound))
				port = h.EmbedderPort
				if tc.child == supervise.ChildChunker {
					port = h.ChunkerPort
				}
				holder = h.StartForeignFake(port)
				sup := h.StartSupervisor()
				seen = nil
				st := h.WaitState("serve running after the bound, sidecar refused", supStartupBound+bound, func(st supervise.State) bool {
					cs := st.Children[tc.child]
					if cs.PID != 0 || cs.ReadyAt != nil || cs.State == supervise.ChildRunning || cs.State == supervise.ChildWaiting {
						seen = append(seen, string(cs.State))
					}
					return cs.State == supervise.ChildPortConflict && st.Children[supervise.ChildServe].State == supervise.ChildRunning
				})
				return startDegradedAttempt{h: h, sup: sup, st: st}
			})
			h, sup, st := run.h, run.sup, run.st
			if len(seen) > 0 {
				t.Errorf("%s recorded launched or ready (%v) while an unknown process held its port", tc.child, seen)
			}
			conflict := st.Children[tc.child]
			if conflict.Reason != supervise.PortConflictReason(port) {
				t.Errorf("%s reason %q; want the port conflict on %d", tc.child, conflict.Reason, port)
			}
			if conflict.Backoff == nil {
				t.Fatalf("%s port_conflict without a next attempt", tc.child)
			}
			serve := st.Children[supervise.ChildServe]
			if !serve.StartedDegraded || strings.Join(serve.MissingSidecars, ",") != tc.child {
				t.Errorf("serve started_degraded %v missing_sidecars %v; want degraded, missing exactly %s", serve.StartedDegraded, serve.MissingSidecars, tc.child)
			}
			if other := st.Children[restartOther(tc.child)]; other.State != supervise.ChildRunning {
				t.Errorf("%s state %q; want running (the conflict is not its)", restartOther(tc.child), other.State)
			}
			if recs := h.FakeRecordsOf(tc.child); len(recs) != 0 {
				t.Errorf("%d %s launches while its port was held; want none", len(recs), tc.child)
			}
			supRequireUntouched(t, holder)

			if !tc.holderExits {
				// An operator restart cannot launch it either, and says
				// why; the holder is still left alone.
				res := h.RunCLI(supCLIBound, "supervise", "restart", tc.child)
				if res.ExitCode == 0 {
					t.Errorf("supervise restart %s exited 0 while an unknown process holds its port", tc.child)
				}
				if want := tc.child + " was not launched: " + supervise.PortConflictReason(port); !strings.Contains(res.Stderr, want) {
					t.Errorf("supervise restart %s stderr = %q; want it to contain %q", tc.child, res.Stderr, want)
				}
				supRequireUntouched(t, holder)

				if res := h.RunCLI(supCLIBound, "supervise", "stop"); res.ExitCode != 0 {
					t.Fatalf("supervise stop exited %d\nstderr: %s", res.ExitCode, res.Stderr)
				}
				if code := sup.Wait(t, supExitBound); code != 0 {
					t.Errorf("supervisor exited %d after stop; want 0", code)
				}
				supRequireUntouched(t, holder)
				if recs := h.FakeRecordsOf(tc.child); len(recs) != 0 {
					t.Errorf("%d %s launches; want none while its port was held", len(recs), tc.child)
				}
				return
			}

			// The holder goes: the next attempt finds the port free. The
			// holder is killed only while no attempt is in flight: the
			// recorded conflict's next attempt is at least conflictKillLead
			// away, so no check of the port can straddle the kill and the
			// recorded next attempt is the first one after it.
			pending := h.WaitChild(tc.child, "port_conflict with its next attempt at least "+conflictKillLead.String()+" away",
				supStartupBound+2*time.Duration(conflict.Backoff.Delay), func(cs supervise.ChildState) bool {
					return cs.State == supervise.ChildPortConflict && cs.Backoff != nil && time.Until(cs.Backoff.NextAttempt) >= conflictKillLead
				})
			next := pending.Backoff.NextAttempt
			holder.Kill(t)
			if !time.Now().Before(next) {
				// The kill outlasted the lead (a heavily loaded host), so
				// the attempt at next may still have seen the holder. Its
				// outcome decides: a launch, or a new conflict whose next
				// attempt is the first one after the kill.
				after := h.WaitChild(tc.child, "past the attempt at "+next.String(), supStartupBound, func(cs supervise.ChildState) bool {
					return cs.State != supervise.ChildPortConflict || (cs.Backoff != nil && cs.Backoff.NextAttempt.After(next))
				})
				if after.State == supervise.ChildPortConflict {
					next = after.Backoff.NextAttempt
				}
			}
			launched := h.WaitChildRunning(tc.child, time.Until(next)+supStartupBound)
			conflictRequireLaunchedAt(t, h, tc.child, launched.PID, next)
			if launched.Adopted {
				t.Errorf("%s recorded adopted; the supervisor launched it", tc.child)
			}
			if recs := h.FakeRecordsOf(tc.child); len(recs) != 1 {
				t.Errorf("%d %s launches; want 1", len(recs), tc.child)
			}
			restartRequireUnchanged(t, h, st, supervise.ChildServe, restartOther(tc.child))
		})
	}
}
