package acceptance

// Supervisor block on the status surfaces (SR-16.4; Epic 3 AC 1). The
// supervisor's state is written into the state directory with
// testkit.WriteSupervisorState (the production writer); no supervisor
// runs. Two cases:
//
//   - Stale heartbeat, resident serve: CLI and MCP status both read the
//     supervisor as not running, show the recorded child states, and
//     agree field by field (testkit.CheckStatusEquivalence).
//   - Serve down: with the serve process stopped, one-shot `recall
//     status --json` and the table still show the block with the
//     recorded child states, and exit 0.
//
// The fresh-heartbeat cross-surface case and the 237ea59 byte identity
// live in cross_surface_status_test.go; the verdict boundary, missing
// and corrupt state are the reader's unit tests in internal/availability.
// Block keys, verdicts and child states are spelled only through testkit
// and internal/supervise constants.

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// supervisorFixtureEmbedder names a second recorded child, so the
// tests show more than one child row.
const supervisorFixtureEmbedder = "embedder"

// assertSupervisorTable checks the supervisor block in `recall status`
// table output: the verdict, and one row per recorded child with its
// recorded state and restart count.
func assertSupervisorTable(t *testing.T, out []byte, wantVerdict string, written supervise.State) {
	t.Helper()
	table, err := testkit.ParseSupervisorTable(out)
	if err != nil {
		t.Fatalf("status table: %v\n--- output ---\n%s", err, out)
	}
	if table.Verdict != wantVerdict {
		t.Fatalf("status table verdict %q, want %q\n--- output ---\n%s", table.Verdict, wantVerdict, out)
	}
	if len(table.Children) != len(written.Children) {
		t.Fatalf("status table has %d child rows, want %d\n--- output ---\n%s", len(table.Children), len(written.Children), out)
	}
	for name, c := range written.Children {
		row, ok := table.Child(name)
		if !ok {
			t.Fatalf("status table has no row for child %q\n--- output ---\n%s", name, out)
		}
		if row.State != string(c.State) {
			t.Fatalf("child %q: table state %q, want %q", name, row.State, c.State)
		}
		if row.RestartsLastHour != strconv.Itoa(c.RestartsLastHour) {
			t.Fatalf("child %q: table restarts %q, want %d", name, row.RestartsLastHour, c.RestartsLastHour)
		}
	}
}

// assertSupervisorChildren checks a decoded block's children against
// the written state: same names in name order, same states, restart
// counts, reasons and last-exit descriptions.
func assertSupervisorChildren(t *testing.T, surface string, got []availability.SupervisorChild, written supervise.State) {
	t.Helper()
	if len(got) != len(written.Children) {
		t.Fatalf("surface %q: %d children, want %d (%+v)", surface, len(got), len(written.Children), got)
	}
	for i, c := range got {
		if i > 0 && got[i-1].Name >= c.Name {
			t.Fatalf("surface %q: children not in name order: %+v", surface, got)
		}
		w, ok := written.Children[c.Name]
		if !ok {
			t.Fatalf("surface %q: unexpected child %q", surface, c.Name)
		}
		if c.State != string(w.State) || c.RestartsLastHour != w.RestartsLastHour || c.Reason != w.Reason {
			t.Fatalf("surface %q: child %q = %+v, want state %q restarts %d reason %q",
				surface, c.Name, c, w.State, w.RestartsLastHour, w.Reason)
		}
		if (c.LastExit == nil) != (w.LastExit == nil) || (c.LastExit != nil && c.LastExit.Description != w.LastExit.Description) {
			t.Fatalf("surface %q: child %q last exit %+v, want %+v", surface, c.Name, c.LastExit, w.LastExit)
		}
	}
}

// TestStatusSupervisor_StaleHeartbeatNotRunningOnBothSurfaces: a
// heartbeat far past its staleness reads not running on CLI and MCP
// status alike, with the recorded children, while serve is up.
func TestStatusSupervisor_StaleHeartbeatNotRunningOnBothSurfaces(t *testing.T) {
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{config.LLMEndpointEnvVar + "=" + llmSrv.URL})
	now := time.Now().UTC().Truncate(time.Second)
	written := testkit.WriteSupervisorState(t, h.StateDir, testkit.StaleSupervisorState(
		testkit.SupervisorChildFixture{
			Name:             supervise.ChildServe,
			State:            supervise.ChildRunning,
			RestartsLastHour: 2,
			LastExit:         testkit.SupervisorExitCode(now.Add(-testkit.SupervisorFixtureStaleAge-time.Minute), 1),
		},
		testkit.SupervisorChildFixture{Name: supervisorFixtureEmbedder, State: supervise.ChildNotStarted, Reason: "device override not listed"},
	))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	statuses, err := testkit.Status(ctx, h)
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with a stale heartbeat: %v", err)
	}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		sup := statuses[surface].Supervisor
		if sup == nil {
			t.Fatalf("surface %q: no supervisor block", surface)
		}
		if sup.Heartbeat.String() != testkit.SupervisorHeartbeatNotRunning {
			t.Fatalf("surface %q: verdict %q, want %q", surface, sup.Heartbeat, testkit.SupervisorHeartbeatNotRunning)
		}
		assertSupervisorChildren(t, surface, sup.Children, written)
	}

	table, err := testkit.RunCLIStatusOutput(ctx, h, false)
	if err != nil {
		t.Fatalf("recall status: %v", err)
	}
	assertSupervisorTable(t, table, testkit.SupervisorHeartbeatNotRunning, written)
}

// TestStatusSupervisor_ServeDownCLIStillShowsBlock: serve has exited
// and the supervisor (fresh heartbeat) holds it in backoff. One-shot
// `recall status`, which reads the state directory itself, still shows
// the block in both --json and table form, and exits 0 (the testkit
// runners return an error on any other exit).
func TestStatusSupervisor_ServeDownCLIStillShowsBlock(t *testing.T) {
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{config.LLMEndpointEnvVar + "=" + llmSrv.URL})
	if err := h.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}
	if h.Cmd.ProcessState == nil {
		t.Fatalf("serve process not reaped after Close")
	}
	now := time.Now().UTC().Truncate(time.Second)
	written := testkit.WriteSupervisorState(t, h.StateDir, testkit.FreshSupervisorState(
		testkit.SupervisorChildFixture{
			Name:             supervise.ChildServe,
			State:            supervise.ChildBackoff,
			RestartsLastHour: 3,
			LastExit:         testkit.SupervisorExitSignal(now.Add(-2*time.Second), "killed"),
			Backoff:          testkit.SupervisorBackoff(8*time.Second, now.Add(6*time.Second)),
		},
		testkit.SupervisorChildFixture{Name: supervisorFixtureEmbedder, State: supervise.ChildStopped},
	))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	st, err := testkit.RunCLIStatus(ctx, h)
	if err != nil {
		t.Fatalf("recall status --json with serve down: %v", err)
	}
	if st.Supervisor == nil {
		t.Fatalf("recall status --json with serve down: no supervisor block")
	}
	if st.Supervisor.Heartbeat.String() != testkit.SupervisorHeartbeatRunning {
		t.Fatalf("verdict %q, want %q", st.Supervisor.Heartbeat, testkit.SupervisorHeartbeatRunning)
	}
	assertSupervisorChildren(t, testkit.StatusSurfaceCLI, st.Supervisor.Children, written)
	var serve availability.SupervisorChild
	for _, c := range st.Supervisor.Children {
		if c.Name == supervise.ChildServe {
			serve = c
		}
	}
	if serve.Backoff == nil || serve.Backoff.Delay != (8*time.Second).String() {
		t.Fatalf("serve child backoff %+v, want the recorded 8s delay", serve.Backoff)
	}

	table, err := testkit.RunCLIStatusOutput(ctx, h, false)
	if err != nil {
		t.Fatalf("recall status with serve down: %v", err)
	}
	assertSupervisorTable(t, table, testkit.SupervisorHeartbeatRunning, written)
}
