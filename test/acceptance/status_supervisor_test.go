package acceptance

// Supervisor block on the status surfaces. The
// supervisor's state is written into the state directory with
// testkit.WriteSupervisorState (the production writer); no supervisor
// runs. Cases:
//
//   - Stale heartbeat, resident serve: CLI and MCP status both read the
//     supervisor as not running, show the recorded child states, and
//     agree field by field (testkit.CheckStatusEquivalence).
//   - Serve down: with the serve process stopped, one-shot `recall
//     status --json` and the table still show the block with the
//     recorded child states, and exit 0.
//   - Sidecars: one resident serve, the state rewritten
//     per case: both sidecars running, an embedder port conflict, the
//     chunker in backoff, not_started children with their reasons,
//     serve started degraded with the embedder missing and with both
//     missing (what status shows once readiness_bound expired), the
//     embedder running on its selected device (a whole GPU, a MIG
//     device), the embedder not started for each of the four device
//     reasons with serve started degraded without it, the chunker in each
//     device mode (cpu; dedicated on a MIG device of its own; shared on
//     the embedder's GPU), and the chunker not started for each of its
//     three device reasons with serve started degraded without it. Both
//     surfaces agree field by field, name the missing sidecars, show the
//     device (absent when the sidecar was not launched, and for a chunker
//     on the CPU), the chunker's device_mode (absent when it was not
//     launched) and each device reason; the table shows them in DETAIL
//     ("cpu" for a chunker on the CPU, its device otherwise); and with the
//     block cut out every output is the 237ea59 healthy golden byte for
//     byte.
//   - Semantic search off: both sidecars have the fixed off state and
//     reason, zero restarts and no optional lifecycle or device keys;
//     CLI and MCP agree, and the table has exact off rows.
//
// The fresh-heartbeat cross-surface case and the 237ea59 byte identity
// live in cross_surface_status_test.go; the verdict boundary, missing
// and corrupt state are the reader's unit tests in internal/availability.
// Block keys, verdicts and child states are spelled only through testkit
// and internal/supervise constants.

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strconv"
	"strings"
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
		parts := strings.Split(row.Detail, testkit.SupervisorTableDetailSeparator)
		if c.Reason != "" && !slices.Contains(parts, c.Reason) {
			t.Fatalf("child %q: table detail %q does not carry the reason %q", name, row.Detail, c.Reason)
		}
		if degraded := testkit.SupervisorTableDegradedDetail(c.MissingSidecars...); c.StartedDegraded != slices.Contains(parts, degraded) {
			t.Fatalf("child %q: table detail %q, want started degraded %v naming %q", name, row.Detail, c.StartedDegraded, c.MissingSidecars)
		}
		hasDevice := slices.ContainsFunc(parts, func(p string) bool {
			return strings.HasPrefix(p, testkit.SupervisorTableDevicePrefix)
		})
		if c.Device == nil && hasDevice {
			t.Fatalf("child %q: table detail %q shows a device, want none", name, row.Detail)
		}
		if d := c.Device; d != nil && !slices.Contains(parts, testkit.SupervisorTableDeviceDetail(d.UUID, d.GPUIndex, d.MIGDeviceIndex)) {
			t.Fatalf("child %q: table detail %q does not show device %+v", name, row.Detail, *d)
		}
		if onCPU := string(c.DeviceMode) == testkit.SupervisorDeviceModeCPU; onCPU != slices.Contains(parts, testkit.SupervisorTableCPU) {
			t.Fatalf("child %q: table detail %q, want %q shown %v (device mode %q)", name, row.Detail, testkit.SupervisorTableCPU, onCPU, c.DeviceMode)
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
		if (c.Backoff == nil) != (w.Backoff == nil) || (c.Backoff != nil && c.Backoff.Delay != time.Duration(w.Backoff.Delay).String()) {
			t.Fatalf("surface %q: child %q backoff %+v, want %+v", surface, c.Name, c.Backoff, w.Backoff)
		}
		if c.StartedDegraded != w.StartedDegraded || !slices.Equal(c.MissingSidecars, w.MissingSidecars) {
			t.Fatalf("surface %q: child %q degraded start %v %q, want %v %q",
				surface, c.Name, c.StartedDegraded, c.MissingSidecars, w.StartedDegraded, w.MissingSidecars)
		}
		if !sameDevice(c.Device, w.Device) {
			t.Fatalf("surface %q: child %q device %+v, want %+v", surface, c.Name, c.Device, w.Device)
		}
		if c.DeviceMode != string(w.DeviceMode) {
			t.Fatalf("surface %q: child %q device_mode %q, want %q", surface, c.Name, c.DeviceMode, w.DeviceMode)
		}
	}
}

// sameDevice reports whether a status device shows the recorded one:
// both absent, or the same UUID, GPU index and MIG device index (absent
// for a whole GPU).
func sameDevice(got *availability.SupervisorChildDevice, want *supervise.SelectedDevice) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	if got.UUID != want.UUID || got.GPUIndex != want.GPUIndex {
		return false
	}
	if got.MIGDeviceIndex == nil || want.MIGDeviceIndex == nil {
		return got.MIGDeviceIndex == nil && want.MIGDeviceIndex == nil
	}
	return *got.MIGDeviceIndex == *want.MIGDeviceIndex
}

// TestStatusSupervisor_StaleHeartbeatNotRunningOnBothSurfaces: a
// heartbeat far past its staleness reads not running on CLI and MCP
// status alike, with the recorded children, while serve is up.
func TestStatusSupervisor_StaleHeartbeatNotRunningOnBothSurfaces(t *testing.T) {
	t.Parallel()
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
		testkit.SupervisorChildFixture{Name: supervisorFixtureEmbedder, State: supervise.ChildNotStarted, Reason: supervise.ReasonDeviceOverrideNotListed},
	))

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// The real serve and CLI keep serve's probe deadline: every read here
	// is taken again while a probe shows its timeout result, an unreadable
	// supervisor block included, as the state written here is readable
	// (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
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

	table, err := cliStatusOutputUntilProbesAnswer(t, ctx, h, false, testkit.SurfaceCaller{})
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
	t.Parallel()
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

	// The CLI keeps serve's probe deadline: both reads here are taken
	// again while the supervisor block is unreadable, which only a
	// supervisor read past the deadline gives the state written here
	// (status_probe_deadline_test.go).
	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	st, err := cliStatusUntilProbesAnswer(t, ctx, h)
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

	table, err := cliStatusOutputUntilProbesAnswer(t, ctx, h, false, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("recall status with serve down: %v", err)
	}
	assertSupervisorTable(t, table, testkit.SupervisorHeartbeatRunning, written)
}

// freeLoopbackPort returns a loopback port that was free a moment ago,
// for a port-conflict reason. Nothing listens on it during the test;
// status only shows the recorded text.
func freeLoopbackPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind loopback: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// TestStatusSupervisor_SidecarStatesOnBothSurfaces seeds each sidecar
// situation into one resident serve's state directory and reads it back
// through CLI and MCP status. Every case: both surfaces agree field by
// field and show the children as recorded; the table shows each
// recorded reason and serve's degraded start; and cutting the block out
// leaves the healthy goldens byte for byte (the block is the only
// difference). The degraded cases also name the missing sidecars on
// each surface directly, in start order.
func TestStatusSupervisor_SidecarStatesOnBothSurfaces(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{config.LLMEndpointEnvVar + "=" + llmSrv.URL})
	now := time.Now().UTC().Truncate(time.Second)
	conflictPort := freeLoopbackPort(t)

	running := func(name string) testkit.SupervisorChildFixture {
		return testkit.SupervisorChildFixture{Name: name, State: supervise.ChildRunning}
	}
	type sidecarCase struct {
		name        string
		children    []testkit.SupervisorChildFixture
		wantMissing []string // serve's missing sidecars; nil = not degraded
	}
	cases := []sidecarCase{
		{
			name: "both_sidecars_running",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe), running(supervise.ChildEmbedder), running(supervise.ChildChunker),
			},
		},
		{
			name: "embedder_port_conflict",
			children: []testkit.SupervisorChildFixture{
				testkit.DegradedServeFixture(supervise.ChildEmbedder),
				{
					Name:    supervise.ChildEmbedder,
					State:   supervise.ChildPortConflict,
					Reason:  supervise.PortConflictReason(conflictPort),
					Backoff: testkit.SupervisorBackoff(2*time.Second, now.Add(2*time.Second)),
				},
				running(supervise.ChildChunker),
			},
			wantMissing: []string{supervise.ChildEmbedder},
		},
		{
			name: "chunker_backoff",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				running(supervise.ChildEmbedder),
				{
					Name:             supervise.ChildChunker,
					State:            supervise.ChildBackoff,
					RestartsLastHour: 2,
					LastExit:         testkit.SupervisorExitCode(now.Add(-3*time.Second), 1),
					Backoff:          testkit.SupervisorBackoff(4*time.Second, now.Add(time.Second)),
				},
			},
		},
		{
			name: "not_started_reasons",
			children: []testkit.SupervisorChildFixture{
				{Name: supervise.ChildServe, State: supervise.ChildNotStarted, Reason: supervise.ReasonAwaitingSidecars},
				{
					Name:    supervise.ChildEmbedder,
					State:   supervise.ChildNotStarted,
					Reason:  supervise.ReasonLaunchFailed,
					Backoff: testkit.SupervisorBackoff(time.Second, now.Add(time.Second)),
				},
				{Name: supervise.ChildChunker, State: supervise.ChildNotStarted, Reason: supervise.ReasonSupervisorStarting},
			},
		},
		{
			// readiness_bound expired with the embedder still loading.
			name: "serve_started_degraded_embedder_missing",
			children: []testkit.SupervisorChildFixture{
				testkit.DegradedServeFixture(supervise.ChildEmbedder),
				{Name: supervise.ChildEmbedder, State: supervise.ChildWaiting},
				running(supervise.ChildChunker),
			},
			wantMissing: []string{supervise.ChildEmbedder},
		},
		{
			// readiness_bound expired with neither sidecar ready.
			name: "serve_started_degraded_both_missing",
			children: []testkit.SupervisorChildFixture{
				testkit.DegradedServeFixture(supervise.ChildEmbedder, supervise.ChildChunker),
				{Name: supervise.ChildEmbedder, State: supervise.ChildWaiting},
				{Name: supervise.ChildChunker, State: supervise.ChildWaiting},
			},
			wantMissing: []string{supervise.ChildEmbedder, supervise.ChildChunker},
		},
		{
			name: "embedder_device_gpu",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				testkit.RunningEmbedderFixture(testkit.SupervisorGPUDevice(0)),
				running(supervise.ChildChunker),
			},
		},
		{
			name: "embedder_device_mig",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				testkit.RunningEmbedderFixture(testkit.SupervisorMIGDevice(1, 0)),
				running(supervise.ChildChunker),
			},
		},
	}
	cases = append(cases,
		sidecarCase{
			name: "chunker_device_mode_cpu",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				testkit.RunningEmbedderFixture(testkit.SupervisorMIGDevice(0, 0)),
				testkit.RunningChunkerFixture(testkit.SupervisorDeviceModeCPU, nil),
			},
		},
		sidecarCase{
			name: "chunker_device_dedicated_mig",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				testkit.RunningEmbedderFixture(testkit.SupervisorMIGDevice(0, 0)),
				testkit.RunningChunkerFixture(testkit.SupervisorDeviceModeDedicated, testkit.SupervisorChunkerMIGDevice(0, 1)),
			},
		},
		sidecarCase{
			name: "chunker_device_shared_gpu",
			children: []testkit.SupervisorChildFixture{
				running(supervise.ChildServe),
				testkit.RunningEmbedderFixture(testkit.SupervisorGPUDevice(0)),
				testkit.RunningChunkerFixture(testkit.SupervisorDeviceModeShared, testkit.SupervisorGPUDevice(0)),
			},
		},
	)
	// No device could be used for a GPU-mode chunker: it is not started
	// with the reason, no mode and no device, its listing due again under
	// backoff, and serve started degraded without it.
	for _, reason := range testkit.SupervisorChunkerDeviceReasons {
		cases = append(cases, sidecarCase{
			name: "chunker_device_refused/" + reason,
			children: []testkit.SupervisorChildFixture{
				testkit.DegradedServeFixture(supervise.ChildChunker),
				testkit.RunningEmbedderFixture(testkit.SupervisorGPUDevice(0)),
				testkit.DeviceRefusedChunkerFixture(reason, testkit.SupervisorBackoff(2*time.Second, now.Add(2*time.Second))),
			},
			wantMissing: []string{supervise.ChildChunker},
		})
	}
	// No device could be used: the embedder is not started with the
	// reason and no device, its listing due again under backoff, and
	// serve started degraded without it.
	for _, reason := range testkit.SupervisorDeviceReasons {
		cases = append(cases, sidecarCase{
			name: "embedder_device_refused/" + reason,
			children: []testkit.SupervisorChildFixture{
				testkit.DegradedServeFixture(supervise.ChildEmbedder),
				testkit.DeviceRefusedEmbedderFixture(reason, testkit.SupervisorBackoff(2*time.Second, now.Add(2*time.Second))),
				running(supervise.ChildChunker),
			},
			wantMissing: []string{supervise.ChildEmbedder},
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			written := testkit.WriteSupervisorState(t, h.StateDir, testkit.FreshSupervisorState(tc.children...))

			// Every read is taken again while a probe shows its timeout
			// result, an unreadable supervisor block included, as every
			// state written here is readable (status_probe_deadline_test.go).
			ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
			defer cancel()

			statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
			if err != nil {
				t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
			}
			for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
				sup := statuses[surface].Supervisor
				if sup == nil {
					t.Fatalf("surface %q: no supervisor block", surface)
				}
				if sup.Heartbeat.String() != testkit.SupervisorHeartbeatRunning {
					t.Fatalf("surface %q: verdict %q, want %q", surface, sup.Heartbeat, testkit.SupervisorHeartbeatRunning)
				}
				assertSupervisorChildren(t, surface, sup.Children, written)
				for _, c := range sup.Children {
					if c.Name != supervise.ChildServe {
						continue
					}
					if c.StartedDegraded != (tc.wantMissing != nil) || !slices.Equal(c.MissingSidecars, tc.wantMissing) {
						t.Fatalf("surface %q: serve degraded start %v %q, want missing %q",
							surface, c.StartedDegraded, c.MissingSidecars, tc.wantMissing)
					}
				}
			}

			outs := captureStatusOutputsUntilProbesAnswer(ctx, t, h, testkit.SurfaceCaller{})
			assertSupervisorTable(t, outs[testkit.StatusGoldenCLITable], testkit.SupervisorHeartbeatRunning, written)
			assertStatusGoldens(t, testkit.StatusScenarioHealthy, outs, true)
		})
	}
}

// TestStatusSupervisor_OffSidecarsOnBothSurfaces isolates recorded off
// children from serve's semantic-search switch; the surrounding status
// stays healthy. Real supervisor startup is covered by lifecycle tests.
func TestStatusSupervisor_OffSidecarsOnBothSurfaces(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{config.LLMEndpointEnvVar + "=" + llmSrv.URL})
	written := testkit.WriteSupervisorState(t, h.StateDir, testkit.FreshSupervisorState(
		testkit.SupervisorChildFixture{Name: supervise.ChildServe, State: supervise.ChildRunning},
		testkit.SupervisorChildFixture{Name: supervise.ChildEmbedder, State: supervise.ChildOff, Reason: supervise.ReasonSemanticSearchOff},
		testkit.SupervisorChildFixture{Name: supervise.ChildChunker, State: supervise.ChildOff, Reason: supervise.ReasonSemanticSearchOff},
	))

	statuses, err := statusUntilProbesAnswer(t, t.Context(), h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with off sidecars: %v", err)
	}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		sup := statuses[surface].Supervisor
		if sup == nil {
			t.Fatalf("surface %q: no supervisor block", surface)
		}
		if sup.Heartbeat.String() != testkit.SupervisorHeartbeatRunning {
			t.Fatalf("surface %q: verdict %q, want %q", surface, sup.Heartbeat, testkit.SupervisorHeartbeatRunning)
		}
		if sup.LastHeartbeatAt == nil || !sup.LastHeartbeatAt.Equal(written.Heartbeat.BeatAt) {
			t.Fatalf("surface %q: last heartbeat %v, want %v", surface, sup.LastHeartbeatAt, written.Heartbeat.BeatAt)
		}
		assertSupervisorChildren(t, surface, sup.Children, written)
	}

	outs := captureStatusOutputsUntilProbesAnswer(t.Context(), t, h, testkit.SurfaceCaller{})
	for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenMCPText} {
		raw := outs[surface]
		assertJSONKeys(t, surface, raw, testkit.StatusFieldSupervisor, testkit.SupervisorKeysWithChildren)
		var top, block map[string]json.RawMessage
		if err := json.Unmarshal(raw, &top); err != nil {
			t.Fatalf("%s: decode status: %v", surface, err)
		}
		if err := json.Unmarshal(top[testkit.StatusFieldSupervisor], &block); err != nil {
			t.Fatalf("%s: decode supervisor: %v", surface, err)
		}
		var children []json.RawMessage
		if err := json.Unmarshal(block[testkit.SupervisorFieldChildren], &children); err != nil {
			t.Fatalf("%s: decode children: %v", surface, err)
		}
		names := []string{supervise.ChildChunker, supervise.ChildEmbedder, supervise.ChildServe}
		if len(children) != len(names) {
			t.Fatalf("%s: %d children, want %d", surface, len(children), len(names))
		}
		for i, child := range children {
			name := names[i]
			label := surface + " child " + name
			keys := testkit.SupervisorChildKeysBase
			if name != supervise.ChildServe {
				keys = testkit.StatusKeysWith(keys, testkit.SupervisorChildFieldReason)
			}
			// Exact keys reject null, empty and false optional fields too,
			// including degraded-start markers on the normal serve row.
			assertJSONKeys(t, label, child, "", keys)
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(child, &fields); err != nil {
				t.Fatalf("%s: decode child: %v", label, err)
			}
			if got := string(fields[testkit.SupervisorChildFieldName]); got != strconv.Quote(name) {
				t.Fatalf("%s: name %s, want %q", label, got, name)
			}
			if got := string(fields[testkit.SupervisorChildFieldRestartsLastHour]); got != "0" {
				t.Fatalf("%s: restarts_last_hour %s, want integer 0", label, got)
			}
			if name != supervise.ChildServe {
				if got := string(fields[testkit.SupervisorChildFieldState]); got != strconv.Quote(testkit.SupervisorChildOff) {
					t.Fatalf("%s: state %s, want %q", label, got, testkit.SupervisorChildOff)
				}
				if got := string(fields[testkit.SupervisorChildFieldReason]); got != strconv.Quote(testkit.SupervisorReasonSemanticSearchOff) {
					t.Fatalf("%s: reason %s, want %q", label, got, testkit.SupervisorReasonSemanticSearchOff)
				}
			}
		}
	}

	rawTable := outs[testkit.StatusGoldenCLITable]
	assertSupervisorTable(t, rawTable, testkit.SupervisorHeartbeatRunning, written)
	table, err := testkit.ParseSupervisorTable(rawTable)
	if err != nil {
		t.Fatalf("status table: %v", err)
	}
	for _, name := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
		row, ok := table.Child(name)
		want := testkit.SupervisorTableRow{
			Child:            name,
			State:            testkit.SupervisorChildOff,
			RestartsLastHour: "0",
			LastExit:         testkit.SupervisorTableEmptyCell,
			Detail:           testkit.SupervisorReasonSemanticSearchOff,
		}
		if !ok || row != want {
			t.Fatalf("child %q: table row %+v (present %v), want %+v", name, row, ok, want)
		}
	}
	assertStatusGoldens(t, testkit.StatusScenarioHealthy, outs, true)
}
