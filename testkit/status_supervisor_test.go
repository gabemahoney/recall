package testkit

// Self-tests for the supervisor-block status helpers complex enough to
// have their own bugs: the CheckStatusEquivalence field paths inside the
// block, the byte-level block strip used against the 237ea59 goldens,
// and the state fixture writer's round trip through the production
// reader (sidecar children, serve's degraded start, the embedder's
// selected device and the chunker's device mode and device included). The
// table parser, StripSupervisorTable and SupervisorTableDegradedDetail
// are exercised against the real renderer in cmd/recall/status_test.go;
// the goldens are exercised by the acceptance tests that use them.

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/supervise"
)

// supervisorStatusFixture returns a status whose block has two
// children: the chunker running in the dedicated device mode on a MIG
// device, and serve with a reason, a code exit, a pending backoff and a
// degraded start, so every nested field the diff walker names is
// populated.
func supervisorStatusFixture() availability.Status {
	beat := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	code := 1
	mig := 2
	return availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
		Supervisor: &availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{
					Name:       "chunker",
					State:      SupervisorChildRunning,
					DeviceMode: SupervisorDeviceModeDedicated,
					Device:     &availability.SupervisorChildDevice{UUID: SupervisorFixtureMIGDevice, GPUIndex: 1, MIGDeviceIndex: &mig},
				},
				{
					Name:             "serve",
					State:            SupervisorChildBackoff,
					Reason:           "port busy",
					RestartsLastHour: 3,
					LastExit:         &availability.SupervisorChildExit{At: beat.Add(-5 * time.Second), Code: &code, Description: "exit status 1"},
					Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: beat.Add(3 * time.Second)},
					StartedDegraded:  true,
					MissingSidecars:  []string{"embedder"},
				},
			},
		},
	}
}

// cloneStatus deep-copies s through JSON so a mutation of the copy's
// block never reaches s.
func cloneStatus(t *testing.T, s availability.Status) availability.Status {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out availability.Status
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

func TestCheckStatusEquivalence_SupervisorBlockIdenticalPasses(t *testing.T) {
	s := supervisorStatusFixture()
	err := CheckStatusEquivalence(map[string]availability.Status{
		StatusSurfaceCLI: s,
		StatusSurfaceMCP: cloneStatus(t, s),
	})
	if err != nil {
		t.Fatalf("identical blocks reported divergent: %v", err)
	}
}

func TestCheckStatusEquivalence_NamesSupervisorFieldPath(t *testing.T) {
	cases := []struct {
		name     string
		mutate   func(*availability.Status)
		wantPath string
		wantVals []string
	}{
		{
			name:     "block absent on one surface",
			mutate:   func(s *availability.Status) { s.Supervisor = nil },
			wantPath: StatusFieldSupervisor,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "verdict",
			mutate:   func(s *availability.Status) { s.Supervisor.Heartbeat = availability.SupervisorNotRunning },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldHeartbeat,
			wantVals: []string{SupervisorHeartbeatRunning, SupervisorHeartbeatNotRunning},
		},
		{
			name: "last heartbeat time",
			mutate: func(s *availability.Status) {
				later := s.Supervisor.LastHeartbeatAt.Add(time.Second)
				s.Supervisor.LastHeartbeatAt = &later
			},
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldLastHeartbeatAt,
			wantVals: []string{"2026-10-03T12:00:00Z", "2026-10-03T12:00:01Z"},
		},
		{
			name: "stopped at presence",
			mutate: func(s *availability.Status) {
				at := *s.Supervisor.LastHeartbeatAt
				s.Supervisor.StoppedAt = &at
			},
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldStoppedAt,
			wantVals: []string{"nil", "present"},
		},
		{
			name:     "child count",
			mutate:   func(s *availability.Status) { s.Supervisor.Children = s.Supervisor.Children[:1] },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + ".length",
			wantVals: []string{"2", "1"},
		},
		{
			name:     "child state",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].State = SupervisorChildRunning },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldState,
			wantVals: []string{SupervisorChildBackoff, SupervisorChildRunning},
		},
		{
			name:     "child reason",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].Reason = "" },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldReason,
			wantVals: []string{`"port busy"`, `""`},
		},
		{
			name:     "restarts",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].RestartsLastHour = 4 },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldRestartsLastHour,
			wantVals: []string{"3", "4"},
		},
		{
			name: "last exit code",
			mutate: func(s *availability.Status) {
				two := 2
				s.Supervisor.Children[1].LastExit.Code = &two
			},
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldLastExit + "." + SupervisorExitFieldCode,
			wantVals: []string{"1", "2"},
		},
		{
			name:     "last exit presence",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].LastExit = nil },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldLastExit,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "backoff delay",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].Backoff.Delay = "16s" },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldBackoff + "." + SupervisorBackoffFieldDelay,
			wantVals: []string{"8s", "16s"},
		},
		{
			name:     "started degraded",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].StartedDegraded = false },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldStartedDegraded,
			wantVals: []string{"true", "false"},
		},
		{
			name: "missing sidecars",
			mutate: func(s *availability.Status) {
				s.Supervisor.Children[1].MissingSidecars = []string{"embedder", "chunker"}
			},
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldMissingSidecars,
			wantVals: []string{`["embedder"]`, `["embedder" "chunker"]`},
		},
		{
			name:     "missing sidecars presence",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[1].MissingSidecars = nil },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[1]." + SupervisorChildFieldMissingSidecars,
			wantVals: []string{`["embedder"]`, "nil"},
		},
		{
			name:     "device mode",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].DeviceMode = SupervisorDeviceModeShared },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDeviceMode,
			wantVals: []string{`"` + SupervisorDeviceModeDedicated + `"`, `"` + SupervisorDeviceModeShared + `"`},
		},
		{
			name:     "device mode absent",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].DeviceMode = "" },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDeviceMode,
			wantVals: []string{`"` + SupervisorDeviceModeDedicated + `"`, `""`},
		},
		{
			name:     "device presence",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].Device = nil },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDevice,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "device uuid",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].Device.UUID = SupervisorFixtureGPUDevice },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDevice + "." + SupervisorDeviceFieldUUID,
			wantVals: []string{`"` + SupervisorFixtureMIGDevice + `"`, `"` + SupervisorFixtureGPUDevice + `"`},
		},
		{
			name:     "device gpu index",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].Device.GPUIndex = 0 },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDevice + "." + SupervisorDeviceFieldGPUIndex,
			wantVals: []string{"1", "0"},
		},
		{
			name: "device mig index",
			mutate: func(s *availability.Status) {
				zero := 0
				s.Supervisor.Children[0].Device.MIGDeviceIndex = &zero
			},
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDevice + "." + SupervisorDeviceFieldMIGDeviceIndex,
			wantVals: []string{"2", "0"},
		},
		{
			name:     "device mig index presence",
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].Device.MIGDeviceIndex = nil },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldDevice + "." + SupervisorDeviceFieldMIGDeviceIndex,
			wantVals: []string{"present", "nil"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := supervisorStatusFixture()
			other := cloneStatus(t, base)
			tc.mutate(&other)
			err := CheckStatusEquivalence(map[string]availability.Status{
				StatusSurfaceCLI: base,
				StatusSurfaceMCP: other,
			})
			if err == nil {
				t.Fatalf("divergence not reported")
			}
			msg := err.Error()
			if !strings.Contains(msg, `at field "`+tc.wantPath+`"`) {
				t.Fatalf("diagnostic does not name field %q:\n%s", tc.wantPath, msg)
			}
			if !strings.Contains(msg, StatusSurfaceCLI+"="+tc.wantVals[0]) || !strings.Contains(msg, StatusSurfaceMCP+"="+tc.wantVals[1]) {
				t.Fatalf("diagnostic does not show %s=%s vs %s=%s:\n%s",
					StatusSurfaceCLI, tc.wantVals[0], StatusSurfaceMCP, tc.wantVals[1], msg)
			}
		})
	}
}

// TestCheckStatusEquivalence_PathDivergenceStillFirst pins that the
// block walk comes after the path fields: a status that differs both in
// query state and inside the block reports query.state.
func TestCheckStatusEquivalence_PathDivergenceStillFirst(t *testing.T) {
	base := supervisorStatusFixture()
	other := cloneStatus(t, base)
	other.Query = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown}
	other.Supervisor.Heartbeat = availability.SupervisorUnreadable
	err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: base, StatusSurfaceMCP: other})
	if err == nil || !strings.Contains(err.Error(), `at field "`+StatusFieldQuery+"."+StatusFieldState+`"`) {
		t.Fatalf("want query.state named first; got %v", err)
	}
}

// TestStripSupervisorJSON_LeavesBlocklessBytes renders a block-bearing
// status the way both surfaces do (two-space indent; the CLI adds a
// trailing newline) and checks the strip leaves exactly the bytes of
// the same status without its block.
func TestStripSupervisorJSON_LeavesBlocklessBytes(t *testing.T) {
	with := supervisorStatusFixture()
	without := with
	without.Supervisor = nil
	for _, trailer := range []string{"", "\n"} {
		raw, err := json.MarshalIndent(with, "", "  ")
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		want, err := json.MarshalIndent(without, "", "  ")
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		raw, want = append(raw, trailer...), append(want, trailer...)
		got, err := StripSupervisorJSON(raw)
		if err != nil {
			t.Fatalf("StripSupervisorJSON: %v", err)
		}
		if string(got) != string(want) {
			t.Fatalf("strip result differs\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
	}
}

func TestStripSupervisorJSON_RejectsBlocklessInput(t *testing.T) {
	golden, err := StatusGolden(StatusScenarioHealthy, StatusGoldenCLIJSON)
	if err != nil {
		t.Fatalf("StatusGolden: %v", err)
	}
	if _, err := StripSupervisorJSON(golden); err == nil {
		t.Fatalf("StripSupervisorJSON accepted JSON with no supervisor block")
	}
}

// TestWriteSupervisorState_RoundTripsSidecarsAndDegradedStart writes
// every child the supervisor records (serve started degraded, both
// sidecars) and requires supervise.ReadState to return exactly the state
// the writer reports, so status tests can compare against it. A child
// without a degraded start carries neither degraded field.
func TestWriteSupervisorState_RoundTripsSidecarsAndDegradedStart(t *testing.T) {
	now := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	f := FreshSupervisorState(
		DegradedServeFixture(supervise.ChildEmbedder, supervise.ChildChunker),
		SupervisorChildFixture{
			Name:    supervise.ChildEmbedder,
			State:   supervise.ChildPortConflict,
			Reason:  supervise.PortConflictReason(41001),
			Backoff: SupervisorBackoff(2*time.Second, now.Add(2*time.Second)),
		},
		SupervisorChildFixture{Name: supervise.ChildChunker, State: supervise.ChildNotStarted, Reason: supervise.ReasonLaunchFailed},
	)
	f.Now = now
	dir := t.TempDir()
	written := WriteSupervisorState(t, dir, f)

	read, err := supervise.ReadState(dir)
	if err != nil {
		t.Fatalf("supervise.ReadState: %v", err)
	}
	if !reflect.DeepEqual(read, written) {
		t.Fatalf("read state differs from the state the writer reported\nwritten: %+v\n   read: %+v", written, read)
	}
	serve := read.Children[supervise.ChildServe]
	if !serve.StartedDegraded || !reflect.DeepEqual(serve.MissingSidecars, []string{supervise.ChildEmbedder, supervise.ChildChunker}) {
		t.Fatalf("serve degraded start = %v %q, want true [embedder chunker]", serve.StartedDegraded, serve.MissingSidecars)
	}
	for _, name := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
		if c := read.Children[name]; c.StartedDegraded || c.MissingSidecars != nil {
			t.Fatalf("%s carries degraded-start fields: %v %q", name, c.StartedDegraded, c.MissingSidecars)
		}
	}
}

// TestWriteSupervisorState_RoundTripsEmbedderDevice writes a running
// embedder on a whole GPU and on a MIG device (index 0, which must not be
// dropped) and requires supervise.ReadState to return exactly the state
// the writer reports, the device only on the embedder. The written state
// holds its own copy: changing the fixture's device afterwards does not
// reach it.
func TestWriteSupervisorState_RoundTripsEmbedderDevice(t *testing.T) {
	cases := []struct {
		name   string
		device *supervise.SelectedDevice
	}{
		{name: "gpu", device: SupervisorGPUDevice(1)},
		{name: "mig index 0", device: SupervisorMIGDevice(0, 0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := *tc.device
			if tc.device.MIGDeviceIndex != nil {
				idx := *tc.device.MIGDeviceIndex
				want.MIGDeviceIndex = &idx
			}
			dir := t.TempDir()
			written := WriteSupervisorState(t, dir, FreshSupervisorState(
				SupervisorChildFixture{Name: supervise.ChildServe, State: supervise.ChildRunning},
				RunningEmbedderFixture(tc.device),
				SupervisorChildFixture{Name: supervise.ChildChunker, State: supervise.ChildRunning},
			))
			tc.device.UUID, tc.device.GPUIndex = "mutated", 9
			if tc.device.MIGDeviceIndex != nil {
				*tc.device.MIGDeviceIndex = 9
			}

			read, err := supervise.ReadState(dir)
			if err != nil {
				t.Fatalf("supervise.ReadState: %v", err)
			}
			if !reflect.DeepEqual(read, written) {
				t.Fatalf("read state differs from the state the writer reported\nwritten: %+v\n   read: %+v", written, read)
			}
			if got := read.Children[supervise.ChildEmbedder].Device; got == nil || !reflect.DeepEqual(*got, want) {
				t.Fatalf("embedder device = %+v, want %+v", got, want)
			}
			for _, name := range []string{supervise.ChildServe, supervise.ChildChunker} {
				if d := read.Children[name].Device; d != nil {
					t.Fatalf("%s carries a device: %+v", name, d)
				}
			}
		})
	}
}

// TestWriteSupervisorState_RoundTripsChunkerDeviceMode writes a running
// chunker in the cpu device mode (no device) and in the dedicated mode on
// a MIG device at index 0, and requires supervise.ReadState to return
// exactly the state the writer reports: the mode and device on the
// chunker alone.
func TestWriteSupervisorState_RoundTripsChunkerDeviceMode(t *testing.T) {
	cases := []struct {
		name  string
		child SupervisorChildFixture
	}{
		{name: "cpu", child: RunningChunkerFixture(SupervisorDeviceModeCPU, nil)},
		{name: "dedicated mig index 0", child: RunningChunkerFixture(SupervisorDeviceModeDedicated, SupervisorChunkerMIGDevice(0, 0))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			written := WriteSupervisorState(t, dir, FreshSupervisorState(
				SupervisorChildFixture{Name: supervise.ChildServe, State: supervise.ChildRunning},
				RunningEmbedderFixture(SupervisorGPUDevice(0)),
				tc.child,
			))
			read, err := supervise.ReadState(dir)
			if err != nil {
				t.Fatalf("supervise.ReadState: %v", err)
			}
			if !reflect.DeepEqual(read, written) {
				t.Fatalf("read state differs from the state the writer reported\nwritten: %+v\n   read: %+v", written, read)
			}
			chunker := read.Children[supervise.ChildChunker]
			if chunker.DeviceMode != tc.child.DeviceMode || !reflect.DeepEqual(chunker.Device, tc.child.Device) {
				t.Fatalf("chunker mode %q device %+v, want %q %+v", chunker.DeviceMode, chunker.Device, tc.child.DeviceMode, tc.child.Device)
			}
			for _, name := range []string{supervise.ChildServe, supervise.ChildEmbedder} {
				if m := read.Children[name].DeviceMode; m != "" {
					t.Fatalf("%s carries device mode %q", name, m)
				}
			}
		})
	}
}
