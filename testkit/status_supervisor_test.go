package testkit

// Self-tests for the two supervisor-block status helpers complex enough
// to have their own bugs: the CheckStatusEquivalence field paths inside
// the block, and the byte-level block strip used against the 237ea59
// goldens. The table parser and StripSupervisorTable are exercised
// against the real renderer in cmd/recall/status_test.go; the state
// fixture writer and the goldens are exercised by the acceptance tests
// that use them.

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
)

// supervisorStatusFixture returns a status whose block has two
// children, one with a code exit and a pending backoff, so every
// nested field the diff walker names is populated.
func supervisorStatusFixture() availability.Status {
	beat := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	code := 1
	return availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
		Supervisor: &availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{Name: "embedder", State: SupervisorChildNotStarted, Reason: "device not listed"},
				{
					Name:             "serve",
					State:            SupervisorChildBackoff,
					RestartsLastHour: 3,
					LastExit:         &availability.SupervisorChildExit{At: beat.Add(-5 * time.Second), Code: &code, Description: "exit status 1"},
					Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: beat.Add(3 * time.Second)},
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
			mutate:   func(s *availability.Status) { s.Supervisor.Children[0].Reason = "" },
			wantPath: StatusFieldSupervisor + "." + SupervisorFieldChildren + "[0]." + SupervisorChildFieldReason,
			wantVals: []string{`"device not listed"`, `""`},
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
