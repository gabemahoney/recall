package testkit

// Self-test for CheckStatusEquivalence's deployment fields (SR-14.2,
// SR-3.4): the diff walker names `mode` and each `config_problem` field
// by its JSON path, and reports a config problem present on one surface
// only as a presence divergence. The walker's path and supervisor
// fields are covered in status_supervisor_test.go.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
)

// deploymentStatusFixture returns a config-problem status with every
// config_problem field set, so each one the walker names is populated.
func deploymentStatusFixture() availability.Status {
	return availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
		Mode:   availability.ModeUndetermined,
		ConfigProblem: &availability.ConfigProblem{
			File:     "/state/connectors.yaml",
			Problem:  "instance_omitted",
			Key:      "instances[0].name",
			Line:     3,
			Instance: ConnectorsInstanceWork,
			Message:  "first",
		},
	}
}

func TestCheckStatusEquivalence_NamesDeploymentFieldPath(t *testing.T) {
	cp := StatusFieldConfigProblem + "."
	cases := []struct {
		name     string
		mutate   func(*availability.Status)
		wantPath string
		wantVals []string
	}{
		{
			name:     "mode",
			mutate:   func(s *availability.Status) { s.Mode = availability.ModeEnforced },
			wantPath: StatusFieldMode,
			wantVals: []string{`"` + StatusModeUndetermined + `"`, `"` + StatusModeEnforced + `"`},
		},
		{
			name:     "mode absent on one surface",
			mutate:   func(s *availability.Status) { s.Mode = "" },
			wantPath: StatusFieldMode,
			wantVals: []string{`"` + StatusModeUndetermined + `"`, `""`},
		},
		{
			name:     "config problem absent on one surface",
			mutate:   func(s *availability.Status) { s.ConfigProblem = nil },
			wantPath: StatusFieldConfigProblem,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "file",
			mutate:   func(s *availability.Status) { s.ConfigProblem.File = "/other/connectors.yaml" },
			wantPath: cp + ConfigProblemFieldFile,
			wantVals: []string{`"/state/connectors.yaml"`, `"/other/connectors.yaml"`},
		},
		{
			name:     "problem",
			mutate:   func(s *availability.Status) { s.ConfigProblem.Problem = "unknown_key" },
			wantPath: cp + ConfigProblemFieldProblem,
			wantVals: []string{`"instance_omitted"`, `"unknown_key"`},
		},
		{
			name:     "key",
			mutate:   func(s *availability.Status) { s.ConfigProblem.Key = "" },
			wantPath: cp + ConfigProblemFieldKey,
			wantVals: []string{`"instances[0].name"`, `""`},
		},
		{
			name:     "line",
			mutate:   func(s *availability.Status) { s.ConfigProblem.Line = 4 },
			wantPath: cp + ConfigProblemFieldLine,
			wantVals: []string{"3", "4"},
		},
		{
			name:     "instance",
			mutate:   func(s *availability.Status) { s.ConfigProblem.Instance = ConnectorsInstanceHome },
			wantPath: cp + ConfigProblemFieldInstance,
			wantVals: []string{`"` + ConnectorsInstanceWork + `"`, `"` + ConnectorsInstanceHome + `"`},
		},
		{
			name:     "message",
			mutate:   func(s *availability.Status) { s.ConfigProblem.Message = "second" },
			wantPath: cp + ConfigProblemFieldMessage,
			wantVals: []string{`"first"`, `"second"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := deploymentStatusFixture()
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
	// Identical deployment fields are not a divergence.
	s := deploymentStatusFixture()
	if err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: s, StatusSurfaceMCP: cloneStatus(t, s)}); err != nil {
		t.Fatalf("identical deployment fields reported divergent: %v", err)
	}
}
