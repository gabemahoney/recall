package acceptance

// The deployment demo flow as one ordered acceptance test: a scratch state
// directory becomes a connector
// deployment, serve runs its instance, every read is refused, a
// malformed source line shows in status and clears once fixed, and an
// invalid or missing connectors.yaml never widens access. Its -v output
// is the demo evidence.
//
// One named subtest per demo step; each step builds on the state the
// previous one left, so the test stops at the first failed step. AC 6
// (open-mode behaviour unchanged) is proven by the
// existing suites in the full run and is not re-asserted here.
//
// This is the narrative path only. The exhaustive variants live
// elsewhere: every read kind and annotate form
// (connector_deployment_refusal_test.go), every config problem and
// serve's no-write refusal (connector_config_refusal_test.go), and the
// multi-instance health, parity and missing-source rules
// (connector_serve_test.go). Serve runs at ConnectorsServeCycleInterval
// against fakes only; every wait is bounded polling on status or the
// store.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// demoQueryText is the demo's `recall query hello`.
const demoQueryText = "hello"

// TestConnectorDeploymentDemo runs the deployment demo flow, steps 1 to 5.
func TestConnectorDeploymentDemo(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), connectorServeTimeout)
	defer cancel()

	stateDir := t.TempDir()
	source := testkit.WriteJSONLSource(t, testkit.JSONLMalformedLinePrefix())
	cli, err := testkit.NewCLIOnlyHarness(stateDir, env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	// Serve belongs to the whole test, not to the step that starts it:
	// StartServe stops it when the testing.TB it is given ends.
	top := t
	var srv *testkit.ServeHarness
	step := func(name string, f func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, f) {
			t.FailNow()
		}
	}

	step("1 serve runs instance work and status shows it ok in an enforced deployment", func(t *testing.T) {
		srv, err = testkit.StartServe(top, testkit.ServeOptions{
			StateDir:   stateDir,
			Env:        env,
			Connectors: ptr(testkit.ConnectorsSingleCycle(source, testkit.ConnectorsServeCycleInterval)),
			Visibility: ptr(testkit.VisibilityEmpty()),
		})
		if err != nil {
			t.Fatalf("testkit.StartServe: %v", err)
		}
		waitConnectorStates(t, ctx, srv, map[string]string{testkit.ConnectorsInstanceWork: testkit.ConnectorStateOK})
		// Each surface is read on its own: at a 1s cycle the last
		// successful cycle moves between two reads, so field parity is
		// checked at step 3's quiescent point instead.
		statuses, err := untilProbesAnswer(t, ctx, func() (map[string]availability.Status, error) {
			mcp, err := testkit.RunMCPStatus(ctx, srv)
			if err != nil {
				return nil, err
			}
			cli, err := testkit.RunCLIStatus(ctx, srv)
			if err != nil {
				return nil, err
			}
			return map[string]availability.Status{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}, nil
		}, func(sts map[string]availability.Status, _ error) string {
			return statusesSign(sts, connectorBlockMissing)
		})
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		for surface, st := range statuses {
			if st.Mode.String() != testkit.StatusModeEnforced {
				t.Errorf("%s: mode = %q; want %q", surface, st.Mode, testkit.StatusModeEnforced)
			}
			c, ok := connectorEntry(st, testkit.ConnectorsInstanceWork)
			if len(st.Connectors) != 1 || !ok || c.State != testkit.ConnectorStateOK || c.LastSuccessfulCycleAt == nil {
				t.Errorf("%s: connectors = %+v; want only %q, ok, with a last successful cycle", surface, st.Connectors, testkit.ConnectorsInstanceWork)
			}
			t.Logf("%s status: mode %s, ingest %s, connectors %s", surface, st.Mode, st.Ingest.State, connectorsString(st))
		}
		waitInstanceItems(t, ctx, stateDir, testkit.ConnectorsInstanceWork, func(got []string) bool {
			return len(got) == 1 && got[0] == testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgMalformedBefore)
		}, "the source's one message")
	})

	step("2 recall query hello is refused on both surfaces: caller identity missing", func(t *testing.T) {
		results, err := testkit.RunRefusal(ctx, srv, queryOp(testkit.SurfaceRequest{Text: demoQueryText}))
		if err != nil {
			t.Fatalf("query %q: %v", demoQueryText, err)
		}
		if err := testkit.CheckRefusal(results, core.RefusalCallerIdentityMissing); err != nil {
			t.Error(err)
		}
		t.Logf("cli: exit code %d, %q", results[testkit.StatusSurfaceCLI].ExitCode, results[testkit.StatusSurfaceCLI].Text)
		t.Logf("mcp: tool error %v, %q", results[testkit.StatusSurfaceMCP].IsError, results[testkit.StatusSurfaceMCP].Text)
	})

	step("3 a malformed line shows as malformed_source with its line, and a fix resumes ingest", func(t *testing.T) {
		testkit.AppendJSONLMalformedLine(t, source)
		waitConnectorStates(t, ctx, srv, map[string]string{testkit.ConnectorsInstanceWork: string(ingest.ClassMalformedSource)})
		// Quiescent: every cycle fails at the same line and keeps the
		// last successful cycle, so both surfaces must agree exactly.
		statuses, err := statusUntilProbesAnswer(t, ctx, srv, testkit.SurfaceCaller{}, connectorBlockMissing)
		if err != nil {
			t.Fatalf("cross-surface status: %v", err)
		}
		c, _ := connectorEntry(statuses[testkit.StatusSurfaceCLI], testkit.ConnectorsInstanceWork)
		if c.Line != testkit.JSONLMalformedLineNumber || c.LastSuccessfulCycleAt == nil {
			t.Errorf("work = %+v; want line %d and the earlier successful cycle kept", c, testkit.JSONLMalformedLineNumber)
		}
		t.Logf("after the append, both surfaces agree: connectors %s", connectorsString(statuses[testkit.StatusSurfaceCLI]))

		testkit.RepairJSONLMalformedLine(t, source)
		st := waitConnectorStates(t, ctx, srv, map[string]string{testkit.ConnectorsInstanceWork: testkit.ConnectorStateOK})
		t.Logf("after the fix: connectors %s", connectorsString(st))
		fixed := testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgMalformedBad)
		waitInstanceItems(t, ctx, stateDir, testkit.ConnectorsInstanceWork, func(got []string) bool { return slices.Contains(got, fixed) },
			"the message on the fixed line")
	})

	step("4 a renamed instance or a deleted file stops serve; queries fail and status reports it", func(t *testing.T) {
		if err := srv.Close(); err != nil {
			t.Fatalf("stop serve: %v", err)
		}
		cases := []struct {
			name    string
			fixture testkit.ConnectorsFixture
			problem config.ConnectorsConfigProblem
			planted []string
		}{
			{"instance renamed", testkit.ConnectorsRenamed(source), config.ConnectorsConfigInstanceOmitted,
				[]string{testkit.ConnectorsInstanceRenamed, source}},
			{"connectors.yaml deleted", testkit.ConnectorsAbsent(), config.ConnectorsConfigMissingWithInstanceData, nil},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tc.fixture.Write(t, stateDir)
				line := assertServeAndQueryRefuseConfig(t, ctx, cli, env, tc.problem, tc.planted)

				st, err := testkit.RunCLIStatus(ctx, cli)
				if err != nil {
					t.Fatalf("recall status (must exit 0): %v", err)
				}
				p := st.ConfigProblem
				if st.Mode.String() != testkit.StatusModeUndetermined || p == nil ||
					p.File != config.ConnectorsConfigPath(stateDir) || p.Problem != tc.problem.Code() ||
					p.Instance != testkit.ConnectorsInstanceWork || testkit.CLIRefusalPrefix+p.Message != line {
					t.Errorf("status mode %q, config problem %+v; want mode %q and problem %q for instance %q with message %q",
						st.Mode, p, testkit.StatusModeUndetermined, tc.problem.Code(), testkit.ConnectorsInstanceWork, line)
				}
				if p != nil {
					t.Logf("recall status exits 0: mode %s, config problem %s", st.Mode, p.Problem)
				}
			})
		}
	})

	step("5 the reserved name slack is refused, and removing connectors.yaml never reopens the directory", func(t *testing.T) {
		reserved := testkit.ConnectorsInvalidReservedName()
		reserved.Write(t, stateDir)
		assertServeAndQueryRefuseConfig(t, ctx, cli, env, config.ConnectorsConfigReservedName, reserved.Planted)

		testkit.ConnectorsAbsent().Write(t, stateDir)
		res, err := testkit.RunCLIRefusal(ctx, cli, queryOp(testkit.SurfaceRequest{Text: demoQueryText}))
		if err != nil {
			t.Fatalf("query %q: %v", demoQueryText, err)
		}
		if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{res.Surface: res}, ""); err != nil {
			t.Errorf("query after connectors.yaml was removed: %v", err)
		}
		st, err := testkit.RunCLIStatus(ctx, cli)
		if err != nil {
			t.Fatalf("recall status: %v", err)
		}
		if st.Mode == "" {
			t.Errorf("status reports open mode after connectors.yaml was removed; want a connector deployment")
		}
		assertLatch(t, ctx, stateDir, true, "after connectors.yaml was removed")
		t.Logf("connectors.yaml removed: query refused with %q; status mode %s; enforcement latch set", res.Text, st.Mode)
	})
}

// assertServeAndQueryRefuseConfig starts serve over the state
// directory's current connectors.yaml and checks that it exits non-zero
// with the one config-error line naming the file and problem, and that
// a one-shot `recall query` is refused with that same line. It returns
// the line.
func assertServeAndQueryRefuseConfig(t *testing.T, ctx context.Context, cli *testkit.ServeHarness, env []string, problem config.ConnectorsConfigProblem, planted []string) string {
	t.Helper()
	code, out := runServeExpectingExit(t, cli.StateDir, env)
	if code == 0 {
		t.Fatalf("serve exit code = 0; want non-zero\n--- output ---\n%s", out)
	}
	line := assertConfigRefusalLine(t, "serve", string(out), cli.StateDir, problem, planted)

	res, err := testkit.RunCLIRefusal(ctx, cli, queryOp(testkit.SurfaceRequest{Text: demoQueryText}))
	if err != nil {
		t.Fatalf("query %q: %v", demoQueryText, err)
	}
	if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{res.Surface: res}, ""); err != nil {
		t.Errorf("query %q: %v", demoQueryText, err)
	}
	if res.Text != line {
		t.Errorf("query refusal %q differs from serve's line %q", res.Text, line)
	}
	t.Logf("serve exits %d and recall query exits %d, both with %q", code, res.ExitCode, line)
	return line
}

// connectorsString renders a status's connector block for the demo
// log: name, state, line when set, last successful cycle when set.
func connectorsString(st availability.Status) string {
	parts := make([]string, 0, len(st.Connectors))
	for _, c := range st.Connectors {
		p := c.Name + " " + c.State
		if c.Line > 0 {
			p += fmt.Sprintf(" line %d", c.Line)
		}
		if c.LastSuccessfulCycleAt != nil {
			p += " last successful cycle " + c.LastSuccessfulCycleAt.Format(time.RFC3339)
		}
		parts = append(parts, p)
	}
	return "[" + strings.Join(parts, "; ") + "]"
}
