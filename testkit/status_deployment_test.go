package testkit

// Self-test for CheckStatusEquivalence's deployment fields, admin-secret block and connector health block, and the served-modes element: the diff walker
// names `query_modes_served`, `mode`, each `config_problem` field,
// `admin_secret.state` and each connector entry's field by its JSON
// path (the Slack health fields, each request count, by method, and the
// DM-list warning's count and poster IDs included), and reports a
// config problem, an admin-secret block, a connector block or a DM-list
// warning present on one surface only as a presence divergence. The
// walker's path and supervisor fields are covered in
// status_supervisor_test.go.

import (
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit/fakeslack"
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
			name:     "query modes served on one surface only",
			mutate:   func(s *availability.Status) { s.QueryModesServed = StatusQueryModesServedDegraded },
			wantPath: StatusFieldQueryModesServed,
			wantVals: []string{"nil", `["` + strings.Join(StatusQueryModesServedDegraded, `" "`) + `"]`},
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

// connectorStatusFixture returns a connector-deployment status whose
// block has an ok entry and a malformed_source entry with a line, both
// with a last successful cycle, the second also rate limited with
// thread windows, the rescan window and period, two Credentials and
// admin's DM-list warning (its count and two poster IDs), so each entry
// field the walker names is populated.
func connectorStatusFixture() availability.Status {
	at := time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)
	later := at.Add(time.Minute)
	zero := int64(0)
	return availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
		Mode:   availability.ModeEnforced,
		Connectors: []availability.ConnectorStatus{
			{Name: ConnectorsInstanceHome, State: ConnectorStateOK, LastSuccessfulCycleAt: &at,
				CutoverPurge: &availability.ConnectorCutoverPurgeStatus{State: CutoverPurgeStatePending, Note: "would delete all 7 stored conversations; check the Readers' workspace"}},
			{
				Name: ConnectorsInstanceWork, State: string(ingest.ClassMalformedSource), Line: 4, LastSuccessfulCycleAt: &later,
				RateLimited: true, ThreadHorizon: (720 * time.Hour).String(), ThreadRereadWindow: (24 * time.Hour).String(),
				RescanWindow: ConnectorsSlackRescanWindow.String(), RescanPeriod: ConnectorsSlackRescanPeriod.String(),
				CutoverPurge: &availability.ConnectorCutoverPurgeStatus{State: CutoverPurgeStateDone, Conversations: &zero, CompletedAt: &at},
				Credentials: []availability.ConnectorCredentialStatus{
					{Key: SecretsTokenKeyOther, RequestCounts: []availability.ConnectorRequestCount{
						{Method: fakeslack.MethodAuthTest, Last60Minutes: 2, BusiestMinute: 1},
						{Method: fakeslack.MethodConversationsHistory, Last60Minutes: 9, BusiestMinute: 4},
					}},
					{Key: SecretsTokenKey, RequestCounts: []availability.ConnectorRequestCount{
						{Method: fakeslack.MethodConversationsHistory, Last60Minutes: 7, BusiestMinute: 3},
					}},
				},
				DMListWarning: &availability.ConnectorDMListWarning{BotCount: 2, PosterIDs: []string{
					SlackPosterID(fakeslack.UserDMBotOnlyExcluded), SlackPosterID(fakeslack.UserDMBotRoster),
				}},
			},
		},
	}
}

// TestCheckStatusEquivalence_NamesConnectorFieldPath: the walker names
// the connector block's presence, its length, and each entry's field by
// JSON path (for example "connectors[1].line").
func TestCheckStatusEquivalence_NamesConnectorFieldPath(t *testing.T) {
	c0 := StatusFieldConnectors + "[0]."
	c1 := StatusFieldConnectors + "[1]."
	purge := c1 + ConnectorFieldCutoverPurge
	credentials := StatusFieldConnectors + "[" + ConnectorFieldName + "=" + ConnectorsInstanceWork + "]." + ConnectorFieldCredentials
	counts := credentials + "[" + CredentialFieldKey + "=" + SecretsTokenKeyOther + "]." + CredentialFieldRequestCounts
	at := time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)
	other := at.Add(2 * time.Second)
	near := at.Add(time.Nanosecond)
	// fixturePosterIDs is the fixture's DM-list poster IDs as the
	// diagnostic quotes them.
	// rescanWindow and rescanPeriod are the fixture's rescan settings as
	// the diagnostic quotes them.
	rescanWindow := `"` + ConnectorsSlackRescanWindow.String() + `"`
	rescanPeriod := `"` + ConnectorsSlackRescanPeriod.String() + `"`
	fixturePosterIDs := `["` + SlackPosterID(fakeslack.UserDMBotOnlyExcluded) + `" "` + SlackPosterID(fakeslack.UserDMBotRoster) + `"]`
	cases := []struct {
		name     string
		mutate   func(*availability.Status)
		wantPath string
		wantVals []string
	}{
		{
			name:     "purge absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].CutoverPurge = nil },
			wantPath: purge, wantVals: []string{"present", "nil"},
		},
		{
			name:     "purge state",
			mutate:   func(s *availability.Status) { s.Connectors[1].CutoverPurge.State = CutoverPurgeStateRunning },
			wantPath: purge + "." + CutoverPurgeFieldState, wantVals: []string{`"done"`, `"running"`},
		},
		{
			name:     "purge refusal cleared",
			mutate:   func(s *availability.Status) { s.Connectors[0].CutoverPurge.Note = "" },
			wantPath: c0 + ConnectorFieldCutoverPurge + "." + CutoverPurgeFieldNote,
			wantVals: []string{`"would delete all 7 stored conversations; check the Readers' workspace"`, `""`},
		},
		{
			name:     "purge count absent versus fixed zero",
			mutate:   func(s *availability.Status) { s.Connectors[1].CutoverPurge.Conversations = nil },
			wantPath: purge + "." + CutoverPurgeFieldConversations, wantVals: []string{"present", "nil"},
		},
		{
			name:     "purge count",
			mutate:   func(s *availability.Status) { *s.Connectors[1].CutoverPurge.Conversations = 1 },
			wantPath: purge + "." + CutoverPurgeFieldConversations, wantVals: []string{"0", "1"},
		},
		{
			name:     "purge completion absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].CutoverPurge.CompletedAt = nil },
			wantPath: purge + "." + CutoverPurgeFieldCompletedAt, wantVals: []string{"present", "nil"},
		},
		{
			name:     "purge completion within age tolerance",
			mutate:   func(s *availability.Status) { s.Connectors[1].CutoverPurge.CompletedAt = &near },
			wantPath: purge + "." + CutoverPurgeFieldCompletedAt,
			wantVals: []string{at.Format(time.RFC3339Nano), near.Format(time.RFC3339Nano)},
		},
		{
			name:     "block absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors = nil },
			wantPath: StatusFieldConnectors,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "length",
			mutate:   func(s *availability.Status) { s.Connectors = s.Connectors[:1] },
			wantPath: StatusFieldConnectors + ".length",
			wantVals: []string{"2", "1"},
		},
		{
			name:     "name",
			mutate:   func(s *availability.Status) { s.Connectors[0].Name = ConnectorsInstanceRenamed },
			wantPath: c0 + ConnectorFieldName,
			wantVals: []string{`"` + ConnectorsInstanceHome + `"`, `"` + ConnectorsInstanceRenamed + `"`},
		},
		{
			name:     "state",
			mutate:   func(s *availability.Status) { s.Connectors[1].State = ConnectorStateBackfilling },
			wantPath: c1 + ConnectorFieldState,
			wantVals: []string{`"` + string(ingest.ClassMalformedSource) + `"`, `"` + ConnectorStateBackfilling + `"`},
		},
		{
			name:     "state absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[0].State = "" },
			wantPath: c0 + ConnectorFieldState,
			wantVals: []string{`"` + ConnectorStateOK + `"`, `""`},
		},
		{
			name:     "line",
			mutate:   func(s *availability.Status) { s.Connectors[1].Line = 5 },
			wantPath: c1 + ConnectorFieldLine,
			wantVals: []string{"4", "5"},
		},
		{
			name:     "line absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].Line = 0 },
			wantPath: c1 + ConnectorFieldLine,
			wantVals: []string{"4", "0"},
		},
		{
			name:     "last successful cycle",
			mutate:   func(s *availability.Status) { s.Connectors[0].LastSuccessfulCycleAt = &other },
			wantPath: c0 + ConnectorFieldLastSuccessfulCycleAt,
			wantVals: []string{at.Format(time.RFC3339Nano), other.Format(time.RFC3339Nano)},
		},
		{
			name:     "last successful cycle absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].LastSuccessfulCycleAt = nil },
			wantPath: c1 + ConnectorFieldLastSuccessfulCycleAt,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "rate limited",
			mutate:   func(s *availability.Status) { s.Connectors[1].RateLimited = false },
			wantPath: c1 + ConnectorFieldRateLimited,
			wantVals: []string{"true", "false"},
		},
		{
			name:     "thread horizon",
			mutate:   func(s *availability.Status) { s.Connectors[1].ThreadHorizon = "" },
			wantPath: c1 + ConnectorFieldThreadHorizon,
			wantVals: []string{`"720h0m0s"`, `""`},
		},
		{
			name:     "thread re-read window",
			mutate:   func(s *availability.Status) { s.Connectors[1].ThreadRereadWindow = (time.Hour).String() },
			wantPath: c1 + ConnectorFieldThreadRereadWindow,
			wantVals: []string{`"24h0m0s"`, `"1h0m0s"`},
		},
		{
			name:     "rescan window",
			mutate:   func(s *availability.Status) { s.Connectors[1].RescanWindow = ConnectorsSlackRescanPeriod.String() },
			wantPath: c1 + ConnectorFieldRescanWindow,
			wantVals: []string{rescanWindow, rescanPeriod},
		},
		{
			name:     "rescan window absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].RescanWindow = "" },
			wantPath: c1 + ConnectorFieldRescanWindow,
			wantVals: []string{rescanWindow, `""`},
		},
		{
			name:     "rescan period",
			mutate:   func(s *availability.Status) { s.Connectors[1].RescanPeriod = ConnectorsSlackRescanWindow.String() },
			wantPath: c1 + ConnectorFieldRescanPeriod,
			wantVals: []string{rescanPeriod, rescanWindow},
		},
		{
			name:     "rescan period absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].RescanPeriod = "" },
			wantPath: c1 + ConnectorFieldRescanPeriod,
			wantVals: []string{rescanPeriod, `""`},
		},
		{
			name:     "Credentials absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials = nil },
			wantPath: credentials,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "Credentials length",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials = s.Connectors[1].Credentials[:1] },
			wantPath: credentials + ".length",
			wantVals: []string{"2", "1"},
		},
		{
			name:     "Credential key",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials[0].Key = SecretsUnusedKey },
			wantPath: credentials + "[0]." + CredentialFieldKey,
			wantVals: []string{`"` + SecretsTokenKeyOther + `"`, `"` + SecretsUnusedKey + `"`},
		},
		{
			name:     "Credential order",
			mutate:   func(s *availability.Status) { cs := s.Connectors[1].Credentials; cs[0], cs[1] = cs[1], cs[0] },
			wantPath: credentials + "[0]." + CredentialFieldKey,
			wantVals: []string{`"` + SecretsTokenKeyOther + `"`, `"` + SecretsTokenKey + `"`},
		},
		{
			name:     "request counts absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials[0].RequestCounts = nil },
			wantPath: counts,
			wantVals: []string{"present", "nil"},
		},
		{
			name: "request counts length",
			mutate: func(s *availability.Status) {
				s.Connectors[1].Credentials[0].RequestCounts = s.Connectors[1].Credentials[0].RequestCounts[:1]
			},
			wantPath: counts + ".length",
			wantVals: []string{"2", "1"},
		},
		{
			name: "request count method",
			mutate: func(s *availability.Status) {
				s.Connectors[1].Credentials[0].RequestCounts[0].Method = fakeslack.MethodUsersInfo
			},
			wantPath: counts + "[0]." + RequestCountFieldMethod,
			wantVals: []string{`"` + fakeslack.MethodAuthTest + `"`, `"` + fakeslack.MethodUsersInfo + `"`},
		},
		{
			name:     "requests in the last 60 minutes",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials[0].RequestCounts[1].Last60Minutes = 10 },
			wantPath: counts + "[" + RequestCountFieldMethod + "=" + fakeslack.MethodConversationsHistory + "]." + RequestCountFieldLast60Minutes,
			wantVals: []string{"9", "10"},
		},
		{
			name:     "busiest minute",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials[0].RequestCounts[1].BusiestMinute = 3 },
			wantPath: counts + "[" + RequestCountFieldMethod + "=" + fakeslack.MethodConversationsHistory + "]." + RequestCountFieldBusiestMinute,
			wantVals: []string{"4", "3"},
		},
		{
			name:     "same method on the second Credential",
			mutate:   func(s *availability.Status) { s.Connectors[1].Credentials[1].RequestCounts[0].Last60Minutes = 10 },
			wantPath: credentials + "[" + CredentialFieldKey + "=" + SecretsTokenKey + "]." + CredentialFieldRequestCounts + "[" + RequestCountFieldMethod + "=" + fakeslack.MethodConversationsHistory + "]." + RequestCountFieldLast60Minutes,
			wantVals: []string{"7", "10"},
		},
		{
			name:     "DM-list warning absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].DMListWarning = nil },
			wantPath: c1 + ConnectorFieldDMListWarning,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "DM-list warning bot count",
			mutate:   func(s *availability.Status) { s.Connectors[1].DMListWarning.BotCount = 1 },
			wantPath: c1 + ConnectorFieldDMListWarning + "." + DMListWarningFieldBotCount,
			wantVals: []string{"2", "1"},
		},
		{
			name:     "DM-list warning poster IDs absent on one surface",
			mutate:   func(s *availability.Status) { s.Connectors[1].DMListWarning.PosterIDs = nil },
			wantPath: c1 + ConnectorFieldDMListWarning + "." + DMListWarningFieldPosterIDs,
			wantVals: []string{fixturePosterIDs, "nil"},
		},
		{
			name: "DM-list warning poster ID",
			mutate: func(s *availability.Status) {
				s.Connectors[1].DMListWarning.PosterIDs[1] = SlackPosterID(fakeslack.UserDMBotPublic)
			},
			wantPath: c1 + ConnectorFieldDMListWarning + "." + DMListWarningFieldPosterIDs,
			wantVals: []string{fixturePosterIDs, `["` + SlackPosterID(fakeslack.UserDMBotOnlyExcluded) + `" "` + SlackPosterID(fakeslack.UserDMBotPublic) + `"]`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := connectorStatusFixture()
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
	// An identical block is not a divergence.
	s := connectorStatusFixture()
	if err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: s, StatusSurfaceMCP: cloneStatus(t, s)}); err != nil {
		t.Fatalf("identical connector blocks reported divergent: %v", err)
	}
}

// TestCheckStatusEquivalence_NamesAdminSecretFieldPath: the walker
// reports the admin-secret block present on one surface only, and a
// state that differs, at its JSON path; the same state on both surfaces
// is no divergence, for each of the four states.
func TestCheckStatusEquivalence_NamesAdminSecretFieldPath(t *testing.T) {
	withState := func(state availability.AdminSecretState) availability.Status {
		s := connectorStatusFixture()
		s.AdminSecret = &availability.AdminSecretStatus{State: state}
		return s
	}
	cases := []struct {
		name     string
		mutate   func(*availability.Status)
		wantPath string
		wantVals []string
	}{
		{
			name:     "block absent on one surface",
			mutate:   func(s *availability.Status) { s.AdminSecret = nil },
			wantPath: StatusFieldAdminSecret,
			wantVals: []string{"present", "nil"},
		},
		{
			name:     "state",
			mutate:   func(s *availability.Status) { s.AdminSecret.State = availability.AdminSecretRejected },
			wantPath: StatusFieldAdminSecret + "." + AdminSecretFieldState,
			wantVals: []string{`"` + StatusAdminSecretPresent + `"`, `"` + StatusAdminSecretRejected + `"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := withState(availability.AdminSecretPresent)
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
	for _, state := range StatusAdminSecretStates {
		t.Run("identical "+state, func(t *testing.T) {
			s := withState(availability.AdminSecretState(state))
			if err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: s, StatusSurfaceMCP: cloneStatus(t, s)}); err != nil {
				t.Fatalf("identical admin-secret blocks reported divergent: %v", err)
			}
		})
	}
}
