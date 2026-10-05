package config_test

// Tests: connectors.yaml (SR-3.1, SR-3.2, SR-1.1 name permanence) — its
// path helper, defaults, bounds, validation classes, the one error type
// and its text, and name permanence over an instance-data set.
//
// Every file comes from the testkit connectors builders
// (testkit.Connectors*, or a testkit.ConnectorsSpec rendered by
// Render); this file holds no YAML. Name permanence is driven through
// LoadConnectorsConfig with an instance-data set built from testkit
// constants, so nothing here opens a database.
//
// Covered here:
//   - ConnectorsConfigPath: the documented file name at the state
//     directory root, beside model_config.yaml.
//   - Valid files: absent and empty (no connector configured, every
//     default), zero instances, enabled defaulting to true, every global
//     default, the default budget following a non-default interval,
//     explicit settings, a disabled and a multi-instance file, a jsonl
//     path that does not exist, and the accepted side of every bound
//     (cycle_interval of exactly 1s, a budget 1ns below the interval, a
//     cycle_interval 1ns below 15m).
//   - Invalid files: every testkit invalid variant, plus missing or
//     empty name, kind and path, a non-positive value for each global
//     duration, and the refused side of every bound. Each asserts the
//     typed problem kind, the schema key and line, that the text names
//     the file and the key or line, and that no planted value appears in
//     the text. Every file-level problem kind has at least one row.
//   - Which problem a file with several reports (ParseConnectorsConfig):
//     the highest-precedence kind, then the lowest line, then the lowest
//     column, then the first found; an absent required key placed at
//     its entry's position. The unknown-position (line 0) ordering is
//     not reachable from a parsed file and is not covered.
//   - Name permanence over data for `work`: listed, listed disabled,
//     omitted (renamed), an empty file and a missing file, the guidance
//     text, and that a file problem outranks permanence.
//
// Not covered here: the read-only instance-data probe (internal/store),
// and how serve, the CLI and status act on the error (later Tasks).
// Instance-name syntax is tabled by the internal/ident tests; one
// malformed-name row here proves the loader applies that rule.

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit"
)

// Documented values (SR-3.1, SR-3.2, SR-3.4), pinned here rather than
// read back from the constants under test.
const (
	documentedConnectorsFileName = "connectors.yaml"
	documentedCycleInterval      = 2 * time.Minute
	documentedMinCycleInterval   = time.Second
	documentedPosterRefresh      = 30 * time.Minute
	documentedMembershipMaxAge   = 15 * time.Minute

	// documentedPermanenceGuidance is the stable part of the
	// name-permanence guidance (SR-1.1).
	documentedPermanenceGuidance = "enabled: false"
)

// Schema keys (SR-3.2), for specs that leave a value empty and for the
// expected schema key of a problem.
const (
	keyInstances           = "instances"
	keyName                = "name"
	keyKind                = "kind"
	keyPath                = "path"
	keyCycleInterval       = "cycle_interval"
	keyBackfillBudget      = "backfill_budget"
	keyPosterRefreshPeriod = "poster_refresh_period"
)

// documentedBudget is the documented default backfill_budget: half the
// effective cycle interval.
func documentedBudget(cycle time.Duration) time.Duration { return cycle / 2 }

// entryKey is the schema key of entry i's key, e.g. instances[0].path.
func entryKey(i int, key string) string {
	return fmt.Sprintf("%s[%d].%s", keyInstances, i, key)
}

// connectorsSpecFixture renders spec as a fixture named name.
func connectorsSpecFixture(name string, spec testkit.ConnectorsSpec) testkit.ConnectorsFixture {
	return testkit.ConnectorsFixture{Name: name, Data: spec.Render()}
}

// workEntry is an enabled jsonl entry for testkit.ConnectorsInstanceWork.
func workEntry(path string) testkit.ConnectorsInstanceSpec {
	return testkit.ConnectorsInstanceSpec{Name: testkit.ConnectorsInstanceWork, Kind: config.ConnectorKindJSONL, Path: path}
}

// loadConnectors writes f into a fresh state directory and loads it
// with instanceData. It returns the state directory's connectors.yaml
// path too.
func loadConnectors(t *testing.T, f testkit.ConnectorsFixture, instanceData []string) (string, config.ConnectorsConfig, error) {
	t.Helper()
	stateDir := t.TempDir()
	f.Write(t, stateDir)
	cfg, err := config.LoadConnectorsConfig(stateDir, instanceData)
	return config.ConnectorsConfigPath(stateDir), cfg, err
}

// asConnectorsError fails t unless err is a *config.ConnectorsConfigError.
func asConnectorsError(t *testing.T, err error) *config.ConnectorsConfigError {
	t.Helper()
	var ce *config.ConnectorsConfigError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %v (%T), want *config.ConnectorsConfigError", err, err)
	}
	return ce
}

func TestConnectorsConfigPath(t *testing.T) {
	stateDir := t.TempDir()
	got := config.ConnectorsConfigPath(stateDir)
	if want := filepath.Join(stateDir, documentedConnectorsFileName); got != want {
		t.Errorf("ConnectorsConfigPath = %q, want %q", got, want)
	}
	if got, want := filepath.Dir(got), filepath.Dir(config.ModelConfigPath(stateDir)); got != want {
		t.Errorf("connectors.yaml directory = %q, want model_config.yaml's %q", got, want)
	}
}

func TestConnectorsConfigValid(t *testing.T) {
	// src is a test-owned absolute path that never exists: a missing
	// source is a run-time error, not a config problem.
	src := filepath.Join(t.TempDir(), "absent", "source.jsonl")
	work := config.ConnectorInstanceConfig{Name: testkit.ConnectorsInstanceWork, Kind: config.ConnectorKindJSONL, Enabled: true, Path: src}
	workDisabled := work
	workDisabled.Enabled = false
	defaults := func(c time.Duration) [2]time.Duration { return [2]time.Duration{c, documentedBudget(c)} }

	cases := []struct {
		name          string
		fixture       testkit.ConnectorsFixture
		wantPresent   bool
		wantInstances []config.ConnectorInstanceConfig
		wantEnabled   []string
		// wantCycleBudget is cycle_interval and backfill_budget.
		wantCycleBudget [2]time.Duration
		wantRefresh     time.Duration
	}{
		{
			name:            "absent file configures nothing",
			fixture:         testkit.ConnectorsAbsent(),
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:            "empty file configures nothing",
			fixture:         testkit.ConnectorsEmpty(),
			wantPresent:     true,
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:            "instances key with no entries is zero instances",
			fixture:         connectorsSpecFixture("zero-instances", testkit.ConnectorsSpec{Extra: []testkit.ConnectorsField{{Key: keyInstances}}}),
			wantPresent:     true,
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:            "single instance takes every default",
			fixture:         testkit.ConnectorsSingle(src),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:            "disabled instance is configured but not enabled",
			fixture:         testkit.ConnectorsSingleDisabled(src),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{workDisabled},
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:        "multi instance keeps file order and enabled flags",
			fixture:     testkit.ConnectorsMulti(src, src, src),
			wantPresent: true,
			wantInstances: []config.ConnectorInstanceConfig{
				work,
				{Name: testkit.ConnectorsInstanceHome, Kind: config.ConnectorKindJSONL, Enabled: true, Path: src},
				{Name: testkit.ConnectorsInstanceDisabled, Kind: config.ConnectorKindJSONL, Enabled: false, Path: src},
			},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome},
			wantCycleBudget: defaults(documentedCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name:            "explicit settings are honoured",
			fixture:         testkit.ConnectorsWithSettings(src),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: [2]time.Duration{testkit.ConnectorsCycleInterval, testkit.ConnectorsBackfillBudget},
			wantRefresh:     testkit.ConnectorsPosterRefreshPeriod,
		},
		{
			name:            "default budget follows a non-default interval",
			fixture:         testkit.ConnectorsWithCycleOnly(src),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: defaults(testkit.ConnectorsCycleOnlyInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name: "cycle_interval of exactly the 1s minimum is accepted",
			fixture: connectorsSpecFixture("cycle-at-minimum", testkit.ConnectorsSpec{
				Instances:     []testkit.ConnectorsInstanceSpec{workEntry(src)},
				CycleInterval: documentedMinCycleInterval.String(),
			}),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: defaults(documentedMinCycleInterval),
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name: "backfill_budget just below cycle_interval is accepted",
			fixture: connectorsSpecFixture("budget-just-below-cycle", testkit.ConnectorsSpec{
				Instances:      []testkit.ConnectorsInstanceSpec{workEntry(src)},
				CycleInterval:  testkit.ConnectorsCycleInterval.String(),
				BackfillBudget: (testkit.ConnectorsCycleInterval - time.Nanosecond).String(),
			}),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: [2]time.Duration{testkit.ConnectorsCycleInterval, testkit.ConnectorsCycleInterval - time.Nanosecond},
			wantRefresh:     documentedPosterRefresh,
		},
		{
			name: "cycle_interval just below the 15m membership_max_age is accepted",
			fixture: connectorsSpecFixture("cycle-just-below-membership", testkit.ConnectorsSpec{
				Instances:     []testkit.ConnectorsInstanceSpec{workEntry(src)},
				CycleInterval: (documentedMembershipMaxAge - time.Nanosecond).String(),
			}),
			wantPresent:     true,
			wantInstances:   []config.ConnectorInstanceConfig{work},
			wantEnabled:     []string{testkit.ConnectorsInstanceWork},
			wantCycleBudget: defaults(documentedMembershipMaxAge - time.Nanosecond),
			wantRefresh:     documentedPosterRefresh,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path, cfg, err := loadConnectors(t, tc.fixture, nil)
			if err != nil {
				t.Fatalf("LoadConnectorsConfig: %v", err)
			}
			if cfg.File != path {
				t.Errorf("File = %q, want %q", cfg.File, path)
			}
			if cfg.Present != tc.wantPresent {
				t.Errorf("Present = %v, want %v", cfg.Present, tc.wantPresent)
			}
			if len(cfg.Instances) != len(tc.wantInstances) || (len(tc.wantInstances) > 0 && !reflect.DeepEqual(cfg.Instances, tc.wantInstances)) {
				t.Errorf("Instances = %+v, want %+v", cfg.Instances, tc.wantInstances)
			}
			if got := cfg.Configured(); got != (len(tc.wantInstances) > 0) {
				t.Errorf("Configured() = %v, want %v", got, len(tc.wantInstances) > 0)
			}
			var enabled []string
			for _, in := range cfg.Enabled() {
				enabled = append(enabled, in.Name)
			}
			if !reflect.DeepEqual(enabled, tc.wantEnabled) {
				t.Errorf("Enabled() names = %v, want %v", enabled, tc.wantEnabled)
			}
			if got := [2]time.Duration{cfg.CycleInterval, cfg.BackfillBudget}; got != tc.wantCycleBudget {
				t.Errorf("cycle_interval, backfill_budget = %v, want %v", got, tc.wantCycleBudget)
			}
			if cfg.PosterRefreshPeriod != tc.wantRefresh {
				t.Errorf("poster_refresh_period = %v, want %v", cfg.PosterRefreshPeriod, tc.wantRefresh)
			}
		})
	}
}

// connectorsInvalidCases is every testkit invalid variant plus the
// spec-built rows the variants do not cover: missing or empty required
// keys, a non-positive value for the other global durations, and the
// refused side of every bound. Spec-built rows plant the testkit source
// path (and a planted duration where one applies).
func connectorsInvalidCases() []testkit.ConnectorsFixture {
	src := testkit.ConnectorsPlantSourcePath
	jsonl := config.ConnectorKindJSONL
	work := testkit.ConnectorsInstanceWork
	empty := func(key string) []testkit.ConnectorsField { return []testkit.ConnectorsField{{Key: key}} }
	one := func(in testkit.ConnectorsInstanceSpec) []testkit.ConnectorsInstanceSpec {
		return []testkit.ConnectorsInstanceSpec{in}
	}
	invalid := func(name string, problem config.ConnectorsConfigProblem, key string, spec testkit.ConnectorsSpec, planted ...string) testkit.ConnectorsFixture {
		return testkit.ConnectorsFixture{Name: name, Data: spec.Render(), Problem: problem, Key: key, Planted: planted}
	}
	cycle := testkit.ConnectorsCycleInterval.String()

	return append(testkit.AllConnectorsInvalidFixtures(),
		invalid("missing-name", config.ConnectorsConfigRequiredKeyMissing, entryKey(0, keyName),
			testkit.ConnectorsSpec{Instances: one(testkit.ConnectorsInstanceSpec{Kind: jsonl, Path: src})}, src),
		invalid("empty-name", config.ConnectorsConfigRequiredKeyMissing, entryKey(0, keyName),
			testkit.ConnectorsSpec{Instances: one(testkit.ConnectorsInstanceSpec{Kind: jsonl, Path: src, Extra: empty(keyName)})}, src),
		invalid("missing-kind", config.ConnectorsConfigRequiredKeyMissing, entryKey(0, keyKind),
			testkit.ConnectorsSpec{Instances: one(testkit.ConnectorsInstanceSpec{Name: work, Path: src})}, src),
		invalid("empty-kind", config.ConnectorsConfigRequiredKeyMissing, entryKey(0, keyKind),
			testkit.ConnectorsSpec{Instances: one(testkit.ConnectorsInstanceSpec{Name: work, Path: src, Extra: empty(keyKind)})}, src),
		invalid("empty-path", config.ConnectorsConfigRequiredKeyMissing, entryKey(0, keyPath),
			testkit.ConnectorsSpec{Instances: one(testkit.ConnectorsInstanceSpec{Name: work, Kind: jsonl, Extra: empty(keyPath)})}),
		invalid("non-positive-cycle-interval", config.ConnectorsConfigNonPositiveDuration, keyCycleInterval,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), CycleInterval: testkit.ConnectorsPlantNonPositiveDuration},
			testkit.ConnectorsPlantNonPositiveDuration, src),
		invalid("non-positive-poster-refresh-period", config.ConnectorsConfigNonPositiveDuration, keyPosterRefreshPeriod,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), PosterRefreshPeriod: testkit.ConnectorsPlantNonPositiveDuration},
			testkit.ConnectorsPlantNonPositiveDuration, src),
		invalid("zero-backfill-budget", config.ConnectorsConfigNonPositiveDuration, keyBackfillBudget,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), BackfillBudget: time.Duration(0).String()}, src),
		invalid("cycle-just-below-minimum", config.ConnectorsConfigCycleBelowMinimum, keyCycleInterval,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), CycleInterval: (documentedMinCycleInterval - time.Nanosecond).String()}, src),
		invalid("budget-equal-to-cycle", config.ConnectorsConfigBudgetNotBelowCycle, keyBackfillBudget,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), CycleInterval: cycle, BackfillBudget: cycle}, src),
		invalid("budget-equal-to-default-cycle", config.ConnectorsConfigBudgetNotBelowCycle, keyBackfillBudget,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), BackfillBudget: documentedCycleInterval.String()}, src),
		invalid("cycle-equal-to-membership-max-age", config.ConnectorsConfigCycleNotBelowMembershipMaxAge, keyCycleInterval,
			testkit.ConnectorsSpec{Instances: one(workEntry(src)), CycleInterval: documentedMembershipMaxAge.String()}, src),
	)
}

// connectorsLineMarkers names, per invalid case, a string on the line
// the problem must be reported at: the last line of the file holding
// it. "" means no line applies (an unreadable file). A case missing
// here fails, so a new variant must state its line.
var connectorsLineMarkers = map[string]string{
	"unreadable":                         "",
	"unparsable":                         testkit.ConnectorsPlantUnterminated,
	"unknown-key":                        testkit.ConnectorsPlantRootKey,
	"unknown-instance-key":               testkit.ConnectorsPlantInstanceKey,
	"wrong-type":                         testkit.ConnectorsPlantNotBool,
	"empty-value":                        keyPosterRefreshPeriod,
	"required-key-missing":               testkit.ConnectorsPlantNoPathName, // the entry's first line
	"unknown-kind":                       testkit.ConnectorsPlantUnknownKind,
	"slack-kind":                         ident.ReservedInstanceName, // the kind line, after the name
	"relative-path":                      testkit.ConnectorsPlantRelativePath,
	"malformed-name":                     testkit.ConnectorsPlantMalformedName,
	"reserved-name":                      ident.ReservedInstanceName,
	"duplicate-name":                     testkit.ConnectorsPlantDuplicateName, // the second entry's name
	"malformed-duration":                 testkit.ConnectorsPlantMalformedDuration,
	"non-positive-duration":              testkit.ConnectorsPlantNonPositiveDuration,
	"cycle-below-minimum":                testkit.ConnectorsPlantCycleBelowMinimum,
	"budget-not-below-cycle":             testkit.ConnectorsPlantBudgetOverCycle,
	"cycle-not-below-membership-max-age": testkit.ConnectorsPlantCycleOverMembership,
	"missing-name":                       "- ", // the entry's first line
	"empty-name":                         keyName + ":",
	"missing-kind":                       "- ",
	"empty-kind":                         keyKind + ":",
	"empty-path":                         keyPath + ":",
	"non-positive-cycle-interval":        keyCycleInterval,
	"non-positive-poster-refresh-period": keyPosterRefreshPeriod,
	"zero-backfill-budget":               keyBackfillBudget,
	"cycle-just-below-minimum":           keyCycleInterval,
	"budget-equal-to-cycle":              keyBackfillBudget,
	"budget-equal-to-default-cycle":      keyBackfillBudget,
	"cycle-equal-to-membership-max-age":  keyCycleInterval,
}

// lastLineContaining returns the 1-based number of the last line of
// data holding marker, or 0 when none does.
func lastLineContaining(data []byte, marker string) int {
	n := 0
	for i, l := range strings.Split(string(data), "\n") {
		if strings.Contains(l, marker) {
			n = i + 1
		}
	}
	return n
}

func TestConnectorsConfigInvalid(t *testing.T) {
	covered := map[config.ConnectorsConfigProblem]bool{}
	for _, f := range connectorsInvalidCases() {
		covered[f.Problem] = true
		t.Run(f.Name, func(t *testing.T) {
			marker, ok := connectorsLineMarkers[f.Name]
			if !ok {
				t.Fatalf("no line marker for case %q", f.Name)
			}
			wantLine := 0
			if marker != "" {
				if wantLine = lastLineContaining(f.Data, marker); wantLine == 0 {
					t.Fatalf("line marker %q not in the file", marker)
				}
			}

			path, cfg, err := loadConnectors(t, f, nil)
			if err == nil {
				t.Fatalf("LoadConnectorsConfig accepted the file: %+v", cfg)
			}
			ce := asConnectorsError(t, err)
			if ce.Problem != f.Problem {
				t.Errorf("Problem = %v, want %v", ce.Problem, f.Problem)
			}
			if ce.Path != path {
				t.Errorf("Path = %q, want %q", ce.Path, path)
			}
			if ce.Key != f.Key {
				t.Errorf("Key = %q, want %q", ce.Key, f.Key)
			}
			if ce.Line != wantLine {
				t.Errorf("Line = %d, want %d (the line holding %q)", ce.Line, wantLine, marker)
			}
			if ce.Instance != "" {
				t.Errorf("Instance = %q, want empty for a file problem", ce.Instance)
			}

			msg := err.Error()
			if msg != config.FormatConnectorsConfigError(ce) {
				t.Errorf("Error() = %q, want the formatter's %q", msg, config.FormatConnectorsConfigError(ce))
			}
			for _, want := range []string{strconv.Quote(path), f.Problem.String()} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q does not contain %q", msg, want)
				}
			}
			if f.Key != "" && !strings.Contains(msg, "key "+f.Key) {
				t.Errorf("error %q does not name key %q", msg, f.Key)
			}
			if wantLine > 0 && !strings.Contains(msg, fmt.Sprintf("line %d", wantLine)) {
				t.Errorf("error %q does not name line %d", msg, wantLine)
			}
			if f.Key == "" && wantLine == 0 && f.Problem != config.ConnectorsConfigFileUnreadable {
				t.Errorf("error %q names neither a key nor a line", msg)
			}
			if strings.Contains(msg, documentedPermanenceGuidance) {
				t.Errorf("error %q carries the name-permanence guidance on a file problem", msg)
			}
			for _, p := range f.Planted {
				if strings.Contains(msg, p) {
					t.Errorf("error %q echoes planted value %q", msg, p)
				}
			}
		})
	}

	// Every file-level kind has a named failing case; the two
	// name-permanence kinds are states, covered below.
	for _, p := range config.ConnectorsConfigProblems() {
		if p == config.ConnectorsConfigMissingWithInstanceData || p == config.ConnectorsConfigInstanceOmitted {
			continue
		}
		if !covered[p] {
			t.Errorf("problem kind %v (%s) has no invalid case", p, p.Code())
		}
	}
}

// TestConnectorsConfigFindingOrder pins which problem a file with
// several reports. The walk records an absent required key after the
// rest of its entry, so walk order alone would report the wrong one in
// the different-line and different-column rows.
func TestConnectorsConfigFindingOrder(t *testing.T) {
	const path = "/state/connectors.yaml"
	src := testkit.ConnectorsPlantSourcePath
	jsonl := config.ConnectorKindJSONL
	enabled := true
	// emptyQuoted is key: "" (present, empty).
	emptyQuoted := func(key string) []testkit.ConnectorsField {
		return []testkit.ConnectorsField{{Key: key, Value: strconv.Quote("")}}
	}
	entries := func(in ...testkit.ConnectorsInstanceSpec) []testkit.ConnectorsInstanceSpec { return in }

	cases := []struct {
		name        string
		spec        testkit.ConnectorsSpec
		wantProblem config.ConnectorsConfigProblem
		wantKey     string
		// lineMarker is on the line to report: the last line holding it.
		lineMarker string
	}{
		{
			name: "earlier line wins: absent name at the entry before a later empty kind",
			spec: testkit.ConnectorsSpec{Instances: entries(
				testkit.ConnectorsInstanceSpec{Enabled: &enabled, Extra: emptyQuoted(keyKind)})},
			wantProblem: config.ConnectorsConfigRequiredKeyMissing,
			wantKey:     entryKey(0, keyName),
			lineMarker:  "- ",
		},
		{
			name: "same line, earlier column wins: absent name at a flow entry's start before its empty kind",
			spec: testkit.ConnectorsSpec{Instances: entries(
				testkit.ConnectorsInstanceSpec{Enabled: &enabled, Extra: emptyQuoted(keyKind), Flow: true})},
			wantProblem: config.ConnectorsConfigRequiredKeyMissing,
			wantKey:     entryKey(0, keyName),
			lineMarker:  "- ",
		},
		{
			name: "same position, first found wins: empty kind on the entry's first line over the absent name",
			spec: testkit.ConnectorsSpec{Instances: entries(
				testkit.ConnectorsInstanceSpec{Extra: emptyQuoted(keyKind)})},
			wantProblem: config.ConnectorsConfigRequiredKeyMissing,
			wantKey:     entryKey(0, keyKind),
			lineMarker:  "- ",
		},
		{
			name: "earlier entry wins: absent path in entry 0 before an empty name in entry 1",
			spec: testkit.ConnectorsSpec{Instances: entries(
				testkit.ConnectorsInstanceSpec{Name: testkit.ConnectorsInstanceWork, Kind: jsonl},
				testkit.ConnectorsInstanceSpec{Kind: jsonl, Path: src, Extra: emptyQuoted(keyName)})},
			wantProblem: config.ConnectorsConfigRequiredKeyMissing,
			wantKey:     entryKey(0, keyPath),
			lineMarker:  strconv.Quote(testkit.ConnectorsInstanceWork), // entry 0's first line
		},
		{
			name: "precedence beats position: a later unknown key over an earlier empty name",
			spec: testkit.ConnectorsSpec{
				Instances: entries(testkit.ConnectorsInstanceSpec{Kind: jsonl, Path: src, Extra: emptyQuoted(keyName)}),
				Extra:     []testkit.ConnectorsField{{Key: testkit.ConnectorsPlantRootKey, Value: testkit.ConnectorsPlantRootValue}},
			},
			wantProblem: config.ConnectorsConfigUnknownKey,
			wantKey:     "",
			lineMarker:  testkit.ConnectorsPlantRootKey,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.spec.Render()
			wantLine := lastLineContaining(data, tc.lineMarker)
			if wantLine == 0 {
				t.Fatalf("line marker %q not in the file", tc.lineMarker)
			}
			cfg, err := config.ParseConnectorsConfig(path, data)
			if err == nil {
				t.Fatalf("ParseConnectorsConfig accepted the file: %+v", cfg)
			}
			ce := asConnectorsError(t, err)
			if ce.Problem != tc.wantProblem || ce.Key != tc.wantKey || ce.Line != wantLine {
				t.Errorf("error = {Problem %v, Key %q, Line %d}, want {%v, %q, %d}",
					ce.Problem, ce.Key, ce.Line, tc.wantProblem, tc.wantKey, wantLine)
			}
		})
	}
}

func TestConnectorsConfigNamePermanence(t *testing.T) {
	src := filepath.Join(t.TempDir(), "source.jsonl")
	work := testkit.ConnectorsInstanceWork
	home := testkit.ConnectorsInstanceHome

	cases := []struct {
		name         string
		fixture      testkit.ConnectorsFixture
		instanceData []string
		wantProblem  config.ConnectorsConfigProblem // zero: valid
		wantInstance string
		// planted must not appear in the error.
		planted []string
	}{
		{name: "file lists the instance", fixture: testkit.ConnectorsSingle(src), instanceData: []string{work}},
		{name: "file lists the instance disabled", fixture: testkit.ConnectorsSingleDisabled(src), instanceData: []string{work}},
		{name: "file lists every instance", fixture: testkit.ConnectorsMulti(src, src, src), instanceData: []string{home, work, work}},
		{name: "no instance data, file absent", fixture: testkit.ConnectorsAbsent(), instanceData: []string{}},
		{
			name: "file omits the instance (renamed)", fixture: testkit.ConnectorsRenamed(src), instanceData: []string{work},
			wantProblem: config.ConnectorsConfigInstanceOmitted, wantInstance: work,
			planted: []string{testkit.ConnectorsInstanceRenamed, src},
		},
		{
			name: "empty file omits the instance", fixture: testkit.ConnectorsEmpty(), instanceData: []string{work},
			wantProblem: config.ConnectorsConfigInstanceOmitted, wantInstance: work,
		},
		{
			name: "first omitted instance is named bytewise", fixture: testkit.ConnectorsRenamed(src), instanceData: []string{work, home},
			wantProblem: config.ConnectorsConfigInstanceOmitted, wantInstance: home,
			planted: []string{testkit.ConnectorsInstanceRenamed, src},
		},
		{
			name: "file missing over instance data", fixture: testkit.ConnectorsAbsent(), instanceData: []string{work},
			wantProblem: config.ConnectorsConfigMissingWithInstanceData, wantInstance: work,
		},
		{
			name: "file problem outranks permanence", fixture: testkit.ConnectorsInvalidMalformedDuration(), instanceData: []string{work},
			wantProblem: config.ConnectorsConfigMalformedDuration,
			planted:     testkit.ConnectorsInvalidMalformedDuration().Planted,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path, cfg, err := loadConnectors(t, tc.fixture, tc.instanceData)
			if tc.wantProblem == 0 {
				if err != nil {
					t.Fatalf("LoadConnectorsConfig: %v", err)
				}
				if tc.fixture.Absent == cfg.Present {
					t.Errorf("Present = %v for fixture %q", cfg.Present, tc.fixture.Name)
				}
				return
			}
			if err == nil {
				t.Fatalf("LoadConnectorsConfig accepted the state: %+v", cfg)
			}
			ce := asConnectorsError(t, err)
			if ce.Problem != tc.wantProblem || ce.Path != path || ce.Instance != tc.wantInstance {
				t.Errorf("error = {Problem %v, Path %q, Instance %q}, want {%v, %q, %q}",
					ce.Problem, ce.Path, ce.Instance, tc.wantProblem, path, tc.wantInstance)
			}
			msg := err.Error()
			if !strings.Contains(msg, strconv.Quote(path)) {
				t.Errorf("error %q does not name the file", msg)
			}
			permanence := tc.wantInstance != ""
			if got := strings.Contains(msg, documentedPermanenceGuidance); got != permanence {
				t.Errorf("error %q: carries the %q guidance = %v, want %v", msg, documentedPermanenceGuidance, got, permanence)
			}
			if permanence && !strings.Contains(msg, strconv.Quote(tc.wantInstance)) {
				t.Errorf("error %q does not name instance %q", msg, tc.wantInstance)
			}
			for _, p := range tc.planted {
				if strings.Contains(msg, p) {
					t.Errorf("error %q echoes file value %q", msg, p)
				}
			}
		})
	}
}
