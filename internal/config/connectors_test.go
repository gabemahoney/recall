package config_test

// Tests: connectors.yaml (including name permanence) — its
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
//     (cycle_interval of exactly 1s, a budget 1ns below the interval).
//   - Invalid files: every testkit invalid variant, plus missing or
//     empty name, kind and path, a non-positive value for each global
//     duration, and the refused side of every bound. Each asserts the
//     typed problem kind, the schema key and line, that the text names
//     the file and the key or line, and that no planted value appears in
//     the text. Every file-level problem kind has at least one row.
//   - Slack Readers: ordered valid keys, detached CredentialNames,
//     required lists, entry types/grammar, admin exclusion, duplicates
//     and cross-instance sharing (disabled/otherwise-invalid entries too).
//     Removed selectors report fixed guidance without exposing values;
//     kind-specific keys remain unjudged when kind is missing or unknown.
//     Thread horizon and reread defaults and bounds remain unchanged.
//   - The slack rescan keys (rescan_window,
//     rescan_period), valid: neither given (exactly 7 days and 15
//     minutes), each alone (the other keeps its default), both, and a
//     window past the horizon with a period past the window (no
//     cross-key rule). Invalid: a malformed, zero, negative, empty or
//     non-scalar value of each key, a zero period beside a valid
//     window, and each key on a jsonl entry, an unknown key there.
//   - Which problem a file with several reports (ParseConnectorsConfig):
//     the highest-precedence kind, then the lowest line, then the lowest
//     column, then the first found; an absent required key placed at
//     its entry's position; the slack kinds' precedence over position
//     and the reread cross-check after the budget check. The
//     unknown-position (line 0) ordering is not reachable from a parsed
//     file and is not covered.
//   - Name permanence over data for `work`: listed, listed disabled,
//     omitted (renamed), an empty file and a missing file, the guidance
//     text, and that a file problem outranks permanence.
//
// Not covered here: the read-only instance-data probe (internal/store),
// and how serve, the CLI and status act on the error (later).
// Instance-name syntax is tabled by the internal/ident tests; one
// malformed-name row here proves the loader applies that rule.

import (
	"encoding/json"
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

// Documented values, pinned here rather than
// read back from the constants under test.
const (
	documentedConnectorsFileName = "connectors.yaml"
	documentedCycleInterval      = 2 * time.Minute
	documentedMinCycleInterval   = time.Second
	documentedPosterRefresh      = 30 * time.Minute
	documentedSlackThreadHorizon = 30 * 24 * time.Hour
	documentedSlackRescanWindow  = 7 * 24 * time.Hour
	documentedSlackRescanPeriod  = 15 * time.Minute

	// documentedPermanenceGuidance is the stable part of the
	// name-permanence guidance.
	documentedPermanenceGuidance = "enabled: false"
	documentedRemovedGuidance    = "use readers: conversations follow the readers' membership"
)

// Schema keys, for specs that leave a value empty and for the
// expected schema key of a problem.
const (
	keyInstances           = "instances"
	keyName                = "name"
	keyKind                = "kind"
	keyPath                = "path"
	keyCycleInterval       = "cycle_interval"
	keyBackfillBudget      = "backfill_budget"
	keyPosterRefreshPeriod = "poster_refresh_period"

	keyReaders            = "readers"
	keyChannels           = "channels"
	keyTokenKey           = "token_key"
	keyThreadHorizon      = "thread_horizon"
	keyThreadRereadWindow = "thread_reread_window"
	keyRescanWindow       = "rescan_window"
	keyRescanPeriod       = "rescan_period"
	keyDMInclude          = "dm_include"
	keyDMBotsAdd          = "dm_bots_add"
	keyDMBotsOnly         = "dm_bots_only"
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

// slackEntry is a valid Slack entry with a key unique to its instance.
func slackEntry(name string) testkit.SlackInstanceSpec {
	key := testkit.SecretsTokenKey
	if name == testkit.ConnectorsInstanceHome {
		key = testkit.SecretsTokenKeyOther
	}
	return testkit.SlackInstanceSpec{Name: name, Readers: []string{key}}
}

// quotedField is key: "value".
func quotedField(key, value string) testkit.ConnectorsField {
	return testkit.ConnectorsField{Key: key, Value: strconv.Quote(value)}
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

// TestConnectorsConfigSlackValid pins the slack entries that load and
// the settings they decode to, with every default filled in. The
// global settings are the generic rows' concern (TestConnectorsConfigValid).
func TestConnectorsConfigSlackValid(t *testing.T) {
	work := testkit.ConnectorsInstanceWork
	horizon := testkit.ConnectorsSlackThreadHorizon
	// Default windows are pinned independently of the production constants.
	settings := func(edit func(*config.SlackInstanceConfig)) *config.SlackInstanceConfig {
		s := config.SlackInstanceConfig{
			Readers:            []string{testkit.SecretsTokenKey},
			ThreadHorizon:      documentedSlackThreadHorizon,
			ThreadRereadWindow: documentedSlackThreadHorizon,
			RescanWindow:       documentedSlackRescanWindow,
			RescanPeriod:       documentedSlackRescanPeriod,
		}
		if edit != nil {
			edit(&s)
		}
		return &s
	}
	slackWork := func(s *config.SlackInstanceConfig) config.ConnectorInstanceConfig {
		return config.ConnectorInstanceConfig{Name: work, Kind: config.ConnectorKindSlack, Enabled: true, Slack: s}
	}
	withReaders := func(keys ...string) func(*config.SlackInstanceConfig) {
		return func(s *config.SlackInstanceConfig) { s.Readers = keys }
	}
	// withRescan sets the decoded rescan window and period.
	withRescan := func(window, period time.Duration) func(*config.SlackInstanceConfig) {
		return func(s *config.SlackInstanceConfig) { s.RescanWindow, s.RescanPeriod = window, period }
	}
	rescanWindow, rescanPeriod := testkit.ConnectorsSlackRescanWindow, testkit.ConnectorsSlackRescanPeriod
	src := filepath.Join(t.TempDir(), "source.jsonl")

	cases := []struct {
		name          string
		fixture       testkit.ConnectorsFixture
		wantInstances []config.ConnectorInstanceConfig
		wantEnabled   []string
		wantCycle     time.Duration
	}{
		{
			name:          "minimal Reader instance keeps every window default",
			fixture:       testkit.ConnectorsSlack(),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(nil))},
		},
		{
			name:          "rescan_window alone is kept and rescan_period stays at its default",
			fixture:       testkit.ConnectorsSlack(testkit.SlackRescanWindow(rescanWindow)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withRescan(rescanWindow, documentedSlackRescanPeriod)))},
		},
		{
			name:          "rescan_period alone is kept and rescan_window stays at its default",
			fixture:       testkit.ConnectorsSlack(testkit.SlackRescanPeriod(rescanPeriod)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withRescan(documentedSlackRescanWindow, rescanPeriod)))},
		},
		{
			name:          "both rescan keys are kept",
			fixture:       testkit.ConnectorsSlack(testkit.SlackRescan(rescanWindow, rescanPeriod)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withRescan(rescanWindow, rescanPeriod)))},
		},
		{
			// No cross-key rule binds the rescan keys: a window past the
			// thread horizon and a period longer than the window load.
			name: "rescan_window past the horizon and rescan_period past the window are accepted",
			fixture: testkit.ConnectorsSlack(testkit.SlackThreadHorizon(horizon),
				testkit.SlackRescan(horizon+time.Nanosecond, horizon+2*time.Nanosecond)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(func(s *config.SlackInstanceConfig) {
				s.ThreadHorizon, s.ThreadRereadWindow = horizon, horizon
				s.RescanWindow, s.RescanPeriod = horizon+time.Nanosecond, horizon+2*time.Nanosecond
			}))},
		},
		{
			name:    "D shorter than the horizon is kept",
			fixture: testkit.ConnectorsSlack(testkit.SlackThreadRereadWindow(testkit.ConnectorsSlackRereadWindow)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(func(s *config.SlackInstanceConfig) {
				s.ThreadRereadWindow = testkit.ConnectorsSlackRereadWindow
			}))},
		},
		{
			name:    "D equal to an explicit horizon is accepted",
			fixture: testkit.ConnectorsSlack(testkit.SlackThreadHorizon(horizon), testkit.SlackThreadRereadWindow(horizon)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(func(s *config.SlackInstanceConfig) {
				s.ThreadHorizon, s.ThreadRereadWindow = horizon, horizon
			}))},
		},
		{
			name:          "D equal to the default horizon with the horizon omitted is accepted",
			fixture:       testkit.ConnectorsSlack(testkit.SlackThreadRereadWindow(documentedSlackThreadHorizon)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(nil))},
		},
		{
			name:    "a non-default horizon with D omitted: D follows it",
			fixture: testkit.ConnectorsSlack(testkit.SlackThreadHorizon(horizon)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(func(s *config.SlackInstanceConfig) {
				s.ThreadHorizon, s.ThreadRereadWindow = horizon, horizon
			}))},
		},
		{
			name:          "Readers preserve configuration order",
			fixture:       testkit.ConnectorsSlack(testkit.SlackReaders(testkit.SecretsTokenKeyOther, testkit.SecretsTokenKey)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withReaders(testkit.SecretsTokenKeyOther, testkit.SecretsTokenKey)))},
		},
		{
			name:          "Reader instance retains the explicit cycle and derived budget",
			fixture:       testkit.ConnectorsSlack(testkit.SlackCycleInterval(testkit.ConnectorsCycleOnlyInterval)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(nil))},
			wantCycle:     testkit.ConnectorsCycleOnlyInterval,
		},
		{
			name: "separate instances keep their own Reader keys including disabled entries",
			fixture: testkit.ConnectorsSlackInstances(slackEntry(work), testkit.SlackInstanceSpec{
				Name: testkit.ConnectorsInstanceHome, Readers: []string{testkit.SecretsTokenKeyOther}, Disabled: true,
			}),
			wantInstances: []config.ConnectorInstanceConfig{
				slackWork(settings(nil)),
				{Name: testkit.ConnectorsInstanceHome, Kind: config.ConnectorKindSlack, Slack: settings(withReaders(testkit.SecretsTokenKeyOther))},
			},
		},
		{
			name:    "a disabled instance is configured but not enabled",
			fixture: testkit.ConnectorsSlack(testkit.SlackDisabled()),
			wantInstances: func() []config.ConnectorInstanceConfig {
				in := slackWork(settings(nil))
				in.Enabled = false
				return []config.ConnectorInstanceConfig{in}
			}(),
		},
		{
			name:          "Reader keys may start with '_' and hold digits",
			fixture:       testkit.ConnectorsSlack(testkit.SlackReaders("_" + testkit.SecretsTokenKey + "9")),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withReaders("_" + testkit.SecretsTokenKey + "9")))},
		},
		{
			name:          "Reader key extending the admin key name is a different key",
			fixture:       testkit.ConnectorsSlack(testkit.SlackReaders(config.AdminSecretKey + "_2")),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withReaders(config.AdminSecretKey + "_2")))},
		},
		{
			name:          "Reader key equal to the admin key name in another case is a different key",
			fixture:       testkit.ConnectorsSlack(testkit.SlackReaders(strings.ToUpper(config.AdminSecretKey))),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withReaders(strings.ToUpper(config.AdminSecretKey))))},
		},
		{
			name: "a slack entry beside a jsonl entry: only the slack one has slack settings",
			fixture: connectorsSpecFixture("slack-and-jsonl", testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{
				{Name: testkit.ConnectorsInstanceHome, Kind: config.ConnectorKindJSONL, Path: src},
				slackEntry(work).Entry(),
			}}),
			wantInstances: []config.ConnectorInstanceConfig{
				{Name: testkit.ConnectorsInstanceHome, Kind: config.ConnectorKindJSONL, Enabled: true, Path: src},
				slackWork(settings(nil)),
			},
			wantEnabled: []string{testkit.ConnectorsInstanceHome, work},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, cfg, err := loadConnectors(t, tc.fixture, nil)
			if err != nil {
				t.Fatalf("LoadConnectorsConfig: %v", err)
			}
			if !reflect.DeepEqual(cfg.Instances, tc.wantInstances) {
				t.Fatalf("Instances = %s, want %s", describeInstances(cfg.Instances), describeInstances(tc.wantInstances))
			}
			cycle := tc.wantCycle
			if cycle == 0 {
				cycle = documentedCycleInterval
			}
			if cfg.CycleInterval != cycle || cfg.BackfillBudget != documentedBudget(cycle) || cfg.PosterRefreshPeriod != documentedPosterRefresh {
				t.Error("Slack Readers changed the effective cycle, budget or poster-refresh defaults")
			}
			for i, in := range tc.wantInstances {
				var want []string
				if in.Slack != nil {
					want = in.Slack.Readers
				}
				got := cfg.Instances[i].CredentialNames()
				if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
					t.Errorf("%s: CredentialNames() = %v, want %v", in.Name, got, want)
				}
				if len(got) > 0 {
					got[0] = "changed_by_caller"
					if !reflect.DeepEqual(cfg.Instances[i].Slack.Readers, want) || !reflect.DeepEqual(cfg.Instances[i].CredentialNames(), want) {
						t.Error("CredentialNames exposes a mutable alias to Readers")
					}
				}
			}
			wantEnabled := tc.wantEnabled
			if wantEnabled == nil && tc.wantInstances[0].Enabled {
				wantEnabled = []string{work}
			}
			var enabled []string
			for _, in := range cfg.Enabled() {
				enabled = append(enabled, in.Name)
			}
			if !reflect.DeepEqual(enabled, wantEnabled) {
				t.Errorf("Enabled() names = %v, want %v", enabled, wantEnabled)
			}
		})
	}
}

// describeInstances renders instances with their slack settings shown
// (%+v alone prints the pointer).
func describeInstances(ins []config.ConnectorInstanceConfig) string {
	parts := make([]string, len(ins))
	for i, in := range ins {
		parts[i] = fmt.Sprintf("%+v", in)
		if in.Slack != nil {
			parts[i] += fmt.Sprintf(" slack=%#v", *in.Slack)
		}
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// Removed values are never decoded, whatever their shape. The only value
// allowed out is the fixed replacement guidance; even error structs are safe.
func TestConnectorsConfigRemovedSlackKeys(t *testing.T) {
	secret := testkit.NewSlackBotToken(t)
	quoted := strconv.Quote(secret.Reveal())
	for _, key := range []string{keyChannels, keyTokenKey, keyDMInclude, keyDMBotsAdd, keyDMBotsOnly} {
		for _, value := range []struct{ name, raw string }{
			{"scalar", quoted}, {"list", "[" + quoted + "]"},
			{"map", "{" + quoted + ": " + quoted + "}"}, {"null", "null"},
		} {
			t.Run(key+"/"+value.name, func(t *testing.T) {
				f := testkit.ConnectorsInvalidSlackRemovedKey(key, value.raw, config.ConnectorKindSlack)
				path, _, err := loadConnectors(t, f, nil)
				if err == nil {
					t.Fatal("removed Slack key was accepted")
				}
				assertConnectorErrorSecrets(t, err, secret)
				ce := asConnectorsError(t, err)
				line := lastLineContaining(f.Data, key+":")
				if ce.Problem != config.ConnectorsConfigRemovedKey || ce.Problem.Code() != "removed_key" || ce.Key != entryKey(0, key) || ce.Line != line || ce.Instance != "" {
					t.Fatalf("removed-key refusal has wrong kind or location: %+v", ce)
				}
				want := fmt.Sprintf("connectors config %q invalid: removed key (key %s, line %d); %s", path, entryKey(0, key), line, documentedRemovedGuidance)
				if err.Error() != want {
					t.Fatalf("removed-key refusal = %q, want %q", err.Error(), want)
				}
			})
		}
	}
}

// These keys belong only to Slack. Unknown/missing kinds defer judgment,
// and JSONL reports only the enclosing schema location, never the key value.
func TestConnectorsConfigSlackKeysOnOtherKinds(t *testing.T) {
	for _, key := range []string{keyReaders, keyChannels, keyTokenKey, keyDMInclude, keyDMBotsAdd, keyDMBotsOnly} {
		t.Run(key, func(t *testing.T) {
			f := testkit.ConnectorsInvalidSlackRemovedKey(key, strconv.Quote(testkit.ConnectorsPlantSlackTokenKey), config.ConnectorKindJSONL)
			_, _, err := loadConnectors(t, f, nil)
			ce := asConnectorsError(t, err)
			if ce.Problem != config.ConnectorsConfigUnknownKey || ce.Key != "instances[0]" || ce.Line != lastLineContaining(f.Data, key+":") {
				t.Fatalf("JSONL Slack-key refusal = %+v", ce)
			}
			for _, planted := range []string{key, testkit.ConnectorsPlantSlackTokenKey, testkit.ConnectorsPlantSourcePath} {
				// The test-owned path may contain the subtest name.
				if strings.Contains(strings.ReplaceAll(err.Error(), strconv.Quote(ce.Path), ""), planted) {
					t.Fatal("JSONL refusal exposes a configured key or value")
				}
			}
			// Removing only the tested field must leave a valid JSONL entry;
			// an inherited Slack readers field would otherwise mask the case.
			var baseline []string
			removed := 0
			for _, line := range strings.Split(string(f.Data), "\n") {
				if strings.HasPrefix(strings.TrimSpace(line), key+":") {
					removed++
					continue
				}
				baseline = append(baseline, line)
			}
			if removed != 1 {
				t.Fatalf("tested JSONL field occurs %d times, want 1", removed)
			}
			if _, err := config.ParseConnectorsConfig(ce.Path, []byte(strings.Join(baseline, "\n"))); err != nil {
				t.Fatalf("JSONL baseline after removing tested field: %v", err)
			}
		})
	}
	for _, tc := range []struct {
		name, kind, marker string
		problem            config.ConnectorsConfigProblem
	}{
		{"missing", "", "- ", config.ConnectorsConfigRequiredKeyMissing},
		{"unknown", testkit.ConnectorsPlantUnknownKind, keyKind + ":", config.ConnectorsConfigUnknownKind},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.ConnectorsInvalidSlackRemovedKey(keyTokenKey, "{}", tc.kind)
			_, _, err := loadConnectors(t, f, nil)
			ce := asConnectorsError(t, err)
			if ce.Problem != tc.problem || ce.Key != entryKey(0, keyKind) || ce.Line != lastLineContaining(f.Data, tc.marker) {
				t.Fatalf("kind refusal = %+v", ce)
			}
		})
	}
}

func TestConnectorsConfigReaderSecretRefusal(t *testing.T) {
	secret := testkit.NewSlackBotToken(t)
	f := testkit.ConnectorsSlack(testkit.SlackReaders(testkit.SecretsTokenKey, secret.Reveal()))
	_, _, err := loadConnectors(t, f, nil)
	if err == nil {
		t.Fatal("token value was accepted as a Reader key")
	}
	assertConnectorErrorSecrets(t, err, secret)
	ce := asConnectorsError(t, err)
	if ce.Problem != config.ConnectorsConfigMalformedReaderKey || ce.Problem.Code() != "malformed_reader_key" || ce.Key != entryKey(0, keyReaders+"[1]") || ce.Line != lastLineContaining(f.Data, keyReaders+":") {
		t.Fatalf("Reader-key refusal = %+v", ce)
	}
}

func assertConnectorErrorSecrets(t *testing.T, err error, secrets ...testkit.TestSecret) {
	t.Helper()
	encoded, marshalErr := json.Marshal(err)
	if marshalErr != nil {
		t.Fatal("cannot marshal config error")
	}
	for _, out := range []string{err.Error(), fmt.Sprintf("%+v %#v", err, err), string(encoded)} {
		testkit.AssertNoSecrets(t, "config refusal", []byte(out), secrets...)
	}
	if t.Failed() {
		t.FailNow() // Do not let later diagnostics print a leaked value.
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

	fixtures := testkit.AllConnectorsInvalidFixtures()
	for i, f := range fixtures {
		// The admin key name is a value from the file too: the testkit
		// variant leaves it unplanted as not distinctive, but the text
		// must not name it either.
		if f.Problem == config.ConnectorsConfigReaderKeyIsAdminKey {
			fixtures[i].Planted = append(append([]string(nil), f.Planted...), config.AdminSecretKey)
		}
	}
	// Reader variants, less those already in the generic catalogue.
	listed := map[string]bool{}
	for _, f := range fixtures {
		listed[f.Name] = true
	}
	for _, f := range testkit.AllConnectorsInvalidSlackReaderFixtures() {
		if !listed[f.Name] && !strings.HasSuffix(f.Name, "-mixed") {
			fixtures = append(fixtures, f)
			listed[f.Name] = true
		}
	}
	// The rescan-key variants, likewise. The unknown-key one (a
	// rescan_window on a jsonl entry) leaves the key name unplanted, but
	// an unknown key's name is not echoed either.
	for _, f := range testkit.AllConnectorsInvalidSlackRescanFixtures() {
		if listed[f.Name] {
			continue
		}
		if f.Problem == config.ConnectorsConfigUnknownKey {
			f.Planted = append(append([]string(nil), f.Planted...), keyRescanWindow)
		}
		fixtures = append(fixtures, f)
	}
	return append(append(fixtures,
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
	), slackInvalidCases()...)
}

// slackInvalidCases are the slack-kind rows the testkit variants do not
// cover. Every configured Reader key is planted too.
func slackInvalidCases() []testkit.ConnectorsFixture {
	work := testkit.ConnectorsInstanceWork
	tokenKey := testkit.SecretsTokenKey
	horizon := testkit.ConnectorsSlackThreadHorizon
	planted := func(values ...string) []string {
		return append(values, testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther)
	}
	invalid := func(name string, problem config.ConnectorsConfigProblem, key string, entries []testkit.SlackInstanceSpec, values ...string) testkit.ConnectorsFixture {
		spec := testkit.ConnectorsSpec{}
		for _, e := range entries {
			spec.Instances = append(spec.Instances, e.Entry())
		}
		return testkit.ConnectorsFixture{Name: name, Data: spec.Render(), Problem: problem, Key: key, Planted: planted(values...)}
	}
	// entry is the valid work entry changed by edit.
	entry := func(edit func(*testkit.SlackInstanceSpec)) []testkit.SlackInstanceSpec {
		e := slackEntry(work)
		edit(&e)
		return []testkit.SlackInstanceSpec{e}
	}
	durations := func(h, d string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.ThreadHorizon, e.ThreadRereadWindow = h, d })
	}
	emptyDuration := func(key string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.Extra = []testkit.ConnectorsField{{Key: key}} })
	}
	hz, rr := entryKey(0, keyThreadHorizon), entryKey(0, keyThreadRereadWindow)
	justOver := (horizon + time.Nanosecond).String()
	overDefault := (documentedSlackThreadHorizon + time.Nanosecond).String()
	nonPositive := testkit.ConnectorsPlantNonPositiveDuration
	zero := time.Duration(0).String()

	cases := []testkit.ConnectorsFixture{
		// thread_horizon and thread_reread_window.
		invalid("slack-horizon-zero", config.ConnectorsConfigNonPositiveDuration, hz, durations(zero, "")),
		invalid("slack-horizon-negative", config.ConnectorsConfigNonPositiveDuration, hz, durations(nonPositive, ""), nonPositive),
		invalid("slack-horizon-empty", config.ConnectorsConfigEmptyValue, hz, emptyDuration(keyThreadHorizon)),
		invalid("slack-reread-zero", config.ConnectorsConfigNonPositiveDuration, rr, durations("", zero)),
		invalid("slack-reread-malformed", config.ConnectorsConfigMalformedDuration, rr,
			durations("", testkit.ConnectorsPlantMalformedDuration), testkit.ConnectorsPlantMalformedDuration),
		invalid("slack-reread-empty", config.ConnectorsConfigEmptyValue, rr, emptyDuration(keyThreadRereadWindow)),
		invalid("slack-reread-over-default-horizon", config.ConnectorsConfigRereadWindowOverHorizon, rr, durations("", overDefault), overDefault),
		invalid("slack-reread-just-over-horizon", config.ConnectorsConfigRereadWindowOverHorizon, rr,
			durations(horizon.String(), justOver), horizon.String(), justOver),
		invalid("slack-reread-over-horizon-second-entry", config.ConnectorsConfigRereadWindowOverHorizon, entryKey(1, keyThreadRereadWindow),
			[]testkit.SlackInstanceSpec{
				func() testkit.SlackInstanceSpec {
					e := slackEntry(work)
					e.ThreadRereadWindow = testkit.ConnectorsSlackRereadWindow.String()
					return e
				}(),
				func() testkit.SlackInstanceSpec {
					e := slackEntry(testkit.ConnectorsInstanceHome)
					e.ThreadHorizon, e.ThreadRereadWindow = horizon.String(), justOver
					return e
				}(),
			}, horizon.String(), justOver),
		// Keys that are unknown on the entry's kind.
		invalid("slack-path-key", config.ConnectorsConfigUnknownKey, keyInstances+"[0]",
			entry(func(e *testkit.SlackInstanceSpec) {
				e.Extra = []testkit.ConnectorsField{quotedField(keyPath, testkit.ConnectorsPlantSourcePath)}
			}), testkit.ConnectorsPlantSourcePath),
		{
			Name: "slack-key-on-jsonl-entry",
			Data: testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{{
				Name: work, Kind: config.ConnectorKindJSONL, Path: testkit.ConnectorsPlantSourcePath,
				Extra: []testkit.ConnectorsField{quotedField(keyTokenKey, tokenKey)},
			}}}.Render(),
			Problem: config.ConnectorsConfigUnknownKey, Key: keyInstances + "[0]",
			Planted: []string{tokenKey, testkit.ConnectorsPlantSourcePath},
		},
	}
	for _, tc := range []struct {
		name, value, suffix string
		problem             config.ConnectorsConfigProblem
	}{
		{"map", "{}", "", config.ConnectorsConfigWrongType},
		{"number", "[9]", "[0]", config.ConnectorsConfigWrongType},
		{"boolean", "[true]", "[0]", config.ConnectorsConfigWrongType},
		{"empty-key", "[" + strconv.Quote("") + "]", "[0]", config.ConnectorsConfigMalformedReaderKey},
		{"space-key", "[" + strconv.Quote(tokenKey+" ") + "]", "[0]", config.ConnectorsConfigMalformedReaderKey},
		{"digit-key", "[" + strconv.Quote("9"+tokenKey) + "]", "[0]", config.ConnectorsConfigMalformedReaderKey},
	} {
		cases = append(cases, invalid("slack-readers-"+tc.name, tc.problem, entryKey(0, keyReaders+tc.suffix),
			entry(func(e *testkit.SlackInstanceSpec) {
				e.Readers = nil
				e.Extra = []testkit.ConnectorsField{{Key: keyReaders, Value: tc.value}}
			})))
	}
	cases = append(cases, slackRescanInvalidCases(invalid, entry)...)
	return cases
}

// slackRescanInvalidCases are the rescan-key rows (rescan_window,
// rescan_period) the testkit variants do not cover (those are a
// malformed rescan_window, a zero and a negative rescan_period, and
// rescan_window on a jsonl entry), built with slackInvalidCases'
// invalid and entry helpers. Between them every refused class of both
// keys has a row: malformed, zero, negative, empty and a wrong type,
// and each key on a jsonl entry.
func slackRescanInvalidCases(
	invalid func(string, config.ConnectorsConfigProblem, string, []testkit.SlackInstanceSpec, ...string) testkit.ConnectorsFixture,
	entry func(func(*testkit.SlackInstanceSpec)) []testkit.SlackInstanceSpec,
) []testkit.ConnectorsFixture {
	rescan := func(window, period string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.RescanWindow, e.RescanPeriod = window, period })
	}
	raw := func(field testkit.ConnectorsField) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.Extra = []testkit.ConnectorsField{field} })
	}
	rw, rp := entryKey(0, keyRescanWindow), entryKey(0, keyRescanPeriod)
	zero := testkit.ConnectorsPlantZeroDuration
	negative := testkit.ConnectorsPlantNonPositiveDuration
	malformed := testkit.ConnectorsPlantMalformedDuration
	// listed is the planted rescan value as a one-entry list: a wrong
	// type for a duration.
	listed := "[" + strconv.Quote(testkit.ConnectorsPlantSlackRescanValue) + "]"

	return []testkit.ConnectorsFixture{
		invalid("slack-rescan-window-zero", config.ConnectorsConfigNonPositiveDuration, rw, rescan(zero, ""), zero),
		invalid("slack-rescan-window-negative", config.ConnectorsConfigNonPositiveDuration, rw, rescan(negative, ""), negative),
		invalid("slack-rescan-window-empty", config.ConnectorsConfigEmptyValue, rw, raw(testkit.ConnectorsField{Key: keyRescanWindow})),
		invalid("slack-rescan-window-not-scalar", config.ConnectorsConfigWrongType, rw,
			raw(testkit.ConnectorsField{Key: keyRescanWindow, Value: listed}), testkit.ConnectorsPlantSlackRescanValue),
		invalid("slack-rescan-period-malformed", config.ConnectorsConfigMalformedDuration, rp, rescan("", malformed), malformed),
		invalid("slack-rescan-period-empty", config.ConnectorsConfigEmptyValue, rp, raw(testkit.ConnectorsField{Key: keyRescanPeriod})),
		invalid("slack-rescan-period-not-scalar", config.ConnectorsConfigWrongType, rp,
			raw(testkit.ConnectorsField{Key: keyRescanPeriod, Value: listed}), testkit.ConnectorsPlantSlackRescanValue),
		// A valid rescan_window does not hide a bad rescan_period.
		invalid("slack-rescan-period-zero-beside-window", config.ConnectorsConfigNonPositiveDuration, rp,
			rescan(testkit.ConnectorsSlackRescanWindow.String(), zero), zero),
		// rescan_period on a jsonl entry is an unknown key, reported at
		// the entry (the testkit variant covers rescan_window); the key
		// name is not echoed, as for any unknown key.
		{
			Name: "jsonl-rescan-period-key",
			Data: testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{{
				Name: testkit.ConnectorsInstanceWork, Kind: config.ConnectorKindJSONL, Path: testkit.ConnectorsPlantSourcePath,
				Extra: []testkit.ConnectorsField{quotedField(keyRescanPeriod, testkit.ConnectorsPlantSlackRescanValue)},
			}}}.Render(),
			Problem: config.ConnectorsConfigUnknownKey, Key: keyInstances + "[0]",
			Planted: []string{keyRescanPeriod, testkit.ConnectorsPlantSlackRescanValue, testkit.ConnectorsPlantSourcePath},
		},
	}
}

// slackOverHorizonCases are the rows whose text must name both keys of
// the reread cross-check.
var slackOverHorizonCases = map[string]bool{
	"slack-reread-over-horizon":              true,
	"slack-reread-over-default-horizon":      true,
	"slack-reread-just-over-horizon":         true,
	"slack-reread-over-horizon-second-entry": true,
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
	"relative-path":                      testkit.ConnectorsPlantRelativePath,
	"malformed-name":                     testkit.ConnectorsPlantMalformedName,
	"reserved-name":                      ident.ReservedInstanceName,
	"duplicate-name":                     testkit.ConnectorsPlantDuplicateName, // the second entry's name
	"malformed-duration":                 testkit.ConnectorsPlantMalformedDuration,
	"non-positive-duration":              testkit.ConnectorsPlantNonPositiveDuration,
	"cycle-below-minimum":                testkit.ConnectorsPlantCycleBelowMinimum,
	"budget-not-below-cycle":             testkit.ConnectorsPlantBudgetOverCycle,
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

	// Slack-kind rows: the testkit variants, then slackInvalidCases.
	"slack-removed-key":                      keyChannels + ":",
	"slack-readers-map":                      keyReaders + ":",
	"slack-readers-number":                   keyReaders + ":",
	"slack-readers-boolean":                  keyReaders + ":",
	"slack-readers-empty-key":                keyReaders + ":",
	"slack-readers-space-key":                keyReaders + ":",
	"slack-readers-digit-key":                keyReaders + ":",
	"slack-readers-missing":                  testkit.ConnectorsInstanceWork,
	"slack-readers-null":                     keyReaders + ":",
	"slack-readers-empty":                    keyReaders + ":",
	"slack-readers-scalar":                   keyReaders + ":",
	"slack-readers-entry-type":               keyReaders + ":",
	"slack-readers-entry-null":               keyReaders + ":",
	"slack-readers-malformed":                keyReaders + ":",
	"slack-readers-admin":                    keyReaders + ":",
	"slack-readers-duplicate":                keyReaders + ":",
	"slack-readers-shared":                   keyReaders + ":",
	"slack-readers-shared-disabled":          keyReaders + ":",
	"slack-readers-shared-invalid":           keyReaders + ":",
	"slack-horizon-malformed":                testkit.ConnectorsPlantMalformedDuration,
	"slack-reread-non-positive":              testkit.ConnectorsPlantNonPositiveDuration,
	"slack-reread-over-horizon":              testkit.ConnectorsPlantSlackRereadOverHorizon, // D's line
	"slack-horizon-zero":                     keyThreadHorizon,
	"slack-horizon-negative":                 keyThreadHorizon,
	"slack-horizon-empty":                    keyThreadHorizon,
	"slack-reread-zero":                      keyThreadRereadWindow,
	"slack-reread-malformed":                 keyThreadRereadWindow,
	"slack-reread-empty":                     keyThreadRereadWindow,
	"slack-reread-over-default-horizon":      keyThreadRereadWindow,
	"slack-reread-just-over-horizon":         keyThreadRereadWindow,
	"slack-reread-over-horizon-second-entry": keyThreadRereadWindow, // the second entry's D
	"slack-path-key":                         keyPath + ":",
	"slack-key-on-jsonl-entry":               keyTokenKey + ":",

	// Rescan-key rows: the testkit variants, then slackRescanInvalidCases.
	"slack-rescan-window-malformed":          keyRescanWindow,
	"slack-rescan-period-zero":               keyRescanPeriod,
	"slack-rescan-period-negative":           keyRescanPeriod,
	"jsonl-rescan-key":                       keyRescanWindow + ":",
	"slack-rescan-window-zero":               keyRescanWindow,
	"slack-rescan-window-negative":           keyRescanWindow,
	"slack-rescan-window-empty":              keyRescanWindow,
	"slack-rescan-window-not-scalar":         keyRescanWindow,
	"slack-rescan-period-malformed":          keyRescanPeriod,
	"slack-rescan-period-empty":              keyRescanPeriod,
	"slack-rescan-period-not-scalar":         keyRescanPeriod,
	"slack-rescan-period-zero-beside-window": keyRescanPeriod,
	"jsonl-rescan-period-key":                keyRescanPeriod + ":",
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
			if slackOverHorizonCases[f.Name] && !strings.Contains(msg, keyThreadHorizon) {
				t.Errorf("error %q does not name %s beside %s", msg, keyThreadHorizon, keyThreadRereadWindow)
			}
			// The file's path is asserted above; it holds the subtest
			// name (t.TempDir), so it is left out of the echo check.
			withoutPath := strings.ReplaceAll(msg, strconv.Quote(path), "")
			for _, p := range append(append([]string(nil), f.Planted...), testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther) {
				if strings.Contains(withoutPath, p) {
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
		{
			name: "budget not below cycle outranks D over the horizon",
			spec: func() testkit.ConnectorsSpec {
				e := testkit.SlackInstanceSpec{Name: testkit.ConnectorsInstanceWork, Readers: []string{testkit.SecretsTokenKey},
					ThreadHorizon: testkit.ConnectorsSlackRereadWindow.String(), ThreadRereadWindow: testkit.ConnectorsSlackThreadHorizon.String()}
				cycle := testkit.ConnectorsCycleInterval.String()
				return testkit.ConnectorsSpec{Instances: entries(e.Entry()), CycleInterval: cycle, BackfillBudget: cycle}
			}(),
			wantProblem: config.ConnectorsConfigBudgetNotBelowCycle,
			wantKey:     keyBackfillBudget,
			lineMarker:  keyBackfillBudget,
		},
		{
			name: "of two entries with D over the horizon, the first is reported",
			spec: func() testkit.ConnectorsSpec {
				over := func(name string, d time.Duration) testkit.ConnectorsInstanceSpec {
					return testkit.SlackInstanceSpec{Name: name, Readers: slackEntry(name).Readers,
						ThreadHorizon: testkit.ConnectorsSlackRereadWindow.String(), ThreadRereadWindow: d.String()}.Entry()
				}
				return testkit.ConnectorsSpec{Instances: entries(
					over(testkit.ConnectorsInstanceWork, testkit.ConnectorsSlackThreadHorizon),
					over(testkit.ConnectorsInstanceHome, documentedSlackThreadHorizon))}
			}(),
			wantProblem: config.ConnectorsConfigRereadWindowOverHorizon,
			wantKey:     entryKey(0, keyThreadRereadWindow),
			lineMarker:  testkit.ConnectorsSlackThreadHorizon.String(), // entry 0's D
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

// Adjacent Reader ranks and document positions are checked with competing
// findings, so collecting keys only from valid instances cannot pass.
func TestConnectorsConfigReaderFindingOrder(t *testing.T) {
	key, other := testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	work, home := testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome
	for _, tc := range []struct {
		name    string
		fixture testkit.ConnectorsFixture
		problem config.ConnectorsConfigProblem
		at      string
		line    int
	}{
		{"malformed-before-admin", testkit.ConnectorsSlack(testkit.SlackReaders(config.AdminSecretKey, testkit.ConnectorsPlantSlackTokenKey)), config.ConnectorsConfigMalformedReaderKey, "instances[0].readers[1]", 4},
		{"admin-before-duplicate", testkit.ConnectorsSlack(testkit.SlackReaders(key, key, config.AdminSecretKey)), config.ConnectorsConfigReaderKeyIsAdminKey, "instances[0].readers[2]", 4},
		{"duplicate-before-sharing", testkit.ConnectorsSlackInstances(
			testkit.SlackInstanceSpec{Name: work, Readers: []string{key}},
			testkit.SlackInstanceSpec{Name: home, Readers: []string{key, key}}), config.ConnectorsConfigDuplicateReaderKey, "instances[1].readers[1]", 7},
		{"duplicate-name-on-invalid-entry", testkit.ConnectorsSlackInstances(
			testkit.SlackInstanceSpec{Name: work, Readers: []string{testkit.ConnectorsPlantSlackTokenKey}},
			testkit.SlackInstanceSpec{Name: work, Readers: []string{other}}), config.ConnectorsConfigDuplicateName, "instances[1].name", 5},
		{"sharing-after-invalid-entry", testkit.ConnectorsInvalidSlackReaders("shared-invalid"), config.ConnectorsConfigReaderKeyShared, "instances[1].readers[0]", 8},
		{"sharing-at-later-key", testkit.ConnectorsSlackInstances(
			testkit.SlackInstanceSpec{Name: work, Readers: []string{key}},
			testkit.SlackInstanceSpec{Name: home, Readers: []string{other, key}}), config.ConnectorsConfigReaderKeyShared, "instances[1].readers[1]", 7},
		{"first-invalid-entry", testkit.ConnectorsInvalidSlackReaders("mixed"), config.ConnectorsConfigMalformedReaderKey, "instances[0].readers[1]", 4},
		{"first-invalid-column", testkit.ConnectorsSlack(testkit.SlackReaders(key, "", testkit.ConnectorsPlantSlackTokenKey)), config.ConnectorsConfigMalformedReaderKey, "instances[0].readers[1]", 4},
		{"first-later-duplicate", testkit.ConnectorsSlack(testkit.SlackReaders(key, other, other, key)), config.ConnectorsConfigDuplicateReaderKey, "instances[0].readers[2]", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := loadConnectors(t, tc.fixture, nil)
			ce := asConnectorsError(t, err)
			if ce.Problem != tc.problem || ce.Key != tc.at || ce.Line != tc.line {
				t.Fatalf("finding = {%v, %s, %d}, want {%v, %s, %d}", ce.Problem, ce.Key, ce.Line, tc.problem, tc.at, tc.line)
			}
		})
	}
	// Two removed keys share one rank; their document order wins, including
	// flow mappings where only the column distinguishes their positions.
	for _, flow := range []bool{false, true} {
		t.Run(fmt.Sprintf("removed-document-order-flow-%t", flow), func(t *testing.T) {
			in := slackEntry(work).Entry()
			in.Flow = flow
			in.Extra = append(in.Extra, testkit.ConnectorsField{Key: keyDMBotsOnly, Value: "{}"}, testkit.ConnectorsField{Key: keyChannels, Value: "null"})
			f := connectorsSpecFixture("removed-order", testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{in}})
			_, _, err := loadConnectors(t, f, nil)
			ce := asConnectorsError(t, err)
			if ce.Problem != config.ConnectorsConfigRemovedKey || ce.Key != entryKey(0, keyDMBotsOnly) || ce.Line != lastLineContaining(f.Data, keyDMBotsOnly+":") {
				t.Fatalf("first removed key = %+v", ce)
			}
		})
	}
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprintf("removed-rank-unparsable-%t", duplicate), func(t *testing.T) {
			fields := []testkit.ConnectorsField{{Key: testkit.ConnectorsPlantInstanceKey, Value: "null"}, {Key: keyTokenKey, Value: "null"}}
			wantProblem, wantKey := config.ConnectorsConfigRemovedKey, entryKey(0, keyTokenKey)
			if duplicate {
				fields = append(fields, testkit.ConnectorsField{Key: keyTokenKey, Value: "[]"})
				wantProblem, wantKey = config.ConnectorsConfigUnparsable, "instances[0]"
			}
			f := testkit.ConnectorsSlack(testkit.SlackExtra(fields...))
			_, _, err := loadConnectors(t, f, nil)
			ce := asConnectorsError(t, err)
			if ce.Problem != wantProblem || ce.Key != wantKey || ce.Line != lastLineContaining(f.Data, keyTokenKey+":") {
				t.Fatalf("removed-key rank = %+v", ce)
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
