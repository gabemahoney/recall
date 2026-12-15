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
//   - Slack-kind entries (slack keys), valid: the defaults
//     (thread_horizon 30 days, thread_reread_window D equal to the
//     effective horizon), D shorter than or equal to the horizon, a
//     non-default horizon that D follows, an empty, absent or null
//     channels list, a repeated channel ID counted once, a disabled
//     entry, token_key names inside the secrets-file key grammar that
//     are not the admin key, and a slack entry beside a jsonl one.
//     CredentialNames returns the configured token key for Slack,
//     including disabled entries, and no names for JSONL.
//     Invalid (rows in TestConnectorsConfigInvalid, with the same
//     assertions as every other row): a missing, empty or non-string
//     token_key, a token_key outside the secrets-file key grammar or
//     equal to the admin key name (which is not echoed either), a
//     channel ID with whitespace, a control or format character, a ':'
//     or nothing in it, a non-list channels, a malformed, empty or
//     non-positive horizon or D, D longer than the horizon (default or
//     explicit; the text names both keys; reported for the right entry
//     of several), and a slack key on a jsonl entry and path on a slack
//     entry, both unknown keys.
//   - The slack rescan keys (rescan_window,
//     rescan_period), valid: neither given (exactly 7 days and 15
//     minutes), each alone (the other keeps its default), both, and a
//     window past the horizon with a period past the window (no
//     cross-key rule). Invalid: a malformed, zero, negative, empty or
//     non-scalar value of each key, a zero period beside a valid
//     window, and each key on a jsonl entry, an unknown key there.
//   - The slack DM keys (dm_include, dm_bots_add,
//     dm_bots_only), valid: none given (dm_include true, both lists
//     unset, which is nil and told apart from an empty list), dm_include
//     true and false, each list alone and both, an empty list of each
//     (an empty dm_bots_only is set and admits no bot), repeated IDs
//     counted once in first-seen order, and lists beside dm_include
//     false. Invalid: a user ID with whitespace, a control or format
//     character, a ':' or nothing in it, in each list; a wrong type for
//     each key (a non-boolean dm_include, including 1 and an unquoted
//     yes, a scalar for either list, a non-string entry); a key with no
//     value (for dm_bots_only, null is neither unset nor []); and each
//     DM key on a jsonl entry, an unknown key there. The malformed user
//     ID kind's precedence (after a malformed channel ID, before a
//     malformed token_key) has FindingOrder rows.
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
	"github.com/gabemahoney/recall/testkit/fakeslack"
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

// slackEntry is a valid slack entry for name: the default allowlist
// (testkit.ConnectorsSlackChannels) and token key, every other key at
// its default.
func slackEntry(name string) testkit.SlackInstanceSpec {
	return testkit.SlackInstanceSpec{Name: name, Channels: testkit.ConnectorsSlackChannels(), TokenKey: testkit.SecretsTokenKey}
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
	pub, priv := testkit.ConnectorsSlackChannels()[0], testkit.ConnectorsSlackChannels()[1]
	horizon := testkit.ConnectorsSlackThreadHorizon
	// settings is the minimal instance's decoded settings changed by
	// edit: the default allowlist and token key, the documented
	// 30-day horizon and D equal to it, the documented 7-day rescan
	// window and 15-minute rescan period, dm_include true and both DM
	// lists unset (nil).
	settings := func(edit func(*config.SlackInstanceConfig)) *config.SlackInstanceConfig {
		s := config.SlackInstanceConfig{
			Channels:           []string{pub, priv},
			TokenKey:           testkit.SecretsTokenKey,
			ThreadHorizon:      documentedSlackThreadHorizon,
			ThreadRereadWindow: documentedSlackThreadHorizon,
			RescanWindow:       documentedSlackRescanWindow,
			RescanPeriod:       documentedSlackRescanPeriod,
			DMInclude:          true,
		}
		if edit != nil {
			edit(&s)
		}
		return &s
	}
	slackWork := func(s *config.SlackInstanceConfig) config.ConnectorInstanceConfig {
		return config.ConnectorInstanceConfig{Name: work, Kind: config.ConnectorKindSlack, Enabled: true, Slack: s}
	}
	noChannels := func(s *config.SlackInstanceConfig) { s.Channels = []string{} }
	withTokenKey := func(key string) func(*config.SlackInstanceConfig) {
		return func(s *config.SlackInstanceConfig) { s.TokenKey = key }
	}
	// botA and botB are bot user IDs for the DM lists.
	botA, botB := fakeslack.UserDMBotAdd, fakeslack.UserDMBotPublic
	// withDM sets the decoded DM settings.
	withDM := func(include bool, add, only []string) func(*config.SlackInstanceConfig) {
		return func(s *config.SlackInstanceConfig) { s.DMInclude, s.DMBotsAdd, s.DMBotsOnly = include, add, only }
	}
	// withRescan sets the decoded rescan window and period.
	withRescan := func(window, period time.Duration) func(*config.SlackInstanceConfig) {
		return func(s *config.SlackInstanceConfig) { s.RescanWindow, s.RescanPeriod = window, period }
	}
	rescanWindow, rescanPeriod := testkit.ConnectorsSlackRescanWindow, testkit.ConnectorsSlackRescanPeriod
	src := filepath.Join(t.TempDir(), "source.jsonl")
	noChannelsEntry := slackEntry(work)
	noChannelsEntry.Channels = nil
	nullChannelsEntry := noChannelsEntry
	nullChannelsEntry.Extra = []testkit.ConnectorsField{{Key: keyChannels}}

	cases := []struct {
		name          string
		fixture       testkit.ConnectorsFixture
		wantInstances []config.ConnectorInstanceConfig
		wantEnabled   []string
	}{
		{
			name:          "minimal instance takes the 30-day horizon, D equal to it, a 7-day rescan every 15 minutes, dm_include true and no DM list",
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
			name:          "dm_include true is the default",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMInclude(true)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(nil))},
		},
		{
			name:          "dm_include false is kept",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMInclude(false)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(false, nil, nil)))},
		},
		{
			name:          "dm_bots_add alone leaves dm_bots_only unset",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMBotsAdd(botA)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true, []string{botA}, nil)))},
		},
		{
			name:          "dm_bots_only alone leaves dm_bots_add unset",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMBotsOnly(botB)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true, nil, []string{botB})))},
		},
		{
			name:          "both DM lists are kept",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMBotsAdd(botA), testkit.SlackDMBotsOnly(botB, botA)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true, []string{botA}, []string{botB, botA})))},
		},
		{
			name:          "an empty dm_bots_only is set (non-nil) and admits no bot",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMBotsOnly()),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true, nil, []string{})))},
		},
		{
			name:          "an empty dm_bots_add is present (non-nil) and adds no bot",
			fixture:       testkit.ConnectorsSlack(testkit.SlackDMBotsAdd()),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true, []string{}, nil)))},
		},
		{
			name:    "a repeated user ID counts once, in first-seen order, in each DM list",
			fixture: testkit.ConnectorsSlack(testkit.SlackDMBotsAdd(botB, botA, botB, botA), testkit.SlackDMBotsOnly(botA, botA, botB)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(true,
				[]string{botB, botA}, []string{botA, botB})))},
		},
		{
			name: "DM lists beside dm_include false are valid and kept",
			fixture: testkit.ConnectorsSlack(testkit.SlackDMInclude(false),
				testkit.SlackDMBotsAdd(botA), testkit.SlackDMBotsOnly()),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withDM(false, []string{botA}, []string{})))},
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
			name:          "an empty channels list is an empty allowlist",
			fixture:       testkit.ConnectorsSlack(testkit.SlackChannels()),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(noChannels))},
		},
		{
			name:          "channels absent is an empty allowlist",
			fixture:       connectorsSpecFixture("slack-no-channels", testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{noChannelsEntry.Entry()}}),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(noChannels))},
		},
		{
			name:          "channels with no value is an empty allowlist",
			fixture:       connectorsSpecFixture("slack-null-channels", testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{nullChannelsEntry.Entry()}}),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(noChannels))},
		},
		{
			name:    "a repeated channel ID counts once, in first-seen order",
			fixture: testkit.ConnectorsSlack(testkit.SlackChannels(priv, pub, priv, pub)),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(func(s *config.SlackInstanceConfig) {
				s.Channels = []string{priv, pub}
			}))},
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
			name:          "token_key may start with '_' and hold digits",
			fixture:       testkit.ConnectorsSlack(testkit.SlackTokenKey("_" + testkit.SecretsTokenKey + "9")),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withTokenKey("_" + testkit.SecretsTokenKey + "9")))},
		},
		{
			name:          "token_key extending the admin key name is a different key",
			fixture:       testkit.ConnectorsSlack(testkit.SlackTokenKey(config.AdminSecretKey + "_2")),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withTokenKey(config.AdminSecretKey + "_2")))},
		},
		{
			name:          "token_key equal to the admin key name in another case is a different key",
			fixture:       testkit.ConnectorsSlack(testkit.SlackTokenKey(strings.ToUpper(config.AdminSecretKey))),
			wantInstances: []config.ConnectorInstanceConfig{slackWork(settings(withTokenKey(strings.ToUpper(config.AdminSecretKey))))},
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
			for i, in := range tc.wantInstances {
				var want []string
				if in.Slack != nil {
					want = []string{in.Slack.TokenKey}
				}
				got := cfg.Instances[i].CredentialNames()
				if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
					t.Errorf("%s: CredentialNames() = %v, want %v", in.Name, got, want)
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
// (%+v alone prints the pointer). The slack settings use %#v, which
// tells a nil DM list from an empty one.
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
		if f.Problem == config.ConnectorsConfigTokenKeyIsAdminKey {
			fixtures[i].Planted = append(append([]string(nil), f.Planted...), config.AdminSecretKey)
		}
	}
	// The DM-key variants, less any already listed above.
	listed := map[string]bool{}
	for _, f := range fixtures {
		listed[f.Name] = true
	}
	for _, f := range testkit.AllConnectorsInvalidSlackDMFixtures() {
		if !listed[f.Name] {
			fixtures = append(fixtures, f)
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
// cover. Each plants the allowlisted channel IDs too.
func slackInvalidCases() []testkit.ConnectorsFixture {
	work := testkit.ConnectorsInstanceWork
	pub, priv := testkit.ConnectorsSlackChannels()[0], testkit.ConnectorsSlackChannels()[1]
	tokenKey := testkit.SecretsTokenKey
	horizon := testkit.ConnectorsSlackThreadHorizon
	planted := func(values ...string) []string { return append(values, pub, priv) }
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
	tokenKeyIs := func(key string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.TokenKey = key })
	}
	tokenKeyRaw := func(value string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) {
			e.TokenKey = ""
			e.Extra = []testkit.ConnectorsField{{Key: keyTokenKey, Value: value}}
		})
	}
	// secondChannel allowlists pub and then id.
	secondChannel := func(id string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.Channels = []string{pub, id} })
	}
	durations := func(h, d string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.ThreadHorizon, e.ThreadRereadWindow = h, d })
	}
	emptyDuration := func(key string) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.Extra = []testkit.ConnectorsField{{Key: key}} })
	}
	tk, ch, hz, rr := entryKey(0, keyTokenKey), entryKey(0, keyChannels+"[1]"), entryKey(0, keyThreadHorizon), entryKey(0, keyThreadRereadWindow)
	justOver := (horizon + time.Nanosecond).String()
	overDefault := (documentedSlackThreadHorizon + time.Nanosecond).String()
	nonPositive := testkit.ConnectorsPlantNonPositiveDuration
	zero := time.Duration(0).String()

	cases := []testkit.ConnectorsFixture{
		// token_key.
		invalid("slack-token-key-empty", config.ConnectorsConfigRequiredKeyMissing, tk, tokenKeyRaw("")),
		invalid("slack-token-key-blank", config.ConnectorsConfigRequiredKeyMissing, tk, tokenKeyRaw(strconv.Quote(" "))),
		invalid("slack-token-key-not-string", config.ConnectorsConfigWrongType, tk, tokenKeyRaw("9")),
		invalid("slack-token-key-leading-digit", config.ConnectorsConfigMalformedTokenKey, tk, tokenKeyIs("9"+tokenKey), "9"+tokenKey),
		invalid("slack-token-key-space", config.ConnectorsConfigMalformedTokenKey, tk, tokenKeyIs(tokenKey+" "+tokenKey), tokenKey+" "+tokenKey),
		invalid("slack-token-key-dot", config.ConnectorsConfigMalformedTokenKey, tk, tokenKeyIs(tokenKey+"."+tokenKey), tokenKey+"."+tokenKey),
		invalid("slack-token-key-non-ascii", config.ConnectorsConfigMalformedTokenKey, tk, tokenKeyIs(tokenKey+"é"), tokenKey+"é"),
		// channels.
		invalid("slack-channel-id-space", config.ConnectorsConfigMalformedChannelID, ch, secondChannel(pub+" "+priv), pub+" "+priv),
		invalid("slack-channel-id-tab", config.ConnectorsConfigMalformedChannelID, ch, secondChannel(priv+"\t"), priv+"\t"),
		invalid("slack-channel-id-newline", config.ConnectorsConfigMalformedChannelID, ch, secondChannel(priv+"\n"), priv+"\n"),
		invalid("slack-channel-id-control", config.ConnectorsConfigMalformedChannelID, ch, secondChannel(priv+"\x01"), priv+"\x01"),
		invalid("slack-channel-id-format-char", config.ConnectorsConfigMalformedChannelID, ch, secondChannel(priv+"​"), priv+"​"),
		invalid("slack-channel-id-empty", config.ConnectorsConfigMalformedChannelID, ch, secondChannel("")),
		invalid("slack-channels-not-list", config.ConnectorsConfigWrongType, entryKey(0, keyChannels),
			entry(func(e *testkit.SlackInstanceSpec) {
				e.Channels = nil
				e.Extra = []testkit.ConnectorsField{quotedField(keyChannels, pub)}
			})),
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
	cases = append(cases, slackDMInvalidCases(invalid, entry)...)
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

// slackDMInvalidCases are the DM-key rows the testkit variants do not
// cover, built with slackInvalidCases' invalid and entry helpers. The
// ':' form of a malformed user ID is the testkit variants' (one per
// list).
func slackDMInvalidCases(
	invalid func(string, config.ConnectorsConfigProblem, string, []testkit.SlackInstanceSpec, ...string) testkit.ConnectorsFixture,
	entry func(func(*testkit.SlackInstanceSpec)) []testkit.SlackInstanceSpec,
) []testkit.ConnectorsFixture {
	botA, botB := fakeslack.UserDMBotAdd, fakeslack.UserDMBotPublic
	raw := func(field testkit.ConnectorsField) []testkit.SlackInstanceSpec {
		return entry(func(e *testkit.SlackInstanceSpec) { e.Extra = []testkit.ConnectorsField{field} })
	}
	var cases []testkit.ConnectorsFixture

	// A malformed user ID, second in each list after a valid one. The
	// valid ID is planted too: no user ID is echoed.
	malformed := []struct{ form, id string }{
		{"space", botA + " " + botB},
		{"tab", botB + "\t"},
		{"newline", botB + "\n"},
		{"control", botB + "\x01"},
		{"format-char", botB + "​"},
		{"empty", ""},
	}
	for _, list := range []string{keyDMBotsAdd, keyDMBotsOnly} {
		for _, m := range malformed {
			ids := []string{botA, m.id}
			planted := []string{botA}
			if m.id != "" {
				planted = append(planted, m.id)
			}
			cases = append(cases, invalid("slack-"+strings.ReplaceAll(list, "_", "-")+"-user-id-"+m.form,
				config.ConnectorsConfigMalformedUserID, entryKey(0, list+"[1]"),
				entry(func(e *testkit.SlackInstanceSpec) {
					if list == keyDMBotsAdd {
						e.DMBotsAdd = ids
					} else {
						e.DMBotsOnly = ids
					}
				}), planted...))
		}
	}

	cases = append(cases,
		// dm_include follows enabled's rules: a YAML boolean only.
		invalid("slack-dm-include-int", config.ConnectorsConfigWrongType, entryKey(0, keyDMInclude),
			raw(testkit.ConnectorsField{Key: keyDMInclude, Value: "1"})),
		invalid("slack-dm-include-yes", config.ConnectorsConfigWrongType, entryKey(0, keyDMInclude),
			raw(testkit.ConnectorsField{Key: keyDMInclude, Value: "yes"})),
		invalid("slack-dm-include-empty", config.ConnectorsConfigEmptyValue, entryKey(0, keyDMInclude),
			raw(testkit.ConnectorsField{Key: keyDMInclude})),
		// The list keys' other shapes (the testkit variants cover a
		// scalar dm_bots_only, a nested-list dm_bots_add entry and a null
		// dm_bots_only).
		invalid("slack-dm-bots-add-not-list", config.ConnectorsConfigWrongType, entryKey(0, keyDMBotsAdd),
			raw(quotedField(keyDMBotsAdd, botA)), botA),
		invalid("slack-dm-bots-add-null", config.ConnectorsConfigEmptyValue, entryKey(0, keyDMBotsAdd),
			raw(testkit.ConnectorsField{Key: keyDMBotsAdd})),
	)

	// Each DM key on a jsonl entry is an unknown key, reported at the
	// entry (the testkit variant covers dm_bots_add).
	for _, field := range []testkit.ConnectorsField{
		{Key: keyDMInclude, Value: strconv.FormatBool(false)},
		quotedField(keyDMBotsOnly, botA),
	} {
		cases = append(cases, testkit.ConnectorsFixture{
			Name: "jsonl-" + strings.ReplaceAll(field.Key, "_", "-") + "-key",
			Data: testkit.ConnectorsSpec{Instances: []testkit.ConnectorsInstanceSpec{{
				Name: testkit.ConnectorsInstanceWork, Kind: config.ConnectorKindJSONL, Path: testkit.ConnectorsPlantSourcePath,
				Extra: []testkit.ConnectorsField{field},
			}}}.Render(),
			Problem: config.ConnectorsConfigUnknownKey, Key: keyInstances + "[0]",
			Planted: []string{field.Key, botA, testkit.ConnectorsPlantSourcePath},
		})
	}
	return cases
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
	"slack-token-key-missing":                testkit.ConnectorsPlantSlackNoTokenName, // the entry's first line
	"slack-channel-id":                       testkit.ConnectorsPlantSlackChannelID,
	"slack-token-key-malformed":              testkit.ConnectorsPlantSlackTokenKey,
	"slack-token-key-admin":                  config.AdminSecretKey,
	"slack-horizon-malformed":                testkit.ConnectorsPlantMalformedDuration,
	"slack-reread-non-positive":              testkit.ConnectorsPlantNonPositiveDuration,
	"slack-reread-over-horizon":              testkit.ConnectorsPlantSlackRereadOverHorizon, // D's line
	"slack-token-key-empty":                  keyTokenKey + ":",
	"slack-token-key-blank":                  keyTokenKey + ":",
	"slack-token-key-not-string":             keyTokenKey + ":",
	"slack-token-key-leading-digit":          keyTokenKey + ":",
	"slack-token-key-space":                  keyTokenKey + ":",
	"slack-token-key-dot":                    keyTokenKey + ":",
	"slack-token-key-non-ascii":              keyTokenKey + ":",
	"slack-channel-id-space":                 keyChannels + ":",
	"slack-channel-id-tab":                   keyChannels + ":",
	"slack-channel-id-newline":               keyChannels + ":",
	"slack-channel-id-control":               keyChannels + ":",
	"slack-channel-id-format-char":           keyChannels + ":",
	"slack-channel-id-empty":                 keyChannels + ":",
	"slack-channels-not-list":                keyChannels + ":",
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

	// DM-key rows: the testkit variants, then slackDMInvalidCases.
	"slack-dm-bots-add-user-id":              testkit.ConnectorsPlantSlackUserID,
	"slack-dm-bots-only-user-id":             testkit.ConnectorsPlantSlackUserID,
	"slack-dm-include-not-bool":              keyDMInclude + ":",
	"slack-dm-bots-not-list":                 keyDMBotsOnly + ":",
	"slack-dm-bots-entry-not-string":         keyDMBotsAdd + ":",
	"slack-dm-bots-only-null":                keyDMBotsOnly + ":",
	"jsonl-dm-key":                           keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-space":        keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-tab":          keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-newline":      keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-control":      keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-format-char":  keyDMBotsAdd + ":",
	"slack-dm-bots-add-user-id-empty":        keyDMBotsAdd + ":",
	"slack-dm-bots-only-user-id-space":       keyDMBotsOnly + ":",
	"slack-dm-bots-only-user-id-tab":         keyDMBotsOnly + ":",
	"slack-dm-bots-only-user-id-newline":     keyDMBotsOnly + ":",
	"slack-dm-bots-only-user-id-control":     keyDMBotsOnly + ":",
	"slack-dm-bots-only-user-id-format-char": keyDMBotsOnly + ":",
	"slack-dm-bots-only-user-id-empty":       keyDMBotsOnly + ":",
	"slack-dm-include-int":                   keyDMInclude + ":",
	"slack-dm-include-yes":                   keyDMInclude + ":",
	"slack-dm-include-empty":                 keyDMInclude + ":",
	"slack-dm-bots-add-not-list":             keyDMBotsAdd + ":",
	"slack-dm-bots-add-null":                 keyDMBotsAdd + ":",
	"jsonl-dm-include-key":                   keyDMInclude + ":",
	"jsonl-dm-bots-only-key":                 keyDMBotsOnly + ":",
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
			for _, p := range f.Planted {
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
			name: "precedence beats position: a later malformed channel ID over an earlier malformed token_key",
			spec: testkit.ConnectorsSpec{Instances: entries(testkit.SlackInstanceSpec{
				Name: testkit.ConnectorsInstanceWork,
				Extra: []testkit.ConnectorsField{
					quotedField(keyTokenKey, testkit.ConnectorsPlantSlackTokenKey),
					{Key: keyChannels, Value: "[" + strconv.Quote(testkit.ConnectorsPlantSlackChannelID) + "]"},
				},
			}.Entry())},
			wantProblem: config.ConnectorsConfigMalformedChannelID,
			wantKey:     entryKey(0, keyChannels+"[0]"),
			lineMarker:  keyChannels + ":",
		},
		{
			name: "precedence beats position: a later malformed user ID over an earlier malformed token_key",
			spec: testkit.ConnectorsSpec{Instances: entries(testkit.SlackInstanceSpec{
				Name:      testkit.ConnectorsInstanceWork,
				TokenKey:  testkit.ConnectorsPlantSlackTokenKey,
				DMBotsAdd: []string{testkit.ConnectorsPlantSlackUserID},
			}.Entry())},
			wantProblem: config.ConnectorsConfigMalformedUserID,
			wantKey:     entryKey(0, keyDMBotsAdd+"[0]"),
			lineMarker:  keyDMBotsAdd + ":",
		},
		{
			name: "precedence beats position: a malformed channel ID in a later entry over a malformed user ID in an earlier one",
			spec: testkit.ConnectorsSpec{Instances: entries(
				testkit.SlackInstanceSpec{Name: testkit.ConnectorsInstanceWork, TokenKey: testkit.SecretsTokenKey,
					DMBotsOnly: []string{testkit.ConnectorsPlantSlackUserID}}.Entry(),
				testkit.SlackInstanceSpec{Name: testkit.ConnectorsInstanceHome, TokenKey: testkit.SecretsTokenKey,
					Channels: []string{testkit.ConnectorsPlantSlackChannelID}}.Entry())},
			wantProblem: config.ConnectorsConfigMalformedChannelID,
			wantKey:     entryKey(1, keyChannels+"[0]"),
			lineMarker:  testkit.ConnectorsPlantSlackChannelID,
		},
		{
			name: "precedence beats position: a later admin token_key over an earlier malformed duration",
			spec: testkit.ConnectorsSpec{Instances: entries(testkit.SlackInstanceSpec{
				Name: testkit.ConnectorsInstanceWork,
				Extra: []testkit.ConnectorsField{
					quotedField(keyThreadHorizon, testkit.ConnectorsPlantMalformedDuration),
					quotedField(keyTokenKey, config.AdminSecretKey),
				},
			}.Entry())},
			wantProblem: config.ConnectorsConfigTokenKeyIsAdminKey,
			wantKey:     entryKey(0, keyTokenKey),
			lineMarker:  keyTokenKey,
		},
		{
			name: "budget not below cycle outranks D over the horizon",
			spec: func() testkit.ConnectorsSpec {
				e := testkit.SlackInstanceSpec{Name: testkit.ConnectorsInstanceWork, TokenKey: testkit.SecretsTokenKey,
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
					return testkit.SlackInstanceSpec{Name: name, TokenKey: testkit.SecretsTokenKey,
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
