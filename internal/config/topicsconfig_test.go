package config_test

// Tests: topics.yaml, the per-owner Topic caps (SR-4.1, SR-4.4), and the
// embedding-bound constants it shares with internal/core — the path
// helper, the documented keys and defaults, every valid form, every
// invalid class with its problem text, which problem a file with
// several reports, the cap-sum rule, every form of the one error line,
// and the pin between config's and core's bound constants.
//
// Every file comes from the testkit topics.yaml fixture family
// (testkit/topics_config_fixture.go); this file holds no YAML and no
// key name, cap, size, limit, default or environment-variable name. Each
// fixture carries its own outcome (Want for a valid file; Problem, Key,
// Line and Planted for an invalid one), and the documented names,
// defaults and bound are testkit's constants.
//
// Covered here:
//   - TopicsConfigPath: the documented file name at the state-directory
//     root, beside visibility.yaml, connectors.yaml and
//     model_config.yaml, for a state directory resolved from the flag,
//     from RECALL_STATE_DIR and from the default.
//   - Valid files: absent, empty, whitespace-only, comments-only and
//     null files load every default; each key alone loads its value
//     with the others at their defaults; all five keys; a signed
//     positive value; the int64 maximum on a cap outside the sum rule;
//     the sum rule's boundary cases and the CE-15 valid scenarios.
//   - Caps come only from the file, never from an environment variable
//     spelling a key.
//   - Invalid files: every testkit invalid variant, named spelling,
//     precedence, same-class, sum-rule and CE-15 invalid fixture. Each
//     row asserts the typed error, the problem kind, key and line, the
//     exact error line (path Go-quoted, the parenthetical naming only
//     what applies), and that no planted value appears. Every problem
//     kind and every error-line form the loader produces has a row.
//   - Problem texts: the precedence order, the three topics.yaml-only
//     texts, and the first five texts equal to connectors.yaml's and
//     visibility.yaml's, compared through those loaders' own error
//     lines.
//   - The bound constants: config's copies equal internal/core's, and
//     core's equal SR-4.4's documented values.
//
// Not covered here: serve's start gate, the commands that must not read
// the file, and the testkit options that write it (cmd/recall,
// test/acceptance, testkit); the one-shot Topic CLI load (Epic 5b).

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// topicsEscapedDirName is a state-directory name holding characters Go
// quoting escapes (a tab and double quotes), so the error line's
// Go-quoted path differs from the raw one.
const topicsEscapedDirName = "state\t\"dir\""

// topicsStateDir returns a fresh state directory whose path Go quoting
// escapes.
func topicsStateDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), topicsEscapedDirName)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("create state directory: %v", err)
	}
	return dir
}

// readTopics writes f into a fresh state directory and reads it. It
// returns the state directory's topics.yaml path too.
func readTopics(t *testing.T, f testkit.TopicsConfigFixture) (string, config.TopicsConfig, error) {
	t.Helper()
	stateDir := topicsStateDir(t)
	f.Write(t, stateDir)
	cfg, err := config.ReadTopicsConfig(stateDir)
	return config.TopicsConfigPath(stateDir), cfg, err
}

// asTopicsError fails t unless err is a *config.TopicsConfigError and
// no other config file's error.
func asTopicsError(t *testing.T, err error) *config.TopicsConfigError {
	t.Helper()
	var te *config.TopicsConfigError
	if !errors.As(err, &te) {
		t.Fatalf("error = %v (%T), want *config.TopicsConfigError", err, err)
	}
	var ce *config.ConnectorsConfigError
	var ve *config.VisibilityConfigError
	if errors.As(err, &ce) || errors.As(err, &ve) {
		t.Fatalf("error %v also reads as a connectors.yaml or visibility.yaml problem", err)
	}
	return te
}

// wantTopicsLine is the documented error line for f at path:
// `topics config "<path>" invalid: <problem>`, then ` (key <key>, line
// <n>)` naming only what applies.
func wantTopicsLine(path string, f testkit.TopicsConfigFixture) string {
	var where []string
	if f.Key != "" {
		where = append(where, "key "+f.Key)
	}
	if f.Line > 0 {
		where = append(where, "line "+strconv.Itoa(f.Line))
	}
	line := "topics config " + strconv.Quote(path) + " invalid: " + f.Problem.String()
	if len(where) > 0 {
		line += " (" + strings.Join(where, ", ") + ")"
	}
	return line
}

// TestTopicsConfigPath covers each resolution of the state directory.
// It calls t.Setenv, so it is serial.
func TestTopicsConfigPath(t *testing.T) {
	flagDir := t.TempDir()
	envDir := t.TempDir()
	xdg := t.TempDir()
	cases := []struct {
		name string
		flag string
		env  string
		want string
	}{
		{name: "flag", flag: flagDir, want: flagDir},
		{name: "environment", env: envDir, want: envDir},
		{name: "default", want: filepath.Join(xdg, config.DefaultStateDirName)},
	}
	if config.TopicsConfigFileName != testkit.TopicsConfigFileName {
		t.Errorf("TopicsConfigFileName = %q, want %q", config.TopicsConfigFileName, testkit.TopicsConfigFileName)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(testkit.XDGDataHomeEnvVar, xdg)
			t.Setenv(config.StateDirEnvVar, tc.env)
			stateDir, err := config.StateDirPath(tc.flag)
			if err != nil {
				t.Fatalf("StateDirPath: %v", err)
			}
			if stateDir != tc.want {
				t.Fatalf("premise: state directory %q, want %q", stateDir, tc.want)
			}
			got := config.TopicsConfigPath(stateDir)
			if want := filepath.Join(stateDir, testkit.TopicsConfigFileName); got != want {
				t.Errorf("TopicsConfigPath = %q, want %q", got, want)
			}
			for name, sibling := range map[string]string{
				"visibility.yaml":   config.VisibilityConfigPath(stateDir),
				"connectors.yaml":   config.ConnectorsConfigPath(stateDir),
				"model_config.yaml": config.ModelConfigPath(stateDir),
			} {
				if filepath.Dir(got) != filepath.Dir(sibling) {
					t.Errorf("topics.yaml directory = %q, want %s's %q", filepath.Dir(got), name, filepath.Dir(sibling))
				}
			}

			// The reader reads the file at that path.
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatalf("create state directory: %v", err)
			}
			f := testkit.TopicsConfigOnlyKey(testkit.TopicsConfigKeyMaxTopics)
			f.Write(t, stateDir)
			cfg, err := config.ReadTopicsConfig(stateDir)
			if err != nil || cfg.File != got || testkit.TopicsCapsOf(cfg) != f.Want {
				t.Errorf("ReadTopicsConfig = %+v, %v; want %+v from %q", cfg, err, f.Want, got)
			}
		})
	}
}

// TestTopicsConfigSchema pins the keys, their order and the defaults to
// SR-4.1's table.
func TestTopicsConfigSchema(t *testing.T) {
	if got, want := config.TopicsConfigKeys(), testkit.TopicsConfigKeys(); !slices.Equal(got, want) {
		t.Errorf("TopicsConfigKeys = %q, want %q", got, want)
	}
	keys := map[string]string{
		config.TopicsKeyMaxTopics:       testkit.TopicsConfigKeyMaxTopics,
		config.TopicsKeyMaxValues:       testkit.TopicsConfigKeyMaxValues,
		config.TopicsKeyMaxStorageBytes: testkit.TopicsConfigKeyMaxStorageBytes,
		config.TopicsKeyMaxValueBytes:   testkit.TopicsConfigKeyMaxValueBytes,
		config.TopicsKeyMaxKeyBytes:     testkit.TopicsConfigKeyMaxKeyBytes,
	}
	for got, want := range keys {
		if got != want {
			t.Errorf("key constant %q, want %q", got, want)
		}
	}
	defaults := testkit.TopicsCaps{
		MaxTopics:       config.DefaultTopicsMaxTopics,
		MaxValues:       config.DefaultTopicsMaxValues,
		MaxStorageBytes: config.DefaultTopicsMaxStorageBytes,
		MaxValueBytes:   config.DefaultTopicsMaxValueBytes,
		MaxKeyBytes:     config.DefaultTopicsMaxKeyBytes,
	}
	if want := testkit.TopicsConfigDefaults(); defaults != want {
		t.Errorf("Default* constants = %+v, want %+v", defaults, want)
	}
}

// TestTopicsEmbeddingBoundConstants pins config's copies of B and the
// overhead to internal/core's, the source of truth, and core's to
// SR-4.4's documented values. Changing either copy fails here.
func TestTopicsEmbeddingBoundConstants(t *testing.T) {
	cases := []struct {
		name               string
		config, core, docs int64
	}{
		{"bound", config.TopicsEmbeddingBound, core.TopicEmbeddingBound, testkit.TopicsDocumentedEmbeddingBound},
		{"overhead", config.TopicsEmbeddingOverhead, core.TopicEmbeddingOverhead, testkit.TopicsDocumentedEmbeddingOverhead},
	}
	for _, tc := range cases {
		if tc.config != tc.core {
			t.Errorf("config's %s = %d, want core's %d", tc.name, tc.config, tc.core)
		}
		if tc.core != tc.docs {
			t.Errorf("core's %s = %d, want the documented %d", tc.name, tc.core, tc.docs)
		}
	}
}

func TestTopicsConfigValid(t *testing.T) {
	for _, f := range testkit.AllTopicsConfigValidFixtures() {
		t.Run(f.Name, func(t *testing.T) {
			path, cfg, err := readTopics(t, f)
			if err != nil {
				t.Fatalf("ReadTopicsConfig: %v", err)
			}
			if cfg.File != path {
				t.Errorf("File = %q, want %q", cfg.File, path)
			}
			if got := testkit.TopicsCapsOf(cfg); got != f.Want {
				t.Errorf("caps = %+v, want %+v", got, f.Want)
			}

			// The bytes-only parser agrees with the reader.
			if !f.Absent {
				parsed, err := config.ParseTopicsConfig(path, f.Data)
				if err != nil || parsed != cfg {
					t.Errorf("ParseTopicsConfig = %+v, %v; want the reader's %+v", parsed, err, cfg)
				}
			}
		})
	}
}

// TestTopicsConfigIgnoresEnvironment sets every environment-variable
// spelling of each key to that key's planted value, and checks the caps
// still come only from the file. It calls t.Setenv, so it is serial.
func TestTopicsConfigIgnoresEnvironment(t *testing.T) {
	planted := testkit.TopicsConfigPlantedCaps()
	for _, key := range testkit.TopicsConfigKeys() {
		for _, name := range testkit.TopicsConfigEnvNames(key) {
			t.Setenv(name, strconv.FormatInt(planted.Cap(key), 10))
		}
	}
	for _, f := range []testkit.TopicsConfigFixture{
		testkit.TopicsConfigAbsent(),
		testkit.TopicsConfigOnlyKey(testkit.TopicsConfigKeyMaxValueBytes),
	} {
		t.Run(f.Name, func(t *testing.T) {
			_, cfg, err := readTopics(t, f)
			if err != nil {
				t.Fatalf("ReadTopicsConfig: %v", err)
			}
			if got := testkit.TopicsCapsOf(cfg); got != f.Want {
				t.Errorf("caps = %+v, want the file's %+v", got, f.Want)
			}
		})
	}
}

// topicsInvalidGroups are every invalid fixture, by group.
func topicsInvalidGroups() []struct {
	group    string
	fixtures []testkit.TopicsConfigFixture
} {
	var sumRule, ce15 []testkit.TopicsConfigFixture
	for _, f := range testkit.TopicsConfigSumRuleFixtures() {
		if !f.Valid() {
			sumRule = append(sumRule, f)
		}
	}
	for _, f := range testkit.TopicsConfigCE15Scenarios() {
		if !f.Valid() {
			ce15 = append(ce15, f)
		}
	}
	return []struct {
		group    string
		fixtures []testkit.TopicsConfigFixture
	}{
		{"class", testkit.AllTopicsConfigInvalidFixtures()},
		{"unparsable", testkit.TopicsConfigUnparsableSpellings()},
		{"wrong-type", testkit.TopicsConfigWrongTypeSpellings()},
		{"empty-value", testkit.TopicsConfigEmptyValueSpellings()},
		{"too-large", testkit.TopicsConfigTooLargeSpellings()},
		{"not-positive", testkit.TopicsConfigNotPositiveSpellings()},
		{"precedence", testkit.TopicsConfigPrecedenceFixtures()},
		{"same-class", testkit.TopicsConfigSameClassFixtures()},
		{"sum-rule", sumRule},
		{"ce15", ce15},
	}
}

// Forms of the error line's parenthetical.
const (
	topicsFormKeyAndLine = "key and line"
	topicsFormLineOnly   = "line only"
	topicsFormKeyOnly    = "key only"
	topicsFormNothing    = "nothing"
)

func topicsLineForm(key string, line int) string {
	switch {
	case key != "" && line > 0:
		return topicsFormKeyAndLine
	case line > 0:
		return topicsFormLineOnly
	case key != "":
		return topicsFormKeyOnly
	}
	return topicsFormNothing
}

func TestTopicsConfigInvalid(t *testing.T) {
	covered := map[config.TopicsConfigProblem]bool{}
	forms := map[string]bool{}
	for _, g := range topicsInvalidGroups() {
		if len(g.fixtures) == 0 {
			t.Errorf("group %s has no fixtures", g.group)
		}
		for _, f := range g.fixtures {
			if f.Valid() {
				t.Fatalf("premise: %s/%s has no problem", g.group, f.Name)
			}
			covered[f.Problem] = true
			forms[topicsLineForm(f.Key, f.Line)] = true
			t.Run(g.group+"/"+f.Name, func(t *testing.T) {
				path, cfg, err := readTopics(t, f)
				if err == nil {
					t.Fatalf("ReadTopicsConfig accepted the file: %+v", cfg)
				}
				te := asTopicsError(t, err)
				want := config.TopicsConfigError{Path: path, Problem: f.Problem, Key: f.Key, Line: f.Line}
				if *te != want {
					t.Errorf("error = %+v, want %+v", *te, want)
				}

				msg := err.Error()
				if wantLine := wantTopicsLine(path, f); msg != wantLine {
					t.Errorf("error line\n got %q\nwant %q", msg, wantLine)
				}
				if msg != config.FormatTopicsConfigError(te) {
					t.Errorf("Error() = %q, want the formatter's %q", msg, config.FormatTopicsConfigError(te))
				}
				if strings.Contains(msg, path) || strings.ContainsAny(msg, "\t\n") {
					t.Errorf("error %q holds the raw path or a control character, want the Go-quoted path on one line", msg)
				}
				// The quoted path is test-owned and may hold any digits;
				// every other part must hold no planted value.
				rest := strings.Replace(msg, strconv.Quote(path), "", 1)
				for _, p := range f.Planted {
					if strings.Contains(rest, p) {
						t.Errorf("error %q echoes the file value %q", msg, p)
					}
				}

				// The bytes-only parser reports the same problem.
				if !f.Directory {
					_, perr := config.ParseTopicsConfig(path, f.Data)
					if pe := asTopicsError(t, perr); *pe != *te {
						t.Errorf("ParseTopicsConfig = %+v, want the reader's %+v", *pe, *te)
					}
				}
			})
		}
	}

	for _, p := range config.TopicsConfigProblems() {
		if !covered[p] {
			t.Errorf("problem kind %v has no invalid row", p)
		}
	}
	// No class yields a key without a line, so the key-only form has no
	// row; every other form does.
	for _, form := range []string{topicsFormKeyAndLine, topicsFormLineOnly, topicsFormNothing} {
		if !forms[form] {
			t.Errorf("no row yields the %s error-line form", form)
		}
	}
}

// TestTopicsConfigInvalidFixturesInPrecedenceOrder pins
// AllTopicsConfigInvalidFixtures: at least one fixture per problem kind,
// listed in the loader's precedence order.
func TestTopicsConfigInvalidFixturesInPrecedenceOrder(t *testing.T) {
	order := config.TopicsConfigProblems()
	last := -1
	for _, f := range testkit.AllTopicsConfigInvalidFixtures() {
		i := slices.Index(order, f.Problem)
		if i < last {
			t.Errorf("%s (%v) is listed after a lower-precedence kind", f.Name, f.Problem)
		}
		last = i
	}
}

// topicsProblemText returns the problem text of a config error line:
// the text after "invalid: ", up to the parenthetical.
func topicsProblemText(t *testing.T, line string) string {
	t.Helper()
	_, after, ok := strings.Cut(line, " invalid: ")
	if !ok {
		t.Fatalf("error line %q has no problem text", line)
	}
	text, _, _ := strings.Cut(after, " (")
	return text
}

// TestTopicsConfigProblems pins the kinds: their precedence order, the
// three texts only topics.yaml has, and the five it shares with
// connectors.yaml and visibility.yaml, read off each loader's own error
// line for a file of that class.
func TestTopicsConfigProblems(t *testing.T) {
	wantOrder := []config.TopicsConfigProblem{
		config.TopicsConfigFileUnreadable,
		config.TopicsConfigUnparsable,
		config.TopicsConfigUnknownKey,
		config.TopicsConfigWrongType,
		config.TopicsConfigEmptyValue,
		config.TopicsConfigTooLarge,
		config.TopicsConfigNotPositive,
		config.TopicsConfigOverEmbeddingBound,
	}
	if got := config.TopicsConfigProblems(); !slices.Equal(got, wantOrder) {
		t.Errorf("TopicsConfigProblems = %v, want %v", got, wantOrder)
	}
	labels := map[string]config.TopicsConfigProblem{}
	for _, p := range wantOrder {
		if other, dup := labels[p.String()]; dup {
			t.Errorf("kinds %d and %d share the text %q", int(other), int(p), p.String())
		}
		labels[p.String()] = p
	}

	sumText := testkit.TopicsConfigKeyMaxKeyBytes + " + " + testkit.TopicsConfigKeyMaxValueBytes + " + " +
		strconv.Itoa(core.TopicEmbeddingOverhead) + " exceeds the " + strconv.Itoa(core.TopicEmbeddingBound) + "-byte embedding bound"
	for kind, want := range map[config.TopicsConfigProblem]string{
		config.TopicsConfigTooLarge:           "whole number too large",
		config.TopicsConfigNotPositive:        "not positive",
		config.TopicsConfigOverEmbeddingBound: sumText,
	} {
		if got := kind.String(); got != want {
			t.Errorf("%d text = %q, want %q", int(kind), got, want)
		}
	}

	shared := []struct {
		topics     testkit.TopicsConfigFixture
		connectors testkit.ConnectorsFixture
		visibility testkit.VisibilityFixture
	}{
		{testkit.TopicsConfigInvalidUnreadable(), testkit.ConnectorsInvalidUnreadable(), testkit.VisibilityInvalidUnreadable()},
		{testkit.TopicsConfigInvalidUnparsable(), testkit.ConnectorsInvalidUnparsable(), testkit.VisibilityInvalidUnparsable()},
		{testkit.TopicsConfigInvalidUnknownKey(), testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityInvalidUnknownKey()},
		{testkit.TopicsConfigInvalidWrongType(), testkit.ConnectorsInvalidWrongType(), testkit.VisibilityInvalidWrongType()},
		{testkit.TopicsConfigInvalidEmptyValue(), testkit.ConnectorsInvalidEmptyValue(), testkit.VisibilityInvalidEmptyValue()},
	}
	for _, s := range shared {
		t.Run(s.topics.Name, func(t *testing.T) {
			dir := t.TempDir()
			s.topics.Write(t, dir)
			s.connectors.Write(t, dir)
			s.visibility.Write(t, dir)
			_, terr := config.ReadTopicsConfig(dir)
			_, cerr := config.LoadConnectorsConfig(dir, nil)
			_, verr := config.ReadVisibilityConfig(dir)
			for name, err := range map[string]error{"topics.yaml": terr, "connectors.yaml": cerr, "visibility.yaml": verr} {
				if err == nil {
					t.Fatalf("premise: %s fixture loaded", name)
				}
			}
			got := topicsProblemText(t, terr.Error())
			if got != s.topics.Problem.String() {
				t.Errorf("topics.yaml line %q, want the problem %q", terr.Error(), s.topics.Problem.String())
			}
			for name, err := range map[string]error{"connectors.yaml": cerr, "visibility.yaml": verr} {
				if other := topicsProblemText(t, err.Error()); other != got {
					t.Errorf("topics.yaml text %q, want %s's %q", got, name, other)
				}
			}
		})
	}
}
