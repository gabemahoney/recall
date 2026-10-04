package config_test

// Tests: the supervisor config (SR-3.5, SR-18.5) — its path helper,
// defaults, validation classes, refusal line and tracked template.
//
// Every config file comes from the testkit builder
// (testkit.WriteSupervisorConfig); this file holds no supervisor YAML.
// Each test pins RECALL_STATE_DIR, XDG_DATA_HOME, HOME and
// XDG_CONFIG_HOME to test-owned values, so nothing here resolves a
// developer's real config or state directory.
//
// Covered here:
//   - SupervisorConfigPath: both XDG_CONFIG_HOME branches, and that it
//     creates nothing; SupervisorConfigPathIn: pure, and agrees with it.
//   - Defaults: every documented default, staleness as three times an
//     explicit interval, log_dir inside the resolved state directory, and
//     a default state directory that cannot be resolved.
//   - Every key honoured, and the accepted boundaries (ports 1 and 65535,
//     staleness one nanosecond above the interval).
//   - Validation: one row per refused testkit variant, at least one per
//     class; each gives exactly one fixed-form line naming the file and
//     the class label, never the variant's sentinel.
//   - The deploy template: loads to the defaults, documents every key,
//     holds no user-specific path and no secret-shaped key.
//
// Not covered here: that a refused config starts no child (the supervisor
// tests) and the respawn loop's backoff on refusal (the loop tests).

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
	"gopkg.in/yaml.v3"
)

// Documented defaults (SR-3.5), pinned here rather than read back from
// the constants under test.
const (
	documentedMCPPort           = 7318
	documentedReadinessBound    = 5 * time.Minute
	documentedHeartbeatInterval = 10 * time.Second
	documentedStalenessFactor   = 3
	documentedLogDirName        = "logs"
)

// documentedLabels is each class's operator-facing label.
var documentedLabels = map[config.SupervisorConfigClass]string{
	config.SupervisorConfigFileMissing:               "file missing",
	config.SupervisorConfigFileUnreadable:            "file unreadable",
	config.SupervisorConfigUnparsable:                "not parsable as YAML",
	config.SupervisorConfigUnknownKey:                "unknown key",
	config.SupervisorConfigWrongType:                 "value of the wrong type",
	config.SupervisorConfigEmptyValue:                "empty value",
	config.SupervisorConfigPathNotAbsolute:           "path not absolute",
	config.SupervisorConfigPortOutOfRange:            "port outside 1-65535",
	config.SupervisorConfigMalformedDuration:         "malformed duration",
	config.SupervisorConfigNonPositiveDuration:       "duration not positive",
	config.SupervisorConfigStalenessNotAboveInterval: "heartbeat_staleness not greater than heartbeat_interval",
}

// pinSupervisorEnv points every variable the path helper and the state
// directory default read at test-owned values, and returns the pinned
// RECALL_STATE_DIR.
func pinSupervisorEnv(t *testing.T) string {
	t.Helper()
	stateDir := filepath.Join(t.TempDir(), "env-state")
	t.Setenv(config.StateDirEnvVar, stateDir)
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("HOME", t.TempDir())
	t.Setenv(config.ConfigHomeEnvVar, t.TempDir())
	return stateDir
}

// loadFixture writes variant v, points the path helper at it and loads
// the file the helper resolves.
func loadFixture(t *testing.T, v testkit.SupervisorConfigVariant) (testkit.SupervisorConfigFixture, config.SupervisorConfig, error) {
	t.Helper()
	f := testkit.WriteSupervisorConfig(t, v)
	f.Setenv(t)
	path, err := config.SupervisorConfigPath()
	if err != nil {
		t.Fatalf("SupervisorConfigPath: %v", err)
	}
	if path != f.Path {
		t.Fatalf("SupervisorConfigPath = %q, want the fixture's %q", path, f.Path)
	}
	cfg, err := config.LoadSupervisorConfig(path)
	return f, cfg, err
}

// documentedDefaults is the config a file with no keys loads to.
func documentedDefaults(stateDir string) config.SupervisorConfig {
	return config.SupervisorConfig{
		Serve:              config.SupervisorServeConfig{StateDir: stateDir, MCPPort: documentedMCPPort},
		ReadinessBound:     documentedReadinessBound,
		HeartbeatInterval:  documentedHeartbeatInterval,
		HeartbeatStaleness: documentedStalenessFactor * documentedHeartbeatInterval,
		LogDir:             filepath.Join(stateDir, documentedLogDirName),
	}
}

func TestSupervisorConfigPath(t *testing.T) {
	cases := []struct {
		name string
		// configHome sets XDG_CONFIG_HOME under base; unset when it
		// returns ok=false.
		configHome func(base string) (string, bool)
		want       func(base, home string) string
	}{
		{
			name:       "XDG_CONFIG_HOME set",
			configHome: func(base string) (string, bool) { return filepath.Join(base, "xdg-config"), true },
			want: func(base, _ string) string {
				return filepath.Join(base, "xdg-config", "recall", "supervisor.yaml")
			},
		},
		{
			name:       "XDG_CONFIG_HOME empty",
			configHome: func(string) (string, bool) { return "", true },
			want: func(_, home string) string {
				return filepath.Join(home, ".config", "recall", "supervisor.yaml")
			},
		},
		{
			name:       "XDG_CONFIG_HOME unset",
			configHome: func(string) (string, bool) { return "", false },
			want: func(_, home string) string {
				return filepath.Join(home, ".config", "recall", "supervisor.yaml")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSupervisorEnv(t)
			// base and home do not exist: the helper must not need them,
			// and must not create them.
			base := filepath.Join(t.TempDir(), "absent-base")
			home := filepath.Join(t.TempDir(), "absent-home")
			t.Setenv("HOME", home)
			value, set := tc.configHome(base)
			t.Setenv(config.ConfigHomeEnvVar, value)
			if !set {
				if err := os.Unsetenv(config.ConfigHomeEnvVar); err != nil {
					t.Fatalf("unset %s: %v", config.ConfigHomeEnvVar, err)
				}
			}

			got, err := config.SupervisorConfigPath()
			if err != nil {
				t.Fatalf("SupervisorConfigPath: %v", err)
			}
			if want := tc.want(base, home); got != want {
				t.Fatalf("SupervisorConfigPath = %q, want %q", got, want)
			}
			for _, dir := range []string{base, home} {
				if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("SupervisorConfigPath touched the filesystem: %q exists (err %v)", dir, err)
				}
			}
		})
	}
}

// TestSupervisorConfigPathIn: the pure helper spells the documented path
// under any config home, reads no environment, creates nothing, and agrees
// with SupervisorConfigPath when XDG_CONFIG_HOME names the same home.
func TestSupervisorConfigPathIn(t *testing.T) {
	pinSupervisorEnv(t)
	home := filepath.Join(t.TempDir(), "absent-config-home")
	want := filepath.Join(home, "recall", "supervisor.yaml")

	// XDG_CONFIG_HOME points elsewhere: the pure helper must ignore it.
	if got := config.SupervisorConfigPathIn(home); got != want {
		t.Fatalf("SupervisorConfigPathIn(%q) = %q, want %q", home, got, want)
	}
	if _, err := os.Lstat(home); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SupervisorConfigPathIn touched the filesystem: %q exists (err %v)", home, err)
	}

	t.Setenv(config.ConfigHomeEnvVar, home)
	resolved, err := config.SupervisorConfigPath()
	if err != nil {
		t.Fatalf("SupervisorConfigPath: %v", err)
	}
	if resolved != want {
		t.Fatalf("SupervisorConfigPath = %q, want SupervisorConfigPathIn's %q", resolved, want)
	}
}

func TestLoadSupervisorConfig_Defaults(t *testing.T) {
	cases := []struct {
		name    string
		variant testkit.SupervisorConfigVariant
		// want builds the expected config from the fixture and the
		// pinned RECALL_STATE_DIR.
		want func(f testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig
	}{
		{
			name:    "comments only: every default, state dir from RECALL_STATE_DIR",
			variant: testkit.SupervisorVariantNoKeys,
			want: func(_ testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig {
				return documentedDefaults(envStateDir)
			},
		},
		{
			name:    "empty file: every default",
			variant: testkit.SupervisorVariantEmptyFile,
			want: func(_ testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig {
				return documentedDefaults(envStateDir)
			},
		},
		{
			name:    "state_dir only: log_dir defaults inside it",
			variant: testkit.SupervisorVariantMinimal,
			want: func(f testkit.SupervisorConfigFixture, _ string) config.SupervisorConfig {
				return documentedDefaults(f.StateDir)
			},
		},
		{
			name:    "explicit interval, no staleness: three intervals",
			variant: testkit.SupervisorVariantIntervalOnly,
			want: func(f testkit.SupervisorConfigFixture, _ string) config.SupervisorConfig {
				want := documentedDefaults(f.StateDir)
				want.HeartbeatInterval = testkit.SupervisorFixtureHeartbeatInterval
				want.HeartbeatStaleness = documentedStalenessFactor * testkit.SupervisorFixtureHeartbeatInterval
				return want
			},
		},
		{
			name:    "deploy template: every default",
			variant: testkit.SupervisorVariantTemplate,
			want: func(_ testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig {
				return documentedDefaults(envStateDir)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			envStateDir := pinSupervisorEnv(t)
			f, got, err := loadFixture(t, tc.variant)
			if err != nil {
				t.Fatalf("LoadSupervisorConfig(%s): %v", tc.variant, err)
			}
			if want := tc.want(f, envStateDir); !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadSupervisorConfig(%s) =\n  %+v\nwant\n  %+v", tc.variant, got, want)
			}
		})
	}
}

// TestLoadSupervisorConfig_DefaultStateDir covers the state directory
// default when serve.state_dir is absent: recall's state-directory rules,
// made absolute, and a one-line non-class error when nothing resolves.
func TestLoadSupervisorConfig_DefaultStateDir(t *testing.T) {
	t.Run("XDG_DATA_HOME when RECALL_STATE_DIR is empty", func(t *testing.T) {
		pinSupervisorEnv(t)
		dataHome := t.TempDir()
		t.Setenv(config.StateDirEnvVar, "")
		t.Setenv("XDG_DATA_HOME", dataHome)
		_, got, err := loadFixture(t, testkit.SupervisorVariantNoKeys)
		if err != nil {
			t.Fatalf("LoadSupervisorConfig: %v", err)
		}
		if want := documentedDefaults(filepath.Join(dataHome, "recall")); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("relative RECALL_STATE_DIR made absolute", func(t *testing.T) {
		pinSupervisorEnv(t)
		const relative = "relative-state"
		t.Setenv(config.StateDirEnvVar, relative)
		_, got, err := loadFixture(t, testkit.SupervisorVariantNoKeys)
		if err != nil {
			t.Fatalf("LoadSupervisorConfig: %v", err)
		}
		abs, err := filepath.Abs(relative)
		if err != nil {
			t.Fatalf("filepath.Abs: %v", err)
		}
		if want := documentedDefaults(abs); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("nothing resolvable: one-line error, not a class", func(t *testing.T) {
		pinSupervisorEnv(t)
		f := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantNoKeys)
		t.Setenv(config.StateDirEnvVar, "")
		t.Setenv("HOME", "")
		_, err := config.LoadSupervisorConfig(f.Path)
		if err == nil {
			t.Fatal("LoadSupervisorConfig succeeded with no resolvable state directory")
		}
		var classErr *config.SupervisorConfigError
		if errors.As(err, &classErr) {
			t.Fatalf("got class refusal %q, want the unresolvable-state-dir error", err)
		}
		if msg := err.Error(); strings.ContainsAny(msg, "\r\n") || !strings.Contains(msg, f.Path) {
			t.Fatalf("error %q: want one line naming %q", msg, f.Path)
		}
	})
}

// TestLoadSupervisorConfig_Accepted covers every key honoured and the
// accepted boundaries.
func TestLoadSupervisorConfig_Accepted(t *testing.T) {
	cases := []struct {
		variant       testkit.SupervisorConfigVariant
		wantPort      int
		wantStaleness time.Duration
	}{
		{testkit.SupervisorVariantFull, testkit.SupervisorFixtureMCPPort, testkit.SupervisorFixtureHeartbeatStaleness},
		{testkit.SupervisorVariantPortLowest, 1, testkit.SupervisorFixtureHeartbeatStaleness},
		{testkit.SupervisorVariantPortHighest, 65535, testkit.SupervisorFixtureHeartbeatStaleness},
		{testkit.SupervisorVariantStalenessJustAbove, testkit.SupervisorFixtureMCPPort, testkit.SupervisorFixtureHeartbeatInterval + time.Nanosecond},
	}
	for _, tc := range cases {
		t.Run(tc.variant.String(), func(t *testing.T) {
			pinSupervisorEnv(t)
			f, got, err := loadFixture(t, tc.variant)
			if err != nil {
				t.Fatalf("LoadSupervisorConfig(%s): %v", tc.variant, err)
			}
			want := config.SupervisorConfig{
				Serve:              config.SupervisorServeConfig{StateDir: f.StateDir, MCPPort: tc.wantPort},
				ReadinessBound:     testkit.SupervisorFixtureReadinessBound,
				HeartbeatInterval:  testkit.SupervisorFixtureHeartbeatInterval,
				HeartbeatStaleness: tc.wantStaleness,
				LogDir:             f.LogDir,
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadSupervisorConfig(%s) =\n  %+v\nwant\n  %+v", tc.variant, got, want)
			}
		})
	}
}

// TestLoadSupervisorConfig_Refusals: one row per refused testkit variant.
// Each yields its class and exactly one fixed-form line naming the file
// and the class label, never the variant's planted sentinel.
func TestLoadSupervisorConfig_Refusals(t *testing.T) {
	covered := map[config.SupervisorConfigClass]bool{}
	sentinels := map[string]testkit.SupervisorConfigVariant{}
	for _, tc := range testkit.SupervisorConfigRefusalCases {
		covered[tc.Class] = true
		t.Run(tc.Variant.String(), func(t *testing.T) {
			pinSupervisorEnv(t)
			f, cfg, err := loadFixture(t, tc.Variant)
			var refusal *config.SupervisorConfigError
			if !errors.As(err, &refusal) {
				t.Fatalf("LoadSupervisorConfig(%s) = (%+v, %v), want a *SupervisorConfigError", tc.Variant, cfg, err)
			}
			if refusal.Class != tc.Class || refusal.Path != f.Path {
				t.Fatalf("refusal = {Path: %q, Class: %v}, want {Path: %q, Class: %v}", refusal.Path, refusal.Class, f.Path, tc.Class)
			}
			if !reflect.DeepEqual(cfg, config.SupervisorConfig{}) {
				t.Fatalf("refused load returned a non-zero config %+v", cfg)
			}

			line := err.Error()
			want := "supervisor config " + strconv.Quote(f.Path) + " refused: " + documentedLabels[tc.Class]
			if line != want {
				t.Fatalf("refusal line\n  %q\nwant\n  %q", line, want)
			}
			if got := config.SupervisorConfigRefusal(f.Path, tc.Class); got != line {
				t.Fatalf("SupervisorConfigRefusal = %q, want the error's line %q", got, line)
			}
			if f.Sentinel == "" {
				return
			}
			if data, _ := os.ReadFile(f.Path); !strings.Contains(string(data), f.Sentinel) {
				t.Fatalf("variant %s does not plant its sentinel %q in the file", tc.Variant, f.Sentinel)
			}
			if strings.Contains(line, f.Sentinel) {
				t.Fatalf("refusal line %q echoes the configured sentinel %q", line, f.Sentinel)
			}
			if prev, dup := sentinels[f.Sentinel]; dup {
				t.Fatalf("variants %s and %s share sentinel %q", prev, tc.Variant, f.Sentinel)
			}
			sentinels[f.Sentinel] = tc.Variant
		})
	}
	for _, class := range config.SupervisorConfigClasses() {
		if !covered[class] {
			t.Errorf("class %q has no refused variant in testkit.SupervisorConfigRefusalCases", class)
		}
		if class.String() != documentedLabels[class] {
			t.Errorf("class %d label = %q, want %q", int(class), class.String(), documentedLabels[class])
		}
	}
	if got, want := len(config.SupervisorConfigClasses()), len(documentedLabels); got != want {
		t.Errorf("SupervisorConfigClasses has %d classes, want the %d documented", got, want)
	}
}

// TestLoadSupervisorConfig_RefusalPathIsOneLine: a path holding a newline
// still gives a one-line refusal.
func TestLoadSupervisorConfig_RefusalPathIsOneLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "line\nbreak", "supervisor.yaml")
	_, err := config.LoadSupervisorConfig(path)
	var refusal *config.SupervisorConfigError
	if !errors.As(err, &refusal) || refusal.Class != config.SupervisorConfigFileMissing {
		t.Fatalf("LoadSupervisorConfig(missing) = %v, want a file-missing refusal", err)
	}
	if strings.ContainsAny(err.Error(), "\r\n") {
		t.Fatalf("refusal %q spans more than one line", err.Error())
	}
}

// templateCommentedKey matches a commented-out key line in the template.
var templateCommentedKey = regexp.MustCompile(`(?m)^\s*#\s*([a-z_]+):`)

// secretShapedKey matches a key name that suggests a credential.
var secretShapedKey = regexp.MustCompile(`(?i)token|secret|passw|credential|api_?key|auth|private`)

// TestSupervisorConfigTemplate_Content: the template documents every key
// (live or commented out), names no secret-shaped key and holds no
// user-specific path. Loading it is covered in the defaults table.
func TestSupervisorConfigTemplate_Content(t *testing.T) {
	tmpl := deploy.SupervisorConfigTemplate()

	keys := map[string]bool{}
	var root yaml.Node
	if err := yaml.Unmarshal(tmpl, &root); err != nil {
		t.Fatalf("template is not YAML: %v", err)
	}
	var collect func(n *yaml.Node)
	collect = func(n *yaml.Node) {
		for i, c := range n.Content {
			if n.Kind == yaml.MappingNode && i%2 == 0 {
				keys[c.Value] = true
			}
			collect(c)
		}
	}
	collect(&root)
	for _, m := range templateCommentedKey.FindAllSubmatch(tmpl, -1) {
		keys[string(m[1])] = true
	}

	for _, key := range []string{"serve", "state_dir", "mcp_port", "readiness_bound", "heartbeat_interval", "heartbeat_staleness", "log_dir"} {
		if !keys[key] {
			t.Errorf("template does not document key %q", key)
		}
	}
	for key := range keys {
		if secretShapedKey.MatchString(key) {
			t.Errorf("template names secret-shaped key %q", key)
		}
	}

	text := string(tmpl)
	// The per-user home roots of Linux, macOS and root, each as a
	// "/<root>/" path fragment. Built from the bare names so no tracked
	// file spells a home-directory path.
	var userSpecific []string
	for _, root := range []string{"home", "Users", "root"} {
		userSpecific = append(userSpecific, "/"+root+"/")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" && home != "/" {
		userSpecific = append(userSpecific, home)
	}
	for _, s := range userSpecific {
		if strings.Contains(text, s) {
			t.Errorf("template holds user-specific path fragment %q", s)
		}
	}
}
