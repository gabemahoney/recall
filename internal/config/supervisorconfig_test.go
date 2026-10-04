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
//   - Defaults: every documented default (sidecar ports 8080 and 8081,
//     no device, runtime_lib_dir or args), staleness as three times an
//     explicit interval, log_dir inside the resolved state directory, and
//     a default state directory that cannot be resolved.
//   - Every key honoured, and the accepted boundaries (ports 1 and 65535,
//     staleness one nanosecond above the interval), GPU- and MIG-form
//     devices, an empty args list, a runtime_lib_dir holding
//     libcuda.so* only in a subdirectory or other libraries directly, and
//     a quoted model_id with whitespace around it (stored trimmed).
//   - Validation: one row per refused testkit variant, at least one per
//     class (serve-only and comments-only files lack required keys;
//     libcuda.so* directly in runtime_lib_dir; model_id starting with /,
//     . or ~, also after leading whitespace; ...); each gives exactly one fixed-form line naming the
//     file and the class label, never the variant's sentinel.
//   - The deploy template: refused verbatim (empty required values, a
//     refusal row), accepted once filled in (a defaults row); documents
//     every key; holds no user-specific path, device UUID or
//     secret-shaped key.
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
	documentedEmbedderPort      = 8080
	documentedChunkerPort       = 8081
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
	config.SupervisorConfigRequiredKeyMissing:        "required key missing",
	config.SupervisorConfigModelIDLocalPath:          "embedder.model_id is a local path, not a hub model ID",
	config.SupervisorConfigDeviceMalformed:           "embedder.device not a GPU or MIG UUID",
	config.SupervisorConfigPortsNotDistinct:          "serve.mcp_port, embedder.port and chunker.port not distinct",
	config.SupervisorConfigRuntimeLibDirHoldsLibcuda: "embedder.runtime_lib_dir directly holds a libcuda.so* entry",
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

// documentedDefaults is the config a file holding only f's sidecar keys
// loads to: f's written sidecar values, every other key at its documented
// default (a sidecar port f leaves out at its default too).
func documentedDefaults(stateDir string, f testkit.SupervisorConfigFixture) config.SupervisorConfig {
	embedder, chunker := f.Embedder, f.Chunker
	if embedder.Port == 0 {
		embedder.Port = documentedEmbedderPort
	}
	if chunker.Port == 0 {
		chunker.Port = documentedChunkerPort
	}
	return config.SupervisorConfig{
		Serve:              config.SupervisorServeConfig{StateDir: stateDir, MCPPort: documentedMCPPort},
		Embedder:           embedder,
		Chunker:            chunker,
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
			name:    "required keys only: every default, sidecar ports 8080 and 8081, no device, lib dir or args",
			variant: testkit.SupervisorVariantRequiredOnly,
			want: func(f testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig {
				return config.SupervisorConfig{
					Serve: config.SupervisorServeConfig{StateDir: envStateDir, MCPPort: documentedMCPPort},
					Embedder: config.SupervisorEmbedderConfig{
						Binary:  f.Embedder.Binary,
						Model:   f.Embedder.Model,
						ModelID: testkit.SupervisorFixtureModelID,
						Port:    documentedEmbedderPort,
					},
					Chunker: config.SupervisorChunkerConfig{
						Binary: f.Chunker.Binary,
						Model:  f.Chunker.Model,
						Port:   documentedChunkerPort,
					},
					ReadinessBound:     documentedReadinessBound,
					HeartbeatInterval:  documentedHeartbeatInterval,
					HeartbeatStaleness: documentedStalenessFactor * documentedHeartbeatInterval,
					LogDir:             filepath.Join(envStateDir, documentedLogDirName),
				}
			},
		},
		{
			name:    "state_dir and sidecars only: log_dir defaults inside it",
			variant: testkit.SupervisorVariantMinimal,
			want: func(f testkit.SupervisorConfigFixture, _ string) config.SupervisorConfig {
				return documentedDefaults(f.StateDir, f)
			},
		},
		{
			name:    "explicit interval, no staleness: three intervals",
			variant: testkit.SupervisorVariantIntervalOnly,
			want: func(f testkit.SupervisorConfigFixture, _ string) config.SupervisorConfig {
				want := documentedDefaults(f.StateDir, f)
				want.HeartbeatInterval = testkit.SupervisorFixtureHeartbeatInterval
				want.HeartbeatStaleness = documentedStalenessFactor * testkit.SupervisorFixtureHeartbeatInterval
				return want
			},
		},
		{
			name:    "deploy template filled in: accepted, every default",
			variant: testkit.SupervisorVariantTemplateFilled,
			want: func(f testkit.SupervisorConfigFixture, envStateDir string) config.SupervisorConfig {
				return documentedDefaults(envStateDir, f)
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
		f, got, err := loadFixture(t, testkit.SupervisorVariantRequiredOnly)
		if err != nil {
			t.Fatalf("LoadSupervisorConfig: %v", err)
		}
		if want := documentedDefaults(filepath.Join(dataHome, "recall"), f); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("relative RECALL_STATE_DIR made absolute", func(t *testing.T) {
		pinSupervisorEnv(t)
		const relative = "relative-state"
		t.Setenv(config.StateDirEnvVar, relative)
		f, got, err := loadFixture(t, testkit.SupervisorVariantRequiredOnly)
		if err != nil {
			t.Fatalf("LoadSupervisorConfig: %v", err)
		}
		abs, err := filepath.Abs(relative)
		if err != nil {
			t.Fatalf("filepath.Abs: %v", err)
		}
		if want := documentedDefaults(abs, f); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("nothing resolvable: one-line error, not a class", func(t *testing.T) {
		pinSupervisorEnv(t)
		f := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantRequiredOnly)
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
// accepted boundaries and forms. Each row adjusts the full variant's
// expected config, which is built from the testkit constants (paths from
// the fixture's test-owned root).
func TestLoadSupervisorConfig_Accepted(t *testing.T) {
	cases := []struct {
		variant testkit.SupervisorConfigVariant
		// adjust changes the full variant's expectation for this row.
		adjust func(t *testing.T, f testkit.SupervisorConfigFixture, want *config.SupervisorConfig)
	}{
		{testkit.SupervisorVariantFull, nil},
		{testkit.SupervisorVariantPortLowest, func(_ *testing.T, _ testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			want.Serve.MCPPort = 1
		}},
		{testkit.SupervisorVariantPortHighest, func(_ *testing.T, _ testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			want.Serve.MCPPort = 65535
		}},
		{testkit.SupervisorVariantStalenessJustAbove, func(_ *testing.T, _ testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			want.HeartbeatStaleness = testkit.SupervisorFixtureHeartbeatInterval + time.Nanosecond
		}},
		{testkit.SupervisorVariantMIGDevice, func(_ *testing.T, _ testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			want.Embedder.Device = testkit.SupervisorFixtureMIGDevice
		}},
		{testkit.SupervisorVariantEmptyArgs, func(_ *testing.T, _ testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			want.Embedder.Args, want.Chunker.Args = nil, nil
		}},
		// The full row's want already holds the trimmed model_id; this
		// adjust only proves the file holds it padded.
		{testkit.SupervisorVariantModelIDPadded, func(t *testing.T, f testkit.SupervisorConfigFixture, _ *config.SupervisorConfig) {
			padded := strconv.Quote("  " + testkit.SupervisorFixtureModelID + "  ")
			if data, err := os.ReadFile(f.Path); err != nil || !strings.Contains(string(data), padded) {
				t.Fatalf("variant %s does not write model_id as %s (read error %v)", f.Variant, padded, err)
			}
		}},
		{testkit.SupervisorVariantRuntimeLibDirSubdir, func(t *testing.T, f testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			requireRuntimeLibDir(t, f.Embedder.RuntimeLibDir, true)
			want.Embedder.RuntimeLibDir = f.Embedder.RuntimeLibDir
		}},
		{testkit.SupervisorVariantRuntimeLibDirOtherLibs, func(t *testing.T, f testkit.SupervisorConfigFixture, want *config.SupervisorConfig) {
			requireRuntimeLibDir(t, f.Embedder.RuntimeLibDir, false)
			want.Embedder.RuntimeLibDir = f.Embedder.RuntimeLibDir
		}},
	}
	for _, tc := range cases {
		t.Run(tc.variant.String(), func(t *testing.T) {
			pinSupervisorEnv(t)
			f, got, err := loadFixture(t, tc.variant)
			if err != nil {
				t.Fatalf("LoadSupervisorConfig(%s): %v", tc.variant, err)
			}
			want := config.SupervisorConfig{
				Serve: config.SupervisorServeConfig{StateDir: f.StateDir, MCPPort: testkit.SupervisorFixtureMCPPort},
				Embedder: config.SupervisorEmbedderConfig{
					Binary:        f.Embedder.Binary,
					Model:         f.Embedder.Model,
					ModelID:       testkit.SupervisorFixtureModelID,
					Port:          testkit.SupervisorFixtureEmbedderPort,
					Device:        testkit.SupervisorFixtureGPUDevice,
					RuntimeLibDir: filepath.Join(filepath.Dir(f.ConfigHome), testkit.SupervisorFixtureRuntimeLibDirName),
					Args:          []string{testkit.SupervisorFixtureEmbedderArg},
				},
				Chunker: config.SupervisorChunkerConfig{
					Binary: f.Chunker.Binary,
					Model:  f.Chunker.Model,
					Port:   testkit.SupervisorFixtureChunkerPort,
					Args:   []string{testkit.SupervisorFixtureChunkerArg},
				},
				ReadinessBound:     testkit.SupervisorFixtureReadinessBound,
				HeartbeatInterval:  testkit.SupervisorFixtureHeartbeatInterval,
				HeartbeatStaleness: testkit.SupervisorFixtureHeartbeatStaleness,
				LogDir:             f.LogDir,
			}
			for _, p := range []string{want.Embedder.Binary, want.Embedder.Model, want.Chunker.Binary, want.Chunker.Model} {
				if !filepath.IsAbs(p) {
					t.Fatalf("fixture sidecar path %q is not absolute", p)
				}
			}
			if tc.adjust != nil {
				tc.adjust(t, f, &want)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadSupervisorConfig(%s) =\n  %+v\nwant\n  %+v", tc.variant, got, want)
			}
		})
	}
}

// requireRuntimeLibDir fails the test unless dir is an existing stand-in
// that directly holds other runtime libraries but no libcuda.so*, and
// holds libcuda.so* in a subdirectory exactly when wantSubdir: the
// accepted rows must not pass vacuously.
func requireRuntimeLibDir(t *testing.T, dir string, wantSubdir bool) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("runtime_lib_dir stand-in %q: %v", dir, err)
	}
	direct, subdir, others := false, false, 0
	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.Name(), testkit.RuntimeLibDirLibcudaBareName):
			direct = true
		case e.IsDir():
			sub, err := os.ReadDir(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatalf("read %q: %v", e.Name(), err)
			}
			for _, s := range sub {
				subdir = subdir || strings.HasPrefix(s.Name(), testkit.RuntimeLibDirLibcudaBareName)
			}
		default:
			others++
		}
	}
	if direct || subdir != wantSubdir || others == 0 {
		t.Fatalf("runtime_lib_dir stand-in %q: libcuda direct=%v, in a subdirectory=%v, %d other libraries; want direct=false, in a subdirectory=%v, other libraries present",
			dir, direct, subdir, others, wantSubdir)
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

// templateKeyLine matches a key line in the template, live or commented
// out: its indentation and its key.
var templateKeyLine = regexp.MustCompile(`^(\s*)(?:#\s*)?([a-z_]+):`)

// secretShapedKey matches a key name that suggests a credential.
var secretShapedKey = regexp.MustCompile(`(?i)token|secret|passw|credential|api_?key|auth|private`)

// documentedTemplateKeys is every key the template must document, by
// dotted name.
var documentedTemplateKeys = []string{
	"serve", "serve.state_dir", "serve.mcp_port",
	"embedder", "embedder.binary", "embedder.model", "embedder.model_id", "embedder.port",
	"embedder.device", "embedder.runtime_lib_dir", "embedder.args",
	"chunker", "chunker.binary", "chunker.model", "chunker.port", "chunker.args",
	"readiness_bound", "heartbeat_interval", "heartbeat_staleness", "log_dir",
}

// TestSupervisorConfigTemplate_Content: the template is YAML, documents
// every key (live or commented out) in its section, names no
// secret-shaped key and holds no user-specific path or device UUID.
// Loading it, verbatim and filled in, is covered by the refusal and
// defaults tables.
func TestSupervisorConfigTemplate_Content(t *testing.T) {
	tmpl := deploy.SupervisorConfigTemplate()

	var root yaml.Node
	if err := yaml.Unmarshal(tmpl, &root); err != nil {
		t.Fatalf("template is not YAML: %v", err)
	}
	// Dotted key names: a key at column 0 opens a section; an indented
	// key belongs to the last one opened.
	keys := map[string]bool{}
	section := ""
	for _, line := range strings.Split(string(tmpl), "\n") {
		m := templateKeyLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		name := m[2]
		if m[1] == "" {
			section = name
		} else {
			name = section + "." + name
		}
		keys[name] = true
	}

	for _, key := range documentedTemplateKeys {
		if !keys[key] {
			t.Errorf("template does not document key %q", key)
		}
	}
	for key := range keys {
		if secretShapedKey.MatchString(key) {
			t.Errorf("template names secret-shaped key %q", key)
		}
	}
	if uuid := regexp.MustCompile(config.DeviceUUIDPattern).Find(tmpl); uuid != nil {
		t.Errorf("template holds a device UUID %q", uuid)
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
