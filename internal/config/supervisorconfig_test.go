package config_test

// Tests: the supervisor config — its path helper,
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
//     the chunker's device mode cpu, no device, runtime_lib_dir or args),
//     staleness as three times an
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
// or ~, also after leading whitespace; ...); each gives exactly one fixed-form line naming the
//     file and the class label, never the variant's sentinel; the classes'
//     documented precedence.
//   - The chunker's device keys (TestLoadSupervisorConfig_ChunkerDevice):
//     each chunker.device_mode, chunker.device and chunker.runtime_lib_dir
//     honoured; a pre-device_mode config keeping the chunker on the CPU
//     with "--n-gpu-layers 0 --device none" still loads, in the cpu mode;
//     the device flags chunker.args may and may not carry per mode; each
//     chunker class's sub-cases and its rank against its neighbours.
//   - The deploy template: refused verbatim (empty required values, a
//     refusal row), accepted once filled in (a defaults row); documents
//     every key; holds no user-specific path, device UUID or
//     secret-shaped key; tells a shared-mode operator to set the
//     embedder's --max-batch-tokens to 4096; its args comments give
//     setup.md's embedder args (8192 meeting the Topic query
//     deployment rule, shared mode's 4096 not) and chunker caps; log_dir's
//     comment keeps loop.log in the control directory.
//
// Not covered here: that a refused config starts no child (the supervisor
// tests), the respawn loop's backoff on refusal (the loop tests) and the
// install docs' shared-mode --max-batch-tokens (shared_mode_docs_test.go).

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
	sf "github.com/gabemahoney/recall/testkit/supervisorfake"
	"gopkg.in/yaml.v3"
)

// Documented defaults, pinned here rather than read back from
// the constants under test.
const (
	documentedMCPPort           = 7318
	documentedReadinessBound    = 5 * time.Minute
	documentedHeartbeatInterval = 10 * time.Second
	documentedStalenessFactor   = 3
	documentedLogDirName        = "logs"
	documentedEmbedderPort      = 8080
	documentedChunkerPort       = 8081

	// documentedChunkerDeviceMode is chunker.device_mode's default: the
	// chunker on the CPU.
	documentedChunkerDeviceMode = config.ChunkerDeviceMode("cpu")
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

	config.SupervisorConfigChunkerDeviceMalformed:           "chunker.device not a GPU or MIG UUID",
	config.SupervisorConfigChunkerDeviceModeUnknown:         "chunker.device_mode not one of cpu, dedicated, shared",
	config.SupervisorConfigChunkerDeviceWithoutDedicated:    "chunker.device set without chunker.device_mode dedicated",
	config.SupervisorConfigChunkerDeviceIsEmbedderDevice:    "chunker.device equals embedder.device; sharing the embedder's device is chunker.device_mode shared",
	config.SupervisorConfigChunkerArgsDeviceFlag:            "chunker.args holds a device flag chunker.device_mode does not allow",
	config.SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda: "chunker.runtime_lib_dir directly holds a libcuda.so* entry",
}

// documentedPrecedence is the documented rank of every class
// (supervisorrefusal.go): when a file has several problems, the first
// one here is reported.
var documentedPrecedence = []config.SupervisorConfigClass{
	config.SupervisorConfigFileMissing,
	config.SupervisorConfigFileUnreadable,
	config.SupervisorConfigUnparsable,
	config.SupervisorConfigUnknownKey,
	config.SupervisorConfigWrongType,
	config.SupervisorConfigEmptyValue,
	config.SupervisorConfigRequiredKeyMissing,
	config.SupervisorConfigPathNotAbsolute,
	config.SupervisorConfigPortOutOfRange,
	config.SupervisorConfigMalformedDuration,
	config.SupervisorConfigNonPositiveDuration,
	config.SupervisorConfigModelIDLocalPath,
	config.SupervisorConfigDeviceMalformed,
	config.SupervisorConfigChunkerDeviceMalformed,
	config.SupervisorConfigChunkerDeviceModeUnknown,
	config.SupervisorConfigStalenessNotAboveInterval,
	config.SupervisorConfigPortsNotDistinct,
	config.SupervisorConfigChunkerDeviceWithoutDedicated,
	config.SupervisorConfigChunkerDeviceIsEmbedderDevice,
	config.SupervisorConfigChunkerArgsDeviceFlag,
	config.SupervisorConfigRuntimeLibDirHoldsLibcuda,
	config.SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda,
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

// loadFixture writes variant v with opts, points the path helper at it
// and loads the file the helper resolves.
func loadFixture(t *testing.T, v testkit.SupervisorConfigVariant, opts ...testkit.SupervisorConfigOption) (testkit.SupervisorConfigFixture, config.SupervisorConfig, error) {
	t.Helper()
	f := testkit.WriteSupervisorConfig(t, v, opts...)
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
	if chunker.DeviceMode == "" {
		chunker.DeviceMode = documentedChunkerDeviceMode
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
			name:    "required keys only: every default, sidecar ports 8080 and 8081, chunker on the cpu, no device, lib dir or args",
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
						Binary:     f.Chunker.Binary,
						Model:      f.Chunker.Model,
						Port:       documentedChunkerPort,
						DeviceMode: documentedChunkerDeviceMode,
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
			want := fullVariantWant(t, f)
			if tc.adjust != nil {
				tc.adjust(t, f, &want)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadSupervisorConfig(%s) =\n  %+v\nwant\n  %+v", tc.variant, got, want)
			}
		})
	}
}

// fullVariantWant is the config the full variant loads to, built from the
// testkit constants (paths from the fixture's test-owned root): every key
// honoured, the chunker in its default device mode, cpu.
func fullVariantWant(t *testing.T, f testkit.SupervisorConfigFixture) config.SupervisorConfig {
	t.Helper()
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
			Binary:     f.Chunker.Binary,
			Model:      f.Chunker.Model,
			Port:       testkit.SupervisorFixtureChunkerPort,
			DeviceMode: documentedChunkerDeviceMode,
			Args:       []string{testkit.SupervisorFixtureChunkerArg},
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
	return want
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
	if got := config.SupervisorConfigClasses(); !reflect.DeepEqual(got, documentedPrecedence) {
		t.Errorf("SupervisorConfigClasses precedence =\n  %v\nwant the documented\n  %v", got, documentedPrecedence)
	}
}

// chunkerDeviceFlags is every llama-server device-placement flag
// chunker.args may not carry in a GPU device mode (each spelling).
var chunkerDeviceFlags = []string{
	"-ngl", "--gpu-layers", "--n-gpu-layers",
	"-dev", "--device",
	"-mg", "--main-gpu",
	"-ts", "--tensor-split",
	"-sm", "--split-mode",
}

// chunkerDeviceCase is one row of TestLoadSupervisorConfig_ChunkerDevice:
// variant (the full variant when zero) with opts. A row with no class is
// accepted: the full variant's config with the chunker's device mode,
// device and args as the want* fields say (wantArgs nil keeps the full
// variant's), embedder.device embedderDevice when set, and
// chunker.runtime_lib_dir the stand-in the row wrote when libDir (one
// holding libcuda.so* only in a subdirectory when libSubdir). A row with
// a class is refused with it.
type chunkerDeviceCase struct {
	name    string
	variant testkit.SupervisorConfigVariant
	opts    []testkit.SupervisorConfigOption

	wantMode          config.ChunkerDeviceMode
	wantDevice        string
	wantArgs          []string
	embedderDevice    string
	libDir, libSubdir bool

	class config.SupervisorConfigClass
}

// TestLoadSupervisorConfig_ChunkerDevice covers the chunker's device
// keys (chunker.device_mode, chunker.device, chunker.runtime_lib_dir)
// and the device flags chunker.args may carry in each mode, on the full
// variant (or the variant a row names) through the testkit chunker
// options:
//
//   - each mode honoured; a config written before device_mode existed,
//     keeping the chunker on the CPU with "--n-gpu-layers 0 --device
//     none", still loads, in the cpu mode; every tolerated spelling of
//     the two CPU flags loads in the cpu mode; ordinary llama-server args
//     load in a GPU mode;
//   - chunker.device in GPU and MIG form under dedicated, including the
//     GPU whose MIG device embedder.device names (only equality is a
//     config problem; overlap is the launch's);
//   - chunker.runtime_lib_dir with libcuda.so* only in a subdirectory, or
//     no libcuda at all, in any mode;
//   - each device flag, in both forms, refused under both GPU modes; under
//     cpu any other value, a flag without a value, and a device flag
//     standing where another flag's value would;
//   - the other chunker classes' sub-cases (shared or cpu with a device,
//     the embedder's exact device, an unknown or upper-case mode, a
//     relative or versioned-libcuda runtime_lib_dir), and the rank of each
//     new class against its neighbours when a file has several problems.
func TestLoadSupervisorConfig_ChunkerDevice(t *testing.T) {
	const (
		cpu       = config.ChunkerDeviceModeCPU
		dedicated = config.ChunkerDeviceModeDedicated
		shared    = config.ChunkerDeviceModeShared
	)
	mode := testkit.WithSupervisorChunkerDeviceMode
	device := testkit.WithSupervisorChunkerDevice
	args := testkit.WithSupervisorChunkerArgs
	libDir := func(layout testkit.RuntimeLibDirLayout) testkit.SupervisorConfigOption {
		return testkit.WithSupervisorChunkerRuntimeLibDir(testkit.WriteRuntimeLibDir(t, layout))
	}
	opts := func(o ...testkit.SupervisorConfigOption) []testkit.SupervisorConfigOption { return o }
	legacyCPUArgs := []string{"--n-gpu-layers", "0", "--device", "none"}
	everyCPUSpelling := []string{"-ngl", "0", "--gpu-layers=0", "--n-gpu-layers", "0", "-ngl=0", "-dev", "none", "--device=none", "--device", "none", "-dev=none"}
	ordinaryArgs := []string{"--ctx-size", "16384", "--parallel", "1", "--threads", "8", "--flash-attn", "on"}
	argsFlag := config.SupervisorConfigChunkerArgsDeviceFlag

	cases := []chunkerDeviceCase{
		{name: "device_mode cpu", opts: opts(mode(cpu)), wantMode: cpu},
		{name: "device_mode dedicated, device picked at launch", opts: opts(mode(dedicated)), wantMode: dedicated},
		{name: "device_mode shared", opts: opts(mode(shared)), wantMode: shared},
		{name: "dedicated with a MIG-form device", opts: opts(mode(dedicated), device(testkit.SupervisorFixtureChunkerDevice)),
			wantMode: dedicated, wantDevice: testkit.SupervisorFixtureChunkerDevice},
		{name: "dedicated with a GPU-form device", opts: opts(mode(dedicated), device(sf.GPUDevice1)),
			wantMode: dedicated, wantDevice: sf.GPUDevice1},
		{name: "dedicated on the GPU holding embedder.device's MIG device: a launch-time overlap, not a config problem",
			variant: testkit.SupervisorVariantMIGDevice, opts: opts(mode(dedicated), device(testkit.SupervisorFixtureGPUDevice)),
			wantMode: dedicated, wantDevice: testkit.SupervisorFixtureGPUDevice, embedderDevice: testkit.SupervisorFixtureMIGDevice},
		{name: "runtime_lib_dir with libcuda only in a subdirectory, cpu", opts: opts(libDir(testkit.RuntimeLibDirLibcudaInSubdir)),
			wantMode: cpu, libDir: true, libSubdir: true},
		{name: "runtime_lib_dir with other libraries only, shared", opts: opts(mode(shared), libDir(testkit.RuntimeLibDirOtherLibsOnly)),
			wantMode: shared, libDir: true},
		{name: "pre-device_mode config: --n-gpu-layers 0 --device none loads in the cpu mode", opts: opts(args(legacyCPUArgs...)),
			wantMode: cpu, wantArgs: legacyCPUArgs},
		{name: "every tolerated spelling of the CPU flags, device_mode cpu", opts: opts(mode(cpu), args(everyCPUSpelling...)),
			wantMode: cpu, wantArgs: everyCPUSpelling},
		{name: "ordinary llama-server args, dedicated", opts: opts(mode(dedicated), args(ordinaryArgs...)),
			wantMode: dedicated, wantArgs: ordinaryArgs},

		{name: "cpu: a layer count other than 0", opts: opts(args("--n-gpu-layers", "99")), class: argsFlag},
		{name: "cpu: -ngl=1", opts: opts(mode(cpu), args("-ngl=1")), class: argsFlag},
		{name: "cpu: a device other than none", opts: opts(args("--device", "CUDA0")), class: argsFlag},
		{name: "cpu: --main-gpu has no CPU value", opts: opts(args("--main-gpu", "0")), class: argsFlag},
		{name: "cpu: --tensor-split has no CPU value", opts: opts(args("-ts=1,0")), class: argsFlag},
		{name: "cpu: --split-mode has no CPU value", opts: opts(args("--split-mode", "none")), class: argsFlag},
		{name: "cpu: layer count flag with no value", opts: opts(args("--ctx-size", "16384", "--n-gpu-layers")), class: argsFlag},
		{name: "cpu: device flag with no value", opts: opts(args("--device")), class: argsFlag},
		{name: "cpu: device flag standing as another flag's value", opts: opts(args("--alias", "-mg", "0")), class: argsFlag},

		{name: "device with device_mode shared", opts: opts(mode(shared), device(testkit.SupervisorFixtureChunkerDevice)),
			class: config.SupervisorConfigChunkerDeviceWithoutDedicated},
		{name: "device with device_mode cpu written", opts: opts(mode(cpu), device(testkit.SupervisorFixtureChunkerDevice)),
			class: config.SupervisorConfigChunkerDeviceWithoutDedicated},
		{name: "dedicated on embedder.device itself", opts: opts(mode(dedicated), device(testkit.SupervisorFixtureGPUDevice)),
			class: config.SupervisorConfigChunkerDeviceIsEmbedderDevice},
		{name: "device_mode in upper case", opts: opts(mode("CPU")), class: config.SupervisorConfigChunkerDeviceModeUnknown},
		{name: "device_mode gpu", opts: opts(mode("gpu")), class: config.SupervisorConfigChunkerDeviceModeUnknown},
		{name: "device with trailing text", opts: opts(mode(dedicated), device(testkit.SupervisorFixtureChunkerDevice+"0")),
			class: config.SupervisorConfigChunkerDeviceMalformed},
		{name: "runtime_lib_dir relative", opts: opts(testkit.WithSupervisorChunkerRuntimeLibDir(testkit.RuntimeLibDirStandInName)),
			class: config.SupervisorConfigPathNotAbsolute},
		{name: "runtime_lib_dir directly holding libcuda.so.1", opts: opts(libDir(testkit.RuntimeLibDirLibcudaVersioned)),
			class: config.SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda},

		// Ranks: each row's class outranks every other problem in it.
		{name: "rank: embedder.device malformed before chunker.device malformed", variant: testkit.SupervisorVariantDeviceMalformed,
			opts: opts(mode(dedicated), device("not-a-device")), class: config.SupervisorConfigDeviceMalformed},
		{name: "rank: unknown device_mode before staleness", variant: testkit.SupervisorVariantStalenessEqualsInterval,
			opts: opts(mode("gpu")), class: config.SupervisorConfigChunkerDeviceModeUnknown},
		{name: "rank: staleness before device without dedicated", variant: testkit.SupervisorVariantStalenessEqualsInterval,
			opts: opts(device(testkit.SupervisorFixtureChunkerDevice)), class: config.SupervisorConfigStalenessNotAboveInterval},
		{name: "rank: ports before device without dedicated", variant: testkit.SupervisorVariantSidecarPortsEqual,
			opts: opts(device(testkit.SupervisorFixtureChunkerDevice)), class: config.SupervisorConfigPortsNotDistinct},
		{name: "rank: device without dedicated before a device flag and libcuda",
			opts:  opts(device(testkit.SupervisorFixtureChunkerDevice), args("-mg", "0"), libDir(testkit.RuntimeLibDirLibcudaBare)),
			class: config.SupervisorConfigChunkerDeviceWithoutDedicated},
		{name: "rank: embedder's device before a device flag",
			opts:  opts(mode(dedicated), device(testkit.SupervisorFixtureGPUDevice), args("-ngl", "1")),
			class: config.SupervisorConfigChunkerDeviceIsEmbedderDevice},
		{name: "rank: a device flag before the chunker's libcuda",
			opts:  opts(mode(shared), args("-ngl", "1"), libDir(testkit.RuntimeLibDirLibcudaBare)),
			class: argsFlag},
		{name: "rank: the embedder's libcuda before the chunker's", variant: testkit.SupervisorVariantRuntimeLibDirLibcuda,
			opts: opts(libDir(testkit.RuntimeLibDirLibcudaBare)), class: config.SupervisorConfigRuntimeLibDirHoldsLibcuda},
	}
	// Every device flag, in each form, under each GPU mode, even with the
	// value that keeps the chunker on the CPU.
	for _, flag := range chunkerDeviceFlags {
		cases = append(cases,
			chunkerDeviceCase{name: "shared: " + flag + " 0", opts: opts(mode(shared), args(flag, "0")), class: argsFlag},
			chunkerDeviceCase{name: "dedicated: " + flag + "=none", opts: opts(mode(dedicated), args(testkit.SupervisorFixtureChunkerArg, flag+"=none")), class: argsFlag},
		)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pinSupervisorEnv(t)
			variant := tc.variant
			if variant == 0 {
				variant = testkit.SupervisorVariantFull
			}
			f, got, err := loadFixture(t, variant, tc.opts...)
			if tc.class != 0 {
				var refusal *config.SupervisorConfigError
				if !errors.As(err, &refusal) || refusal.Class != tc.class {
					t.Fatalf("LoadSupervisorConfig = (chunker %+v, %v), want refusal class %q", got.Chunker, err, tc.class)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadSupervisorConfig: %v", err)
			}
			want := fullVariantWant(t, f)
			want.Chunker.DeviceMode, want.Chunker.Device = tc.wantMode, tc.wantDevice
			if tc.wantArgs != nil {
				want.Chunker.Args = tc.wantArgs
			}
			if tc.embedderDevice != "" {
				want.Embedder.Device = tc.embedderDevice
			}
			if tc.libDir {
				requireRuntimeLibDir(t, f.Chunker.RuntimeLibDir, tc.libSubdir)
				want.Chunker.RuntimeLibDir = f.Chunker.RuntimeLibDir
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LoadSupervisorConfig =\n  %+v\nwant\n  %+v", got, want)
			}
		})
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
	"chunker", "chunker.binary", "chunker.model", "chunker.port",
	"chunker.device_mode", "chunker.device", "chunker.runtime_lib_dir", "chunker.args",
	"readiness_bound", "heartbeat_interval", "heartbeat_staleness", "log_dir",
}

// sharedModeBatchTokens is the embedder's --max-batch-tokens for shared
// mode on a 24 GB device: the embedder peaks at about 7 GB at
// 4096 and about 20 GB at 8192, beside the chunker's 6 GB.
// shared_mode_docs_test.go pins it in the install docs.
const sharedModeBatchTokens = "4096"

// maxBatchTokensValue matches --max-batch-tokens in comment or doc text
// and captures the first number after it ("--max-batch-tokens to 4096",
// `"--max-batch-tokens", "4096"`).
var maxBatchTokensValue = regexp.MustCompile(`--max-batch-tokens\D{0,16}(\d+)`)

// flagValue matches flag in comment text and captures its value
// ("--parallel 1", `"--parallel", "1"`, "--parallel=1").
func flagValue(flag string) *regexp.Regexp {
	return regexp.MustCompile(regexp.QuoteMeta(flag) + `[\s"',=]*([\w.]+)`)
}

// TestSupervisorConfigTemplate_Content: the template is YAML, documents
// every key (live or commented out) in its section, names no
// secret-shaped key and holds no user-specific path or device UUID. Its
// chunker section tells a shared-mode operator to set the embedder's
// --max-batch-tokens to 4096 (at 8192 the embedder's peak and the
// chunker overflow a 24 GB device). The embedder and chunker args
// comments give setup.md's practical args and caps, and log_dir's comment
// keeps loop.log in the control directory. Loading it, verbatim and
// filled in, is covered by the refusal and defaults tables.
func TestSupervisorConfigTemplate_Content(t *testing.T) {
	tmpl := deploy.SupervisorConfigTemplate()

	var root yaml.Node
	if err := yaml.Unmarshal(tmpl, &root); err != nil {
		t.Fatalf("template is not YAML: %v", err)
	}
	// Dotted key names: a key at column 0 opens a section; an indented
	// key belongs to the last one opened. The chunker section's comment
	// text is joined into one string, so a rewrapped comment still reads
	// as one sentence. Each documented key's comments are the comment
	// lines since the previous documented key and its own line.
	keys := map[string]bool{}
	keyComments := map[string]string{}
	section := ""
	var chunkerComments, pending []string
	for _, line := range strings.Split(string(tmpl), "\n") {
		comment, isComment := strings.CutPrefix(strings.TrimSpace(line), "#")
		comment = strings.TrimSpace(comment)
		documented := false
		if m := templateKeyLine.FindStringSubmatch(line); m != nil {
			name := m[2]
			if m[1] == "" {
				section = name
			} else {
				name = section + "." + name
			}
			keys[name] = true
			if slices.Contains(documentedTemplateKeys, name) {
				keyComments[name] = strings.Join(append(pending, comment), " ")
				pending, documented = nil, true
			}
		}
		if isComment && !documented {
			pending = append(pending, comment)
		}
		if isComment && section == "chunker" {
			chunkerComments = append(chunkerComments, comment)
		}
	}

	// setup.md's practical args: the flashless GPU build's embedder args
	// and the chunker's caps (without --ctx-size llama-server can take
	// tens of GB). Schema-optional, so they stay commented out.
	for _, tc := range []struct {
		key, flag string
		value     *regexp.Regexp
		want      string
	}{
		{"embedder.args", "--dtype", flagValue("--dtype"), "float32"},
		{"embedder.args", "--max-batch-tokens", maxBatchTokensValue, "8192"},
		{"embedder.args", "--max-batch-requests", flagValue("--max-batch-requests"), "1"},
		{"chunker.args", "--ctx-size", flagValue("--ctx-size"), "16384"},
		{"chunker.args", "--parallel", flagValue("--parallel"), "1"},
		{"chunker.args", "--threads", flagValue("--threads"), "8"},
	} {
		var got []string
		for _, m := range tc.value.FindAllStringSubmatch(keyComments[tc.key], -1) {
			got = append(got, m[1])
		}
		if !slices.Contains(got, tc.want) {
			t.Errorf("%s comments give %s values %q, want %s", tc.key, tc.flag, got, tc.want)
		}
	}
	// 8192 meets the Topic query deployment rule; shared mode's 4096 does
	// not, so the embedder args comment names both and the rule.
	embedderArgs := keyComments["embedder.args"]
	if !regexp.MustCompile(`\b` + sharedModeBatchTokens + `\b`).MatchString(embedderArgs) {
		t.Errorf("embedder.args comments %q do not give the shared-mode value %s", embedderArgs, sharedModeBatchTokens)
	}
	if !strings.Contains(embedderArgs, "Topic") || !regexp.MustCompile(`\b8,?064\b`).MatchString(embedderArgs) {
		t.Errorf("embedder.args comments %q do not say which value meets the Topic query deployment rule (8,064 tokens)", embedderArgs)
	}
	// loop.log lives in the control directory, never in log_dir: no
	// sentence other than the one placing loop.log names the loop among
	// log_dir's logs.
	logDir := keyComments["log_dir"]
	if !strings.Contains(logDir, "loop.log") || !strings.Contains(logDir, "control director") {
		t.Errorf("log_dir comments %q do not place loop.log in the control directory", logDir)
	}
	loopAmongLogs := regexp.MustCompile(`\bloop(,|\s+and\b|\s+logs?\b)`)
	for _, sentence := range regexp.MustCompile(`[.!?]\s+`).Split(logDir, -1) {
		if !strings.Contains(sentence, "loop.log") && loopAmongLogs.MatchString(sentence) {
			t.Errorf("log_dir comment %q names the loop among log_dir's logs", sentence)
		}
	}

	var batchValues []string
	for _, m := range maxBatchTokensValue.FindAllStringSubmatch(strings.Join(chunkerComments, " "), -1) {
		batchValues = append(batchValues, m[1])
	}
	if !slices.Contains(batchValues, sharedModeBatchTokens) {
		t.Errorf("chunker section's comments name --max-batch-tokens values %q, want the shared-mode value %s", batchValues, sharedModeBatchTokens)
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

// Off relaxes only omission and port distinctness. Keep the refusal
// catalogue as the source of the existing classes and their priority.
func TestLoadSupervisorConfig_SemanticOffValidation(t *testing.T) {
	cases := []testkit.SupervisorConfigRefusalCase{
		{Variant: testkit.SupervisorVariantFull},
		{Variant: testkit.SupervisorVariantRequiredOnly},
	}
	for _, tc := range testkit.SupervisorConfigRefusalCases {
		switch tc.Class {
		case config.SupervisorConfigRequiredKeyMissing, config.SupervisorConfigPortsNotDistinct:
			tc.Class = 0
		default:
			// Present sidecar values retain validation, including the
			// multi-problem variants that pin refusal precedence.
			switch tc.Variant {
			case testkit.SupervisorVariantEmbedderBinaryEmpty, testkit.SupervisorVariantChunkerModelEmpty,
				testkit.SupervisorVariantEmbedderBinaryRelative, testkit.SupervisorVariantChunkerModelRelative,
				testkit.SupervisorVariantArgsScalar, testkit.SupervisorVariantArgsEmptyItem,
				testkit.SupervisorVariantEmbedderUnknownKey, testkit.SupervisorVariantChunkerUnknownKey,
				testkit.SupervisorVariantChunkerPortAboveRange,
				testkit.SupervisorVariantDeviceMalformed, testkit.SupervisorVariantChunkerDeviceModeUnknown,
				testkit.SupervisorVariantChunkerDeviceWithoutDedicated, testkit.SupervisorVariantChunkerDeviceIsEmbedderDevice,
				testkit.SupervisorVariantChunkerArgsDeviceFlag,
				testkit.SupervisorVariantRuntimeLibDirLibcuda, testkit.SupervisorVariantChunkerRuntimeLibDirLibcuda,
				testkit.SupervisorVariantSeveralSidecarProblems, testkit.SupervisorVariantSeveralChunkerProblems:
			default:
				continue
			}
		}
		cases = append(cases, tc)
	}
	for _, tc := range cases {
		t.Run(tc.Variant.String(), func(t *testing.T) {
			stateDir := pinSupervisorEnv(t)
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatal(err)
			}
			testkit.WithSemanticSearchConfig(t, stateDir, "off", "")
			before, err := os.ReadFile(config.ModelConfigPath(stateDir))
			if err != nil {
				t.Fatal(err)
			}
			f, cfg, err := loadFixture(t, tc.Variant, testkit.WithSupervisorStateDir(stateDir))
			if tc.Class == 0 {
				if err != nil {
					t.Fatalf("off config refused: %v", err)
				}
				if !cfg.SemanticSearchOff || cfg.Serve.StateDir != stateDir {
					t.Fatalf("off=%v state_dir=%q, want true and %q", cfg.SemanticSearchOff, cfg.Serve.StateDir, stateDir)
				}
			} else {
				var refusal *config.SupervisorConfigError
				if !errors.As(err, &refusal) || refusal.Class != tc.Class {
					t.Fatalf("error = %v; want class %q", err, tc.Class)
				}
				if f.Sentinel != "" && strings.Contains(err.Error(), f.Sentinel) {
					t.Errorf("refusal echoed configured content: %v", err)
				}
			}
			after, readErr := os.ReadFile(config.ModelConfigPath(stateDir))
			if readErr != nil || string(after) != string(before) {
				t.Fatalf("loader changed model config: %v", readErr)
			}
		})
	}
}

// Serial: pins the default resolver away from real state. A conflicting
// switch in the unused directory detects reading the wrong location.
func TestLoadSupervisorConfig_SemanticOffStateDirectory(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		t.Run(strconv.FormatBool(explicit), func(t *testing.T) {
			defaultDir := pinSupervisorEnv(t)
			if err := os.MkdirAll(defaultDir, 0o700); err != nil {
				t.Fatal(err)
			}
			variant := testkit.SupervisorVariantServeOnly
			if !explicit {
				variant = testkit.SupervisorVariantNoKeys
			}
			f := testkit.WriteSupervisorConfig(t, variant)
			f.Setenv(t)
			chosen := defaultDir
			if explicit {
				chosen = f.StateDir
				if err := os.MkdirAll(chosen, 0o700); err != nil {
					t.Fatal(err)
				}
				testkit.WithSemanticSearchConfig(t, defaultDir, "on", "")
			}
			testkit.WithSemanticSearchConfig(t, chosen, "off", "")
			cfg, err := config.LoadSupervisorConfig(f.Path)
			if err != nil || !cfg.SemanticSearchOff || cfg.Serve.StateDir != chosen {
				t.Fatalf("load: off=%v state=%q err=%v, want true and %q", cfg.SemanticSearchOff, cfg.Serve.StateDir, err, chosen)
			}
			if explicit {
				// An off default must not relax an explicit on directory.
				testkit.WithSemanticSearchConfig(t, defaultDir, "off", "")
				testkit.WithSemanticSearchConfig(t, chosen, "on", "")
				_, err = config.LoadSupervisorConfig(f.Path)
				var refusal *config.SupervisorConfigError
				if !errors.As(err, &refusal) || refusal.Class != config.SupervisorConfigRequiredKeyMissing {
					t.Fatalf("explicit on config: %v; want required keys refused", err)
				}
			}
		})
	}
}

// The lenient reader's complete file matrix belongs to modelconfig_test;
// here one invalid file and an absent key protect the supervisor boundary.
func TestLoadSupervisorConfig_SemanticSearchDefaultsOn(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		t.Run(strconv.FormatBool(invalid), func(t *testing.T) {
			stateDir := pinSupervisorEnv(t)
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if invalid {
				testkit.WithUnparsableConfig(t, stateDir)
			} else {
				testkit.WithConfigModel(t, stateDir, testkit.SupervisorFixtureModelID)
			}
			_, cfg, err := loadFixture(t, testkit.SupervisorVariantRequiredOnly)
			if err != nil || cfg.SemanticSearchOff {
				t.Fatalf("default-on load: off=%v err=%v", cfg.SemanticSearchOff, err)
			}
			_, _, err = loadFixture(t, testkit.SupervisorVariantServeOnly, testkit.WithSupervisorStateDir(stateDir))
			var refusal *config.SupervisorConfigError
			if !errors.As(err, &refusal) || refusal.Class != config.SupervisorConfigRequiredKeyMissing {
				t.Fatalf("sidecar-free default-on config: %v; want required keys refused", err)
			}
		})
	}
}
