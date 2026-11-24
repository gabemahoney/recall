package supervise_test

// Scope: every supervised child's environment. A real supervisor (the testkit hook binary) launches the fake
// as serve, embedder and chunker with a deliberately polluted environment
// of its own: secret-shaped sentinels, a library search path holding a
// CUDA compat directory, model-hub variables, a device restriction and an
// unrelated variable. Each fake records the environment it actually
// received. Asserted, per child, with and without
// embedder.runtime_lib_dir, and with the chunker on the CPU (the default
// device mode) and sharing the embedder's device with its own
// chunker.runtime_lib_dir: it equals that child's exported allowlist
// (supervise.ServeEnvAllowlist, EmbedderEnvAllowlist, ChunkerEnvAllowlist)
// exactly, with the derived values spelled out independently (serve's
// endpoints on the configured sidecar ports, each sidecar's library path
// equal to its runtime_lib_dir and absent without it, the embedder's
// HF_ENDPOINT a loopback URL nothing listens on, its device the one the
// nvidia-smi stand-in's default listing gives, the chunker's device empty
// in the cpu mode, hiding every CUDA device, and the embedder's in the
// shared mode, and each sidecar's HOME the supervisor's, the chunker's in
// the cpu and shared modes alike), and its variable names are the literal
// set the case pins; each allowlist's entries are themselves pinned
// literally (name and kind); only a sidecar with its runtime_lib_dir set
// has a library path; no value holds a compat path segment; and no
// sentinel name or generated value reaches a child, the state or the
// logs. The two secrets-file locators (XDG_CONFIG_HOME and
// config.SecretsFileEnvVar) reach serve verbatim when set and are absent
// when unset or empty, both through the harness and through
// ServeEnvironment with a stub lookup.
//
// Every secret-shaped value is generated at run time, and no failure
// message in this file prints a value: mismatches are reported by variable
// name only.
//
// Not here: the supervisor's process behaviour (supervisor_test.go); the
// children's argv and offline start (argv_test.go).

import (
	"crypto/rand"
	"encoding/hex"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/sqlitewasm"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

// envArbitraryVarName is a variable no allowlist entry names.
const envArbitraryVarName = "RECALL_SUPERVISE_ENV_TEST_ARBITRARY"

// envCompatSegment is the path segment of a CUDA forward-compatibility
// directory, which no child's environment may name.
const envCompatSegment = "compat"

// Model-hub variables the supervisor's environment carries as pollution;
// none is on any allowlist.
var envHubVars = []string{"HF_HOME", "HF_HUB_OFFLINE", "HUGGINGFACE_HUB_CACHE", "TRANSFORMERS_CACHE"}

// envGenerated returns prefix plus 24 random bytes in hex.
func envGenerated(t *testing.T, prefix string) string {
	t.Helper()
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("generate a sentinel value: %v", err)
	}
	return prefix + hex.EncodeToString(b)
}

// envSplit parses "NAME=value" entries, failing on a malformed or
// repeated name (reported by name only).
func envSplit(t *testing.T, entries []string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(entries))
	for i, e := range entries {
		name, value, ok := strings.Cut(e, "=")
		if !ok {
			t.Errorf("environment entry %d has no '='", i)
			continue
		}
		if _, dup := out[name]; dup {
			t.Errorf("environment names %s more than once", name)
		}
		out[name] = value
	}
	return out
}

// envDiff returns the names extra in got, missing from it, and with a
// different value, each sorted.
func envDiff(got, want map[string]string) (extra, missing, differ []string) {
	for name := range got {
		if _, ok := want[name]; !ok {
			extra = append(extra, name)
		}
	}
	for name, w := range want {
		g, ok := got[name]
		switch {
		case !ok:
			missing = append(missing, name)
		case g != w:
			differ = append(differ, name)
		}
	}
	sort.Strings(extra)
	sort.Strings(missing)
	sort.Strings(differ)
	return extra, missing, differ
}

// envHasSegment reports whether any path in value (a single path or a
// colon-separated list) has the segment seg.
func envHasSegment(value, seg string) bool {
	for _, p := range strings.Split(value, ":") {
		for _, part := range strings.Split(p, "/") {
			if part == seg {
				return true
			}
		}
	}
	return false
}

func TestChildEnvironmentsAreExactlyTheirAllowlists(t *testing.T) {
	t.Parallel()
	// received pins, literally, the variable names each child gets in the
	// case's polluted environment (RECALL_QUERY_LOG is set empty there,
	// so serve does not get it; XDG_CONFIG_HOME is the harness's fixture,
	// always set; RECALL_SECRETS_FILE is set only where secretsFile is).
	cases := []envCase{
		{
			name: "runtime_lib_dir set", variant: testkit.SupervisorVariantFull, libDir: true, device: testkit.SupervisorFixtureGPUDevice,
			secretsFile: true,
			received: map[string][]string{
				"serve":    {"HOME", "PATH", "LANG", "TMPDIR", "RECALL_TEI_ENDPOINT", "RECALL_LLM_ENDPOINT", "RECALL_INVOCATION_LOG_CAP", "XDG_CONFIG_HOME", "RECALL_SECRETS_FILE", "RECALL_SQLITE_COMPILE_CACHE_DIR"},
				"embedder": {"HOME", "PATH", "LANG", "HF_ENDPOINT", "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES"},
				"chunker":  {"HOME", "PATH", "LANG", "CUDA_VISIBLE_DEVICES"},
			},
		},
		{
			name: "runtime_lib_dir unset", variant: testkit.SupervisorVariantMinimal, device: supervisorfake.MIGDevice0,
			received: map[string][]string{
				"serve":    {"HOME", "PATH", "LANG", "TMPDIR", "RECALL_TEI_ENDPOINT", "RECALL_LLM_ENDPOINT", "RECALL_INVOCATION_LOG_CAP", "XDG_CONFIG_HOME", "RECALL_SQLITE_COMPILE_CACHE_DIR"},
				"embedder": {"HOME", "PATH", "LANG", "HF_ENDPOINT", "CUDA_VISIBLE_DEVICES"},
				"chunker":  {"HOME", "PATH", "LANG", "CUDA_VISIBLE_DEVICES"},
			},
		},
		{
			name: "chunker shared, chunker.runtime_lib_dir set", variant: testkit.SupervisorVariantMinimal, device: supervisorfake.MIGDevice0,
			chunkerMode: config.ChunkerDeviceModeShared, chunkerLibDir: true, chunkerDevice: supervisorfake.MIGDevice0,
			received: map[string][]string{
				"serve":    {"HOME", "PATH", "LANG", "TMPDIR", "RECALL_TEI_ENDPOINT", "RECALL_LLM_ENDPOINT", "RECALL_INVOCATION_LOG_CAP", "XDG_CONFIG_HOME", "RECALL_SQLITE_COMPILE_CACHE_DIR"},
				"embedder": {"HOME", "PATH", "LANG", "HF_ENDPOINT", "CUDA_VISIBLE_DEVICES"},
				"chunker":  {"HOME", "PATH", "LANG", "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			envRequireExactAllowlists(t, tc)
		})
	}
}

// envCase is one supervisor run of
// TestChildEnvironmentsAreExactlyTheirAllowlists. received pins,
// literally, the variable names each child gets.
type envCase struct {
	name    string
	variant testkit.SupervisorConfigVariant
	// libDir: the variant sets embedder.runtime_lib_dir (and a device).
	libDir bool
	// device: the embedder's device under the nvidia-smi stand-in's
	// default listing (the override when the variant sets one, else the
	// listing's first MIG device).
	device string
	// chunkerMode is chunker.device_mode ("" leaves it to the default,
	// cpu); chunkerLibDir sets chunker.runtime_lib_dir to a stand-in;
	// chunkerDevice is the chunker's device under the default listing
	// ("" on the CPU, where its device variable is set empty).
	chunkerMode   config.ChunkerDeviceMode
	chunkerLibDir bool
	chunkerDevice string
	// secretsFile: the supervisor's environment sets the secrets-file
	// override (config.SecretsFileEnvVar); otherwise it is unset.
	secretsFile bool
	received    map[string][]string
}

// TestChildEnvAllowlistsArePinned pins every exported allowlist entry
// literally, by name and kind (fixed value, pass-through, or derived from
// a named source), so an entry added, dropped or changed in env.go fails
// here even when the polluted environment above does not set it.
func TestChildEnvAllowlistsArePinned(t *testing.T) {
	t.Parallel()
	cases := []struct {
		child     string
		allowlist []supervise.EnvEntry
		want      []string
	}{
		{
			child:     "serve",
			allowlist: supervise.ServeEnvAllowlist,
			want: []string{
				"HOME pass-through",
				"PATH = /usr/local/bin:/usr/bin:/bin",
				"LANG = C.UTF-8",
				"TMPDIR pass-through",
				"RECALL_TEI_ENDPOINT from embedder.port",
				"RECALL_LLM_ENDPOINT from chunker.port",
				"RECALL_QUERY_LOG pass-through",
				"RECALL_INVOCATION_LOG_CAP pass-through",
				"XDG_CONFIG_HOME pass-through",
				"RECALL_SECRETS_FILE pass-through",
				// Pin supervise's local name to the SQLite cache contract.
				sqlitewasm.CompileCacheDirEnvVar + " pass-through",
			},
		},
		{
			child:     "embedder",
			allowlist: supervise.EmbedderEnvAllowlist,
			want: []string{
				"HOME pass-through",
				"PATH = /usr/local/bin:/usr/bin:/bin",
				"LANG = C.UTF-8",
				"HF_ENDPOINT = http://127.0.0.1:1",
				"LD_LIBRARY_PATH from embedder.runtime_lib_dir",
				"CUDA_VISIBLE_DEVICES from device",
			},
		},
		{
			child:     "chunker",
			allowlist: supervise.ChunkerEnvAllowlist,
			want: []string{
				"HOME pass-through",
				"PATH = /usr/local/bin:/usr/bin:/bin",
				"LANG = C.UTF-8",
				"LD_LIBRARY_PATH from chunker.runtime_lib_dir",
				"CUDA_VISIBLE_DEVICES from device, set when empty",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.child, func(t *testing.T) {
			t.Parallel()
			var got []string
			for _, e := range tc.allowlist {
				switch {
				case e.From != "" && e.KeepEmpty:
					got = append(got, e.Name+" from "+string(e.From)+", set when empty")
				case e.From != "":
					got = append(got, e.Name+" from "+string(e.From))
				case e.PassThrough:
					got = append(got, e.Name+" pass-through")
				default:
					got = append(got, e.Name+" = "+e.Value)
				}
			}
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Errorf("%s allowlist:\n%s\nwant:\n%s", tc.child, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// TestServeEnvironmentPassesSecretsLocatorsOnlyWhenSet: the two variables
// that locate the secrets file (XDG_CONFIG_HOME and the override,
// config.SecretsFileEnvVar) reach serve verbatim when set in the
// supervisor's environment and are absent when unset or empty, while the
// rest of serve's environment is the same exact list either way. Built
// from supervise.ServeEnvironment with a stub lookup, since the harness
// must always set XDG_CONFIG_HOME to find its config.
func TestServeEnvironmentPassesSecretsLocatorsOnlyWhenSet(t *testing.T) {
	t.Parallel()
	var cfg config.SupervisorConfig
	cfg.Embedder.Port = 18080
	cfg.Chunker.Port = 18081
	base := map[string]string{
		"HOME":                        "/home/example",
		"TMPDIR":                      "/tmp/example",
		config.QueryLogEnvVar:         "/var/example/query.log",
		config.InvocationLogCapEnvVar: "4096",
		// Not allowlisted: never passed.
		envArbitraryVarName: "arbitrary",
	}
	baseWant := []string{
		"HOME=/home/example",
		"PATH=" + supervise.ServeEnvPath,
		"LANG=" + supervise.ServeEnvLang,
		"TMPDIR=/tmp/example",
		config.TEIEndpointEnvVar + "=http://127.0.0.1:18080",
		config.LLMEndpointEnvVar + "=http://127.0.0.1:18081",
		config.QueryLogEnvVar + "=/var/example/query.log",
		config.InvocationLogCapEnvVar + "=4096",
	}
	cases := []struct {
		name  string
		extra map[string]string
		want  []string
	}{
		{
			name: "both set",
			extra: map[string]string{
				config.ConfigHomeEnvVar:  "/home/example/.config-alt",
				config.SecretsFileEnvVar: "/home/example/other/secrets.env",
			},
			want: []string{
				config.ConfigHomeEnvVar + "=/home/example/.config-alt",
				config.SecretsFileEnvVar + "=/home/example/other/secrets.env",
			},
		},
		{
			// Verbatim: the supervisor does not resolve a relative override.
			name:  "override only, relative",
			extra: map[string]string{config.SecretsFileEnvVar: "rel/secrets.env"},
			want:  []string{config.SecretsFileEnvVar + "=rel/secrets.env"},
		},
		{
			name:  "config home only",
			extra: map[string]string{config.ConfigHomeEnvVar: "/home/example/.config-alt"},
			want:  []string{config.ConfigHomeEnvVar + "=/home/example/.config-alt"},
		},
		{
			name:  "compilation cache path only",
			extra: map[string]string{"RECALL_SQLITE_COMPILE_CACHE_DIR": "/tmp/example/sqlite-cache"},
			want:  []string{"RECALL_SQLITE_COMPILE_CACHE_DIR=/tmp/example/sqlite-cache"},
		},
		{
			name:  "compilation cache path empty",
			extra: map[string]string{"RECALL_SQLITE_COMPILE_CACHE_DIR": ""},
		},
		{name: "both unset"},
		{
			name:  "both set empty",
			extra: map[string]string{config.ConfigHomeEnvVar: "", config.SecretsFileEnvVar: ""},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := map[string]string{}
			for k, v := range base {
				env[k] = v
			}
			for k, v := range tc.extra {
				env[k] = v
			}
			lookup := func(name string) (string, bool) {
				v, ok := env[name]
				return v, ok
			}
			got := supervise.ServeEnvironment(cfg, lookup)
			want := append(append([]string(nil), baseWant...), tc.want...)
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("serve environment:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

func envRequireExactAllowlists(t *testing.T, tc envCase) {
	t.Helper()
	variant, libDir, secretsFile, pinnedNames := tc.variant, tc.libDir, tc.secretsFile, tc.received
	// Sentinels in the supervisor's environment that no child may get: an
	// arbitrary variable, each variable of the removed legacy Slack tail
	// and backfill (testkit.LegacySlackEnvVars), which an upgraded
	// host's environment may still hold (token-shaped, generated now), the
	// model-hub variables and a device restriction.
	type sentinel struct{ name, value string }
	sentinels := []sentinel{
		{envArbitraryVarName, envGenerated(t, "arbitrary-")},
		{supervise.EmbedderDeviceEnvVar, envGenerated(t, "sentinel-device-")},
	}
	for _, name := range testkit.LegacySlackEnvVars {
		sentinels = append(sentinels, sentinel{name, envGenerated(t, testkit.SlackBotTokenPrefix)})
	}
	for _, name := range envHubVars {
		sentinels = append(sentinels, sentinel{name, envGenerated(t, "/sentinel-hub-")})
	}
	// A library search path whose first entry is a CUDA compat directory.
	compatDir := filepath.Join(t.TempDir(), "cuda", envCompatSegment)
	// Allowlisted variables set to values a child must (pass-through) or
	// must not (fixed or derived) receive. One pass-through is set empty:
	// an empty value is not passed.
	supervisorEnv := []string{
		"PATH=" + envGenerated(t, "/sentinel-path-"),
		"LANG=" + envGenerated(t, "sentinel-lang-"),
		config.TEIEndpointEnvVar + "=" + envGenerated(t, "http://127.0.0.1:1/tei-"),
		config.LLMEndpointEnvVar + "=" + envGenerated(t, "http://127.0.0.1:1/llm-"),
		supervise.EmbedderHFEndpointEnvVar + "=" + envGenerated(t, "https://hub.example.invalid/"),
		supervise.EmbedderLibraryPathEnvVar + "=" + compatDir + ":" + envGenerated(t, "/sentinel-lib-"),
		config.InvocationLogCapEnvVar + "=" + envGenerated(t, "cap-"),
		config.QueryLogEnvVar + "=",
	}
	for _, s := range sentinels {
		supervisorEnv = append(supervisorEnv, s.name+"="+s.value)
	}
	// The secrets-file override names a path (never a secret), which serve
	// must receive verbatim; the supervisor never opens it, so it need not
	// exist.
	secretsPath := ""
	if secretsFile {
		secretsPath = filepath.Join(t.TempDir(), envGenerated(t, "secrets-")+".env")
		supervisorEnv = append(supervisorEnv, config.SecretsFileEnvVar+"="+secretsPath)
	}
	generated := append([]sentinel(nil), sentinels...)
	var chunkerOpts []testkit.SupervisorConfigOption
	if tc.chunkerMode != "" {
		chunkerOpts = append(chunkerOpts, testkit.WithSupervisorChunkerDeviceMode(tc.chunkerMode))
	}
	if tc.chunkerLibDir {
		chunkerOpts = append(chunkerOpts, testkit.WithSupervisorChunkerRuntimeLibDir(testkit.WriteRuntimeLibDir(t, testkit.RuntimeLibDirOtherLibsOnly)))
	}
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessVariant(variant), testkit.WithSupervisorHarnessEnv(supervisorEnv...),
		testkit.WithSupervisorHarnessConfig(chunkerOpts...))
	if got := h.Config.Embedder.RuntimeLibDir != ""; got != libDir {
		t.Fatalf("variant %s: runtime_lib_dir set = %v, the case needs %v", variant, got, libDir)
	}
	// The harness pins the state-directory variable to a test-owned path;
	// it is a sentinel too.
	stateDirValue, ok := h.LookupEnv(config.StateDirEnvVar)
	if !ok || stateDirValue == "" {
		t.Fatalf("harness does not set %s", config.StateDirEnvVar)
	}
	sentinels = append(sentinels, sentinel{config.StateDirEnvVar, stateDirValue})

	sup := h.StartSupervisor()
	st := h.WaitAllRunning(supStartupBound)

	// The expectation, from each exported allowlist: fixed entries carry
	// their value; pass-through entries the supervisor's value when set
	// and non-empty; derived entries the values spelled out here.
	derivedFor := func(child string) map[supervise.EnvSource]string {
		device := tc.device
		if child == supervise.ChildChunker {
			device = tc.chunkerDevice
		}
		return map[supervise.EnvSource]string{
			supervise.EnvFromEmbedderPort:         "http://127.0.0.1:" + strconv.Itoa(h.EmbedderPort),
			supervise.EnvFromChunkerPort:          "http://127.0.0.1:" + strconv.Itoa(h.ChunkerPort),
			supervise.EnvFromRuntimeLibDir:        h.Config.Embedder.RuntimeLibDir,
			supervise.EnvFromChunkerRuntimeLibDir: h.Config.Chunker.RuntimeLibDir,
			supervise.EnvFromDevice:               device,
		}
	}
	allowlists := map[string][]supervise.EnvEntry{
		supervise.ChildServe:    supervise.ServeEnvAllowlist,
		supervise.ChildEmbedder: supervise.EmbedderEnvAllowlist,
		supervise.ChildChunker:  supervise.ChunkerEnvAllowlist,
	}
	var received []string
	for _, child := range supervise.SupervisedChildren() {
		rec := h.FakeRecordOf(child, st.Children[child].PID)
		got := envSplit(t, rec.Env)
		received = append(append(received, rec.Env...), rec.Args...)

		gotNames := make([]string, 0, len(got))
		for name := range got {
			gotNames = append(gotNames, name)
		}
		pinned := append([]string(nil), pinnedNames[child]...)
		sort.Strings(gotNames)
		sort.Strings(pinned)
		if strings.Join(gotNames, ",") != strings.Join(pinned, ",") {
			t.Errorf("%s received variables %v; want exactly %v", child, gotNames, pinned)
		}

		want := map[string]string{}
		derived := derivedFor(child)
		for _, e := range allowlists[child] {
			switch {
			case e.From != "":
				if v := derived[e.From]; v != "" || e.KeepEmpty {
					want[e.Name] = v
				}
			case e.PassThrough:
				if v, ok := h.LookupEnv(e.Name); ok && v != "" {
					want[e.Name] = v
				}
			default:
				want[e.Name] = e.Value
			}
		}
		if extra, missing, differ := envDiff(got, want); len(extra)+len(missing)+len(differ) > 0 {
			t.Errorf("%s environment differs from its allowlist (names only): extra %v, missing %v, wrong value %v", child, extra, missing, differ)
		}

		lib, hasLib := got[supervise.EmbedderLibraryPathEnvVar]
		switch {
		case child == supervise.ChildEmbedder && libDir:
			if lib != h.Config.Embedder.RuntimeLibDir {
				t.Errorf("embedder %s is not exactly embedder.runtime_lib_dir", supervise.EmbedderLibraryPathEnvVar)
			}
		case child == supervise.ChildChunker && tc.chunkerLibDir:
			if lib == "" || lib != h.Config.Chunker.RuntimeLibDir {
				t.Errorf("chunker %s is not exactly chunker.runtime_lib_dir", supervise.ChunkerLibraryPathEnvVar)
			}
		case hasLib:
			t.Errorf("%s has %s; only a sidecar may, and only with its own runtime_lib_dir set", child, supervise.EmbedderLibraryPathEnvVar)
		}
		for name, v := range got {
			if envHasSegment(v, envCompatSegment) {
				t.Errorf("%s environment variable %s names a %q path", child, name, envCompatSegment)
			}
		}
		if child == supervise.ChildEmbedder {
			envRequireClosedLoopback(t, got[supervise.EmbedderHFEndpointEnvVar])
		}
	}
	// Not vacuous: serve got its derived endpoints.
	serveEnv := envSplit(t, h.FakeRecordOf(supervise.ChildServe, st.Children[supervise.ChildServe].PID).Env)
	if serveEnv[config.TEIEndpointEnvVar] == "" || serveEnv[config.LLMEndpointEnvVar] == "" {
		t.Errorf("serve lacks its sidecar endpoints")
	}
	// The two secrets-file locators reach serve verbatim when set (the
	// harness always sets XDG_CONFIG_HOME, to the config fixture), and the
	// override is absent when unset.
	if configHome, ok := h.LookupEnv(config.ConfigHomeEnvVar); !ok || configHome == "" {
		t.Errorf("harness does not set %s", config.ConfigHomeEnvVar)
	} else if got, ok := serveEnv[config.ConfigHomeEnvVar]; !ok || got != configHome {
		t.Errorf("serve's %s (present %v) is not the supervisor's value", config.ConfigHomeEnvVar, ok)
	}
	got, has := serveEnv[config.SecretsFileEnvVar]
	switch {
	case secretsFile && (!has || got != secretsPath):
		t.Errorf("serve's %s (present %v) is not the supervisor's value", config.SecretsFileEnvVar, has)
	case !secretsFile && has:
		t.Errorf("serve has %s although the supervisor's environment does not set it", config.SecretsFileEnvVar)
	}

	// No sentinel name or value reaches any child's environment or argv.
	all := strings.Join(received, "\n")
	for _, s := range sentinels {
		if strings.Contains(all, s.value) {
			t.Errorf("a child's environment or argv contains the value of sentinel %s", s.name)
		}
	}

	// No generated secret value is written anywhere the supervisor writes.
	written := map[string]string{
		"supervisor stdout": sup.Stdout(),
		"supervisor stderr": sup.Stderr(),
		"supervisor log":    h.SupervisorLog(),
	}
	for _, child := range supervise.SupervisedChildren() {
		written[child+" log"] = h.ChildLog(child)
	}
	if data, err := os.ReadFile(config.SupervisorStatePath(h.StateDir)); err == nil {
		written["supervisor state"] = string(data)
	} else {
		t.Errorf("read the supervisor state: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(h.ControlDir, supervise.ControlRecordFileName)); err == nil {
		written["control record"] = string(data)
	} else {
		t.Errorf("read the control record: %v", err)
	}
	for where, text := range written {
		for _, s := range generated {
			if strings.Contains(text, s.value) {
				t.Errorf("%s contains the value of sentinel %s", where, s.name)
			}
		}
	}
}

// envRequireClosedLoopback fails unless endpoint is an http URL on the
// IPv4 loopback address whose port refuses connections.
func envRequireClosedLoopback(t *testing.T, endpoint string) {
	t.Helper()
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" {
		t.Errorf("embedder %s is not an http URL on 127.0.0.1 with a port", supervise.EmbedderHFEndpointEnvVar)
		return
	}
	conn, err := net.DialTimeout("tcp", u.Host, time.Second)
	if err == nil {
		_ = conn.Close()
		t.Errorf("something listens on the embedder's %s; a hub lookup would leave the host or reach a server", supervise.EmbedderHFEndpointEnvVar)
	}
}
