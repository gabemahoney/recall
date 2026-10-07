package supervise

// The children's environment allowlists (SR-15.3, SR-15.1, SR-16.5).
//
// A supervised child never inherits the supervisor's environment, and the
// supervisor never unsets named variables from it: each child's
// environment is built from an empty map with exactly the entries of its
// allowlist (ServeEnvAllowlist, EmbedderEnvAllowlist,
// ChunkerEnvAllowlist). Each entry is one of:
//
//   - fixed: the entry's Value;
//   - pass-through: copied by its exact name from the supervisor's own
//     environment, only when set and non-empty;
//   - derived: computed by the supervisor from supervisor.yaml or from the
//     launch (the entry's From names the source), and absent when that
//     source is empty.
//
// There is no prefix matching. The global state-directory variable is not
// listed: serve receives its state directory as an explicit --state-dir
// argument.
//
// No Slack token and no other secret-bearing variable is listed, so the
// supervisor reads and passes no secret. Supervised serve therefore runs
// without the legacy Slack tail (it takes serve's no-credentials path);
// foreground `recall serve` remains the way to run the tail.
//
// config.ConnectorBaseURLEnvVar, the connectors' test-only base-URL
// override, is never listed either, so supervised serve always calls
// the connectors' production URLs.
//
// Serve reads the secrets file itself (config.SecretsFilePath). Its
// allowlist passes the two variables that locate the file,
// XDG_CONFIG_HOME and config.SecretsFileEnvVar, so supervised serve and
// the CLI resolve the same file. Both name a path, never a secret, and
// the supervisor never opens the file.
//
// Library search path: only the embedder's allowlist has one
// (EmbedderLibraryPathEnvVar), set only when embedder.runtime_lib_dir is
// configured and then to that directory alone. No other entry can carry a
// library directory, so no child's library search path includes a CUDA
// compat directory (the config loader refuses a runtime_lib_dir that
// directly holds a libcuda.so* entry, which every compat directory does).
//
// Offline embedder: HF_ENDPOINT is fixed to EmbedderHFEndpoint, a closed
// loopback URL, so every model-hub lookup outside the recall-owned cache
// fails locally with no network traffic.

import (
	"net"
	"strconv"

	"github.com/gabemahoney/recall/internal/config"
)

// ServeEnvPath is the fixed PATH every child receives.
const ServeEnvPath = "/usr/local/bin:/usr/bin:/bin"

// ServeEnvLang is the fixed LANG every child receives.
const ServeEnvLang = "C.UTF-8"

// EmbedderHFEndpoint is the embedder's fixed HF_ENDPOINT: a loopback URL
// on a port nothing serves, so a hub lookup fails at once, locally.
const EmbedderHFEndpoint = "http://127.0.0.1:1"

// Embedder environment variable names.
const (
	// EmbedderHFEndpointEnvVar is the model hub's base URL variable the
	// embedder reads.
	EmbedderHFEndpointEnvVar = "HF_ENDPOINT"

	// EmbedderLibraryPathEnvVar is the dynamic loader's library search
	// path, set only for the embedder.
	EmbedderLibraryPathEnvVar = "LD_LIBRARY_PATH"

	// EmbedderDeviceEnvVar restricts the embedder to the device chosen at
	// launch (a GPU or MIG device UUID).
	EmbedderDeviceEnvVar = "CUDA_VISIBLE_DEVICES"
)

// EnvSource names where a derived entry's value comes from.
type EnvSource string

// Derived-entry sources.
const (
	// EnvFromEmbedderPort: http://127.0.0.1:<embedder.port>.
	EnvFromEmbedderPort EnvSource = "embedder.port"

	// EnvFromChunkerPort: http://127.0.0.1:<chunker.port>.
	EnvFromChunkerPort EnvSource = "chunker.port"

	// EnvFromRuntimeLibDir: embedder.runtime_lib_dir; absent when unset.
	EnvFromRuntimeLibDir EnvSource = "embedder.runtime_lib_dir"

	// EnvFromDevice: the device the DeviceResolver chose for this launch.
	// The embedder is never launched without one (see device.go); the
	// other children never get this entry.
	EnvFromDevice EnvSource = "device"
)

// EnvEntry is one allowlisted variable.
type EnvEntry struct {
	// Name is the variable's exact name.
	Name string

	// Value is the fixed value; used when PassThrough is false and From
	// is empty.
	Value string

	// PassThrough copies the variable by exact name from the
	// supervisor's environment, when set and non-empty.
	PassThrough bool

	// From, when set, derives the value from that source (EnvValues).
	From EnvSource
}

// ServeEnvAllowlist is the complete definition of serve's environment
// under supervision. Each pass-through name is non-secret. The TEI and
// LLM endpoints are derived from embedder.port and chunker.port, so serve
// talks to the sidecars the supervisor runs, on whatever ports they are
// configured on. XDG_CONFIG_HOME and the secrets-file override locate
// the secrets file serve reads (paths only).
var ServeEnvAllowlist = []EnvEntry{
	{Name: "HOME", PassThrough: true},
	{Name: "PATH", Value: ServeEnvPath},
	{Name: "LANG", Value: ServeEnvLang},
	{Name: "TMPDIR", PassThrough: true},
	{Name: config.TEIEndpointEnvVar, From: EnvFromEmbedderPort},
	{Name: config.LLMEndpointEnvVar, From: EnvFromChunkerPort},
	{Name: config.QueryLogEnvVar, PassThrough: true},
	{Name: config.InvocationLogCapEnvVar, PassThrough: true},
	{Name: config.ConfigHomeEnvVar, PassThrough: true},
	{Name: config.SecretsFileEnvVar, PassThrough: true},
}

// EmbedderEnvAllowlist is the complete definition of the embedder's
// environment. HOME is passed so the GPU runtime can keep its per-user
// compute cache; nothing else is taken from the supervisor.
var EmbedderEnvAllowlist = []EnvEntry{
	{Name: "HOME", PassThrough: true},
	{Name: "PATH", Value: ServeEnvPath},
	{Name: "LANG", Value: ServeEnvLang},
	{Name: EmbedderHFEndpointEnvVar, Value: EmbedderHFEndpoint},
	{Name: EmbedderLibraryPathEnvVar, From: EnvFromRuntimeLibDir},
	{Name: EmbedderDeviceEnvVar, From: EnvFromDevice},
}

// ChunkerEnvAllowlist is the complete definition of the chunker's
// environment: fixed values only, and no library search path.
var ChunkerEnvAllowlist = []EnvEntry{
	{Name: "PATH", Value: ServeEnvPath},
	{Name: "LANG", Value: ServeEnvLang},
}

// LoopbackURL returns http://127.0.0.1:<port>, the URL serve is given for
// a sidecar.
func LoopbackURL(port int) string {
	return "http://" + net.JoinHostPort(probeHost, strconv.Itoa(port))
}

// EnvValues returns the derived-entry values for one launch from the
// supervisor config and the device chosen for it ("" when none). An
// empty value means the derived entry is absent.
func EnvValues(cfg config.SupervisorConfig, device string) map[EnvSource]string {
	return map[EnvSource]string{
		EnvFromEmbedderPort:  LoopbackURL(cfg.Embedder.Port),
		EnvFromChunkerPort:   LoopbackURL(cfg.Chunker.Port),
		EnvFromRuntimeLibDir: cfg.Embedder.RuntimeLibDir,
		EnvFromDevice:        device,
	}
}

// BuildEnvironment builds an environment from allowlist. lookup reads the
// supervisor's own environment (os.LookupEnv in production); only the
// allowlist's pass-through names are ever looked up. derived holds the
// derived entries' values (EnvValues). The result is in allowlist order,
// as "NAME=value" entries.
func BuildEnvironment(allowlist []EnvEntry, lookup func(string) (string, bool), derived map[EnvSource]string) []string {
	env := make([]string, 0, len(allowlist))
	for _, e := range allowlist {
		switch {
		case e.From != "":
			if v := derived[e.From]; v != "" {
				env = append(env, e.Name+"="+v)
			}
		case e.PassThrough:
			if v, ok := lookup(e.Name); ok && v != "" {
				env = append(env, e.Name+"="+v)
			}
		default:
			env = append(env, e.Name+"="+e.Value)
		}
	}
	return env
}

// ServeEnvironment builds serve's environment from ServeEnvAllowlist.
func ServeEnvironment(cfg config.SupervisorConfig, lookup func(string) (string, bool)) []string {
	return BuildEnvironment(ServeEnvAllowlist, lookup, EnvValues(cfg, ""))
}

// EmbedderEnvironment builds the embedder's environment from
// EmbedderEnvAllowlist for a launch on device, the UUID the
// DeviceResolver chose (the embedder is never launched without one).
func EmbedderEnvironment(cfg config.SupervisorConfig, device string, lookup func(string) (string, bool)) []string {
	return BuildEnvironment(EmbedderEnvAllowlist, lookup, EnvValues(cfg, device))
}

// ChunkerEnvironment builds the chunker's environment from
// ChunkerEnvAllowlist.
func ChunkerEnvironment(cfg config.SupervisorConfig, lookup func(string) (string, bool)) []string {
	return BuildEnvironment(ChunkerEnvAllowlist, lookup, EnvValues(cfg, ""))
}
