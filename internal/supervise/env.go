package supervise

// The children's environment allowlists.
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
//     source is empty, unless the entry is KeepEmpty: then it is set to
//     the empty string (the chunker's CUDA_VISIBLE_DEVICES in cpu mode).
//
// There is no prefix matching. The global state-directory variable is not
// listed: serve receives its state directory as an explicit --state-dir
// argument.
//
// No secret-bearing variable is listed, so the supervisor reads and
// passes no secret.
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
// Serve also receives RECALL_SQLITE_COMPILE_CACHE_DIR when set and non-empty.
// This optional SQLite cache holds native code and must be private and trusted
// (docs/operator/serve.md, SQLite compilation cache). Neither sidecar gets it.
//
// Library search path: only the sidecars' allowlists have one. The
// embedder's (EmbedderLibraryPathEnvVar) is set only when
// embedder.runtime_lib_dir is configured and then to that directory
// alone; the chunker's (ChunkerLibraryPathEnvVar) likewise only from
// chunker.runtime_lib_dir. No other entry can carry a library directory,
// so no child's library search path includes a CUDA compat directory (the
// config loader refuses either runtime_lib_dir when it directly holds a
// libcuda.so* entry, which every compat directory does).
//
// Devices: the embedder's CUDA_VISIBLE_DEVICES (EmbedderDeviceEnvVar) is
// always the device chosen at its launch (device.go). The chunker's
// (ChunkerDeviceEnvVar) is the device chosen at its launch in a GPU mode,
// and set to the empty string in cpu mode, which hides every CUDA device,
// so even a CUDA build of the chunker sees none. It hides only CUDA
// devices: a build on another GPU backend (Vulkan, SYCL) ignores it, so
// the supported chunker builds are llama.cpp's CPU build and a CUDA
// build. Serve gets neither.
//
// Home: the embedder and the chunker each get HOME (pass-through), so the
// driver's per-user compute cache (~/.nv/ComputeCache) persists across
// launches: a CUDA build without native kernels for the GPU compiles them
// at its first launch and reuses them afterwards. The chunker gets HOME
// in every mode, cpu included.
//
// Offline embedder: HF_ENDPOINT is fixed to EmbedderHFEndpoint, a closed
// loopback URL, so every model-hub lookup outside the recall-owned cache
// fails locally with no network traffic.

import (
	"net"
	"strconv"

	"github.com/gabemahoney/recall/internal/config"
)

// Keep the SQLite dependency out of supervise; env_test.go pins this name.
const compileCacheDirEnvVar = "RECALL_SQLITE_COMPILE_CACHE_DIR"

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

// Chunker environment variable names.
const (
	// ChunkerLibraryPathEnvVar is the dynamic loader's library search
	// path, set for the chunker only from chunker.runtime_lib_dir.
	ChunkerLibraryPathEnvVar = "LD_LIBRARY_PATH"

	// ChunkerDeviceEnvVar restricts the chunker to the device chosen at
	// launch in a GPU mode; empty in cpu mode, hiding every CUDA device.
	ChunkerDeviceEnvVar = "CUDA_VISIBLE_DEVICES"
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

	// EnvFromChunkerRuntimeLibDir: chunker.runtime_lib_dir; absent when
	// unset.
	EnvFromChunkerRuntimeLibDir EnvSource = "chunker.runtime_lib_dir"

	// EnvFromDevice: the device chosen for this launch of the child being
	// built (see device.go). The embedder is never launched without one;
	// the chunker has one in a GPU mode and none ("") in cpu mode; serve
	// never gets this entry.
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

	// KeepEmpty sets a derived entry even when its value is empty, as
	// "NAME=". Without it an empty derived value leaves the entry out.
	KeepEmpty bool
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
	{Name: compileCacheDirEnvVar, PassThrough: true},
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
// environment: HOME, fixed values, the library search path from
// chunker.runtime_lib_dir, and the device chosen at launch, always set
// (empty in cpu mode, hiding every CUDA device). HOME is passed in every
// mode, as for the embedder, so a CUDA build of the chunker without native
// kernels for its GPU keeps the driver's compute cache
// (~/.nv/ComputeCache) across launches instead of recompiling them at
// each; nothing else is taken from the supervisor.
var ChunkerEnvAllowlist = []EnvEntry{
	{Name: "HOME", PassThrough: true},
	{Name: "PATH", Value: ServeEnvPath},
	{Name: "LANG", Value: ServeEnvLang},
	{Name: ChunkerLibraryPathEnvVar, From: EnvFromChunkerRuntimeLibDir},
	{Name: ChunkerDeviceEnvVar, From: EnvFromDevice, KeepEmpty: true},
}

// LoopbackURL returns http://127.0.0.1:<port>, the URL serve is given for
// a sidecar.
func LoopbackURL(port int) string {
	return "http://" + net.JoinHostPort(probeHost, strconv.Itoa(port))
}

// EnvValues returns the derived-entry values for one launch from the
// supervisor config and the device chosen for it ("" when none). An
// empty value means the derived entry is absent, unless it is KeepEmpty.
func EnvValues(cfg config.SupervisorConfig, device string) map[EnvSource]string {
	return map[EnvSource]string{
		EnvFromEmbedderPort:         LoopbackURL(cfg.Embedder.Port),
		EnvFromChunkerPort:          LoopbackURL(cfg.Chunker.Port),
		EnvFromRuntimeLibDir:        cfg.Embedder.RuntimeLibDir,
		EnvFromChunkerRuntimeLibDir: cfg.Chunker.RuntimeLibDir,
		EnvFromDevice:               device,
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
			if v := derived[e.From]; v != "" || e.KeepEmpty {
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
// ChunkerEnvAllowlist for a launch on device: the UUID the
// ChunkerDeviceResolver chose in a GPU mode, or "" in cpu mode (an empty
// ChunkerDeviceEnvVar, hiding every CUDA device).
func ChunkerEnvironment(cfg config.SupervisorConfig, device string, lookup func(string) (string, bool)) []string {
	return BuildEnvironment(ChunkerEnvAllowlist, lookup, EnvValues(cfg, device))
}
