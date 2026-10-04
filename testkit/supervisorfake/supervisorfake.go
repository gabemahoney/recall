// Package supervisorfake is the protocol shared by the supervisor's fake
// child (the fakechild main package below this directory) and the testkit
// supervisor harness that builds, drives and inspects it (SR-18.4).
//
// The fake stands in for every process `recall supervise run` launches in
// a test build, in one of three roles taken from its argv (RoleOf):
//
//   - serve: the hook binary (testkit.EnsureSupervisorFakeBinaries) links
//     the fake's path in place of recall's own executable, so the
//     supervisor launches it with serve's unchanged argv
//     serve --state-dir <dir> --mcp-port <port>;
//   - embedder and chunker: the harness's config points embedder.binary
//     and chunker.binary at the fake, so the supervisor launches it with
//     the sidecars' production argv (supervise.EmbedderArgs,
//     supervise.ChunkerArgs): --model-id ... --huggingface-hub-cache <hub
//     cache> ... --port <port> for the embedder, --model <model> ...
//     --port <port> for the chunker.
//
// Each launch receives its child's allowlisted environment. Neither argv
// nor environment can carry test instructions (both are what is under
// test), so the fake and the harness talk through files in the fake
// directory of its role:
//
//   - serve (and a foreign fake): Dir(<the --state-dir it was given>);
//   - a sidecar: SidecarDir(<its model path>, role), beside its model
//     (the hub-cache directory itself is never written).
//
// Inside a fake directory:
//
//	behavior.json        Behavior every launch reads at start (absent:
//	                     the zero Behavior).
//	runs/<pid>.json      Record, written by each launch before it does
//	                     anything else observable.
//	runs/<pid>.signals   One line per signal the launch received
//	                     (Signal.String()), appended as they arrive.
//	runs/<pid>.exit      A command the harness writes: the launch exits
//	                     with the decimal status it holds.
//	runs/<pid>.health    A command the harness writes: HealthHealthy or
//	                     HealthUnhealthy, overriding Behavior's health
//	                     from then on.
//
// Health: a listening launch answers every HTTP request. While healthy it
// answers 200: the embedder's InfoPath with an Info naming the --model-id
// it was given, every other path with ResponseBody; while unhealthy it
// answers 503 (the sidecars' health checks need a 2xx; serve's readiness
// takes any answer, so serve is unaffected).
//
// A foreign fake (a process the test starts itself, which the supervisor
// must never signal, for example the unknown holder of a sidecar port) is
// the same binary given its own state directory and the role "foreign".
//
// The package also holds the protocol and the constant listings of the
// `nvidia-smi -L` stand-in (nvidiasmi.go; program fakenvidiasmi).
package supervisorfake

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// DirName is the fake directory's name inside the fake's state
// directory.
const DirName = "supervisor-fake"

// File names inside the fake directory.
const (
	BehaviorFileName = "behavior.json"
	RunsDirName      = "runs"
	recordSuffix     = ".json"
	signalsSuffix    = ".signals"
	exitSuffix       = ".exit"
	healthSuffix     = ".health"
)

// Flags the fake reads from its argv: serve's, and the sidecars' (the
// supervisor's own flag constants, so the two cannot drift).
const (
	StateDirFlag = "--state-dir"
	PortFlag     = "--mcp-port"

	SidecarPortFlag  = supervise.SidecarPortFlag
	ModelIDFlag      = supervise.EmbedderModelIDFlag
	HubCacheFlag     = supervise.EmbedderHubCacheFlag
	ChunkerModelFlag = supervise.ChunkerModelFlag
)

// Roles a launch can play (Record.Role).
const (
	RoleServe    = supervise.ChildServe
	RoleEmbedder = supervise.ChildEmbedder
	RoleChunker  = supervise.ChildChunker
	RoleForeign  = "foreign"
)

// InfoPath is the path the embedder role answers with an Info (TEI's
// model-info endpoint, which the supervisor probes).
const InfoPath = supervise.EmbedderHealthPath

// Info is the embedder role's InfoPath answer.
type Info struct {
	// ModelID is the --model-id value the launch was given.
	ModelID string `json:"model_id"`
}

// Health command values (runs/<pid>.health).
const (
	HealthHealthy   = "healthy"
	HealthUnhealthy = "unhealthy"
)

// Exit statuses the fake uses on its own.
const (
	// ExitUsage: the argv named no state directory (serve, foreign) or no
	// model (a sidecar).
	ExitUsage = 2

	// ExitPortTaken: the port could not be bound (another process holds
	// it).
	ExitPortTaken = 3

	// ExitSetup: the fake directory or its record could not be written.
	ExitSetup = 4

	// ExitLifetime: the fake outlived MaxLifetime and exited on its own.
	ExitLifetime = 5
)

// MaxLifetime bounds a fake's life. It is a backstop only: the harness
// reaps every fake in t.Cleanup, but a test process killed outright
// (go test -timeout, a crash) runs no cleanup, and a supervised fake is
// deliberately not tied to its parent's life (adoption needs it to
// survive the supervisor). No supervisor test runs a fake this long.
const MaxLifetime = 5 * time.Minute

// CommandPollInterval is how often the fake checks for an exit command.
const CommandPollInterval = 50 * time.Millisecond

// ResponseBody is what the fake answers every HTTP request with (status
// 200), so the supervisor's readiness probe reads it ready.
const ResponseBody = "recall supervisor fake\n"

// Behavior tells every subsequent launch how to behave. The zero value is
// a well-behaved serve: bind the port, answer HTTP, exit 0 on SIGTERM or
// SIGINT.
type Behavior struct {
	// ExitOnStart makes a launch exit with ExitCode right after it
	// records itself, before binding its port (a quick-exit child).
	ExitOnStart bool `json:"exit_on_start,omitempty"`

	// ExitCode is the status for ExitOnStart.
	ExitCode int `json:"exit_code,omitempty"`

	// IgnoreSIGTERM makes a launch record SIGTERM and SIGINT and keep
	// running, to exercise the stop grace and SIGKILL escalation.
	IgnoreSIGTERM bool `json:"ignore_sigterm,omitempty"`

	// OutputBytes makes a launch write this many bytes of FillerLine
	// lines to stdout right after StartLine (rounded up to whole lines),
	// to exercise the child log cap.
	OutputBytes int64 `json:"output_bytes,omitempty"`

	// NoListen makes a launch keep running without binding its port: a
	// child that is alive but never ready, so a test can show that an
	// answer from another process on the port does not make it ready.
	NoListen bool `json:"no_listen,omitempty"`

	// Unhealthy makes a launch answer 503 to every request (a sidecar that
	// is listening but never passes its health check) until a health
	// command says otherwise.
	Unhealthy bool `json:"unhealthy,omitempty"`

	// ReadyAfter makes a launch answer 503 for this long after it binds
	// its port, then 200 (a sidecar loading its model).
	ReadyAfter time.Duration `json:"ready_after,omitempty"`
}

// FillerLine is the line OutputBytes repeats (newline included).
const FillerLine = "recall supervisor fake filler: the quick brown fox jumps over the lazy dog\n"

// Record is what a launch writes about itself.
type Record struct {
	PID  int `json:"pid"`
	PPID int `json:"ppid"`

	// Identity is the launch's start identity in the supervisor's format
	// (supervise.ProcessIdentity), read by the fake itself.
	Identity string `json:"identity"`

	// Role is RoleOf(argv).
	Role string `json:"role"`

	// Args is the argv after the program name, verbatim.
	Args []string `json:"args"`

	// Env is the complete environment, verbatim.
	Env []string `json:"env"`

	// StateDir and Port are the parsed flags: --state-dir, and --mcp-port
	// or --port (Port 0: not given).
	StateDir string `json:"state_dir"`
	Port     int    `json:"port"`

	// ModelID and Model are the sidecar flags: --model-id, and
	// --huggingface-hub-cache (embedder) or --model (chunker).
	ModelID string `json:"model_id,omitempty"`
	Model   string `json:"model,omitempty"`

	StartedAt time.Time `json:"started_at"`
}

// Dir returns the fake directory for a fake given stateDir.
func Dir(stateDir string) string { return filepath.Join(stateDir, DirName) }

// SidecarDir returns the fake directory of sidecar role launched with
// model path model: "<DirName>-<role>" beside the model.
func SidecarDir(model, role string) string {
	return filepath.Join(filepath.Dir(model), DirName+"-"+role)
}

// Args are a launch's parsed argv.
type Args struct {
	Role, StateDir, ModelID, Model string
	Port                           int
}

// ParseArgs reads the role and the flags, in "--flag value" or
// "--flag=value" form; anything else is ignored. The role is a leading
// non-flag word (serve, foreign), else embedder when --model-id is given,
// else chunker when --model is given, else "".
func ParseArgs(argv []string) Args {
	var a Args
	if len(argv) > 0 && !strings.HasPrefix(argv[0], "-") {
		a.Role = argv[0]
	}
	var hubCache, chunkerModel string
	for i := 0; i < len(argv); i++ {
		name, value, hasValue := strings.Cut(argv[i], "=")
		if !hasValue && i+1 < len(argv) {
			value = argv[i+1]
		}
		switch name {
		case StateDirFlag:
			a.StateDir = value
		case PortFlag, SidecarPortFlag:
			a.Port, _ = strconv.Atoi(value)
		case ModelIDFlag:
			a.ModelID = value
		case HubCacheFlag:
			hubCache = value
		case ChunkerModelFlag:
			chunkerModel = value
		}
	}
	switch {
	case a.Role != "":
	case a.ModelID != "":
		a.Role, a.Model = RoleEmbedder, hubCache
	case chunkerModel != "":
		a.Role, a.Model = RoleChunker, chunkerModel
	}
	return a
}

// Dir returns the launch's fake directory, or "" when its argv names
// none (no state directory for serve or foreign, no model for a sidecar).
func (a Args) Dir() string {
	switch a.Role {
	case RoleEmbedder, RoleChunker:
		if a.Model == "" {
			return ""
		}
		return SidecarDir(a.Model, a.Role)
	}
	if a.StateDir == "" {
		return ""
	}
	return Dir(a.StateDir)
}

// BehaviorPath returns the behavior file in the fake directory dir.
func BehaviorPath(dir string) string { return filepath.Join(dir, BehaviorFileName) }

// RunsDir returns the runs directory in the fake directory dir.
func RunsDir(dir string) string { return filepath.Join(dir, RunsDirName) }

// RecordPath returns launch pid's record in the fake directory dir.
func RecordPath(dir string, pid int) string {
	return filepath.Join(RunsDir(dir), strconv.Itoa(pid)+recordSuffix)
}

// SignalsPath returns launch pid's signal log in the fake directory dir.
func SignalsPath(dir string, pid int) string {
	return filepath.Join(RunsDir(dir), strconv.Itoa(pid)+signalsSuffix)
}

// ExitCommandPath returns launch pid's exit command in the fake
// directory dir.
func ExitCommandPath(dir string, pid int) string {
	return filepath.Join(RunsDir(dir), strconv.Itoa(pid)+exitSuffix)
}

// HealthCommandPath returns launch pid's health command in the fake
// directory dir.
func HealthCommandPath(dir string, pid int) string {
	return filepath.Join(RunsDir(dir), strconv.Itoa(pid)+healthSuffix)
}

// RecordPID parses a record file name ("<pid>.json"); ok is false for
// any other file.
func RecordPID(name string) (pid int, ok bool) {
	if filepath.Ext(name) != recordSuffix {
		return 0, false
	}
	pid, err := strconv.Atoi(name[:len(name)-len(recordSuffix)])
	if err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

// StartLine is the line a launch prints to stdout once it has recorded
// itself; under the supervisor it lands in the child's log file.
func StartLine(role string, pid int) string {
	return fmt.Sprintf("recall supervisor fake: %s pid %d started", role, pid)
}
