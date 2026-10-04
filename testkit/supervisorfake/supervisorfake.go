// Package supervisorfake is the protocol shared by the supervisor's fake
// child (the fakechild main package below this directory) and the testkit
// supervisor harness that builds, drives and inspects it (SR-18.4).
//
// The fake stands in for every process `recall supervise run` launches in
// a test build: the hook binary (testkit.EnsureSupervisorFakeBinaries)
// links the fake's path in place of recall's own executable, so the
// supervisor launches the fake with serve's unchanged argv
//
//	serve --state-dir <dir> --mcp-port <port>
//
// and serve's allowlisted environment. Neither argv nor environment can
// carry test instructions (the environment is the very thing under test),
// so the fake and the harness talk through files in the fake directory
// below the state directory the fake was given (Dir):
//
//	<state dir>/supervisor-fake/
//	  behavior.json        Behavior every launch reads at start (absent:
//	                       the zero Behavior).
//	  runs/<pid>.json      Record, written by each launch before it does
//	                       anything else observable.
//	  runs/<pid>.signals   One line per signal the launch received
//	                       (Signal.String()), appended as they arrive.
//	  runs/<pid>.exit      A command the harness writes: the launch exits
//	                       with the decimal status it holds.
//
// A foreign fake (a process the test starts itself, which the supervisor
// must never signal) is the same binary given its own state directory.
//
// Extending (Epic 4: sidecar health, `nvidia-smi -L` stand-ins, an unknown
// port holder): add Behavior fields or a role; keep the zero Behavior
// meaning "a well-behaved serve".
package supervisorfake

import (
	"fmt"
	"path/filepath"
	"strconv"
	"time"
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
)

// Flags the fake reads from its argv (serve's flag names).
const (
	StateDirFlag = "--state-dir"
	PortFlag     = "--mcp-port"
)

// Exit statuses the fake uses on its own.
const (
	// ExitUsage: the argv named no state directory.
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

	// Role is argv[1] ("serve" when the supervisor launched it).
	Role string `json:"role"`

	// Args is the argv after the program name, verbatim.
	Args []string `json:"args"`

	// Env is the complete environment, verbatim.
	Env []string `json:"env"`

	// StateDir and Port are the parsed flags (Port 0: not given).
	StateDir string `json:"state_dir"`
	Port     int    `json:"port"`

	StartedAt time.Time `json:"started_at"`
}

// Dir returns the fake directory for a fake given stateDir.
func Dir(stateDir string) string { return filepath.Join(stateDir, DirName) }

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
