package supervise

// Durable supervisor state: the heartbeat and per-child state. This file is
// the single on-disk contract: status, the
// supervisor's crash recovery (adoption) and `recall supervise stop` all
// read it through ReadState, and every write goes through WriteState.
//
// # Location
//
// One file, config.SupervisorStatePath(stateDir):
//
//	<state dir>/supervisor/state.json
//
// # Schema (version StateSchemaVersion)
//
//	{
//	  "version": 1,
//	  "heartbeat": {
//	    "beat_at":        RFC 3339 time of the last beat,
//	    "interval":       heartbeat_interval, Go duration string ("10s"),
//	    "staleness":      heartbeat_staleness, Go duration string ("30s"),
//	    "supervisor_pid": the writing supervisor's PID,
//	    "started_at":     when that supervisor started,
//	    "stopped_at":     set when it stopped cleanly; absent while running
//	  },
//	  "children": {
//	    "serve": {
//	      "state":                one ChildStatus value,
//	      "reason":               why, for not_started or off (fixed text),
//	      "pid":                  the child's PID while it is recorded live,
//	      "start_identity":       the PID-reuse guard (see procident.go),
//	      "adopted":              true when supervised without being its parent,
//	      "started_at":           when the current process started,
//	      "ready_at":             when it first answered its readiness probe,
//	      "restarts_last_hour":   relaunches inside the trailing hour,
//	      "restart_times":        those relaunch times (bookkeeping),
//	      "consecutive_failures": quick exits since the last healthy run,
//	      "last_exit":            {"at", "code" | "signal", "description"},
//	      "backoff":              {"delay", "next_attempt"} while waiting to relaunch,
//	      "started_degraded":     serve only: true when its current process was
//	                              launched before every sidecar was ready,
//	      "missing_sidecars":     serve only: the sidecars not ready at that
//	                              launch, in start order (embedder, chunker),
//	      "device_mode":          chunker only: the chunker.device_mode its
//	                              current process was launched in (cpu,
//	                              dedicated or shared),
//	      "device":               embedder, and chunker in a GPU mode: the
//	                              device its current process was launched
//	                              on, {"uuid", "gpu_index",
//	                              "mig_device_index" (MIG devices only)},
//	      "updated_at":           when this record last changed
//	    },
//	    "embedder": { the same keys, without the serve-only and chunker-only ones },
//	    "chunker":  { the same keys, without the serve-only ones }
//	  }
//	}
//
// The heartbeat carries the effective staleness, so a reader never reads
// supervisor.yaml: a heartbeat whose beat_at is older than staleness, or
// that carries stopped_at, means "not running" (Heartbeat.Running).
// restarts_last_hour is computed and written by the supervisor, never by
// readers. The state holds no secret and no environment value.
//
// Growth is additive: the sidecar children (embedder, chunker) are
// entries under "children", and serve's degraded-start fields
// (started_degraded, missing_sidecars), the sidecars' device and the
// chunker's device_mode are keys omitted when unset, so a state written
// before them reads the same (a chunker recorded before device_mode has
// none). StateSchemaVersion changes only for an incompatible change.
//
// # Atomicity
//
// WriteState writes a temporary file beside state.json, syncs it and
// renames it over state.json, so a reader sees the previous file or the
// new one, never a partial file. ReadState distinguishes a missing state
// (ErrStateMissing) from a corrupt (ErrStateCorrupt) or unreadable
// (ErrStateUnreadable) one.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// StateSchemaVersion is the version WriteState stamps and ReadState
// accepts.
const StateSchemaVersion = 1

// MaxStateFileBytes bounds how much ReadState reads; a larger file is
// corrupt.
const MaxStateFileBytes = 1 << 20

// stateDirPerm and stateFilePerm are the modes of the state
// subdirectory and file.
const (
	stateDirPerm  os.FileMode = 0o755
	stateFilePerm os.FileMode = 0o644
)

// Child names. They are the keys under "children", the names `recall
// supervise restart` accepts, and (as log writers) the names of the
// children's log files.
const (
	// ChildServe is the recall serve child.
	ChildServe = "serve"

	// ChildEmbedder is the embedding sidecar (TEI, GPU build).
	ChildEmbedder = "embedder"

	// ChildChunker is the chunking sidecar (llama-server; on the CPU, or
	// on a GPU as chunker.device_mode says).
	ChildChunker = "chunker"
)

// Fixed reasons the supervisor records (ChildState.Reason).
// A device-selection failure records the device resolver's own fixed text
// (the ReasonDevice* constants in device.go); a port conflict records
// PortConflictReason.
const (
	// ReasonSemanticSearchOff: the startup switch disables the sidecar.
	ReasonSemanticSearchOff = "semantic search is off"

	// ReasonSupervisorStarting: the supervisor is bringing the child under
	// supervision.
	ReasonSupervisorStarting = "supervisor starting"

	// ReasonLaunchFailed: the child's executable could not be started; the
	// supervisor log has the error.
	ReasonLaunchFailed = "launch failed"

	// ReasonAwaitingSidecars: serve is held until both sidecars answer
	// their health endpoints or readiness_bound expires.
	ReasonAwaitingSidecars = "waiting for the sidecars to become ready"
)

// PortConflictReason is the reason recorded with ChildPortConflict: port
// is held by a process the supervisor did not start.
func PortConflictReason(port int) string {
	return fmt.Sprintf("port %d is held by a process this supervisor did not start", port)
}

// ChildStatus is one child's supervision state.
type ChildStatus string

// Child states.
const (
	// ChildRunning: the child is up and answered its readiness probe.
	ChildRunning ChildStatus = "running"

	// ChildWaiting: the child was launched or adopted and has not yet
	// answered its readiness probe.
	ChildWaiting ChildStatus = "waiting"

	// ChildBackoff: the child exited and waits for its next attempt
	// (ChildState.Backoff says when).
	ChildBackoff ChildStatus = "backoff"

	// ChildPortConflict: an unknown process holds the sidecar's port, so
	// the sidecar is not launched (ChildState.Reason names the port).
	// Produced for the sidecars only, never for serve.
	ChildPortConflict ChildStatus = "port_conflict"

	// ChildNotStarted: the supervisor could not start the child
	// (ChildState.Reason says why).
	ChildNotStarted ChildStatus = "not_started"

	// ChildStopped: the child was stopped on purpose and is not
	// relaunched until the next start or restart.
	ChildStopped ChildStatus = "stopped"

	// ChildOff: semantic search was off when the supervisor started, so
	// the sidecar has no process, restart bookkeeping or pending work.
	ChildOff ChildStatus = "off"
)

// ChildStatuses returns every child state value.
func ChildStatuses() []ChildStatus {
	return []ChildStatus{ChildRunning, ChildWaiting, ChildBackoff, ChildPortConflict, ChildNotStarted, ChildStopped, ChildOff}
}

// Valid reports whether s is a defined child state.
func (s ChildStatus) Valid() bool {
	for _, v := range ChildStatuses() {
		if s == v {
			return true
		}
	}
	return false
}

// State is the whole durable supervisor state.
type State struct {
	Version   int                   `json:"version"`
	Heartbeat Heartbeat             `json:"heartbeat"`
	Children  map[string]ChildState `json:"children"`
}

// Heartbeat is the supervisor's liveness record.
type Heartbeat struct {
	BeatAt        time.Time  `json:"beat_at"`
	Interval      Duration   `json:"interval"`
	Staleness     Duration   `json:"staleness"`
	SupervisorPID int        `json:"supervisor_pid"`
	StartedAt     time.Time  `json:"started_at"`
	StoppedAt     *time.Time `json:"stopped_at,omitempty"`
}

// Running reports whether the heartbeat says the supervisor is running at
// now: it has not recorded a clean stop and its last beat is no older
// than its recorded staleness.
func (h Heartbeat) Running(now time.Time) bool {
	if h.StoppedAt != nil || h.BeatAt.IsZero() {
		return false
	}
	return now.Sub(h.BeatAt) <= time.Duration(h.Staleness)
}

// ChildState is one child's durable record.
type ChildState struct {
	State               ChildStatus   `json:"state"`
	Reason              string        `json:"reason,omitempty"`
	PID                 int           `json:"pid,omitempty"`
	StartIdentity       string        `json:"start_identity,omitempty"`
	Adopted             bool          `json:"adopted,omitempty"`
	StartedAt           *time.Time    `json:"started_at,omitempty"`
	ReadyAt             *time.Time    `json:"ready_at,omitempty"`
	RestartsLastHour    int           `json:"restarts_last_hour"`
	RestartTimes        []time.Time   `json:"restart_times,omitempty"`
	ConsecutiveFailures int           `json:"consecutive_failures"`
	LastExit            *ExitStatus   `json:"last_exit,omitempty"`
	Backoff             *BackoffState `json:"backoff,omitempty"`

	// StartedDegraded (serve only) is true when the current process was
	// launched before every sidecar was ready: readiness_bound expired
	// first, or serve was relaunched while a sidecar was down.
	StartedDegraded bool `json:"started_degraded,omitempty"`

	// MissingSidecars (serve only) names the sidecars that were not ready
	// at that launch, in start order. Empty unless StartedDegraded.
	MissingSidecars []string `json:"missing_sidecars,omitempty"`

	// DeviceMode (chunker only) is the chunker.device_mode the current
	// process was launched in (see device.go). Absent while no process is
	// recorded.
	DeviceMode config.ChunkerDeviceMode `json:"device_mode,omitempty"`

	// Device (embedder, and chunker in a GPU mode) is the device the
	// current process was launched on (see device.go). Absent while no
	// process is recorded.
	Device *SelectedDevice `json:"device,omitempty"`

	UpdatedAt time.Time `json:"updated_at"`
}

// ExitStatus is how a child's process ended. Exactly one of Code and
// Signal is set when the status is known; an adopted child's exit status
// is unknown (neither set).
type ExitStatus struct {
	At          time.Time `json:"at"`
	Code        *int      `json:"code,omitempty"`
	Signal      string    `json:"signal,omitempty"`
	Description string    `json:"description"`
}

// BackoffState is a pending relaunch.
type BackoffState struct {
	Delay       Duration  `json:"delay"`
	NextAttempt time.Time `json:"next_attempt"`
}

// Duration is a time.Duration that encodes as a Go duration string.
type Duration time.Duration

// MarshalJSON encodes d as a Go duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON decodes a Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Errors ReadState returns, matched with errors.Is.
var (
	// ErrStateMissing: no state file (no supervisor has run against
	// this state directory).
	ErrStateMissing = errors.New("supervisor state missing")

	// ErrStateCorrupt: the file exists but is not a valid state of
	// StateSchemaVersion.
	ErrStateCorrupt = errors.New("supervisor state corrupt")

	// ErrStateUnreadable: the file exists but cannot be read.
	ErrStateUnreadable = errors.New("supervisor state unreadable")
)

// ReadState reads the durable supervisor state in stateDir. See the
// Err* variables for the failure classes.
func ReadState(stateDir string) (State, error) {
	path := config.SupervisorStatePath(stateDir)
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return State{}, ErrStateMissing
		}
		return State{}, fmt.Errorf("%w: %s: %v", ErrStateUnreadable, path, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxStateFileBytes+1))
	if err != nil {
		return State{}, fmt.Errorf("%w: %s: %v", ErrStateUnreadable, path, err)
	}
	if len(data) > MaxStateFileBytes {
		return State{}, fmt.Errorf("%w: %s: larger than %d bytes", ErrStateCorrupt, path, MaxStateFileBytes)
	}
	var s State
	if err := json.Unmarshal(data, &s); err != nil {
		return State{}, fmt.Errorf("%w: %s: %v", ErrStateCorrupt, path, err)
	}
	if err := s.validate(); err != nil {
		return State{}, fmt.Errorf("%w: %s: %v", ErrStateCorrupt, path, err)
	}
	return s, nil
}

// WriteState atomically replaces the durable state in stateDir with s,
// stamping StateSchemaVersion. It creates the state subdirectory when
// missing. A state carrying an undefined child state is refused.
func WriteState(stateDir string, s State) error {
	s.Version = StateSchemaVersion
	if err := s.validate(); err != nil {
		return fmt.Errorf("write supervisor state: %w", err)
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("write supervisor state: encode: %w", err)
	}
	return writeFileAtomic(config.SupervisorStatePath(stateDir), append(data, '\n'), stateFilePerm)
}

// validate checks the invariants every reader relies on.
func (s State) validate() error {
	if s.Version != StateSchemaVersion {
		return fmt.Errorf("schema version %d, want %d", s.Version, StateSchemaVersion)
	}
	for name, c := range s.Children {
		if !c.State.Valid() {
			return fmt.Errorf("child %q: undefined state %q", name, c.State)
		}
	}
	return nil
}

// writeFileAtomic writes data to a temporary file beside path, syncs it
// and renames it over path, creating path's directory when missing.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, stateDirPerm); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpName) // best effort: the write already failed
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	committed = true
	return nil
}
