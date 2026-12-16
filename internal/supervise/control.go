package supervise

// The control directory: single-instance lock, control record,
// explicit-stop marker and restart requests.
//
// # Location
//
// config.SupervisorControlDir():
//
//	${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
//
// resolved without reading supervisor.yaml, so `recall supervise stop`
// works when that file is missing or invalid, and a shell script (the
// respawn loop) computes the same path.
//
// # Files
//
//	supervisor.lock  Single-instance lock. `recall supervise run` holds a
//	                 non-blocking exclusive flock(2) on it for its whole
//	                 life; a second run that cannot take it exits non-zero
//	                 having started nothing. The descriptor is
//	                 close-on-exec and never passed to a child, so no child
//	                 holds the lock. `recall supervise stop` takes the same
//	                 lock while it stops orphaned children, so no
//	                 supervisor starts underneath it.
//	control.json     Control record, written by run once it holds the
//	                 lock: the supervisor's PID and start identity, the
//	                 state directory and log directory in use. It is how
//	                 stop and restart find the running supervisor and the
//	                 recorded children without a valid config. Left in
//	                 place on exit; readers identity-check the PID.
//	stop             Explicit-stop marker. Present means "explicitly
//	                 stopped": `recall supervise stop` creates it before it
//	                 stops anything; `recall supervise run` refuses to start
//	                 while it exists (so nothing respawns, including a
//	                 supervisor a respawn loop is about to launch); the
//	                 respawn loop exits when it sees it. Only a fresh start
//	                 removes it (the documented start command, or
//	                 ClearStopMarker). Shell test: [ -e "$dir/stop" ].
//	restart-<child>  A pending `recall supervise restart <child>` request.
//	                 The requester writes it and sends the verified
//	                 supervisor SIGUSR1; the supervisor removes it when it
//	                 acts on it.
//
// # Protocol
//
//   - stop: set the marker; SIGTERM the identity-verified supervisor;
//     request a nonblocking stop of the loaded installed user unit;
//     wait (bounded) for the supervisor to stop its children and release
//     the lock; take the lock; stop every recorded, identity-verified child still
//     alive (SIGTERM to its process group, bounded grace, SIGKILL);
//     record those children stopped; release the lock.
//   - restart <child>: refuse unless the lock is held and the control
//     record names a live, identity-verified supervisor; write the
//     request file; SIGUSR1 the supervisor; wait (bounded) until the
//     child's recorded PID changes.
//   - SIGTERM or SIGINT to the supervisor: stop every child it supervises
//     (SIGTERM, bounded grace, SIGKILL), record them stopped, record a
//     clean stop in the heartbeat, exit 0.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// Control directory file names.
const (
	LockFileName          = "supervisor.lock"
	ControlRecordFileName = "control.json"
	StopMarkerFileName    = "stop"
	RestartRequestPrefix  = "restart-"
)

// controlDirPerm and controlFilePerm are the control directory's and its
// files' modes.
const (
	controlDirPerm  os.FileMode = 0o700
	controlFilePerm os.FileMode = 0o600
)

// ErrSupervisorRunning: another supervisor holds the single-instance
// lock.
var ErrSupervisorRunning = errors.New("another recall supervisor is already running")

// InstanceLock is the held single-instance lock.
type InstanceLock struct {
	f *os.File
}

// AcquireInstanceLock takes the single-instance lock in controlDir
// without blocking, creating the directory when missing. It returns
// ErrSupervisorRunning when another process holds the lock. The lock's
// descriptor is close-on-exec (as every descriptor Go opens), so a child
// never inherits it.
func AcquireInstanceLock(controlDir string) (*InstanceLock, error) {
	if err := os.MkdirAll(controlDir, controlDirPerm); err != nil {
		return nil, fmt.Errorf("create supervisor control directory %s: %w", controlDir, err)
	}
	path := filepath.Join(controlDir, LockFileName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, controlFilePerm)
	if err != nil {
		return nil, fmt.Errorf("open supervisor lock %s: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrSupervisorRunning
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return &InstanceLock{f: f}, nil
}

// Release drops the lock. Safe on a nil lock and when called twice.
func (l *InstanceLock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	err := l.f.Close() // closing the only descriptor releases the flock
	l.f = nil
	return err
}

// ControlRecord is control.json.
type ControlRecord struct {
	Version       int       `json:"version"`
	SupervisorPID int       `json:"supervisor_pid"`
	StartIdentity string    `json:"start_identity"`
	StateDir      string    `json:"state_dir"`
	LogDir        string    `json:"log_dir"`
	StartedAt     time.Time `json:"started_at"`
}

// controlRecordVersion is the control record's schema version.
const controlRecordVersion = 1

// WriteControlRecord atomically writes the control record.
func WriteControlRecord(controlDir string, rec ControlRecord) error {
	rec.Version = controlRecordVersion
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("write control record: %w", err)
	}
	return writeFileAtomic(filepath.Join(controlDir, ControlRecordFileName), append(data, '\n'), controlFilePerm)
}

// ReadControlRecord reads the control record. A missing record returns
// fs.ErrNotExist (matched with errors.Is).
func ReadControlRecord(controlDir string) (ControlRecord, error) {
	path := filepath.Join(controlDir, ControlRecordFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		return ControlRecord{}, fmt.Errorf("read control record: %w", err)
	}
	var rec ControlRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return ControlRecord{}, fmt.Errorf("read control record %s: %w", path, err)
	}
	if rec.Version != controlRecordVersion {
		return ControlRecord{}, fmt.Errorf("read control record %s: version %d, want %d", path, rec.Version, controlRecordVersion)
	}
	return rec, nil
}

// supervisorAlive reports whether rec names a live supervisor with the
// recorded identity.
func (rec ControlRecord) supervisorAlive() bool {
	return processMatches(rec.SupervisorPID, rec.StartIdentity)
}

// StopMarkerPath returns the explicit-stop marker's path in controlDir.
func StopMarkerPath(controlDir string) string {
	return filepath.Join(controlDir, StopMarkerFileName)
}

// SetStopMarker creates the explicit-stop marker (durably: written
// beside, synced, renamed), creating controlDir when missing. Its content
// is the time it was set, for operators; only its presence matters.
func SetStopMarker(controlDir string, now time.Time) error {
	if err := os.MkdirAll(controlDir, controlDirPerm); err != nil {
		return fmt.Errorf("create supervisor control directory %s: %w", controlDir, err)
	}
	line := now.UTC().Format(time.RFC3339) + "\n"
	return writeFileAtomic(StopMarkerPath(controlDir), []byte(line), controlFilePerm)
}

// StopMarkerSet reports whether the explicit-stop marker exists.
func StopMarkerSet(controlDir string) (bool, error) {
	_, err := os.Lstat(StopMarkerPath(controlDir))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	default:
		return false, fmt.Errorf("check stop marker: %w", err)
	}
}

// ClearStopMarker removes the explicit-stop marker; a fresh start calls
// it. Removing an absent marker is not an error.
func ClearStopMarker(controlDir string) error {
	if err := os.Remove(StopMarkerPath(controlDir)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("clear stop marker: %w", err)
	}
	return nil
}

// restartRequestPath returns child's restart request file.
func restartRequestPath(controlDir, child string) string {
	return filepath.Join(controlDir, RestartRequestPrefix+child)
}

// writeRestartRequest records a pending restart of child.
func writeRestartRequest(controlDir, child string, now time.Time) error {
	line := now.UTC().Format(time.RFC3339) + "\n"
	return writeFileAtomic(restartRequestPath(controlDir, child), []byte(line), controlFilePerm)
}

// takeRestartRequests removes and returns every pending restart request
// naming one of children. Requests naming anything else are removed and
// ignored.
func takeRestartRequests(controlDir string, children []string) ([]string, error) {
	entries, err := os.ReadDir(controlDir)
	if err != nil {
		return nil, fmt.Errorf("read restart requests: %w", err)
	}
	known := map[string]bool{}
	for _, c := range children {
		known[c] = true
	}
	var out []string
	for _, e := range entries {
		name, ok := strings.CutPrefix(e.Name(), RestartRequestPrefix)
		if !ok || e.IsDir() {
			continue
		}
		if err := os.Remove(filepath.Join(controlDir, e.Name())); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return out, fmt.Errorf("take restart request: %w", err)
		}
		if known[name] {
			out = append(out, name)
		}
	}
	return out, nil
}
