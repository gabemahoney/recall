package supervise

// Read-only access to recall's own processes for the operator's
// secrets-exposure check (`recall secrets check-exposure`).
//
// The check searches the arguments and environment of the respawn loop,
// the supervisor and each child. It finds them only through recall-owned
// state, never by matching a process name:
//
//   - the supervisor: the control record's PID and start identity
//     (control.json in the control directory);
//   - each child: its PID and start identity in the durable state
//     (state.json in the supervised state directory);
//   - the respawn loop: the supervisor's parent, accepted only when that
//     process holds an open descriptor on the loop's lock file
//     (LoopLockFileName in the control directory), which only the loop
//     does: every command the loop runs gets the descriptor closed.
//
// Every read is bracketed by an identity check (procident.go): a process
// that is not alive with its recorded identity before and after the read
// is ErrProcessNotRunning, so a reused PID is never read as recall's.
// Nothing here signals, writes or changes a process.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// LoopLockFileName is the respawn loop's single-instance lock in the
// control directory (deploy/recall-supervise-loop).
const LoopLockFileName = "loop.lock"

// ProcessRef names one recorded process: its PID and start identity.
type ProcessRef struct {
	PID      int
	Identity string
}

// ErrProcessNotRunning: no live process has the recorded PID and start
// identity (it exited, or the PID now names another process).
var ErrProcessNotRunning = errors.New("process is not running with its recorded identity")

// ReadProcessArgs returns the raw argument vector of the recorded
// process (/proc/<pid>/cmdline: NUL-separated).
func ReadProcessArgs(ref ProcessRef) ([]byte, error) {
	return readVerified(ref, "cmdline")
}

// ReadProcessEnviron returns the raw initial environment of the recorded
// process (/proc/<pid>/environ: NUL-separated NAME=value entries).
func ReadProcessEnviron(ref ProcessRef) ([]byte, error) {
	return readVerified(ref, "environ")
}

// readVerified reads /proc/<pid>/<name> when the process is alive with
// its recorded identity before and after the read.
func readVerified(ref ProcessRef, name string) ([]byte, error) {
	if !processMatches(ref.PID, ref.Identity) {
		return nil, ErrProcessNotRunning
	}
	data, err := os.ReadFile(procRoot + "/" + strconv.Itoa(ref.PID) + "/" + name)
	if err != nil {
		if !processMatches(ref.PID, ref.Identity) {
			return nil, ErrProcessNotRunning
		}
		return nil, fmt.Errorf("read process %d %s: %w", ref.PID, name, err)
	}
	if !processMatches(ref.PID, ref.Identity) {
		return nil, ErrProcessNotRunning
	}
	return data, nil
}

// RespawnLoopOf returns the respawn loop that runs the recorded
// supervisor: the supervisor's parent, with its start identity, when
// that parent holds an open descriptor on the loop lock in controlDir.
// It returns ErrProcessNotRunning when the supervisor is not alive with
// its identity, and ErrNotRespawnLoop when its parent does not hold the
// lock (a supervisor run in the foreground, or one whose loop has died
// and left it to init) or the parent's descriptors cannot be read.
func RespawnLoopOf(supervisor ProcessRef, controlDir string) (ProcessRef, error) {
	if !processMatches(supervisor.PID, supervisor.Identity) {
		return ProcessRef{}, ErrProcessNotRunning
	}
	st, err := readProcStat(supervisor.PID)
	if err != nil || st.ppid <= 1 {
		return ProcessRef{}, ErrNotRespawnLoop
	}
	parent := st.ppid
	identity, err := ProcessIdentity(parent)
	if err != nil {
		return ProcessRef{}, ErrNotRespawnLoop
	}
	lock, err := os.Stat(filepath.Join(controlDir, LoopLockFileName))
	if err != nil || !holdsLoopLock(parent, lock) {
		return ProcessRef{}, ErrNotRespawnLoop
	}
	// The supervisor still has that parent and the parent its identity,
	// so the descriptor read above belonged to this process.
	if st2, err := readProcStat(supervisor.PID); err != nil || st2.ppid != parent ||
		!processMatches(supervisor.PID, supervisor.Identity) || !processMatches(parent, identity) {
		return ProcessRef{}, ErrNotRespawnLoop
	}
	return ProcessRef{PID: parent, Identity: identity}, nil
}

// ErrNotRespawnLoop: the supervisor's parent is not a process holding
// the respawn loop's lock, or its descriptors cannot be read.
var ErrNotRespawnLoop = errors.New("the supervisor's parent does not hold the respawn loop's lock")

// holdsLoopLock reports whether pid has an open descriptor on the loop
// lock file described by lock. Only pid's own descriptor links are read,
// and only a link whose target is named LoopLockFileName is stat'ed, so
// no other file is touched. An unreadable descriptor directory holds
// nothing.
func holdsLoopLock(pid int, lock os.FileInfo) bool {
	dir := procRoot + "/" + strconv.Itoa(pid) + "/fd"
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		link := dir + "/" + e.Name()
		target, err := os.Readlink(link)
		if err != nil || !filepath.IsAbs(target) {
			continue // closed since the listing, or a socket, pipe or anon inode
		}
		if filepath.Base(target) != LoopLockFileName {
			continue // never stat another program's files
		}
		if fi, err := os.Stat(link); err == nil && os.SameFile(fi, lock) {
			return true
		}
	}
	return false
}
