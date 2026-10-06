package supervise

// Process identity: the guard against PID reuse.
//
// The supervisor signals only processes it started, and only after
// checking that a recorded PID still names the same process. A PID alone
// is not enough: after a process exits, the kernel can hand its PID to an
// unrelated process. The start identity pairs the kernel's boot ID with
// the process's start time in clock ticks since boot (field 22 of
// /proc/<pid>/stat):
//
//	<boot id>/<start time>
//
// Two processes with the same PID and the same identity are the same
// process; a reboot changes the boot ID, so a PID and start time recorded
// before a reboot never match a process after it. Where /proc is not
// available, no identity can be read, so nothing is ever adopted or
// signalled by PID.

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// procRoot is the proc filesystem mount.
const procRoot = "/proc"

// bootIDPath holds the kernel's per-boot random ID.
const bootIDPath = procRoot + "/sys/kernel/random/boot_id"

// procStat is the part of /proc/<pid>/stat the supervisor reads.
type procStat struct {
	state     byte   // process state letter; Z and X are dead
	ppid      int    // parent process ID
	pgid      int    // process group ID
	startTime string // start time in clock ticks since boot
}

// ProcessIdentity returns the start identity of the live process pid, or
// an error when the process does not exist, is a zombie, or its identity
// cannot be read.
func ProcessIdentity(pid int) (string, error) {
	st, err := readProcStat(pid)
	if err != nil {
		return "", err
	}
	if st.dead() {
		return "", fmt.Errorf("process %d has exited", pid)
	}
	boot, err := os.ReadFile(bootIDPath)
	if err != nil {
		return "", fmt.Errorf("read boot id: %w", err)
	}
	return strings.TrimSpace(string(boot)) + "/" + st.startTime, nil
}

// processMatches reports whether pid is alive and has the recorded start
// identity. An empty identity or PID never matches.
func processMatches(pid int, identity string) bool {
	if pid <= 0 || identity == "" {
		return false
	}
	got, err := ProcessIdentity(pid)
	return err == nil && got == identity
}

// leadsOwnGroup reports whether pid is the leader of its own process
// group, as every child the supervisor starts is.
func leadsOwnGroup(pid int) bool {
	st, err := readProcStat(pid)
	return err == nil && st.pgid == pid
}

// dead reports a zombie or dead state.
func (s procStat) dead() bool { return s.state == 'Z' || s.state == 'X' }

// readProcStat parses /proc/<pid>/stat. The command name (field 2) is
// parenthesised and may hold spaces or parentheses, so fields are counted
// from the last ')'.
func readProcStat(pid int) (procStat, error) {
	if pid <= 0 {
		return procStat{}, fmt.Errorf("invalid pid %d", pid)
	}
	data, err := os.ReadFile(procRoot + "/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return procStat{}, fmt.Errorf("read process %d: %w", pid, err)
	}
	s := string(data)
	end := strings.LastIndexByte(s, ')')
	if end < 0 {
		return procStat{}, fmt.Errorf("process %d: malformed stat", pid)
	}
	// Fields after the command: 3=state 4=ppid 5=pgrp ... 22=starttime.
	fields := strings.Fields(s[end+1:])
	const stateIdx, ppidIdx, pgrpIdx, startIdx = 0, 1, 2, 19
	if len(fields) <= startIdx || len(fields[stateIdx]) != 1 {
		return procStat{}, fmt.Errorf("process %d: malformed stat", pid)
	}
	ppid, err := strconv.Atoi(fields[ppidIdx])
	if err != nil {
		return procStat{}, fmt.Errorf("process %d: malformed stat", pid)
	}
	pgid, err := strconv.Atoi(fields[pgrpIdx])
	if err != nil {
		return procStat{}, fmt.Errorf("process %d: malformed stat", pid)
	}
	return procStat{state: fields[stateIdx][0], ppid: ppid, pgid: pgid, startTime: fields[startIdx]}, nil
}

// signalVerified sends sig to the recorded process pid only if pid is
// alive with the recorded identity. With group set and pid leading its
// own process group (as every child the supervisor starts does), the
// whole group is signalled. It reports whether a signal was sent.
func signalVerified(pid int, identity string, sig syscall.Signal, group bool) (bool, error) {
	if !processMatches(pid, identity) {
		return false, nil
	}
	target := pid
	if group && leadsOwnGroup(pid) {
		target = -pid
	}
	if err := syscall.Kill(target, sig); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return false, nil
		}
		return false, fmt.Errorf("signal process %d: %w", pid, err)
	}
	return true, nil
}
