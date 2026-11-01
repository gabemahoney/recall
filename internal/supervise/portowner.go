package supervise

// Port ownership: which process holds the listening socket on a port.
//
// Something answering on a child's port proves nothing about the child:
// another process may hold the port, in which case the child cannot bind
// it and exits. Ownership is read from the kernel instead. The LISTEN
// rows of /proc/net/tcp and /proc/net/tcp6 give each listening socket's
// local address, port and inode; a process holds a socket when one of
// its /proc/<pid>/fd entries is the link "socket:[<inode>]". A child owns
// its port when it, or a process in the process group it leads (every
// child the supervisor starts leads its own group), holds a LISTEN socket
// on that port that a connection to 127.0.0.1:<port> reaches
// (LoopbackListenerOwnedBy); PortOwnedBy counts a listener on any local
// address.
//
// Only processes whose fd directory the caller can read are seen as
// owners, so a listener held by another user's process is never owned by
// a child. The tables are the reading process's network namespace, the
// one the supervisor and its children share. Where /proc is not
// available, nothing is owned and nothing is ever ready.
//
// Reading ownership never signals or otherwise touches any process.

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
)

// procNetTables are the TCP socket tables read for listeners.
var procNetTables = []string{procRoot + "/net/tcp", procRoot + "/net/tcp6"}

// tcpListenState is the LISTEN state code in the st column of
// /proc/net/tcp{,6}.
const tcpListenState = "0A"

// PortListener is one listening TCP socket on a port.
type PortListener struct {
	// Addr is the local address the socket is bound to (0.0.0.0 or ::
	// for a wildcard bind).
	Addr netip.Addr

	// Port is the local port.
	Port int

	// Inode is the socket's inode, which names it in /proc/<pid>/fd.
	Inode uint64
}

// AcceptsLoopbackV4 reports whether a connection to 127.0.0.1 on the
// listener's port can reach this socket: a bind to 127.0.0.1, to the IPv4
// wildcard, to the IPv4-mapped 127.0.0.1, or to the IPv6 wildcard (a
// dual-stack socket).
func (l PortListener) AcceptsLoopbackV4() bool {
	a := l.Addr.Unmap()
	return a == netip.AddrFrom4([4]byte{127, 0, 0, 1}) || a.IsUnspecified()
}

// PortListeners returns the listening TCP sockets (IPv4 and IPv6, any
// local address) on port. An empty result means nothing listens on it.
//
// Readiness reads it through LoopbackListeners (LoopbackListenerOwnedBy);
// the sidecar port-conflict check reads it through PortListening.
func PortListeners(port int) ([]PortListener, error) {
	if port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid port %d", port)
	}
	var out []PortListener
	seen := make(map[uint64]bool)
	read := false
	var firstErr error
	for _, path := range procNetTables {
		ls, err := readListenTable(path, port)
		if err != nil {
			if os.IsNotExist(err) {
				continue // e.g. IPv6 disabled
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		read = true
		for _, l := range ls {
			// Repeated table rows still describe the same socket inode.
			if seen[l.Inode] {
				continue
			}
			seen[l.Inode] = true
			out = append(out, l)
		}
	}
	if !read {
		if firstErr == nil {
			firstErr = fmt.Errorf("no TCP socket table under %s/net", procRoot)
		}
		return nil, firstErr
	}
	return out, nil
}

// LoopbackListeners returns the listening TCP sockets on port that a
// connection to 127.0.0.1:port reaches (PortListener.AcceptsLoopbackV4):
// the PortListeners subset a readiness probe of that address can talk
// to. A listener on another address (127.0.0.2, ::1) is left out. An
// empty result means nothing such a connection reaches listens on port;
// the error is PortListeners'.
func LoopbackListeners(port int) ([]PortListener, error) {
	ls, err := PortListeners(port)
	if err != nil {
		return nil, err
	}
	reachable := ls[:0]
	for _, l := range ls {
		if l.AcceptsLoopbackV4() {
			reachable = append(reachable, l)
		}
	}
	return reachable, nil
}

// PortListening reports whether anything listens on TCP port.
//
// The supervisor calls it before every sidecar launch: any listener there
// is a port conflict, since no process of the sidecar's is recorded at a
// launch. Readiness uses LoopbackListenerOwnedBy instead.
func PortListening(port int) (bool, error) {
	ls, err := PortListeners(port)
	return len(ls) > 0, err
}

// PortOwnedBy reports whether pid, or a process in the process group pid
// leads, holds a listening socket on TCP port. A listener held by any
// other process (including one the caller cannot inspect) is not owned
// by pid.
//
// Readiness uses LoopbackListenerOwnedBy instead, which counts only
// listeners a connection to 127.0.0.1:port reaches.
func PortOwnedBy(port, pid int) (bool, error) {
	ls, err := PortListeners(port)
	if err != nil {
		return false, err
	}
	return ListenersOwnedBy(pid, ls), nil
}

// LoopbackListenerOwnedBy reports whether pid, or a process in the process
// group pid leads, holds one of LoopbackListeners(port) — the socket a
// readiness probe of 127.0.0.1:port talks to. A listener on another
// address (127.0.0.2, ::1) does not count, nor does one held by any other
// process.
//
// The error is PortListeners' when the socket tables cannot be read (no
// /proc, as on darwin); ownership is then unknown and the result is false,
// so a caller that gates on it fails closed.
func LoopbackListenerOwnedBy(port, pid int) (bool, error) {
	ls, err := LoopbackListeners(port)
	if err != nil {
		return false, err
	}
	return ListenersOwnedBy(pid, ls), nil
}

// ListenersOwnedBy reports whether pid, or a process in the process group
// pid leads, holds one of ls (from one PortListeners or LoopbackListeners
// read). A caller that needs more than ownership from that read, such as
// whether another process holds the port, reads once and asks here.
func ListenersOwnedBy(pid int, ls []PortListener) bool {
	if pid <= 0 || len(ls) == 0 {
		return false
	}
	want := make(map[uint64]bool, len(ls))
	for _, l := range ls {
		want[l.Inode] = true
	}
	if holdsSocket(pid, want) {
		return true
	}
	if !leadsOwnGroup(pid) {
		return false
	}
	for _, member := range groupMembers(pid) {
		if member != pid && holdsSocket(member, want) {
			return true
		}
	}
	return false
}

// childOwnsLoopbackListener is LoopbackListenerOwnedBy for a child's
// readiness, with socket tables that cannot be read counting as not
// owned: where ownership cannot be read, no child is ever ready.
func childOwnsLoopbackListener(pid, port int) bool {
	owned, err := LoopbackListenerOwnedBy(port, pid)
	return err == nil && owned
}

// holdsSocket reports whether pid has an open fd on one of the socket
// inodes in want. An unreadable fd directory (another user's process, or
// one that has exited) holds nothing.
func holdsSocket(pid int, want map[uint64]bool) bool {
	dir := procRoot + "/" + strconv.Itoa(pid) + "/fd"
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		target, err := os.Readlink(dir + "/" + e.Name())
		if err != nil {
			continue // closed since the listing
		}
		if ino, ok := socketInode(target); ok && want[ino] {
			return true
		}
	}
	return false
}

// socketInode parses an fd link "socket:[<inode>]".
func socketInode(link string) (uint64, bool) {
	rest, ok := strings.CutPrefix(link, "socket:[")
	if !ok {
		return 0, false
	}
	rest, ok = strings.CutSuffix(rest, "]")
	if !ok {
		return 0, false
	}
	ino, err := strconv.ParseUint(rest, 10, 64)
	return ino, err == nil
}

// groupMembers returns the live processes in process group pgid.
func groupMembers(pgid int) []int {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil
	}
	var out []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		st, err := readProcStat(pid)
		if err != nil || st.dead() || st.pgid != pgid {
			continue
		}
		out = append(out, pid)
	}
	return out
}

// readListenTable returns the LISTEN rows on port from one
// /proc/net/tcp{,6} table.
func readListenTable(path string, port int) ([]PortListener, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []PortListener
	sc := bufio.NewScanner(f)
	first := true
	for sc.Scan() {
		if first { // header
			first = false
			continue
		}
		l, ok := parseListenRow(sc.Text())
		if ok && l.Port == port {
			out = append(out, l)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return out, nil
}

// parseListenRow parses one /proc/net/tcp{,6} row, reporting false for a
// row that is not a LISTEN socket or cannot be parsed. Columns:
// sl local_address rem_address st tx_queue:rx_queue tr:tm->when retrnsmt
// uid timeout inode ...
func parseListenRow(row string) (PortListener, bool) {
	fields := strings.Fields(row)
	const localIdx, stateIdx, inodeIdx = 1, 3, 9
	if len(fields) <= inodeIdx || fields[stateIdx] != tcpListenState {
		return PortListener{}, false
	}
	hexAddr, hexPort, ok := strings.Cut(fields[localIdx], ":")
	if !ok {
		return PortListener{}, false
	}
	port, err := strconv.ParseUint(hexPort, 16, 16)
	if err != nil {
		return PortListener{}, false
	}
	addr, ok := parseProcNetAddr(hexAddr)
	if !ok {
		return PortListener{}, false
	}
	ino, err := strconv.ParseUint(fields[inodeIdx], 10, 64)
	if err != nil || ino == 0 {
		return PortListener{}, false
	}
	return PortListener{Addr: addr, Port: int(port), Inode: ino}, true
}

// parseProcNetAddr decodes a /proc/net/tcp{,6} address: the address
// bytes in hex, each 32-bit word printed as a host-order integer.
func parseProcNetAddr(h string) (netip.Addr, bool) {
	raw, err := hex.DecodeString(h)
	if err != nil || (len(raw) != 4 && len(raw) != 16) {
		return netip.Addr{}, false
	}
	// The hex text is the word's value most significant byte first;
	// rewrite each word as the host would have stored it in memory,
	// which is network order.
	for i := 0; i+4 <= len(raw); i += 4 {
		binary.NativeEndian.PutUint32(raw[i:i+4], binary.BigEndian.Uint32(raw[i:i+4]))
	}
	if len(raw) == 4 {
		return netip.AddrFrom4([4]byte(raw)), true
	}
	return netip.AddrFrom16([16]byte(raw)), true
}
