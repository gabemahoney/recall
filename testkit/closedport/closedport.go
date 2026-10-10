// Package closedport reserves closed loopback ports: ports a test can
// dial and be refused on, which nothing else can take while the test
// runs (b.zjo).
//
// A test that dials a port expecting nothing to answer (a bridge whose
// upstream is unreachable, a client pointed at a dead serve or sidecar)
// needs that port to stay closed. Picking such a port by listening on :0
// and closing the listener leaves it free, and the kernel can hand it to
// the next :0 listener or outgoing connection on the host: another
// test's serve, httptest proxy or fake child can be answering there by
// the time the dial lands. Ownership checks (testkit.WaitPortOwned)
// cannot help, since nothing of the test's own owns the port.
//
// Reserve keeps the port closed instead of releasing it. It binds a TCP
// socket on 127.0.0.1 and never listens on it, so a connection to the
// port is refused (nothing listens there to accept it), and while the
// socket is held it keeps the port from everything else that a
// connection to 127.0.0.1 could reach:
//
//   - the socket is bound without SO_REUSEADDR or SO_REUSEPORT, so the
//     kernel refuses any other bind that covers 127.0.0.1 on the port
//     (127.0.0.1 itself or a wildcard address), whatever options that
//     socket sets;
//   - for the same reason the kernel never hands the port to a :0
//     listener on such an address;
//   - the kernel never gives a port with an explicit bind to an outgoing
//     connection as its local port.
//
// A bind of another address alone (127.0.0.2, ::1) can share the port,
// but a connection to 127.0.0.1 never reaches it. Go's net.Listen cannot
// make such a socket, since it sets SO_REUSEADDR and listens, so it is
// made with raw syscalls.
//
// It is its own package, importing only the standard library, so that
// the in-package tests of packages testkit imports (internal/embed/tei,
// internal/llm) can reserve a closed port without an import cycle. Tests
// that import testkit can call testkit.ReserveClosedPort, which calls
// Reserve.
package closedport

import (
	"syscall"
	"testing"
)

// Reserve returns a port on which every connection to 127.0.0.1 is
// refused until tb's cleanup runs: until then no other socket can bind
// or listen on it at 127.0.0.1 or a wildcard address, by number or on
// :0, and no outgoing connection is handed it. A bind on another loopback
// address (127.0.0.2, ::1) can share the port, but a connection to
// 127.0.0.1 never reaches it (see the package doc). It holds a TCP
// socket bound to 127.0.0.1 on a port the kernel chooses from its
// ephemeral range, without SO_REUSEADDR, never listening and never
// connecting, closed by a tb.Cleanup. Reserve the port before starting
// anything that dials it, so the cleanups that stop those run first and
// the port stays closed while they can still dial it. A failure to
// reserve fails the test.
func Reserve(tb testing.TB) int {
	tb.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		tb.Fatalf("closedport.Reserve: socket: %v", err)
	}
	// Closing the socket ends the reservation; a failed close leaves
	// nothing to act on.
	tb.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		tb.Fatalf("closedport.Reserve: bind 127.0.0.1:0: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		tb.Fatalf("closedport.Reserve: getsockname: %v", err)
	}
	// An AF_INET socket's name is always an IPv4 address.
	return sa.(*syscall.SockaddrInet4).Port
}
