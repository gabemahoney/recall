package closedport_test

// Tests: Reserve (closedport.go, b.zjo).
//
// While the test that reserved the port runs, a dial to 127.0.0.1 on it
// is refused, and nothing can take the port where such a dial would reach
// it: a listen by number on 127.0.0.1, the IPv4 wildcard or the
// dual-stack wildcard fails, and the kernel hands the port neither to a
// :0 listener on 127.0.0.1 nor to an outgoing connection as its local
// end. Those two are made deterministic by narrowing the socket's own
// ephemeral range to the port alone (IP_LOCAL_PORT_RANGE, Linux 6.3 and
// later), so the kernel can hand that socket the port or nothing. Once
// the test that reserved the port has ended, every one of those takes
// the port, so no refusal above is vacuous. A port picked by listening on
// :0 and closing the listener (testkit.PickFreePort, or any other
// bind-:0-then-close helper) is taken by every one of them while the test
// runs.

import (
	"context"
	"errors"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gabemahoney/recall/testkit/closedport"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

const (
	// takeWait bounds a dial and each wait for a take to get the port; a
	// backstop, far beyond what either needs.
	takeWait = 30 * time.Second
	// takePoll is the pause between takes while waiting for one to get
	// the port.
	takePoll = 50 * time.Millisecond
)

// portTaker is one way a socket can take a port. take tries it on port
// and gives the port back at once: it returns the port its socket got,
// or the error that left it none.
type portTaker struct {
	name string
	take func(t *testing.T, port int) (int, error)
	// narrowed: take narrows its socket's ephemeral range to port, which
	// needs IP_LOCAL_PORT_RANGE.
	narrowed bool
}

// closedPortTakers are the ways a socket can take a port where a dial to
// 127.0.0.1 reaches it.
var closedPortTakers = []portTaker{
	listenByNumber("a listen on 127.0.0.1", "tcp4", "127.0.0.1"),
	listenByNumber("a listen on the IPv4 wildcard", "tcp4", "0.0.0.0"),
	listenByNumber("a listen on the dual-stack wildcard", "tcp", ""),
	{name: "a :0 listener on 127.0.0.1", narrowed: true, take: func(_ *testing.T, port int) (int, error) {
		return listenAndClose(net.ListenConfig{Control: narrowEphemeralRange(port)}, "tcp4", "127.0.0.1:0")
	}},
	{name: "an outgoing connection's local end", narrowed: true, take: func(t *testing.T, port int) (int, error) {
		dst := listenLoopback(t)
		d := net.Dialer{Control: narrowEphemeralRange(port), Timeout: takeWait}
		c, err := d.Dial("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(dst)))
		if err != nil {
			return 0, err
		}
		got := c.LocalAddr().(*net.TCPAddr).Port
		// Reset rather than close, so no TIME_WAIT stays on the port.
		_ = c.(*net.TCPConn).SetLinger(0)
		_ = c.Close()
		return got, nil
	}},
}

// listenByNumber is a portTaker that listens on host at the port.
func listenByNumber(name, network, host string) portTaker {
	return portTaker{name: name, take: func(_ *testing.T, port int) (int, error) {
		return listenAndClose(net.ListenConfig{}, network, net.JoinHostPort(host, strconv.Itoa(port)))
	}}
}

// listenAndClose listens on addr with lc and closes the listener at once,
// returning the port it got.
func listenAndClose(lc net.ListenConfig, network, addr string) (int, error) {
	l, err := lc.Listen(context.Background(), network, addr)
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	// The bind was the point; a failed close leaves nothing to act on.
	_ = l.Close()
	return port, nil
}

// listenLoopback listens on 127.0.0.1:0 for the rest of the test and
// returns the port.
func listenLoopback(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().(*net.TCPAddr).Port
}

// narrowEphemeralRange returns a socket control that narrows the socket's
// ephemeral range to port alone, so that a :0 bind or a connect on it is
// handed port or fails.
func narrowEphemeralRange(port int) func(network, address string, c syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE, port|port<<16)
		}); err != nil {
			return err
		}
		return serr
	}
}

// ephemeralRangeNarrows reports whether this kernel narrows a socket's
// own ephemeral range (IP_LOCAL_PORT_RANGE, Linux 6.3 and later).
func ephemeralRangeNarrows(t *testing.T) bool {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	err = unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_LOCAL_PORT_RANGE, 0)
	if errors.Is(err, unix.ENOPROTOOPT) {
		return false
	}
	if err != nil {
		t.Fatalf("setsockopt IP_LOCAL_PORT_RANGE: %v", err)
	}
	return true
}

// TestReserve pins what a reserved port refuses while the test that
// reserved it runs (the subtest "held"), and that every refused take gets
// the port once that test has ended. A take may wait for that: closing
// the reservation's socket frees the port only once no child a parallel
// test is forking still holds a copy of it, which lasts until the child
// execs.
func TestReserve(t *testing.T) {
	t.Parallel()
	takers := closedPortTakers
	if !ephemeralRangeNarrows(t) {
		t.Log("IP_LOCAL_PORT_RANGE is not supported (Linux before 6.3): the :0 listener and outgoing connection cases do not run")
		takers = nil
		for _, tk := range closedPortTakers {
			if !tk.narrowed {
				takers = append(takers, tk)
			}
		}
	}

	var port int
	t.Run("held", func(t *testing.T) {
		port = closedport.Reserve(t)
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		c, err := net.DialTimeout("tcp", addr, takeWait)
		if err == nil {
			_ = c.Close()
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("dial %s: %v; want it refused", addr, err)
		}
		for _, tk := range takers {
			if got, err := tk.take(t, port); err == nil && got == port {
				t.Errorf("%s took reserved port %d; want it refused", tk.name, port)
			}
		}
	})
	if port == 0 {
		t.Fatalf("the reserving subtest returned no port")
	}
	for _, tk := range takers {
		deadline := time.Now().Add(takeWait)
		for {
			got, err := tk.take(t, port)
			if err == nil && got == port {
				break
			}
			if !time.Now().Before(deadline) {
				t.Errorf("%s once the reserving test ended = port %d, %v for %s; want port %d", tk.name, got, err, takeWait, port)
				break
			}
			time.Sleep(takePoll)
		}
	}
}
