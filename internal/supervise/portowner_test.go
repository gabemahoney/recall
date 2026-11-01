package supervise_test

// Scope: port ownership read from the kernel (portowner.go):
// PortListeners, PortListening, PortOwnedBy, and the readiness reads
// LoopbackListeners and LoopbackListenerOwnedBy (only listeners a
// connection to 127.0.0.1 reaches; an invalid port's error passed
// through, owning nothing). Owners are this test
// process (in-process listeners) and foreign fakes the testkit harness
// starts and reaps, alone in their own process group or as members of
// another fake's group. Ownership readers never signal anything; every
// process here is the harness's, killed in its cleanup.
//
// Not here: the supervisor using ownership for readiness
// (supervisor_test.go).

import (
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// portListenBound bounds the wait for a fake's listener to appear.
const portListenBound = 10 * time.Second

// closedListenerBound bounds the wait for a closed in-process listener
// to leave the socket tables: a forked child of a parallel test holds a
// copy of it only until that child execs.
const closedListenerBound = 5 * time.Second

// portOf returns a listener's TCP port.
func portOf(t *testing.T, ln net.Listener) int {
	t.Helper()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address %v is not TCP", ln.Addr())
	}
	return addr.Port
}

// portRequireOwned fails unless PortOwnedBy(port, pid) reports want.
func portRequireOwned(t *testing.T, port, pid int, want bool, who string) {
	t.Helper()
	got, err := supervise.PortOwnedBy(port, pid)
	if err != nil {
		t.Fatalf("PortOwnedBy(%d, %s pid %d): %v", port, who, pid, err)
	}
	if got != want {
		t.Errorf("PortOwnedBy(%d, %s pid %d) = %v, want %v", port, who, pid, got, want)
	}
}

// portRequireLoopbackOwned fails unless LoopbackListenerOwnedBy(port,
// this process) reports want with no error.
func portRequireLoopbackOwned(t *testing.T, port int, want bool) {
	t.Helper()
	got, err := supervise.LoopbackListenerOwnedBy(port, os.Getpid())
	if err != nil || got != want {
		t.Errorf("LoopbackListenerOwnedBy(%d, this process) = %v, %v; want %v, nil", port, got, err, want)
	}
}

// portRequireListening fails unless PortListening(port) reports want.
func portRequireListening(t *testing.T, port int, want bool) {
	t.Helper()
	got, err := supervise.PortListening(port)
	if err != nil {
		t.Fatalf("PortListening(%d): %v", port, err)
	}
	if got != want {
		t.Errorf("PortListening(%d) = %v, want %v", port, got, want)
	}
}

func TestPortOwnership_InProcessListenerThenClosed(t *testing.T) {
	t.Parallel()
	// A banded port, not a:0 one: once the listener closes, the kernel
	// never hands it to another process's:0 listener or outgoing
	// connection while the test checks that nothing listens there.
	port, err := testkit.PickSupervisorPort()
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	ln, err := net.Listen("tcp4", netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(port)).String())
	if err != nil {
		t.Fatalf("listen on 127.0.0.1:%d: %v", port, err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	ls, err := supervise.PortListeners(port)
	if err != nil {
		t.Fatalf("PortListeners(%d): %v", port, err)
	}
	if len(ls) != 1 {
		t.Fatalf("PortListeners(%d) = %+v; want exactly this process's one listener", port, ls)
	}
	if want := netip.MustParseAddr("127.0.0.1"); ls[0].Addr != want || ls[0].Port != port || ls[0].Inode == 0 {
		t.Errorf("listener = %+v; want addr %s port %d and a socket inode", ls[0], want, port)
	}
	portRequireListening(t, port, true)
	portRequireOwned(t, port, os.Getpid(), true, "this process")
	portRequireLoopbackOwned(t, port, true)

	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	// A child another test of this process has forked but not yet exec'd
	// holds a copy of the listener's descriptor until it execs, so the
	// listener can outlive the close briefly: wait until it is gone.
	deadline := time.Now().Add(closedListenerBound)
	for {
		ls, err = supervise.PortListeners(port)
		if err != nil {
			t.Fatalf("PortListeners(%d) after close: %v", port, err)
		}
		if len(ls) == 0 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("PortListeners(%d) = %+v %s after this process closed its only listener there; want none",
				port, ls, closedListenerBound)
		}
		time.Sleep(10 * time.Millisecond)
	}
	portRequireListening(t, port, false)
	portRequireOwned(t, port, os.Getpid(), false, "this process after close")
	portRequireLoopbackOwned(t, port, false)
}

func TestPortOwnership_IPv6Listener(t *testing.T) {
	t.Parallel()
	// The IPv6 loopback where the host has one, else the IPv6 wildcard:
	// either way the socket is a row of the IPv6 table.
	want := netip.IPv6Loopback()
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		want = netip.IPv6Unspecified()
		ln, err = net.Listen("tcp6", "[::]:0")
	}
	if err != nil {
		t.Skipf("no IPv6 here: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := portOf(t, ln)

	ls, err := supervise.PortListeners(port)
	if err != nil {
		t.Fatalf("PortListeners(%d): %v", port, err)
	}
	if len(ls) != 1 || ls[0].Addr != want || ls[0].Port != port || ls[0].Inode == 0 {
		t.Fatalf("PortListeners(%d) = %+v; want one listener on %s", port, ls, want)
	}
	portRequireOwned(t, port, os.Getpid(), true, "this process")
	if want == netip.IPv6Loopback() {
		// A connection to 127.0.0.1 never reaches::1, so readiness does
		// not count this process's own listener there.
		portRequireLoopbackOwned(t, port, false)
	}
}

func TestPortOwnership_RepeatedProcRows(t *testing.T) {
	// Serial: replaces process-wide table paths until cleanup. No real sockets.
	dir := t.TempDir()
	var paths []string
	for _, table := range []struct{ name, rows string }{
		{"tcp", `0: 00000000:BEEF 00000000:0000 0A 0:0 0:0 0 0 0 101
1: 00000000:BEEF 00000000:0000 0A 0:0 0:0 0 0 0 101
`},
		{"tcp6", `0: 00000000000000000000000000000000:BEEF 00000000000000000000000000000000:0000 0A 0:0 0:0 0 0 0 201
1: 00000000000000000000000000000000:BEEF 00000000000000000000000000000000:0000 0A 0:0 0:0 0 0 0 202
2: 00000000000000000000000000000000:BEEF 00000000000000000000000000000000:0000 0A 0:0 0:0 0 0 0 201
`},
	} {
		path := filepath.Join(dir, table.name)
		if err := os.WriteFile(path, []byte("sl local_address rem_address st tx_queue:rx_queue tr:tm->when retrnsmt uid timeout inode\n"+table.rows), 0600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	t.Cleanup(supervise.SetProcNetTables(paths))

	// Distinct inodes at the same endpoint must survive deduplication.
	want := map[supervise.PortListener]int{
		{Addr: netip.IPv4Unspecified(), Port: 0xBEEF, Inode: 101}: 1,
		{Addr: netip.IPv6Unspecified(), Port: 0xBEEF, Inode: 201}: 1,
		{Addr: netip.IPv6Unspecified(), Port: 0xBEEF, Inode: 202}: 1,
	}
	for _, api := range []struct {
		name string
		read func(int) ([]supervise.PortListener, error)
	}{
		{"PortListeners", supervise.PortListeners},
		{"LoopbackListeners", supervise.LoopbackListeners},
	} {
		t.Run(api.name, func(t *testing.T) {
			ls, err := api.read(0xBEEF)
			if err != nil {
				t.Fatal(err)
			}
			got := make(map[supervise.PortListener]int)
			for _, l := range ls {
				got[l]++
			}
			if !maps.Equal(got, want) {
				t.Errorf("%s(48879) = %+v; want each socket exactly once: %v", api.name, ls, want)
			}
		})
	}
}

// TestPortOwnership_LoopbackListeners pins which of a port's listeners a
// connection to 127.0.0.1:port reaches (LoopbackListeners): one on
// 127.0.0.1 or a wildcard, never one on 127.0.0.2 or::1. Every listener
// is this process's, so LoopbackListenerOwnedBy follows the same rule
// while PortOwnedBy counts them all. A port no case listens on at
// 127.0.0.1 or a wildcard is reserved at 127.0.0.1 by a bound socket
// that never listens, so no other process can listen where a connection
// to 127.0.0.1 lands.
func TestPortOwnership_LoopbackListeners(t *testing.T) {
	t.Parallel()
	loopback4 := netip.MustParseAddr("127.0.0.1")
	other4 := netip.MustParseAddr("127.0.0.2")
	loopback6 := netip.IPv6Loopback()
	hasLoopback6 := false
	if ln, err := net.Listen("tcp6", "[::1]:0"); err == nil {
		hasLoopback6 = true
		_ = ln.Close()
	}
	cases := []struct {
		name string
		// pickNetwork and pick listen on pick:0 and fix the port; an
		// empty pickNetwork reserves 127.0.0.1 on a kernel-chosen port.
		pickNetwork string
		pick        netip.Addr
		// beside listen on the same port next to pick.
		beside []netip.Addr
		// want is the addresses LoopbackListeners keeps.
		want []netip.Addr
	}{
		{"127.0.0.1 kept beside 127.0.0.2 and ::1", "tcp4", loopback4, []netip.Addr{other4, loopback6}, []netip.Addr{loopback4}},
		{"IPv4 wildcard kept beside ::1", "tcp4", netip.IPv4Unspecified(), []netip.Addr{loopback6}, []netip.Addr{netip.IPv4Unspecified()}},
		{"dual-stack IPv6 wildcard kept", "tcp", netip.IPv6Unspecified(), nil, []netip.Addr{netip.IPv6Unspecified()}},
		{"127.0.0.2 and ::1 left out", "", netip.Addr{}, []netip.Addr{other4, loopback6}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var port int
			var held []netip.Addr
			if c.pickNetwork == "" {
				port = reserveLoopbackPort(t)
			} else {
				ln, err := net.Listen(c.pickNetwork, netip.AddrPortFrom(c.pick, 0).String())
				if err != nil {
					if c.pick.Is6() {
						t.Skipf("no IPv6 wildcard listener here: %v", err)
					}
					t.Fatalf("listen %s %s:0: %v", c.pickNetwork, c.pick, err)
				}
				t.Cleanup(func() { _ = ln.Close() })
				port = portOf(t, ln)
				held = append(held, c.pick)
			}
			for _, a := range c.beside {
				if a == loopback6 && !hasLoopback6 {
					t.Logf("no ::1 here; the case runs without its ::1 listener")
					continue
				}
				network := "tcp4"
				if a.Is6() {
					network = "tcp6"
				}
				ln, err := net.Listen(network, netip.AddrPortFrom(a, uint16(port)).String())
				if err != nil {
					t.Fatalf("listen %s beside on port %d: %v", a, port, err)
				}
				t.Cleanup(func() { _ = ln.Close() })
				held = append(held, a)
			}

			all, err := supervise.PortListeners(port)
			if err != nil {
				t.Fatalf("PortListeners(%d): %v", port, err)
			}
			for _, a := range held {
				if !hasListenerOn(all, a) {
					t.Fatalf("PortListeners(%d) = %+v; want this process's listener on %s among them", port, all, a)
				}
			}
			got, err := supervise.LoopbackListeners(port)
			if err != nil {
				t.Fatalf("LoopbackListeners(%d): %v", port, err)
			}
			ok := len(got) == len(c.want)
			for _, a := range c.want {
				ok = ok && hasListenerOn(got, a)
			}
			if !ok {
				t.Errorf("LoopbackListeners(%d) = %+v; want exactly one listener on each of %v (port's listeners: %+v)", port, got, c.want, all)
			}
			portRequireLoopbackOwned(t, port, len(c.want) > 0)
			portRequireOwned(t, port, os.Getpid(), len(held) > 0, "this process")
		})
	}
}

// hasListenerOn reports whether ls holds a listener on addr with a socket
// inode.
func hasListenerOn(ls []supervise.PortListener, addr netip.Addr) bool {
	for _, l := range ls {
		if l.Addr == addr && l.Inode != 0 {
			return true
		}
	}
	return false
}

// reserveLoopbackPort binds a socket to 127.0.0.1 on a kernel-chosen port
// without listening, without SO_REUSEADDR, until the test ends, and
// returns the port: no process can listen on 127.0.0.1 or a wildcard
// there meanwhile, while a listener on another address can.
func reserveLoopbackPort(t *testing.T) int {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind 127.0.0.1:0: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("getsockname: %v", err)
	}
	return sa.(*syscall.SockaddrInet4).Port
}

func TestPortOwnership_FakeInItsOwnGroup(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	port, err := testkit.PickSupervisorPort()
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	f := h.StartForeignFake(port) // returns once the fake answers on port

	portRequireListening(t, port, true)
	portRequireOwned(t, port, f.PID, true, "the fake")
	portRequireOwned(t, port, os.Getpid(), false, "this process")
	if !f.Alive() || len(f.Signals(t)) != 0 {
		t.Errorf("fake pid %d alive=%v signals=%v; reading ownership must not touch it", f.PID, f.Alive(), f.Signals(t))
	}

	f.Kill(t)
	portRequireListening(t, port, false)
	portRequireOwned(t, port, f.PID, false, "the killed fake")
}

func TestPortOwnership_ProcessGroupMember(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	port, err := testkit.PickSupervisorPort()
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	// leader leads a group and holds no socket; holder joins that group
	// and listens on port; bystander joins it too and holds nothing.
	leader := h.StartForeignFake(0)
	holder := h.StartForeignFakeInGroup(port, leader.PID)
	bystander := h.StartForeignFakeInGroup(0, leader.PID)

	portRequireOwned(t, port, holder.PID, true, "the holder")
	portRequireOwned(t, port, leader.PID, true, "the group leader")
	portRequireOwned(t, port, bystander.PID, false, "a non-leading group member")
	portRequireOwned(t, port, os.Getpid(), false, "this process")

	// With the holder gone, nothing listens and the group owns nothing.
	holder.Kill(t)
	deadline := time.Now().Add(portListenBound)
	for {
		listening, err := supervise.PortListening(port)
		if err != nil {
			t.Fatalf("PortListening(%d): %v", port, err)
		}
		if !listening {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("port %d still listening %s after its holder was killed", port, portListenBound)
		}
		time.Sleep(50 * time.Millisecond)
	}
	portRequireOwned(t, port, leader.PID, false, "the group leader after the holder died")
}

func TestPortOwnership_InvalidPortsAndPIDs(t *testing.T) {
	t.Parallel()
	for _, port := range []int{0, -1, 65536} {
		if _, err := supervise.PortListeners(port); err == nil {
			t.Errorf("PortListeners(%d) returned no error", port)
		}
		if _, err := supervise.PortListening(port); err == nil {
			t.Errorf("PortListening(%d) returned no error", port)
		}
		if _, err := supervise.PortOwnedBy(port, os.Getpid()); err == nil {
			t.Errorf("PortOwnedBy(%d, ...) returned no error", port)
		}
		_, want := supervise.PortListeners(port)
		if ls, err := supervise.LoopbackListeners(port); err == nil || ls != nil || (want != nil && err.Error() != want.Error()) {
			t.Errorf("LoopbackListeners(%d) = %+v, %v; want nil and PortListeners' error %v", port, ls, err, want)
		}
		// Ownership unknown is not owned, so readiness gated on it fails
		// closed.
		if owned, err := supervise.LoopbackListenerOwnedBy(port, os.Getpid()); err == nil || owned {
			t.Errorf("LoopbackListenerOwnedBy(%d, this process) = %v, %v; want false and an error", port, owned, err)
		}
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := portOf(t, ln)
	for _, pid := range []int{0, -1} {
		portRequireOwned(t, port, pid, false, "a non-positive")
	}
}
