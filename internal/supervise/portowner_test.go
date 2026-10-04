package supervise_test

// Scope: port ownership read from the kernel (portowner.go):
// PortListeners, PortListening and PortOwnedBy. Owners are this test
// process (an in-process listener) and foreign fakes the testkit harness
// starts and reaps, alone in their own process group or as members of
// another fake's group. Ownership readers never signal anything; every
// process here is the harness's, killed in its cleanup.
//
// Not here: the supervisor using ownership for readiness
// (supervisor_test.go).

import (
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// portListenBound bounds the wait for a fake's listener to appear.
const portListenBound = 10 * time.Second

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
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := portOf(t, ln)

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

	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	ls, err = supervise.PortListeners(port)
	if err != nil {
		t.Fatalf("PortListeners(%d) after close: %v", port, err)
	}
	if len(ls) != 0 {
		t.Errorf("PortListeners(%d) after close = %+v; want none", port, ls)
	}
	portRequireListening(t, port, false)
	portRequireOwned(t, port, os.Getpid(), false, "this process after close")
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
}

func TestPortOwnership_FakeInItsOwnGroup(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t)
	port, err := testkit.PickFreePort()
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
	port, err := testkit.PickFreePort()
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
