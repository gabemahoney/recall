package testkit

// Port bands for subprocess ports.
//
// A harness picks a port for a subprocess that binds it only later,
// after its own startup (seconds, for serve), and again after every
// relaunch. The kernel hands out ports from its ephemeral range to every
// listener on :0 and to the local end of every outgoing connection, so a
// port picked from that range (what PickFreePort returns) is often taken
// meanwhile on a busy host. The kernel never hands out a port below the
// range's low end on its own. So the harness pickers draw from bands
// below E, that low end as read once per process (ephemeralLow), one
// band per kind of subprocess, so that the kinds never compete for a
// port. Each band holds S ports (portBandSpanFor): portBandSpan, 10000,
// when E leaves room for both bands above portBandsFloor (1024), else an
// equal share of the room there is, (E-1025)/2:
//
//   - the supervisor band, [E-S, E): PickSupervisorPort, for the
//     children of a supervisor a test runs (22768-32767 where E is 32768);
//   - the serve band, [E-2S, E-S): PickServePort, for serve's MCP port
//     (12768-22767 where E is 32768).
//
// So the bands never overlap, never reach portBandsFloor, and lie wholly
// below the kernel's ephemeral range, with one exception, the fallback:
// when the range cannot be read, or its low end is not a port number or
// leaves fewer than portBandMinSpan (1000) ports per band (a low end
// below 3025), E is the usual 32768 (ephemeralRangeDefaultLow) and S is
// 10000. The bands then lie where they lie on a host with the usual
// range, which may be partly or wholly inside this host's range.
//
// Neither picker ever returns:
//
//   - a port outside its band, so never a port of the other band and
//     never one at or below portBandsFloor;
//   - a port in pickerAvoidedPorts: a recall stack's ports and the
//     fixture ports, wherever the bands lie;
//   - a port either picker returned before in this process;
//   - a port another live test process reserved (below);
//   - a port that cannot be bound on 127.0.0.1 and the wildcard address
//     right now.
//
// The compile-time guards below pin the band layout: an edit that makes
// the bands overlap, or that leaves the default E less than portBandSpan
// ports per band above portBandsFloor, does not compile.
//
// # Reservation across test processes
//
// `go test ./...` runs each package's tests in a process of its own, all
// drawing from the same bands, and portsPicked keeps a port only from the
// later picks of its own process. So a pick also reserves its port across
// processes, for the life of the picking process. Before probing a draw,
// the pick binds a unix socket to the draw's name in the Linux abstract
// socket namespace, "@recall-testkit-port-<port>" (reservePort), and
// never listens on it. The kernel refuses that bind while any other
// socket holds the name, so a draw another test process reserved is
// skipped and never probed. A draw that then fails the bind probe gives
// its reservation up; a picked port keeps it, never released, until the
// process exits and the kernel closes the socket. The reservation is not
// a TCP socket, so the subprocess binds the port itself.
//
// An abstract socket rather than a lock file: its namespace is the
// network namespace, the one TCP ports live in, so every process that
// could bind the port sees the reservation whatever its HOME, TMPDIR or
// mount namespace; it leaves nothing on disk, so there is no lock
// directory to agree on, no file for a temp-dir leak check to see and no
// stale file to clear; and it dies with its process, so a test process
// that crashed or timed out holds nothing.
//
// What is left: a picked port can still be taken before the subprocess
// binds it, in two ways no reservation stops. A process that does not
// reserve (one that is not a recall test process, or a test process
// whose testkit does not reserve, for example another worktree on an
// older base) can bind it by number. And in the fallback, where the
// bands can lie inside the host's ephemeral range, the kernel can hand
// it to any process's :0 listener or outgoing connection, a reserving
// test process's own included. A harness therefore still waits for the
// subprocess to own its port (WaitPortOwned) and StartServe launches
// serve again on a fresh port when it loses one.

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/gabemahoney/recall/internal/config"
)

const (
	// portBandSpan is how many ports each band holds when E leaves room
	// for that many in every band above portBandsFloor.
	portBandSpan = 10000

	// portBandMinSpan is the fewest ports a band holds: an E that leaves
	// room for fewer per band is not taken (ephemeralLowFrom).
	portBandMinSpan = 1000

	// supervisorBandSlot and serveBandSlot are how many band spans below
	// E each band's high end lies: the serve band lies directly below the
	// supervisor band. portBandCount is how many bands share the room
	// below E.
	supervisorBandSlot = 0
	serveBandSlot      = supervisorBandSlot + 1
	portBandCount      = serveBandSlot + 1

	// portBandsFloor is the highest port no band reaches: every band port
	// is above it, so no picker returns a privileged port.
	portBandsFloor = 1024

	// portPickAttempts bounds the ports one pick draws.
	portPickAttempts = 200

	// ephemeralRangeFile holds the kernel's ephemeral port range;
	// ephemeralRangeDefaultLow is its usual low end, which E takes in the
	// fallback (ephemeralLowFrom).
	ephemeralRangeFile       = "/proc/sys/net/ipv4/ip_local_port_range"
	ephemeralRangeDefaultLow = 32768

	// portReservationPrefix starts the abstract socket name a pick
	// reserves a port under (reservePort): "@", this prefix, the port.
	portReservationPrefix = "recall-testkit-port-"
)

// Compile-time guards on the band layout. Each fails to compile (the
// constant is negative and overflows uint) if its condition breaks.
const (
	// The supervisor band lies wholly below E.
	_ uint = supervisorBandSlot
	// The serve band lies wholly below the supervisor band.
	_ uint = serveBandSlot - (supervisorBandSlot + 1)
	// Every band lies in the room portBandSpanFor shares out.
	_ uint = portBandCount - (serveBandSlot + 1)
	// The default E leaves portBandSpan ports per band above
	// portBandsFloor, so the default layout is serve 12768-22767 and
	// supervisor 22768-32767, in the fallback too.
	_ uint = ephemeralRangeDefaultLow - portBandCount*portBandSpan - portBandsFloor - 1
	// The fewest ports a band holds is at least one, and no more than a
	// full band.
	_ uint = portBandMinSpan - 1
	_ uint = portBandSpan - portBandMinSpan
)

// recallStackMCPPort, recallStackEmbedderPort and recallStackChunkerPort
// are the ports a recall stack running on the host listens on with the
// shipped defaults: serve's MCP port and the embedder and chunker
// sidecars' ports. They are written out rather than taken from
// config.DefaultMCPPort and the others, so a stack started with today's
// defaults stays excluded if a default changes; pickerAvoidedPorts lists
// the config defaults too.
const (
	recallStackMCPPort      = 7318
	recallStackEmbedderPort = 8080
	recallStackChunkerPort  = 8081
)

// pickerAvoidedPorts are ports no picker returns, whatever its band's
// bounds: a recall stack's ports and the supervisor config fixture's
// ports. A pick rejects them before trying to bind them, so a pick never
// binds a recall stack's port, not even briefly.
var pickerAvoidedPorts = []int{
	recallStackMCPPort,
	recallStackEmbedderPort,
	recallStackChunkerPort,
	config.DefaultMCPPort,
	config.DefaultEmbedderPort,
	config.DefaultChunkerPort,
	SupervisorFixtureMCPPort,
	SupervisorFixtureEmbedderPort,
	SupervisorFixtureChunkerPort,
}

// portBand is one band of ports below E.
type portBand struct {
	// name names the band in a failed pick's error.
	name string
	// slot is how many band spans below E the band's high end lies.
	slot int
}

var (
	supervisorPortBand = portBand{name: "supervisor", slot: supervisorBandSlot}
	servePortBand      = portBand{name: "serve", slot: serveBandSlot}
)

// bounds returns the band's ports, [low, high), when E is e: the band's
// slot of portBandSpanFor(e) ports below e. For an e ephemeralLowFrom
// returns, the bands are disjoint, above portBandsFloor and below e.
func (b portBand) bounds(e int) (low, high int) {
	span := portBandSpanFor(e)
	high = e - b.slot*span
	return high - span, high
}

// portBandSpanFor returns how many ports each band holds when E is e:
// portBandSpan, or, when e leaves room for fewer above portBandsFloor,
// an equal share of that room, (e-portBandsFloor-1)/portBandCount, so
// the lowest band starts above portBandsFloor. It is below
// portBandMinSpan, down to negative, for every e ephemeralLowFrom
// refuses for want of room.
func portBandSpanFor(e int) int {
	return min(portBandSpan, (e-portBandsFloor-1)/portBandCount)
}

// ephemeralLow is E, read once per process so the bands stay put, and
// disjoint, for the whole process.
var ephemeralLow = sync.OnceValue(func() int {
	data, err := os.ReadFile(ephemeralRangeFile)
	if err != nil {
		return ephemeralRangeDefaultLow
	}
	return ephemeralLowFrom(string(data))
})

// ephemeralLowFrom returns E for the ephemeral range as
// ephemeralRangeFile states it ("<low> <high>"): its low end, or, in the
// fallback, ephemeralRangeDefaultLow when the text is not two fields,
// the low end is not a port number (0-65535), or it leaves fewer than
// portBandMinSpan ports per band above portBandsFloor (a low end below
// 3025). Only in the fallback can the bands lie inside the range.
func ephemeralLowFrom(rangeText string) int {
	f := strings.Fields(rangeText)
	if len(f) != 2 {
		return ephemeralRangeDefaultLow
	}
	low, err := strconv.ParseUint(f[0], 10, 16)
	if err != nil || portBandSpanFor(int(low)) < portBandMinSpan {
		return ephemeralRangeDefaultLow
	}
	return int(low)
}

var (
	portsPickedMu sync.Mutex
	// portsPicked holds every port PickSupervisorPort and PickServePort
	// (pickPortIn) returned in this process. It never frees a port, even
	// once its subprocess has exited, so a port is handed out at most once
	// per process: a client still dialling a closed harness's port, or a
	// test checking that nothing answers there any more, never reaches
	// another harness's subprocess. A process picks far fewer ports than a
	// band holds, so a draw of a picked port costs only a map lookup and
	// another draw.
	portsPicked = map[int]bool{}
)

// PickSupervisorPort returns a port for a supervised child from the
// supervisor band (port_bands.go): below the kernel's ephemeral range
// (save in the fallback port_bands.go describes), never a recall stack's
// or fixture port, never returned before in this process by either
// picker, never one another live test process reserved, and bindable on
// 127.0.0.1 and the wildcard address right now. The port stays reserved
// until this process exits, so no other test process's picker returns it
// meanwhile, however often the supervisor relaunches the child on it.
// It can still be taken before the child binds it in the two ways
// port_bands.go lists under "What is left": a process that does not
// reserve can bind it by number, and in the fallback the kernel can hand
// it to a :0 listener or outgoing connection.
func PickSupervisorPort() (int, error) {
	return pickBandPort(supervisorPortBand)
}

// PickServePort returns a port for serve's MCP listener from the serve
// band (port_bands.go): below the kernel's ephemeral range (save in the
// fallback port_bands.go describes), so no :0 listener and no outgoing
// connection is handed it, and below the supervisor band, so no
// supervised child is; never a recall stack's or fixture port, never
// returned before in this process by either picker, never one another
// live test process reserved, and bindable on 127.0.0.1 and the wildcard
// address right now. The port stays reserved until this process exits,
// so no other test process's picker returns it meanwhile. StartServe
// picks every unpinned MCP port with it; a test that launches serve
// itself uses it too. The port can still be taken before serve binds it
// in the two ways port_bands.go lists under "What is left": a process
// that does not reserve can bind it by number, and in the fallback the
// kernel can hand it to a :0 listener or outgoing connection. So the
// launcher waits for serve to own it (WaitPortOwned) and launches again
// on a fresh port if serve loses it.
func PickServePort() (int, error) {
	return pickBandPort(servePortBand)
}

// pickBandPort picks a port from band b with claimBandPort as the claim.
// When the pick fails and a reservation failed for a reason other than
// the name being held, that reason is in the error: it is why the draws
// failed, not a band short of free ports.
func pickBandPort(b portBand) (int, error) {
	low, high := b.bounds(ephemeralLow())
	var reserveErr error
	port, err := pickPortIn(b.name, low, high, func(p int) bool {
		claimed, err := claimBandPort(p)
		if err != nil {
			reserveErr = err
		}
		return claimed
	})
	if err != nil && reserveErr != nil {
		return 0, fmt.Errorf("%w; last reservation failure: %w", err, reserveErr)
	}
	return port, err
}

// pickPortIn draws up to portPickAttempts random ports from [low, high)
// and returns the first one that is not in portsPicked, not in
// pickerAvoidedPorts and that claim accepts, recording it in portsPicked.
// It checks a draw in that order and asks claim only about a draw that
// passes both sets, so claim never sees a picked or avoided port. The
// pickers pass a claim that reserves the port across test processes and
// checks it bindable now (claimBandPort), keeping the reservation only
// when it accepts; a test passes a probe that records the ports it is
// asked about and binds nothing. claim runs with portsPickedMu held, so
// it must not pick. name names the range in the error when every draw
// fails.
func pickPortIn(name string, low, high int, claim func(port int) bool) (int, error) {
	if high <= low {
		return 0, fmt.Errorf("no %s port in the empty range %d-%d", name, low, high-1)
	}
	portsPickedMu.Lock()
	defer portsPickedMu.Unlock()
	for range portPickAttempts {
		p := low + rand.IntN(high-low)
		if portsPicked[p] || slices.Contains(pickerAvoidedPorts, p) || !claim(p) {
			continue
		}
		portsPicked[p] = true
		return p, nil
	}
	return 0, fmt.Errorf("no free %s port in %d-%d after %d attempts (%d ports picked before in this process, none reused)",
		name, low, high-1, portPickAttempts, len(portsPicked))
}

// claimBandPort reserves port across test processes (reservePort) and
// then checks it bindable now (portBindable). It reports true, keeping
// the reservation until the process exits, only when both succeed. A port
// another process reserved reports false with no error and is never
// probed; one that fails the probe reports false and gives its
// reservation up. A reservation that fails for any other reason reports
// false and that error.
func claimBandPort(port int) (bool, error) {
	fd, err := reservePort(port)
	if errors.Is(err, syscall.EADDRINUSE) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !portBindable(port) {
		// Closing the socket gives the reservation up; a failed close
		// leaves nothing to act on.
		_ = syscall.Close(fd)
		return false, nil
	}
	// fd is never closed: the reservation lasts until the process exits,
	// when the kernel closes it, as portsPicked never frees the port.
	return true, nil
}

// reservePort binds a new unix stream socket to port's reservation name,
// "@recall-testkit-port-<port>" in the Linux abstract socket namespace,
// never listening on it, and returns the socket. The socket is
// close-on-exec, so no subprocess inherits the reservation. The error
// wraps syscall.EADDRINUSE when another socket holds the name: another
// process reserved the port, and holds it while that process lives.
func reservePort(port int) (int, error) {
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("reserve port %d: socket: %w", port, err)
	}
	// SockaddrUnix maps a leading "@" to the abstract namespace's NUL.
	name := "@" + portReservationPrefix + strconv.Itoa(port)
	if err := syscall.Bind(fd, &syscall.SockaddrUnix{Name: name}); err != nil {
		// The bind failed, so the socket holds nothing; a failed close
		// leaves nothing to act on.
		_ = syscall.Close(fd)
		return -1, fmt.Errorf("reserve port %d: bind %s: %w", port, name, err)
	}
	return fd, nil
}

// portBindable reports whether a listener can be bound on port on both
// 127.0.0.1 and the wildcard address.
//
// A concurrent fork can keep a copy of a probe's listener until exec,
// even though the socket is close-on-exec. Exclude forks from creation
// through Close so no child can keep a successful probe's port listening.
func portBindable(port int) bool {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	for _, host := range []string{"127.0.0.1", ""} {
		l, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return false
		}
		// The bind was the check; a failure to close the probe listener
		// leaves nothing to act on.
		_ = l.Close()
	}
	return true
}
