package testkit

// Port bands for subprocess ports (b.wi1).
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
//   - a port that cannot be bound on 127.0.0.1 and the wildcard address
//     right now.
//
// The compile-time guards below pin the band layout: an edit that makes
// the bands overlap, or that leaves the default E less than portBandSpan
// ports per band above portBandsFloor, does not compile. Another test
// process draws from the same bands, and any process can bind a port by
// number, so a picked port can still be taken before the subprocess binds
// it, rarely. A harness therefore still waits for the subprocess to own
// its port (WaitPortOwned) and StartServe launches serve again on a fresh
// port when it loses one.

import (
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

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
// picker, and bindable on 127.0.0.1 and the wildcard address right now.
func PickSupervisorPort() (int, error) {
	low, high := supervisorPortBand.bounds(ephemeralLow())
	return pickPortIn(supervisorPortBand.name, low, high, portBindable)
}

// PickServePort returns a port for serve's MCP listener from the serve
// band (port_bands.go): below the kernel's ephemeral range (save in the
// fallback port_bands.go describes), so no :0 listener and no outgoing
// connection is handed it, and below the supervisor band, so no
// supervised child is; never a recall stack's or fixture port, never
// returned before in this process by either picker, and bindable on
// 127.0.0.1 and the wildcard address right now. StartServe picks every
// unpinned MCP port with it; a test that launches serve itself uses it
// too. Another test process can still take the port before serve binds
// it, so the launcher waits for serve to own it (WaitPortOwned) and
// launches again on a fresh port if serve loses it.
func PickServePort() (int, error) {
	low, high := servePortBand.bounds(ephemeralLow())
	return pickPortIn(servePortBand.name, low, high, portBindable)
}

// pickPortIn draws up to portPickAttempts random ports from [low, high)
// and returns the first one that is not in portsPicked, not in
// pickerAvoidedPorts and bindable now, recording it in portsPicked. It
// checks a draw in that order and asks bindable only about a draw that
// passes both sets, so bindable never sees a picked or avoided port.
// The pickers pass portBindable; a test passes a probe that records the
// ports it is asked about and binds nothing. bindable runs with
// portsPickedMu held, so it must not pick. name names the range in the
// error when every draw fails.
func pickPortIn(name string, low, high int, bindable func(port int) bool) (int, error) {
	if high <= low {
		return 0, fmt.Errorf("no %s port in the empty range %d-%d", name, low, high-1)
	}
	portsPickedMu.Lock()
	defer portsPickedMu.Unlock()
	for range portPickAttempts {
		p := low + rand.IntN(high-low)
		if portsPicked[p] || slices.Contains(pickerAvoidedPorts, p) || !bindable(p) {
			continue
		}
		portsPicked[p] = true
		return p, nil
	}
	return 0, fmt.Errorf("no free %s port in %d-%d after %d attempts (%d ports picked before in this process, none reused)",
		name, low, high-1, portPickAttempts, len(portsPicked))
}

// portBindable reports whether a listener can be bound on port on both
// 127.0.0.1 and the wildcard address.
func portBindable(port int) bool {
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
