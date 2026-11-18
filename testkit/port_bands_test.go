package testkit

// Tests: the port bands the subprocess-port pickers draw from
// (port_bands.go) and StartServe's use of the serve band.
//
// Pinned here:
//
//   - the band layout: how ephemeralLowFrom reads E from the kernel's
//     range text, falling back to 32768, and each E's span and band
//     bounds, serve [E-2S, E-S) directly below supervisor [E-S, E),
//     never overlapping and never reaching the privileged ports;
//   - the avoided ports: a running recall stack's ports, the config
//     defaults and the supervisor fixture's ports are in
//     pickerAvoidedPorts;
//   - the order pickPortIn checks a draw in: the used set, then the
//     avoided ports, then the bind probe, so the probe is never asked
//     about a picked or avoided port, and a range holding only those (or
//     no port) yields no pick. These cases pass a probe that records
//     what it is asked and binds nothing, so no case binds a recall
//     stack's port, even with the checks reordered;
//   - the bind probe: portBindable refuses a port another socket holds
//     now, listening or merely bound, on 127.0.0.1 or (for the wildcard
//     bind) 127.0.0.2, and pickPortIn then picks nothing. Only ports
//     this test holds are probed. The pickers' claim (claimBandPort)
//     refuses such a port too and gives up the reservation it took;
//   - the reservation across test processes, for each picker: a
//     port another live test process picked with PickServePort or
//     PickSupervisorPort is never picked here, though nothing binds it,
//     and is picked once that process has exited, the pick then holding
//     its reservation; either picker's pick whose reservations fail for
//     want of descriptors says so. The other process is this test
//     binary, re-run as TestPortReservationHolder;
//   - the used set: concurrent, interleaved PickServePort and
//     PickSupervisorPort picks are distinct, each in its own band and
//     never in the other, and a picked port is never returned again,
//     even while the probe accepts it;
//   - a picked port can be listened on at once while other goroutines
//     in this process fork children, without a child retaining a probe;
//   - StartServe runs serve on a serve-band port when MCPPort is zero.
//
// What a lost port does to StartServe is port_ownership_test.go's.

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// bandLayout is the band layout for one E: E, the span S, and each
// band's ports, [low, high).
type bandLayout struct {
	e, span             int
	serveLow, serveHigh int
	supLow, supHigh     int
}

// layoutFor returns the band layout the pickers use when E is e.
func layoutFor(e int) bandLayout {
	l := bandLayout{e: e, span: portBandSpanFor(e)}
	l.serveLow, l.serveHigh = servePortBand.bounds(e)
	l.supLow, l.supHigh = supervisorPortBand.bounds(e)
	return l
}

// checkBandInvariants fails unless l keeps the band invariants: the
// serve band lies below the supervisor band, above port 1024, the
// supervisor band ends at E, and each band holds at least 1000 ports.
func checkBandInvariants(t *testing.T, name string, l bandLayout) {
	t.Helper()
	if l.serveHigh > l.supLow {
		t.Errorf("%s: serve band [%d, %d) overlaps supervisor band [%d, %d)", name, l.serveLow, l.serveHigh, l.supLow, l.supHigh)
	}
	if l.serveLow <= 1024 {
		t.Errorf("%s: serve band [%d, %d) reaches port 1024 or below", name, l.serveLow, l.serveHigh)
	}
	if l.supHigh != l.e {
		t.Errorf("%s: supervisor band [%d, %d) ends at %d; want E %d", name, l.supLow, l.supHigh, l.supHigh, l.e)
	}
	if l.span < 1000 {
		t.Errorf("%s: E %d gives bands of %d ports; want at least 1000", name, l.e, l.span)
	}
}

// TestPortBands pins how E is read from the kernel's range text and the
// band layout for it, written out per row: the low end itself when it
// leaves at least 1000 ports per band above port 1024 (3025 or more),
// with bands of 10000 or of an equal share of the room below E, rounded
// down; else the usual layout, for E 32768. Every row, and this host's
// E, keeps the band invariants.
func TestPortBands(t *testing.T) {
	t.Parallel()
	// usual is the layout for the usual low end, which the fallback takes.
	usual := bandLayout{32768, 10000, 12768, 22768, 22768, 32768}
	cases := []struct {
		name, text string
		want       bandLayout
	}{
		{"usual range", "32768 60999", usual},
		{"raised low end, as the kernel writes it", "40000\t60999\n", bandLayout{40000, 10000, 20000, 30000, 30000, 40000}},
		{"highest port as low end", "65535 65535", bandLayout{65535, 10000, 45535, 55535, 55535, 65535}},
		{"lowest low end with full bands", "21025 60999", bandLayout{21025, 10000, 1025, 11025, 11025, 21025}},
		{"one short of full bands, share rounded down", "21024 60999", bandLayout{21024, 9999, 1026, 11025, 11025, 21024}},
		{"share rounded down", "15000 60999", bandLayout{15000, 6987, 1026, 8013, 8013, 15000}},
		{"exact share", "11025 60999", bandLayout{11025, 5000, 1025, 6025, 6025, 11025}},
		{"small share rounded down", "5000 60999", bandLayout{5000, 1987, 1026, 3013, 3013, 5000}},
		{"lowest low end accepted, bands of 1000", "3025 60999", bandLayout{3025, 1000, 1025, 2025, 2025, 3025}},
		{"low end one short of bands of 1000", "3024 60999", usual},
		{"negative low end", "-1 60999", usual},
		{"low end past the highest port", "65536 65536", usual},
		{"non-numeric low end", "low 60999", usual},
		{"empty", "", usual},
		{"one field", "40000", usual},
		{"three fields", "40000 60999 1", usual},
	}
	for _, c := range cases {
		got := layoutFor(ephemeralLowFrom(c.text))
		if got != c.want {
			t.Errorf("%s: layout for ephemeralLowFrom(%q) = %+v; want %+v", c.name, c.text, got, c.want)
		}
		checkBandInvariants(t, c.name, got)
	}
	checkBandInvariants(t, "this host's E", layoutFor(ephemeralLow()))
}

// TestPickerAvoidedPorts pins the ports no picker returns. The stack's
// ports are written out, so they stay avoided if a config default moves.
func TestPickerAvoidedPorts(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		port int
	}{
		{"a running recall stack's MCP port", 7318},
		{"a running recall stack's embedder port", 8080},
		{"a running recall stack's chunker port", 8081},
		{"config.DefaultMCPPort", config.DefaultMCPPort},
		{"config.DefaultEmbedderPort", config.DefaultEmbedderPort},
		{"config.DefaultChunkerPort", config.DefaultChunkerPort},
		{"SupervisorFixtureMCPPort", SupervisorFixtureMCPPort},
		{"SupervisorFixtureEmbedderPort", SupervisorFixtureEmbedderPort},
		{"SupervisorFixtureChunkerPort", SupervisorFixtureChunkerPort},
	} {
		if !slices.Contains(pickerAvoidedPorts, c.port) {
			t.Errorf("pickerAvoidedPorts %v lacks %s (%d)", pickerAvoidedPorts, c.name, c.port)
		}
	}
}

// probeRecorder is a bind probe for pickPortIn that binds nothing: it
// records every port it is asked about and answers answer. pickPortIn
// calls it with portsPickedMu held, so one pick at a time.
type probeRecorder struct {
	answer bool
	asked  []int
}

func (r *probeRecorder) probe(port int) bool {
	r.asked = append(r.asked, port)
	return r.answer
}

// distinctPorts returns the ports a probe was asked about, each once, in
// ascending order.
func distinctPorts(asked []int) []int {
	s := slices.Clone(asked)
	slices.Sort(s)
	return slices.Compact(s)
}

// recorderPortsTaken counts the ports freshRecorderPort handed out.
var recorderPortsTaken atomic.Int64

// freshRecorderPort returns a port for a recorder case to pick, another
// one on every call, counting down from port 1024. No band reaches port
// 1024 on any host, so no picker draws these ports, and a fresh one per
// call keeps a run under -count from finding an earlier run's pick in
// the used set. Only a recorder, which binds nothing, is asked about
// them, so a privileged port is fine.
func freshRecorderPort(t *testing.T) int {
	t.Helper()
	p := portBandsFloor + 1 - int(recorderPortsTaken.Add(1))
	if p < 1 {
		t.Fatalf("no recorder port left below %d", portBandsFloor+1)
	}
	return p
}

// TestPickPortIn pins the order pickPortIn checks a draw in, with a
// probe that records the ports it is asked about and binds nothing: a
// port in pickerAvoidedPorts or picked before is rejected before the
// probe is asked about it, as is every port of an empty range; a fresh
// port is picked only if the probe accepts it, and one it refuses is not
// used up. Each case but the empty range and the stack's two ports picks
// from a one-port range, [low, low+1), so the port it draws is known.
func TestPickPortIn(t *testing.T) {
	t.Parallel()
	type pickCase struct {
		name string
		// pickRange returns the range to pick from, [low, high), after
		// any picks the case makes first.
		pickRange func(t *testing.T) (low, high int)
		// answer is the probe's answer.
		answer bool
		// wantPick: the pick returns low; else it fails.
		wantPick bool
		// wantAsked: the probe is asked about low, and only low; else it
		// is asked about nothing.
		wantAsked bool
	}
	fresh := func(t *testing.T) (int, int) {
		p := freshRecorderPort(t)
		return p, p + 1
	}
	cases := []pickCase{
		{
			name:      "the stack's embedder and chunker ports together",
			pickRange: func(*testing.T) (int, int) { return recallStackEmbedderPort, recallStackChunkerPort + 1 },
			answer:    true,
		},
		{
			name: "an empty range",
			pickRange: func(t *testing.T) (int, int) {
				p := freshRecorderPort(t)
				return p, p
			},
			answer: true,
		},
		{
			name: "a port picked before",
			pickRange: func(t *testing.T) (int, int) {
				p := freshRecorderPort(t)
				first := &probeRecorder{answer: true}
				if got, err := pickPortIn("recorder", p, p+1, first.probe); err != nil || got != p {
					t.Fatalf("first pickPortIn over [%d, %d) = %d, %v; want %d, nil", p, p+1, got, err, p)
				}
				return p, p + 1
			},
			answer: true,
		},
		{name: "a fresh port the probe accepts", pickRange: fresh, answer: true, wantPick: true, wantAsked: true},
		{name: "a fresh port the probe refuses", pickRange: fresh, answer: false, wantAsked: true},
	}
	for i, p := range pickerAvoidedPorts {
		cases = append(cases, pickCase{
			name:      fmt.Sprintf("pickerAvoidedPorts[%d] %d", i, p),
			pickRange: func(*testing.T) (int, int) { return p, p + 1 },
			answer:    true,
		})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			low, high := c.pickRange(t)
			rec := &probeRecorder{answer: c.answer}
			got, err := pickPortIn("recorder", low, high, rec.probe)
			switch {
			case c.wantPick && (err != nil || got != low):
				t.Errorf("pickPortIn over [%d, %d) = %d, %v; want %d, nil", low, high, got, err, low)
			case !c.wantPick && err == nil:
				t.Errorf("pickPortIn over [%d, %d) = %d; want an error", low, high, got)
			case !c.wantPick && !strings.Contains(err.Error(), fmt.Sprintf("%d-%d", low, high-1)):
				t.Errorf("pickPortIn over [%d, %d) error %q; want it to name the range %d-%d", low, high, err, low, high-1)
			}
			wantAsked, wantDesc := []int(nil), "never asked"
			if c.wantAsked {
				wantAsked, wantDesc = []int{low}, fmt.Sprintf("asked about %d only", low)
			}
			if asked := distinctPorts(rec.asked); !slices.Equal(asked, wantAsked) {
				t.Errorf("probe asked %d time(s), about ports %v, picking from [%d, %d); want it %s", len(rec.asked), asked, low, high, wantDesc)
			}
			if c.answer {
				return
			}
			// The refused port is not used up: a probe that accepts it gets it.
			again := &probeRecorder{answer: true}
			if got, err := pickPortIn("recorder", low, high, again.probe); err != nil || got != low {
				t.Errorf("pickPortIn over [%d, %d) after the probe refused %d = %d, %v; want %d, nil", low, high, low, got, err, low)
			}
		})
	}
}

// listenOn127002Alone listens on 127.0.0.2 for the rest of the test and
// returns the port once a listener on 127.0.0.1 has bound it beside that
// one and closed: on the port a bind of the wildcard address is then
// refused, and one of 127.0.0.1 was not. A port another socket holds on
// 127.0.0.1 is given up for a new one.
func listenOn127002Alone(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(longPortWait)
	for {
		l, err := net.Listen("tcp", "127.0.0.2:0")
		if err != nil {
			t.Fatalf("listen 127.0.0.2:0: %v", err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		loopback, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err == nil {
			_ = loopback.Close()
			t.Cleanup(func() { _ = l.Close() })
			return port
		}
		_ = l.Close()
		if !time.Now().Before(deadline) {
			t.Fatalf("listen 127.0.0.1:%d beside the 127.0.0.2 listener: %v", port, err)
		}
	}
}

// TestPickPortIn_PortHeldNow pins the bind probe the pickers pass,
// portBindable, on ports this test holds (never a recall stack's): a
// port another socket holds right now is not picked, whether the socket
// listens on 127.0.0.1, is bound there and never listens or connects
// (ReserveClosedPort), or listens on 127.0.0.2 only, where
// only the wildcard bind is refused. The probe is portBindable with a
// record of the ports it was asked about, which shows the refusal came
// from the probe and not from the used or avoided sets. The pickers'
// claim, claimBandPort, refuses the port as well, with no error, and
// gives up the reservation it took before the probe: the port's
// reservation name is free again.
func TestPickPortIn_PortHeldNow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		hold func(t *testing.T) int
	}{
		{"listening on 127.0.0.1", func(t *testing.T) int { return listenLoopback(t, "tcp", "127.0.0.1:0") }},
		{"bound on 127.0.0.1 without listening", func(t *testing.T) int { return ReserveClosedPort(t) }},
		{"listening on 127.0.0.2 only", listenOn127002Alone},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p := c.hold(t)
			var asked []int
			probe := func(port int) bool {
				asked = append(asked, port)
				return portBindable(port)
			}
			if got, err := pickPortIn("held", p, p+1, probe); err == nil {
				t.Errorf("pickPortIn over [%d, %d) = %d while the test holds the port; want an error", p, p+1, got)
			}
			if distinct := distinctPorts(asked); !slices.Equal(distinct, []int{p}) {
				t.Errorf("portBindable asked %d time(s), about ports %v; want about %d only", len(asked), distinct, p)
			}
			if claimed, err := claimBandPort(p); claimed || err != nil {
				t.Errorf("claimBandPort(%d) = %t, %v while the test holds the port; want false, nil", p, claimed, err)
			}
			// A child a parallel test is forking can hold a copy of the
			// given-up reservation until it execs, so the name may take
			// a moment to come free.
			deadline := time.Now().Add(longPortWait)
			for {
				fd, err := reservePort(p)
				if err == nil {
					_ = syscall.Close(fd)
					break
				}
				if !time.Now().Before(deadline) {
					t.Fatalf("reservePort(%d) after claimBandPort refused it: %v for %s; want the reservation given up", p, err, longPortWait)
				}
				time.Sleep(portOwnedPoll)
			}
		})
	}
}

// Reservation holder: TestPortReservationHolder, run in a child
// process that startHolder starts by re-running this test binary with
// holderModeEnv set, picks a port with the band picker its mode names and
// reports the pick on stdout.
const (
	// holderModeEnv selects what TestPortReservationHolder does, a value
	// holderMode builds; unset, it skips.
	holderModeEnv = "TESTKIT_PORT_RESERVATION_HOLDER_MODE"
	// holderHold: pick, report, then hold the pick, binding nothing on
	// the port, until stdin closes.
	holderHold = "hold"
	// holderNoFDs: pick while no descriptor is free, report, exit.
	holderNoFDs = "no-fds"
	// holderMarker prefixes the holder's one report line on stdout.
	holderMarker = "PORT_RESERVATION_HOLDER_REPORT "
	// holderWait bounds every wait on a holder, for its report and for
	// its exit; a backstop, as a holder needs milliseconds.
	holderWait = time.Minute
)

// bandPicker is a band picker and the band it picks from.
type bandPicker struct {
	band portBand
	pick func() (int, error)
}

// bandPickers are the two band pickers.
var bandPickers = []bandPicker{{servePortBand, PickServePort}, {supervisorPortBand, PickSupervisorPort}}

// Not parallel: its fork load must not overlap other tests' listener-close
// or executable-write windows. The workers still fork during its own picks.
func TestPortPickers_BindAtOnceUnderConcurrentForks(t *testing.T) {
	trueBin, err := exec.LookPath("true")
	if err != nil {
		t.Fatalf("look up true: %v", err)
	}
	forks, stopForkers := startForkWorkers(t, trueBin, 8)
	defer stopForkers()
	before := forks.Load()
	deadline := time.Now().Add(time.Minute)
	const picksPerBand = 256
	for i := range picksPerBand {
		for _, bp := range bandPickers {
			if !time.Now().Before(deadline) {
				t.Fatalf("%s pick %d: exceeded pick backstop", bp.band.name, i)
			}
			port, err := bp.pick()
			if err != nil {
				t.Fatalf("%s pick %d (%d forks): %v", bp.band.name, i, forks.Load()-before, err)
			}
			l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
			if err != nil {
				t.Fatalf("%s pick %d, port %d (%d forks): listen immediately after pick: %v", bp.band.name, i, port, forks.Load()-before, err)
			}
			if err := l.Close(); err != nil {
				t.Fatalf("%s pick %d, port %d: close listener: %v", bp.band.name, i, port, err)
			}
		}
	}
	after := forks.Load()
	stopForkers()
	if after == before {
		t.Fatal("no fork completed during the picks; the test needs concurrent forks")
	}
	t.Logf("%d picks (%d per band) while %d forks completed, none refused", picksPerBand*len(bandPickers), picksPerBand, after-before)
}

// holderMode is the holderModeEnv value that has the holder do action
// (holderHold or holderNoFDs) with p's picker: "hold-serve",
// "no-fds-supervisor" and so on.
func holderMode(action string, p bandPicker) string {
	return action + "-" + p.band.name
}

// holderReport is the holder's pick result.
type holderReport struct {
	Port int
	Err  string
	// NoFDs: the error wraps EMFILE.
	NoFDs bool
}

// TestPortReservationHolder is the child process of the reservation tests
// below; it runs only when they set holderModeEnv.
func TestPortReservationHolder(t *testing.T) {
	mode := os.Getenv(holderModeEnv)
	if mode == "" {
		t.Skip("child process of the reservation tests; runs only with " + holderModeEnv + " set")
	}
	var action string
	var picker func() (int, error)
	for _, a := range []string{holderHold, holderNoFDs} {
		for _, p := range bandPickers {
			if mode == holderMode(a, p) {
				action, picker = a, p.pick
			}
		}
	}
	if picker == nil {
		t.Fatalf("%s=%q names no holder action and band picker", holderModeEnv, mode)
	}
	var port int
	var err error
	pick := func() { port, err = picker() }
	if action == holderNoFDs {
		ephemeralLow() // read while a descriptor is still free
		withNoFreeDescriptor(t, pick)
	} else {
		pick()
	}
	r := holderReport{Port: port, NoFDs: errors.Is(err, syscall.EMFILE)}
	if err != nil {
		r.Err = err.Error()
	}
	line, merr := json.Marshal(r)
	if merr != nil {
		t.Fatalf("encode report: %v", merr)
	}
	fmt.Printf("%s%s\n", holderMarker, line)
	if action == holderHold {
		eof := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(eof)
		}()
		select {
		case <-eof:
		case <-time.After(holderWait):
		}
	}
}

// withNoFreeDescriptor runs f with the soft descriptor limit at the
// lowest free descriptor, so that no new one can be made, and then
// restores the limit.
func withNoFreeDescriptor(t *testing.T, f func()) {
	t.Helper()
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatalf("getrlimit: %v", err)
	}
	free, err := syscall.Dup(0)
	if err != nil {
		t.Fatalf("dup: %v", err)
	}
	_ = syscall.Close(free)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: uint64(free), Max: lim.Max}); err != nil {
		t.Fatalf("setrlimit: %v", err)
	}
	defer func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
			t.Fatalf("restore the descriptor limit: %v", err)
		}
	}()
	f()
}

// holder is a running TestPortReservationHolder process.
type holder struct {
	stdin  io.Closer
	stderr *SafeBuffer
	exited chan struct{} // closed once Wait has returned
}

// startHolder starts TestPortReservationHolder in mode and returns it
// with its report. The holder dies with this process (Pdeathsig) and is
// killed at the end of the test if still running.
func startHolder(t *testing.T, mode string) (*holder, holderReport) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPortReservationHolder$", "-test.count=1")
	cmd.Env = append(os.Environ(), holderModeEnv+"="+mode)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("holder stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("holder stdout: %v", err)
	}
	h := &holder{stdin: stdin, stderr: &SafeBuffer{}, exited: make(chan struct{})}
	cmd.Stderr = h.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start holder: %v", err)
	}
	reports := make(chan holderReport, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			var r holderReport
			if rest, ok := strings.CutPrefix(sc.Text(), holderMarker); ok && json.Unmarshal([]byte(rest), &r) == nil {
				select {
				case reports <- r:
				default:
				}
			}
		}
		_, _ = io.Copy(io.Discard, stdout)
		// Every read from the pipe is done; only now may Wait close it.
		_ = cmd.Wait()
		close(h.exited)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		select {
		case <-h.exited:
		case <-time.After(holderWait):
			t.Errorf("holder pid %d still running %s after SIGKILL", cmd.Process.Pid, holderWait)
		}
	})
	select {
	case r := <-reports:
		return h, r
	case <-h.exited:
		select {
		case r := <-reports: // sent before the exit was seen
			return h, r
		default:
		}
		t.Fatalf("holder exited without a report; stderr:\n%s", h.stderr.String())
	case <-time.After(holderWait):
		t.Fatalf("holder sent no report within %s; stderr:\n%s", holderWait, h.stderr.String())
	}
	return nil, holderReport{}
}

// end closes the holder's stdin and waits for it to exit, which ends its
// reservation.
func (h *holder) end(t *testing.T) {
	t.Helper()
	_ = h.stdin.Close()
	select {
	case <-h.exited:
	case <-time.After(holderWait):
		t.Fatalf("holder still running %s after its stdin closed; stderr:\n%s", holderWait, h.stderr.String())
	}
}

// TestPickPortIn_ReservedByAnotherProcess pins the reservation across
// test processes, once per band picker. Another test process
// picks a port with the picker, from the picker's band, and holds it,
// binding nothing on it, so the bind probe alone would accept it here.
// While that process lives, a pick here over that port alone, with the
// claim the pickers pass (claimBandPort), fails; once it has exited, the
// pick returns the port, which shows the port was bindable all along, and
// holds its reservation in turn. A picker that reserves nothing, such as
// one whose claim is portBindable alone, fails the first pick.
func TestPickPortIn_ReservedByAnotherProcess(t *testing.T) {
	t.Parallel()
	for _, bp := range bandPickers {
		t.Run(bp.band.name, func(t *testing.T) {
			t.Parallel()
			h, r := startHolder(t, holderMode(holderHold, bp))
			if r.Err != "" {
				t.Fatalf("the holder's %s pick: %s", bp.band.name, r.Err)
			}
			p := r.Port
			if low, high := bp.band.bounds(ephemeralLow()); p < low || p >= high {
				t.Fatalf("the holder's %s pick = %d; want a port in the %s band [%d, %d)", bp.band.name, p, bp.band.name, low, high)
			}
			var claimErr error
			claim := func(port int) bool {
				claimed, err := claimBandPort(port)
				if err != nil {
					claimErr = err
				}
				return claimed
			}
			if got, err := pickPortIn("reserved", p, p+1, claim); err == nil {
				t.Errorf("pickPortIn over [%d, %d) = %d while another test process holds its %s pick; want an error, the pick holding the port's reservation", p, p+1, got, bp.band.name)
			}
			h.end(t)
			if got, err := pickPortIn("reserved", p, p+1, claim); err != nil || got != p {
				t.Fatalf("pickPortIn over [%d, %d) once the holder exited = %d, %v; want %d, nil", p, p+1, got, err, p)
			}
			if claimErr != nil {
				t.Errorf("claimBandPort failed to reserve: %v; want only refusals of a port another process holds", claimErr)
			}
			fd, err := reservePort(p)
			if err == nil {
				_ = syscall.Close(fd)
			}
			if !errors.Is(err, syscall.EADDRINUSE) {
				t.Errorf("reservePort(%d) after this process picked it: %v; want EADDRINUSE, the pick holding the reservation", p, err)
			}
		})
	}
}

// TestPortPickers_ReservationFailureNamed pins, for each band picker,
// that a pick whose reservations fail for a reason other than another
// process holding the port says why: in a process with no descriptor
// free, the pick fails with an error that wraps EMFILE, not merely as a
// band short of free ports.
func TestPortPickers_ReservationFailureNamed(t *testing.T) {
	t.Parallel()
	for _, bp := range bandPickers {
		t.Run(bp.band.name, func(t *testing.T) {
			t.Parallel()
			_, r := startHolder(t, holderMode(holderNoFDs, bp))
			if r.Err == "" || !r.NoFDs {
				t.Errorf("%s pick with no descriptor free = port %d, error %q (wraps EMFILE: %t); want an error wrapping EMFILE", bp.band.name, r.Port, r.Err, r.NoFDs)
			}
		})
	}
}

// TestPortPickers_DistinctInBandNeverReturnedAgain runs 200 picks,
// alternating PickServePort and PickSupervisorPort, from concurrent
// goroutines.
func TestPortPickers_DistinctInBandNeverReturnedAgain(t *testing.T) {
	t.Parallel()
	const workers, picksPerWorker = 8, 25
	type pick struct {
		band portBand
		port int
		err  error
	}
	results := make([][]pick, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range picksPerWorker {
				p := bandPickers[(w+i)%len(bandPickers)]
				port, err := p.pick()
				results[w] = append(results[w], pick{p.band, port, err})
			}
		})
	}
	wg.Wait()

	e := ephemeralLow()
	seen := map[int]string{}
	for _, r := range slices.Concat(results...) {
		if r.err != nil {
			t.Errorf("%s pick: %v", r.band.name, r.err)
			continue
		}
		for _, p := range bandPickers {
			low, high := p.band.bounds(e)
			if in := r.port >= low && r.port < high; in != (p.band == r.band) {
				t.Errorf("%s pick %d: in the %s band [%d, %d): %t; want %t", r.band.name, r.port, p.band.name, low, high, in, !in)
			}
		}
		if slices.Contains(pickerAvoidedPorts, r.port) {
			t.Errorf("%s pick %d is an avoided port", r.band.name, r.port)
		}
		if prev, dup := seen[r.port]; dup {
			t.Errorf("port %d picked twice: by a %s pick, then a %s pick", r.port, prev, r.band.name)
		}
		seen[r.port] = r.band.name
		// The probe accepts the port, so only the used set keeps it.
		rec := &probeRecorder{answer: true}
		if again, err := pickPortIn(r.band.name, r.port, r.port+1, rec.probe); err == nil || len(rec.asked) != 0 {
			t.Errorf("pickPortIn over [%d, %d) after a %s pick returned it = %d, %v, probe asked %d time(s), about ports %v; want an error, probe not asked",
				r.port, r.port+1, r.band.name, again, err, len(rec.asked), distinctPorts(rec.asked))
		}
	}
}

// TestStartServe_UnpinnedPortFromServeBand pins that StartServe picks an
// unpinned MCP port from the serve band, below the kernel's ephemeral
// range, where no :0 listener or outgoing connection takes it.
func TestStartServe_UnpinnedPortFromServeBand(t *testing.T) {
	t.Parallel()
	// The store is closed before serve opens it.
	state := Load(t)
	if err := state.Close(); err != nil {
		t.Fatalf("Handle.Close: %v", err)
	}
	h, err := StartServe(t, ServeOptions{StateDir: state.StateDir})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}
	if low, high := servePortBand.bounds(ephemeralLow()); h.MCPPort < low || h.MCPPort >= high {
		t.Errorf("StartServe with MCPPort 0 ran serve on port %d; want one in the serve band [%d, %d)", h.MCPPort, low, high)
	}
}
