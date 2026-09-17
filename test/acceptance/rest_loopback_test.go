package acceptance

// Loopback-only enforcement tests for the REST binding surface (SR-7.1,
// SR-7.2, E10 Task 3 subtask qi). PM required BOTH structural and
// behavioral assertions; this file lands both against the real
// `recall serve` binary reusing the harness in serve_lifecycle_test.go.
//
// # Behavioral (TestRESTLoopback_Behavioral)
//
// With serve running on a picked free port P:
//
//  1. Dial 127.0.0.1:P → must succeed (baseline sanity: the surface is
//     actually up before we probe the negative half).
//  2. Enumerate the host's non-loopback, non-link-local IP addresses.
//     For each, dial <ip>:P with a short deadline → must fail (the
//     "connection refused" kernel RST is the intended outcome; a
//     timeout on an exotic net stack also satisfies the pin — what we
//     never allow is success).
//  3. Positive probe: for each non-loopback IP, attempt
//     net.Listen("tcp", "<ip>:P") ourselves → must succeed. This
//     proves serve is NOT holding the port on that interface. A
//     `net.Listen(":0")-picked-port` guarantees no third party is
//     racing us for it.
//
// If the host has NO usable non-loopback IPv4 interface (bare
// container, network namespace), we fall back to the strongest local
// probe available: read /proc/net/tcp and assert the port appears
// bound only against the loopback local-address (0100007F, little-
// endian 127.0.0.1). We do NOT silently skip — the ticket forbids it.
//
// # Structural (TestRESTLoopback_Structural)
//
// The guarantee is that no configurable bind path exists:
//
//   - Compile-time proof of rest.New's signature. If a future edit
//     adds a host / bind / addr parameter, this file stops compiling.
//   - Source-grep proof over internal/rest/*.go non-test files:
//     exactly one net.Listen call site in the whole package, and
//     the "127.0.0.1" host constant (LoopbackHost) feeds it — pinned
//     via a substring assertion on the source, not on formatting.
//   - Source-grep proof over cmd/recall/*.go non-test files: no
//     cobra Flag registration whose --name matches bind|host|addr
//     (case-insensitive) appears anywhere. Any future maintainer who
//     adds --bind-host has to delete this test explicitly.
//
// We deliberately grep the sources with a narrow regex rather than
// AST-parse them: the guarantee we care about is the string a
// maintainer types, not the AST node it becomes, and the regex is
// robust to gofmt reflows (it matches the flag registration form
// cobra actually accepts).

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/rest"
)

// Compile-time proof that rest.New still takes (int, rest.Deps) and
// returns *rest.Server. If a future change adds a bind-host parameter,
// the assignment below stops compiling and this test file fails at
// `go build` — earlier than any runtime probe could.
var _ func(int, rest.Deps) *rest.Server = rest.New

// nonLoopbackDialTimeout is the deadline for each off-host dial
// attempt. Long enough that a real accept round-trip on a slow CI
// runner would come back in time, short enough that a filtered-drop
// stack (unlikely on our loopback probe target, but possible) still
// fails the assertion within a bounded budget.
const nonLoopbackDialTimeout = 500 * time.Millisecond

// TestRESTLoopback_Behavioral pins the runtime half of the guarantee:
// serve holds 127.0.0.1:P and only 127.0.0.1:P.
func TestRESTLoopback_Behavioral(t *testing.T) {
	stateDir := prepareStateDir(t)
	restPort := pickFreePort(t)
	socketPath := mcp.SocketPath(stateDir)

	// Detached ctx; we drive teardown via SIGTERM in a deferred
	// cleanup so the assertion path doesn't race the parent-ctx
	// cancel wiring startServe registers.
	cmd, buf := startServe(t, context.Background(), stateDir, restPort)
	defer func() {
		if cmd.ProcessState != nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = waitWithTimeout(t, cmd, serveShutdownTimeout)
	}()

	if err := waitForReadiness(restPort, socketPath, serveReadinessTimeout); err != nil {
		t.Fatalf("readiness: %v\n--- subprocess output ---\n%s", err, buf.String())
	}

	// (a) Baseline sanity: loopback dial succeeds.
	loopAddr := fmt.Sprintf("127.0.0.1:%d", restPort)
	c, err := net.DialTimeout("tcp", loopAddr, nonLoopbackDialTimeout)
	if err != nil {
		t.Fatalf("loopback dial %s failed: %v\n--- subprocess output ---\n%s",
			loopAddr, err, buf.String())
	}
	_ = c.Close()

	// (b) Enumerate non-loopback, non-link-local unicast IPs and
	// assert each refuses the connection.
	ips := nonLoopbackUnicastIPs(t)
	if len(ips) == 0 {
		// Fallback: /proc/net/tcp assertion. The port must appear
		// exactly once and its local-address must be 127.0.0.1.
		assertProcNetTCPLoopbackOnly(t, restPort)
		return
	}

	for _, ip := range ips {
		addr := net.JoinHostPort(ip.String(), fmt.Sprintf("%d", restPort))

		// Negative dial: expect refused / unreachable / timeout.
		nc, derr := net.DialTimeout("tcp", addr, nonLoopbackDialTimeout)
		if derr == nil {
			_ = nc.Close()
			t.Errorf("dial %s succeeded; expected refused/timeout — REST surface is bound off-loopback",
				addr)
			continue
		}

		// Positive probe: we should be able to bind the port ourselves
		// on this interface precisely because serve does not hold it
		// off-loopback. A failure here means either (i) something
		// else on the box has taken the port on that interface
		// (unlikely — the port came from `net.Listen(:0)` on
		// 127.0.0.1 and is otherwise idle) or (ii) serve is in fact
		// bound wildcard/off-loopback, in which case the negative
		// dial above already fired.
		ln, lerr := net.Listen("tcp", addr)
		if lerr != nil {
			t.Errorf("net.Listen(%s) while serve runs failed: %v; expected success (proves serve did not bind that address)",
				addr, lerr)
			continue
		}
		_ = ln.Close()
	}
}

// nonLoopbackUnicastIPs returns the host's non-loopback, non-link-local
// unicast addresses (IPv4 and IPv6). Docker bridge networks, host
// LAN NICs, and cloud VM primary NICs all surface here; the loopback
// interface itself, link-local (169.254/16, fe80::/10) and multicast
// addresses are filtered.
//
// t.Skip is NEVER called — the caller falls back to a /proc probe if
// this returns empty rather than skipping the enforcement test.
func nonLoopbackUnicastIPs(t *testing.T) []net.IP {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("net.InterfaceAddrs: %v", err)
	}
	var out []net.IP
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		default:
			continue
		}
		if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
			ip.IsLinkLocalMulticast() || ip.IsMulticast() ||
			ip.IsUnspecified() {
			continue
		}
		// IPv6 addresses that require a zone (e.g., link-local) are
		// filtered by IsLinkLocalUnicast above; globally-routable v6
		// is fine to probe.
		out = append(out, ip)
	}
	return out
}

// assertProcNetTCPLoopbackOnly is the fallback strong probe used when
// the host exposes no non-loopback IP. It reads /proc/net/tcp and
// /proc/net/tcp6, finds any listening (state 0A) entry on restPort,
// and asserts every such entry's local-address is loopback. If no
// listener is found at all, the test fails — that would mean the
// baseline dial passed but the kernel disagrees, which is a genuine
// bug worth surfacing rather than a skip.
func assertProcNetTCPLoopbackOnly(t *testing.T, restPort int) {
	t.Helper()
	portHex := fmt.Sprintf("%04X", restPort)
	entries := readProcNetTCPListeners(t, portHex)
	if len(entries) == 0 {
		t.Fatalf("no listening entry for port %d found in /proc/net/tcp*; kernel disagrees with dial", restPort)
	}
	for _, e := range entries {
		if !isLoopbackHexAddr(e.localAddr) {
			t.Errorf("/proc/net/tcp listener for port %d bound to non-loopback local_address %q",
				restPort, e.localAddr)
		}
	}
}

// procNetTCPEntry is one row of interest from /proc/net/tcp{,6}. Only
// the local address field is retained — the assertion is address-only.
type procNetTCPEntry struct{ localAddr string }

// readProcNetTCPListeners scans /proc/net/tcp and /proc/net/tcp6 for
// listening sockets (state 0A) on portHex. A missing file (rare, but
// possible in stripped containers) is not fatal — the file that IS
// present carries the truth; only "both files absent AND no entries
// found" is a hard failure, and that surfaces upstream.
func readProcNetTCPListeners(t *testing.T, portHex string) []procNetTCPEntry {
	t.Helper()
	var out []procNetTCPEntry
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		lines := strings.Split(string(data), "\n")
		for i, ln := range lines {
			if i == 0 { // header
				continue
			}
			fields := strings.Fields(ln)
			if len(fields) < 4 {
				continue
			}
			local := fields[1] // "0100007F:1234"
			state := fields[3] // "0A" for LISTEN
			if state != "0A" {
				continue
			}
			colon := strings.LastIndex(local, ":")
			if colon < 0 {
				continue
			}
			if !strings.EqualFold(local[colon+1:], portHex) {
				continue
			}
			out = append(out, procNetTCPEntry{localAddr: local[:colon]})
		}
	}
	return out
}

// isLoopbackHexAddr reports whether the /proc/net/tcp local-address
// hex is a loopback address. IPv4 encoding is little-endian per the
// kernel, so 127.0.0.1 → "0100007F". IPv6 loopback ::1 is encoded as
// 16 little-endian bytes → the first 15 groups zero and the last
// byte 01: "00000000000000000000000001000000".
func isLoopbackHexAddr(hex string) bool {
	if strings.EqualFold(hex, "0100007F") {
		return true
	}
	if strings.EqualFold(hex, "00000000000000000000000001000000") {
		return true
	}
	return false
}

// TestRESTLoopback_Structural pins the compile-time / source-grep half
// of the guarantee: no configurable bind path exists anywhere.
func TestRESTLoopback_Structural(t *testing.T) {
	// Sanity: LoopbackHost is the pinned constant. If a future edit
	// renames or shadows it, the compile-time assertion below wouldn't
	// catch a value change, but the source-grep pin will.
	if rest.LoopbackHost != "127.0.0.1" {
		t.Fatalf("rest.LoopbackHost = %q; want %q — the loopback pin has drifted",
			rest.LoopbackHost, "127.0.0.1")
	}

	// (a) internal/rest/*.go non-test sources: exactly one net.Listen
	// call, and it must feed off LoopbackHost.
	restSources := readGoNonTestSources(t, "../../internal/rest")
	listenCalls := 0
	sawLoopbackNear := false
	listenRe := regexp.MustCompile(`\bnet\.Listen\s*\(`)
	for path, src := range restSources {
		matches := listenRe.FindAllStringIndex(src, -1)
		listenCalls += len(matches)
		for _, m := range matches {
			// Look at a window around each match for LoopbackHost or
			// the literal "127.0.0.1". The window is generous so a
			// gofmt-driven line wrap between JoinHostPort(...) and
			// net.Listen(...) still passes.
			start := m[0] - 400
			if start < 0 {
				start = 0
			}
			end := m[1] + 200
			if end > len(src) {
				end = len(src)
			}
			window := src[start:end]
			if strings.Contains(window, "LoopbackHost") ||
				strings.Contains(window, `"127.0.0.1"`) {
				sawLoopbackNear = true
			}
			_ = path
		}
	}
	if listenCalls != 1 {
		t.Errorf("internal/rest: expected exactly one net.Listen call, found %d", listenCalls)
	}
	if !sawLoopbackNear {
		t.Errorf("internal/rest: net.Listen call is not fed by LoopbackHost / \"127.0.0.1\"; loopback pin has drifted")
	}

	// (b) cmd/recall/*.go non-test sources: no flag whose name is
	// bind / host / addr / address / interface. cobra flag
	// registrations take the shape `f.<Kind>Var(&x, "flag-name", ...)`
	// or `f.<Kind>(&x, "flag-name", ...)` (no persistent variant
	// used in this codebase); regex matches both. We match the
	// second string argument — the flag name — with a case-insensitive
	// substring test.
	cmdSources := readGoNonTestSources(t, "../../cmd/recall")
	flagNameRe := regexp.MustCompile(`\bf\.[A-Za-z0-9]*(?:Var|VarP|VarPF)?\s*\([^)]*?"([a-zA-Z0-9_.\-]+)"`)
	banned := regexp.MustCompile(`(?i)(^|[-_])(bind|host|addr|address|interface)([-_]|$)`)
	for path, src := range cmdSources {
		for _, m := range flagNameRe.FindAllStringSubmatch(src, -1) {
			name := m[1]
			if banned.MatchString(name) {
				t.Errorf("cmd/recall %s registers forbidden flag %q — loopback bind must not be configurable",
					filepath.Base(path), name)
			}
		}
	}

	// (c) Additional pin: cobra "Use" strings and long help text in
	// cmd/recall/serve.go must not offer a bind knob under a long-form
	// alias we haven't matched above. Rather than scan comments, we
	// re-scan the flag names the RunE-adjacent registrations declared:
	// a bind flag registered by any name that starts with those tokens
	// is caught above.
}

// readGoNonTestSources reads every *.go file in dir excluding _test.go
// files and returns a map of path → contents. A dir with zero matching
// files is a fatal error — the assertions below would silently pass on
// an empty map. Paths are joined with dir so failure messages point at
// the file that tripped the assertion.
func readGoNonTestSources(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	out := map[string]string{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		full := filepath.Join(dir, name)
		data, err := os.ReadFile(full)
		if err != nil {
			t.Fatalf("read %s: %v", full, err)
		}
		out[full] = string(data)
	}
	if len(out) == 0 {
		t.Fatalf("no non-test .go files found in %s; assertion would be vacuous", dir)
	}
	return out
}
