package acceptance

// Loopback-only enforcement tests for the MCP Streamable HTTP binding
// surface (SR-1.2 / SR-8.3, E10 Task 3 subtask bp). This is now the
// sole loopback-enforcement suite in the package: the MCP HTTP listener
// wired inside the resident `recall serve` process binds a single TCP
// listener at a hard-coded 127.0.0.1:<--mcp-port> and no configuration
// path can move it off loopback. This file lands BOTH a behavioral and
// a structural half, and owns the package-scope loopback helpers
// (nonLoopbackUnicastIPs, assertProcNetTCPLoopbackOnly,
// readGoNonTestSources — defined at the foot of this file) plus
// pickFreePort, startServe, waitForReadiness from serve_lifecycle.
//
// # Behavioral (TestMCPLoopback_Behavioral)
//
// With serve running on a picked free MCP port P:
//
//  1. Loopback probe: an MCP-level HTTP request at
//     http://127.0.0.1:P (mcpHandlerAnswers) must succeed — we prove
//     the surface is actually SPEAKING MCP on loopback, not merely
//     that a socket accepts a bare TCP dial. waitForReadiness already
//     gates on this, and we re-assert it as the positive baseline
//     before probing the negative half.
//  2. Enumerate the host's non-loopback, non-link-local unicast IPs.
//     For each, dial <ip>:P with a short deadline → must fail (a
//     "connection refused" RST is the intended outcome; a timeout on
//     an exotic net stack also satisfies the pin — what we never allow
//     is success against the MCP listener off loopback).
//  3. Positive self-bind probe: for each non-loopback IP, attempt
//     net.Listen("tcp", "<ip>:P") ourselves → must succeed. This
//     proves serve is NOT holding the MCP port on that interface.
//
// If the host exposes NO usable non-loopback IP (bare container /
// network namespace), we fall back to the strongest local probe:
// assertProcNetTCPLoopbackOnly reads /proc/net/tcp{,6} and asserts the
// MCP port is bound only against a loopback local-address. We do NOT
// silently skip — the ticket forbids it.
//
// # Structural (TestMCPLoopback_Structural)
//
// The guarantee is that no configurable bind path exists for MCP:
//
//   - Compile-time proof of mcp.New's signature. It takes exactly
//     (int, mcp.Deps) and returns *mcp.Server — port + Deps, no
//     host / bind / addr parameter. If a future edit adds one, the
//     var assignment below stops compiling and this file fails at
//     `go build`, earlier than any runtime probe.
//   - Source-grep proof over internal/mcp/*.go non-test files:
//     exactly one net.Listen("tcp", ...) call site in the whole
//     package, fed by the hard-coded loopback host constant
//     (loopbackHost / the literal "127.0.0.1"), and ZERO
//     net.Listen("unix", ...) sites (no local listener file that
//     would sidestep the loopback pin).
//   - Source-grep proof over cmd/recall/*.go non-test files: no cobra
//     Flag registration whose --name matches bind|host|addr (case-
//     insensitive) appears anywhere. This is the codebase's single
//     cmd/recall bind-flag ban (rehomed here when the REST loopback
//     suite was deleted). serve registers --mcp-port there; any future
//     maintainer who adds --bind-host has to delete this test
//     explicitly. We deliberately grep the source with a narrow regex
//     rather than AST-parse it: the guarantee is the string a
//     maintainer types, not the AST node it becomes, and the regex is
//     robust to gofmt reflows (it matches the flag registration form
//     cobra actually accepts).

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/mcp"
)

// Compile-time proof that mcp.New still takes (int, mcp.Deps) and
// returns *mcp.Server — port + Deps only. If a future change grows a
// bind-host parameter (or reorders/renames the return type), the
// assignment below stops compiling and this file fails at `go build`,
// earlier than any runtime probe could.
var _ func(int, mcp.Deps) *mcp.Server = mcp.New

// nonLoopbackDialTimeout is the deadline for each off-host dial
// attempt. Long enough that a real accept round-trip on a slow CI
// runner would come back in time, short enough that a filtered-drop
// stack (unlikely on our loopback probe target, but possible) still
// fails the assertion within a bounded budget.
const nonLoopbackDialTimeout = 500 * time.Millisecond

// TestMCPLoopback_Behavioral pins the runtime half of the guarantee:
// serve holds 127.0.0.1:<mcp-port> and only 127.0.0.1:<mcp-port>.
//
// Serial: it dials and binds serve's port on every host address, and its
// fallback reads the host-wide /proc/net/tcp tables.
func TestMCPLoopback_Behavioral(t *testing.T) {
	stateDir := prepareStateDir(t)

	// Detached ctx; teardown is driven via SIGTERM in a deferred
	// cleanup so the assertion path doesn't race the parent-ctx cancel
	// wiring startServe registers.
	cmd, buf, mcpPort, mcpURL := startServe(t, context.Background(), stateDir)
	defer func() {
		if cmd.ProcessState != nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = waitWithTimeout(t, cmd, serveShutdownTimeout)
	}()

	if err := waitForReadiness(mcpURL, serveReadinessTimeout); err != nil {
		t.Fatalf("readiness: %v\n--- subprocess output ---\n%s", err, buf.String())
	}

	// (a) Positive baseline: an MCP-level probe on loopback answers.
	// This is stronger than a bare TCP dial — it proves the SDK
	// Streamable HTTP handler is mounted and speaking on 127.0.0.1.
	probeClient := &http.Client{Timeout: nonLoopbackDialTimeout}
	if !mcpHandlerAnswers(probeClient, mcpURL) {
		t.Fatalf("MCP loopback probe at %s did not answer; expected the handler to be up\n--- subprocess output ---\n%s",
			mcpURL, buf.String())
	}

	// (b) Enumerate non-loopback, non-link-local unicast IPs and assert
	// each refuses the connection to the MCP port.
	ips := nonLoopbackUnicastIPs(t)
	if len(ips) == 0 {
		// Fallback: /proc/net/tcp assertion. The MCP port must appear
		// bound only against a loopback local-address. No skip.
		assertProcNetTCPLoopbackOnly(t, mcpPort)
		return
	}

	for _, ip := range ips {
		addr := net.JoinHostPort(ip.String(), fmt.Sprintf("%d", mcpPort))

		// Negative dial: expect refused / unreachable / timeout.
		nc, derr := net.DialTimeout("tcp", addr, nonLoopbackDialTimeout)
		if derr == nil {
			_ = nc.Close()
			t.Errorf("dial %s succeeded; expected refused/timeout — MCP surface is bound off-loopback",
				addr)
			continue
		}

		// Positive self-bind probe: we should be able to bind the MCP
		// port ourselves on this interface precisely because serve does
		// not hold it off loopback. A failure here means either
		// something else grabbed the port on that interface (unlikely —
		// it came from net.Listen(:0) on 127.0.0.1 and is otherwise
		// idle) or serve is in fact bound wildcard/off-loopback, in
		// which case the negative dial above already fired.
		ln, lerr := net.Listen("tcp", addr)
		if lerr != nil {
			t.Errorf("net.Listen(%s) while serve runs failed: %v; expected success (proves serve did not bind that MCP address)",
				addr, lerr)
			continue
		}
		_ = ln.Close()
	}
}

// TestMCPLoopback_Structural pins the compile-time / source-grep half
// of the guarantee: exactly one loopback-fed net.Listen("tcp") and
// zero unix listens in internal/mcp, plus the codebase's single
// cmd/recall bind-flag ban (rehomed here from the deleted REST loopback
// suite — see the file docstring).
func TestMCPLoopback_Structural(t *testing.T) {
	t.Parallel()
	mcpSources := readGoNonTestSources(t, "../../internal/mcp")

	tcpListenRe := regexp.MustCompile(`\bnet\.Listen\s*\(\s*"tcp"`)
	unixListenRe := regexp.MustCompile(`\bnet\.Listen\s*\(\s*"unix"`)

	tcpCalls := 0
	unixCalls := 0
	sawLoopbackNear := false
	for _, src := range mcpSources {
		unixCalls += len(unixListenRe.FindAllStringIndex(src, -1))

		matches := tcpListenRe.FindAllStringIndex(src, -1)
		tcpCalls += len(matches)
		for _, m := range matches {
			// Window around each match: the addr is built by
			// net.JoinHostPort(loopbackHost, ...) on the line above the
			// net.Listen call, so the loopback token sits within a few
			// hundred bytes. Generous bounds keep a gofmt reflow safe.
			start := m[0] - 400
			if start < 0 {
				start = 0
			}
			end := m[1] + 200
			if end > len(src) {
				end = len(src)
			}
			window := src[start:end]
			if strings.Contains(window, "loopbackHost") ||
				strings.Contains(window, `"127.0.0.1"`) {
				sawLoopbackNear = true
			}
		}
	}

	if tcpCalls != 1 {
		t.Errorf("internal/mcp: expected exactly one net.Listen(\"tcp\", ...) call, found %d", tcpCalls)
	}
	if !sawLoopbackNear {
		t.Errorf("internal/mcp: net.Listen(\"tcp\", ...) call is not fed by loopbackHost / \"127.0.0.1\"; loopback pin has drifted")
	}
	if unixCalls != 0 {
		t.Errorf("internal/mcp: found %d net.Listen(\"unix\", ...) call(s); expected zero — a unix listener would sidestep the loopback pin", unixCalls)
	}

	// cmd/recall/*.go non-test sources: no flag whose name is
	// bind / host / addr / address / interface. cobra flag
	// registrations in this codebase take three shapes, all of which
	// end in a `.<Kind>Var(&x, "flag-name", ...)` call:
	//   - on a `*pflag.FlagSet` receiver named `f` (query.go, annotate.go,
	//     serve.go): `f.StringVar(...)`, `f.IntVar(...)`, etc.
	//   - via `cmd.Flags().<Kind>Var(...)` (status.go, mcpstdio.go).
	//   - via `root.PersistentFlags().<Kind>Var(...)` (main.go).
	// The regex below matches the trailing `.<Kind>Var(` call in all
	// three: an `f.`, `.Flags().`, or `.PersistentFlags().` chain, then
	// the flag name — the first string literal argument — which we test
	// with a case-insensitive substring match. serve registers
	// --mcp-port here, so this scan covers the MCP command surface. Any
	// future maintainer who adds --bind-host has to delete this assertion
	// explicitly.
	cmdSources := readGoNonTestSources(t, "../../cmd/recall")
	flagNameRe := regexp.MustCompile(`(?:\bf\.|\.Flags\(\)\.|\.PersistentFlags\(\)\.)[A-Za-z0-9]*(?:Var|VarP|VarPF)\s*\([^)]*?"([a-zA-Z0-9_.\-]+)"`)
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
// /proc/net/tcp6, finds any listening (state 0A) entry on port,
// and asserts every such entry's local-address is loopback. If no
// listener is found at all, the test fails — that would mean the
// baseline dial passed but the kernel disagrees, which is a genuine
// bug worth surfacing rather than a skip.
func assertProcNetTCPLoopbackOnly(t *testing.T, port int) {
	t.Helper()
	portHex := fmt.Sprintf("%04X", port)
	entries := readProcNetTCPListeners(t, portHex)
	if len(entries) == 0 {
		t.Fatalf("no listening entry for port %d found in /proc/net/tcp*; kernel disagrees with dial", port)
	}
	for _, e := range entries {
		if !isLoopbackHexAddr(e.localAddr) {
			t.Errorf("/proc/net/tcp listener for port %d bound to non-loopback local_address %q",
				port, e.localAddr)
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

// readGoNonTestSources reads every *.go file in dir excluding _test.go
// files and returns a map of path → contents. A dir with zero matching
// files is a fatal error — the assertions above would silently pass on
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
