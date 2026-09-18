package testkit

// Release-tier fault-injection seam (Epic E16 / t3.o7w.yr.qt.3y).
//
// # Why a TCP proxy and not the fake sidecars
//
// testkit/faultsidecars.go's FakeTEIServer / FakeLlamaServer flip fault
// state on an httptest.Server — perfect for unit-tier tests where the
// backend is IN-PROCESS. At release tier the backend is a REAL binary
// (TEI + llama-server sidecars provisioned outside the test process)
// that the recall subprocess dials via RECALL_TEI_ENDPOINT /
// RECALL_LLM_ENDPOINT. Once the subprocess reads those env vars at
// boot, there is no in-process seam to flip: an SR-8 failure-matrix
// entry that needs "embedder down" for its assertion window has to
// break reachability of the real backend for the length of the window
// and restore it after.
//
// The precedent for this shape is availability.TailControl (E15 Task 3
// D5) — a testkit-side seam that intercepts a transport-layer boundary
// the production code owns. We do the analogous thing at the TCP layer:
// a tiny localhost forward proxy in front of each backend. The release
// harness points RECALL_TEI_ENDPOINT / RECALL_LLM_ENDPOINT at the
// proxy addresses; a fault-matrix entry flips the proxy to "block" mode
// (accepted TCP connections are closed immediately, no bytes forwarded),
// which the production tei.Client.Probe / llm.HTTPClient.Health treat
// exactly like a dead upstream — the same *core.BackendUnreachableError
// path SR-8's aggregator reads. When the window ends the entry flips
// the proxy back to forwarding and the resident process's next probe
// observes the backend up again.
//
// # Non-goals
//
// The proxy is INTENTIONALLY minimal — it does not parse HTTP, does
// not rewrite bodies, and does not simulate hang latency. Its one
// controllable behavior is accept-then-close vs. forward-verbatim. A
// future test that needs a hung-dependency fault (SR-9's 500ms budget)
// can add a Hang mode alongside Block without disturbing the accept
// path.

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
)

// TCPFaultProxy is a controllable loopback TCP forwarder. Callers
// dial URL(); the proxy either forwards to the configured upstream
// (Block=false, the default) or accepts-then-closes each connection
// so the client observes EOF/connection-refused-like errors (Block=true).
//
// TCPFaultProxy is safe for concurrent SetBlock calls from arbitrary
// goroutines: the block flag is an atomic bool checked on every
// accepted connection. When SetBlock transitions to true, ALL currently
// active forwarded connections are closed so keep-alive HTTP clients in
// the upstream-facing process cannot bypass the fault through a
// pre-existing connection.
type TCPFaultProxy struct {
	// upstreamAddr is the "host:port" the proxy forwards to when not
	// blocking. Populated from an http:// URL at Start time.
	upstreamAddr string

	listener net.Listener
	baseURL  string
	block    atomic.Bool

	// activeConns tracks all currently-forwarding connections so
	// SetBlock(true) can close them and force reconnects.
	activeConns map[net.Conn]struct{}
	activeMu    sync.Mutex

	closeOnce sync.Once
	wg        sync.WaitGroup
}

// StartTCPFaultProxy binds a fresh loopback listener, spawns the accept
// loop, and returns a proxy that forwards to upstreamURL by default.
// Registers a t.Cleanup that closes the listener and waits for the
// accept loop to exit.
//
// upstreamURL must be an http:// URL — the proxy forwards raw TCP but
// the release harness's endpoint env vars are HTTP URLs, so the caller's
// upstream is spelled the same way.
func StartTCPFaultProxy(tb testing.TB, upstreamURL string) (*TCPFaultProxy, error) {
	tb.Helper()
	u, err := url.Parse(upstreamURL)
	if err != nil {
		return nil, fmt.Errorf("StartTCPFaultProxy: parse upstream %q: %w", upstreamURL, err)
	}
	if u.Scheme != "http" {
		return nil, fmt.Errorf("StartTCPFaultProxy: upstream %q must be http (got scheme %q)", upstreamURL, u.Scheme)
	}
	host := u.Host
	if _, _, err := net.SplitHostPort(host); err != nil {
		// Default to port 80 if the URL omitted the port.
		host = net.JoinHostPort(host, "80")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("StartTCPFaultProxy: listen: %w", err)
	}
	p := &TCPFaultProxy{
		upstreamAddr: host,
		listener:     ln,
		baseURL:      fmt.Sprintf("http://%s", ln.Addr().String()),
		activeConns:  make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	tb.Cleanup(func() { _ = p.Close() })
	return p, nil
}

// URL is the loopback base URL callers point clients at (e.g. the
// value to set for RECALL_TEI_ENDPOINT / RECALL_LLM_ENDPOINT on the
// release subprocess).
func (p *TCPFaultProxy) URL() string { return p.baseURL }

// SetBlock flips the fault flag. When true, every new inbound
// connection is accepted and closed immediately — no bytes forwarded,
// AND all currently-active forwarded connections are closed so HTTP
// keep-alive clients in the upstream-facing process cannot bypass the
// fault through a pre-existing TCP connection. When false, connections
// are forwarded to the configured upstream. Idempotent.
func (p *TCPFaultProxy) SetBlock(v bool) {
	p.block.Store(v)
	if !v {
		return
	}
	// Close all active forwarded connections so the upstream process
	// (the recall serve subprocess) cannot reuse a keep-alive connection
	// to bypass the fault window.
	p.activeMu.Lock()
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	p.activeMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// Blocking reports the current fault-flag state. Useful for
// diagnostics and for a caller that wants to assert its
// t.Cleanup put the proxy back to forwarding.
func (p *TCPFaultProxy) Blocking() bool { return p.block.Load() }

// Close shuts down the listener and waits for the accept loop to
// exit. Idempotent; registered on t.Cleanup by StartTCPFaultProxy.
func (p *TCPFaultProxy) Close() error {
	var err error
	p.closeOnce.Do(func() {
		err = p.listener.Close()
		p.wg.Wait()
	})
	return err
}

func (p *TCPFaultProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// Non-terminal errors are rare on a loopback listener;
			// bail rather than spin.
			return
		}
		go p.handleConn(conn)
	}
}

func (p *TCPFaultProxy) handleConn(client net.Conn) {
	if p.block.Load() {
		// Fault window: accept-and-close so the client sees an
		// immediate EOF, mirroring the "backend down / TCP RST" shape
		// the production Probe paths handle as
		// *core.BackendUnreachableError.
		_ = client.Close()
		return
	}
	defer client.Close()
	upstream, err := net.Dial("tcp", p.upstreamAddr)
	if err != nil {
		// Upstream refused / unreachable: propagate by closing the
		// client so the caller sees the same shape as Block mode.
		return
	}
	defer upstream.Close()

	// Register the client connection so SetBlock(true) can close it.
	p.activeMu.Lock()
	p.activeConns[client] = struct{}{}
	p.activeMu.Unlock()
	defer func() {
		p.activeMu.Lock()
		delete(p.activeConns, client)
		p.activeMu.Unlock()
	}()

	// Bidirectional forward with a shared done channel so either
	// direction closing tears the pair down.
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, client)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, upstream)
		done <- struct{}{}
	}()
	<-done
}
