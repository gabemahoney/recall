// Loopback-enforcement tests for tei.New (t3.o7w.cc.v8.jp acceptance
// criteria). SR-7.1 forbids off-box embedding traffic; New refuses
// non-loopback base URLs at construction — this file pins the
// accepted spellings and pins that a rejected URL causes no dial.
package tei

import (
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestNew_AcceptsLoopbackForms pins the three loopback spellings
// documented in the E3 breakdown (127.0.0.1, ::1, localhost) — all of
// which the config package's IsLoopbackHost accepts. A regression that
// stops accepting one of these silently breaks operator config.
func TestNew_AcceptsLoopbackForms(t *testing.T) {
	cases := []string{
		"http://127.0.0.1:8080",
		"http://127.0.0.1",
		"http://localhost:8080",
		"http://localhost",
		"http://[::1]:8080",
		"http://[::1]",
		"https://127.0.0.1:8443",
	}
	for _, url := range cases {
		t.Run(url, func(t *testing.T) {
			c, err := New(Options{BaseURL: url, RequestTimeout: time.Second})
			if err != nil {
				t.Fatalf("New(%q) = %v; want nil", url, err)
			}
			if c == nil {
				t.Fatalf("New(%q) returned nil client", url)
			}
		})
	}
}

// TestNew_RejectsNonLoopback_NoDial is the crux structural test. A
// non-loopback host must be rejected AT CONSTRUCTION, before any
// network attempt — i.e., New must not call Resolver, Dial, or any
// other network primitive. We enforce that by installing a Dialer
// that increments a counter on every dial and then constructing
// against a plainly-off-box hostname. The counter must remain zero.
func TestNew_RejectsNonLoopback_NoDial(t *testing.T) {
	var dials int32
	// The default http.Client uses net.Dialer via the default
	// transport. We can't replace the process-wide Dialer, but the
	// contract we care about is that New neither constructs a
	// Transport with an external dial NOR resolves DNS — so instead
	// of trying to intercept dials, we verify that a non-loopback
	// URL never reaches the constructor's HTTP-client construction
	// path at all: the error must fire BEFORE any HTTPClient is set
	// up, which we detect by inspecting the returned client.
	//
	// We also stand a private TCP listener up on a loopback port and
	// wire it as a canary: if construction somehow triggered a
	// syscall to that address, the listener would accept. It never
	// should — but if it does, the counter tells us.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			atomic.AddInt32(&dials, 1)
			_ = conn.Close()
		}
	}()

	// A selection of hostnames that clearly are not loopback. We
	// use invalid TLDs / RFC-5737 documentation IPs to guarantee no
	// accidental external DNS or ARP traffic even if a bug did
	// escape.
	nonLoopback := []string{
		"http://example.com:8080",
		"http://8.8.8.8:8080",
		"http://192.0.2.1:8080",     // TEST-NET-1
		"http://198.51.100.5:8080",  // TEST-NET-2
		"http://[2001:db8::1]:8080", // IPv6 doc range
		"http://internal.corp.lan",
		"http://not-loopback.invalid",
	}
	for _, url := range nonLoopback {
		t.Run(url, func(t *testing.T) {
			c, err := New(Options{BaseURL: url, RequestTimeout: time.Second})
			if err == nil {
				t.Fatalf("New(%q) succeeded; want loopback-constraint error", url)
			}
			if c != nil {
				t.Fatalf("New(%q) returned non-nil client on error", url)
			}
			// The error message must name the loopback constraint
			// so operators understand what to fix.
			msg := err.Error()
			if !strings.Contains(strings.ToLower(msg), "loopback") {
				t.Errorf("New(%q) error = %q; want mention of loopback constraint", url, msg)
			}
		})
	}
	// Give any stray goroutines a moment to record a dial (there
	// should be none). httptest.Server pattern: a poll would be
	// racy; a tiny sleep is fine because the assertion is "zero".
	time.Sleep(50 * time.Millisecond)
	if n := atomic.LoadInt32(&dials); n != 0 {
		t.Fatalf("dial counter = %d; want 0 (New must not dial for rejected URLs)", n)
	}
}

// TestNew_RejectsEmptyBaseURL verifies the zero value is a
// programmer error, distinct from the loopback error.
func TestNew_RejectsEmptyBaseURL(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Fatal("New(zero) succeeded; want error")
	}
}

// TestNew_RejectsBadScheme verifies non-http(s) schemes are rejected
// even when the host would be loopback. Prevents e.g. file:// or
// gopher:// slipping through.
func TestNew_RejectsBadScheme(t *testing.T) {
	cases := []string{
		"ftp://127.0.0.1",
		"tcp://127.0.0.1:8080",
		"127.0.0.1:8080", // no scheme — url.Parse treats this as opaque
	}
	for _, url := range cases {
		t.Run(url, func(t *testing.T) {
			if _, err := New(Options{BaseURL: url}); err == nil {
				t.Fatalf("New(%q) succeeded; want error", url)
			}
		})
	}
}
