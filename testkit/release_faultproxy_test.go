package testkit

// Untagged unit tests for TCPFaultProxy. Uses an in-process
// httptest.Server as the upstream so the tests run under ordinary
// `go test ./...` — no release backends required.

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTCPFaultProxy_ForwardsWhenNotBlocking(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok-from-upstream")
	}))
	defer upstream.Close()

	p, err := StartTCPFaultProxy(t, upstream.URL)
	if err != nil {
		t.Fatalf("StartTCPFaultProxy: %v", err)
	}
	if p.Blocking() {
		t.Fatalf("proxy default is Blocking=true; want false")
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(p.URL() + "/probe")
	if err != nil {
		t.Fatalf("GET through proxy: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("proxy forward status = %d; want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "ok-from-upstream" {
		t.Fatalf("proxy forward body = %q; want %q", string(body), "ok-from-upstream")
	}
}

func TestTCPFaultProxy_BlocksWhenSet(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	p, err := StartTCPFaultProxy(t, upstream.URL)
	if err != nil {
		t.Fatalf("StartTCPFaultProxy: %v", err)
	}
	p.SetBlock(true)
	if !p.Blocking() {
		t.Fatalf("SetBlock(true) not observable via Blocking()")
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(p.URL() + "/probe")
	if err == nil {
		resp.Body.Close()
		t.Fatalf("proxy in Block mode returned nil error; want a transport error")
	}
	// Flip back and confirm recovery.
	p.SetBlock(false)
	resp2, err := client.Get(p.URL() + "/probe")
	if err != nil {
		t.Fatalf("after SetBlock(false): %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("after recovery: status %d; want 200", resp2.StatusCode)
	}
}

func TestTCPFaultProxy_RejectsNonHTTPUpstream(t *testing.T) {
	_, err := StartTCPFaultProxy(t, "tcp://example.com:1234")
	if err == nil {
		t.Fatalf("StartTCPFaultProxy accepted non-http upstream; want error")
	}
}
