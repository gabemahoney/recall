package main

// Tests: the HTTP client that carries a caller declaration to an MCP
// surface (mcpstdio.go: newPrincipalClient, principalRoundTripper,
// refuseRedirect), shared by the `recall mcp-stdio` bridge and the
// "MCP status, as admin" run of `recall secrets check-exposure`.
//
// Covered here:
//   - the header goes only to the configured upstream host:port: a request
//     to that host:port carries mcp.PrincipalHeader with exactly the
//     declared value, a request to another port or another host carries
//     none, and a round tripper whose host is empty never sets it; the
//     caller's request is never modified;
//   - newPrincipalClient refuses an endpoint with no host;
//   - no redirect is followed: a loopback server answering 302 to a second
//     loopback server hands the 302 back, the first server sees the
//     declaration and the second server receives no request at all;
//   - every fmt rendering of the round tripper is core.CallerPlaceholder.
//
// Every declared value is generated at run time (testkit.NewAdminSecret,
// the most sensitive value the client carries) and never printed; failure
// messages report counts and booleans only.
//
// Not here: the bridge's forwarding end to end and its refusal to follow
// a redirect (test/acceptance/mcp_stdio_test.go), and check-exposure's
// MCP runs against a redirecting port (secrets_test.go).

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// sentRequest is what a recordingTransport saw of one outgoing request.
type sentRequest struct {
	host      string
	principal []string
}

// recordingTransport is a base http.RoundTripper that records each
// request's URL host and mcp.PrincipalHeader values and answers 204
// without touching the network.
type recordingTransport struct {
	mu   sync.Mutex
	sent []sentRequest
}

// RoundTrip records req and answers 204.
func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.sent = append(r.sent, sentRequest{host: req.URL.Host, principal: req.Header.Values(mcp.PrincipalHeader)})
	r.mu.Unlock()
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: req}, nil
}

// last returns the most recent request recorded.
func (r *recordingTransport) last(t *testing.T) sentRequest {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sent) == 0 {
		t.Fatalf("no request reached the base transport")
	}
	return r.sent[len(r.sent)-1]
}

// loopbackAddr is 127.0.0.1:port.
func loopbackAddr(port int) string { return net.JoinHostPort(mcp.LoopbackHost, strconv.Itoa(port)) }

// TestPrincipalClient_HeaderOnlyToEndpointHost: a client built for the
// endpoint at 127.0.0.1:<port> adds the declaration to requests for
// exactly that host:port and to no other; the caller's request keeps no
// header.
func TestPrincipalClient_HeaderOnlyToEndpointHost(t *testing.T) {
	secret := testkit.NewAdminSecret(t)
	value := secret.Reveal()
	// Ports are never dialled (the base transport answers itself); they
	// are only distinct numbers.
	port := testkit.ReserveClosedPort(t)
	otherPort := port + 1
	endpoint := "http://" + loopbackAddr(port)

	cases := []struct {
		name       string
		url        string
		wantHeader bool
	}{
		{"the endpoint itself", endpoint, true},
		{"a path on the endpoint", endpoint + "/mcp?x=1", true},
		{"same host, another port", "http://" + loopbackAddr(otherPort) + "/", false},
		{"another host, same port", "http://" + net.JoinHostPort("localhost", strconv.Itoa(port)) + "/", false},
		{"another host name, no port", "http://example.invalid/", false},
		{"same host, no port", "http://" + mcp.LoopbackHost + "/", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := &recordingTransport{}
			client, err := newPrincipalClient(base, endpoint, &value)
			if err != nil {
				t.Fatalf("newPrincipalClient(%q): %v", endpoint, err)
			}
			req, err := http.NewRequest(http.MethodPost, tc.url, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			_ = resp.Body.Close()

			got := base.last(t)
			switch {
			case tc.wantHeader && (len(got.principal) != 1 || got.principal[0] != value):
				t.Errorf("request to %s carries %d %s value(s) (first equals the declaration: %v); want exactly the declaration once",
					got.host, len(got.principal), mcp.PrincipalHeader, len(got.principal) > 0 && got.principal[0] == value)
			case !tc.wantHeader && len(got.principal) != 0:
				t.Errorf("request to %s carries %s (%d value(s)); the endpoint is %s, so want none",
					got.host, mcp.PrincipalHeader, len(got.principal), loopbackAddr(port))
			}
			if n := len(req.Header.Values(mcp.PrincipalHeader)); n != 0 {
				t.Errorf("the caller's request was modified: it now carries %d %s value(s)", n, mcp.PrincipalHeader)
			}
		})
	}
}

// TestPrincipalClient_EmptyHostNeverSetsHeader: a round tripper with no
// host never adds the header, whatever the request's host.
func TestPrincipalClient_EmptyHostNeverSetsHeader(t *testing.T) {
	secret := testkit.NewAdminSecret(t)
	value := secret.Reveal()
	base := &recordingTransport{}
	rt := principalRoundTripper{base: base, host: "", value: &value}
	for _, u := range []string{
		"http://" + loopbackAddr(testkit.ReserveClosedPort(t)) + "/",
		"http://" + mcp.LoopbackHost + "/",
		"http://example.invalid/",
	} {
		req, err := http.NewRequest(http.MethodGet, u, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatalf("round trip: %v", err)
		}
		_ = resp.Body.Close()
		if got := base.last(t); len(got.principal) != 0 {
			t.Errorf("request to %s carries %s (%d value(s)); an empty host must never set it",
				got.host, mcp.PrincipalHeader, len(got.principal))
		}
	}
}

// TestPrincipalClient_HostlessEndpointRefused: an endpoint with no host
// gives an error and no client, never a client that silently sends the
// header nowhere; the error never holds the declaration.
func TestPrincipalClient_HostlessEndpointRefused(t *testing.T) {
	secret := testkit.NewAdminSecret(t)
	value := secret.Reveal()
	port := strconv.Itoa(testkit.ReserveClosedPort(t))
	for _, tc := range []struct{ name, endpoint string }{
		{"empty", ""},
		{"path only", "/mcp"},
		{"scheme with empty authority", "http:///mcp"},
		{"file URL", "file:///mcp"},
		{"host:port without scheme", "localhost:" + port},
		{"unparsable", "://" + loopbackAddr(testkit.ReserveClosedPort(t))},
	} {
		endpoint := tc.endpoint
		t.Run(tc.name, func(t *testing.T) {
			client, err := newPrincipalClient(&recordingTransport{}, endpoint, &value)
			if err == nil {
				t.Fatalf("newPrincipalClient(%q) gave a client and no error; want an error", endpoint)
			}
			if client != nil {
				t.Errorf("newPrincipalClient(%q) returned a client with its error", endpoint)
			}
			testkit.AssertNoSecrets(t, "newPrincipalClient error", []byte(err.Error()), secret)
		})
	}
}

// redirectRecord is what a loopback test server saw.
type redirectRecord struct {
	mu        sync.Mutex
	requests  int
	principal [][]string
}

// add records one request's header values.
func (r *redirectRecord) add(req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests++
	r.principal = append(r.principal, req.Header.Values(mcp.PrincipalHeader))
}

// snapshot returns the request count and each request's header values.
func (r *redirectRecord) snapshot() (int, [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests, append([][]string(nil), r.principal...)
}

// startRedirectPair starts two loopback servers: the second records every
// request and answers 200; the first records every request and answers
// 302 with Location on the second. Both close at test end.
func startRedirectPair(t *testing.T) (first, second *httptest.Server, firstSeen, secondSeen *redirectRecord) {
	t.Helper()
	firstSeen, secondSeen = &redirectRecord{}, &redirectRecord{}
	second = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondSeen.add(r)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(second.Close)
	target := second.URL + "/elsewhere"
	first = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		firstSeen.add(r)
		http.Redirect(w, r, target, http.StatusFound)
	}))
	t.Cleanup(first.Close)
	return first, second, firstSeen, secondSeen
}

// TestPrincipalClient_RedirectNotFollowed: a 302 from the endpoint is
// handed back as is. The endpoint received the declaration; the server
// the redirect points at receives no request.
func TestPrincipalClient_RedirectNotFollowed(t *testing.T) {
	secret := testkit.NewAdminSecret(t)
	value := secret.Reveal()
	first, second, firstSeen, secondSeen := startRedirectPair(t)
	if !strings.HasPrefix(first.URL, "http://"+mcp.LoopbackHost+":") || !strings.HasPrefix(second.URL, "http://"+mcp.LoopbackHost+":") {
		t.Fatalf("precondition: test servers not on %s: %s, %s", mcp.LoopbackHost, first.URL, second.URL)
	}

	client, err := newPrincipalClient(http.DefaultTransport, first.URL, &value)
	if err != nil {
		t.Fatalf("newPrincipalClient: %v", err)
	}
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
		req, err := http.NewRequest(method, first.URL+"/mcp", strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v (want the 302 handed back, no error)", method, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusFound {
			t.Errorf("%s: status %d, want %d handed back unfollowed", method, resp.StatusCode, http.StatusFound)
		}
		if loc := resp.Header.Get("Location"); !strings.HasPrefix(loc, second.URL) {
			t.Errorf("%s: Location %q, want the second server's URL", method, loc)
		}
	}

	n, seen := firstSeen.snapshot()
	if n != 3 {
		t.Errorf("the endpoint received %d request(s), want 3", n)
	}
	for i, p := range seen {
		if len(p) != 1 || p[0] != value {
			t.Errorf("endpoint request %d carries %d %s value(s) (first equals the declaration: %v); want the declaration once",
				i, len(p), mcp.PrincipalHeader, len(p) > 0 && p[0] == value)
		}
	}
	if n, _ := secondSeen.snapshot(); n != 0 {
		t.Errorf("the redirect target received %d request(s); want none (no redirect is followed)", n)
	}
}

// TestPrincipalClient_RenderingsArePlaceholder: no fmt rendering of the
// round tripper, or of a client holding it, shows the declaration.
func TestPrincipalClient_RenderingsArePlaceholder(t *testing.T) {
	secret := testkit.NewAdminSecret(t)
	value := secret.Reveal()
	rt := principalRoundTripper{base: &recordingTransport{}, host: loopbackAddr(testkit.ReserveClosedPort(t)), value: &value}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		got := fmt.Sprintf(verb, rt)
		if got != core.CallerPlaceholder {
			testkit.AssertNoSecrets(t, "round tripper "+verb, []byte(got), secret)
			// The rendering is not shown: it may hold the declaration
			// in an encoded form.
			t.Errorf("fmt %s of the round tripper is %d bytes, not %q", verb, len(got), core.CallerPlaceholder)
		}
	}
	client, err := newPrincipalClient(http.DefaultTransport, "http://"+rt.host, &value)
	if err != nil {
		t.Fatalf("newPrincipalClient: %v", err)
	}
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		testkit.AssertNoSecrets(t, "client "+verb, []byte(fmt.Sprintf(verb, client)), secret)
	}
}
