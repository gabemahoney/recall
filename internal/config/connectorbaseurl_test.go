package config_test

// Tests: the connector base-URL override (SR-18.1, SR-15.3) —
// CheckLoopbackHTTPURL's accepted and refused URLs, and
// ResolveConnectorBaseURL over the variable unset, empty, loopback and
// not loopback. Every refusal is ErrConnectorBaseURLNotLoopback, whose
// text names the variable and never echoes the value.
//
// Not covered here: serve refusing to start on the error, the
// supervisor never passing the variable, and testkit's stripping and
// setting of it (internal/serve, internal/supervise and the harness
// tests).

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// documentedConnectorBaseURLEnvVar is the documented override variable.
const documentedConnectorBaseURLEnvVar = "RECALL_CONNECTOR_BASE_URL"

// assertNotLoopbackRefusal fails t unless err is the not-loopback
// refusal naming the variable and not echoing raw.
func assertNotLoopbackRefusal(t *testing.T, err error, raw string) {
	t.Helper()
	if !errors.Is(err, config.ErrConnectorBaseURLNotLoopback) {
		t.Fatalf("error = %v, want ErrConnectorBaseURLNotLoopback", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, documentedConnectorBaseURLEnvVar) {
		t.Errorf("error %q does not name %s", msg, documentedConnectorBaseURLEnvVar)
	}
	if raw != "" && strings.Contains(msg, raw) {
		t.Errorf("error %q echoes the value %q", msg, raw)
	}
}

func TestCheckLoopbackHTTPURL(t *testing.T) {
	cases := []struct {
		name   string
		raw    string
		wantOK bool
	}{
		{name: "IPv4 loopback with port and path", raw: "http://127.0.0.1:41000/api/", wantOK: true},
		{name: "IPv4 loopback, no port, no path", raw: "http://127.0.0.1", wantOK: true},
		{name: "another address in 127.0.0.0/8", raw: "http://127.31.0.9:8/api/", wantOK: true},
		{name: "IPv6 loopback", raw: "http://[::1]:41000/api/", wantOK: true},

		{name: "empty", raw: ""},
		{name: "https scheme", raw: "https://127.0.0.1:41000/api/"},
		{name: "another scheme", raw: "ftp://127.0.0.1/api/"},
		{name: "no scheme", raw: "127.0.0.1:41000/api/"},
		{name: "opaque form", raw: "http:127.0.0.1/api/"},
		{name: "localhost name", raw: "http://localhost:41000/api/"},
		{name: "name that starts like a loopback address", raw: "http://127.0.0.1.example.invalid/api/"},
		{name: "short IPv4 form", raw: "http://127.1/api/"},
		{name: "private address", raw: "http://10.0.0.1/api/"},
		{name: "unspecified IPv4 address", raw: "http://0.0.0.0:41000/api/"},
		{name: "unspecified IPv6 address", raw: "http://[::]:41000/api/"},
		{name: "public name", raw: "http://example.invalid/api/"},
		{name: "user information", raw: "http://user:pass@127.0.0.1:41000/api/"},
		{name: "query", raw: "http://127.0.0.1:41000/api/?q=1"},
		{name: "fragment", raw: "http://127.0.0.1:41000/api/#f"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := config.CheckLoopbackHTTPURL(tc.raw)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("CheckLoopbackHTTPURL(%q) = %v, want nil", tc.raw, err)
				}
				return
			}
			assertNotLoopbackRefusal(t, err, tc.raw)
		})
	}
}

// TestResolveConnectorBaseURL sets the process environment, so it is
// not parallel.
func TestResolveConnectorBaseURL(t *testing.T) {
	if config.ConnectorBaseURLEnvVar != documentedConnectorBaseURLEnvVar {
		t.Fatalf("ConnectorBaseURLEnvVar = %q, want %q", config.ConnectorBaseURLEnvVar, documentedConnectorBaseURLEnvVar)
	}
	const loopback = "http://127.0.0.1:41000/api/"
	const remote = "http://example.invalid/api/"
	cases := []struct {
		name    string
		unset   bool
		value   string
		want    string
		refused bool
	}{
		{name: "unset means the production URLs", unset: true},
		{name: "empty means the production URLs", value: ""},
		{name: "a loopback http URL is returned as set", value: loopback, want: loopback},
		{name: "anything else is refused", value: remote, refused: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(documentedConnectorBaseURLEnvVar, tc.value)
			if tc.unset {
				if err := os.Unsetenv(documentedConnectorBaseURLEnvVar); err != nil {
					t.Fatalf("unset %s: %v", documentedConnectorBaseURLEnvVar, err)
				}
			}
			got, err := config.ResolveConnectorBaseURL()
			if tc.refused {
				assertNotLoopbackRefusal(t, err, tc.value)
				if got != "" {
					t.Errorf("ResolveConnectorBaseURL = %q with the refusal, want empty", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveConnectorBaseURL: %v", err)
			}
			if got != tc.want {
				t.Errorf("ResolveConnectorBaseURL = %q, want %q", got, tc.want)
			}
		})
	}
}
