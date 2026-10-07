package config

// The connector base-URL override (SR-18.1, SR-15.3): the one way a
// served instance is pointed at a fake source in a test.
//
// A connector that reads a web API (today the slack kind) calls its
// production URL unless ConnectorBaseURLEnvVar is set. recall serve
// reads the variable once at start (ResolveConnectorBaseURL) and
// refuses to start unless the value is a loopback http URL, so a set
// variable can only ever reach a process on the same host. The
// supervisor's serve environment allowlist never passes it, so a
// supervised serve always calls the production URL; testkit strips it
// from inherited test environments and sets it only when a test hands
// serve a fake. The connector and runner packages never read it.

import (
	"errors"
	"net"
	"net/url"
	"os"
)

// ConnectorBaseURLEnvVar names the base-URL override of the connectors'
// web APIs. Unset or empty means the production URLs. It is a test
// seam: never set in production.
const ConnectorBaseURLEnvVar = "RECALL_CONNECTOR_BASE_URL"

// ErrConnectorBaseURLNotLoopback is serve's refusal when
// ConnectorBaseURLEnvVar holds anything but a loopback http URL. Its
// text names the variable and never echoes the value.
var ErrConnectorBaseURLNotLoopback = errors.New(ConnectorBaseURLEnvVar +
	" must be unset or a loopback http URL such as http://127.0.0.1:<port>/api/ " +
	"(it is a test seam, never set in production); unset it and start again")

// CheckLoopbackHTTPURL reports whether raw is a loopback http URL: the
// http scheme, a host that is a loopback IP literal (127.0.0.0/8 or
// ::1; a name such as localhost is refused, since it resolves through
// the host's configuration), an optional port and path, and no user
// information, query or fragment. It returns
// ErrConnectorBaseURLNotLoopback otherwise. Pure.
func CheckLoopbackHTTPURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return ErrConnectorBaseURLNotLoopback
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil || !ip.IsLoopback() {
		return ErrConnectorBaseURLNotLoopback
	}
	return nil
}

// ResolveConnectorBaseURL reads ConnectorBaseURLEnvVar: "" when it is
// unset or empty (the production URLs), the value when it is a loopback
// http URL (CheckLoopbackHTTPURL), and ErrConnectorBaseURLNotLoopback
// otherwise. recall serve calls it once at start and refuses to start
// on the error.
func ResolveConnectorBaseURL() (string, error) {
	raw := os.Getenv(ConnectorBaseURLEnvVar)
	if raw == "" {
		return "", nil
	}
	if err := CheckLoopbackHTTPURL(raw); err != nil {
		return "", err
	}
	return raw, nil
}
