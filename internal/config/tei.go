package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
)

// TEIEndpointEnvVar is the environment variable consulted after the
// flag when resolving the TEI (text-embeddings-inference) base URL.
// One documented knob per SR-4.1: the operator points the recall
// service at their local TEI instance; nothing in-repo defaults to a
// remote host because SR-7.1 forbids off-box embedding traffic.
const TEIEndpointEnvVar = "RECALL_TEI_ENDPOINT"

// DefaultTEIEndpoint is the assumed loopback URL when neither flag
// nor env var is set. TEI's upstream default port is 8080; the
// operator overrides via flag or env var when their instance uses a
// different port. The value is loopback by construction so the
// client constructor's loopback check passes without operator
// action in the happy path.
const DefaultTEIEndpoint = "http://127.0.0.1:8080"

// ResolveTEIEndpoint returns the TEI base URL, applying the standard
// precedence: flag > RECALL_TEI_ENDPOINT env var > default. The
// returned string is validated to be a syntactically well-formed
// http/https URL; loopback enforcement is left to the TEI client
// constructor (that check is a structural property of the client
// package per SR-7.1's grep-audit posture — one file owns it).
func ResolveTEIEndpoint(flagVal string) (string, error) {
	raw, source := pickTEIEndpoint(flagVal)
	if raw == "" {
		return "", fmt.Errorf("TEI endpoint: no value from %s and no default", source)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("TEI endpoint %q (from %s): parse: %w", raw, source, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("TEI endpoint %q (from %s): scheme must be http or https, got %q",
			raw, source, u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("TEI endpoint %q (from %s): missing host", raw, source)
	}
	return raw, nil
}

// pickTEIEndpoint implements the precedence rule.
func pickTEIEndpoint(flagVal string) (raw, source string) {
	if flagVal != "" {
		return flagVal, "--tei-endpoint flag"
	}
	if env := os.Getenv(TEIEndpointEnvVar); env != "" {
		return env, TEIEndpointEnvVar + " env var"
	}
	return DefaultTEIEndpoint, "default"
}

// IsLoopbackHost reports whether host (a URL host, possibly with a
// port) refers to the loopback interface. Accepts the three loopback
// spellings enumerated in the E3 breakdown: "127.0.0.1", "::1",
// "localhost". Kept in the config package so the TEI client and any
// future E15 pre-validation share a single answer.
func IsLoopbackHost(host string) bool {
	// url.URL.Host may include a port; split defensively (SplitHostPort
	// fails on a bare hostname without a port).
	h := host
	if strings.Contains(host, ":") {
		if hostOnly, _, err := net.SplitHostPort(host); err == nil {
			h = hostOnly
		} else if ip := net.ParseIP(host); ip != nil {
			// bracket-less "::1" would have hit the SplitHostPort
			// error path; try direct IP parse.
			h = ip.String()
		}
	}
	h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}
