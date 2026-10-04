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

// EmbedderEnvVar selects which embedding backend the CLI wires into
// core query construction (SR-5.1 semantic dispatch). Values:
//
//   - "tei"  (default; also selected by unset/empty) — loopback TEI
//     client from TEIEndpointEnvVar. Production path.
//   - "fake" — deterministic concept-basis fake from
//     internal/embed/fake, loaded with the concept table at
//     FakeConceptTablePathEnvVar. Unit-tier CLI seam (SR-10.2); a
//     production operator selecting this without also supplying a
//     concept-table path gets a loud construction error, not a
//     silent fall-through.
//
// Kept next to TEIEndpointEnvVar so the two knobs stay documented
// together — the operator surface for semantic backend selection is
// this file.
const EmbedderEnvVar = "RECALL_EMBEDDER"

// FakeConceptTablePathEnvVar is the path to a JSON keyword-map file
// consumed by the fake embedder when EmbedderEnvVar=fake.
//
// File shape: `{"concept-a": ["kw1", "kw2"], "concept-b": [...]}` —
// the same map fake.NewConceptTable takes. testkit's
// WriteFakeConceptTableJSON writes its canonical concept table to a
// temp file in that shape so CLI e2e tests (t3.o7w.cc.6t.k5) drive
// the fake without cmd/recall ever importing testkit.
const FakeConceptTablePathEnvVar = "RECALL_FAKE_CONCEPT_TABLE"

// Embedder tier names accepted by EmbedderEnvVar. Kept as constants so
// the CLI and any future selector code agree on the spelling.
const (
	EmbedderTierTEI  = "tei"
	EmbedderTierFake = "fake"
)

// DefaultTEIEndpoint is the assumed loopback URL when neither flag
// nor env var is set. Port 8080 is recall's embedder port
// (DefaultEmbedderPort, SR-3.5), not TEI's own default (3000); the
// operator overrides via flag or env var when their instance uses a
// different port, and the supervisor sets the env var for the serve it
// runs from embedder.port. The value is loopback by construction so the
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
