package config

import (
	"fmt"
	"net/url"
	"os"
)

// LLMEndpointEnvVar is the environment variable consulted after the
// flag when resolving the llama-server sidecar base URL. One
// documented connection knob for the LLM tier (SR-3.2): the operator
// points the recall service at their local llama-server; nothing
// in-repo defaults to a remote host because the sidecar is on-box
// by design.
//
// This is the SINGLE knob for LLM connectivity. The tier's decision
// heuristics (temperature choice, boundary-window sizing, token
// budgets) are locked to internal constants per PM directive — they
// are not operator-facing configuration.
const LLMEndpointEnvVar = "RECALL_LLM_ENDPOINT"

// DefaultLLMEndpoint is the assumed loopback URL when neither flag
// nor env var is set. llama-server's canonical local port in this
// deployment is 8081 (TEI takes 8080; keeping the two on adjacent
// ports keeps operator memory happy without a collision). The
// operator overrides via flag or env var when their instance uses a
// different port. The value is loopback by construction so the LLM
// client constructor's loopback check passes without operator
// action in the happy path.
const DefaultLLMEndpoint = "http://127.0.0.1:8081"

// ResolveLLMEndpoint returns the llama-server base URL, applying
// the standard precedence: flag > RECALL_LLM_ENDPOINT env var >
// default. The returned string is validated to be a syntactically
// well-formed http/https URL; loopback enforcement is left to the
// LLM client constructor (that check is a structural property of
// the client package — one file owns it, mirroring the TEI split).
func ResolveLLMEndpoint(flagVal string) (string, error) {
	raw, source := pickLLMEndpoint(flagVal)
	if raw == "" {
		return "", fmt.Errorf("LLM endpoint: no value from %s and no default", source)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("LLM endpoint %q (from %s): parse: %w", raw, source, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("LLM endpoint %q (from %s): scheme must be http or https, got %q",
			raw, source, u.Scheme)
	}
	if u.Host == "" {
		return "", fmt.Errorf("LLM endpoint %q (from %s): missing host", raw, source)
	}
	return raw, nil
}

// pickLLMEndpoint implements the precedence rule.
func pickLLMEndpoint(flagVal string) (raw, source string) {
	if flagVal != "" {
		return flagVal, "--llm-endpoint flag"
	}
	if env := os.Getenv(LLMEndpointEnvVar); env != "" {
		return env, LLMEndpointEnvVar + " env var"
	}
	return DefaultLLMEndpoint, "default"
}
