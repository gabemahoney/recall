package config

import (
	"strings"
	"testing"
)

// clearLLMEnv scrubs the env var that influences ResolveLLMEndpoint so
// each test starts from a known base regardless of the caller's env.
func clearLLMEnv(t *testing.T) {
	t.Helper()
	t.Setenv(LLMEndpointEnvVar, "")
}

func TestResolveLLMEndpoint_FlagWinsOverEnvAndDefault(t *testing.T) {
	clearLLMEnv(t)
	t.Setenv(LLMEndpointEnvVar, "http://127.0.0.1:9000")

	got, err := ResolveLLMEndpoint("http://127.0.0.1:7000")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint: %v", err)
	}
	if got != "http://127.0.0.1:7000" {
		t.Fatalf("flag precedence: got %q, want flag value", got)
	}
}

func TestResolveLLMEndpoint_EnvWinsOverDefault(t *testing.T) {
	clearLLMEnv(t)
	t.Setenv(LLMEndpointEnvVar, "http://127.0.0.1:9000")

	got, err := ResolveLLMEndpoint("")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint: %v", err)
	}
	if got != "http://127.0.0.1:9000" {
		t.Fatalf("env precedence: got %q, want env value", got)
	}
}

func TestResolveLLMEndpoint_DefaultWhenUnset(t *testing.T) {
	clearLLMEnv(t)

	got, err := ResolveLLMEndpoint("")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint: %v", err)
	}
	if got != DefaultLLMEndpoint {
		t.Fatalf("default: got %q, want %q", got, DefaultLLMEndpoint)
	}
}

func TestResolveLLMEndpoint_RejectsBadScheme(t *testing.T) {
	clearLLMEnv(t)

	_, err := ResolveLLMEndpoint("ftp://127.0.0.1:8081")
	if err == nil {
		t.Fatal("expected error for ftp scheme")
	}
	if !strings.Contains(err.Error(), "scheme") {
		t.Errorf("error should mention scheme, got: %v", err)
	}
	// Source label surfaces so operators know WHICH knob was wrong.
	if !strings.Contains(err.Error(), "flag") {
		t.Errorf("error should name the source (flag), got: %v", err)
	}
}

func TestResolveLLMEndpoint_RejectsUnparseable(t *testing.T) {
	clearLLMEnv(t)

	// A control character in a URL trips url.Parse.
	_, err := ResolveLLMEndpoint("http://\x7f/")
	if err == nil {
		t.Fatal("expected parse error")
	}
}

func TestResolveLLMEndpoint_RejectsMissingHost(t *testing.T) {
	clearLLMEnv(t)

	_, err := ResolveLLMEndpoint("http://")
	if err == nil {
		t.Fatal("expected missing-host error")
	}
	if !strings.Contains(err.Error(), "host") {
		t.Errorf("error should mention host, got: %v", err)
	}
}

// TestResolveLLMEndpoint_SourceLabelInEnvError verifies the env-var
// source is named when the env-provided value fails validation — so
// operators know to unset RECALL_LLM_ENDPOINT vs. fix a flag.
func TestResolveLLMEndpoint_SourceLabelInEnvError(t *testing.T) {
	clearLLMEnv(t)
	t.Setenv(LLMEndpointEnvVar, "gopher://127.0.0.1")

	_, err := ResolveLLMEndpoint("")
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), LLMEndpointEnvVar) {
		t.Errorf("error should mention env var name %q, got: %v", LLMEndpointEnvVar, err)
	}
}

// TestResolveLLMEndpoint_LoopbackNotEnforcedHere pins the split of
// responsibilities: config validates URL well-formedness only; the
// loopback constraint lives in llm.New. A non-loopback URL resolves
// cleanly at this layer.
func TestResolveLLMEndpoint_LoopbackNotEnforcedHere(t *testing.T) {
	clearLLMEnv(t)

	got, err := ResolveLLMEndpoint("http://example.com:8081")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint should not enforce loopback (llm.New does): %v", err)
	}
	if got != "http://example.com:8081" {
		t.Fatalf("got %q", got)
	}
}

// TestDefaultLLMEndpoint_IsLoopback documents the invariant that the
// package default must satisfy llm.New's loopback check without
// operator action — regressing this would break the happy path.
func TestDefaultLLMEndpoint_IsLoopback(t *testing.T) {
	// Parse the default and assert IsLoopbackHost accepts it. Kept as
	// a test rather than a compile-time constant so a future default
	// change is caught immediately.
	if !strings.HasPrefix(DefaultLLMEndpoint, "http://") {
		t.Fatalf("DefaultLLMEndpoint %q is not http", DefaultLLMEndpoint)
	}
	host := strings.TrimPrefix(DefaultLLMEndpoint, "http://")
	if !IsLoopbackHost(host) {
		t.Fatalf("DefaultLLMEndpoint host %q is not loopback", host)
	}
}
