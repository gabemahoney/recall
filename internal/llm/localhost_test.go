//go:build integration

// Live-llama integration test. Excluded from the
// unit tier by the `integration` build tag: only runs when the caller
// opts in with `go test -tags integration ./internal/llm/...`.
//
// Uses the internal/config LLM endpoint resolver (flag > env > default)
// to locate a real llama-server sidecar, then exercises Health and one
// schema-constrained Complete round-trip. Failure messages name the
// endpoint AND the mismatched field so an operator sees "http://…:8081:
// health returned <status>" rather than a bare assertion diff.
//
// Mirrors internal/embed/tei/smoke_test.go's shape: env-var skip on
// missing endpoint, one-minute backstops, shape + finiteness assertions.
package llm

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// integrationEndpointEnvVar lets a maintainer point the integration
// suite at a scratch llama-server without perturbing production
// operator config. Falls through to config.ResolveLLMEndpoint's default
// (loopback:8081) when unset.
const integrationEndpointEnvVar = "RECALL_LLM_INTEGRATION_URL"

// TestIntegration_LiveLlama probes a running llama-server via
// Health + one schema-constrained Complete. Behind the `integration`
// build tag; the unit tier never sees it.
func TestIntegration_LiveLlama(t *testing.T) {
	// Prefer the integration-specific knob when set; otherwise use the
	// standard resolver (flag "" → env RECALL_LLM_ENDPOINT → default).
	// Both paths route through config.ResolveLLMEndpoint for a single
	// source of parse / scheme validation.
	if override := os.Getenv(integrationEndpointEnvVar); override != "" {
		t.Setenv(config.LLMEndpointEnvVar, override)
	}
	endpoint, err := config.ResolveLLMEndpoint("")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint: %v", err)
	}

	c, err := New(Options{BaseURL: endpoint, RequestTimeout: time.Minute})
	if err != nil {
		t.Fatalf("llm.New(%q): %v", endpoint, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := c.Health(ctx); err != nil {
		t.Fatalf("%s: Health: %v", endpoint, err)
	}

	// A minimal schema-constrained decision. Keep the prompt short and
	// the schema tight so the round-trip completes well inside the
	// 60s ceiling on a warm sidecar.
	schema := json.RawMessage(`{
		"type": "object",
		"properties": {
			"label": {"type": "string", "enum": ["yes", "no"]}
		},
		"required": ["label"]
	}`)
	var out struct {
		Label string `json:"label"`
	}
	temperature := float32(0.1)
	err = c.Complete(ctx, CompletionRequest{
		Prompt:      "Answer with JSON containing a label of yes or no. Question: is water wet?",
		Schema:      schema,
		MaxTokens:   32,
		Temperature: &temperature,
	}, &out)
	if err != nil {
		t.Fatalf("%s: Complete: %v", endpoint, err)
	}
	if out.Label != "yes" && out.Label != "no" {
		t.Fatalf("%s: label = %q, want yes or no (grammar constraint)", endpoint, out.Label)
	}
}
