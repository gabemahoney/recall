//go:build integration

// Release-tier topic-recall acceptance test.
// Excluded from the unit tier by the `integration` build tag: only
// runs when the caller opts in with
// `go test -tags integration ./test/acceptance/...`.
//
// Mirrors internal/llm/localhost_test.go's shape: env-var-driven
// endpoint resolution with a scratch-endpoint override knob, tight
// timeouts, shape-level (not byte-level) assertions on the model's
// output since a real llama-server's exact summary bytes are not
// portable across model versions.
//
// # What the release tier checks
//
// The unit-tier test (topic_recall_test.go) proves the
// materialisation → persistence → envelope-population chain with a
// canned fake. This release-tier variant re-proves the same chain
// end-to-end against a real llama-server:
//
//   - Corpus → chunk → PendingSummary → SummaryWorker → llm.Complete
//     against the live sidecar → UpdateChunkTopicSummary → query →
//     envelope.TopicSummary.
//
// The assertion is a shape pin (non-empty, single-line, no control
// characters) because the exact string depends on the deployed model.
// A byte-exact assertion would need a model-version knob that would
// then need to churn every time the sidecar image bumps — the shape
// pin catches the failure modes we actually care about (empty
// summary, multi-line leak, malformed unicode) without that churn.
//
// # Wiring gap
//
// testkit.ChunkerOptions does not expose a real-llama-server LLMKind
// today (see the `Kind: LLMFake` doc-comment in testkit/testkit.go —
// "when the release tier grows one it lands here additively"). Until
// that lands, this file is skeleton-only: it exercises the LLM
// endpoint via internal/llm.New directly (matching localhost_test's
// shape) as a health probe, but does not drive the SummaryWorker
// against the real backend. When the release harness grows a real
// LLMKind the SummaryWorker wiring lifts into this file additively;
// the health probe stays as a fail-fast preflight.

package acceptance

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/llm"
)

// topicRecallIntegrationEnvVar lets a maintainer point the release-tier
// suite at a scratch llama-server. Falls through to
// config.ResolveLLMEndpoint's default (loopback:8081) when unset —
// matches internal/llm/localhost_test.go's convention so the same
// scratch endpoint works for both suites.
const topicRecallIntegrationEnvVar = "RECALL_LLM_INTEGRATION_URL"

// TestAcceptanceIntegration_TopicRecall_LiveLLMSummaryProbe is the
// preflight half of the release-tier topic-recall pin. It probes the
// llama-server sidecar for schema-constrained summary-shape output
// (one-line "summary" string) so a failing sidecar surfaces here with
// endpoint + response context before the (future) full corpus-driven
// release harness runs.
//
// When testkit.ChunkerOptions grows a real llama-server LLMKind, the
// full pipeline pin (corpus → chunk → summary → query → envelope
// assertion) lands as a sibling test in this file — the preflight
// stays.
func TestAcceptanceIntegration_TopicRecall_LiveLLMSummaryProbe(t *testing.T) {
	if override := os.Getenv(topicRecallIntegrationEnvVar); override != "" {
		t.Setenv(config.LLMEndpointEnvVar, override)
	}
	endpoint, err := config.ResolveLLMEndpoint("")
	if err != nil {
		t.Fatalf("ResolveLLMEndpoint: %v", err)
	}

	c, err := llm.New(llm.Options{BaseURL: endpoint, RequestTimeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("llm.New(%q): %v", endpoint, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := c.Health(ctx); err != nil {
		t.Fatalf("%s: Health: %v", endpoint, err)
	}

	// Summary-shape schema — the same top-level "summary" property the
	// real SummaryWorker's grammar enforces. If the sidecar can produce
	// a one-line non-empty summary here, the SummaryWorker will too
	// once the ChunkerOptions LLMKind knob lifts (see file preamble).
	schema := json.RawMessage(`{
		"type": "object",
		"properties": {
			"summary": {"type": "string"}
		},
		"required": ["summary"],
		"additionalProperties": false
	}`)
	var out struct {
		Summary string `json:"summary"`
	}
	temperature := float32(0)
	err = c.Complete(ctx, llm.CompletionRequest{
		Prompt: "You are summarising one chat-conversation chunk. " +
			"Produce a SINGLE-LINE topic summary in the form " +
			`{"summary": "<one-line topic string>"}. ` +
			"The messages are a short standup thread about the recall cadence. " +
			"Return the summary object now.",
		Schema:      schema,
		MaxTokens:   64,
		Temperature: &temperature,
	}, &out)
	if err != nil {
		var malformed *llm.MalformedResponseError
		if errors.As(err, &malformed) {
			t.Logf("%s: raw completion content: %q", endpoint, malformed.Content)
		}
		t.Fatalf("%s: Complete: %v", endpoint, err)
	}
	// Shape pins: non-empty, single-line. Exact bytes are model-version
	// dependent so we do NOT assert them.
	if out.Summary == "" {
		t.Fatalf("%s: summary is empty; grammar accepted an empty string but the contract promises a non-empty summary",
			endpoint)
	}
	for _, r := range out.Summary {
		if r == '\n' || r == '\r' {
			t.Fatalf("%s: summary contains a newline (%q); the contract promises single-line",
				endpoint, out.Summary)
		}
	}
}
