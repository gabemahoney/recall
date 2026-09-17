package harness

// Anthropic Messages API planner backend over plain net/http.
//
// Why not anthropic-sdk-go: the eval suite is committed as a single
// new subdirectory with zero go.mod churn (the module's dependency
// set is owned by the runtime epics). The Messages API surface this
// needs — one POST, one text block back — does not justify a
// dependency. Base URL and model are env-overridable so tests drive
// this against an httptest server.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

const (
	anthropicDefaultBaseURL = "https://api.anthropic.com"
	anthropicDefaultModel   = "claude-sonnet-4-6"
	anthropicVersion        = "2023-06-01"
)

type anthropicPlanner struct {
	baseURL string
	model   string
	apiKey  string
	system  string
	hc      *http.Client
}

func newAnthropicPlanner(system string) (*anthropicPlanner, error) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		return nil, fmt.Errorf("harness: anthropic planner requires ANTHROPIC_API_KEY")
	}
	base := os.Getenv("ANTHROPIC_BASE_URL")
	if base == "" {
		base = anthropicDefaultBaseURL
	}
	model := os.Getenv("ANTHROPIC_MODEL")
	if model == "" {
		model = anthropicDefaultModel
	}
	return &anthropicPlanner{
		baseURL: base,
		model:   model,
		apiKey:  key,
		system:  system,
		hc:      &http.Client{Timeout: 60 * time.Second},
	}, nil
}

func (p *anthropicPlanner) Name() string { return "anthropic-api" }

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system"`
	Messages  []anthropicMessage `json:"messages"`
}

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (p *anthropicPlanner) PlanQuery(ctx context.Context, question string) (Plan, error) {
	body, err := json.Marshal(anthropicRequest{
		Model:     p.model,
		MaxTokens: 1024,
		System:    p.system,
		Messages:  []anthropicMessage{{Role: "user", Content: "Question: " + question}},
	})
	if err != nil {
		return Plan{}, fmt.Errorf("harness: marshal anthropic request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/v1/messages", bytes.NewReader(body))
	if err != nil {
		return Plan{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", p.apiKey)
	req.Header.Set("anthropic-version", anthropicVersion)

	resp, err := p.hc.Do(req)
	if err != nil {
		return Plan{}, fmt.Errorf("harness: anthropic request: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Plan{}, fmt.Errorf("harness: read anthropic response: %w", err)
	}

	var ar anthropicResponse
	if err := json.Unmarshal(raw, &ar); err != nil {
		return Plan{}, fmt.Errorf("harness: decode anthropic response (HTTP %d): %w", resp.StatusCode, err)
	}
	if resp.StatusCode != http.StatusOK {
		msg := string(raw)
		if ar.Error != nil {
			msg = ar.Error.Type + ": " + ar.Error.Message
		}
		return Plan{}, fmt.Errorf("harness: anthropic HTTP %d: %.300s", resp.StatusCode, msg)
	}

	var text string
	for _, c := range ar.Content {
		if c.Type == "text" {
			text += c.Text
		}
	}
	obj, err := extractJSON(text)
	if err != nil {
		return Plan{}, err
	}
	var plan Plan
	if err := json.Unmarshal([]byte(obj), &plan); err != nil {
		return Plan{}, fmt.Errorf("harness: planner emitted invalid plan JSON: %w (raw: %.300s)", err, obj)
	}
	return plan, nil
}
