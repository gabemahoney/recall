package harness

// The LLM planner: turns a natural-language eval question into one
// `recall query` invocation. Two backends share one prompt and one
// output schema:
//
//   - Anthropic Messages API (plain net/http — the repo's go.mod is
//     deliberately untouched by the eval suite) when ANTHROPIC_API_KEY
//     is set.
//   - Local llama-server through internal/llm's schema-constrained
//     /completion client otherwise (RECALL_LLM_ENDPOINT or the default
//     loopback :8081).

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/llm"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// Plan is the planner's structured output — a direct projection of
// the recall query CLI flag surface. Channel and Author may hold
// either roster IDs (passed through verbatim by the executor) or
// workspace names/keys (resolved to IDs via the manifest by the
// executor seam).
type Plan struct {
	Mode      string `json:"mode"`
	Text      string `json:"text"`
	Channel   string `json:"channel,omitempty"`
	Author    string `json:"author,omitempty"`
	After     string `json:"after,omitempty"`
	Before    string `json:"before,omitempty"`
	K         int    `json:"k,omitempty"`
	Rationale string `json:"rationale,omitempty"`
}

// planSchema constrains the llama-server grammar and documents the
// contract for the Anthropic prompt.
var planSchema = json.RawMessage(`{
  "type": "object",
  "properties": {
    "mode":      {"type": "string", "enum": ["browse", "lexical", "semantic", "hybrid"]},
    "text":      {"type": "string"},
    "channel":   {"type": "string"},
    "author":    {"type": "string"},
    "after":     {"type": "string"},
    "before":    {"type": "string"},
    "k":         {"type": "integer", "minimum": 1, "maximum": 50},
    "rationale": {"type": "string"}
  },
  "required": ["mode", "text"]
}`)

// Planner turns a question into a Plan.
type Planner interface {
	PlanQuery(ctx context.Context, question string) (Plan, error)
	// Name identifies the backend for the report ("anthropic-api" /
	// "llama-server").
	Name() string
}

// NewPlanner picks the backend: "anthropic", "llama", or "auto"
// (ANTHROPIC_API_KEY present → anthropic, else llama-server).
func NewPlanner(kind string, m *corpusfmt.Manifest) (Planner, error) {
	system := plannerSystemPrompt(m)
	switch kind {
	case "anthropic":
		return newAnthropicPlanner(system)
	case "llama":
		return newLlamaPlanner(system)
	case "", "auto":
		if os.Getenv("ANTHROPIC_API_KEY") != "" {
			return newAnthropicPlanner(system)
		}
		return newLlamaPlanner(system)
	default:
		return nil, fmt.Errorf("harness: unknown planner %q (want anthropic, llama, auto)", kind)
	}
}

// plannerSystemPrompt renders the workspace context + tool contract.
// The "current date" is pinned to the corpus time-range end so
// relative phrasings ("last week", "this month") resolve against the
// corpus, not the wall clock.
func plannerSystemPrompt(m *corpusfmt.Manifest) string {
	var b strings.Builder
	b.WriteString(`You translate a natural-language question about a Slack workspace into ONE invocation of the "recall query" search tool. Respond with a single JSON object and nothing else.

Output schema:
{"mode": "browse|lexical|semantic|hybrid", "text": "<query text or empty>", "channel": "<channel name>", "author": "<user name>", "after": "<RFC3339>", "before": "<RFC3339>", "k": <1-50>, "rationale": "<one line>"}

Tool semantics:
- mode=browse: no text needed; returns matching items newest-first. Use for "most recent posts by X" style questions (set author/channel filters and a small k).
- mode=lexical: exact-token FTS/BM25 match. Best when the question pivots on a literal string: error messages, exact names, rare proper nouns. Put the pivotal tokens in text.
- mode=semantic: meaning-based vector search. Best for topical/paraphrase questions.
- mode=hybrid: fusion of lexical+semantic. Good default for topical questions that also contain distinctive tokens.
- channel: restrict to one channel (omit for cross-channel questions).
- author: restrict to one user's messages (use the user name below; the bot is "recall-bot").
- after/before: inclusive RFC3339 time bounds. Only set them when the question is explicitly about a time window.
- k: how many results to return (default 8, max 50). Size it to the likely answer: a whole conversation needs 15-30, a single latest post needs 1-3.

Notes:
- Filters are ANDed with the search.
- Omit keys you do not need (empty text only with mode=browse).
- Threads are stored as individual messages; retrieving a conversation means retrieving its messages.

`)
	fmt.Fprintf(&b, "Workspace: %s. Corpus time range: %s to %s. Treat TODAY as %s.\n\nChannels:\n",
		m.Workspace,
		m.TimeRange.Start.Format("2006-01-02"), m.TimeRange.End.Format("2006-01-02"),
		m.TimeRange.End.Format("2006-01-02"))
	for _, c := range m.Channels {
		if c.Kind != "channel" {
			continue // DMs are not ingested; do not offer them to the planner
		}
		fmt.Fprintf(&b, "- #%s: %s\n", c.Name, c.About)
	}
	b.WriteString("\nUsers:\n")
	for _, u := range m.Users {
		fmt.Fprintf(&b, "- %s: %s\n", u.Name, u.Persona)
	}
	return b.String()
}

// extractJSON pulls the first top-level {...} object out of an LLM
// text reply (tolerates code fences and prose around it).
func extractJSON(s string) (string, error) {
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start < 0 || end <= start {
		return "", fmt.Errorf("harness: no JSON object in planner reply: %.200s", s)
	}
	return s[start : end+1], nil
}

// --- llama-server backend -------------------------------------------------

type llamaPlanner struct {
	client *llm.HTTPClient
	system string
}

func newLlamaPlanner(system string) (*llamaPlanner, error) {
	endpoint, err := config.ResolveLLMEndpoint("")
	if err != nil {
		return nil, fmt.Errorf("harness: resolve llama-server endpoint: %w", err)
	}
	c, err := llm.New(llm.Options{BaseURL: endpoint})
	if err != nil {
		return nil, err
	}
	return &llamaPlanner{client: c, system: system}, nil
}

func (p *llamaPlanner) Name() string { return "llama-server" }

func (p *llamaPlanner) PlanQuery(ctx context.Context, question string) (Plan, error) {
	var plan Plan
	req := llm.CompletionRequest{
		Prompt:      p.system + "\nQuestion: " + question + "\nJSON:",
		Schema:      planSchema,
		MaxTokens:   512,
		Temperature: 0.1,
	}
	if err := p.client.Complete(ctx, req, &plan); err != nil {
		return Plan{}, fmt.Errorf("harness: llama planner: %w", err)
	}
	return plan, nil
}
