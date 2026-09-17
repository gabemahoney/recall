package worker

// Tier-2 boundary resolver (E8; SR-3.1 tier-2, SR-3.2 background-only).
// The tier-1 heuristics in chunk.go partition a source+scope batch
// into confident spans plus a slice of UnresolvedBoundary values —
// pairs the heuristics deliberately refused to rule on. This file
// isolates the LLM-backed decision path the ChunkWorker calls to
// convert that slice into a split/no-split verdict per boundary.
//
// # Contract summary
//
//   - One resolver call per chunker job. Every unresolved boundary of
//     that job is batched into ONE llm.Complete round-trip. This keeps
//     per-drain LLM load bounded by the number of chunker jobs, not by
//     the number of boundaries; llama.cpp's schema-constrained decode
//     comfortably fits a handful of decisions in one shot.
//   - Stateless. Concurrent invocations from multiple worker
//     goroutines are safe because the resolver holds only immutable
//     configuration (the llm.Client, which is itself concurrency-safe
//     per its interface contract).
//   - No retry. Errors from llm.Client propagate untouched — the
//     caller (ChunkWorker.processRow) routes the containing pending_
//     chunk row to RetryPending, which is the queue-level retry
//     surface. A parse-loop here would double-count backoff and
//     defeat SR-9's promise that tier-2 latency cannot back-pressure
//     the tier-1 drain.
//   - Deterministic prompt assembly. All heuristic-ish choices
//     (window size around a boundary, max output tokens, temperature)
//     are internal constants. No operator knobs, no config surface —
//     the PM lock on chunker thresholds (t3.o7w.23.ca.93) applies to
//     tier-2 decision knobs too.
//   - Length invariant. len(verdicts) MUST equal len(boundaries).
//     A short/long response is a MalformedResponseError at the llm
//     layer (GBNF constrains the count via the schema's fixed
//     minItems/maxItems), but the resolver enforces it defensively so
//     a schema drift never yields a silent mis-alignment.
//
// # Prompt shape
//
// The prompt is a fixed system preamble + a numbered list of boundary
// contexts. Each boundary carries:
//
//   - a 1-based index the model echoes back in its verdict so the
//     alignment survives any reordering the model might try;
//   - the Left/Right items themselves plus the inter-message gap;
//   - each item rendered as "[ts] author: text" on one line, text
//     truncated to boundaryItemTextMax bytes so a single long paste
//     cannot blow the prompt budget.
//
// The model returns
//
//	{"decisions": [{"index": 1, "split": true}, ...]}
//
// with EXACTLY len(boundaries) entries. `split=true` means "yes, this
// is a real topic shift — keep the two sides in separate chunks";
// `split=false` means "no, treat this as one span — merge the spans
// adjacent to the boundary".

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/llm"
)

// BoundaryVerdict is one per-boundary decision returned from a
// Resolver call. The struct is deliberately trivial — a bool is
// enough for the split/no-split verdict and a value type keeps
// concurrency reasoning simple. Future signal fields (confidence,
// rationale) can be added additively without breaking the interface.
type BoundaryVerdict struct {
	// Split is true when the boundary is a real topic shift (keep the
	// two sides in separate chunks) and false when the boundary
	// should dissolve (merge the two adjacent spans into one chunk).
	Split bool
}

// Resolver is the tier-2 escalation seam the ChunkWorker consults for
// boundaries tier-1 could not confidently decide. The interface is
// tiny by design: one method, batched, sync. Tests substitute a
// deterministic stub against this interface without ever touching an
// HTTP client.
//
// Resolve MUST return a verdict for every boundary in the input, in
// the same order. Implementations MUST NOT retry — the queue owns
// retry policy — and MUST propagate the underlying error verbatim so
// the caller can errors.As on the llm.* typed errors.
//
// A nil or empty boundaries input is a legal call (the ChunkWorker
// short-circuits before invoking, but the interface tolerates it to
// keep the seam symmetric): Resolve returns (nil, nil) without any
// side effect.
type Resolver interface {
	Resolve(ctx context.Context, boundaries []UnresolvedBoundary) ([]BoundaryVerdict, error)
}

// LLMBoundaryResolver is the production Resolver. It renders a
// deterministic prompt over the unresolved boundaries and one call
// through llm.Client returns the batched verdicts.
type LLMBoundaryResolver struct {
	client llm.Client
}

// Compile-time assertion the concrete resolver satisfies the seam so
// interface drift fails at build time in this package rather than at
// the first caller.
var _ Resolver = (*LLMBoundaryResolver)(nil)

// NewLLMBoundaryResolver wraps an llm.Client as a Resolver. The
// client must be non-nil — a nil client is a programmer error the
// constructor refuses on the spot so a mis-wired ChunkWorker fails
// at Start rather than at first unresolved boundary.
func NewLLMBoundaryResolver(client llm.Client) (*LLMBoundaryResolver, error) {
	if client == nil {
		return nil, errors.New("worker.NewLLMBoundaryResolver: llm.Client is required")
	}
	return &LLMBoundaryResolver{client: client}, nil
}

// boundaryItemTextMax bounds the per-item rendered text in the
// prompt. 400 bytes fits a normal Slack/Discord message body plus a
// short quote and matches the log-truncation cap the llm package
// already uses for error diagnostics. A single item over this cap is
// tail-truncated with an ellipsis marker so the model still sees the
// prefix (where topic-defining content usually lives) rather than a
// mid-token cut.
const boundaryItemTextMax = 400

// boundaryMaxTokens caps the model's response budget. A verdict for
// one boundary is a ~20-byte JSON object; 32 boundaries in one job
// (the practical upper bound for a per-source+scope batch drained by
// one pending_chunk row) stay well under 4096 tokens with slack for
// GBNF's structural overhead. The GBNF grammar already terminates
// output at the schema's closing brace so this cap primarily bounds
// a runaway server rather than shaping normal output.
const boundaryMaxTokens = 4096

// boundaryTemperature pins the sampling temperature at zero so
// repeated invocations against the same prompt return the same
// verdict — the closest thing to a determinism guarantee GBNF-
// constrained decoding admits. Non-zero temperature is a research
// tool for the summariser, not for a decision the chunker will act
// on transactionally.
const boundaryTemperature float32 = 0

// Resolve batches every input boundary into ONE llm.Complete call and
// returns the parsed verdict slice in input order.
//
// See the file header for the prompt shape, the schema, and the
// length invariant. Returns nil, nil for an empty input so the caller
// need not pre-check.
func (r *LLMBoundaryResolver) Resolve(ctx context.Context, boundaries []UnresolvedBoundary) ([]BoundaryVerdict, error) {
	if len(boundaries) == 0 {
		return nil, nil
	}

	prompt := renderBoundaryPrompt(boundaries)
	schema := boundaryDecisionSchema(len(boundaries))

	// Response envelope. The GBNF grammar the server compiles from the
	// schema below forces exactly len(boundaries) entries in the
	// "decisions" array, each with an integer index and a boolean
	// split field. json.Unmarshal on the model's `content` string
	// populates this shape directly.
	var resp struct {
		Decisions []struct {
			Index int  `json:"index"`
			Split bool `json:"split"`
		} `json:"decisions"`
	}

	if err := r.client.Complete(ctx, llm.CompletionRequest{
		Prompt:      prompt,
		Schema:      schema,
		MaxTokens:   boundaryMaxTokens,
		Temperature: boundaryTemperature,
	}, &resp); err != nil {
		// Errors propagate untouched: llm typed errors (Unreachable /
		// BackendRejectedRequest / MalformedResponse) reach the
		// ChunkWorker caller and route the row to RetryPending. No
		// wrap here so errors.As on the llm.* pointer types works
		// without a nested-Is dance.
		return nil, err
	}

	// Length invariant. GBNF's minItems/maxItems should have forced
	// this already, but a schema drift or a future looser grammar
	// must not silently corrupt boundary alignment.
	if len(resp.Decisions) != len(boundaries) {
		return nil, fmt.Errorf(
			"worker.LLMBoundaryResolver: expected %d decisions, got %d",
			len(boundaries), len(resp.Decisions),
		)
	}

	// Sort by echoed index so the model is free to emit decisions in
	// any order (the schema does not force order). Index is 1-based
	// in the prompt because a leading zero-index feels off in prose;
	// convert on the fly.
	verdicts := make([]BoundaryVerdict, len(boundaries))
	seen := make([]bool, len(boundaries))
	sort.SliceStable(resp.Decisions, func(i, j int) bool {
		return resp.Decisions[i].Index < resp.Decisions[j].Index
	})
	for _, d := range resp.Decisions {
		if d.Index < 1 || d.Index > len(boundaries) {
			return nil, fmt.Errorf(
				"worker.LLMBoundaryResolver: decision index %d out of range [1,%d]",
				d.Index, len(boundaries),
			)
		}
		i := d.Index - 1
		if seen[i] {
			return nil, fmt.Errorf(
				"worker.LLMBoundaryResolver: duplicate decision for index %d", d.Index,
			)
		}
		seen[i] = true
		verdicts[i] = BoundaryVerdict{Split: d.Split}
	}
	// Every boundary must have received exactly one verdict — a
	// missing index that the model silently skipped is caught here
	// rather than treated as a default-split-or-merge.
	for i, ok := range seen {
		if !ok {
			return nil, fmt.Errorf(
				"worker.LLMBoundaryResolver: missing decision for index %d", i+1,
			)
		}
	}
	return verdicts, nil
}

// renderBoundaryPrompt builds the fully-rendered prompt string. The
// preamble is static (llama-server's cache_prompt=true reuses the KV
// cache across calls that share a prefix; keeping the preamble byte-
// stable maximises that reuse across a drain burst).
func renderBoundaryPrompt(boundaries []UnresolvedBoundary) string {
	var b strings.Builder
	b.WriteString(boundaryPromptPreamble)
	b.WriteString("\n\n")
	for i, u := range boundaries {
		fmt.Fprintf(&b, "Boundary %d (between item L and item R):\n", i+1)
		// Left side: Left item's timestamp gap to Right, then Left
		// and the surrounding context. Rendering Left after its
		// context lets the model read the pair in reading order.
		//
		// The context items are lifted from the boundary itself —
		// the caller (ChunkWorker) does not yet ship neighbouring
		// items; a future enhancement can widen the seam. For now
		// Left and Right alone are the anchor; downstream tests use
		// a stub Resolver so the exact context shape is decoupled
		// from wiring correctness.
		fmt.Fprintf(&b, "  Left (L):  %s\n", renderItemForPrompt(u.Left))
		gap := u.Right.Timestamp.Sub(u.Left.Timestamp)
		fmt.Fprintf(&b, "  Gap:       %s\n", gap.Round(time.Second))
		fmt.Fprintf(&b, "  Right (R): %s\n", renderItemForPrompt(u.Right))
		b.WriteString("\n")
	}
	b.WriteString(boundaryPromptTrailer)
	return b.String()
}

// boundaryPromptPreamble is the fixed system instruction. Written to
// prime the model's decision heuristic without leaking chunker
// jargon — "belong to the same conversation" is the concept the
// heuristics also encode, and matching the model's own natural sense
// of topic continuity keeps GBNF-constrained decoding well-behaved.
const boundaryPromptPreamble = `You are deciding chat-conversation boundaries.
For each numbered boundary below, decide whether the Left message and
the Right message belong to the SAME conversation topic (split=false)
or belong to DIFFERENT topics (split=true). Base the decision on the
message content, author identity, and the time gap between them.
Reply as a JSON object of the form:

  {"decisions": [{"index": <N>, "split": <bool>}, ...]}

with exactly one entry per boundary and the "index" field echoing the
boundary number you were given.`

// boundaryPromptTrailer nudges the model back to the schema after the
// data listing — llama-server's GBNF forces the schema, but a
// closing instruction line raises the model's own probability of
// emitting the correct shape on the first token, cutting decode time.
const boundaryPromptTrailer = `Return the decisions object now.`

// renderItemForPrompt formats a single item on one line: timestamp
// (RFC3339 to the second), author (or "unknown"), and text truncated
// to boundaryItemTextMax bytes. Deterministic: no locale-sensitive
// formatting, no map iteration, no randomness — so cache_prompt
// reuse and test snapshots both stay stable.
func renderItemForPrompt(it coretype.Item) string {
	author := it.Author
	if author == "" {
		author = "unknown"
	}
	text := strings.ReplaceAll(it.Text, "\n", " ")
	if len(text) > boundaryItemTextMax {
		// Byte-truncate then append an ellipsis marker. A rune-safe
		// truncate would be nicer but the model tolerates a mid-UTF8
		// cut and the log-truncation cap in the llm package uses the
		// same rough byte discipline; consistency wins over rune
		// purity here.
		text = text[:boundaryItemTextMax] + "..."
	}
	return fmt.Sprintf("[%s] %s: %s",
		it.Timestamp.UTC().Format(time.RFC3339), author, text)
}

// boundaryDecisionSchema returns a JSON Schema (as a Go value ready
// for encoding/json) that constrains the model's response to exactly
// one decision per boundary. `minItems == maxItems == n` locks the
// count; `additionalProperties: false` forbids extra fields the
// caller would silently drop. Ints on `index` and bool on `split`
// are exactly what the response struct's Unmarshal expects.
//
// Built per-call because n varies per invocation; there is no
// concurrency concern (each call gets its own map instance).
func boundaryDecisionSchema(n int) map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"decisions": map[string]any{
				"type":     "array",
				"minItems": n,
				"maxItems": n,
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"index": map[string]any{
							"type":    "integer",
							"minimum": 1,
							"maximum": n,
						},
						"split": map[string]any{"type": "boolean"},
					},
					"required":             []string{"index", "split"},
					"additionalProperties": false,
				},
			},
		},
		"required":             []string{"decisions"},
		"additionalProperties": false,
	}
}
