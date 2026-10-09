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
//   - Small batches. Resolve batches the boundaries it is given into
//     ONE llm.Complete round-trip; llama.cpp's schema-constrained
//     decode comfortably fits a handful of decisions in one shot. The
//     ChunkWorker gives it a job's unresolved boundaries in order, at
//     most boundaryBatchMax per call and at most boundaryBatchBytes of
//     rendered items (ChunkWorker.resolveUnresolved), so that every
//     request finishes inside the llm client's timeout on a CPU-only
//     chunker, whatever the text. A rejected call (a prompt over
//     the chunker's context, a truncated or malformed response) is
//     not repeated: the ChunkWorker halves its batch and resolves each
//     half in its own call (ChunkWorker.resolveBoundaries), because
//     the same call would be rejected again.
//   - Stateless. Concurrent invocations from multiple worker
//     goroutines are safe because the resolver holds only immutable
//     configuration (the llm.Client, which is itself concurrency-safe
//     per its interface contract).
//   - No retry. Errors from llm.Client propagate untouched — the
//     caller (ChunkWorker.processRow) halves the batch on a rejection
//     and otherwise routes the containing pending_chunk row to
//     retry, the queue-level retry surface. A parse-loop here would
//     double-count backoff and defeat SR-9's promise that tier-2
//     latency cannot back-pressure the tier-1 drain.
//   - Deterministic prompt assembly. All heuristic-ish choices
//     (window size around a boundary, max output tokens, temperature)
//     are internal constants. No operator knobs, no config surface —
//     the PM lock on chunker thresholds (t3.o7w.23.ca.93) applies to
//     tier-2 decision knobs too.
//   - Length invariant. len(verdicts) MUST equal len(boundaries).
//     A short/long response is a MalformedResponseError at the llm
//     layer (GBNF constrains the count via the schema's fixed
//     minItems/maxItems), but the resolver enforces it defensively so
//     a schema drift never yields a silent mis-alignment. A violation
//     wraps errVerdictMismatch, which the chunker treats as a
//     rejection.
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
// the same order. Implementations MUST NOT retry — the caller owns
// retry policy — and MUST propagate the underlying error verbatim so
// the caller can errors.As on the llm.* typed errors: the ChunkWorker
// halves the batch on a rejection (isRejection) and retries the row
// on any other error. The ChunkWorker may also re-send a request that
// was answered before, as its health probe (retry.go), so the same
// input must get the same kind of outcome.
//
// A nil or empty boundaries input is a legal call (the ChunkWorker
// short-circuits before invoking, but the interface tolerates it to
// keep the seam symmetric): Resolve returns (nil, nil) without any
// side effect.
type Resolver interface {
	Resolve(ctx context.Context, boundaries []UnresolvedBoundary) ([]BoundaryVerdict, error)
}

// errVerdictMismatch marks a Resolver response that does not give
// exactly one verdict per boundary: the wrong count, or an index out
// of range, repeated or missing. At temperature zero the same request
// gets the same response, so the chunker treats it as a rejection
// (isRejection) rather than retrying the row forever.
var errVerdictMismatch = errors.New("resolver verdicts do not match the boundaries")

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

// boundaryBatchMax and boundaryBatchBytes bound one Resolver call of the
// ChunkWorker, which resolves a job's unresolved boundaries in order, each
// call taking the next ones while they fit both bounds, and always at
// least one (boundaryBatchLen, ChunkWorker.resolveUnresolved). A request
// must finish inside the llm client's timeout (llm.DefaultRequestTimeout,
// 90 s): one that does not fails like an outage, never a rejection the
// worker can work around, so a request too slow for the chunker would be
// sent again by every later attempt, each waiting out the timeout, and
// its conversation's rows would never complete. The documented chunker
// is a CPU-only llama-server with one slot, measured at ~34 prompt
// tokens/s uncached and ~20 output tokens/s. Its tokenizer (Qwen2.5)
// takes ~0.4 tokens a byte of prose, but makes every digit a token, so
// IDs, hashes and log lines approach 1 token a byte (measured: 0.93 for
// random digits, 0.82 for hex):
//
//   - A boundary's two items render (renderItemForPrompt) in at most ~880
//     bytes: boundaryItemTextMax of text each, with a timestamp and an
//     author. Its labels and gap add ~35 tokens, and every request ~120
//     tokens of preamble and trailer, prefix-cached between consecutive
//     requests. Four boundaries of digits take ~3,600 prompt tokens,
//     ~105 s, so a count alone does not bound the time.
//   - boundaryBatchBytes caps the rendered items of one call. It leaves a
//     call ~60 s of uncached prompt at worst, ~2,040 tokens at 1 token a
//     byte: less ~140 tokens of labels for four boundaries and ~120 of
//     preamble, ~1,800 bytes. Such a call then takes at most ~2,060
//     prompt tokens, ~61 s, and boundaryMaxTokens(4) = 160 output tokens,
//     ~8 s: ~69 s, inside the 90 s. Two boundaries of the largest size
//     (~1,750 bytes) still share a call, and one alone takes at most
//     ~35 s. Only an author name of hundreds of bytes makes a boundary
//     exceed the cap on its own; it still gets a call of its own, so the
//     job advances.
//   - boundaryBatchMax caps the count, which bounds the response, at four:
//     ordinary chat still fits four boundaries a call, the byte cap
//     allowing rendered items of ~225 bytes on average, a message of
//     ~190 bytes with its timestamp and author. The b.pg9 drain run's
//     generated messages render ~315 bytes a boundary, ~180 tokens with
//     the labels: four take ~1,260 bytes, ~730 prompt tokens and, with
//     the answer, ~25 s.
//   - That leaves room in the 90 s for waiting behind one summary
//     request, which shares the slot (at most ~1,200 prompt and 256
//     output tokens, ~50 s), unless both are near their maximum. A
//     request that times out even so costs little: the conversation's
//     next attempt reuses the verdicts already given
//     (ChunkWorker.carried). And every prompt stays far below any usable
//     context size.
//   - Small calls cost little: a job sends the same prompt tokens in
//     total, plus per call the uncached part of the preamble and ~10
//     tokens of JSON envelope.
//
// A job of n boundaries of ordinary chat takes about n/4 calls in
// sequence: ~150 boundaries, ~38 calls, about 15 minutes on that chunker.
// Text near 1 token a byte takes up to n/2 calls and about five times as
// long, the same prompt tokens it would take in calls of any size.
const (
	boundaryBatchMax   = 4
	boundaryBatchBytes = 1800
)

// boundaryItemBytes is the size of b's two items in the prompt
// (renderItemForPrompt), which boundaryBatchBytes caps per call.
func boundaryItemBytes(b UnresolvedBoundary) int {
	return len(renderItemForPrompt(b.Left)) + len(renderItemForPrompt(b.Right))
}

// boundaryBatchLen is how many of bs, from the first, the ChunkWorker's
// next Resolver call takes: as many as fit both boundaryBatchMax and
// boundaryBatchBytes, and at least one when bs is not empty, however
// large it renders, so the job always advances.
func boundaryBatchLen(bs []UnresolvedBoundary) int {
	n, size := 0, 0
	for n < len(bs) && n < boundaryBatchMax {
		size += boundaryItemBytes(bs[n])
		if n > 0 && size > boundaryBatchBytes {
			break
		}
		n++
	}
	return n
}

// boundaryVerdictTokens and boundaryEnvelopeTokens size the model's
// response budget (boundaryMaxTokens). A verdict such as
// {"index": 3, "split": false} is ~12 tokens and the {"decisions": [...]}
// envelope ~10; the budget leaves room for GBNF's optional whitespace.
const (
	boundaryVerdictTokens  = 32
	boundaryEnvelopeTokens = 32
)

// boundaryMaxTokens caps the model's response for a request of n
// boundaries. The GBNF grammar already ends the output at the schema's
// closing brace, so the cap bounds a runaway decode rather than shaping
// a normal one, and it grows with n so that it does so quickly: 160
// tokens for boundaryBatchMax boundaries, ~8 s on the CPU chunker. A
// response cut at the cap is a malformed response, a rejection the
// ChunkWorker works around, never a timeout it can only retry.
func boundaryMaxTokens(n int) int {
	return boundaryEnvelopeTokens + n*boundaryVerdictTokens
}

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
		MaxTokens:   boundaryMaxTokens(len(boundaries)),
		Temperature: boundaryTemperature,
	}, &resp); err != nil {
		// Errors propagate untouched: llm typed errors (Unreachable /
		// BackendRejectedRequest / MalformedResponse) reach the
		// ChunkWorker caller, which halves the batch on a rejection
		// and otherwise retries the row. No wrap here so errors.As on
		// the llm.* pointer types works without a nested-Is dance.
		return nil, err
	}

	// Length invariant. GBNF's minItems/maxItems should have forced
	// this already, but a schema drift or a future looser grammar
	// must not silently corrupt boundary alignment.
	if len(resp.Decisions) != len(boundaries) {
		return nil, fmt.Errorf(
			"worker.LLMBoundaryResolver: expected %d decisions, got %d: %w",
			len(boundaries), len(resp.Decisions), errVerdictMismatch,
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
				"worker.LLMBoundaryResolver: decision index %d out of range [1,%d]: %w",
				d.Index, len(boundaries), errVerdictMismatch,
			)
		}
		i := d.Index - 1
		if seen[i] {
			return nil, fmt.Errorf(
				"worker.LLMBoundaryResolver: duplicate decision for index %d: %w",
				d.Index, errVerdictMismatch,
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
				"worker.LLMBoundaryResolver: missing decision for index %d: %w",
				i+1, errVerdictMismatch,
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
