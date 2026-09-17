// Package fake is the deterministic llm.Client used at the unit test
// tier (SR-10.2). It is NOT a mock or an HTTP transport — it never
// touches the network. Given a CompletionRequest it inspects the
// request's schema (and/or prompt) to pick a canned response mode and
// synthesises schema-conformant JSON bytes that unmarshal directly
// into the caller's dst.
//
// Design (mirrors internal/embed/fake — Option-pattern constructor,
// heavy why-comments, no map-iteration in the hot path):
//
//   - One narrow contract: llm.Client. The production HTTPClient and
//     this fake are drop-in replacements behind that interface, so
//     tier-2 code (LLMBoundaryResolver in internal/worker/boundary.go)
//     and E8-Task-3's summary generator can be exercised end-to-end
//     with zero HTTP and zero GPU.
//
//   - Mode dispatch is schema-shape-driven. The Client sniffs the
//     request's JSON Schema for known property names — a top-level
//     "decisions" property means "boundary batch verdicts", a
//     top-level "summary" property means "topic summary". This keeps
//     callers (LLMBoundaryResolver, and E8-Task-3's summary
//     generator) unchanged: they build their own schema, hand it to
//     Complete, and the fake picks the right canned shape without
//     any extra plumbing. When schema-sniffing is ambiguous a hint
//     via WithForceMode lets a test pin the mode explicitly.
//
//   - Determinism is a first-class contract. Verdicts default to a
//     pure function of boundary index (all-split); summaries default
//     to a pure function of prompt bytes (a byte-stable prefix of the
//     prompt's normalised token stream). Callers who need a specific
//     shape supply canned overrides via With* options — those
//     overrides themselves must be deterministic (the fake does not
//     police that, but every helper this package exposes is pure).
//
//   - Failure-injection is explicit. WithHealthError, WithCompleteError,
//     and WithMalformedResponse let negative tests exercise the
//     Client's typed-error contracts without ever standing up a real
//     backend. The default (zero options) is the happy path.
//
// # Why schema-sniffing rather than a dedicated mode enum on the
// # request
//
// The llm.Client contract is what production callers hold. Adding a
// "which fake mode?" field would either leak into the production
// interface (an SR-3.2 violation — the interface is a transport, not
// a policy engine) or force the fake to grow a parallel constructor
// per call site (churn). Sniffing the schema — which the caller
// already built to describe the response shape — is a natural
// dispatch axis: the schema is the request's answer to "what shape do
// you expect back?", so tying the fake's shape to it means one
// dispatch source of truth. The mechanism is documented (this file's
// header), tests can force a mode explicitly for edge cases, and the
// production HTTPClient is unaffected.
package fake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/gabemahoney/recall/internal/llm"
)

// Mode is the response shape the fake produces for a Complete call.
// The zero value ModeUnknown means "sniff from the schema"; explicit
// modes are useful for tests that pin the mode via WithForceMode.
type Mode int

const (
	// ModeUnknown means "infer from the request's schema shape". This
	// is the default; the fake's dispatcher inspects the marshalled
	// schema for known property names.
	ModeUnknown Mode = iota

	// ModeBoundary produces boundary decisions in the shape
	// LLMBoundaryResolver expects:
	//   {"decisions": [{"index": <1..N>, "split": <bool>}, ...]}
	// with exactly one decision per boundary in the prompt.
	ModeBoundary

	// ModeSummary produces a single-line topic summary in the shape
	// E8-Task-3's SummaryWorker will consume:
	//   {"summary": "<deterministic one-line string>"}
	// The exact string is derived from the prompt so identical input
	// yields identical output across runs and goroutines.
	ModeSummary
)

// Client is the deterministic fake llm.Client. Safe for concurrent
// use — the only mutable state (recorded call log) is guarded by an
// internal mutex; the canned responders read only immutable config.
type Client struct {
	// healthErr is what Health returns. Nil = healthy (the default).
	healthErr error

	// completeErr, when non-nil, is returned from every Complete
	// call BEFORE any schema sniffing. Set via WithCompleteError to
	// simulate transport / backend failures.
	completeErr error

	// malformed, when true, forces Complete to return a
	// *llm.MalformedResponseError. Distinct from completeErr so the
	// no-retry contract can be exercised without picking a specific
	// underlying error string.
	malformed bool

	// forceMode overrides schema sniffing when non-Zero. Useful for
	// tests whose prompt/schema shape does not match either canned
	// mode (rare — the two production modes are boundary decisions
	// and topic summaries, both covered by sniffing).
	forceMode Mode

	// boundaryDecider computes the Split verdict for a given 1-based
	// boundary index. Defaults to "always split" — a pure function
	// that matches testkit.RecordingResolver's zero-value semantics
	// (E7 drop-the-boundary equivalence).
	boundaryDecider func(index int) bool

	// summaryFunc computes the summary string for a given prompt.
	// Defaults to defaultSummary, which extracts the first N
	// lowercase word tokens from the prompt joined with hyphens —
	// deterministic, purely a function of the input bytes.
	summaryFunc func(prompt string) string

	// recorded holds every Complete request the fake has seen, in
	// call order. Test code that needs to assert on what the LLM
	// path was invoked with reads this via Recorded().
	mu       sync.Mutex
	recorded []RecordedCall
}

// RecordedCall captures one Complete invocation. Exposed so tests
// asserting on prompt shape or dispatched mode can peek at the fake's
// history without threading extra hooks through the callers.
type RecordedCall struct {
	// Mode is the dispatched mode (post schema-sniff / force).
	Mode Mode
	// Prompt is the fully-rendered prompt string the caller passed.
	Prompt string
	// SchemaJSON is the schema marshalled to canonical JSON bytes.
	// Stored as a string for cheap equality in tests.
	SchemaJSON string
}

// Compile-time proof the fake satisfies llm.Client so an interface
// drift on Client fails compilation here, not at the first caller.
var _ llm.Client = (*Client)(nil)

// Option configures New. Kept small; new axes append here without
// churning existing callers (mirrors internal/embed/fake.Option).
type Option func(*Client)

// WithHealthError makes Health return err. A common negative-test
// choice is a *llm.UnreachableError so a startup gate exercises the
// exact typed-error path production would surface.
//
// Passing nil restores the healthy default (useful for table-driven
// tests that toggle health per row on a reused client).
func WithHealthError(err error) Option {
	return func(c *Client) { c.healthErr = err }
}

// WithCompleteError makes every subsequent Complete call return err
// verbatim before any schema dispatch. Callers pass a typed
// llm.*Error to exercise a specific error path (unreachable / rejected
// / malformed) end-to-end.
func WithCompleteError(err error) Option {
	return func(c *Client) { c.completeErr = err }
}

// WithMalformedResponse makes Complete return a
// *llm.MalformedResponseError describing an "unmarshal content into
// dst" failure. Preferred over WithCompleteError when the test only
// cares that the no-retry contract triggers, not the exact error
// string.
func WithMalformedResponse() Option {
	return func(c *Client) { c.malformed = true }
}

// WithForceMode pins the response mode, bypassing schema sniffing.
// Useful when a test constructs a schema whose shape does not match
// either canned mode (or wants to prove the fake's fall-back path).
func WithForceMode(m Mode) Option {
	return func(c *Client) { c.forceMode = m }
}

// WithBoundaryDecider replaces the default all-split decider with a
// pure function of the 1-based boundary index. The function MUST be
// deterministic — the fake does not memoise, but repeated calls with
// the same index MUST return the same verdict for the fake's
// determinism guarantee to hold.
func WithBoundaryDecider(fn func(index int) bool) Option {
	return func(c *Client) { c.boundaryDecider = fn }
}

// WithBoundaryVerdicts pins a fixed verdict slice keyed by 1-based
// boundary index. Sugar over WithBoundaryDecider for the common case
// of a test that says "boundary 1 splits, boundary 2 merges, ...".
// An index outside the slice defaults to Split=true (all-split fall-
// back) so a mis-sized slice fails loudly at the assertion stage
// rather than silently defaulting to merge.
func WithBoundaryVerdicts(verdicts []bool) Option {
	// Copy so callers can safely mutate their slice after wiring.
	pinned := make([]bool, len(verdicts))
	copy(pinned, verdicts)
	return func(c *Client) {
		c.boundaryDecider = func(index int) bool {
			i := index - 1
			if i < 0 || i >= len(pinned) {
				return true
			}
			return pinned[i]
		}
	}
}

// WithSummaryFunc replaces the default prompt-derived summary with a
// pure function of the prompt string. The function MUST be
// deterministic — same prompt in, same string out — for the fake's
// contract to hold.
func WithSummaryFunc(fn func(prompt string) string) Option {
	return func(c *Client) { c.summaryFunc = fn }
}

// New constructs a fake Client with the supplied options applied in
// order. Zero options is the happy-path default: Health returns nil,
// Complete dispatches on schema shape, boundary mode returns all-
// split, summary mode returns defaultSummary(prompt).
func New(opts ...Option) *Client {
	c := &Client{
		boundaryDecider: alwaysSplit,
		summaryFunc:     defaultSummary,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Health returns whatever WithHealthError installed (nil by default).
// Respects ctx cancellation like the production HTTPClient so a test
// that cancels its context sees the same behaviour it would in
// production — a Context error, not the injected health error.
func (c *Client) Health(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.healthErr
}

// Complete performs the fake's dispatch and unmarshals a canned
// schema-conformant JSON payload into dst.
//
// The dispatch order is:
//
//  1. Context cancellation → ctx.Err().
//  2. Sanity checks (non-empty prompt, non-nil schema, non-nil dst)
//     matching the HTTPClient's contract so callers hit identical
//     preconditions whichever backend is wired.
//  3. Injected error (WithCompleteError) → returned verbatim.
//  4. Injected malformed (WithMalformedResponse) → typed
//     *llm.MalformedResponseError.
//  5. Mode dispatch (WithForceMode > schema sniff) → canned bytes.
func (c *Client) Complete(ctx context.Context, r llm.CompletionRequest, dst any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Prompt == "" {
		return errors.New("llm/fake.Client.Complete: Prompt must be non-empty")
	}
	if r.Schema == nil {
		return errors.New("llm/fake.Client.Complete: Schema must be non-nil")
	}
	if dst == nil {
		return errors.New("llm/fake.Client.Complete: dst must be non-nil")
	}

	schemaJSON, err := marshalSchema(r.Schema)
	if err != nil {
		return fmt.Errorf("llm/fake.Client.Complete: marshal schema: %w", err)
	}

	mode := c.forceMode
	if mode == ModeUnknown {
		mode = sniffMode(schemaJSON)
	}

	c.mu.Lock()
	c.recorded = append(c.recorded, RecordedCall{
		Mode:       mode,
		Prompt:     r.Prompt,
		SchemaJSON: string(schemaJSON),
	})
	c.mu.Unlock()

	if c.completeErr != nil {
		return c.completeErr
	}
	if c.malformed {
		// Return the exact typed error the HTTPClient would surface
		// on a schema violation so no-retry tests can errors.As on
		// the pointer type without caring about the message.
		return &llm.MalformedResponseError{
			Op:      "complete",
			Reason:  "unmarshal content into dst",
			Content: `{"unexpected":"shape"}`,
			Err:     errors.New("fake malformed response (injected)"),
		}
	}

	var content []byte
	switch mode {
	case ModeBoundary:
		content, err = c.renderBoundaryContent(schemaJSON)
	case ModeSummary:
		content, err = c.renderSummaryContent(r.Prompt)
	default:
		return fmt.Errorf(
			"llm/fake.Client.Complete: could not dispatch mode for schema; "+
				"pin explicitly with WithForceMode. schema snippet: %s",
			truncate(string(schemaJSON), 200),
		)
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(content, dst); err != nil {
		// A failure here means the caller's dst type disagrees with
		// the canned shape — surface it as MalformedResponseError to
		// match the HTTPClient's contract so tests see identical
		// wrap chains against either backend.
		return &llm.MalformedResponseError{
			Op:      "complete",
			Reason:  "unmarshal content into dst",
			Content: truncate(string(content), 400),
			Err:     err,
		}
	}
	return nil
}

// Recorded returns a snapshot of every Complete call the fake has
// seen. Copy semantics — mutating the returned slice does not affect
// the fake's internal log.
func (c *Client) Recorded() []RecordedCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]RecordedCall, len(c.recorded))
	copy(out, c.recorded)
	return out
}

// Reset clears the recorded call log so a single Client can be
// reused across sub-cases in a table-driven test.
func (c *Client) Reset() {
	c.mu.Lock()
	c.recorded = c.recorded[:0]
	c.mu.Unlock()
}

// --- Mode dispatch ------------------------------------------------------

// marshalSchema serialises r.Schema to canonical JSON bytes. Mirrors
// the HTTPClient's handling: json.RawMessage / []byte pass through,
// anything else is json.Marshal'd. Doing it here keeps sniffMode a
// pure function of bytes so it can be unit-tested in isolation.
func marshalSchema(schema any) ([]byte, error) {
	switch s := schema.(type) {
	case json.RawMessage:
		if len(s) == 0 {
			return nil, errors.New("Schema RawMessage is empty")
		}
		return []byte(s), nil
	case []byte:
		if len(s) == 0 {
			return nil, errors.New("Schema []byte is empty")
		}
		return s, nil
	default:
		return json.Marshal(schema)
	}
}

// sniffMode picks the response mode from the schema's top-level
// property names. The two production modes have distinct signatures:
// boundary decisions carry a "decisions" property whose items have
// "index" and "split"; summary carries a "summary" property with a
// string value. Anything else falls back to ModeUnknown which forces
// callers to WithForceMode.
//
// The check is deliberately structural (walk the parsed JSON) rather
// than a substring match on the raw bytes — a comment or a field
// value containing the word "decisions" must not accidentally
// dispatch to boundary mode.
func sniffMode(schemaJSON []byte) Mode {
	var v map[string]any
	if err := json.Unmarshal(schemaJSON, &v); err != nil {
		return ModeUnknown
	}
	props, _ := v["properties"].(map[string]any)
	if props == nil {
		return ModeUnknown
	}
	if _, ok := props["decisions"]; ok {
		return ModeBoundary
	}
	if _, ok := props["summary"]; ok {
		return ModeSummary
	}
	return ModeUnknown
}

// --- Boundary mode ------------------------------------------------------

// renderBoundaryContent produces the JSON string
//
//	{"decisions":[{"index":1,"split":<bool>}, ...]}
//
// with exactly N entries where N is the schema's minItems==maxItems
// on the "decisions" array (boundaryDecisionSchema in worker/boundary
// .go sets both). We read N from the schema rather than a heuristic
// on the prompt because the schema is the authoritative shape the
// caller committed to — if a future prompt format changes, the fake
// still tracks the wire contract.
func (c *Client) renderBoundaryContent(schemaJSON []byte) ([]byte, error) {
	n, err := boundaryCountFromSchema(schemaJSON)
	if err != nil {
		return nil, fmt.Errorf("llm/fake: boundary schema: %w", err)
	}
	// A zero-count request is legal only via the resolver's short-
	// circuit; if we're here it means the caller built a zero-slot
	// schema on purpose, so honour it with an empty decisions array.
	type decision struct {
		Index int  `json:"index"`
		Split bool `json:"split"`
	}
	decisions := make([]decision, n)
	for i := 0; i < n; i++ {
		idx := i + 1
		decisions[i] = decision{Index: idx, Split: c.boundaryDecider(idx)}
	}
	return json.Marshal(struct {
		Decisions []decision `json:"decisions"`
	}{Decisions: decisions})
}

// boundaryCountFromSchema pulls minItems out of the decisions array
// definition. Falls back to maxItems if only that is present. The
// production schema always sets both to N so either read returns N;
// keeping both branches means a future variant with only one set
// still works.
func boundaryCountFromSchema(schemaJSON []byte) (int, error) {
	var v struct {
		Properties struct {
			Decisions struct {
				MinItems *int `json:"minItems"`
				MaxItems *int `json:"maxItems"`
			} `json:"decisions"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(schemaJSON, &v); err != nil {
		return 0, err
	}
	if v.Properties.Decisions.MinItems != nil {
		return *v.Properties.Decisions.MinItems, nil
	}
	if v.Properties.Decisions.MaxItems != nil {
		return *v.Properties.Decisions.MaxItems, nil
	}
	return 0, errors.New("neither minItems nor maxItems present on decisions array")
}

// alwaysSplit is the default boundaryDecider. Split=true matches the
// E7 drop-the-boundary equivalence (a split verdict keeps the two
// spans separate, which is what E7's no-Resolver path did) so tests
// that only care that tier-2 was invoked see unchanged chunk shape.
func alwaysSplit(index int) bool { return true }

// --- Summary mode -------------------------------------------------------

// renderSummaryContent produces the JSON string
//
//	{"summary":"<deterministic one-line string>"}
//
// The exact string is c.summaryFunc(prompt), which defaults to
// defaultSummary. E8-Task-3's SummaryWorker will unmarshal into a
// {"summary": string} destination; matching that shape here means the
// fake needs no follow-on plumbing when Task 3 lands.
func (c *Client) renderSummaryContent(prompt string) ([]byte, error) {
	s := c.summaryFunc(prompt)
	// Guard against a caller-supplied summaryFunc that returned a
	// multi-line string — the schema promises a single line. Collapse
	// any newlines to spaces rather than erroring so a well-meaning
	// custom function does not blow up the drain.
	s = strings.ReplaceAll(s, "\n", " ")
	return json.Marshal(struct {
		Summary string `json:"summary"`
	}{Summary: s})
}

// defaultSummary is the zero-config deterministic summary generator.
// It returns
//
//	"topic: <t1>-<t2>-...-<tN>"
//
// where t1..tN are the first N lowercase word tokens in the prompt,
// alphabetised, deduplicated. Alphabetising makes the output stable
// under prompt reorderings that carry the same content (a nice-to-
// have for cross-run stability); deduplication trims trivially
// repeated stopwords. N is capped at defaultSummaryTokens so long
// prompts do not produce runaway strings.
//
// Deterministic properties:
//   - Same prompt bytes → same summary string, byte-identical.
//   - No time, no rand, no map iteration in the output path (the
//     tokeniser uses a map for O(1) dedup but we then sort the
//     collected tokens, so the map's iteration order never leaks).
func defaultSummary(prompt string) string {
	tokens := tokenisePrompt(prompt)
	if len(tokens) == 0 {
		// Fall back to a hash of the prompt so identical-empty-token
		// prompts still produce distinct, deterministic summaries.
		h := fnv.New64a()
		_, _ = h.Write([]byte(prompt))
		return fmt.Sprintf("topic: h%016x", h.Sum64())
	}
	sort.Strings(tokens)
	if len(tokens) > defaultSummaryTokens {
		tokens = tokens[:defaultSummaryTokens]
	}
	return "topic: " + strings.Join(tokens, "-")
}

// defaultSummaryTokens bounds the token count in the default summary
// string. Eight is enough to distinguish topics in a test corpus
// without producing an unwieldy line.
const defaultSummaryTokens = 8

// tokenisePrompt returns the set of lowercase word tokens in prompt
// as a sorted, deduplicated slice. Splits on any non-letter, non-
// digit rune. Stopwords are NOT filtered — the surrounding sort keeps
// output stable and callers who want a bespoke shape supply
// WithSummaryFunc.
func tokenisePrompt(prompt string) []string {
	set := make(map[string]struct{})
	current := make([]rune, 0, 16)
	flush := func() {
		if len(current) > 0 {
			set[string(current)] = struct{}{}
			current = current[:0]
		}
	}
	for _, r := range strings.ToLower(prompt) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for tok := range set {
		out = append(out, tok)
	}
	// Sort BEFORE returning so the map's iteration order never leaks
	// into the output. Determinism gate.
	sort.Strings(out)
	return out
}

// --- Utility ------------------------------------------------------------

// truncate trims s to at most n bytes for log-safe error messages.
// Duplicated from the llm package's truncateForLog to avoid an
// import cycle; the two are byte-compatible.
func truncate(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
