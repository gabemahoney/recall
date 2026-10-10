package fake_test

// Tests: deterministic fake llm.Client (t3.o7w.fq.27.nf).
//
// Covers, per the ticket + Stale-check amendments:
//
//   - Determinism: identical CompletionRequest → byte-identical response
//     bytes (as unmarshalled into dst) across 100 sequential invocations
//     AND across N goroutines running under -race. Both boundary and
//     summary modes.
//   - Boundary mode: default is all-split; N derives from the schema's
//     minItems; WithBoundaryVerdicts and WithBoundaryDecider are
//     honoured; index-out-of-range in WithBoundaryVerdicts falls back
//     to split (loud default).
//   - Summary mode: default output is deterministic, tokens are sorted
//     and de-duplicated; a prompt with zero word tokens routes to the
//     FNV-64a fallback and stays byte-stable; newlines in a custom
//     summary function are collapsed to spaces.
//   - Failure injection: WithMalformedResponse surfaces
//     *llm.MalformedResponseError; WithCompleteError propagates the
//     injected error verbatim; WithHealthError surfaces on Health.
//   - Unknown schema: dispatch returns a hard error unless ForceMode
//     overrides; ForceMode pins the mode past sniffing.
//   - Recorded()/Reset(): call log grows in call order and Reset clears
//     it. ctx cancellation on Health and Complete surfaces ctx.Err()
//     BEFORE the injected error is returned (matches HTTPClient).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/llm"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// boundarySchema returns the schema shape LLMBoundaryResolver builds —
// a top-level `properties.decisions` object with minItems == maxItems
// == n and per-item {index, split}. Duplicated here (not imported from
// worker) to keep the fake-package unit tests free of a worker import
// cycle; the schema is the fake's dispatch axis, so the test owns a
// local copy exactly to lock the wire shape.
func boundarySchema(n int) map[string]any {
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
						"index": map[string]any{"type": "integer"},
						"split": map[string]any{"type": "boolean"},
					},
					"required": []string{"index", "split"},
				},
			},
		},
		"required": []string{"decisions"},
	}
}

// summarySchema mirrors E8-Task-3's expected summary shape (a
// top-level `properties.summary` string). Built locally for the same
// reason as boundarySchema.
func summarySchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"summary": map[string]any{"type": "string"},
		},
		"required": []string{"summary"},
	}
}

// boundaryDst is the response shape the LLMBoundaryResolver actually
// unmarshals into. Kept private to this test file — same rationale as
// the schema helpers.
type boundaryDst struct {
	Decisions []struct {
		Index int  `json:"index"`
		Split bool `json:"split"`
	} `json:"decisions"`
}

type summaryDst struct {
	Summary string `json:"summary"`
}

// runBoundary is a convenience: build a Complete call in boundary mode
// and return the unmarshalled decisions plus the raw response bytes so
// determinism tests can compare either shape.
func runBoundary(t *testing.T, c *llmfake.Client, n int, prompt string) boundaryDst {
	t.Helper()
	var dst boundaryDst
	if err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: prompt,
		Schema: boundarySchema(n),
	}, &dst); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	return dst
}

func runSummary(t *testing.T, c *llmfake.Client, prompt string) summaryDst {
	t.Helper()
	var dst summaryDst
	if err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: prompt,
		Schema: summarySchema(),
	}, &dst); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	return dst
}

// TestDeterminism_100SequentialInvocations locks the ticket's primary
// promise: identical input produces byte-identical output across 100
// runs. Both dispatch modes covered because the two use different
// code paths (schema-driven boundary render vs prompt-driven summary).
func TestDeterminism_100SequentialInvocations(t *testing.T) {
	c := llmfake.New()

	firstBoundary := runBoundary(t, c, 5, "prompt-boundary")
	firstSummary := runSummary(t, c, "the quick brown fox jumps over the lazy dog")

	for i := 0; i < 100; i++ {
		if got := runBoundary(t, c, 5, "prompt-boundary"); !equalDecisions(got, firstBoundary) {
			t.Fatalf("boundary iter %d: %+v != %+v", i, got, firstBoundary)
		}
		if got := runSummary(t, c, "the quick brown fox jumps over the lazy dog"); got != firstSummary {
			t.Fatalf("summary iter %d: %q != %q", i, got.Summary, firstSummary.Summary)
		}
	}
}

// TestDeterminism_ParallelGoroutines runs identical requests in parallel
// so `go test -race` sniffs the mutex contract. The fake is documented
// safe for concurrent use; a data race on the recorded log or on the
// hot path would fire here.
func TestDeterminism_ParallelGoroutines(t *testing.T) {
	const goroutines = 32
	const each = 25
	c := llmfake.New()

	// Warm one call so we have a reference the goroutines compare
	// against. Runs before the wg starts so no race with the compare
	// path (the parallel loop reads this variable read-only).
	ref := runBoundary(t, c, 4, "parallel-prompt")
	refSum := runSummary(t, c, "parallel prompt tokens")

	var wg sync.WaitGroup
	errs := make(chan error, goroutines*each*2)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				b := runBoundary(t, c, 4, "parallel-prompt")
				if !equalDecisions(b, ref) {
					errs <- fmt.Errorf("boundary drift: %+v", b)
					return
				}
				s := runSummary(t, c, "parallel prompt tokens")
				if s != refSum {
					errs <- fmt.Errorf("summary drift: %q", s.Summary)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

// TestBoundary_DefaultAllSplit_NFromSchema pins two facts at once: the
// count of returned decisions is what the schema promised (N derived
// from minItems, not a heuristic on the prompt) AND the default
// decider is all-split.
func TestBoundary_DefaultAllSplit_NFromSchema(t *testing.T) {
	c := llmfake.New()
	got := runBoundary(t, c, 7, "irrelevant")
	if len(got.Decisions) != 7 {
		t.Fatalf("len(decisions) = %d, want 7", len(got.Decisions))
	}
	for i, d := range got.Decisions {
		if d.Index != i+1 {
			t.Errorf("[%d] Index = %d, want %d", i, d.Index, i+1)
		}
		if !d.Split {
			t.Errorf("[%d] Split = false, want true (default all-split)", i)
		}
	}
}

// TestBoundary_WithBoundaryVerdicts pins the sugar helper's happy path
// AND the "out-of-range → split" loud fallback documented on the option.
func TestBoundary_WithBoundaryVerdicts(t *testing.T) {
	c := llmfake.New(llmfake.WithBoundaryVerdicts([]bool{false, true, false}))
	got := runBoundary(t, c, 5, "prompt") // 5 > 3 → last two hit fallback
	want := []bool{false, true, false, true, true}
	if len(got.Decisions) != len(want) {
		t.Fatalf("len = %d, want %d", len(got.Decisions), len(want))
	}
	for i, d := range got.Decisions {
		if d.Split != want[i] {
			t.Errorf("[%d] Split = %v, want %v", i, d.Split, want[i])
		}
	}
}

// TestBoundary_WithBoundaryDecider honours a pure decider function.
func TestBoundary_WithBoundaryDecider(t *testing.T) {
	// Even indices split, odd indices merge. Deterministic — a pure
	// function of the 1-based boundary index.
	c := llmfake.New(llmfake.WithBoundaryDecider(func(i int) bool { return i%2 == 0 }))
	got := runBoundary(t, c, 4, "prompt")
	want := []bool{false, true, false, true}
	for i, d := range got.Decisions {
		if d.Split != want[i] {
			t.Errorf("[%d] Split = %v, want %v", i, d.Split, want[i])
		}
	}
}

// TestSummary_DefaultTokenDedupAndSort locks the two documented
// invariants of defaultSummary: tokens are lowercased+sorted so
// reordering the prompt preserves output, and duplicates are removed
// so a repeated stopword does not blow the token budget.
func TestSummary_DefaultTokenDedupAndSort(t *testing.T) {
	c := llmfake.New()
	// The prompt contains alpha-order out-of-order tokens with dups;
	// the default is capped at 8 tokens.
	a := runSummary(t, c, "banana APPLE apple cherry banana date egg fig grape honeydew")
	// A reorder / re-caps of the SAME token set should yield the same
	// summary since sort+dedup is order-insensitive.
	b := runSummary(t, c, "honeydew grape FIG egg date CHERRY banana APPLE")
	if a.Summary != b.Summary {
		t.Fatalf("summary not invariant to prompt reorder: %q vs %q", a.Summary, b.Summary)
	}
	// Sanity — must start with topic: and be one line.
	if !strings.HasPrefix(a.Summary, "topic: ") {
		t.Errorf("missing topic prefix: %q", a.Summary)
	}
	if strings.Contains(a.Summary, "\n") {
		t.Errorf("summary contains newline: %q", a.Summary)
	}
	// Must be lowercased.
	if strings.ContainsAny(a.Summary, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
		t.Errorf("summary not lowercased: %q", a.Summary)
	}
}

// TestSummary_EmptyTokensFNVFallback: a prompt whose tokens are all
// non-alphanumeric routes to the FNV-64a fallback. Byte-stable across
// runs and distinct for distinct empty-token prompts.
func TestSummary_EmptyTokensFNVFallback(t *testing.T) {
	c := llmfake.New()
	a := runSummary(t, c, "!!! ??? ...")
	b := runSummary(t, c, "!!! ??? ...")
	if a != b {
		t.Fatalf("FNV fallback not deterministic: %q vs %q", a.Summary, b.Summary)
	}
	if !strings.HasPrefix(a.Summary, "topic: h") {
		t.Errorf("FNV fallback did not use h-prefix: %q", a.Summary)
	}
	// Distinct empty-token prompts must produce distinct hashes.
	other := runSummary(t, c, "???")
	if other.Summary == a.Summary {
		t.Errorf("FNV fallback collided for distinct prompts")
	}
}

// TestSummary_NewlineCollapse: a custom summary function that returns
// a multi-line string has newlines collapsed to spaces so the
// {"summary": string} contract's one-line promise holds.
func TestSummary_NewlineCollapse(t *testing.T) {
	c := llmfake.New(llmfake.WithSummaryFunc(func(_ string) string {
		return "line-one\nline-two\nline-three"
	}))
	got := runSummary(t, c, "prompt")
	if strings.Contains(got.Summary, "\n") {
		t.Fatalf("newline not collapsed: %q", got.Summary)
	}
	if got.Summary != "line-one line-two line-three" {
		t.Errorf("collapse: %q", got.Summary)
	}
}

// TestMalformedResponse_TypedError: WithMalformedResponse must return
// a *llm.MalformedResponseError so no-retry callers can errors.As
// against the pointer type.
func TestMalformedResponse_TypedError(t *testing.T) {
	c := llmfake.New(llmfake.WithMalformedResponse())
	var dst boundaryDst
	err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: "p", Schema: boundarySchema(1),
	}, &dst)
	if err == nil {
		t.Fatalf("want error, got nil")
	}
	var m *llm.MalformedResponseError
	if !errors.As(err, &m) {
		t.Fatalf("want *llm.MalformedResponseError, got %T: %v", err, err)
	}
	if m.Op == "" || m.Reason == "" {
		t.Errorf("Op/Reason empty on typed error: %+v", m)
	}
}

// TestWithCompleteError_PassThrough: an injected non-typed error is
// returned verbatim BEFORE any dispatch happens.
func TestWithCompleteError_PassThrough(t *testing.T) {
	sentinel := errors.New("sentinel-injected")
	c := llmfake.New(llmfake.WithCompleteError(sentinel))
	var dst boundaryDst
	err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: "p", Schema: boundarySchema(1),
	}, &dst)
	if !errors.Is(err, sentinel) {
		t.Fatalf("want sentinel, got %v", err)
	}
}

// TestWithHealthError_PassThrough: an injected health error surfaces.
func TestWithHealthError_PassThrough(t *testing.T) {
	sentinel := errors.New("health-down")
	c := llmfake.New(llmfake.WithHealthError(sentinel))
	if err := c.Health(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("Health: want sentinel, got %v", err)
	}
	// The default (no option) is healthy.
	if err := llmfake.New().Health(context.Background()); err != nil {
		t.Fatalf("default Health: want nil, got %v", err)
	}
}

// TestUnknownSchema_HardError: an unrecognised schema returns an
// explicit error mentioning WithForceMode so the caller learns how to
// pin the mode.
func TestUnknownSchema_HardError(t *testing.T) {
	c := llmfake.New()
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"widget": map[string]any{"type": "string"}},
	}
	var dst map[string]any
	err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: "p", Schema: schema,
	}, &dst)
	if err == nil {
		t.Fatalf("want error on unknown schema, got nil")
	}
	if !strings.Contains(err.Error(), "WithForceMode") {
		t.Errorf("error should reference WithForceMode: %v", err)
	}
}

// TestForceMode_OverridesSniffing: WithForceMode(ModeSummary) picks
// summary output even when the schema shape does not match either
// canned mode. Verifies the escape hatch documented on the option.
func TestForceMode_OverridesSniffing(t *testing.T) {
	c := llmfake.New(llmfake.WithForceMode(llmfake.ModeSummary))
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"anything": map[string]any{"type": "string"}},
	}
	// Dst must match the FORCED mode's shape. A summary is
	// {"summary": string}; unmarshal into summaryDst.
	var dst summaryDst
	if err := c.Complete(context.Background(), llm.CompletionRequest{
		Prompt: "force me", Schema: schema,
	}, &dst); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if dst.Summary == "" {
		t.Errorf("expected non-empty summary under forced mode")
	}
}

// TestRecordedAndReset locks the introspection contract: call log
// grows in order, Recorded() returns a copy (mutating it does not
// affect the fake's own state), Reset() empties it.
func TestRecordedAndReset(t *testing.T) {
	c := llmfake.New()
	_ = runBoundary(t, c, 2, "call-1")
	_ = runSummary(t, c, "call-2")

	rec := c.Recorded()
	if len(rec) != 2 {
		t.Fatalf("recorded len = %d, want 2", len(rec))
	}
	if rec[0].Prompt != "call-1" || rec[1].Prompt != "call-2" {
		t.Errorf("prompts not in call order: %+v", rec)
	}
	if rec[0].Mode != llmfake.ModeBoundary || rec[1].Mode != llmfake.ModeSummary {
		t.Errorf("modes not sniffed correctly: %+v", rec)
	}
	// Mutate the returned slice — the fake must not observe the change.
	rec[0].Prompt = "MUTATED"
	if again := c.Recorded(); again[0].Prompt != "call-1" {
		t.Errorf("Recorded() did not return an independent copy")
	}

	c.Reset()
	if len(c.Recorded()) != 0 {
		t.Errorf("Reset did not clear the log")
	}
}

// TestContextCancellation_HealthAndComplete: ctx.Err() must surface
// before the injected error path so a cancelled call reads identically
// to the HTTPClient's contract.
func TestContextCancellation_HealthAndComplete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	sentinel := errors.New("should-not-see-me")
	c := llmfake.New(llmfake.WithHealthError(sentinel), llmfake.WithCompleteError(sentinel))

	if err := c.Health(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Health under cancelled ctx: want context.Canceled, got %v", err)
	}
	var dst boundaryDst
	err := c.Complete(ctx, llm.CompletionRequest{Prompt: "p", Schema: boundarySchema(1)}, &dst)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Complete under cancelled ctx: want context.Canceled, got %v", err)
	}
}

// TestBoundary_ResponseBytesByteIdentical proves determinism at the
// wire level: re-serialising the unmarshalled dst produces identical
// bytes across runs. Catches a hypothetical randomised map iteration
// in the render path (there isn't one — this test locks that).
func TestBoundary_ResponseBytesByteIdentical(t *testing.T) {
	c := llmfake.New()
	var first []byte
	for i := 0; i < 20; i++ {
		dst := runBoundary(t, c, 6, "wire-test")
		b, _ := json.Marshal(dst)
		if first == nil {
			first = b
			continue
		}
		if string(b) != string(first) {
			t.Fatalf("iter %d wire bytes drifted: %s vs %s", i, b, first)
		}
	}
}

// equalDecisions is a small helper — the anonymous inner-struct type
// makes reflect.DeepEqual heavier than a hand-written loop reads.
func equalDecisions(a, b boundaryDst) bool {
	if len(a.Decisions) != len(b.Decisions) {
		return false
	}
	for i := range a.Decisions {
		if a.Decisions[i] != b.Decisions[i] {
			return false
		}
	}
	return true
}
