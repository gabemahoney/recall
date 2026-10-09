// Tier-2 LLMBoundaryResolver unit tests (t3.o7w.fq.kn.oh). Pin the
// contract summary in boundary.go:
//
//   - Exactly ONE llm.Complete call per Resolve (batched dispatch).
//   - Deterministic split/no-split extraction from canned model
//     responses.
//   - The response budget (MaxTokens, llama-server's n_predict) grows
//     with the batch: 32 tokens plus 32 per boundary.
//   - Length invariant enforcement: short/long/duplicate/out-of-range
//     echoed indices produce an error wrapping errVerdictMismatch.
//   - Error propagation without retry: an llm typed error surfaces
//     untouched so errors.As on the pointer type succeeds.
//   - Empty input short-circuits without touching the client.
//   - Concurrency safety: parallel Resolve calls race-safe (the
//     Resolver holds only an immutable client).
//
// Task 4's fake llm.Client (internal/llm/fake) is not yet in the tree;
// per the ticket task-lead direction we stub llm.Client in-package
// with a minimal recording implementation. When the fake lands, the
// stub can be swapped for it without touching the assertions.
package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/worker"
)

// stubLLMClient is a minimal llm.Client for the resolver tests. It
// records every Complete call and unmarshals a canned response string
// into the caller's dst. failWith overrides the response and is
// returned verbatim (used to prove typed errors propagate).
type stubLLMClient struct {
	// response is the JSON string the client hands the caller
	// verbatim as the schema-constrained model output.
	response string

	// failWith, if non-nil, is returned before any decode. Used to
	// pin error propagation.
	failWith error

	// requestGate, if non-nil, blocks Complete until the caller
	// closes/sends on it. Only used by concurrency tests.
	requestGate chan struct{}

	completeCalls atomic.Int32
	healthCalls   atomic.Int32

	// captured captures the last CompletionRequest for prompt/schema
	// inspection.
	mu       sync.Mutex
	captured llm.CompletionRequest
}

func (s *stubLLMClient) Health(_ context.Context) error {
	s.healthCalls.Add(1)
	return nil
}

func (s *stubLLMClient) Complete(ctx context.Context, req llm.CompletionRequest, dst any) error {
	s.completeCalls.Add(1)
	s.mu.Lock()
	s.captured = req
	s.mu.Unlock()
	if s.requestGate != nil {
		select {
		case <-s.requestGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.failWith != nil {
		return s.failWith
	}
	if err := json.Unmarshal([]byte(s.response), dst); err != nil {
		return err
	}
	return nil
}

// borderlineBoundaries builds n synthetic UnresolvedBoundary values
// keyed off ids 1..n so the tests can address decision indices by
// position without hand-typing timestamps.
func borderlineBoundaries(n int) []worker.UnresolvedBoundary {
	base := time.Date(2029, 1, 1, 0, 0, 0, 0, time.UTC)
	out := make([]worker.UnresolvedBoundary, n)
	for i := 0; i < n; i++ {
		out[i] = worker.UnresolvedBoundary{
			Left: coretype.Item{
				ID:        int64(2*i + 1),
				Source:    "boundary-fixture-src",
				Author:    "author-a",
				Text:      "left message",
				Timestamp: base.Add(time.Duration(i) * time.Minute),
			},
			Right: coretype.Item{
				ID:        int64(2*i + 2),
				Source:    "boundary-fixture-src",
				Author:    "author-b",
				Text:      "right message",
				Timestamp: base.Add(time.Duration(i)*time.Minute + 15*time.Minute),
			},
		}
	}
	return out
}

// TestLLMBoundaryResolver_SplitNoSplit_DeterministicFromCannedResponse
// pins the happy path: a schema-conforming canned response yields
// per-boundary verdicts in input order and exactly one llm.Complete
// call is made for the whole batch.
func TestLLMBoundaryResolver_SplitNoSplit_DeterministicFromCannedResponse(t *testing.T) {
	stub := &stubLLMClient{
		response: `{"decisions":[{"index":1,"split":true},{"index":2,"split":false}]}`,
	}
	r, err := worker.NewLLMBoundaryResolver(stub)
	if err != nil {
		t.Fatalf("NewLLMBoundaryResolver: %v", err)
	}
	bs := borderlineBoundaries(2)
	verdicts, err := r.Resolve(context.Background(), bs)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if len(verdicts) != 2 {
		t.Fatalf("verdicts = %d, want 2", len(verdicts))
	}
	if !verdicts[0].Split || verdicts[1].Split {
		t.Fatalf("verdicts = %+v, want [{split:true},{split:false}]", verdicts)
	}
	if got := stub.completeCalls.Load(); got != 1 {
		t.Fatalf("Complete calls = %d, want 1 (one batched dispatch per Resolve)", got)
	}
	// Prompt renders the canonical number of boundaries so the model
	// can echo the index.
	stub.mu.Lock()
	prompt := stub.captured.Prompt
	stub.mu.Unlock()
	if !strings.Contains(prompt, "Boundary 1") || !strings.Contains(prompt, "Boundary 2") {
		t.Fatalf("prompt missing 1-based numbered boundaries: %q", prompt)
	}
	if stub.captured.Schema == nil {
		t.Fatalf("Complete req.Schema is nil, want a JSON schema")
	}
}

// TestLLMBoundaryResolver_MaxTokens_GrowWithBatch pins the response
// budget the resolver asks the model for: 32 tokens for the envelope
// plus 32 per boundary, 160 for a full call of BoundaryBatchMaxForTest,
// so a runaway decode is cut off within seconds on a CPU-only chunker
// rather than outlasting the llm client's timeout.
func TestLLMBoundaryResolver_MaxTokens_GrowWithBatch(t *testing.T) {
	for _, n := range []int{1, 2, worker.BoundaryBatchMaxForTest} {
		t.Run(fmt.Sprintf("%d_boundaries", n), func(t *testing.T) {
			decisions := make([]string, n)
			for i := range decisions {
				decisions[i] = fmt.Sprintf(`{"index":%d,"split":false}`, i+1)
			}
			stub := &stubLLMClient{response: `{"decisions":[` + strings.Join(decisions, ",") + `]}`}
			r, err := worker.NewLLMBoundaryResolver(stub)
			if err != nil {
				t.Fatalf("NewLLMBoundaryResolver: %v", err)
			}
			if _, err := r.Resolve(context.Background(), borderlineBoundaries(n)); err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			stub.mu.Lock()
			got := stub.captured.MaxTokens
			stub.mu.Unlock()
			if want := 32 + 32*n; got != want {
				t.Fatalf("Complete MaxTokens = %d, want %d (32 + 32 per boundary)", got, want)
			}
		})
	}
}

// TestLLMBoundaryResolver_UnorderedIndices_SortedIntoInputOrder pins
// the sort-by-echoed-index step: the model is free to emit decisions
// in any order (the schema does not force one), and the resolver
// re-aligns to input order via the echoed 1-based index.
func TestLLMBoundaryResolver_UnorderedIndices_SortedIntoInputOrder(t *testing.T) {
	stub := &stubLLMClient{
		// Reversed emission order — index 2 first, then index 1.
		response: `{"decisions":[{"index":2,"split":true},{"index":1,"split":false}]}`,
	}
	r, _ := worker.NewLLMBoundaryResolver(stub)
	verdicts, err := r.Resolve(context.Background(), borderlineBoundaries(2))
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if verdicts[0].Split || !verdicts[1].Split {
		t.Fatalf("verdicts = %+v, want [{split:false},{split:true}] (re-aligned by index)", verdicts)
	}
}

// TestLLMBoundaryResolver_EmptyInput_NoLLMCall short-circuits the
// no-boundary case: the resolver returns (nil,nil) without touching
// the client — an explicit contract in the interface doc.
func TestLLMBoundaryResolver_EmptyInput_NoLLMCall(t *testing.T) {
	stub := &stubLLMClient{}
	r, _ := worker.NewLLMBoundaryResolver(stub)
	verdicts, err := r.Resolve(context.Background(), nil)
	if err != nil {
		t.Fatalf("Resolve(nil): %v", err)
	}
	if verdicts != nil {
		t.Fatalf("verdicts = %v, want nil", verdicts)
	}
	if got := stub.completeCalls.Load(); got != 0 {
		t.Fatalf("Complete calls = %d, want 0 (empty input short-circuits)", got)
	}
}

// TestLLMBoundaryResolver_NilClient_ConstructorRejects guards the
// programmer-error path: constructing without a client fails at Start
// rather than at first unresolved boundary.
func TestLLMBoundaryResolver_NilClient_ConstructorRejects(t *testing.T) {
	r, err := worker.NewLLMBoundaryResolver(nil)
	if err == nil {
		t.Fatalf("NewLLMBoundaryResolver(nil): want error, got %v", r)
	}
}

// TestLLMBoundaryResolver_LLMError_PropagatesUntouched pins the "no
// retry, no wrap" contract for typed llm errors: an *UnreachableError
// / *MalformedResponseError from the client reaches the caller
// verbatim, so errors.As on the pointer type works without a nested
// Is dance.
func TestLLMBoundaryResolver_LLMError_PropagatesUntouched(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		check func(err error) bool
	}{
		{
			name: "unreachable",
			err:  &llm.UnreachableError{Op: "complete", Err: errors.New("dial refused")},
			check: func(err error) bool {
				var e *llm.UnreachableError
				return errors.As(err, &e)
			},
		},
		{
			name: "malformed_response",
			err:  &llm.MalformedResponseError{Op: "complete", Reason: "test", Err: errors.New("bad")},
			check: func(err error) bool {
				var e *llm.MalformedResponseError
				return errors.As(err, &e)
			},
		},
		{
			name: "backend_rejected",
			err:  &llm.BackendRejectedRequestError{Op: "complete", StatusCode: 400, Err: errors.New("bad schema")},
			check: func(err error) bool {
				var e *llm.BackendRejectedRequestError
				return errors.As(err, &e)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stub := &stubLLMClient{failWith: c.err}
			r, _ := worker.NewLLMBoundaryResolver(stub)
			_, gotErr := r.Resolve(context.Background(), borderlineBoundaries(1))
			if gotErr == nil {
				t.Fatalf("Resolve: want error, got nil")
			}
			if !c.check(gotErr) {
				t.Fatalf("errors.As on typed llm error failed; got %T: %v", gotErr, gotErr)
			}
			if got := stub.completeCalls.Load(); got != 1 {
				t.Fatalf("Complete calls = %d, want 1 (no retry on typed error)", got)
			}
		})
	}
}

// TestLLMBoundaryResolver_IndexValidation covers the defensive
// length/uniqueness/range invariants the resolver enforces on the
// model's echoed indices. Each sub-case pins one violation the
// GBNF-constrained decode should have made impossible but which the
// resolver still refuses defensively, with an error wrapping
// errVerdictMismatch, which the ChunkWorker treats as a rejection and
// bisects around (TestChunkWorker_LLMResolverVerdictMismatch_Bisects).
func TestLLMBoundaryResolver_IndexValidation(t *testing.T) {
	cases := []struct {
		name     string
		response string
	}{
		{
			name:     "short_response_missing_decision",
			response: `{"decisions":[{"index":1,"split":true}]}`,
		},
		{
			name:     "long_response_extra_decision",
			response: `{"decisions":[{"index":1,"split":true},{"index":2,"split":false},{"index":3,"split":true}]}`,
		},
		{
			name:     "out_of_range_index_zero",
			response: `{"decisions":[{"index":0,"split":true},{"index":2,"split":false}]}`,
		},
		{
			name:     "out_of_range_index_high",
			response: `{"decisions":[{"index":1,"split":true},{"index":9,"split":false}]}`,
		},
		{
			name:     "duplicate_index",
			response: `{"decisions":[{"index":1,"split":true},{"index":1,"split":false}]}`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stub := &stubLLMClient{response: c.response}
			r, _ := worker.NewLLMBoundaryResolver(stub)
			_, err := r.Resolve(context.Background(), borderlineBoundaries(2))
			if !errors.Is(err, worker.ErrVerdictMismatchForTest) {
				t.Fatalf("Resolve: err = %v, want one wrapping errVerdictMismatch", err)
			}
			if got := stub.completeCalls.Load(); got != 1 {
				t.Fatalf("Complete calls = %d, want 1 (no retry on validation failure)", got)
			}
		})
	}
}

// TestLLMBoundaryResolver_Concurrent_SafeAcrossGoroutines exercises the
// "stateless, concurrency-safe" contract: N parallel Resolve calls all
// succeed and each produces the correct verdicts. Runs under -race in
// the full suite so a shared-state bug shows up as a data-race report.
func TestLLMBoundaryResolver_Concurrent_SafeAcrossGoroutines(t *testing.T) {
	stub := &stubLLMClient{
		response: `{"decisions":[{"index":1,"split":true},{"index":2,"split":false}]}`,
	}
	r, _ := worker.NewLLMBoundaryResolver(stub)

	const N = 32
	var wg sync.WaitGroup
	errs := make(chan error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			verdicts, err := r.Resolve(context.Background(), borderlineBoundaries(2))
			if err != nil {
				errs <- err
				return
			}
			if len(verdicts) != 2 || !verdicts[0].Split || verdicts[1].Split {
				errs <- errors.New("verdict mismatch under concurrency")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Errorf("parallel Resolve: %v", e)
	}
	if got := stub.completeCalls.Load(); int(got) != N {
		t.Fatalf("Complete calls = %d, want %d (one per parallel Resolve)", got, N)
	}
}
