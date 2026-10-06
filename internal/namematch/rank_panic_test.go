package namematch_test

// Scope: a panic on one of Rank's scoring goroutines. It must not crash
// the process: Rank re-raises it on the calling goroutine, where a
// recover around Rank (as the MCP tool handlers have) contains it, with
// the original value, errors.Is reaching an error value, and the stack
// of the goroutine that panicked. The panic is forced through the
// test-only score-form hook (export_test.go) over the seeded SR-20
// poster plan, the one input large enough for several scoring
// goroutines (multiWorkerPosters, matrix_test.go).
//
// Not here: scores and order (matrix_test.go).

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/namematch"
	"github.com/gabemahoney/recall/testkit"
)

// errScoringSentinel is the error value a scoring goroutine panics with
// in the error case.
var errScoringSentinel = errors.New("scoring sentinel")

// panicOnScoringGoroutine panics with v. It is a named function so the
// kept worker stack can be checked for it: only the goroutine that
// scored the chosen form ever runs it.
//
//go:noinline
func panicOnScoringGoroutine(v any) {
	panic(v)
}

// TestRankWorkerPanicReachesCaller panics on a scoring goroutine while
// it scores one chosen form, once with a plain value and once with an
// error wrapping a sentinel, and recovers around Rank on the test
// goroutine.
func TestRankWorkerPanicReachesCaller(t *testing.T) {
	posters, forms := multiWorkerPosters(t, 2)
	query := ""
	for _, q := range testkit.PosterPerfLookupQueries {
		if !q.Exact {
			query = q.Name
			break
		}
	}
	if query == "" {
		t.Fatal("fixture: testkit.PosterPerfLookupQueries has no non-exact query")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(max(runtime.GOMAXPROCS(0), 2)))
	chosen := forms[len(forms)/2]

	cases := []struct {
		name  string
		value any
		isErr bool
	}{
		{"plain value", "scoring goroutine panic value", false},
		{"error value", fmt.Errorf("wrapped: %w", errScoringSentinel), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restore := namematch.SetScoreFormHook(func(form string) {
				if form == chosen {
					panicOnScoringGoroutine(tc.value)
				}
			})
			defer restore()

			recovered, returned := func() (r any, returned bool) {
				defer func() { r = recover() }()
				namematch.Rank(query, false, posters)
				return nil, true
			}()
			if returned {
				t.Fatal("Rank returned normally; want the scoring goroutine's panic re-raised on the calling goroutine")
			}
			if recovered == nil {
				t.Fatal("recover around Rank got nil; want the scoring goroutine's panic")
			}

			got, ok := namematch.WorkerPanicValue(recovered)
			if !ok {
				t.Fatalf("recovered %T %v; want a panic re-raised from a scoring goroutine", recovered, recovered)
			}
			if got != tc.value {
				t.Errorf("WorkerPanicValue = %#v, want the original value %#v", got, tc.value)
			}

			err, ok := recovered.(error)
			if !ok {
				t.Fatalf("recovered %T is not an error", recovered)
			}
			if is := errors.Is(err, errScoringSentinel); is != tc.isErr {
				t.Errorf("errors.Is(recovered, sentinel) = %t, want %t", is, tc.isErr)
			}
			msg := err.Error()
			if !strings.Contains(msg, fmt.Sprint(tc.value)) {
				t.Errorf("recovered panic prints %q; want it to include the original value %q", msg, fmt.Sprint(tc.value))
			}
			if !strings.Contains(msg, "namematch_test.panicOnScoringGoroutine") {
				t.Errorf("recovered panic prints %q; want the panicking goroutine's stack, through panicOnScoringGoroutine", msg)
			}
		})
	}

	// With the hook removed, the same input ranks normally again.
	if _, err := namematch.Rank(query, false, posters); err != nil {
		t.Fatalf("Rank(%q) after the panics: %v", query, err)
	}
}
