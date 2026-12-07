package worker

// Test-only re-exports of the unexported chunker boundary primitives,
// of the failure policy's constants (retry.go, boundary.go) and of
// read-only views of what a ChunkWorker remembers across rows.
// The heuristic tests live in package worker_test (so they can import
// testkit for fixture constants without a cycle), but partitionSpans /
// decideBoundary / the span type itself are correctly unexported on
// the production surface. This shim widens them for tests only —
// Go's build system compiles export_test.go under `go test` and never
// includes it in a normal build.

import "github.com/gabemahoney/recall/internal/coretype"

// RetryLogIntervalForTest is retryLogInterval, the minimum time between
// two retry lines in a worker's log, so the rate-limit test can step the
// fake clock past it.
const RetryLogIntervalForTest = retryLogInterval

// MaxBackoffExclusionsForTest is the SQL exclusion budget per claim.
const MaxBackoffExclusionsForTest = maxBackoffExclusions

// EmbedBackoffExclusionsForTest returns the exclusions passed to the next claim.
func EmbedBackoffExclusionsForTest(w *Worker) []int64 {
	return w.backoffExclusions()
}

// RefusingTrialIntervalForTest is refusingTrialInterval, the time
// between two trial attempts while a backend appears to refuse every
// request, so a test can step the fake clock to the next trial.
const RefusingTrialIntervalForTest = refusingTrialInterval

// BoundaryBatchMaxForTest is boundaryBatchMax, the most boundaries the
// ChunkWorker puts in one Resolver call, so a test can predict how a
// job's boundaries are split into calls.
const BoundaryBatchMaxForTest = boundaryBatchMax

// ErrVerdictMismatchForTest is errVerdictMismatch, which every
// LLMBoundaryResolver error for a response that does not match its
// boundaries wraps.
var ErrVerdictMismatchForTest = errVerdictMismatch

// CarriedLenForTest is how many verdicts w carries over from failed
// attempts for the next attempt that meets their boundaries
// (ChunkWorker.carried), so a test can check that a completed row
// leaves none of its conversation's behind.
func CarriedLenForTest(w *ChunkWorker) int {
	w.deriveMu.Lock()
	defer w.deriveMu.Unlock()
	return len(w.carried)
}

// KnownSplitsForTest lists the boundaries w remembers as splits
// (ChunkWorker.knownSplits), each as its left and right item IDs, oldest
// first, so a test can check which splits a completed row remembered.
func KnownSplitsForTest(w *ChunkWorker) [][2]int64 {
	w.deriveMu.Lock()
	defer w.deriveMu.Unlock()
	out := make([][2]int64, 0, len(w.knownSplits.order))
	for _, k := range w.knownSplits.order {
		out = append(out, [2]int64{k.first, k.last})
	}
	return out
}

// DecideBoundaryForTest wraps decideBoundary so the boundary decision
// is directly testable from worker_test. Argument order matches
// decideBoundary verbatim.
func DecideBoundaryForTest(left, right coretype.Item, runLen int) BoundaryDecision {
	return decideBoundary(left, right, runLen)
}

// PartitionSpansForTest wraps partitionSpans, flattening the unexported
// span struct into a [][]coretype.Item so worker_test can inspect the
// grouping without needing access to the span type. Order and content
// are preserved verbatim — element i of the outer slice is the ordered
// item list of span i.
func PartitionSpansForTest(batch []coretype.Item) ([][]coretype.Item, []UnresolvedBoundary) {
	spans, unresolved, _ := partitionSpans(batch)
	out := make([][]coretype.Item, len(spans))
	for i, sp := range spans {
		items := make([]coretype.Item, len(sp.items))
		copy(items, sp.items)
		out[i] = items
	}
	return out, unresolved
}
