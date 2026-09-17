package worker

// Test-only re-exports of the unexported chunker boundary primitives.
// The heuristic tests live in package worker_test (so they can import
// testkit for fixture constants without a cycle), but partitionSpans /
// decideBoundary / the span type itself are correctly unexported on
// the production surface. This shim widens them for tests only —
// Go's build system compiles export_test.go under `go test` and never
// includes it in a normal build.

import "github.com/gabemahoney/recall/internal/coretype"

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
