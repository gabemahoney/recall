package serve

import "time"

// SetWorkerStopTimeout sets the per-worker Stop budget Close applies.
// A Runtime built as a literal in a test has a zero budget, under which
// Close would give every worker an already-expired Stop context.
func SetWorkerStopTimeout(rt *Runtime, d time.Duration) { rt.workerStopTimeout = d }
