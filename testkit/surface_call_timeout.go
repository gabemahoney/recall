package testkit

import (
	"testing"
	"time"
)

// SurfaceCallTimeout bounds one one-shot CLI child a surface runner runs,
// from its start to its exit. It is a backstop far beyond what a call
// needs, counted from that call's own start: a caller may hold one context
// across setup, restarts, waits and many calls, and none of them spends a
// later call's allowance. The caller's context can still end a call sooner.
// The MCP runners bound each call the same way with their own dial and call
// bounds (mcpDialTimeout and httpDefaultTimeout).
const SurfaceCallTimeout = 2 * time.Minute

// surfaceCallTimeout is the per-call bound in force: SurfaceCallTimeout
// unless a test set another with SetSurfaceCallTimeout.
var surfaceCallTimeout = SurfaceCallTimeout

// SetSurfaceCallTimeout sets the bound of every one-shot CLI child the
// runners start until tb's cleanup, which restores the previous bound. It is
// a test seam for proving that a hung call still fails within its bound
// without waiting out SurfaceCallTimeout. Every runner in the process reads
// it, so only a serial test may set it: no t.Parallel in the test or its
// ancestors, and no call it does not mean to bound running meanwhile.
func SetSurfaceCallTimeout(tb testing.TB, d time.Duration) {
	tb.Helper()
	if d <= 0 {
		tb.Fatalf("testkit.SetSurfaceCallTimeout: bound %s is not positive", d)
	}
	prev := surfaceCallTimeout
	surfaceCallTimeout = d
	tb.Cleanup(func() { surfaceCallTimeout = prev })
}
