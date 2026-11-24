package testkit

// Isolated in-process runtime setup for Topic worker lifecycle tests.
// OpenRuntime's unrelated queue consumers must not hide a missing Topic join.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
)

// NewTopicRuntime opens a real store and registers runtime shutdown with tb.
// It starts no workers; the caller starts only the Topic workers through
// StartTopicBackground. configure sets runtime options and the caller's
// test-only worker-stop budget before any worker starts. The caller owns logs.
// Closed sidecar endpoints require this helper's callers to remain serial.
func NewTopicRuntime(tb testing.TB, stateDir string, configure serve.RuntimeOption) (*serve.Runtime, context.Context) {
	tb.Helper()
	SetClosedSidecarEnv(tb)
	ctx, cancel := context.WithCancel(tb.Context())
	tb.Cleanup(cancel)
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	rt := &serve.Runtime{Store: s}
	tb.Cleanup(func() {
		if err := rt.Close(); err != nil {
			tb.Errorf("Runtime.Close: %v", err)
		}
	})
	configure(rt)
	return rt, ctx
}
