package testkit

// In-process runtime setup for Topic worker lifecycle tests.
// OpenRuntime's unrelated queue consumers must not hide a missing Topic join.

import (
	"context"
	"io"
	"testing"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/startup"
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

// OpenTopicRuntime opens a runtime with its ordinary queue workers, closed
// sidecar endpoints and a safe log sink. It cancels and closes at cleanup.
// Callers pass their test-only worker-stop budget as a runtime option.
func OpenTopicRuntime(tb testing.TB, stateDir string, opts ...serve.RuntimeOption) (*serve.Runtime, *SafeBuffer, context.Context) {
	tb.Helper()
	SetClosedSidecarEnv(tb)
	ctx, cancel := context.WithCancel(context.Background())
	tb.Cleanup(cancel)
	sink := &SafeBuffer{}
	rt, err := serve.OpenRuntime(ctx, stateDir, sink, opts...)
	if err != nil {
		tb.Fatalf("OpenRuntime: %v", err)
	}
	tb.Cleanup(func() {
		if err := rt.Close(); err != nil {
			tb.Errorf("Runtime.Close: %v", err)
		}
	})
	return rt, sink, ctx
}

// StartTopicRuntime starts Topic background work after reproducing routing's
// durable active-model precondition for the fake embedder.
func StartTopicRuntime(tb testing.TB, rt *serve.Runtime, ctx context.Context, kind startup.DecisionKind, sink io.Writer) {
	tb.Helper()
	if rt.Embedder != nil {
		if err := rt.Store.SetActiveModelID(ctx, fake.ModelID); err != nil {
			tb.Fatal(err)
		}
	}
	if err := rt.StartTopicBackground(ctx, startup.Decision{Kind: kind, ConfigModelID: fake.ModelID}, sink); err != nil {
		tb.Fatalf("StartTopicBackground: %v", err)
	}
}
