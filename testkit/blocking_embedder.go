package testkit

// BlockingEmbedder is a reusable core.Embedder wrapper for tests that
// need to gate the re-embed leg of a workflow on a channel — the
// primary consumer is the E11 Task 3 concurrent-query propagation
// window acceptance test (test/acceptance/propagation_window_test.go),
// where holding the embed worker blocked while queries fan out
// exercises the WAL snapshot-isolation invariant across the window
// between a propagate transaction commit and the re-embed commit.
//
// # Semantics
//
//   - Wraps any core.Embedder (typically an *embed/fake.Embedder built
//     from a testkit.NewFakeConceptTable so vectors stay deterministic
//     across a Release/drain).
//   - Embed and EmbedOne receive from the release channel BEFORE they
//     delegate to the inner embedder. Until Release is called every
//     goroutine parked in Embed/EmbedOne is blocked; ctx.Done()
//     unblocks a single call with ctx.Err() so callers with a
//     deadline stay bounded.
//   - Probe is NOT gated — it does not touch the re-embed hot path
//     and the embed worker's bootstrap needs it to complete so the
//     worker can enter its drain loop and PARK on the first Embed
//     call (that is the state under test). Gating Probe would just
//     wedge the worker one step earlier without changing what the
//     test exercises.
//   - Release is idempotent (sync.Once); after Release every future
//     Embed/EmbedOne call returns without blocking. Blocked callers
//     unblock immediately.
//
// # Race-detector posture
//
//   - The release channel is closed exactly once inside sync.Once, so
//     concurrent Release + Embed callers race-cleanly.
//   - Call counters use sync/atomic; ordering across counters is not
//     defined and callers must not rely on it.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/gabemahoney/recall/internal/core"
)

// BlockingEmbedder wraps a core.Embedder with a channel-gated pause
// on Embed / EmbedOne. Zero value is invalid; construct via
// NewBlockingEmbedder.
type BlockingEmbedder struct {
	inner core.Embedder

	releaseOnce sync.Once
	release     chan struct{}

	embedCalls    atomic.Int64
	embedOneCalls atomic.Int64
}

// NewBlockingEmbedder wraps inner and returns a BlockingEmbedder in
// the blocked state — Embed and EmbedOne park until Release is
// called (or ctx is cancelled). Panics on nil inner: passing a nil
// inner is a caller bug and every legitimate test knows its inner
// embedder at construction time.
func NewBlockingEmbedder(inner core.Embedder) *BlockingEmbedder {
	if inner == nil {
		panic("testkit.NewBlockingEmbedder: nil inner embedder")
	}
	return &BlockingEmbedder{
		inner:   inner,
		release: make(chan struct{}),
	}
}

// Release unblocks every currently-parked and every future
// Embed/EmbedOne call. Idempotent; safe from any goroutine.
func (b *BlockingEmbedder) Release() {
	b.releaseOnce.Do(func() { close(b.release) })
}

// EmbedCalls returns the total number of Embed invocations observed
// (including calls that ultimately failed on ctx cancellation).
func (b *BlockingEmbedder) EmbedCalls() int64 { return b.embedCalls.Load() }

// EmbedOneCalls returns the total number of EmbedOne invocations
// observed (including calls that ultimately failed on ctx cancellation).
func (b *BlockingEmbedder) EmbedOneCalls() int64 { return b.embedOneCalls.Load() }

// wait blocks until Release or ctx.Done. Returns nil on Release and
// ctx.Err on cancellation.
func (b *BlockingEmbedder) wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("testkit.BlockingEmbedder: nil context")
	}
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Embed satisfies core.Embedder. Blocks on the gate before
// delegating to the inner embedder.
func (b *BlockingEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	b.embedCalls.Add(1)
	if err := b.wait(ctx); err != nil {
		return nil, err
	}
	return b.inner.Embed(ctx, texts)
}

// EmbedOne satisfies core.Embedder. Blocks on the gate before
// delegating to the inner embedder.
func (b *BlockingEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	b.embedOneCalls.Add(1)
	if err := b.wait(ctx); err != nil {
		return nil, err
	}
	return b.inner.EmbedOne(ctx, text)
}

// Probe satisfies core.Embedder. Delegated directly — not gated (see
// the package comment for why).
func (b *BlockingEmbedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	return b.inner.Probe(ctx)
}
