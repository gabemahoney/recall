package testingester

// Deterministic scripted ingester (SR-2.1 test support).
//
// It consumes a pre-declared, ordered slice of ingest.Event values and
// emits them into the core-provided sink in that exact order. The
// slice can come from an in-memory constructor or from parsing a
// corpus file (see format.go). Two runs over the same slice against
// fresh state directories produce identical items, identical
// pending-work rows, and identical order — which is what the Task 4
// testkit and future acceptance suites rely on.
//
// No timing, no network, no randomness. The ingester never reads the
// wall clock — event timestamps come from the input.

import (
	"context"
	"fmt"
	"io"

	"github.com/gabemahoney/recall/internal/ingest"
)

// TestIngester replays a fixed event script through a Sink. It
// implements ingest.Ingester.
type TestIngester struct {
	events []ingest.Event
}

// New constructs a TestIngester from an in-memory event slice. The
// slice is copied so the caller can safely reuse or mutate their own
// backing array after construction — determinism must survive that.
func New(events []ingest.Event) *TestIngester {
	cp := make([]ingest.Event, len(events))
	copy(cp, events)
	return &TestIngester{events: cp}
}

// FromJSONL constructs a TestIngester by parsing a corpus stream in
// the format documented in format.go. This is the seam Task 4 will
// use to load its seed corpus.
func FromJSONL(r io.Reader) (*TestIngester, error) {
	events, err := ReadJSONL(r)
	if err != nil {
		return nil, err
	}
	return New(events), nil
}

// Events returns a copy of the script for inspection. Handy for tests
// that want to assert the ingester holds exactly what they built.
func (t *TestIngester) Events() []ingest.Event {
	out := make([]ingest.Event, len(t.events))
	copy(out, t.events)
	return out
}

// Run emits each event through sink in declared order. It stops at
// the first sink error and returns it wrapped with the failing event
// index so a broken corpus is easy to bisect. Respects ctx
// cancellation between events.
func (t *TestIngester) Run(ctx context.Context, sink ingest.Sink) error {
	if sink == nil {
		return fmt.Errorf("testingester: nil sink")
	}
	for i, ev := range t.events {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if err := sink.Emit(ctx, ev); err != nil {
			return fmt.Errorf("testingester: event %d (%s): %w", i, ev.Kind, err)
		}
	}
	return nil
}

// Compile-time interface check.
var _ ingest.Ingester = (*TestIngester)(nil)
