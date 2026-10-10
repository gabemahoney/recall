package core_test

// Tests: the no-truncation context option beside core.Embedder
// (SR-10.8; t3.f43.u8.18.g9): core.WithNoTruncation marks a context so
// embed calls on it forbid truncation, and core.NoTruncation reads the
// mark back.
//
// Covered: an unmarked context (background, nil, one carrying an
// unrelated true value) reports truncation allowed; a marked context
// reports no truncation; contexts derived from a marked one by
// cancellation, deadline, an unrelated value or context.WithoutCancel
// keep the mark, cancelled or not; marking a child leaves its parent
// unmarked; marking twice is harmless.
//
// Not covered here: what a backend does with the mark. The TEI client's
// request bytes on marked and unmarked calls are pinned in
// internal/embed/tei/client_test.go. The Embedder method set is pinned
// by each implementation's compile-time assertion, so no reflection
// over core.Embedder is done here.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

// unrelatedKey is a context key of this test's own, used to show that
// another value on the context neither sets nor clears the mark.
type unrelatedKey struct{}

func TestNoTruncation_ContextForms(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T) context.Context
		want  bool
	}{
		{
			name:  "background context allows truncation",
			build: func(*testing.T) context.Context { return context.Background() },
			want:  false,
		},
		{
			name:  "nil context allows truncation",
			build: func(*testing.T) context.Context { return nil },
			want:  false,
		},
		{
			name: "unrelated true value does not mark the context",
			build: func(*testing.T) context.Context {
				return context.WithValue(context.Background(), unrelatedKey{}, true)
			},
			want: false,
		},
		{
			name: "marked context forbids truncation",
			build: func(*testing.T) context.Context {
				return core.WithNoTruncation(context.Background())
			},
			want: true,
		},
		{
			name: "cancellable child of marked context keeps the mark",
			build: func(t *testing.T) context.Context {
				ctx, cancel := context.WithCancel(core.WithNoTruncation(context.Background()))
				t.Cleanup(cancel)
				return ctx
			},
			want: true,
		},
		{
			name: "cancelled child of marked context keeps the mark",
			build: func(*testing.T) context.Context {
				ctx, cancel := context.WithCancel(core.WithNoTruncation(context.Background()))
				cancel()
				return ctx
			},
			want: true,
		},
		{
			name: "deadline child of marked context keeps the mark",
			build: func(t *testing.T) context.Context {
				ctx, cancel := context.WithTimeout(core.WithNoTruncation(context.Background()), time.Hour)
				t.Cleanup(cancel)
				return ctx
			},
			want: true,
		},
		{
			name: "expired deadline child of marked context keeps the mark",
			build: func(t *testing.T) context.Context {
				ctx, cancel := context.WithDeadline(core.WithNoTruncation(context.Background()), time.Unix(0, 0))
				t.Cleanup(cancel)
				return ctx
			},
			want: true,
		},
		{
			name: "unrelated value child of marked context keeps the mark",
			build: func(*testing.T) context.Context {
				return context.WithValue(core.WithNoTruncation(context.Background()), unrelatedKey{}, false)
			},
			want: true,
		},
		{
			name: "WithoutCancel child of cancelled marked context keeps the mark",
			build: func(*testing.T) context.Context {
				marked, cancel := context.WithCancel(core.WithNoTruncation(context.Background()))
				cancel()
				return context.WithoutCancel(marked)
			},
			want: true,
		},
		{
			name: "parent of a marked child stays unmarked",
			build: func(t *testing.T) context.Context {
				parent, cancel := context.WithCancel(context.WithValue(context.Background(), unrelatedKey{}, true))
				t.Cleanup(cancel)
				child := core.WithNoTruncation(parent)
				if !core.NoTruncation(child) {
					t.Fatal("premise: marked child must report no truncation")
				}
				return parent
			},
			want: false,
		},
		{
			name: "marking twice forbids truncation",
			build: func(*testing.T) context.Context {
				return core.WithNoTruncation(core.WithNoTruncation(context.Background()))
			},
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := tc.build(t)
			if got := core.NoTruncation(ctx); got != tc.want {
				t.Fatalf("NoTruncation = %v, want %v", got, tc.want)
			}
		})
	}
}
