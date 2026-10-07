package core

// Unit-level pins for the surface-label QueryOption mechanics
// (SR-3.1, Task 1: internal/core/surface.go). Task 1's surface label
// has no observable query behavior yet — the query-log capture stage
// that reads it lands in Task 2 — so the ONLY honest test seam is the
// functional-option plumbing at the queryConfig level: does WithSurface
// stamp the field, does resolveSurface apply the reserved SurfaceDirect
// default when omitted, and does the option compose with the other
// config-mutating options without either side clobbering the other's
// field. This file deliberately asserts NONE of: query_log rows,
// capture writes, or per-surface end-to-end propagation (later Tasks).
//
// Surface constants are always referenced through the exported symbols
// (SurfaceDirect/SurfaceCLI/SurfaceREST/SurfaceMCP), never their string
// spellings, so a value rename ripples through the implementation and
// this file together rather than silently diverging.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
)

// applyOpts folds a QueryOption slice down onto a fresh queryConfig,
// mirroring the accumulation Query/resolveSurface perform, so a test can
// inspect the resolved field state directly.
func applyOpts(opts ...QueryOption) queryConfig {
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
}

// surfaceStubEmbedder is a do-nothing Embedder used only to prove
// WithEmbedder's field survives composition with WithSurface. Its
// methods are never called on this seam (option plumbing only).
type surfaceStubEmbedder struct{}

func (surfaceStubEmbedder) Embed(context.Context, []string) ([][]float32, error) {
	return nil, nil
}
func (surfaceStubEmbedder) EmbedOne(context.Context, string) ([]float32, error) {
	return nil, nil
}
func (surfaceStubEmbedder) Probe(context.Context) (ProbeResult, error) {
	return ProbeResult{}, nil
}

// surfaceStubChecker is a do-nothing AvailabilityChecker used only to
// prove WithAvailability's field survives composition with WithSurface.
type surfaceStubChecker struct{}

func (surfaceStubChecker) QueryRefusalReason(context.Context) (string, bool) {
	return "", false
}

func (surfaceStubChecker) QueryVerdict(context.Context) availability.QueryVerdict {
	return availability.QueryVerdict{}
}

// TestResolveSurfaceDefaultsToDirectWhenOmitted pins that a caller that
// threads NO WithSurface (in-process / test entry point) resolves to the
// reserved SurfaceDirect default rather than the empty zero value.
func TestResolveSurfaceDefaultsToDirectWhenOmitted(t *testing.T) {
	if got := resolveSurface(nil); got != SurfaceDirect {
		t.Fatalf("resolveSurface(nil) = %q, want SurfaceDirect (%q)", got, SurfaceDirect)
	}
	// Options present but none of them WithSurface must resolve the same
	// way — the default is about the surface field being unset, not about
	// an empty opts slice.
	got := resolveSurface([]QueryOption{WithEmbedder(surfaceStubEmbedder{})})
	if got != SurfaceDirect {
		t.Fatalf("resolveSurface(non-surface opts) = %q, want SurfaceDirect (%q)", got, SurfaceDirect)
	}
}

// TestResolveSurfaceEachConstant pins that supplying WithSurface with
// each exported binding constant resolves to exactly that label.
func TestResolveSurfaceEachConstant(t *testing.T) {
	cases := []struct {
		name string
		want Surface
	}{
		{"cli", SurfaceCLI},
		{"rest", SurfaceREST},
		{"mcp", SurfaceMCP},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// via resolveSurface (the SR-3.1 single resolution seam)
			if got := resolveSurface([]QueryOption{WithSurface(tc.want)}); got != tc.want {
				t.Fatalf("resolveSurface(WithSurface(%q)) = %q, want %q", tc.want, got, tc.want)
			}
			// and directly on the config field (the WithSurface mutation)
			if got := applyOpts(WithSurface(tc.want)).surface; got != tc.want {
				t.Fatalf("WithSurface(%q) stamped surface=%q, want %q", tc.want, got, tc.want)
			}
		})
	}
}

// TestSurfaceConstantsDistinctAndNonEmpty pins the closed value set:
// all four surface constants are non-empty and pairwise distinct, so no
// two logical bindings can collide on the same label and none collides
// with the empty zero value resolveSurface treats as "unset".
func TestSurfaceConstantsDistinctAndNonEmpty(t *testing.T) {
	all := map[string]Surface{
		"SurfaceDirect": SurfaceDirect,
		"SurfaceCLI":    SurfaceCLI,
		"SurfaceREST":   SurfaceREST,
		"SurfaceMCP":    SurfaceMCP,
	}
	seen := make(map[Surface]string, len(all))
	for name, s := range all {
		if s == "" {
			t.Errorf("%s is empty; every surface constant must be non-empty", name)
		}
		if prev, dup := seen[s]; dup {
			t.Errorf("%s and %s share value %q; surface constants must be distinct", prev, name, s)
		}
		seen[s] = name
	}
}

// TestWithSurfaceComposesWithEmbedder pins that WithSurface and
// WithEmbedder each mutate only their own field — neither order clobbers
// the other's. Embedder identity is compared, not behavior.
func TestWithSurfaceComposesWithEmbedder(t *testing.T) {
	emb := surfaceStubEmbedder{}
	for _, order := range []struct {
		name string
		opts []QueryOption
	}{
		{"surface-then-embedder", []QueryOption{WithSurface(SurfaceMCP), WithEmbedder(emb)}},
		{"embedder-then-surface", []QueryOption{WithEmbedder(emb), WithSurface(SurfaceMCP)}},
	} {
		t.Run(order.name, func(t *testing.T) {
			cfg := applyOpts(order.opts...)
			if cfg.surface != SurfaceMCP {
				t.Errorf("surface = %q, want SurfaceMCP (%q)", cfg.surface, SurfaceMCP)
			}
			if cfg.embedder != Embedder(emb) {
				t.Errorf("embedder field clobbered by WithSurface composition")
			}
		})
	}
}

// TestWithSurfaceComposesWithAvailability pins that WithSurface and
// WithAvailability each mutate only their own field regardless of order.
func TestWithSurfaceComposesWithAvailability(t *testing.T) {
	chk := surfaceStubChecker{}
	for _, order := range []struct {
		name string
		opts []QueryOption
	}{
		{"surface-then-availability", []QueryOption{WithSurface(SurfaceCLI), WithAvailability(chk)}},
		{"availability-then-surface", []QueryOption{WithAvailability(chk), WithSurface(SurfaceCLI)}},
	} {
		t.Run(order.name, func(t *testing.T) {
			cfg := applyOpts(order.opts...)
			if cfg.surface != SurfaceCLI {
				t.Errorf("surface = %q, want SurfaceCLI (%q)", cfg.surface, SurfaceCLI)
			}
			if cfg.availability != AvailabilityChecker(chk) {
				t.Errorf("availability field clobbered by WithSurface composition")
			}
		})
	}
}
