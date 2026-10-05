package testkit

// Behavioral-test helpers for E7 chunk-envelope acceptance.
//
// The functions here are extraction points from the v3 behavioral test
// file — factored into testkit so a future acceptance addition (or a
// cross-surface E10 harness) can reuse the same helpers without a
// second copy-of-copies drift risk. Nothing here mutates production
// code paths; each helper reads envelopes / drives QueryPage.

import (
	"context"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// IsChunkEnvelope returns true iff env is a multi-item chunk envelope
// (SR-5.5). The wire-visible signal is a non-nil TimestampRange.
func IsChunkEnvelope(env coretype.Envelope) bool {
	return env.TimestampRange != nil
}

// EnvelopeExternalIDs projects an envelope's Constituents onto the
// caller-supplied internal-ID → external-ID map. Order-preserving.
func EnvelopeExternalIDs(env coretype.Envelope, extByID map[int64]string) []string {
	out := make([]string, 0, len(env.Constituents))
	for _, c := range env.Constituents {
		out = append(out, extByID[c.ItemID])
	}
	return out
}

// ExternalIDsByInternalID exposes the runner's internal helper so
// behavioral tests can build the same {int64 -> external-ID} map with
// a single call rather than iterating h.Items themselves.
func ExternalIDsByInternalID(h *Handle) map[int64]string {
	return externalIDsByInternalID(h)
}

// WalkAllPages calls core.QueryPage repeatedly on req, replaying the
// returned cursor until HasMore is false, and returns the concatenated
// []Page slice (in delivery order). A safety cap of maxPages prevents
// a runaway loop when the pagination engine regresses.
//
// The req Cursor MUST be empty on entry; WalkAllPages populates it on
// each subsequent call from the prior page's NextCursor.
//
// vis is the visibility decision every page is queried under (cursors
// carry none, SR-12.5). Pass OpenVisibility for an open walk.
func WalkAllPages(ctx context.Context, tb testing.TB, h *Handle, req core.PageRequest, vis core.Visibility, maxPages int, opts ...core.QueryOption) []*core.Page {
	tb.Helper()
	if req.Cursor != "" {
		tb.Fatalf("testkit.WalkAllPages: req.Cursor must be empty on entry")
	}
	if maxPages <= 0 {
		maxPages = 32
	}
	pages := make([]*core.Page, 0, 4)
	for i := 0; i < maxPages; i++ {
		p, err := core.QueryPage(ctx, h.Store, req, vis, opts...)
		if err != nil {
			tb.Fatalf("testkit.WalkAllPages: page %d: %v", i+1, err)
		}
		pages = append(pages, p)
		if !p.HasMore {
			return pages
		}
		if p.NextCursor == nil {
			tb.Fatalf("testkit.WalkAllPages: page %d has_more=true but NextCursor is nil", i+1)
		}
		req.Cursor = *p.NextCursor
	}
	tb.Fatalf("testkit.WalkAllPages: walked %d pages without terminating — likely a pagination regression", maxPages)
	return pages
}

// UnionEnvelopes concatenates every page's Results in delivery order.
// A convenience — behavioral tests inspect the union to assert
// SR-5.4 cross-page dedup invariants.
func UnionEnvelopes(pages []*core.Page) []coretype.Envelope {
	n := 0
	for _, p := range pages {
		n += len(p.Results)
	}
	out := make([]coretype.Envelope, 0, n)
	for _, p := range pages {
		out = append(out, p.Results...)
	}
	return out
}

// AssertNoChunkConstituentCoOccurrence sweeps envs for any singleton
// whose item ID is a constituent of a chunk envelope also present in
// envs. Returns "" on pass or a description of the first violation.
// Behavioral tests use this for SR-5.4 union-of-pages assertions.
func AssertNoChunkConstituentCoOccurrence(envs []coretype.Envelope, extByID map[int64]string) string {
	chunkConstituent := map[int64][]string{}
	for _, e := range envs {
		if !IsChunkEnvelope(e) {
			continue
		}
		label := EnvelopeExternalIDs(e, extByID)
		for _, c := range e.Constituents {
			chunkConstituent[c.ItemID] = label
		}
	}
	if len(chunkConstituent) == 0 {
		return ""
	}
	for i, e := range envs {
		if IsChunkEnvelope(e) {
			continue
		}
		if len(e.Constituents) == 0 {
			continue
		}
		id := e.Constituents[0].ItemID
		if label, hit := chunkConstituent[id]; hit {
			return fmt.Sprintf(
				"envelope[%d] (singleton %q) is a constituent of a co-present chunk [%v] — SR-5.4 dedup violated",
				i, extByID[id], label)
		}
	}
	return ""
}
