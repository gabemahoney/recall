package core

// Browse-mode query entry point (SR-5.1 + SR-7.1). This function is
// THE query call every later mode extends — E2/E3/E4 (text), E6
// (recency), and beyond receive the same (Filter, k) shape and return
// the same []coretype.Envelope. Reshaping happens by adding fields to
// Envelope, not by adding a parallel entry point.
//
// # Discipline
//
//   - Browse touches ONLY the store (SR-9). No pending-work queue
//     read, no backend call, no FTS query. If the underlying store's
//     ListItems method is what materializes items, that is the only
//     persistence layer this function touches.
//   - Ordering: newest-first by document timestamp with a stable
//     item-ID tiebreak (SR-5.4 — deterministic even before E5's
//     pagination exists so that Epic never has to re-sort the world).
//     Documented direction: `ORDER BY timestamp DESC, id DESC`. For
//     two items with equal timestamps, the higher (later-inserted) ID
//     sorts first. Tests pin this direction.
//   - k semantics: default 8; k>50 rejected with a validation error;
//     empty candidate sets return an empty (non-nil) slice; smaller
//     candidate sets return all matches without padding.

import (
	"context"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	// DefaultK is the browse cap when the caller does not specify k.
	DefaultK = 8
	// MaxK is the hard upper bound (SR-5.1: k > 50 is rejected).
	MaxK = 50
)

// QueryRequest is the (Filter, k) shape every later mode extends. K==0
// means "use DefaultK"; explicit K must be in (0, MaxK].
type QueryRequest struct {
	Filter Filter
	K      int
}

// Query executes a browse request against the given open store and
// returns up to K envelopes, newest-first with stable item-ID tiebreak.
// It never returns nil — an empty result is a zero-length slice so
// JSON serializes as `[]`, not `null`.
func Query(ctx context.Context, s *store.Store, req QueryRequest) ([]coretype.Envelope, error) {
	k, err := validateK(req.K)
	if err != nil {
		return nil, err
	}

	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit: an After>Before filter is valid but
	// carries no items by construction. Skip the query entirely so we
	// don't burn a round-trip on a result we already know is empty.
	if req.Filter.TrivialEmpty() {
		return envelopes, nil
	}

	// Push first-class dimensions to the store; annotations are
	// fetched only when pair predicates need them. If there are pair
	// predicates we can't push a LIMIT to SQL yet (the pairs are
	// evaluated in Go and might reject rows), so we read all matches
	// and cap after filtering.
	lf := store.ListFilter{
		Source:          req.Filter.source,
		Scope:           req.Filter.scope,
		After:           req.Filter.after,
		Before:          req.Filter.before,
		Author:          req.Filter.author,
		WithAnnotations: req.Filter.HasPairs(),
	}
	if !req.Filter.HasPairs() {
		lf.Limit = k
	}

	items, err := s.ListItems(ctx, lf)
	if err != nil {
		return nil, fmt.Errorf("core.Query: list items: %w", err)
	}

	for _, it := range items {
		if !req.Filter.matchesItem(it) {
			continue
		}
		envelopes = append(envelopes, browseEnvelope(it))
		if len(envelopes) >= k {
			break
		}
	}
	return envelopes, nil
}

// QueryStateDir opens the store for stateDir, runs Query, and closes.
// This is the seam CLI binding uses so cmd/recall imports core rather
// than store (SR-7.1: cmd/ has zero store imports; grep-audited).
func QueryStateDir(ctx context.Context, stateDir string, req QueryRequest) ([]coretype.Envelope, error) {
	s, err := store.Open(stateDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return Query(ctx, s, req)
}

// validateK applies the k default + upper bound. Returned errors carry
// the flag name so the CLI can surface them without rewrapping.
func validateK(k int) (int, error) {
	if k == 0 {
		return DefaultK, nil
	}
	if k < 0 {
		return 0, fmt.Errorf("--k: must be >= 1")
	}
	if k > MaxK {
		return 0, fmt.Errorf("--k: must be <= %d (got %d)", MaxK, k)
	}
	return k, nil
}

// browseEnvelope maps one Item to the SR-5.5 envelope in its browse
// degenerate form: exactly one constituent (the item itself), score 0,
// mode "browse", matched_constituents == constituents.
func browseEnvelope(it coretype.Item) coretype.Envelope {
	c := coretype.Constituent{
		ItemID:    it.ID,
		SourceRef: it.SourceRef,
	}
	constituents := []coretype.Constituent{c}
	return coretype.Envelope{
		Source:              it.Source,
		Scope:               it.Scope,
		Author:              it.Author,
		Text:                it.Text,
		Constituents:        constituents,
		Timestamp:           it.Timestamp,
		Score:               0,
		Mode:                coretype.RetrievalModeBrowse,
		MatchedConstituents: []coretype.Constituent{c},
	}
}
