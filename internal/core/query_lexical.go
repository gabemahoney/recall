package core

// Lexical query dispatch (SR-5.1 lexical). The FTS5/BM25 primitive
// lives in the store; core's job here is (1) shape the store call from
// the shared Filter, (2) evaluate the pair predicates (metadata∪
// annotations) in Go — mirroring how core.Query handles browse's
// WithAnnotations path so there is one pair-evaluation site (SR-1.6),
// and (3) assemble SR-5.5 envelopes with the real relevance score and
// mode=lexical.
//
// Ordering / cap discipline: the store returns rows ranked best-first
// with an item-ID DESC tiebreak. Pair predicates can only *reject*
// rows; they never reorder, so the returned relevance order is
// preserved. K is applied AFTER pair filtering, matching browse's
// "cap after in-Go filtering" convention when pairs are present.

import (
	"context"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// queryLexical runs a text+lexical request. Called by Query when the
// resolved mode is RetrievalModeLexical; expects req.hasText() to be
// true (Query.resolveMode enforces this).
func queryLexical(ctx context.Context, s *store.Store, req QueryRequest) ([]coretype.Envelope, error) {
	k, err := validateK(req.K)
	if err != nil {
		return nil, err
	}

	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit mirrors browse: an After>Before filter
	// is valid but carries no items by construction.
	if req.Filter.TrivialEmpty() {
		return envelopes, nil
	}

	lf := store.ListFilter{
		Source:          req.Filter.source,
		Scope:           req.Filter.scope,
		After:           req.Filter.after,
		Before:          req.Filter.before,
		Author:          req.Filter.author,
		WithAnnotations: req.Filter.HasPairs(),
	}

	// Without pair predicates the store's LIMIT is the final cap. With
	// pair predicates we can't push a LIMIT: pairs are evaluated in Go
	// and might reject rows, so we read the full ranked population
	// (limit=0 → no LIMIT clause) and cap after filtering. Matches
	// browse's pair-predicate branch and honors SR-5.2: k is applied
	// against the filtered candidate population, never truncated before
	// pair filtering had a chance to reject non-matching rows above it.
	limit := k
	if req.Filter.HasPairs() {
		limit = 0
	}

	hits, err := s.LexicalSearch(ctx, req.Text, lf, limit)
	if err != nil {
		return nil, fmt.Errorf("core.queryLexical: lexical search: %w", err)
	}

	for _, h := range hits {
		if !req.Filter.matchesItem(h.Item) {
			continue
		}
		envelopes = append(envelopes, lexicalEnvelope(h))
		if len(envelopes) >= k {
			break
		}
	}
	return envelopes, nil
}

// lexicalEnvelope maps one store.LexicalHit to the SR-5.5 envelope for
// mode=lexical. Item-shaped like browse (one constituent = the item
// itself), but with a real BM25-derived score. E7 introduces chunk-
// shaped envelopes additively.
func lexicalEnvelope(h store.LexicalHit) coretype.Envelope {
	c := coretype.Constituent{
		ItemID:    h.Item.ID,
		SourceRef: h.Item.SourceRef,
	}
	constituents := []coretype.Constituent{c}
	return coretype.Envelope{
		Source:              h.Item.Source,
		Scope:               h.Item.Scope,
		Author:              h.Item.Author,
		Text:                h.Item.Text,
		Constituents:        constituents,
		Timestamp:           h.Item.Timestamp,
		Score:               h.Score,
		Mode:                coretype.RetrievalModeLexical,
		MatchedConstituents: []coretype.Constituent{c},
	}
}
