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

// lexicalLeg is the item lexical leg of one query, ranked at any depth by
// rank (the itemLegs contract, item_legs.go). Pure lexical mode builds it
// with anyToken=false, the AND path (E2 exact-token contract); hybrid's
// lexical leg builds it with anyToken=true, routing to LexicalSearchAny.
// The Mode label on emitted envelopes is RetrievalModeLexical in both
// cases — hybrid re-labels via fusion.
//
// Why the hybrid leg needs OR: RRF (SR-5.1) expects each leg to
// produce a ranked recall population that BM25 can order by
// token-overlap density. Pure lexical mode remains AND (E2 exact-token
// contract). Decision recorded on t2.o7w.id.ot.
//
// restr (the converted visibility decision) rides on the ListFilter, so
// the store applies it in the same WHERE as MATCH: invisible items are
// never ranked and never take a LIMIT or k slot.
type lexicalLeg struct {
	filter   Filter
	text     string
	lf       store.ListFilter
	anyToken bool
	// ranked caches the deepest store fetch, made with LIMIT rankedK (no
	// LIMIT on the pairs path). The ranking is a total order (score DESC,
	// item-ID DESC), so a shallower depth is a prefix of it and re-ranking
	// shallower reads nothing. full records that ranked is the whole
	// match set.
	ranked  []store.LexicalHit
	rankedK int
	full    bool
}

// newLexicalLeg builds the item lexical leg for req. It reads nothing;
// the store is queried by rank.
func newLexicalLeg(req QueryRequest, restr store.ConversationRestriction, anyToken bool) *lexicalLeg {
	return &lexicalLeg{
		filter: req.Filter,
		text:   req.Text,
		lf: store.ListFilter{
			Source:          req.Filter.source,
			Scope:           req.Filter.scope,
			After:           req.Filter.after,
			Before:          req.Filter.before,
			Author:          req.Filter.author,
			Authors:         req.Filter.storeAuthors(),
			WithAnnotations: req.Filter.HasPairs(),
			Conversations:   restr,
		},
		anyToken: anyToken,
	}
}

// rank returns the leg's top k matches as lexical envelopes, in ranking
// order, and whether they are every match (no deeper rank can return
// more).
func (l *lexicalLeg) rank(ctx context.Context, s *store.Store, k int) ([]coretype.Envelope, bool, error) {
	envelopes := make([]coretype.Envelope, 0)

	// Trivial-empty short-circuit mirrors browse: an After>Before filter
	// is valid but carries no items by construction.
	if l.filter.TrivialEmpty() {
		return envelopes, true, nil
	}

	if !l.full && k > l.rankedK {
		// Without pair predicates the store's LIMIT is the final cap. With
		// pair predicates we can't push a LIMIT: pairs are evaluated in Go
		// and might reject rows, so we read the full ranked population
		// (limit=0 → no LIMIT clause) and cap after filtering. Matches
		// browse's pair-predicate branch and honors SR-5.2: k is applied
		// against the filtered candidate population, never truncated before
		// pair filtering had a chance to reject non-matching rows above it.
		limit := k
		if l.filter.HasPairs() {
			limit = 0
		}
		var (
			hits []store.LexicalHit
			err  error
		)
		if l.anyToken {
			hits, err = s.LexicalSearchAny(ctx, l.text, l.lf, limit)
		} else {
			hits, err = s.LexicalSearch(ctx, l.text, l.lf, limit)
		}
		if err != nil {
			return nil, false, fmt.Errorf("core.lexicalLeg.rank: lexical search: %w", err)
		}
		l.ranked, l.rankedK = hits, k
		l.full = limit == 0 || len(hits) < limit
	}

	for _, h := range l.ranked {
		if !l.filter.matchesItem(h.Item) {
			continue
		}
		if len(envelopes) == k {
			// A (k+1)-th passing match exists.
			return envelopes, false, nil
		}
		envelopes = append(envelopes, lexicalEnvelope(h))
	}
	return envelopes, l.full, nil
}

// lexicalEnvelope maps one store.LexicalHit to the SR-5.5 envelope for
// mode=lexical. Constructs a singleton via the shared constructor in
// envelope.go; E7 folds singletons into chunk envelopes downstream when
// the underlying item belongs to a chunk (see chunkify.go).
func lexicalEnvelope(h store.LexicalHit) coretype.Envelope {
	return singleton(h.Item, h.Score, coretype.RetrievalModeLexical)
}
