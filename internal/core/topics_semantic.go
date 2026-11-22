package core

// Semantic Topic search embeds one query per page, directly outside the
// background gate with truncation forbidden. Hybrid fuses this leg and the
// any-word lexical leg by reciprocal ranks (rrfK = 60). A value without a
// current-model vector participates only through lexical matching.
//
// Tier 6 follows all validation: semantic search off refuses before any
// embedding inputs are consulted. Otherwise a missing embedder, failed
// resolution, a down probe or no recorded model gives the unavailable refusal.
// Only a single-input rejection with HTTP 400, 413 or 422 means too long;
// status 0 describes an undecodable answer, so is unavailable like every
// other failure or malformed vector. Backend details never escape.
//
// Embedding precedes the read snapshot so a slow backend cannot hold it
// open. The subsequent snapshot re-reads the model and reads both legs and
// the not-yet-searchable count together. Design: docs/architecture/topics.md.

import (
	"context"
	"errors"
	"math"
	"slices"

	"github.com/gabemahoney/recall/internal/store"
)

// TopicEmbedderProbe reports current backend availability without embedding.
// Nil means no separate availability probe is configured.
type TopicEmbedderProbe func(context.Context) bool

// TopicSearchEmbedderResolver lazily resolves a backend for a state-directory
// search only after tier 5. Its errors are never exposed to the caller.
type TopicSearchEmbedderResolver func(context.Context) (Embedder, error)

// WithTopicSemanticSearch sets the semantic-search switch for search only.
// Omitted means on. Lexical search and other Topic operations ignore it.
func WithTopicSemanticSearch(enabled bool) TopicOption {
	return func(cfg *topicConfig) { cfg.semanticSearchOff = !enabled }
}

// WithTopicSearchEmbedder supplies interactive semantic/hybrid query inputs.
// Lexical search and other Topic operations never consult either input.
func WithTopicSearchEmbedder(e Embedder, probe TopicEmbedderProbe) TopicOption {
	return func(cfg *topicConfig) { cfg.searchEmbedder = e; cfg.searchEmbedderProbe = probe }
}

// WithTopicSearchEmbedderResolver supplies lazy state-directory resolution.
// Each embedding search resolves at most once, after all validation.
func WithTopicSearchEmbedderResolver(resolve TopicSearchEmbedderResolver) TopicOption {
	return func(cfg *topicConfig) { cfg.searchEmbedderResolver = resolve }
}

func topicQueryVector(ctx context.Context, cfg topicConfig, text string, readModel func() (store.TopicEmbeddingState, error)) ([]float32, error) {
	if cfg.semanticSearchOff {
		return nil, ErrTopicSemanticSearchOff
	}
	e := cfg.searchEmbedder
	if cfg.searchEmbedderResolver != nil {
		var err error
		e, err = cfg.searchEmbedderResolver(ctx)
		if err != nil {
			return nil, ErrTopicEmbedderUnavailable
		}
	}
	if e == nil || (cfg.searchEmbedderProbe != nil && !cfg.searchEmbedderProbe(ctx)) {
		return nil, ErrTopicEmbedderUnavailable
	}
	state, err := readModel()
	if err != nil {
		return nil, ErrTopicDatabaseUnavailable
	}
	if state.CurrentModel == "" {
		return nil, ErrTopicEmbedderUnavailable
	}
	// Use the batch method with exactly one input so wrong answer counts are
	// validated as well as dimensions. This remains a single interactive call.
	vectors, err := e.Embed(WithNoTruncation(ctx), []string{text})
	if err != nil {
		var rejected *BackendRejectedInputError
		if errors.As(err, &rejected) {
			switch rejected.StatusCode {
			case 400, 413, 422:
				return nil, ErrTopicQueryTooLong
			}
		}
		return nil, ErrTopicEmbedderUnavailable
	}
	if len(vectors) != 1 || len(vectors[0]) != store.EmbeddingDim {
		return nil, ErrTopicEmbedderUnavailable
	}
	for _, n := range vectors[0] {
		if math.IsNaN(float64(n)) || math.IsInf(float64(n), 0) {
			return nil, ErrTopicEmbedderUnavailable
		}
	}
	return vectors[0], nil
}

func topicSearchHitCompare(a, b store.TopicLexicalHit) int {
	if a.Score > b.Score {
		return -1
	}
	if a.Score < b.Score {
		return 1
	}
	if a.FoldedKey < b.FoldedKey {
		return -1
	}
	if a.FoldedKey > b.FoldedKey {
		return 1
	}
	if a.Position < b.Position {
		return -1
	}
	if a.Position > b.Position {
		return 1
	}
	return 0
}

// Topic number and visible position uniquely name a live value within the
// acting owner's snapshot, without exposing or depending on internal IDs.
type topicFusionKey struct{ topic, position int64 }

func fuseTopicRanks(semantic, lexical []store.TopicLexicalHit) []store.TopicLexicalHit {
	combined := make(map[topicFusionKey]store.TopicLexicalHit, len(semantic)+len(lexical))
	for _, leg := range [][]store.TopicLexicalHit{semantic, lexical} {
		for i, h := range leg {
			key := topicFusionKey{h.TopicNumber, h.Position}
			prior, ok := combined[key]
			if !ok {
				prior = h
				prior.Score = 0
			}
			prior.Score += 1 / (float64(rrfK) + float64(i+1))
			combined[key] = prior
		}
	}
	hits := make([]store.TopicLexicalHit, 0, len(combined))
	for _, h := range combined {
		hits = append(hits, h)
	}
	slices.SortFunc(hits, topicSearchHitCompare)
	return hits
}

func topicSearchEmbedding(ctx context.Context, plan topicSearchPlan, cfg topicConfig,
	readModel func() (store.TopicEmbeddingState, error), read func(store.TopicKNNQuery) (store.TopicKNNPage, error)) (TopicSearchResult, error) {
	vector, err := topicQueryVector(ctx, cfg, plan.text, readModel)
	if err != nil {
		return TopicSearchResult{}, err
	}
	depth := plan.paging.maxTotal
	if depth < math.MaxInt64 {
		depth++
	}
	page, err := read(store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{
		Owner: plan.owner, AllTopics: plan.allTopics, ByNumber: plan.byNumber, TopicNumber: plan.number, FoldedKey: plan.foldedKey,
		Text: plan.text, Depth: depth, Take: depth,
	}, Vector: vector, Hybrid: plan.mode == TopicSearchModeHybrid})
	if err != nil {
		return TopicSearchResult{}, ErrTopicDatabaseUnavailable
	}
	if page.Model == "" {
		return TopicSearchResult{}, ErrTopicEmbedderUnavailable
	}
	hits := page.Hits
	if plan.mode == TopicSearchModeHybrid {
		hits = fuseTopicRanks(hits, page.LexicalHits)
	}
	if int64(len(hits)) > depth {
		hits = hits[:depth]
	}
	if plan.resume {
		after := store.TopicLexicalHit{Score: plan.after.Score, FoldedKey: plan.after.FoldedKey, Position: plan.after.Position}
		hits = slices.DeleteFunc(hits, func(h store.TopicLexicalHit) bool { return topicSearchHitCompare(h, after) <= 0 })
	}
	result, err := topicSearchResult(plan, store.TopicLexicalPage{Found: page.Found, TopicNumber: page.TopicNumber, Hits: hits})
	if err != nil {
		return TopicSearchResult{}, err
	}
	result.NotYetSearchable = &page.NotYetSearchable
	return result, nil
}
