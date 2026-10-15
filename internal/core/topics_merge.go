package core

// Merge (SR-5.8) is one visible commit: the source keys follow the target's,
// byte-identical values collapse into the target's copies, and its other
// values follow at reserved positions. Reads apply any deferred placement at
// once. Before committing, core finishes earlier moves on both Topics in
// bounded spaced batches, without taking or waiting for a write lease.
// Missing/same-Topic results do no physical work and check no bound. A bound
// refusal can follow completion of earlier moves, which changes no visible
// result. Caps and size caps never participate in merge.
//
// Open-store and state-directory forms share validation in parameter order:
// into_key, from_key, owner, intent. Store failures are dropped in favor of
// the tier-2 catalogue entry. No surface is registered by this implementation.

import (
	"context"
	"errors"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// Merge outcomes and missing-parameter words (SR-5.2).
const (
	TopicOutcomeMerged    = "merged"
	TopicOutcomeSameTopic = "same_topic"
	TopicOutcomeNotFound  = "not_found"
	TopicMissingIntoKey   = "into_key"
	TopicMissingFromKey   = "from_key"
	TopicMissingBoth      = "both"
)

// TopicMergeRequest tracks presence separately: an empty key is supplied.
type TopicMergeRequest struct {
	TopicRequest
	IntoKey         string
	IntoKeySupplied bool
	FromKey         string
	FromKeySupplied bool
}

// TopicMergeResult is shared by both surfaces, with no internal identifier
// or position. Missing appears only for not_found; counts are zero otherwise.
type TopicMergeResult struct {
	Outcome         string `json:"outcome"`
	Missing         string `json:"missing,omitempty"`
	ValuesMoved     int64  `json:"values_moved"`
	ValuesCollapsed int64  `json:"values_collapsed"`
	KeysMoved       int64  `json:"keys_moved"`
}

func (TopicMergeResult) isTopicResult() {}

// TopicMerge runs merge over an open store, for serve.
func TopicMerge(ctx context.Context, s *store.Store, req TopicMergeRequest, opts ...TopicOption) (TopicMergeResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicMergeResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicMergeResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicMergeResult{}, err
	}
	return topicMerge(ctx, s, pending, req)
}

// TopicMergeStateDir classifies the caller read-only and opens for writing
// only after admin targeting has passed, like every Topic write operation.
func TopicMergeStateDir(ctx context.Context, stateDir string, req TopicMergeRequest, opts ...TopicOption) (TopicMergeResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicMergeResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicMergeResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicMergeResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicMergeResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicMerge(ctx, s, pending, req)
}

func parseTopicMergeKey(param, value string, supplied bool) (topickey.Key, error) {
	if !supplied {
		if param == topickey.ParamIntoKey {
			return topickey.Key{}, ErrTopicIntoKeyRequired
		}
		return topickey.Key{}, ErrTopicFromKeyRequired
	}
	key, err := topickey.Parse(param, value)
	if err != nil {
		var ke *topickey.Error
		if errors.As(err, &ke) {
			return topickey.Key{}, TopicMergeKeyError(param, ke.Rule)
		}
		return topickey.Key{}, ErrTopicDatabaseUnavailable
	}
	return key, nil
}

// Replaced by the shared staged-write flow in the next implementation Task;
// it remains internal until merge's surfaces ship.
var errTopicMergeStagingUnavailable = errors.New("topic merge staging is not available yet")

func topicMerge(ctx context.Context, s *store.Store, pending PendingTopicTarget, req TopicMergeRequest) (TopicMergeResult, error) {
	into, err := parseTopicMergeKey(topickey.ParamIntoKey, req.IntoKey, req.IntoKeySupplied)
	if err != nil {
		return TopicMergeResult{}, err
	}
	from, err := parseTopicMergeKey(topickey.ParamFromKey, req.FromKey, req.FromKeySupplied)
	if err != nil {
		return TopicMergeResult{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicMergeResult{}, err
	}
	write := store.TopicMergeRequest{Owner: target.Owner(), FoldedIntoKey: into.Folded, FoldedFromKey: from.Folded}
	for {
		if ctx.Err() != nil {
			return TopicMergeResult{}, ErrTopicDatabaseUnavailable
		}
		read, err := s.ReadTopicMerge(ctx, write)
		if err != nil {
			return TopicMergeResult{}, ErrTopicDatabaseUnavailable
		}
		if read.Outcome != "" {
			return TopicMergeResult{Outcome: read.Outcome, Missing: read.Missing}, nil
		}
		if read.FromValues > store.TopicInlineMergeValues {
			return TopicMergeResult{}, errTopicMergeStagingUnavailable
		}
		if len(read.Moves) > 0 {
			for _, move := range read.Moves {
				if _, err := s.RunTopicMergeBatch(ctx, move, store.TopicTxMergeEnd); err != nil {
					return TopicMergeResult{}, ErrTopicDatabaseUnavailable
				}
			}
			continue
		}
		var refusal error
		res, err := s.MergeTopics(ctx, write, func(f store.TopicMergeFacts) bool {
			if size := f.LargestValue + f.KeySize + TopicEmbeddingOverhead; size > TopicEmbeddingBound {
				refusal = TopicMergeBoundError(size)
			}
			return refusal == nil
		})
		switch {
		case errors.Is(err, store.ErrTopicMergeMoves):
			continue
		case errors.Is(err, store.ErrTopicMustStage):
			return TopicMergeResult{}, errTopicMergeStagingUnavailable
		case errors.Is(err, store.ErrTopicMergeRefused) && refusal != nil:
			return TopicMergeResult{}, refusal
		case err != nil:
			return TopicMergeResult{}, ErrTopicDatabaseUnavailable
		}
		return TopicMergeResult{Outcome: res.Outcome, Missing: res.Missing, ValuesMoved: res.ValuesMoved,
			ValuesCollapsed: res.ValuesCollapsed, KeysMoved: res.KeysMoved}, nil
	}
}
