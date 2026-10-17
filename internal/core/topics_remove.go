package core

// The Topic remove and delete operations (SR-1.3, SR-1.4, SR-4.5, SR-5.1,
// SR-5.2, SR-5.4, SR-5.5, SR-7.1, SR-7.2, SR-7.4, SR-8.2, SR-13.2, SR-14.1).
// Design: docs/architecture/topics.md, section "Remove, delete and deferred
// physical work".
//
// # What they do
//
// Remove ensures exact values are absent from the addressed live Topic;
// removing its last live value deletes the Topic. Delete ensures the addressed
// Topic and all its keys are absent. Neither operation creates a Topic.
// Every remove position reports not_stored, including duplicates and missing
// Topics. Delete reports state absent, including an already missing Topic.
//
// # Two forms
//
// TopicRemove and TopicDelete are over an open store, the form serve's closure
// calls. TopicRemoveStateDir and TopicDeleteStateDir are over a state
// directory, the form the one-shot CLI calls: the caller is classified over
// the database opened read-only and the store is opened for writing only after
// tier 4 has passed (a failure to open it is tier 2). Both forms share one
// implementation after that point, and both reuse the caller classification and
// admin targeting of every Topic operation.
//
// # Order
//
// After the shared steps (tier 2 probe, tier 3 classification, tier 4 admin
// targeting) the operations check, in this order and stopping at the first
// error:
//
//	remove, tier 5 in documented parameter order (key, values, owner, intent):
//	  1. key: `key: required`, else the internal/topickey rules;
//	  2. values: `values: none given`, else the value accumulator's
//	     lowest-position failure (empty, not valid UTF-8, contains U+0000);
//	  3. owner: the well-formed owner check;
//	  4. intent: accepted, with no effect;
//	remove, tier 7: total text bytes, then supplied count, and nothing else;
//	delete, tier 5: key, then owner, then intent.
//
// No size cap, Topic cap, value cap, storage cap or embedding bound is checked
// by either: an owner over every lowered cap can remove and delete.
//
// # One commit, or staged
//
// A remove first attempts the store's single-transaction remove. A remove the
// store reports must stage (its lookups would pass the read bound) runs as the
// staged remove (topicRemoveStaged, topics_staged.go) on the owner's lease. The
// supplied-item limit prevents public calls from passing the store's count
// threshold, but read-bound fallback remains possible. The staged
// flow matches by the same by-bytes lookups and builds the result from the same
// outcomes, so results, outcomes and errors are identical (SR-8.2). Tier 5 and
// both per-call limits have passed before the choice, so no lease is taken for a
// call they refuse. Delete is always one transaction.
//
// A database failure at any point, a constraint failure, a lock wait past
// store.BusyTimeout and a cancelled context are the tier-2 error and leave
// nothing visible. No error, diagnostic or panic text holds a key, value or
// owner byte (SR-13.2): a store error is dropped, never wrapped.
//
// While another write of the owner holds its write lease, both forms wait for
// it (store.RetryTopicWrite, inside the store calls).

import (
	"context"
	"errors"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
)

const (
	TopicOutcomeNotStored = "not_stored"
	TopicStateAbsent      = "absent"
)

// TopicRemoveRequest is the remove operation's request (SR-5.1). A parameter
// is supplied whenever it is present, the empty string included. Its common
// parameters are the embedded TopicRequest.
type TopicRemoveRequest struct {
	TopicRequest

	// Key is the `key` parameter as given.
	Key string

	// KeySupplied reports whether `key` was supplied.
	KeySupplied bool

	// Values holds the call's value items, fed by the binding. Nil, or no
	// items, is `values: none given`.
	Values *TopicValueInput
}

// TopicRemoveResult confirms exact values are absent, in supplied order.
type TopicRemoveResult struct {
	Outcomes []string `json:"outcomes"`
}

func (TopicRemoveResult) isTopicResult() {}

// TopicDeleteRequest is the delete operation's request (SR-5.1).
type TopicDeleteRequest struct {
	TopicRequest

	// Key is the `key` parameter as given.
	Key string

	// KeySupplied reports whether `key` was supplied.
	KeySupplied bool
}

// TopicDeleteResult confirms the addressed Topic is absent.
type TopicDeleteResult struct {
	State string `json:"state"`
}

func (TopicDeleteResult) isTopicResult() {}

// TopicRemove is the remove operation over the open store s, the form
// serve's closure calls (see the file comment).
func TopicRemove(ctx context.Context, s *store.Store, req TopicRemoveRequest, opts ...TopicOption) (TopicRemoveResult, error) {
	ctx = topicwritecontrol.WithOperation(ctx, "remove")
	return runTopicCall(ctx, s, nil, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicRemoveResult, error) {
		pending, err := caller.Target(req.targeting())
		if err != nil {
			return TopicRemoveResult{}, err
		}
		return topicRemove(ctx, s, pending, req)
	})
}

// TopicRemoveStateDir is the remove operation over the database of stateDir,
// the form the one-shot CLI calls. The store is opened for writing only after
// tier 4 has passed; a failure to open it is the tier-2 error.
func TopicRemoveStateDir(ctx context.Context, stateDir string, req TopicRemoveRequest, opts ...TopicOption) (TopicRemoveResult, error) {
	ctx = topicwritecontrol.WithOperation(ctx, "remove")
	return runTopicCall(ctx, nil, &stateDir, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicRemoveResult, error) {
		pending, err := caller.Target(req.targeting())
		if err != nil {
			return TopicRemoveResult{}, err
		}
		s, err := store.Open(stateDir)
		if err != nil {
			return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
		}
		call.store, call.closeStore = s, true
		return topicRemove(ctx, s, pending, req)
	})
}

// TopicDelete is the delete operation over the open store s, the form
// serve's closure calls (see the file comment).
func TopicDelete(ctx context.Context, s *store.Store, req TopicDeleteRequest, opts ...TopicOption) (TopicDeleteResult, error) {
	ctx = topicwritecontrol.WithOperation(ctx, "delete")
	return runTopicCall(ctx, s, nil, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicDeleteResult, error) {
		pending, err := caller.Target(req.targeting())
		if err != nil {
			return TopicDeleteResult{}, err
		}
		return topicDelete(ctx, s, pending, req)
	})
}

// TopicDeleteStateDir is the delete operation over the database of stateDir,
// the form the one-shot CLI calls. The store is opened for writing only after
// tier 4 has passed; a failure to open it is the tier-2 error.
func TopicDeleteStateDir(ctx context.Context, stateDir string, req TopicDeleteRequest, opts ...TopicOption) (TopicDeleteResult, error) {
	ctx = topicwritecontrol.WithOperation(ctx, "delete")
	return runTopicCall(ctx, nil, &stateDir, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicDeleteResult, error) {
		pending, err := caller.Target(req.targeting())
		if err != nil {
			return TopicDeleteResult{}, err
		}
		s, err := store.Open(stateDir)
		if err != nil {
			return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
		}
		call.store, call.closeStore = s, true
		return topicDelete(ctx, s, pending, req)
	})
}

// parseTopicKeyParam is tier 5's `key` check shared by every operation that
// takes one key: `key: required` when not supplied, else the
// internal/topickey rules.
func parseTopicKeyParam(key string, supplied bool) (topickey.Key, error) {
	if !supplied {
		return topickey.Key{}, ErrTopicKeyRequired
	}
	k, err := topickey.Parse(topickey.ParamKey, key)
	if err != nil {
		var ke *topickey.Error
		if errors.As(err, &ke) {
			if te := TopicKeyError(ke.Rule); te != nil {
				return topickey.Key{}, te
			}
		}
		return topickey.Key{}, ErrTopicDatabaseUnavailable // unreachable: Parse refuses only with a rule
	}
	return k, nil
}

// topicRemove is the part both forms share: tier 5, tier 7 and the visible
// commit, once tier 4 has passed.
func topicRemove(ctx context.Context, s *store.Store, pending PendingTopicTarget, req TopicRemoveRequest) (TopicRemoveResult, error) {
	// Tier 5, in documented order: key, values, owner, intent.
	key, err := parseTopicKeyParam(req.Key, req.KeySupplied)
	if err != nil {
		return TopicRemoveResult{}, err
	}
	if req.Values == nil || req.Values.Count() == 0 {
		return TopicRemoveResult{}, ErrTopicValuesNoneGiven
	}
	if f := req.Values.Failure(); f != nil {
		return TopicRemoveResult{}, f
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicRemoveResult{}, err
	}
	// intent has no rule.

	// Tier 7, before any database work: text bytes, then supplied items.
	if req.Values.OverLimit() {
		return TopicRemoveResult{}, TopicValuesOverCallLimitError(req.Values.Total())
	}
	if req.Values.OverItemLimit() {
		return TopicRemoveResult{}, TopicValuesOverItemLimitError(req.Values.Count())
	}

	rem := newTopicAddValues(req.Values.Items())
	_, err = s.RemoveTopicValues(ctx, store.TopicRemoveRequest{
		Owner:     target.Owner(),
		FoldedKey: key.Folded,
		Values:    rem.distinct,
	})
	switch {
	case err == nil:
	case errors.Is(err, store.ErrTopicMustStage):
		return topicRemoveStaged(ctx, s, target.Owner(), key, rem)
	default:
		// A database failure, a constraint failure, a lock wait past the
		// busy timeout, a cancelled context: nothing is visible, and the
		// store's error is dropped (SR-13.2).
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	return TopicRemoveResult{Outcomes: topicStateOutcomes(rem.count, TopicOutcomeNotStored)}, nil
}

// topicDelete is the part both forms share: tier 5 and the visible commit,
// once tier 4 has passed.
func topicDelete(ctx context.Context, s *store.Store, pending PendingTopicTarget, req TopicDeleteRequest) (TopicDeleteResult, error) {
	// Tier 5, in documented order: key, owner, intent.
	key, err := parseTopicKeyParam(req.Key, req.KeySupplied)
	if err != nil {
		return TopicDeleteResult{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicDeleteResult{}, err
	}
	// intent has no rule.

	_, err = s.DeleteTopic(ctx, store.TopicDeleteRequest{Owner: target.Owner(), FoldedKey: key.Folded})
	if err != nil {
		// Nothing is visible; the store's error is dropped (SR-13.2).
		return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
	}
	return TopicDeleteResult{State: TopicStateAbsent}, nil
}
