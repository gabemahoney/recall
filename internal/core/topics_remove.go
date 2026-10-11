package core

// The Topic remove and delete operations (SR-1.3, SR-1.4, SR-4.5, SR-5.1,
// SR-5.2, SR-5.4, SR-5.5, SR-7.1, SR-7.2, SR-7.4, SR-8.2, SR-13.2, SR-14.1).
// Design: docs/architecture/topics.md, section "Remove, delete and deferred
// physical work".
//
// # What they do
//
// Remove takes values out of one of the acting owner's live Topics, matching
// each by exact bytes among the Topic's live values. Removing the Topic's
// last live value deletes the Topic in the same commit (`deleted: true`).
// Delete deletes a Topic, through any of its keys, with every key and value.
// Neither creates anything: a key that resolves to no live Topic gives
// `found: false` and nothing is written.
//
// # Results
//
// RemoveResult is `{"found", "deleted", "outcomes"}`: one outcome per call
// position, `removed` for the first position of a value the call removed and
// `not_present` at every other position (a repeated value after its first
// position, a value the Topic does not hold, and every position when the Topic
// is not found). DeleteResult is `{"found", "values_removed"}`: the live value
// count the Topic held, 0 when it is not found. Deleting twice gives the same
// end state.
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
//	remove, tier 7: the per-call limit, and nothing else;
//	delete, tier 5: key, then owner, then intent.
//
// No size cap, Topic cap, value cap, storage cap or embedding bound is checked
// by either: an owner over every lowered cap can remove and delete.
//
// # One commit, or staged
//
// A remove of at most store.TopicInlineRemoveValues (1,000) distinct values
// is the store's single-transaction remove. More than that, and a remove the
// store reports must stage (its lookups would pass the read bound), need the
// staged remove, which core does not have: those calls return
// errTopicRemoveStagedUnavailable, an internal error with no text from the
// catalogue, which no surface reaches. Delete is always one transaction.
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
)

// The remove outcomes, one per call position (SR-5.2).
const (
	// TopicOutcomeRemoved: the value was live in the Topic, this position is
	// its first in the call, and it is removed.
	TopicOutcomeRemoved = "removed"
	// TopicOutcomeNotPresent: the value was not live in the Topic, or
	// repeated an earlier position of the call, or the Topic was not found.
	TopicOutcomeNotPresent = "not_present"
)

// errTopicRemoveStagedUnavailable is returned for a remove that must stage,
// which core has no way to do. Internal: it holds no catalogue text and is
// unreachable from any surface.
var errTopicRemoveStagedUnavailable = errors.New("core: staged Topic remove is not available yet")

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

// TopicRemoveResult is the remove result (SR-5.2): exactly the keys `found`,
// `deleted` and `outcomes`, in that order.
type TopicRemoveResult struct {
	// Found is true when the key resolved to one of the owner's live Topics.
	Found bool `json:"found"`

	// Deleted is true when the call removed the Topic's last live value and
	// so deleted the Topic.
	Deleted bool `json:"deleted"`

	// Outcomes holds one outcome per call position, in call order.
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

// TopicDeleteResult is the delete result (SR-5.2): exactly the keys `found`
// and `values_removed`, in that order.
type TopicDeleteResult struct {
	// Found is true when the key resolved to one of the owner's live Topics.
	Found bool `json:"found"`

	// ValuesRemoved is the number of live values the Topic held.
	ValuesRemoved int64 `json:"values_removed"`
}

func (TopicDeleteResult) isTopicResult() {}

// TopicRemove is the remove operation over the open store s, the form
// serve's closure calls (see the file comment).
func TopicRemove(ctx context.Context, s *store.Store, req TopicRemoveRequest, opts ...TopicOption) (TopicRemoveResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicRemoveResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicRemoveResult{}, err
	}
	return topicRemove(ctx, s, pending, req)
}

// TopicRemoveStateDir is the remove operation over the database of stateDir,
// the form the one-shot CLI calls. The store is opened for writing only after
// tier 4 has passed; a failure to open it is the tier-2 error.
func TopicRemoveStateDir(ctx context.Context, stateDir string, req TopicRemoveRequest, opts ...TopicOption) (TopicRemoveResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicRemoveResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicRemoveResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicRemove(ctx, s, pending, req)
}

// TopicDelete is the delete operation over the open store s, the form
// serve's closure calls (see the file comment).
func TopicDelete(ctx context.Context, s *store.Store, req TopicDeleteRequest, opts ...TopicOption) (TopicDeleteResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicDeleteResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicDeleteResult{}, err
	}
	return topicDelete(ctx, s, pending, req)
}

// TopicDeleteStateDir is the delete operation over the database of stateDir,
// the form the one-shot CLI calls. The store is opened for writing only after
// tier 4 has passed; a failure to open it is the tier-2 error.
func TopicDeleteStateDir(ctx context.Context, stateDir string, req TopicDeleteRequest, opts ...TopicOption) (TopicDeleteResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicDeleteResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicDeleteResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicDelete(ctx, s, pending, req)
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

	// Tier 7, before any database work: the per-call limit, and no other.
	if req.Values.OverLimit() {
		return TopicRemoveResult{}, TopicValuesOverCallLimitError(req.Values.Total())
	}

	rem := newTopicAddValues(req.Values.Items())
	if len(rem.distinct) > store.TopicInlineRemoveValues {
		return TopicRemoveResult{}, errTopicRemoveStagedUnavailable
	}
	res, err := s.RemoveTopicValues(ctx, store.TopicRemoveRequest{
		Owner:     target.Owner(),
		FoldedKey: key.Folded,
		Values:    rem.distinct,
	})
	switch {
	case err == nil:
	case errors.Is(err, store.ErrTopicMustStage):
		return TopicRemoveResult{}, errTopicRemoveStagedUnavailable
	default:
		// A database failure, a constraint failure, a lock wait past the
		// busy timeout, a cancelled context: nothing is visible, and the
		// store's error is dropped (SR-13.2).
		return TopicRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	return TopicRemoveResult{Found: res.Found, Deleted: res.Deleted, Outcomes: rem.removeOutcomes(res.Removed)}, nil
}

// removeOutcomes builds the per-position outcomes from which distinct values
// the Topic held live and the call removed: the first position of such a value
// is `removed`, every other position `not_present`.
func (a topicAddValues) removeOutcomes(removed []bool) []string {
	out := make([]string, len(a.of))
	for pos, d := range a.of {
		if removed[d] && a.firstPos[d] == int64(pos) {
			out[pos] = TopicOutcomeRemoved
		} else {
			out[pos] = TopicOutcomeNotPresent
		}
	}
	return out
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

	res, err := s.DeleteTopic(ctx, store.TopicDeleteRequest{Owner: target.Owner(), FoldedKey: key.Folded})
	if err != nil {
		// Nothing is visible; the store's error is dropped (SR-13.2).
		return TopicDeleteResult{}, ErrTopicDatabaseUnavailable
	}
	return TopicDeleteResult{Found: res.Found, ValuesRemoved: res.ValuesRemoved}, nil
}
