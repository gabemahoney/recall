package core

// The Topic add operation (SR-1.3, SR-1.4, SR-3.1, SR-3.3, SR-3.4, SR-4.3
// to SR-4.5, SR-5.1 to SR-5.3, SR-7.1, SR-7.2, SR-7.4, SR-8.2, SR-13.2,
// SR-14.1). Design: docs/architecture/topics.md.
//
// # What an add does
//
// An add stores values under a key in the acting owner's Topics. The key
// resolves, by folded form, to one of the owner's live Topics; when none
// does, the add creates a Topic with the key's written form as its display
// key, subject to the Topic cap. Adding through any key of a live Topic
// adds to it, is not subject to the Topic cap and never changes its display
// key. Newly stored values take positions after the Topic's counter, in
// call order. The call never embeds: its values stay pending.
//
// # Outcomes
//
// Values are distinct by exact bytes. Every call position gets one outcome
// (TopicOutcomeAdded, TopicOutcomeAlreadyPresent,
// TopicOutcomeDuplicateInCall): a value already live in the Topic reports
// already_present at every position it appears; a value new to the Topic
// is stored once and reports added at its first position and
// duplicate_in_call at every later one. `created` is true exactly when this
// call created the Topic.
//
// # All or nothing
//
// Any refusal rejects the whole call and nothing visible changes. The
// checks that depend on the Topic and the owner's usage (the key-size cap,
// the value-size cap, the embedding bound, the caps) run inside the visible
// commit, against the state that commit sees (SR-8.2), and only against
// what the add newly writes: an add made only of already-present values
// checks no cap.
//
// # Two forms
//
// TopicAdd is over an open store, the form serve's closure calls.
// TopicAddStateDir is over a state directory, the form the one-shot CLI
// calls: the deployment resolved read-only, the caller classified over the
// database opened read-only, and the store opened for writing only after
// tier 4 has passed. A failure to open it is tier 2. Both share one
// implementation after that point.
//
// # Order
//
// After the shared steps (tier 2 probe, tier 3 classification, tier 4
// admin targeting, as usage does) an add checks, in this order and stopping
// at the first error:
//
//	tier 5, in add's documented parameter order (key, values, owner, intent):
//	  1. key: `key: required` when not supplied, else the internal/topickey
//	     pipeline (empty, not valid UTF-8, control or format character);
//	  2. values: `values: none given` for no items, else the value
//	     accumulator's lowest-position failure (empty, not valid UTF-8,
//	     contains U+0000, in that order within one value);
//	  3. owner: the well-formed owner check (PendingTopicTarget.CheckOwner);
//	  4. intent: accepted, with no effect.
//	tier 7, before any database work: the per-call limit.
//	inside the visible commit, tier 7 then tier 9, in this order:
//	  the key-size cap (only when the add creates the Topic); then, per
//	  newly stored value in call order, the value-size cap and then the
//	  embedding bound (the value's bytes plus the Topic's whole key size
//	  plus TopicEmbeddingOverhead, whichever key the add used; for a Topic
//	  the add creates, the key size is the new key's bytes); then the Topic
//	  cap (only when creating), the value cap, the storage cap (which counts
//	  a created key's bytes).
//
// A database failure at any point, a constraint failure, a lock wait past
// store.BusyTimeout and a cancelled context are the tier-2 error and leave
// nothing visible. No error, diagnostic or panic text holds a key, value or
// owner byte (SR-13.2): a store error is dropped, never wrapped.
//
// # Staging
//
// An add of more than store.TopicInlineAddValues (500) distinct values, and
// one the store reports must stage (its reads would pass a read bound),
// cannot commit in one visible commit. This file has no staged path:
// topicAddMustStage is its one stand-in, which answers both with the tier-2
// error. It is a placeholder, not the final must-stage report.
//
// # Liveness
//
// Which values count as already present, and so which count against the
// caps, is decided in the store by its one liveness definition
// (internal/store/topic_live.go); this file holds no liveness rule.

import (
	"context"
	"errors"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// The add outcomes, one per call position (SR-5.2).
const (
	// TopicOutcomeAdded: the value was new to the Topic and this position
	// is its first in the call; it is stored.
	TopicOutcomeAdded = "added"
	// TopicOutcomeAlreadyPresent: the value was already live in the Topic.
	TopicOutcomeAlreadyPresent = "already_present"
	// TopicOutcomeDuplicateInCall: the value was new to the Topic and
	// repeated an earlier position of the call.
	TopicOutcomeDuplicateInCall = "duplicate_in_call"
)

// TopicAddRequest is the add operation's request (SR-5.1). A parameter is
// supplied whenever it is present, the empty string included. Its common
// parameters (the caller's declaration, `owner`, `intent`) are the embedded
// TopicRequest; the bindings fill them exactly as for usage.
type TopicAddRequest struct {
	TopicRequest

	// Key is the `key` parameter as given.
	Key string

	// KeySupplied reports whether `key` was supplied.
	KeySupplied bool

	// Values holds the call's value items, fed by the binding. Nil, or no
	// items, is `values: none given`.
	Values *TopicValueInput
}

// TopicAddResult is the add result (SR-5.2): exactly the two keys
// `created` and `outcomes`, in that order, with no position, request id,
// timestamp or internal ID.
type TopicAddResult struct {
	// Created is true exactly when this call created the Topic.
	Created bool `json:"created"`

	// Outcomes holds one outcome per call position, in call order.
	Outcomes []string `json:"outcomes"`
}

func (TopicAddResult) isTopicResult() {}

// TopicAdd is the add operation over the open store s, the form serve's
// closure calls (see the file comment). It stores the request's values
// under its key in the acting owner's Topics, or returns the one TopicError
// of the earliest tier that applies, changing nothing. It never embeds.
func TopicAdd(ctx context.Context, s *store.Store, req TopicAddRequest, opts ...TopicOption) (TopicAddResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicAddResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicAddResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAddResult{}, err
	}
	return topicAdd(ctx, s, cfg, pending, req)
}

// TopicAddStateDir is the add operation over the database of stateDir, the
// form the one-shot CLI calls. The store is opened for writing only after
// tier 4 has passed; a failure to open it is the tier-2 error.
func TopicAddStateDir(ctx context.Context, stateDir string, req TopicAddRequest, opts ...TopicOption) (TopicAddResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicAddResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicAddResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAddResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicAddResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicAdd(ctx, s, cfg, pending, req)
}

// topicAdd is the part both forms share: tier 5, tier 7 and the visible
// commit, once tier 4 has passed.
func topicAdd(ctx context.Context, s *store.Store, cfg topicConfig, pending PendingTopicTarget, req TopicAddRequest) (TopicAddResult, error) {
	// Tier 5, in documented order: key, values, owner, intent.
	if !req.KeySupplied {
		return TopicAddResult{}, ErrTopicKeyRequired
	}
	key, err := topickey.Parse(topickey.ParamKey, req.Key)
	if err != nil {
		var ke *topickey.Error
		if errors.As(err, &ke) {
			if te := TopicKeyError(ke.Rule); te != nil {
				return TopicAddResult{}, te
			}
		}
		return TopicAddResult{}, ErrTopicDatabaseUnavailable // unreachable: Parse refuses only with a rule
	}
	if req.Values == nil || req.Values.Count() == 0 {
		return TopicAddResult{}, ErrTopicValuesNoneGiven
	}
	if f := req.Values.Failure(); f != nil {
		return TopicAddResult{}, f
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicAddResult{}, err
	}
	// intent has no rule.

	// Tier 7, before any database work.
	if req.Values.OverLimit() {
		return TopicAddResult{}, TopicValuesOverCallLimitError(req.Values.Total())
	}

	items := req.Values.Items()
	add := newTopicAddValues(items)
	if len(add.distinct) > store.TopicInlineAddValues {
		return TopicAddResult{}, topicAddMustStage()
	}

	var refusal error
	res, err := s.AddTopicValues(ctx, store.TopicAddRequest{
		Owner:  target.Owner(),
		Key:    store.TopicAddKey{Written: key.Written, Folded: key.Folded},
		Values: add.distinct,
	}, func(f store.TopicAddFacts) bool {
		refusal = checkTopicAdd(cfg, key, add, f)
		return refusal == nil
	})
	switch {
	case err == nil:
	case errors.Is(err, store.ErrTopicAddRefused) && refusal != nil:
		return TopicAddResult{}, refusal
	case errors.Is(err, store.ErrTopicMustStage):
		return TopicAddResult{}, topicAddMustStage()
	default:
		// A database failure, a constraint failure, a lock wait past the
		// busy timeout, a cancelled context: nothing is visible, and the
		// store's error is dropped (SR-13.2).
		return TopicAddResult{}, ErrTopicDatabaseUnavailable
	}
	return TopicAddResult{Created: res.Created, Outcomes: add.outcomes(res.Present)}, nil
}

// topicAddMustStage is the answer to an add that cannot commit in one
// visible commit. The staged path is a later Task's; until it lands the
// call fails as a store failure (tier 2), with no stand-in text.
func topicAddMustStage() error { return ErrTopicDatabaseUnavailable }

// topicAddValues is a call's items reduced to its distinct values, by exact
// bytes, in first-occurrence order.
type topicAddValues struct {
	// distinct are the distinct values; firstPos[d] is the call position of
	// distinct[d]'s first occurrence.
	distinct [][]byte
	firstPos []int64
	// of maps a call position to its distinct index.
	of []int
}

func newTopicAddValues(items [][]byte) topicAddValues {
	a := topicAddValues{of: make([]int, len(items))}
	seen := make(map[string]int, len(items))
	for pos, it := range items {
		d, ok := seen[string(it)]
		if !ok {
			d = len(a.distinct)
			seen[string(it)] = d
			a.distinct = append(a.distinct, it)
			a.firstPos = append(a.firstPos, int64(pos))
		}
		a.of[pos] = d
	}
	return a
}

// outcomes builds the per-position outcomes from which distinct values were
// already live in the Topic.
func (a topicAddValues) outcomes(present []bool) []string {
	out := make([]string, len(a.of))
	for pos, d := range a.of {
		switch {
		case present[d]:
			out[pos] = TopicOutcomeAlreadyPresent
		case a.firstPos[d] == int64(pos):
			out[pos] = TopicOutcomeAdded
		default:
			out[pos] = TopicOutcomeDuplicateInCall
		}
	}
	return out
}

// checkTopicAdd is the add's checks inside the visible commit, on the facts
// the store read there, in SR-7's order: tier 7, then tier 9. It returns
// the one error, or nil to proceed.
func checkTopicAdd(cfg topicConfig, key topickey.Key, a topicAddValues, f store.TopicAddFacts) error {
	lim := cfg.limits
	keyBytes := int64(len(key.Written))

	// Tier 7: the key-size cap, only on the key of a Topic the add creates.
	if f.Created && keyBytes > lim.MaxKeyBytes {
		return TopicKeyTooLargeError(keyBytes, lim.MaxKeyBytes)
	}
	// Then, per newly stored value in call order, the value-size cap and the
	// embedding bound.
	var newBytes int64
	for _, d := range f.NewValues {
		n := int64(len(a.distinct[d]))
		newBytes += n
		if n > lim.MaxValueBytes {
			return TopicValueTooLargeError(a.firstPos[d], n, lim.MaxValueBytes)
		}
		if size := n + f.TopicKeySize + TopicEmbeddingOverhead; size > TopicEmbeddingBound {
			return TopicValueBoundError(a.firstPos[d], size)
		}
	}

	// Tier 9, only against what the call newly writes: an add made only of
	// already-present values checks no cap.
	if len(f.NewValues) == 0 {
		return nil
	}
	if f.Created && f.Usage.TopicsUsed+1 > lim.MaxTopics {
		return TopicCapTopicsError(f.Usage.TopicsUsed, lim.MaxTopics)
	}
	if f.Usage.ValuesUsed+int64(len(f.NewValues)) > lim.MaxValues {
		return TopicCapValuesError(f.Usage.ValuesUsed, lim.MaxValues)
	}
	storage := newBytes
	if f.Created {
		storage += keyBytes
	}
	if f.Usage.BytesUsed+storage > lim.MaxStorageBytes {
		return TopicCapStorageError(f.Usage.BytesUsed, lim.MaxStorageBytes)
	}
	return nil
}
