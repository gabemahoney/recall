package core

// The Topic alias add and alias remove operations (SR-1.3, SR-1.4, SR-3.1,
// SR-4.3 to SR-4.5, SR-5.1, SR-5.2, SR-5.6, SR-5.7, SR-7.1, SR-7.2, SR-7.4,
// SR-8.1, SR-8.2, SR-13.2, SR-14.1). Design: docs/architecture/topics.md.
//
// # What they do
//
// Alias add gives one of the acting owner's live Topics more keys, in the
// written form of the call that added them, after its existing keys and in
// call order. Alias remove takes keys away from one. Neither creates a Topic:
// a key that resolves to no live Topic gives `found: false`, empty outcomes
// and nothing written. When at least one key is added or removed the visible
// commit gives the Topic a new key version and rewrites its key document (the
// store's topic_keys.go), and no value row changes.
//
// # Results
//
// Both results are `{"found", "outcomes"}`. Alias add's outcomes, one per call
// position and compared by folded form: `added` at the first position of a
// new alias; `already_key` at every position of an alias that is already a key
// of this Topic in any casing; `duplicate_in_call` at every later position of a
// new alias. Alias remove's: `removed` at the first position of a key of the
// Topic that the call removed, `not_a_key` at every other position (a key of
// another Topic, which is never touched, an unknown key, and the second copy of
// a repeated key). The key used to address the Topic may be among the removed.
//
// # Two forms
//
// TopicAliasAdd and TopicAliasRemove are over an open store, the form serve's
// closure calls. TopicAliasAddStateDir and TopicAliasRemoveStateDir are over a
// state directory, the form the one-shot CLI calls: the caller is classified
// over the database opened read-only and the store is opened for writing only
// after tier 4 has passed (a failure to open it is tier 2). Both forms share
// one implementation after that point and reuse the caller classification and
// admin targeting of every Topic operation; an admin's alias add or alias remove
// names the owner it acts on (`owner`) exactly as the add does.
//
// # Order
//
// After the shared steps (tier 2 probe, tier 3 classification, tier 4 admin
// targeting) the operations check, in this order and stopping at the first
// error:
//
//	tier 5, in documented parameter order (key, aliases, owner, intent):
//	  1. key: `key: required`, else the internal/topickey rules;
//	  2. aliases: `aliases: none given` for no items, else the accumulator's
//	     lowest-position failure (the key rules at `aliases[<i>]`, found as the
//	     streaming check finds them for an item whose bytes were not kept);
//	  3. owner: the well-formed owner check;
//	  4. intent: accepted, with no effect;
//	tier 7, before any database work: the per-call limit.
//
// Alias remove checks nothing more of tiers 7 and 9: no size cap, bound, Topic
// cap, value cap or storage cap. In its visible commit it refuses, at tier 8, a
// call that would leave the Topic with no keys.
//
// Alias add's database-dependent checks run in the visible commit
// (checkTopicAliasAdd), on the facts the store read there, in SR-7's order:
//
//	tier 7: the key-size cap on each new alias by position, then the
//	  embedding bound once (the Topic's largest live value plus the key size the
//	  Topic would have after the call plus TopicEmbeddingOverhead), both leaving
//	  out the aliases that are already keys of another Topic;
//	tier 8: the key conflict, at the lowest position of an alias that is
//	  already a key of another Topic;
//	tier 9: the storage cap, counting the new aliases' bytes (no separators).
//
// An alias add that adds nothing (every alias already a key of the Topic)
// checks no cap, and the bound and the caps are checked only against what the
// call newly writes.
//
// A database failure at any point, a constraint failure, a lock wait past
// store.BusyTimeout and a cancelled context are the tier-2 error and leave
// nothing visible. No error, diagnostic or panic text holds a key, alias or
// owner byte (SR-13.2): a store error is dropped, never wrapped.
//
// # Staging
//
// An alias add naming more than store.TopicInlineAliasKeys (1,000) distinct
// folded keys, and one whose single commit reports store.ErrTopicMustStage (its
// reads would pass a read bound), is a staged write that stages nothing
// (SR-8.2). topicAliasAddStaged is the one place both are routed. Until the
// staged alias add exists it returns an internal error, errTopicAliasAddStaged,
// which has no catalogue text and is not reachable from any surface. Alias
// remove is always one commit and never stages.
//
// While another write of the owner holds its write lease, both operations wait
// for it (store.RetryTopicWrite, inside the store calls).

import (
	"context"
	"errors"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// The alias outcomes, one per call position (SR-5.2). Alias add also uses
// TopicOutcomeAdded and TopicOutcomeDuplicateInCall; alias remove also uses
// TopicOutcomeRemoved.
const (
	// TopicOutcomeAlreadyKey: the alias was already a key of the Topic, in
	// any casing.
	TopicOutcomeAlreadyKey = "already_key"
	// TopicOutcomeNotAKey: the listed key was not a key of the Topic (an
	// unknown key, a key of another Topic, or a repeat of an earlier
	// position), or the Topic was not found.
	TopicOutcomeNotAKey = "not_a_key"
)

// TopicAliasAddRequest is the alias add operation's request (SR-5.1). A
// parameter is supplied whenever it is present, the empty string included. Its
// common parameters are the embedded TopicRequest.
type TopicAliasAddRequest struct {
	TopicRequest

	// Key is the `key` parameter as given.
	Key string

	// KeySupplied reports whether `key` was supplied.
	KeySupplied bool

	// Aliases holds the call's alias items, fed by the binding to an
	// accumulator made by NewTopicAliasInput. Nil, or no items, is `aliases:
	// none given`.
	Aliases *TopicValueInput
}

// TopicAliasAddResult is the alias add result (SR-5.2): exactly the keys
// `found` and `outcomes`, in that order.
type TopicAliasAddResult struct {
	// Found is true when the key resolved to one of the owner's live Topics.
	Found bool `json:"found"`

	// Outcomes holds one outcome per call position, in call order; empty
	// (not null) when the Topic was not found.
	Outcomes []string `json:"outcomes"`
}

func (TopicAliasAddResult) isTopicResult() {}

// TopicAliasRemoveRequest is the alias remove operation's request (SR-5.1).
type TopicAliasRemoveRequest struct {
	TopicRequest

	// Key is the `key` parameter as given.
	Key string

	// KeySupplied reports whether `key` was supplied.
	KeySupplied bool

	// Aliases holds the call's key items (the `aliases` parameter), fed to an
	// accumulator made by NewTopicAliasInput. Nil, or no items, is `aliases:
	// none given`.
	Aliases *TopicValueInput
}

// TopicAliasRemoveResult is the alias remove result (SR-5.2): exactly the keys
// `found` and `outcomes`, in that order.
type TopicAliasRemoveResult struct {
	// Found is true when the key resolved to one of the owner's live Topics.
	Found bool `json:"found"`

	// Outcomes holds one outcome per call position, in call order; empty
	// (not null) when the Topic was not found.
	Outcomes []string `json:"outcomes"`
}

func (TopicAliasRemoveResult) isTopicResult() {}

// errTopicAliasAddStaged is what the staged alias add's routing point returns
// until the staged path exists: an internal error with no catalogue text.
var errTopicAliasAddStaged = errors.New("staged alias add is not available")

// TopicAliasAdd is the alias add operation over the open store s, the form
// serve's closure calls (see the file comment).
func TopicAliasAdd(ctx context.Context, s *store.Store, req TopicAliasAddRequest, opts ...TopicOption) (TopicAliasAddResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicAliasAddResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	return topicAliasAdd(ctx, s, cfg, pending, req)
}

// TopicAliasAddStateDir is the alias add operation over the database of
// stateDir, the form the one-shot CLI calls. The store is opened for writing
// only after tier 4 has passed; a failure to open it is the tier-2 error.
func TopicAliasAddStateDir(ctx context.Context, stateDir string, req TopicAliasAddRequest, opts ...TopicOption) (TopicAliasAddResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicAliasAddResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicAliasAddResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicAliasAdd(ctx, s, cfg, pending, req)
}

// TopicAliasRemove is the alias remove operation over the open store s, the
// form serve's closure calls (see the file comment).
func TopicAliasRemove(ctx context.Context, s *store.Store, req TopicAliasRemoveRequest, opts ...TopicOption) (TopicAliasRemoveResult, error) {
	cfg := newTopicConfig(opts)
	if s == nil || cfg.databaseDown(ctx) {
		return TopicAliasRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCaller(ctx, s, req.Caller)
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	return topicAliasRemove(ctx, s, pending, req)
}

// TopicAliasRemoveStateDir is the alias remove operation over the database of
// stateDir, the form the one-shot CLI calls. The store is opened for writing
// only after tier 4 has passed; a failure to open it is the tier-2 error.
func TopicAliasRemoveStateDir(ctx context.Context, stateDir string, req TopicAliasRemoveRequest, opts ...TopicOption) (TopicAliasRemoveResult, error) {
	cfg := newTopicConfig(opts)
	if cfg.databaseDown(ctx) {
		return TopicAliasRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	caller, err := cfg.deployment.ClassifyTopicCallerStateDir(ctx, stateDir, req.Caller)
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return TopicAliasRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	defer func() { _ = s.Close() }()
	return topicAliasRemove(ctx, s, pending, req)
}

// topicAliasItems is a call's alias items reduced to its distinct aliases, by
// folded form, in first-occurrence order.
type topicAliasItems struct {
	// keys are the distinct aliases, each in the written form of its first
	// occurrence; firstPos[d] is the call position of keys[d]'s first
	// occurrence.
	keys     []topickey.Key
	firstPos []int64
	// of maps a call position to its distinct index.
	of []int
}

// newTopicAliasItems runs the key pipeline over the call's retained items.
// Tier 5 has passed, so every item parses; a refusal here is a bug and is the
// tier-2 error.
func newTopicAliasItems(items [][]byte) (topicAliasItems, error) {
	a := topicAliasItems{of: make([]int, len(items))}
	seen := make(map[string]int, len(items))
	for pos, it := range items {
		k, err := topickey.Parse(topickey.AliasParam(pos), string(it))
		if err != nil {
			return topicAliasItems{}, ErrTopicDatabaseUnavailable // unreachable: the accumulator checked every item
		}
		d, ok := seen[k.Folded]
		if !ok {
			d = len(a.keys)
			seen[k.Folded] = d
			a.keys = append(a.keys, k)
			a.firstPos = append(a.firstPos, int64(pos))
		}
		a.of[pos] = d
	}
	return a, nil
}

// tier5Aliases is the `aliases` parameter's tier-5 check shared by both
// operations: `aliases: none given`, else the accumulator's lowest-position
// failure.
func tier5Aliases(in *TopicValueInput) error {
	if in != nil && !in.alias {
		// A value-mode accumulator would render values[<i>] texts for what
		// are aliases: a wiring defect, not a caller error, so it surfaces as
		// the tier-2 internal failure.
		return ErrTopicDatabaseUnavailable
	}
	if in == nil || in.Count() == 0 {
		return ErrTopicAliasesNoneGiven
	}
	if f := in.Failure(); f != nil {
		return f
	}
	return nil
}

// topicAliasAdd is the part both forms share: tier 5, tier 7 and the visible
// commit, once tier 4 has passed.
func topicAliasAdd(ctx context.Context, s *store.Store, cfg topicConfig, pending PendingTopicTarget, req TopicAliasAddRequest) (TopicAliasAddResult, error) {
	// Tier 5, in documented order: key, aliases, owner, intent.
	key, err := parseTopicKeyParam(req.Key, req.KeySupplied)
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	if err := tier5Aliases(req.Aliases); err != nil {
		return TopicAliasAddResult{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	// intent has no rule.

	// Tier 7, before any database work: the per-call limit.
	if req.Aliases.OverLimit() {
		return TopicAliasAddResult{}, TopicAliasesOverCallLimitError(req.Aliases.Total())
	}
	items, err := newTopicAliasItems(req.Aliases.Items())
	if err != nil {
		return TopicAliasAddResult{}, err
	}

	var refusal error
	res, err := s.AddTopicAliases(ctx, store.TopicAliasAddRequest{
		Owner:     target.Owner(),
		FoldedKey: key.Folded,
		Aliases:   storeAliasKeys(items.keys),
	}, func(f store.TopicAliasAddFacts) bool {
		refusal = checkTopicAliasAdd(cfg, items, f)
		return refusal == nil
	})
	switch {
	case err == nil:
	case errors.Is(err, store.ErrTopicAliasAddRefused) && refusal != nil:
		return TopicAliasAddResult{}, refusal
	case errors.Is(err, store.ErrTopicMustStage):
		return topicAliasAddStaged(ctx, s, cfg, target.Owner(), key, items)
	default:
		// A database failure, a constraint failure, a lock wait past the busy
		// timeout, a cancelled context: nothing is visible, and the store's
		// error is dropped (SR-13.2).
		return TopicAliasAddResult{}, ErrTopicDatabaseUnavailable
	}
	if !res.Found {
		return TopicAliasAddResult{Outcomes: []string{}}, nil
	}
	return TopicAliasAddResult{Found: true, Outcomes: items.addOutcomes(res.Class)}, nil
}

// topicAliasAddStaged is the one routing point of the alias add's staged
// path: both an alias add naming more than store.TopicInlineAliasKeys distinct
// folded keys and one whose commit would pass a read bound arrive here. The
// staged alias add does not exist yet, so it returns an internal error that no
// surface can reach and that holds no catalogue text.
func topicAliasAddStaged(_ context.Context, _ *store.Store, _ topicConfig, _ string, _ topickey.Key, _ topicAliasItems) (TopicAliasAddResult, error) {
	return TopicAliasAddResult{}, errTopicAliasAddStaged
}

// storeAliasKeys is the distinct aliases in the store's form.
func storeAliasKeys(keys []topickey.Key) []store.TopicAddKey {
	out := make([]store.TopicAddKey, len(keys))
	for i, k := range keys {
		out[i] = store.TopicAddKey{Written: k.Written, Folded: k.Folded}
	}
	return out
}

// addOutcomes builds the per-position outcomes from the class of each distinct
// alias: `added` at the first position of a new one, `duplicate_in_call` at
// each later position, `already_key` at every position of a key the Topic
// already has. A key of another Topic never reaches an outcome: the call was
// refused.
func (a topicAliasItems) addOutcomes(class []store.TopicAliasClass) []string {
	out := make([]string, len(a.of))
	for pos, d := range a.of {
		switch {
		case class[d] == store.TopicAliasOwnKey:
			out[pos] = TopicOutcomeAlreadyKey
		case a.firstPos[d] == int64(pos):
			out[pos] = TopicOutcomeAdded
		default:
			out[pos] = TopicOutcomeDuplicateInCall
		}
	}
	return out
}

// checkTopicAliasAdd is the alias add's checks inside the visible commit, on
// the facts the store read there, in SR-7's order: tier 7 (per-key cap by
// position, then the bound once), tier 8 (the key conflict), tier 9 (the
// storage cap). It returns the one error, or nil to proceed.
func checkTopicAliasAdd(cfg topicConfig, a topicAliasItems, f store.TopicAliasAddFacts) error {
	lim := cfg.limits

	// Tier 7: the key-size cap on each new alias, lowest position first, then
	// the bound once. Both leave out the aliases that are keys of another
	// Topic, and an alias the Topic already has is not new.
	var newBytes, newCount int64
	for d, k := range a.keys {
		if f.Class[d] != store.TopicAliasFree {
			continue
		}
		n := int64(len(k.Written))
		if n > lim.MaxKeyBytes {
			return TopicAliasTooLargeError(a.firstPos[d], n, lim.MaxKeyBytes)
		}
		newBytes += n
		newCount++
	}
	if newCount > 0 {
		if size := f.LargestValue + f.KeySize + newBytes + newCount + TopicEmbeddingOverhead; size > TopicEmbeddingBound {
			return TopicAliasesBoundError(size)
		}
	}

	// Tier 8: the key conflict, at the lowest position.
	for d := range a.keys {
		if f.Class[d] == store.TopicAliasOtherTopic {
			return TopicAliasConflictError(a.firstPos[d])
		}
	}

	// Tier 9, only against what the call newly writes.
	if newCount > 0 && f.Usage.BytesUsed+newBytes > lim.MaxStorageBytes {
		return TopicCapStorageError(f.Usage.BytesUsed, lim.MaxStorageBytes)
	}
	return nil
}

// topicAliasRemove is the part both forms share: tier 5, tier 7 and the
// visible commit, once tier 4 has passed.
func topicAliasRemove(ctx context.Context, s *store.Store, pending PendingTopicTarget, req TopicAliasRemoveRequest) (TopicAliasRemoveResult, error) {
	// Tier 5, in documented order: key, aliases, owner, intent.
	key, err := parseTopicKeyParam(req.Key, req.KeySupplied)
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	if err := tier5Aliases(req.Aliases); err != nil {
		return TopicAliasRemoveResult{}, err
	}
	target, err := pending.CheckOwner()
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	// intent has no rule.

	// Tier 7, before any database work: the per-call limit, and no other.
	if req.Aliases.OverLimit() {
		return TopicAliasRemoveResult{}, TopicAliasesOverCallLimitError(req.Aliases.Total())
	}
	items, err := newTopicAliasItems(req.Aliases.Items())
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}
	folded := make([]string, len(items.keys))
	for i, k := range items.keys {
		folded[i] = k.Folded
	}

	res, err := s.RemoveTopicAliases(ctx, store.TopicAliasRemoveRequest{
		Owner:     target.Owner(),
		FoldedKey: key.Folded,
		Keys:      folded,
	})
	switch {
	case err == nil:
	case errors.Is(err, store.ErrTopicAliasRemoveLastKey):
		return TopicAliasRemoveResult{}, ErrTopicAliasesLastKey
	default:
		// Nothing is visible; the store's error is dropped (SR-13.2).
		return TopicAliasRemoveResult{}, ErrTopicDatabaseUnavailable
	}
	if !res.Found {
		return TopicAliasRemoveResult{Outcomes: []string{}}, nil
	}
	return TopicAliasRemoveResult{Found: true, Outcomes: items.removeOutcomes(res.Removed)}, nil
}

// removeOutcomes builds the per-position outcomes from which distinct keys the
// Topic held and the call removed: the first position of such a key is
// `removed`, every other position `not_a_key`.
func (a topicAliasItems) removeOutcomes(removed []bool) []string {
	out := make([]string, len(a.of))
	for pos, d := range a.of {
		if removed[d] && a.firstPos[d] == int64(pos) {
			out[pos] = TopicOutcomeRemoved
		} else {
			out[pos] = TopicOutcomeNotAKey
		}
	}
	return out
}
