package core_test

// Scope: Topic alias add and alias remove, in core (Topics SRD SR-1.3, SR-1.4,
// SR-3.3, SR-4.3 to SR-4.5, SR-5.1, SR-5.2, SR-5.6, SR-5.7, SR-7.1, SR-7.2,
// SR-8.1, SR-10.6, SR-17.5). Every case runs on both core forms (talFormsTO:
// serve's open-store form and the CLI's state-directory form), acting as admin
// for a fresh owner over the enforced deployment of addEnvTO, with Topics
// seeded through core's add.
//
//   - TestTopicsAlias_OutcomesAndResultShape: the outcome of each call position
//     of both operations, found false with empty (not null) outcomes and no
//     write for an unknown key, and exactly the keys `found` and `outcomes`.
//   - TestTopicsAlias_KeyChangeGivesANewVersionAndRewritesTheDocument: every key
//     change takes a fresh version from the one counter and rewrites the one
//     key-document row; a call that changes no key changes neither; no value row
//     changes; usage equals the recomputed total.
//   - TestTopicsAlias_AnyKeyAddressesTheTopic: get, add, remove, delete and
//     search find the Topic by any of its keys, in any casing.
//   - TestTopicsAlias_SearchFollowsTheKeys: a new alias is matched by search at
//     once, a removed key no longer is.
//   - TestTopicsAlias_DisplayKeyPromotionAndTheLastKey: removing the display key
//     promotes the lowest remaining key; removing every key is refused.
//   - TestTopicsAlias_ConflictWithAnotherTopicsKey: an alias that is another
//     Topic's key in any casing is refused with the merge advice and nothing is
//     written; another owner's key is free.
//   - TestTopicsAlias_EmbeddingBound: the exact edge of the bound, and a key of
//     another Topic left out of it.
//   - TestTopicsAlias_KeySizeAndStorageCaps: the key-size cap on each new alias,
//     the storage cap on the new bytes only.
//   - TestTopicsAlias_PerCallLimitAndInlineAliasCount: the per-call limit (and
//     only it, for remove), exactly the inline alias count in one commit, and
//     repeats beyond it in one commit.
//   - TestTopicsAlias_MissingTopicOfAnOwnerWithTopicsChangesNothing: aliases
//     that would conflict or break a cap or the bound, addressed to a missing
//     Topic of an owner that has Topics, give found false and change nothing.
//   - TestTopicsAlias_NonASCIIWhiteSpaceAroundAnAliasIsTrimmed.
//   - TestTopicsAlias_IntentHasNoEffect.
//
// Not here: the error tiers' order (topics_errors_test.go), the identity matrix
// (topics_identity_test.go), isolation (topics_isolation_test.go) and the
// staged routing point, which Task 2 replaces. Every key, alias, value and
// figure comes from testkit or core's and the store's constants (SR-17.6).

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// talFormTO is one core form of alias add and alias remove, paired by index
// with addFormsTO.
type talFormTO struct {
	name   string
	add    func(ctx context.Context, e *addEnvTO, req core.TopicAliasAddRequest, opts ...core.TopicOption) (core.TopicAliasAddResult, error)
	remove func(ctx context.Context, e *addEnvTO, req core.TopicAliasRemoveRequest, opts ...core.TopicOption) (core.TopicAliasRemoveResult, error)
}

var talFormsTO = []talFormTO{
	{"open store",
		func(ctx context.Context, e *addEnvTO, req core.TopicAliasAddRequest, opts ...core.TopicOption) (core.TopicAliasAddResult, error) {
			return core.TopicAliasAdd(ctx, e.fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
		},
		func(ctx context.Context, e *addEnvTO, req core.TopicAliasRemoveRequest, opts ...core.TopicOption) (core.TopicAliasRemoveResult, error) {
			return core.TopicAliasRemove(ctx, e.fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
		}},
	{"state directory",
		func(ctx context.Context, e *addEnvTO, req core.TopicAliasAddRequest, opts ...core.TopicOption) (core.TopicAliasAddResult, error) {
			return core.TopicAliasAddStateDir(ctx, e.fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
		},
		func(ctx context.Context, e *addEnvTO, req core.TopicAliasRemoveRequest, opts ...core.TopicOption) (core.TopicAliasRemoveResult, error) {
			return core.TopicAliasRemoveStateDir(ctx, e.fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(e.d)}, opts...)...)
		}},
}

// talAdmin is the admin caller of every case.
func (e *addEnvTO) talAdmin() core.CallerDeclaration {
	return core.DeclareCaller(e.fx.secrets.admin.Reveal())
}

// talAddCall is an alias add by admin for owner on form f.
func (e *addEnvTO) talAddCall(f talFormTO, owner, key string, aliases []string, opts ...core.TopicOption) (core.TopicAliasAddResult, error) {
	req := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, aliases...)
	req.Owner, req.OwnerSupplied = owner, true
	return f.add(context.Background(), e, req, opts...)
}

// talRemoveCall is an alias remove by admin for owner on form f.
func (e *addEnvTO) talRemoveCall(f talFormTO, owner, key string, keys []string, opts ...core.TopicOption) (core.TopicAliasRemoveResult, error) {
	req := testkit.CoreTopicAliasRemoveRequest(e.talAdmin(), key, keys...)
	req.Owner, req.OwnerSupplied = owner, true
	return f.remove(context.Background(), e, req, opts...)
}

// talSeed creates owner's Topic with key, holding the alias fixture's value,
// and then gives it aliases.
func (e *addEnvTO) talSeed(t *testing.T, f talFormTO, owner, key string, aliases ...string) {
	t.Helper()
	e.rmSeedTO(t, owner, key, []byte(testkit.TopicAliasValue))
	if len(aliases) > 0 {
		e.talAdded(t, f, owner, key, aliases...)
	}
}

// talAdded runs an alias add that must add every alias (all distinct).
func (e *addEnvTO) talAdded(t *testing.T, f talFormTO, owner, key string, aliases ...string) {
	t.Helper()
	res, err := e.talAddCall(f, owner, key, aliases)
	if err != nil || !res.Found || len(res.Outcomes) != len(aliases) || slices.ContainsFunc(res.Outcomes, func(o string) bool { return o != core.TopicOutcomeAdded }) {
		t.Fatalf("premise: alias add of %d aliases = (%+v, %v), want every one added", len(aliases), res, err)
	}
}

// talSnapshot is everything an alias call may change, plus the value rows it
// may not.
type talSnapshot struct {
	state   testkit.TopicKeyState
	counter int64
	values  []string
	usage   store.TopicUsage
}

func (e *addEnvTO) talSnap(t *testing.T, owner, key string) talSnapshot {
	t.Helper()
	s := e.fx.h.Store
	return talSnapshot{
		state:   testkit.ReadTopicKeyState(t, s, owner, key),
		counter: testkit.TopicKeyVersionCounter(t, s),
		values:  testkit.TopicValueRowsOf(t, s, owner, key),
		usage:   e.usageTO(t, owner),
	}
}

// talWantUnchanged fails t when the snapshot of key's Topic is not what it was.
func (e *addEnvTO) talWantUnchanged(t *testing.T, what string, before talSnapshot, owner, key string) {
	t.Helper()
	if after := e.talSnap(t, owner, key); !reflect.DeepEqual(before, after) {
		t.Errorf("%s changed something:\nbefore %+v\nafter  %+v", what, before, after)
	}
}

// talWantRefusal checks err is exactly want (by errors.Is, byte for byte and by
// tier) and that its text echoes none of submitted nor any secret.
func (e *addEnvTO) talWantRefusal(t *testing.T, what string, err error, want *core.TopicError, submitted ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error, want %q", what, want.Error())
		return
	}
	if !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %q, want exactly %q", what, err.Error(), want.Error())
	}
	if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
		t.Errorf("%s: tier (%d, %v), want %d", what, tier, ok, want.Tier())
	}
	for _, s := range submitted {
		if s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("%s: the error text echoes a submitted key", what)
		}
	}
	testkit.AssertNoSecrets(t, what+" error", []byte(err.Error()), e.fx.secrets.admin)
}

// talGet is a get of key as admin for owner over the open store.
func (e *addEnvTO) talGet(t *testing.T, owner, key string) core.TopicGetResult {
	t.Helper()
	req := core.TopicGetRequest{TopicRequest: core.TopicRequest{Caller: e.talAdmin(), Owner: owner, OwnerSupplied: true}, Key: key, KeySupplied: true}
	res, err := core.TopicGet(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	return res
}

// talSearch is a lexical search of text as admin for owner over the open
// store, limited to the Topic of key when key is not empty.
func (e *addEnvTO) talSearch(t *testing.T, owner, text, key string) core.TopicSearchResult {
	t.Helper()
	req := core.TopicSearchRequest{
		TopicRequest: core.TopicRequest{Caller: e.talAdmin(), Owner: owner, OwnerSupplied: true},
		Text:         text, TextSupplied: true,
		Mode: core.TopicSearchModeLexical, ModeSupplied: true,
		Key: key, KeySupplied: key != "",
	}
	res, err := core.TopicSearch(context.Background(), e.fx.h.Store, req, core.WithTopicDeployment(e.d))
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	return res
}

func TestTopicsAlias_OutcomesAndResultShape(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	upperOwn := strings.ToUpper(key)
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, key, []byte(testkit.TopicAliasValue))

			res, err := e.talAddCall(f, owner, key, []string{
				testkit.TopicAliasPlatypus, testkit.TopicAliasPlatypusUpper, testkit.TopicAliasCapybara, upperOwn, testkit.TopicAliasPlatypus})
			want := []string{core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall, core.TopicOutcomeAdded, core.TopicOutcomeAlreadyKey, core.TopicOutcomeDuplicateInCall}
			if err != nil || !res.Found || !slices.Equal(res.Outcomes, want) {
				t.Fatalf("alias add = (%+v, %v), want found with outcomes %v", res, err, want)
			}
			raw := encodeResultTO(t, res)
			if got := topKeysTO(t, raw); !slices.Equal(got, testkit.TopicAliasResultKeys) {
				t.Errorf("alias add result keys %v, want exactly %v", got, testkit.TopicAliasResultKeys)
			}

			// Again: every alias is now a key of the Topic, in any casing.
			res, err = e.talAddCall(f, owner, key, []string{testkit.TopicAliasCapybara, testkit.TopicAliasPlatypusUpper, upperOwn})
			want = []string{core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey}
			if err != nil || !res.Found || !slices.Equal(res.Outcomes, want) {
				t.Errorf("repeated alias add = (%+v, %v), want outcomes %v", res, err, want)
			}

			// Remove, addressing the Topic by an alias; a key in any casing, an
			// unknown key and a repeat.
			rm, err := e.talRemoveCall(f, owner, testkit.TopicAliasCapybara, []string{
				testkit.TopicAliasCapybara, testkit.TopicAliasWombat, testkit.TopicAliasCapybara, testkit.TopicAliasPlatypusUpper})
			want = []string{core.TopicOutcomeRemoved, core.TopicOutcomeNotAKey, core.TopicOutcomeNotAKey, core.TopicOutcomeRemoved}
			if err != nil || !rm.Found || !slices.Equal(rm.Outcomes, want) {
				t.Fatalf("alias remove = (%+v, %v), want found with outcomes %v", rm, err, want)
			}
			if got := topKeysTO(t, encodeResultTO(t, rm)); !slices.Equal(got, testkit.TopicAliasResultKeys) {
				t.Errorf("alias remove result keys %v, want exactly %v", got, testkit.TopicAliasResultKeys)
			}
			rm, err = e.talRemoveCall(f, owner, key, []string{testkit.TopicAliasCapybara})
			if err != nil || !rm.Found || !slices.Equal(rm.Outcomes, []string{core.TopicOutcomeNotAKey}) {
				t.Errorf("alias remove of a removed key = (%+v, %v), want found and not_a_key", rm, err)
			}

			// An unknown key is not found: empty, non-null outcomes, nothing created.
			other := distinctPosterTE(t)
			ad, err := e.talAddCall(f, other, testkit.TopicAliasWombat, []string{testkit.TopicAliasPlatypus})
			if err != nil || ad.Found || ad.Outcomes == nil || len(ad.Outcomes) != 0 {
				t.Errorf("alias add to an unknown key = (%+v, %v), want found false and empty outcomes", ad, err)
			}
			rm, err = e.talRemoveCall(f, other, testkit.TopicAliasWombat, []string{testkit.TopicAliasPlatypus})
			if err != nil || rm.Found || rm.Outcomes == nil || len(rm.Outcomes) != 0 {
				t.Errorf("alias remove of an unknown key = (%+v, %v), want found false and empty outcomes", rm, err)
			}
			if got := e.usageTO(t, other); got != (store.TopicUsage{}) {
				t.Errorf("usage %+v after calls on an unknown key, want none: they create nothing", got)
			}
			if raw := encodeResultTO(t, ad); strings.Contains(string(raw), "null") {
				t.Errorf("not-found result %s, want an empty list, not null", raw)
			}
		})
	}
}

func TestTopicsAlias_KeyChangeGivesANewVersionAndRewritesTheDocument(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			otherKey := testkit.TopicAliasWombat
			e.talSeed(t, f, owner, otherKey)
			before := e.talSnap(t, owner, key)

			// An add: a fresh version, the document rewritten, one value row set unchanged.
			e.talAdded(t, f, owner, key, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)
			added := e.talSnap(t, owner, key)
			wantKeys := []string{key, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara}
			if !slices.Equal(added.state.Written, wantKeys) || added.state.Document != strings.Join(wantKeys, "\n") || !added.state.HasDocument {
				t.Errorf("keys %q, document %q (present %v), want %q joined", added.state.Written, added.state.Document, added.state.HasDocument, wantKeys)
			}
			if added.state.Version != before.counter+1 || added.counter != before.counter+1 {
				t.Errorf("key version %d and counter %d, want one fresh draw %d", added.state.Version, added.counter, before.counter+1)
			}
			if !slices.Equal(added.values, before.values) {
				t.Errorf("value rows changed by an alias add: %v, was %v", added.values, before.values)
			}
			if want := before.usage.BytesUsed + int64(len(testkit.TopicAliasPlatypus)+len(testkit.TopicAliasCapybara)); added.usage.BytesUsed != want ||
				added.usage.TopicsUsed != before.usage.TopicsUsed || added.usage.ValuesUsed != before.usage.ValuesUsed {
				t.Errorf("usage %+v, want %d bytes (the aliases' own) and the same counts as %+v", added.usage, want, before.usage)
			}
			testkit.CheckTopicConsistency(t, e.fx.h.StateDir)

			// A call that changes no key: neither version nor document.
			res, err := e.talAddCall(f, owner, key, []string{strings.ToUpper(testkit.TopicAliasCapybara), key})
			if err != nil || !res.Found {
				t.Fatalf("alias add of own keys = (%+v, %v)", res, err)
			}
			e.talWantUnchanged(t, "an alias add of the Topic's own keys", added, owner, key)
			if rm, err := e.talRemoveCall(f, owner, key, []string{testkit.TopicAliasWombat, otherKey}); err != nil || !rm.Found {
				t.Fatalf("alias remove of no key of the Topic = (%+v, %v)", rm, err)
			}
			e.talWantUnchanged(t, "an alias remove of no key of the Topic", added, owner, key)

			// A remove: a fresh version again, the document rewritten from the rows left.
			if rm, err := e.talRemoveCall(f, owner, key, []string{testkit.TopicAliasPlatypus}); err != nil || !rm.Found {
				t.Fatalf("alias remove = (%+v, %v)", rm, err)
			}
			removed := e.talSnap(t, owner, key)
			wantKeys = []string{key, testkit.TopicAliasCapybara}
			if !slices.Equal(removed.state.Written, wantKeys) || removed.state.Document != strings.Join(wantKeys, "\n") {
				t.Errorf("keys %q, document %q, want %q joined", removed.state.Written, removed.state.Document, wantKeys)
			}
			if removed.state.Version != added.counter+1 || !slices.Equal(removed.values, before.values) ||
				removed.usage.BytesUsed != added.usage.BytesUsed-int64(len(testkit.TopicAliasPlatypus)) {
				t.Errorf("after a remove: version %d (want %d), values %v, usage %+v", removed.state.Version, added.counter+1, removed.values, removed.usage)
			}
			testkit.CheckTopicConsistency(t, e.fx.h.StateDir)

			// Another Topic's version is its own and never the same.
			e.talAdded(t, f, owner, otherKey, testkit.TopicAliasPlatypus)
			if other := testkit.ReadTopicKeyState(t, e.fx.h.Store, owner, otherKey); other.Version == removed.state.Version {
				t.Errorf("two live Topics share key version %d", other.Version)
			}
		})
	}
}

func TestTopicsAlias_AnyKeyAddressesTheTopic(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	f := talFormsTO[0]
	owner := distinctPosterTE(t)
	e.talSeed(t, f, owner, key, testkit.TopicAliasPlatypus)
	second := []byte(testkit.TopicAddValueSecond)

	// Get, by an alias in any casing.
	for _, k := range []string{testkit.TopicAliasPlatypus, testkit.TopicAliasPlatypusUpper} {
		if g := e.talGet(t, owner, k); !g.Found || g.DisplayKey != key || !slices.Equal(g.Aliases, []string{testkit.TopicAliasPlatypus}) || len(g.Results) != 1 {
			t.Errorf("get by %q = %+v, want the Topic with display key and its alias", k, g)
		}
	}
	// Add a value, and then an alias, addressing the Topic by an alias.
	res := e.okTO(t, "value add by an alias", addFormsTO[0], owner, testkit.TopicAliasPlatypusUpper, [][]byte{second})
	if res.Created || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
		t.Errorf("add by an alias = %+v, want the existing Topic's value added", res)
	}
	e.talAdded(t, f, owner, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)
	// Search limited to the Topic by a key it was just given.
	if s := e.talSearch(t, owner, testkit.TopicAliasWordCapybara, testkit.TopicAliasCapybara); s.Found == nil || !*s.Found {
		t.Errorf("search limited to a key given by the last call = %+v, want found", s)
	}
	// Remove a value by an alias.
	rm, err := rmFormsTO[0].remove(context.Background(), e.fx, e.d, e.rmRemoveReqTO(owner, testkit.TopicAliasCapybara, second))
	rmWantRemoveTO(t, "remove by an alias", rm, err, true, false, core.TopicOutcomeRemoved)
	// Delete by an alias.
	del, err := rmFormsTO[0].del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, testkit.TopicAliasPlatypusUpper))
	if err != nil || !del.Found {
		t.Fatalf("delete by an alias = (%+v, %v), want found", del, err)
	}
	for _, k := range []string{key, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara} {
		if g := e.talGet(t, owner, k); g.Found {
			t.Errorf("get by %q after the delete = %+v, want not found: no key outlives the Topic", k, g)
		}
	}
	if got := e.usageTO(t, owner); got != (store.TopicUsage{}) {
		t.Errorf("usage %+v after the delete, want none: the aliases' bytes went too", got)
	}
}

func TestTopicsAlias_SearchFollowsTheKeys(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			word := testkit.TopicAliasWordPlatypus
			if s := e.talSearch(t, owner, word, ""); len(s.Results) != 0 {
				t.Fatalf("premise: a search of %q finds %+v before the alias exists", word, s.Results)
			}
			e.talAdded(t, f, owner, key, testkit.TopicAliasPlatypus)
			s := e.talSearch(t, owner, word, "")
			if len(s.Results) != 1 || s.Results[0].DisplayKey != key || s.Results[0].Value != testkit.TopicAliasValue {
				t.Errorf("search of the new alias's word = %+v, want the Topic's value under its display key at once", s.Results)
			}
			if rm, err := e.talRemoveCall(f, owner, key, []string{testkit.TopicAliasPlatypusUpper}); err != nil || !rm.Found {
				t.Fatalf("alias remove = (%+v, %v)", rm, err)
			}
			if s := e.talSearch(t, owner, word, ""); len(s.Results) != 0 {
				t.Errorf("search of a removed key's word = %+v, want nothing", s.Results)
			}
			if s := e.talSearch(t, owner, strings.ToLower(key), ""); len(s.Results) != 1 {
				t.Errorf("search of the display key = %+v, want the Topic still", s.Results)
			}
		})
	}
}

func TestTopicsAlias_DisplayKeyPromotionAndTheLastKey(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)

			// The display key goes: the lowest remaining key takes its place.
			if rm, err := e.talRemoveCall(f, owner, key, []string{key}); err != nil || !rm.Found || !slices.Equal(rm.Outcomes, []string{core.TopicOutcomeRemoved}) {
				t.Fatalf("alias remove of the display key = (%+v, %v)", rm, err)
			}
			g := e.talGet(t, owner, testkit.TopicAliasCapybara)
			if !g.Found || g.DisplayKey != testkit.TopicAliasPlatypus || !slices.Equal(g.Aliases, []string{testkit.TopicAliasCapybara}) {
				t.Errorf("get after the display key was removed = %+v, want display key %q with the alias %q", g, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)
			}
			if g := e.talGet(t, owner, key); g.Found {
				t.Errorf("get by the removed display key = %+v, want not found", g)
			}
			if s := e.talSearch(t, owner, testkit.TopicAliasWordPlatypus, ""); len(s.Results) != 1 || s.Results[0].DisplayKey != testkit.TopicAliasPlatypus {
				t.Errorf("search results %+v, want the Topic under its promoted display key", s.Results)
			}

			// Every key named, in any order and casing, with an unknown one: refused.
			before := e.talSnap(t, owner, testkit.TopicAliasCapybara)
			_, err := e.talRemoveCall(f, owner, testkit.TopicAliasCapybara, []string{
				testkit.TopicAliasCapybara, testkit.TopicAliasWombat, testkit.TopicAliasPlatypusUpper})
			e.talWantRefusal(t, "removing every key", err, core.ErrTopicAliasesLastKey, testkit.TopicAliasCapybara, testkit.TopicAliasPlatypus)
			e.talWantUnchanged(t, "a refused alias remove", before, owner, testkit.TopicAliasCapybara)

			// One key at a time down to the last one.
			if rm, err := e.talRemoveCall(f, owner, testkit.TopicAliasCapybara, []string{testkit.TopicAliasPlatypus}); err != nil || !rm.Found {
				t.Fatalf("alias remove of the display key again = (%+v, %v)", rm, err)
			}
			before = e.talSnap(t, owner, testkit.TopicAliasCapybara)
			_, err = e.talRemoveCall(f, owner, testkit.TopicAliasCapybara, []string{testkit.TopicAliasCapybara})
			e.talWantRefusal(t, "removing the last key", err, core.ErrTopicAliasesLastKey, testkit.TopicAliasCapybara)
			e.talWantUnchanged(t, "a refused removal of the last key", before, owner, testkit.TopicAliasCapybara)
			testkit.CheckTopicConsistency(t, e.fx.h.StateDir)
		})
	}
}

func TestTopicsAlias_ConflictWithAnotherTopicsKey(t *testing.T) {
	e := newAddEnvTO(t)
	key, theirs := testkit.TopicKeyPlaceholder, testkit.TopicAliasWombat
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner, other := distinctPosterTE(t), distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			e.talSeed(t, f, owner, theirs, testkit.TopicAliasCapybara)
			e.talSeed(t, f, other, theirs)
			mine, its := e.talSnap(t, owner, key), e.talSnap(t, owner, theirs)

			// Another Topic's display key and its alias, in another casing, at the
			// lowest position of the conflicts; a free alias beside them is not added.
			_, err := e.talAddCall(f, owner, key, []string{testkit.TopicAliasPlatypus, testkit.TopicAliasWombatUpper, testkit.TopicAliasCapybara})
			e.talWantRefusal(t, "an alias of another Topic's display key", err, core.TopicAliasConflictError(1), testkit.TopicAliasWombatUpper, theirs)
			_, err = e.talAddCall(f, owner, key, []string{testkit.TopicAliasPlatypus, strings.ToUpper(testkit.TopicAliasCapybara), theirs})
			e.talWantRefusal(t, "an alias of another Topic's alias", err, core.TopicAliasConflictError(1), testkit.TopicAliasCapybara)
			e.talWantUnchanged(t, "a refused alias add", mine, owner, key)
			e.talWantUnchanged(t, "a refused alias add (the other Topic)", its, owner, theirs)
			if g := e.talGet(t, owner, testkit.TopicAliasPlatypus); g.Found {
				t.Errorf("the free alias beside a conflict was written: get = %+v", g)
			}

			// Another owner's Topic with the same key is no conflict; once the
			// owner's Topic is deleted its keys are free.
			e.talAdded(t, f, other, theirs, testkit.TopicAliasPlatypus)
			if del, err := rmFormsTO[0].del(context.Background(), e.fx, e.d, e.rmDeleteReqTO(owner, theirs)); err != nil || !del.Found {
				t.Fatalf("delete = (%+v, %v)", del, err)
			}
			res, err := e.talAddCall(f, owner, key, []string{theirs, testkit.TopicAliasCapybara})
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded}) {
				t.Errorf("alias add of a deleted Topic's keys = (%+v, %v), want both added", res, err)
			}
		})
	}
}

// talSeedBound creates owner's copy of the bound scenario's Topic through
// core: its display key with the one value of the scenario's size (the
// largest), then its other keys as aliases.
func (e *addEnvTO) talSeedBound(t *testing.T, f talFormTO, owner string) {
	t.Helper()
	sc := testkit.TopicAliasBoundScenario()
	e.okTO(t, "seed the bound Topic", addFormsTO[0], owner, sc.Key, [][]byte{testkit.TopicAddValueOfSize(0, sc.ValueSize)}, capOptTO(sc.Caps))
	e.talAdded(t, f, owner, sc.Key, sc.Aliases...)
}

func TestTopicsAlias_EmbeddingBound(t *testing.T) {
	e := newAddEnvTO(t)
	sc := testkit.TopicAliasBoundScenario()
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			copyOf := func() string {
				owner := distinctPosterTE(t)
				e.talSeedBound(t, f, owner)
				return owner
			}
			// One byte over the bound, on its own copy: refused reporting the
			// computed size, nothing changed.
			owner := copyOf()
			before := e.talSnap(t, owner, sc.Key)
			_, err := e.talAddCall(f, owner, sc.Key, []string{sc.OverAlias}, capOptTO(sc.Caps))
			e.talWantRefusal(t, "one byte over the bound", err, core.TopicAliasesBoundError(sc.OverSize), sc.OverAlias)
			e.talWantUnchanged(t, "an alias add over the bound", before, owner, sc.Key)

			// Exactly the bound, on another copy.
			owner = copyOf()
			res, err := e.talAddCall(f, owner, sc.Key, []string{sc.FitAlias}, capOptTO(sc.Caps))
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Fatalf("alias add at the bound (%d bytes) = (%+v, %v), want added", sc.FitSize, res, err)
			}
			// At the edge now: an alias already a key is no growth, any other is.
			res, err = e.talAddCall(f, owner, sc.Key, []string{sc.FitAlias, strings.ToUpper(sc.Key)}, capOptTO(sc.Caps))
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey}) {
				t.Errorf("alias add of own keys at the edge = (%+v, %v), want already_key twice", res, err)
			}
			if _, err = e.talAddCall(f, owner, sc.Key, []string{testkit.TopicAliasCapybara}, capOptTO(sc.Caps)); err == nil {
				t.Errorf("a further alias past the edge was added")
			}

			// Another Topic's key is left out of the size: tier 8 is what refuses.
			owner = copyOf()
			e.rmSeedTO(t, owner, sc.LongKey, []byte(testkit.TopicAliasValue))
			before = e.talSnap(t, owner, sc.Key)
			_, err = e.talAddCall(f, owner, sc.Key, []string{sc.LongKey, sc.FitAlias}, capOptTO(sc.Caps))
			e.talWantRefusal(t, "another Topic's long key", err, core.TopicAliasConflictError(0), sc.LongKey)
			e.talWantUnchanged(t, "an alias add of another Topic's long key", before, owner, sc.Key)
		})
	}
}

func TestTopicsAlias_KeySizeAndStorageCaps(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	fit := testkit.TopicAliasPlatypus
	over, overMore := testkit.TopicAliasOfSize(len(fit)+1), testkit.TopicAliasOfSize(len(fit)+2)
	keyCap := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(fit))))
	for _, f := range talFormsTO {
		t.Run(f.name+"/key size", func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			before := e.talSnap(t, owner, key)
			// The lowest position over the cap is named, whatever fits beside it.
			_, err := e.talAddCall(f, owner, key, []string{fit, overMore, over}, keyCap)
			e.talWantRefusal(t, "a new alias over the cap", err, core.TopicAliasTooLargeError(1, int64(len(overMore)), int64(len(fit))), over, overMore)
			e.talWantUnchanged(t, "an alias add over the key cap", before, owner, key)
			if res, err := e.talAddCall(f, owner, key, []string{fit}, keyCap); err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Errorf("alias add at the cap = (%+v, %v), want added", res, err)
			}
			// A key the cap has since fallen below is no new alias: it is a key already.
			lowered := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(key)-1)))
			if res, err := e.talAddCall(f, owner, key, []string{key, fit}, lowered); err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey}) {
				t.Errorf("alias add of own keys over a lowered cap = (%+v, %v), want already_key twice", res, err)
			}
		})
		t.Run(f.name+"/storage", func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			used := e.usageTO(t, owner).BytesUsed
			capOf := func(n int64) core.TopicOption {
				return capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxStorageBytes, n))
			}
			exact := used + int64(len(fit))
			before := e.talSnap(t, owner, key)
			_, err := e.talAddCall(f, owner, key, []string{fit}, capOf(exact-1))
			e.talWantRefusal(t, "one byte over the storage cap", err, core.TopicCapStorageError(used, exact-1), fit)
			e.talWantUnchanged(t, "an alias add over the storage cap", before, owner, key)
			if res, err := e.talAddCall(f, owner, key, []string{fit}, capOf(exact)); err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Fatalf("alias add exactly at the storage cap = (%+v, %v), want added", res, err)
			}
			// Nothing new to store: no cap is checked, however low it is now.
			before = e.talSnap(t, owner, key)
			if res, err := e.talAddCall(f, owner, key, []string{fit, key}, capOf(0)); err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey}) {
				t.Errorf("alias add of own keys under a zero storage cap = (%+v, %v), want already_key twice", res, err)
			}
			// And remove checks no cap either, and frees the bytes.
			if rm, err := e.talRemoveCall(f, owner, key, []string{fit}, capOf(0)); err != nil || !slices.Equal(rm.Outcomes, []string{core.TopicOutcomeRemoved}) {
				t.Errorf("alias remove under a zero storage cap = (%+v, %v), want removed", rm, err)
			}
			if got := e.usageTO(t, owner).BytesUsed; got != before.usage.BytesUsed-int64(len(fit)) {
				t.Errorf("usage %d bytes after the remove, want %d", got, before.usage.BytesUsed-int64(len(fit)))
			}
			testkit.CheckTopicConsistency(t, e.fx.h.StateDir)
		})
	}
}

func TestTopicsAlias_PerCallLimitAndInlineAliasCount(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	lim := testkit.TopicAliasCallLimitCases()
	overByOne, huge := lim.Over, lim.Over[0]
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			before := e.talSnap(t, owner, key)

			// One byte over the limit is refused before any change, add and remove alike.
			total := lim.OverTotal
			_, err := e.talAddCall(f, owner, key, overByOne)
			e.talWantRefusal(t, "an alias add over the per-call limit", err, core.TopicAliasesOverCallLimitError(total))
			_, err = e.talRemoveCall(f, owner, key, overByOne)
			e.talWantRefusal(t, "an alias remove over the per-call limit", err, core.TopicAliasesOverCallLimitError(total))
			e.talWantUnchanged(t, "calls over the per-call limit", before, owner, key)

			// Alias remove has no other limit: a key far over the key cap is just not a key.
			rm, err := e.talRemoveCall(f, owner, key, []string{huge})
			if err != nil || !rm.Found || !slices.Equal(rm.Outcomes, []string{core.TopicOutcomeNotAKey}) {
				t.Errorf("alias remove of a huge key = (%+v, %v), want not_a_key", rm, err)
			}
			e.talWantUnchanged(t, "an alias remove that removes nothing", before, owner, key)

			// Exactly the inline alias count, in one commit: one version for all.
			many := lim.ItemAt
			res, err := e.talAddCall(f, owner, key, many)
			if err != nil || !res.Found || len(res.Outcomes) != len(many) || slices.ContainsFunc(res.Outcomes, func(o string) bool { return o != core.TopicOutcomeAdded }) {
				t.Fatalf("alias add of %d aliases = (%d outcomes, %v), want every one added", len(many), len(res.Outcomes), err)
			}
			after := e.talSnap(t, owner, key)
			if got, want := len(after.state.Written), 1+len(many); got != want {
				t.Errorf("%d keys, want %d", got, want)
			}
			if after.state.Version != before.counter+1 || after.counter != before.counter+1 {
				t.Errorf("key version %d, counter %d, want one draw %d", after.state.Version, after.counter, before.counter+1)
			}
			testkit.CheckTopicConsistency(t, e.fx.h.StateDir)

			// More items than that, of one repeated alias, are still one distinct key.
			same := lim.RepeatedAt
			res, err = e.talAddCall(f, owner, key, same)
			want := slices.Repeat([]string{core.TopicOutcomeDuplicateInCall}, len(same))
			want[0] = core.TopicOutcomeAdded
			if err != nil || !slices.Equal(res.Outcomes, want) {
				t.Errorf("alias add of one alias repeated %d times = (%d outcomes, %v), want added then duplicate_in_call", len(same), len(res.Outcomes), err)
			}
			if again := e.talSnap(t, owner, key); again.state.Version != after.counter+1 || len(again.state.Written) != len(after.state.Written)+1 {
				t.Errorf("after the repeated alias: version %d, %d keys, want one more key and version %d", again.state.Version, len(again.state.Written), after.counter+1)
			}
		})
	}
}

func TestTopicsAlias_MissingTopicOfAnOwnerWithTopicsChangesNothing(t *testing.T) {
	e := newAddEnvTO(t)
	sc := testkit.TopicAliasBoundScenario()
	missing := testkit.TopicAliasCapybara
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.alSeedWorldTE(t, owner)
			bound, other := e.talSnap(t, owner, sc.Key), e.talSnap(t, owner, testkit.TopicAliasWombat)
			for _, p := range testkit.TopicAliasPairs() {
				ad, err := e.talAddCall(f, owner, missing, p.Aliases, capOptTO(p.Caps))
				if len(p.Aliases) > core.TopicPerCallItemLimit {
					e.talWantRefusal(t, p.Name, err, core.TopicAliasesOverItemLimitError(int64(len(p.Aliases))))
				} else if err != nil || ad.Found || ad.Outcomes == nil || len(ad.Outcomes) != 0 {
					t.Errorf("%s: alias add to a missing Topic = (%+v, %v), want found false and empty outcomes", p.Name, ad, err)
				}
				rm, err := e.talRemoveCall(f, owner, missing, p.Aliases, capOptTO(p.Caps))
				if len(p.Aliases) > core.TopicPerCallItemLimit {
					e.talWantRefusal(t, p.Name, err, core.TopicAliasesOverItemLimitError(int64(len(p.Aliases))))
				} else if err != nil || rm.Found || rm.Outcomes == nil || len(rm.Outcomes) != 0 {
					t.Errorf("%s: alias remove from a missing Topic = (%+v, %v), want found false and empty outcomes", p.Name, rm, err)
				}
			}
			if g := e.talGet(t, owner, missing); g.Found {
				t.Errorf("get of the missing key = %+v: a call created the Topic", g)
			}
			e.talWantUnchanged(t, "calls to a missing Topic", bound, owner, sc.Key)
			e.talWantUnchanged(t, "calls to a missing Topic (the other Topic)", other, owner, testkit.TopicAliasWombat)
		})
	}
}

func TestTopicsAlias_NonASCIIWhiteSpaceAroundAnAliasIsTrimmed(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key)
			before := e.talSnap(t, owner, key)
			res, err := e.talAddCall(f, owner, key, []string{testkit.TopicAliasPadded})
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
				t.Fatalf("alias add of a padded alias = (%+v, %v), want added", res, err)
			}
			after := e.talSnap(t, owner, key)
			if want := []string{key, testkit.TopicAliasWombat}; !slices.Equal(after.state.Written, want) {
				t.Errorf("keys %q, want %q (trimmed)", after.state.Written, want)
			}
			if want := strings.Join(after.state.Written, "\n"); after.state.Document != want {
				t.Errorf("key document %q, want %q", after.state.Document, want)
			}
			if got, want := after.usage.BytesUsed, before.usage.BytesUsed+int64(len(testkit.TopicAliasWombat)); got != want {
				t.Errorf("usage %d bytes, want %d: the trimmed alias's bytes", got, want)
			}
			for _, k := range []string{testkit.TopicAliasWombat, testkit.TopicAliasPadded} {
				if g := e.talGet(t, owner, k); !g.Found {
					t.Errorf("get by %q: not found", k)
				}
			}
			// Again, padded: already a key.
			res, err = e.talAddCall(f, owner, key, []string{testkit.TopicAliasPadded})
			if err != nil || !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAlreadyKey}) {
				t.Errorf("alias add of the padded alias again = (%+v, %v), want already_key", res, err)
			}
			// Remove by the padded form removes the trimmed key.
			rm, err := e.talRemoveCall(f, owner, key, []string{testkit.TopicAliasPadded})
			if err != nil || !slices.Equal(rm.Outcomes, []string{core.TopicOutcomeRemoved}) {
				t.Errorf("alias remove of the padded alias = (%+v, %v), want removed", rm, err)
			}
			if got := e.talSnap(t, owner, key).state.Written; !slices.Equal(got, []string{key}) {
				t.Errorf("keys %q after the remove, want only %q", got, key)
			}
		})
	}
}

func TestTopicsAlias_IntentHasNoEffect(t *testing.T) {
	e := newAddEnvTO(t)
	key := testkit.TopicKeyPlaceholder
	variants := []struct {
		name     string
		intent   string
		supplied bool
	}{{"absent", "", false}, {"empty", "", true}, {"given", distinctTE(t), true}}
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			var first [2][]byte
			for _, v := range variants {
				owner := distinctPosterTE(t)
				e.talSeed(t, f, owner, key)
				add := testkit.CoreTopicAliasAddRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus, testkit.TopicAliasPlatypus)
				add.Owner, add.OwnerSupplied, add.Intent, add.IntentSupplied = owner, true, v.intent, v.supplied
				ad, err := f.add(context.Background(), e, add)
				if err != nil {
					t.Fatalf("%s: alias add: %v", v.name, err)
				}
				rmReq := testkit.CoreTopicAliasRemoveRequest(e.talAdmin(), key, testkit.TopicAliasPlatypus)
				rmReq.Owner, rmReq.OwnerSupplied, rmReq.Intent, rmReq.IntentSupplied = owner, true, v.intent, v.supplied
				rm, err := f.remove(context.Background(), e, rmReq)
				if err != nil {
					t.Fatalf("%s: alias remove: %v", v.name, err)
				}
				got := [2][]byte{encodeResultTO(t, ad), encodeResultTO(t, rm)}
				if first[0] == nil {
					first = got
				} else if !slices.Equal(got[0], first[0]) || !slices.Equal(got[1], first[1]) {
					t.Errorf("%s: results %s and %s, want %s and %s as with intent absent", v.name, got[0], got[1], first[0], first[1])
				}
			}
		})
	}
}

func TestTopicsAlias_SuppliedItemLimit(t *testing.T) {
	e := newAddEnvTO(t)
	c := testkit.TopicAliasCallLimitCases()
	key := testkit.TopicKeyPlaceholder
	for _, f := range talFormsTO {
		for _, items := range [][]string{c.ItemOver, c.RepeatedOver} {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key, testkit.TopicAliasPlatypus)
			before := e.talSnap(t, owner, key)
			for _, target := range []string{key, testkit.TopicStoreKeys[1].Written} {
				_, err := e.talAddCall(f, owner, target, items)
				e.talWantRefusal(t, "alias add count", err, core.TopicAliasesOverItemLimitError(int64(len(items))))
				_, err = e.talRemoveCall(f, owner, target, items)
				e.talWantRefusal(t, "alias remove count", err, core.TopicAliasesOverItemLimitError(int64(len(items))))
				e.talWantUnchanged(t, "count refusals", before, owner, key)
			}
			_, bothErr := e.talAddCall(f, owner, key, c.Both)
			e.talWantRefusal(t, "bytes before count", bothErr, core.TopicAliasesOverCallLimitError(c.BothTotal))
			_, bothErr = e.talRemoveCall(f, owner, key, c.Both)
			e.talWantRefusal(t, "remove bytes before count", bothErr, core.TopicAliasesOverCallLimitError(c.BothTotal))

			invalid := append(slices.Clone(items), "")
			_, err := e.talAddCall(f, owner, key, invalid)
			e.talWantRefusal(t, "invalid after count", err, core.TopicAliasError(int64(len(items)), topickey.RuleEmpty))
			e.talWantUnchanged(t, "invalid past count", before, owner, key)
		}
	}
}
