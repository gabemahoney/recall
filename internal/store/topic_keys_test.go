package store_test

// Scope: the single-transaction alias add and alias remove (topic_keys.go;
// SR-2.1, SR-2.2, SR-3.3, SR-5.6, SR-5.7, SR-8.1, SR-8.2, SR-10.6).
//
// Covered: an alias add appends keys after the Topic's highest place in call
// order, takes a fresh key version from the one counter, rewrites the one key
// document from the key rows as they stand, adds the keys' bytes to the owner's
// usage and changes no value row; the class of each alias (free, a key of the
// Topic, a key of another Topic) and the facts the check reads (the key size,
// the largest live value, usage); a refusing check, a cancelled context and an
// unknown key change nothing and create no owner; a call that adds nothing
// changes neither version nor document; more than TopicInlineAliasKeys
// aliases and a largest-value read past the read bound return ErrTopicMustStage
// with nothing changed, while exactly the inline limit commits within the
// row budget; an alias remove deletes the named keys' rows without renumbering,
// promotes the lowest remaining key when the display key goes, takes a version
// and rewrites the document, refuses to remove the last key, and leaves other
// Topics' keys, the owner's other Topics and other owners untouched; the
// largest-live-value read skips removed, staged-but-unpublished and
// abandoned-stage rows larger than the live one; and the full key set at the
// embedding bound (built by inline-limit batches within the row budget, one more
// alias refused at the size core reports, one alias remove naming all its
// aliases a single visible commit with no stage or lease).
//
// Not here: the statement plans (schema_plan_test.go), the core error tiers
// and results (internal/core's topics_alias_test.go and topics_errors_test.go).
//
// Package store_test. Every key, alias, value and figure comes from testkit or
// from the store's exported constants; the owners from the JSONL fixture.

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

// tkNoRecordOwner is an owner with no owner record in any tkWorld.
var tkNoRecordOwner = tpOwnerA + "-none"

// tkKey is a key as the store's add takes it, through the key pipeline.
func tkKey(t *testing.T, written string) store.TopicAddKey {
	t.Helper()
	k, err := topickey.Parse(topickey.ParamKey, written)
	if err != nil {
		t.Fatalf("topickey.Parse: %v", err)
	}
	return store.TopicAddKey{Written: k.Written, Folded: k.Folded}
}

func tkKeys(t *testing.T, written ...string) []store.TopicAddKey {
	t.Helper()
	out := make([]store.TopicAddKey, len(written))
	for i, w := range written {
		out[i] = tkKey(t, w)
	}
	return out
}

// tkSeed seeds one Topic with the keys (the first is its display key, the
// others its aliases, in order) and the values.
func tkSeed(t *testing.T, s *store.Store, owner string, keys []store.TopicSeedKey, vals [][]byte) {
	t.Helper()
	res, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{Owner: owner, Keys: keys, Values: tpSeedValues(vals)})
	if err != nil {
		t.Fatalf("seed a Topic: %v", err)
	}
	if len(res.ValueNumbers) != len(vals) {
		t.Fatalf("seed reported %d values for %d", len(res.ValueNumbers), len(vals))
	}
}

// tkSnapshot is everything an alias add or remove may change, and the value
// rows it may not.
type tkSnapshot struct {
	State   testkit.TopicKeyState
	Counter int64
	Values  []string
	Usage   store.TopicUsage
}

func tkSnap(t *testing.T, s *store.Store, owner, key string) tkSnapshot {
	t.Helper()
	u, err := s.TopicUsage(context.Background(), owner)
	if err != nil {
		t.Fatalf("TopicUsage: %v", err)
	}
	return tkSnapshot{
		State:   testkit.ReadTopicKeyState(t, s, owner, key),
		Counter: testkit.TopicKeyVersionCounter(t, s),
		Values:  testkit.TopicValueRowsOf(t, s, owner, key),
		Usage:   u,
	}
}

// tkAddAliases runs an alias add whose check records every facts it is given
// and answers proceed.
func tkAddAliases(t *testing.T, s *store.Store, owner, key string, aliases []store.TopicAddKey, proceed bool) (store.TopicAliasAddResult, []store.TopicAliasAddFacts, error) {
	t.Helper()
	var seen []store.TopicAliasAddFacts
	res, err := s.AddTopicAliases(context.Background(), store.TopicAliasAddRequest{
		Owner: owner, FoldedKey: tkKey(t, key).Folded, Aliases: aliases,
	}, func(f store.TopicAliasAddFacts) bool {
		seen = append(seen, f)
		return proceed
	})
	return res, seen, err
}

func tkRemoveAliases(t *testing.T, s *store.Store, owner, key string, keys ...string) (store.TopicAliasRemoveResult, error) {
	t.Helper()
	folded := make([]string, len(keys))
	for i, k := range keys {
		folded[i] = tkKey(t, k).Folded
	}
	return s.RemoveTopicAliases(context.Background(), store.TopicAliasRemoveRequest{
		Owner: owner, FoldedKey: tkKey(t, key).Folded, Keys: folded,
	})
}

// tkNoCounter drops the store-wide key version counter, which every key change
// of any owner moves; tkTopicOnly also drops the owner-wide usage, which a
// change to another Topic of the owner moves.
func tkNoCounter(s tkSnapshot) tkSnapshot { s.Counter = 0; return s }

func tkTopicOnly(s tkSnapshot) tkSnapshot {
	s = tkNoCounter(s)
	s.Usage = store.TopicUsage{}
	return s
}

// tkSame fails t unless the snapshot is what it was.
func tkSame(t *testing.T, what string, before, after tkSnapshot) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Errorf("%s changed something:\nbefore %+v\nafter  %+v", what, before, after)
	}
}

// tkWorld is a store with owner A's Topic of three keys and two values (the
// second larger than the first), plus another Topic of A and a Topic of owner
// B that has the same first key.
type tkWorld struct {
	s               *store.Store
	rec             *testkit.TopicTxRecorder
	keys            [3]store.TopicSeedKey
	big, small      []byte
	otherKey        string
	otherLarge      []byte
	owner, otherOwn string
}

func tkNewWorld(t *testing.T) *tkWorld {
	t.Helper()
	s, rec := tpOpenRecorded(t)
	w := &tkWorld{
		s: s, rec: rec, keys: [3]store.TopicSeedKey(testkit.TopicStoreKeys),
		small: testkit.TopicAddValueOfSize(0, testkit.TopicStoreValueMinSize),
		big:   testkit.TopicAddValueOfSize(1, 3*testkit.TopicStoreValueMinSize),
		owner: tpOwnerA, otherOwn: tpOwnerB,
		otherKey:   testkit.TopicAliasWombat,
		otherLarge: testkit.TopicAddValueOfSize(2, 9*testkit.TopicStoreValueMinSize),
	}
	tkSeed(t, s, w.owner, w.keys[:], [][]byte{w.small, w.big})
	tkSeed(t, s, w.owner, []store.TopicSeedKey{{Written: w.otherKey, Folded: tkKey(t, w.otherKey).Folded}}, [][]byte{w.otherLarge})
	tkSeed(t, s, w.otherOwn, w.keys[:1], [][]byte{w.small})
	return w
}

func TestTopicAliasAdd_AppendsKeysInCallOrderAndRewritesTheKeyDocument(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	aliases := tkKeys(t, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara)
	res, facts, err := tkAddAliases(t, w.s, w.owner, display, aliases, true)
	if err != nil || !res.Found {
		t.Fatalf("alias add = (%+v, %v)", res, err)
	}
	if want := []store.TopicAliasClass{store.TopicAliasFree, store.TopicAliasFree}; !reflect.DeepEqual(res.Class, want) {
		t.Errorf("classes %v, want %v", res.Class, want)
	}
	// The check read the Topic's own facts, once.
	var keyBytes int64
	for _, k := range w.keys {
		keyBytes += int64(len(k.Written))
	}
	wantFacts := store.TopicAliasAddFacts{
		Class: res.Class, KeySize: keyBytes + int64(len(w.keys)-1), LargestValue: int64(len(w.big)), Usage: before.Usage,
	}
	if len(facts) != 1 || !reflect.DeepEqual(facts[0], wantFacts) {
		t.Errorf("check facts %+v, want one of %+v (the other Topic's larger value is not this Topic's)", facts, wantFacts)
	}

	after := tkSnap(t, w.s, w.owner, display)
	wantWritten := []string{w.keys[0].Written, w.keys[1].Written, w.keys[2].Written, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara}
	if !reflect.DeepEqual(after.State.Written, wantWritten) {
		t.Errorf("keys %q, want %q in call order after the existing keys", after.State.Written, wantWritten)
	}
	if want := []int64{0, 1, 2, 3, 4}; !reflect.DeepEqual(after.State.Places, want) {
		t.Errorf("places %v, want %v", after.State.Places, want)
	}
	if want := strings.Join(wantWritten, "\n"); !after.State.HasDocument || after.State.Document != want {
		t.Errorf("key document %q (present %v), want %q", after.State.Document, after.State.HasDocument, want)
	}
	if after.State.Version != before.Counter+1 || after.Counter != before.Counter+1 {
		t.Errorf("key version %d and counter %d, want both %d (one fresh draw)", after.State.Version, after.Counter, before.Counter+1)
	}
	if !reflect.DeepEqual(after.Values, before.Values) {
		t.Errorf("value rows changed: %v, was %v", after.Values, before.Values)
	}
	added := int64(len(testkit.TopicAliasPlatypus) + len(testkit.TopicAliasCapybara))
	wantUsage := before.Usage
	wantUsage.BytesUsed += added
	if after.Usage != wantUsage {
		t.Errorf("usage %+v, want %+v (the aliases' bytes, no separators, added)", after.Usage, wantUsage)
	}
	tpCheckCounters(t, w.s, w.owner)
	if res.Tx.Kind != store.TopicTxVisibleCommit || !res.Tx.Committed || res.Tx.BudgetRows() != 0 {
		t.Errorf("transaction %+v, want one committed visible commit that wrote no budgeted row", res.Tx)
	}

	// Another alias, addressed through an alias, appends after the highest place.
	res, _, err = tkAddAliases(t, w.s, w.owner, testkit.TopicAliasPlatypus, tkKeys(t, testkit.TopicAliasWordWombat), true)
	if err != nil || !res.Found {
		t.Fatalf("alias add through an alias = (%+v, %v)", res, err)
	}
	again := tkSnap(t, w.s, w.owner, display)
	if len(again.State.Places) != 6 || again.State.Places[5] != 5 || again.State.Version != after.Counter+1 {
		t.Errorf("after a second add: places %v, version %d, want place 5 and version %d", again.State.Places, again.State.Version, after.Counter+1)
	}
}

func TestTopicAliasAdd_ClassifiesEachAliasAndLeavesOtherTopicsAlone(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	other := tkSnap(t, w.s, w.owner, w.otherKey)
	ownerB := tkSnap(t, w.s, w.otherOwn, display)
	before := tkSnap(t, w.s, w.owner, display)
	// A key of this Topic, a key of another Topic, a free alias, and the key
	// of owner B's Topic (which is free to owner A's Topic).
	aliases := tkKeys(t, w.keys[1].Written, w.otherKey, testkit.TopicAliasCapybara)
	res, facts, err := tkAddAliases(t, w.s, w.owner, display, aliases, false)
	if !errors.Is(err, store.ErrTopicAliasAddRefused) {
		t.Fatalf("a refusing check: (%+v, %v), want ErrTopicAliasAddRefused", res, err)
	}
	want := []store.TopicAliasClass{store.TopicAliasOwnKey, store.TopicAliasOtherTopic, store.TopicAliasFree}
	if len(facts) != 1 || !reflect.DeepEqual(facts[0].Class, want) {
		t.Fatalf("classes %+v, want %v", facts, want)
	}
	tkSame(t, "a refused alias add", before, tkSnap(t, w.s, w.owner, display))
	tkSame(t, "a refused alias add (the other Topic)", other, tkSnap(t, w.s, w.owner, w.otherKey))

	// Owner B's own first key is free to owner A's other Topic.
	res, facts, err = tkAddAliases(t, w.s, w.owner, w.otherKey, tkKeys(t, testkit.TopicAliasPlatypus), true)
	if err != nil || len(facts) != 1 || facts[0].Class[0] != store.TopicAliasFree || !res.Found {
		t.Fatalf("an alias add of the other Topic = (%+v, %v) facts %+v", res, err, facts)
	}
	tkSame(t, "alias adds of owner A (owner B's Topic)", tkNoCounter(ownerB), tkNoCounter(tkSnap(t, w.s, w.otherOwn, display)))
	tpCheckCounters(t, w.s, w.owner)
	tpCheckCounters(t, w.s, w.otherOwn)
}

func TestTopicAliasAdd_ACallThatAddsNothingChangesNothing(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	// Every alias a key of the Topic, or of another Topic: nothing is free, so
	// the largest value is not read and no key is written.
	for _, c := range []struct {
		name    string
		aliases []string
		class   store.TopicAliasClass
	}{
		{"own keys", []string{w.keys[2].Written, w.keys[0].Written}, store.TopicAliasOwnKey},
		{"another Topic's key", []string{w.otherKey}, store.TopicAliasOtherTopic},
	} {
		res, facts, err := tkAddAliases(t, w.s, w.owner, display, tkKeys(t, c.aliases...), true)
		if err != nil || !res.Found {
			t.Fatalf("%s: (%+v, %v)", c.name, res, err)
		}
		if len(facts) != 1 || facts[0].LargestValue != 0 || facts[0].Class[0] != c.class {
			t.Errorf("%s: facts %+v, want the largest value unread (0) and class %v", c.name, facts, c.class)
		}
		tkSame(t, c.name, before, tkSnap(t, w.s, w.owner, display))
	}
}

func TestTopicAliasAdd_NothingVisibleForAnUnknownKeyOwnerOrCancelledContext(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	owners := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_owners`)

	res, facts, err := tkAddAliases(t, w.s, w.owner, testkit.TopicAliasCapybara, tkKeys(t, testkit.TopicAliasPlatypus), true)
	if err != nil || res.Found || res.Class != nil || len(facts) != 0 {
		t.Errorf("an unknown key: (%+v, %v) with %d check calls, want found false and no check", res, err, len(facts))
	}
	// An owner with no record gets none, and no key resolves in another owner.
	for _, o := range []string{tkNoRecordOwner, w.otherOwn} {
		res, facts, err = tkAddAliases(t, w.s, o, w.keys[1].Written, tkKeys(t, testkit.TopicAliasPlatypus), true)
		if err != nil || res.Found || len(facts) != 0 {
			t.Errorf("owner %q: (%+v, %v) with %d check calls, want found false", o, res, err, len(facts))
		}
	}
	if got := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_owners`); got != owners {
		t.Errorf("%d owner records after, was %d: an alias add created one", got, owners)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.s.AddTopicAliases(ctx, store.TopicAliasAddRequest{
		Owner: w.owner, FoldedKey: w.keys[0].Folded, Aliases: tkKeys(t, testkit.TopicAliasPlatypus),
	}, func(store.TopicAliasAddFacts) bool { return true }); err == nil {
		t.Errorf("a cancelled context: no error")
	}
	if _, err := w.s.RemoveTopicAliases(ctx, store.TopicAliasRemoveRequest{
		Owner: w.owner, FoldedKey: w.keys[0].Folded, Keys: []string{w.keys[1].Folded},
	}); err == nil {
		t.Errorf("a cancelled context: no error from alias remove")
	}
	tkSame(t, "unknown keys and a cancelled context", before, tkSnap(t, w.s, w.owner, display))
}

func TestTopicAliasAdd_LargestValueSkipsRowsThatAreNotLive(t *testing.T) {
	// Each case leaves a value larger than the live largest one (w.big) in the
	// Topic's rows, which the lookup must read past.
	huge := testkit.TopicAddValueOfSize(3, 6*testkit.TopicStoreValueMinSize)
	for _, c := range []struct {
		name    string
		bigGone bool // the live largest value is w.small, not w.big
		prepare func(t *testing.T, w *tkWorld)
	}{
		{"a removed value (a visible commit's mark)", true, func(t *testing.T, w *tkWorld) {
			if _, err := w.s.DB().Exec(`UPDATE topic_values SET removed = 1 WHERE byte_length = ?`, len(w.big)); err != nil {
				t.Fatalf("mark removed: %v", err)
			}
		}},
		{"a value staged by a stage not yet published", false, func(t *testing.T, w *tkWorld) {
			a := tsBegin(t, w.s, w.keys[0], [][]byte{huge})
			tsReady(t, a)
			if err := a.Release(context.Background()); err != nil {
				t.Fatalf("release: %v", err)
			}
			// The stage as it stands before anyone abandons it, with no lease held.
			if _, err := w.s.DB().Exec(`UPDATE topic_stages SET state = ?`, store.TopicStageStaging); err != nil {
				t.Fatalf("restore the staging state: %v", err)
			}
		}},
		{"a value staged by an abandoned stage", false, func(t *testing.T, w *tkWorld) {
			a := tsBegin(t, w.s, w.keys[0], [][]byte{huge})
			tsReady(t, a)
			if err := a.Release(context.Background()); err != nil {
				t.Fatalf("release: %v", err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := tkNewWorld(t)
			c.prepare(t, w)
			want := int64(len(w.small))
			if !c.bigGone {
				want = int64(len(w.big))
				if got := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_values WHERE staged_by IS NOT NULL AND byte_length > ?`, len(w.big)); got != 1 {
					t.Fatalf("premise: %d staged rows larger than the live largest value, want 1", got)
				}
			}
			before := tkSnap(t, w.s, w.owner, w.keys[0].Written)
			_, facts, err := tkAddAliases(t, w.s, w.owner, w.keys[0].Written, tkKeys(t, testkit.TopicAliasPlatypus), true)
			if err != nil || len(facts) != 1 || facts[0].LargestValue != want {
				t.Errorf("facts %+v, err %v, want the largest live value %d", facts, err, want)
			}
			if got := tkSnap(t, w.s, w.owner, w.keys[0].Written); !reflect.DeepEqual(got.Values, before.Values) {
				t.Errorf("value rows changed by the alias add")
			}
		})
	}
}

func TestTopicAliasKeys_TheFullKeySetByInlineBatchesAndOneRemove(t *testing.T) {
	s, _ := tpOpenRecorded(t)
	set := testkit.TopicAliasFullSetOf()
	display := tkKey(t, set.Display)
	tkSeed(t, s, tpOwnerA, []store.TopicSeedKey{store.TopicSeedKey(display)}, [][]byte{set.Value})

	// Built by single-transaction alias adds, each within the row budget (key
	// rows and key-document rows are bookkeeping, not budgeted).
	for i, batch := range set.Batches {
		res, facts, err := tkAddAliases(t, s, tpOwnerA, set.Display, tkKeys(t, batch...), true)
		if err != nil || !res.Found || len(facts) != 1 {
			t.Fatalf("batch %d of %d aliases = (%+v, %v)", i, len(batch), res, err)
		}
		if len(batch) > store.TopicInlineAliasKeys || res.Tx.Kind != store.TopicTxVisibleCommit || res.Tx.BudgetRows() > store.TopicRowBudget {
			t.Errorf("batch %d: %d aliases in transaction %+v, want one visible commit within the row budget", i, len(batch), res.Tx)
		}
	}
	full := tkSnap(t, s, tpOwnerA, set.Display)
	if !reflect.DeepEqual(full.State.Written, set.Keys) {
		t.Fatalf("the Topic holds %d keys, want the set's %d in order", len(full.State.Written), len(set.Keys))
	}
	tpCheckCounters(t, s, tpOwnerA)

	// One more alias is refused by the check, at the size core reports (tier 7),
	// and changes nothing.
	_, facts, err := tkAddAliases(t, s, tpOwnerA, set.Display, tkKeys(t, set.Extra), false)
	if !errors.Is(err, store.ErrTopicAliasAddRefused) || len(facts) != 1 {
		t.Fatalf("the one more alias = (%v, %d facts), want a refusal after one check", err, len(facts))
	}
	if over := facts[0].LargestValue + facts[0].KeySize + 1 + int64(len(set.Extra)) + core.TopicEmbeddingOverhead; facts[0].KeySize != set.KeySize || over != set.OverSize || over <= core.TopicEmbeddingBound {
		t.Errorf("checked against key size %d and largest value %d: size %d, want key size %d and size %d over the bound %d",
			facts[0].KeySize, facts[0].LargestValue, over, set.KeySize, set.OverSize, core.TopicEmbeddingBound)
	}
	tkSame(t, "the refused alias add", full, tkSnap(t, s, tpOwnerA, set.Display))

	// One alias remove naming every alias is one visible commit, no lease, no
	// stage, within the budget, and leaves exactly the display key.
	res, err := tkRemoveAliases(t, s, tpOwnerA, set.Display, set.Aliases...)
	if err != nil || !res.Found || len(res.Removed) != len(set.Aliases) || slices.Contains(res.Removed, false) {
		t.Fatalf("alias remove of %d keys = (found %v, %d results, %v), want all removed", len(set.Aliases), res.Found, len(res.Removed), err)
	}
	if res.Tx.Kind != store.TopicTxVisibleCommit || !res.Tx.Committed || res.Tx.BudgetRows() > store.TopicRowBudget {
		t.Errorf("transaction %+v, want one committed visible commit within the row budget", res.Tx)
	}
	if got := tpInt(t, s.DB(), `SELECT COUNT(*) FROM topic_stages`); got != 0 {
		t.Errorf("%d stage records, want none: the remove needs no stage", got)
	}
	if state, err := s.ReadTopicLease(context.Background(), tpOwnerA); err != nil || state == store.TopicLeaseHeld {
		t.Errorf("lease state %q, %v after the remove, want none held", state, err)
	}
	after := tkSnap(t, s, tpOwnerA, set.Display)
	if !reflect.DeepEqual(after.State.Written, []string{set.Display}) || after.State.Document != set.Display {
		t.Errorf("keys %q, document %q, want only the display key", after.State.Written, after.State.Document)
	}
	if after.State.Version <= full.State.Version || !reflect.DeepEqual(after.Values, full.Values) {
		t.Errorf("key version %d (was %d) or the value rows: want a newer version and the values unchanged", after.State.Version, full.State.Version)
	}
	tpCheckCounters(t, s, tpOwnerA)
}

func TestTopicAliasAdd_InlineLimitAndReadBoundSignalStaging(t *testing.T) {
	t.Run("more than the inline limit of aliases", func(t *testing.T) {
		w := tkNewWorld(t)
		display := w.keys[0].Written
		before := tkSnap(t, w.s, w.owner, display)
		txs := len(w.rec.Records())
		res, facts, err := tkAddAliases(t, w.s, w.owner, display, tkKeys(t, testkit.TopicAliasKeys(store.TopicInlineAliasKeys+1)...), true)
		if !errors.Is(err, store.ErrTopicMustStage) || res.Found || len(facts) != 0 {
			t.Errorf("(%+v, %v) with %d check calls, want ErrTopicMustStage and no check", res, err, len(facts))
		}
		if got := len(w.rec.Records()); got != txs {
			t.Errorf("%d transactions recorded, was %d: the signal comes before any transaction", got, txs)
		}
		tkSame(t, "a staged-sized alias add", before, tkSnap(t, w.s, w.owner, display))
	})
	t.Run("exactly the inline limit commits within the budgets", func(t *testing.T) {
		w := tkNewWorld(t)
		display := w.keys[0].Written
		before := tkSnap(t, w.s, w.owner, display)
		res, _, err := tkAddAliases(t, w.s, w.owner, display, tkKeys(t, testkit.TopicAliasKeys(store.TopicInlineAliasKeys)...), true)
		if err != nil || !res.Found {
			t.Fatalf("(%+v, %v)", res, err)
		}
		if res.Tx.BudgetRows() > store.TopicRowBudget || res.Tx.ValueRowsRead > store.TopicValueReadBound {
			t.Errorf("transaction %+v passed the row budget or the read bound", res.Tx)
		}
		after := tkSnap(t, w.s, w.owner, display)
		if got, want := len(after.State.Written), len(before.State.Written)+store.TopicInlineAliasKeys; got != want {
			t.Errorf("%d keys, want %d", got, want)
		}
		if after.State.Version != before.Counter+1 {
			t.Errorf("key version %d, want one draw %d", after.State.Version, before.Counter+1)
		}
		tpCheckCounters(t, w.s, w.owner)
	})
	t.Run("a largest-value read past the read bound", func(t *testing.T) {
		for _, c := range []struct {
			name   string
			dead   int
			staged bool
		}{
			{"one entry short of the bound", store.TopicValueReadBound - 1, false},
			{"the bound's entries all not live", store.TopicValueReadBound, true},
		} {
			t.Run(c.name, func(t *testing.T) {
				s := tpOpen(t)
				big := testkit.TopicStoreValues(c.dead, 2*testkit.TopicStoreValueMinSize)
				small := testkit.TopicAddValueOfSize(c.dead, testkit.TopicStoreValueMinSize)
				key := testkit.TopicStoreKeys[0]
				tkSeed(t, s, tpOwnerA, []store.TopicSeedKey{key}, append(big, small))
				if _, err := s.DB().Exec(`UPDATE topic_values SET removed = 1 WHERE byte_length > ?`, len(small)); err != nil {
					t.Fatalf("mark removed: %v", err)
				}
				before := tkSnap(t, s, tpOwnerA, key.Written)
				res, facts, err := tkAddAliases(t, s, tpOwnerA, key.Written, tkKeys(t, testkit.TopicAliasPlatypus), true)
				if c.staged {
					if !errors.Is(err, store.ErrTopicMustStage) || len(facts) != 0 {
						t.Errorf("(%+v, %v) with %d check calls, want ErrTopicMustStage", res, err, len(facts))
					}
					tkSame(t, "an alias add that must stage", before, tkSnap(t, s, tpOwnerA, key.Written))
					return
				}
				if err != nil || len(facts) != 1 || facts[0].LargestValue != int64(len(small)) || res.Tx.ValueRowsRead != store.TopicValueReadBound {
					t.Errorf("(%+v, %v) facts %+v, want the small value after exactly %d entries read", res, err, facts, store.TopicValueReadBound)
				}
			})
		}
	})
}

func TestTopicAliasAdd_RefusesARequestNoCoreCallerBuilds(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	aliases := tkKeys(t, testkit.TopicAliasPlatypus)
	for name, req := range map[string]store.TopicAliasAddRequest{
		"no owner":       {FoldedKey: w.keys[0].Folded, Aliases: aliases},
		"no key":         {Owner: w.owner, Aliases: aliases},
		"no aliases":     {Owner: w.owner, FoldedKey: w.keys[0].Folded},
		"an empty alias": {Owner: w.owner, FoldedKey: w.keys[0].Folded, Aliases: []store.TopicAddKey{{}}},
		"a repeated alias": {Owner: w.owner, FoldedKey: w.keys[0].Folded, Aliases: append(
			slicesClone(aliases), aliases...)},
	} {
		if _, err := w.s.AddTopicAliases(context.Background(), req, nil); err == nil || errors.Is(err, store.ErrTopicMustStage) {
			t.Errorf("%s: error %v, want a refusal", name, err)
		}
	}
	tkSame(t, "refused requests", before, tkSnap(t, w.s, w.owner, display))
}

func slicesClone(a []store.TopicAddKey) []store.TopicAddKey {
	return append([]store.TopicAddKey(nil), a...)
}

func TestTopicAliasRemove_DeletesTheNamedKeysWithoutRenumbering(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	other := tkSnap(t, w.s, w.owner, w.otherKey)
	ownerB := tkSnap(t, w.s, w.otherOwn, display)
	before := tkSnap(t, w.s, w.owner, display)

	// An alias, with an unknown key, a key of another Topic and a repeat named
	// beside it: only the Topic's own key is removed.
	res, err := tkRemoveAliases(t, w.s, w.owner, display, w.keys[1].Written, testkit.TopicAliasCapybara, w.otherKey)
	if err != nil || !res.Found || !reflect.DeepEqual(res.Removed, []bool{true, false, false}) {
		t.Fatalf("alias remove = (%+v, %v), want only the first key removed", res, err)
	}
	after := tkSnap(t, w.s, w.owner, display)
	if want := []string{w.keys[0].Written, w.keys[2].Written}; !reflect.DeepEqual(after.State.Written, want) {
		t.Errorf("keys %q, want %q", after.State.Written, want)
	}
	if want := []int64{0, 2}; !reflect.DeepEqual(after.State.Places, want) {
		t.Errorf("places %v, want %v (a gap, nothing renumbered)", after.State.Places, want)
	}
	if want := strings.Join(after.State.Written, "\n"); after.State.Document != want || !after.State.HasDocument {
		t.Errorf("key document %q, want %q", after.State.Document, want)
	}
	if after.State.Version != before.Counter+1 || after.Counter != before.Counter+1 {
		t.Errorf("key version %d and counter %d, want both %d", after.State.Version, after.Counter, before.Counter+1)
	}
	wantUsage := before.Usage
	wantUsage.BytesUsed -= int64(len(w.keys[1].Written))
	if after.Usage != wantUsage || !reflect.DeepEqual(after.Values, before.Values) {
		t.Errorf("usage %+v values %v, want usage %+v and the value rows unchanged", after.Usage, after.Values, wantUsage)
	}
	if res.Tx.Kind != store.TopicTxVisibleCommit || res.Tx.BudgetRows() != 0 {
		t.Errorf("transaction %+v, want one visible commit that wrote no budgeted row", res.Tx)
	}
	tkSame(t, "an alias remove of owner A (the other Topic)", tkTopicOnly(other), tkTopicOnly(tkSnap(t, w.s, w.owner, w.otherKey)))
	tkSame(t, "an alias remove of owner A (owner B's Topic)", tkNoCounter(ownerB), tkNoCounter(tkSnap(t, w.s, w.otherOwn, display)))
	tpCheckCounters(t, w.s, w.owner)

	// A new alias goes after the highest place, not into the gap.
	if _, _, err := tkAddAliases(t, w.s, w.owner, display, tkKeys(t, testkit.TopicAliasPlatypus), true); err != nil {
		t.Fatalf("alias add after a remove: %v", err)
	}
	if got := testkit.ReadTopicKeyState(t, w.s, w.owner, display).Places; !reflect.DeepEqual(got, []int64{0, 2, 3}) {
		t.Errorf("places %v after an add, want [0 2 3]", got)
	}
}

func TestTopicAliasRemove_PromotesTheLowestRemainingKeyWhenTheDisplayKeyGoes(t *testing.T) {
	w := tkNewWorld(t)
	// The display key is removed, addressing the Topic by it.
	res, err := tkRemoveAliases(t, w.s, w.owner, w.keys[0].Written, w.keys[0].Written)
	if err != nil || !res.Found || !reflect.DeepEqual(res.Removed, []bool{true}) {
		t.Fatalf("alias remove of the display key = (%+v, %v)", res, err)
	}
	st := testkit.ReadTopicKeyState(t, w.s, w.owner, w.keys[1].Written)
	if want := []string{w.keys[1].Written, w.keys[2].Written}; !reflect.DeepEqual(st.Written, want) || !reflect.DeepEqual(st.Places, []int64{0, 2}) {
		t.Errorf("keys %q at places %v, want %q at [0 2]: the lowest remaining key is the display key", st.Written, st.Places, want)
	}
	if want := strings.Join(st.Written, "\n"); st.Document != want {
		t.Errorf("key document %q, want %q", st.Document, want)
	}
	// The removed key no longer addresses the Topic.
	res, err = tkRemoveAliases(t, w.s, w.owner, w.keys[0].Written, w.keys[2].Written)
	if err != nil || res.Found || !reflect.DeepEqual(res.Removed, []bool{false}) {
		t.Errorf("alias remove by a removed key = (%+v, %v), want found false", res, err)
	}
	// And it is free again: another Topic may take it as an alias.
	if got, _, err := tkAddAliases(t, w.s, w.owner, w.otherKey, tkKeys(t, w.keys[0].Written), true); err != nil || !got.Found || got.Class[0] != store.TopicAliasFree {
		t.Errorf("alias add of a removed key = (%+v, %v), want it free", got, err)
	}
	tpCheckCounters(t, w.s, w.owner)
}

func TestTopicAliasRemove_RefusesToRemoveTheLastKey(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	// Every key named, in any order and repeated, with an unknown one beside.
	_, err := tkRemoveAliases(t, w.s, w.owner, display, w.keys[2].Written, testkit.TopicAliasCapybara, w.keys[0].Written, w.keys[1].Written, w.keys[2].Written)
	if !errors.Is(err, store.ErrTopicAliasRemoveLastKey) {
		t.Fatalf("error %v, want ErrTopicAliasRemoveLastKey", err)
	}
	tkSame(t, "a refused alias remove", before, tkSnap(t, w.s, w.owner, display))

	// A Topic of one key refuses its only key.
	one := tkSnap(t, w.s, w.owner, w.otherKey)
	if _, err := tkRemoveAliases(t, w.s, w.owner, w.otherKey, w.otherKey); !errors.Is(err, store.ErrTopicAliasRemoveLastKey) {
		t.Errorf("a Topic's only key: error %v, want ErrTopicAliasRemoveLastKey", err)
	}
	tkSame(t, "a refused alias remove of a Topic's only key", one, tkSnap(t, w.s, w.owner, w.otherKey))
}

func TestTopicAliasRemove_AKeyChangelessCallChangesNothing(t *testing.T) {
	w := tkNewWorld(t)
	display := w.keys[0].Written
	before := tkSnap(t, w.s, w.owner, display)
	res, err := tkRemoveAliases(t, w.s, w.owner, display, testkit.TopicAliasCapybara, w.otherKey)
	if err != nil || !res.Found || !reflect.DeepEqual(res.Removed, []bool{false, false}) {
		t.Fatalf("alias remove of no key of the Topic = (%+v, %v)", res, err)
	}
	tkSame(t, "an alias remove that removes nothing", before, tkSnap(t, w.s, w.owner, display))

	// An unknown key, an owner with no record and an invalid request.
	owners := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_owners`)
	if res, err := tkRemoveAliases(t, w.s, w.owner, testkit.TopicAliasCapybara, display); err != nil || res.Found || !reflect.DeepEqual(res.Removed, []bool{false}) {
		t.Errorf("alias remove by an unknown key = (%+v, %v), want found false", res, err)
	}
	if res, err := tkRemoveAliases(t, w.s, tkNoRecordOwner, display, display); err != nil || res.Found {
		t.Errorf("alias remove by an owner with no record = (%+v, %v), want found false", res, err)
	}
	if got := tpInt(t, w.s.DB(), `SELECT COUNT(*) FROM topic_owners`); got != owners {
		t.Errorf("%d owner records, was %d", got, owners)
	}
	if _, err := w.s.RemoveTopicAliases(context.Background(), store.TopicAliasRemoveRequest{Owner: w.owner, FoldedKey: w.keys[0].Folded}); err == nil {
		t.Errorf("a request with no keys: no error")
	}
	tkSame(t, "unknown keys", before, tkSnap(t, w.s, w.owner, display))
}
