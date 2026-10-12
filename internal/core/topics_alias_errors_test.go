package core_test

// Scope: alias add's and alias remove's rows of the shared Topic tier table
// (Topics SRD SR-7.1 to SR-7.4, SR-17.5, SR-5.6, SR-5.7), kept apart from
// topics_errors_test.go (whose Epic sections it continues) so that file stays
// the add, read and search rows. Tier 5 is key, aliases (none given, then the
// lowest-position failure of the key rules, found by the streaming check even
// past the per-call limit), owner, intent (no refusal). Tier 7 is the per-call
// limit before any database work and, for add inside the commit, the key-size
// cap by position and then the embedding bound; tier 8 is add's key conflict
// (lowest position) and remove's last-key refusal; tier 9 is add's storage
// cap, only when it adds a key. Each row is one refusal, byte-identical for
// admin (a fresh owner) and the owner itself, on both forms. The staged
// routing point is not asserted (Task 2 replaces it).
//
//   - TestTopicsErrors_AliasRows: every tier and the order within and between
//     tiers 5, 7, 8 and 9, with no change after a refusal.
//     Its alias pairs are testkit.TopicAliasPairs (CE-23).
//   - TestTopicsErrors_AliasTier2WhenTheWriteLockOutlastsTheBusyTimeout:
//     tier 2 mid-call, both operations.
//   - TestTopicsErrors_AliasFullKeySetIsAtTheBound: the 2,668-key Topic
//     refuses one more alias at tier 7.
//   - TestTopicsErrors_AliasTexts: the texts, figures and tiers.
//   - TestTopicsErrors_AliasPairsReportTheEarlierTier: tiers 2, 3 and 4 over
//     the later ones.
//   - TestTopicsErrors_AliasNoSubmittedTextInErrors: no error echoes the
//     request (CE-25).
//
// Helpers use the TE suffix or the `al` prefix; the request and world helpers
// are topics_alias_test.go's (talFormsTO, talSnap) and the assertion is
// topics_errors_test.go's (assertRmRefusedTE).

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// alReqTE is one alias add or alias remove call. A nil aliases slice with
// aliasesAbsent set is `aliases` not given at all.
type alReqTE struct {
	caller              core.CallerDeclaration
	key                 string
	keySupplied         bool
	aliases             []string
	aliasesAbsent       bool
	owner               string
	ownerSupplied       bool
	intent              string
	intentSupplied      bool
	addOnly, removeOnly bool
}

// run calls alias add or alias remove (op "add" or "remove") on form f.
func (r alReqTE) run(ctx context.Context, op string, f talFormTO, e *addEnvTO, opts ...core.TopicOption) (any, error) {
	if op == "add" {
		req := testkit.CoreTopicAliasAddRequest(r.caller, r.key, r.aliases...)
		req.KeySupplied = r.keySupplied
		if r.aliasesAbsent {
			req.Aliases = nil
		}
		req.Owner, req.OwnerSupplied, req.Intent, req.IntentSupplied = r.owner, r.ownerSupplied, r.intent, r.intentSupplied
		return f.add(ctx, e, req, opts...)
	}
	req := testkit.CoreTopicAliasRemoveRequest(r.caller, r.key, r.aliases...)
	req.KeySupplied = r.keySupplied
	if r.aliasesAbsent {
		req.Aliases = nil
	}
	req.Owner, req.OwnerSupplied, req.Intent, req.IntentSupplied = r.owner, r.ownerSupplied, r.intent, r.intentSupplied
	return f.remove(ctx, e, req, opts...)
}

// opsTE are the operations a request runs against.
func (r alReqTE) opsTE() []string {
	switch {
	case r.addOnly:
		return []string{"add"}
	case r.removeOnly:
		return []string{"remove"}
	}
	return []string{"add", "remove"}
}

// aliasRuleErrTE is the tier-5 error of an alias at position pos refused for a
// key refusal's rule text.
func aliasRuleErrTE(t *testing.T, rule string, pos int64) *core.TopicError {
	t.Helper()
	switch rule {
	case testkit.TopicKeyRuleEmpty:
		return core.TopicAliasError(pos, topickey.RuleEmpty)
	case testkit.TopicKeyRuleInvalidUTF8:
		return core.TopicAliasError(pos, topickey.RuleInvalidUTF8)
	case testkit.TopicKeyRuleControlOrFormat:
		return core.TopicAliasError(pos, topickey.RuleControlOrFormat)
	}
	t.Fatalf("unknown key rule text %q", rule)
	return nil
}

// alWorldTE is the owner's state every alias row runs against: the bound
// scenario's Topic (fifteen keys, one value of the value cap) and another Topic keyed
// TopicAliasWombat that also has the scenario's long key.
type alWorldTE struct {
	owner string
	used  int64 // the owner's stored bytes
}

// alSeedWorldTE seeds owner's world through core's add.
func (e *addEnvTO) alSeedWorldTE(t *testing.T, owner string) alWorldTE {
	t.Helper()
	e.talSeedBound(t, talFormsTO[0], owner)
	e.rmSeedTO(t, owner, testkit.TopicAliasWombat, []byte(testkit.TopicAliasValue))
	e.talAdded(t, talFormsTO[0], owner, testkit.TopicAliasWombat, testkit.TopicAliasBoundScenario().LongKey)
	return alWorldTE{owner: owner, used: e.usageTO(t, owner).BytesUsed}
}

// alRowTE is one refused call as a change to a valid base call (the scenario's
// key and one free alias) for the operations the row names. caps, when set,
// is the configuration the call runs under; want gets the world's stored bytes.
type alRowTE struct {
	name      string
	mod       func(r *alReqTE)
	addOnl    bool
	removeOnl bool
	adminOnly bool
	caps      *testkit.TopicsCaps
	want      func(used int64) *core.TopicError
}

// alRowsTE are the refused calls of alias add and alias remove, in tier order.
func alRowsTE(t *testing.T) []alRowTE {
	t.Helper()
	sc := testkit.TopicAliasBoundScenario()
	var rows []alRowTE
	add := func(r alRowTE) { rows = append(rows, r) }
	fixed := func(err *core.TopicError) func(int64) *core.TopicError {
		return func(int64) *core.TopicError { return err }
	}
	setKey := func(key string) func(*alReqTE) {
		return func(r *alReqTE) { r.key, r.keySupplied = key, true }
	}
	setAliases := func(a ...string) func(*alReqTE) {
		return func(r *alReqTE) { r.aliases, r.aliasesAbsent = a, false }
	}
	both := func(ms ...func(*alReqTE)) func(*alReqTE) {
		return func(r *alReqTE) {
			for _, m := range ms {
				m(r)
			}
		}
	}
	malformedOwner := func(r *alReqTE) { r.owner, r.ownerSupplied = testkit.CallerMalformedPosterID, true }
	free, taken := testkit.TopicAliasPlatypus, testkit.TopicAliasWombat
	invalidKey, emptyKey, controlKey := testkit.TopicKeyRefusedInvalidUTF8[0], testkit.TopicKeyRefusedEmpty[0], testkit.TopicKeyRefusedControlOrFormat[0]
	lim := testkit.TopicAliasCallLimitCases()
	over, overTotal, far, farTotal := lim.Over, lim.OverTotal, lim.Far, lim.FarTotal
	upperKeys := make([]string, len(sc.Keys))
	for i, k := range sc.Keys {
		upperKeys[i] = strings.ToUpper(k)
	}

	add(alRowTE{name: "tier 5: key not supplied", want: fixed(core.ErrTopicKeyRequired), mod: func(r *alReqTE) { r.key, r.keySupplied = "", false }})
	for _, set := range [][]testkit.TopicKeyRefusal{testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat} {
		for _, c := range set {
			add(alRowTE{name: "tier 5: key " + c.Name, mod: setKey(c.Input), want: fixed(keyRuleErrTE(t, c.Rule))})
			add(alRowTE{name: "tier 5: alias " + c.Name, mod: setAliases(free, c.Input), want: fixed(aliasRuleErrTE(t, c.Rule, 1))})
		}
	}
	add(alRowTE{name: "tier 5: aliases absent", want: fixed(core.ErrTopicAliasesNoneGiven), mod: func(r *alReqTE) { r.aliases, r.aliasesAbsent = nil, true }})
	add(alRowTE{name: "tier 5: aliases an empty list", want: fixed(core.ErrTopicAliasesNoneGiven), mod: setAliases()})
	add(alRowTE{name: "tier 5: the lowest failing position is reported", want: fixed(aliasRuleErrTE(t, controlKey.Rule, 2)),
		mod: setAliases(free, taken, controlKey.Input, emptyKey.Input)})
	add(alRowTE{name: "tier 5: key before aliases (invalid key, invalid alias)", want: fixed(core.ErrTopicKeyInvalidUTF8),
		mod: both(setKey(invalidKey.Input), setAliases(emptyKey.Input))})
	add(alRowTE{name: "tier 5: key before aliases (no key, no aliases)", want: fixed(core.ErrTopicKeyRequired),
		mod: func(r *alReqTE) { r.key, r.keySupplied, r.aliases, r.aliasesAbsent = "", false, nil, true }})
	add(alRowTE{name: "tier 5: owner alone", adminOnly: true, want: fixed(core.ErrTopicOwnerMalformed), mod: malformedOwner})
	add(alRowTE{name: "tier 5: key before owner (invalid key, malformed owner)", adminOnly: true, want: fixed(core.ErrTopicKeyInvalidUTF8),
		mod: both(setKey(invalidKey.Input), malformedOwner)})
	add(alRowTE{name: "tier 5: aliases before owner (invalid alias, malformed owner)", adminOnly: true,
		want: fixed(aliasRuleErrTE(t, emptyKey.Rule, 0)), mod: both(setAliases(emptyKey.Input), malformedOwner)})
	add(alRowTE{name: "tier 5: aliases before owner (none given, malformed owner)", adminOnly: true,
		want: fixed(core.ErrTopicAliasesNoneGiven), mod: both(setAliases(), malformedOwner)})

	add(alRowTE{name: "tier 7: one byte over the per-call limit", mod: setAliases(over...), want: fixed(core.TopicAliasesOverCallLimitError(overTotal))})
	add(alRowTE{name: "tier 7: several times the limit reports the true total", mod: setAliases(far...), want: fixed(core.TopicAliasesOverCallLimitError(farTotal))})
	add(alRowTE{name: "tier 5 over 7: an invalid alias found past the limit is reported at its position",
		mod: setAliases(append(slices.Clone(over), emptyKey.Input)...), want: fixed(aliasRuleErrTE(t, emptyKey.Rule, int64(len(over))))})
	add(alRowTE{name: "tier 5 over 7: an invalid key, over the limit", mod: both(setKey(invalidKey.Input), setAliases(over...)),
		want: fixed(core.ErrTopicKeyInvalidUTF8)})
	add(alRowTE{name: "tier 5 over 7: a malformed owner, over the limit", adminOnly: true, mod: both(malformedOwner, setAliases(over...)),
		want: fixed(core.ErrTopicOwnerMalformed)})
	add(alRowTE{name: "tier 7 over 8: another Topic's key, over the limit", addOnl: true, mod: setAliases(append([]string{taken}, over...)...),
		want: fixed(core.TopicAliasesOverCallLimitError(overTotal + int64(len(taken))))})

	keyCap := sc.Caps.With(testkit.TopicsConfigKeyMaxKeyBytes, int64(len(sc.FitAlias)))
	storageZero := sc.Caps.With(testkit.TopicsConfigKeyMaxStorageBytes, 0)
	bothCaps := keyCap.With(testkit.TopicsConfigKeyMaxStorageBytes, 0)
	tooLarge := func(pos int64, alias string) func(int64) *core.TopicError {
		return fixed(core.TopicAliasTooLargeError(pos, int64(len(alias)), int64(len(sc.FitAlias))))
	}
	longer := testkit.TopicAliasOfSize(len(sc.OverAlias) + 1)
	add(alRowTE{name: "tier 7: a new alias over the key cap", addOnl: true, caps: &keyCap, mod: setAliases(sc.OverAlias), want: tooLarge(0, sc.OverAlias)})
	add(alRowTE{name: "tier 7: the lowest new alias over the key cap, whatever fits beside it", addOnl: true, caps: &keyCap,
		mod: setAliases(sc.FitAlias, longer, sc.OverAlias), want: tooLarge(1, longer)})
	add(alRowTE{name: "tier 7: one byte over the embedding bound", addOnl: true, mod: setAliases(sc.OverAlias), want: fixed(core.TopicAliasesBoundError(sc.OverSize))})
	for _, p := range testkit.TopicAliasPairs() {
		caps := p.Caps
		add(alRowTE{name: "CE-23: " + p.Name, addOnl: true, caps: &caps, mod: setAliases(p.Aliases...), want: fixed(p.Want)})
	}
	add(alRowTE{name: "tier 7 over 9: the bound, a zero storage cap", addOnl: true, caps: &storageZero, mod: setAliases(sc.OverAlias),
		want: fixed(core.TopicAliasesBoundError(sc.OverSize))})
	add(alRowTE{name: "tier 7 over 9: the key cap, a zero storage cap", addOnl: true, caps: &bothCaps, mod: setAliases(sc.OverAlias), want: tooLarge(0, sc.OverAlias)})

	add(alRowTE{name: "tier 8: another Topic's display key", addOnl: true, mod: setAliases(free, taken), want: fixed(core.TopicAliasConflictError(1))})
	add(alRowTE{name: "tier 8: another Topic's key in another casing, at the lowest conflict", addOnl: true,
		mod: setAliases(free, testkit.TopicAliasWombatUpper, strings.ToUpper(sc.LongKey)), want: fixed(core.TopicAliasConflictError(1))})
	add(alRowTE{name: "tier 8: removing every key", removeOnl: true, mod: setAliases(sc.Keys...), want: fixed(core.ErrTopicAliasesLastKey)})
	add(alRowTE{name: "tier 8: removing every key, in another casing with other names beside it", removeOnl: true,
		mod: setAliases(slices.Concat([]string{free}, upperKeys, []string{taken})...), want: fixed(core.ErrTopicAliasesLastKey)})
	add(alRowTE{name: "tier 8: removing every key under every cap at zero", removeOnl: true, caps: &bothCaps, mod: setAliases(sc.Keys...),
		want: fixed(core.ErrTopicAliasesLastKey)})

	add(alRowTE{name: "tier 9: the storage cap, one new alias", addOnl: true, caps: &storageZero, mod: setAliases(sc.FitAlias),
		want: func(used int64) *core.TopicError { return core.TopicCapStorageError(used, 0) }})
	return rows
}

// TestTopicsErrors_AliasRows: every refused call of alRowsTE gets exactly its
// error, at its tier, with no result and no change (the Topic's key state,
// the counter, the values and the usage as before) on both forms and for each
// actor: admin for a fresh owner and the owner itself (a bot), whose text is
// the same.
func TestTopicsErrors_AliasRows(t *testing.T) {
	e := newAddEnvTO(t)
	rows := alRowsTE(t)
	sc := testkit.TopicAliasBoundScenario()
	admin := core.DeclareCaller(e.fx.secrets.admin.Reveal())
	bot := testkit.TopicUsageBotOne.Owner
	type actor struct {
		name   string
		caller core.CallerDeclaration
		owner  string
		asSelf bool
	}
	actors := []actor{
		{"admin for a fresh owner", admin, distinctPosterTE(t), false},
		{"the bot as owner", core.DeclareCaller(bot), bot, true},
	}
	worlds := map[string]alWorldTE{}
	for _, a := range actors {
		worlds[a.name] = e.alSeedWorldTE(t, a.owner)
	}
	for _, row := range rows {
		for _, op := range []string{"add", "remove"} {
			if (row.addOnl && op != "add") || (row.removeOnl && op != "remove") {
				continue
			}
			for _, f := range talFormsTO {
				for _, a := range actors {
					if row.adminOnly && a.asSelf {
						continue
					}
					t.Run(op+"/"+f.name+"/"+row.name+"/"+a.name, func(t *testing.T) {
						w := worlds[a.name]
						r := alReqTE{caller: a.caller, key: sc.Key, keySupplied: true, aliases: []string{testkit.TopicAliasPlatypus}}
						if !a.asSelf {
							r.owner, r.ownerSupplied = w.owner, true
						}
						row.mod(&r)
						var opts []core.TopicOption
						if row.caps != nil {
							opts = append(opts, capOptTO(*row.caps))
						}
						before := e.talSnap(t, w.owner, sc.Key)
						res, err := r.run(context.Background(), op, f, e, opts...)
						assertRmRefusedTE(t, row.name, res, err, row.want(w.used), []string{testkit.TopicAliasPlatypus}, e.fx.secrets.admin, e.fx.secrets.wrong)
						e.talWantUnchanged(t, "a refused alias "+op, before, w.owner, sc.Key)
					})
				}
			}
		}
	}
}

// TestTopicsErrors_AliasTier2WhenTheWriteLockOutlastsTheBusyTimeout: with the
// write lock held by another connection for longer than store.BusyTimeout, alias
// add and alias remove fail with exactly the database-unavailable error, on both
// forms, and nothing is visible.
func TestTopicsErrors_AliasTier2WhenTheWriteLockOutlastsTheBusyTimeout(t *testing.T) {
	key := testkit.TopicKeyPlaceholder
	e := newAddEnvTO(t)
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.talSeed(t, f, owner, key, testkit.TopicAliasPlatypus)
			before := e.talSnap(t, owner, key)
			testkit.HoldStoreWriteLock(t, e.fx.h.StateDir)
			for _, op := range []string{"add", "remove"} {
				r := alReqTE{caller: e.talAdmin(), key: key, keySupplied: true, aliases: []string{testkit.TopicAliasPlatypus}, owner: owner, ownerSupplied: true}
				if op == "add" {
					r.aliases = []string{testkit.TopicAliasCapybara}
				}
				start := time.Now()
				res, err := r.run(context.Background(), op, f, e)
				assertRmRefusedTE(t, "write lock held/"+op, res, err, core.ErrTopicDatabaseUnavailable, []string{owner}, e.fx.secrets.admin)
				if waited := time.Since(start); waited < store.BusyTimeout {
					t.Errorf("%s failed after %v, want a wait of the store's busy timeout %v", op, waited, store.BusyTimeout)
				}
				e.talWantUnchanged(t, "an alias "+op+" that waited out the write lock", before, owner, key)
			}
		})
	}
}

// TestTopicsErrors_AliasFullKeySetIsAtTheBound: the 2,668-key Topic (built by
// alias adds of at most the inline count each) sits exactly at the bound, so
// one more alias is refused at tier 7 reporting the computed size, and nothing
// changes.
func TestTopicsErrors_AliasFullKeySetIsAtTheBound(t *testing.T) {
	e := newAddEnvTO(t)
	set := testkit.TopicAliasFullSetOf()
	for _, f := range talFormsTO {
		t.Run(f.name, func(t *testing.T) {
			owner := distinctPosterTE(t)
			e.rmSeedTO(t, owner, set.Display, set.Value)
			for _, batch := range set.Batches {
				e.talAdded(t, f, owner, set.Display, batch...)
			}
			before := e.talSnap(t, owner, set.Display)
			if got := len(before.state.Written); got != len(set.Keys) {
				t.Fatalf("premise: the Topic holds %d keys, want %d", got, len(set.Keys))
			}
			_, err := e.talAddCall(f, owner, set.Display, []string{set.Extra})
			e.talWantRefusal(t, "one more alias on the full key set", err, core.TopicAliasesBoundError(set.OverSize), set.Extra)
			e.talWantUnchanged(t, "an alias add past the full key set", before, owner, set.Display)
		})
	}
}

// TestTopicsErrors_AliasTexts: the alias errors are their constant frames with
// the position or the figures in them, at their tiers, wrapped to
// ErrTopicRefused, and equal only to an error of the same text. The frames'
// wording is the testkit pin test's.
func TestTopicsErrors_AliasTexts(t *testing.T) {
	const i, n, limit = testkit.TopicAddFigurePosition, testkit.TopicAddFigureSize, testkit.TopicAddFigureLimit
	rows := []struct {
		name string
		got  *core.TopicError
		tier core.TopicTier
		text string
	}{
		{"none given", core.ErrTopicAliasesNoneGiven, core.TopicTierValidation, core.TopicTextAliasesNoneGiven},
		{"last key", core.ErrTopicAliasesLastKey, core.TopicTierConflict, core.TopicTextAliasesLastKey},
		{"alias rule, empty", core.TopicAliasError(i, topickey.RuleEmpty), core.TopicTierValidation,
			fmt.Sprintf("%s: %s", topickey.AliasParam(int(i)), topickey.RuleTextEmpty)},
		{"alias rule, invalid UTF-8", core.TopicAliasError(i, topickey.RuleInvalidUTF8), core.TopicTierValidation,
			fmt.Sprintf("%s: %s", topickey.AliasParam(int(i)), topickey.RuleTextInvalidUTF8)},
		{"alias rule, control or format", core.TopicAliasError(i, topickey.RuleControlOrFormat), core.TopicTierValidation,
			fmt.Sprintf("%s: %s", topickey.AliasParam(int(i)), topickey.RuleTextControlOrFormat)},
		{"per-call limit", core.TopicAliasesOverCallLimitError(n), core.TopicTierLimit,
			fmt.Sprintf("%s: %d bytes in this call exceeds the %d-byte per-call limit", core.TopicAliasesParam, n, core.TopicPerCallLimit)},
		{"alias size", core.TopicAliasTooLargeError(i, n, limit), core.TopicTierLimit,
			fmt.Sprintf("%s: %d bytes exceeds the %d-byte key limit", topickey.AliasParam(int(i)), n, limit)},
		{"embedding bound", core.TopicAliasesBoundError(n), core.TopicTierLimit,
			fmt.Sprintf("%s: %d bytes with the Topic's keys exceeds the %d-byte embedding bound", core.TopicAliasesParam, n, core.TopicEmbeddingBound)},
		{"key conflict", core.TopicAliasConflictError(i), core.TopicTierConflict,
			fmt.Sprintf("%s: already a key of another Topic; merge the two Topics instead", topickey.AliasParam(int(i)))},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.got.Error() != r.text || r.got.Text() != r.text || r.got.Tier() != r.tier {
				t.Errorf("got (%d, %q), want (%d, %q)", r.got.Tier(), r.got.Error(), r.tier, r.text)
			}
			if !errors.Is(r.got, core.ErrTopicRefused) || !errors.Is(fmt.Errorf("wrapped: %w", r.got), r.got) {
				t.Errorf("errors.Is: the error does not match ErrTopicRefused, or not itself through wrapping")
			}
			if tier, ok := core.TopicErrorTier(fmt.Errorf("wrapped: %w", r.got)); !ok || tier != r.tier {
				t.Errorf("TopicErrorTier(wrapped) = (%d, %v), want (%d, true)", tier, ok, r.tier)
			}
		})
	}
	if errors.Is(core.TopicAliasConflictError(i), core.TopicAliasConflictError(i+1)) ||
		errors.Is(core.TopicAliasError(i, topickey.RuleEmpty), core.TopicAliasError(i+1, topickey.RuleEmpty)) {
		t.Errorf("errors of different positions match")
	}
	if got := core.TopicAliasParams(); !slices.Equal(got, []string{"key", "aliases", "owner", "intent"}) {
		t.Errorf("TopicAliasParams = %v, want key, aliases, owner, intent in documented order", got)
	}
}

// TestTopicsErrors_AliasPairsReportTheEarlierTier: every co-occurring pair of
// tiers 2, 3, 4, 5 and 7 that alias add and alias remove can produce reports
// the earlier tier (the pairs among 5 and 7 are rows of
// TestTopicsErrors_AliasRows): tier 2 over every other (serve: the probe down
// or no store; the CLI: a database that exists but cannot be read), tier 3
// over 4, 5 and 7, tier 4 over 5 and 7.
func TestTopicsErrors_AliasPairsReportTheEarlierTier(t *testing.T) {
	e := newAddEnvTO(t)
	unreadable := unreadableStateDirTE(t, e.fx)
	ctx := context.Background()
	secrets := e.fx.secrets
	undeclared := core.CallerDeclaration{}
	wrong := core.DeclareCaller(secrets.wrong.Reveal())
	bot := core.DeclareCaller(testkit.TopicUsageBotOne.Owner)
	admin := core.DeclareCaller(secrets.admin.Reveal())
	otherBot := testkit.TopicUsageBotTwo.Owner
	badAlias := testkit.TopicKeyRefusedEmpty[0]
	lim := testkit.TopicAliasCallLimitCases()
	overLimit := lim.Over
	valid := []string{testkit.TopicAliasPlatypus}

	mk := func(c core.CallerDeclaration, owner string, supplied bool, aliases ...string) alReqTE {
		return alReqTE{caller: c, key: testkit.TopicKeyPlaceholder, keySupplied: true, aliases: aliases, owner: owner, ownerSupplied: supplied}
	}
	type pair struct {
		name string
		req  alReqTE
		want *core.TopicError
	}
	alone := []pair{
		{"tier 3: an undeclared caller", mk(undeclared, "", false, valid...), core.ErrTopicCallerIdentityRequired},
		{"tier 4: a bot supplying owner", mk(bot, otherBot, true, valid...), core.ErrTopicAdminCallerRequired},
		{"tier 4: a bot supplying its own identity as owner", mk(bot, testkit.TopicUsageBotOne.Owner, true, valid...), core.ErrTopicAdminCallerRequired},
		{"tier 4: a bot supplying an empty owner", mk(bot, "", true, valid...), core.ErrTopicAdminCallerRequired},
		{"tier 4: admin with no owner", mk(admin, "", false, valid...), core.ErrTopicOwnerRequired},
		{"tier 5: admin supplying the admin secret as owner", mk(admin, secrets.admin.Reveal(), true, valid...), core.ErrTopicOwnerMalformed},
		{"tier 5: an invalid alias", mk(admin, otherBot, true, badAlias.Input), aliasRuleErrTE(t, badAlias.Rule, 0)},
		{"tier 7: over the per-call limit", mk(admin, otherBot, true, overLimit...), core.TopicAliasesOverCallLimitError(lim.OverTotal)},
	}
	run := func(t *testing.T, p pair, body func(op string, f talFormTO) (any, error), want *core.TopicError, forms ...talFormTO) {
		t.Helper()
		for _, op := range p.req.opsTE() {
			for _, f := range forms {
				res, err := body(op, f)
				assertRmRefusedTE(t, p.name+"/"+op+"/"+f.name, res, err, want, []string{p.req.owner}, secrets.admin, secrets.wrong)
			}
		}
	}
	for _, p := range alone {
		t.Run("premise: "+p.name, func(t *testing.T) {
			run(t, p, func(op string, f talFormTO) (any, error) { return p.req.run(ctx, op, f, e) }, p.want, talFormsTO...)
		})
	}

	// Tier 2 over every other.
	for _, p := range alone {
		t.Run("tier 2 over "+p.name+"/open store, probe down", func(t *testing.T) {
			run(t, p, func(op string, f talFormTO) (any, error) { return p.req.run(ctx, op, f, e, probeDownTE()) },
				core.ErrTopicDatabaseUnavailable, talFormsTO[0])
		})
		t.Run("tier 2 over "+p.name+"/open store, no store", func(t *testing.T) {
			for _, op := range p.req.opsTE() {
				var res any
				var err error
				if op == "add" {
					res, err = core.TopicAliasAdd(ctx, nil, testkit.CoreTopicAliasAddRequest(p.req.caller, p.req.key, p.req.aliases...), core.WithTopicDeployment(e.d))
				} else {
					res, err = core.TopicAliasRemove(ctx, nil, testkit.CoreTopicAliasRemoveRequest(p.req.caller, p.req.key, p.req.aliases...), core.WithTopicDeployment(e.d))
				}
				assertRmRefusedTE(t, "no store/"+op, res, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
			}
		})
		t.Run("tier 2 over "+p.name+"/state directory, unreadable database", func(t *testing.T) {
			// As the one-shot CLI does: resolve read-only first.
			d, err := core.ResolveTopicDeploymentStateDir(ctx, unreadable)
			if err != nil {
				for _, op := range p.req.opsTE() {
					assertRmRefusedTE(t, "unreadable database/"+op, struct{}{}, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
				}
				return
			}
			t.Fatalf("premise: the unreadable database resolved a deployment %v", d)
		})
	}

	// Classification over an unreadable database, on a deployment resolved
	// before it became unreadable: an accepted declaration must be read.
	t.Run("tier 2 at classification over an accepted bot's call", func(t *testing.T) {
		r := mk(bot, "", false, valid...)
		res1, err := core.TopicAliasAddStateDir(ctx, unreadable, testkit.CoreTopicAliasAddRequest(r.caller, r.key, r.aliases...), core.WithTopicDeployment(e.d))
		assertRmRefusedTE(t, "classification/add", res1, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
		res2, err := core.TopicAliasRemoveStateDir(ctx, unreadable, testkit.CoreTopicAliasRemoveRequest(r.caller, r.key, r.aliases...), core.WithTopicDeployment(e.d))
		assertRmRefusedTE(t, "classification/remove", res2, err, core.ErrTopicDatabaseUnavailable, nil, secrets.admin)
	})

	// Tier 3 over 4, 5 and 7; tier 4 over 5 and 7.
	later := []pair{
		{"tier 3 over 4: undeclared supplying owner", mk(undeclared, otherBot, true, valid...), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: wrong secret with an invalid alias", mk(wrong, "", false, badAlias.Input), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 5: undeclared with a malformed owner", mk(undeclared, testkit.CallerMalformedPosterID, true, valid...), core.ErrTopicCallerIdentityRequired},
		{"tier 3 over 7: undeclared over the per-call limit", mk(undeclared, "", false, overLimit...), core.ErrTopicCallerIdentityRequired},
		{"tier 4 over 5: a bot supplying owner, an invalid alias", mk(bot, otherBot, true, badAlias.Input), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: a bot supplying a malformed owner", mk(bot, testkit.CallerMalformedPosterID, true, valid...), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 7: a bot supplying owner, over the per-call limit", mk(bot, otherBot, true, overLimit...), core.ErrTopicAdminCallerRequired},
		{"tier 4 over 5: admin with no owner, an invalid alias", mk(admin, "", false, badAlias.Input), core.ErrTopicOwnerRequired},
		{"tier 4 over 7: admin with no owner, over the per-call limit", mk(admin, "", false, overLimit...), core.ErrTopicOwnerRequired},
	}
	for _, p := range later {
		t.Run(p.name, func(t *testing.T) {
			run(t, p, func(op string, f talFormTO) (any, error) { return p.req.run(ctx, op, f, e) }, p.want, talFormsTO...)
		})
	}
}

// TestTopicsErrors_AliasNoSubmittedTextInErrors: with run-time distinctive
// values for the key, the aliases, `owner`, `intent` and the declaration, no
// alias add or alias remove error of any tier (2 by the probe, 3, 4, 5, 7, 8
// and 9) contains any of them, nor any secret.
func TestTopicsErrors_AliasNoSubmittedTextInErrors(t *testing.T) {
	e := newAddEnvTO(t)
	secrets := e.fx.secrets
	ctx := context.Background()
	key, alias, taken, intent := distinctTE(t), distinctTE(t), distinctTE(t), distinctTE(t)
	declared, wellFormed, malformed := distinctPosterTE(t), distinctPosterTE(t), distinctTE(t)
	submitted := []string{key, alias, taken, intent, declared, wellFormed, malformed}
	admin := core.DeclareCaller(secrets.admin.Reveal())
	e.rmSeedTO(t, wellFormed, key, []byte(testkit.TopicAliasValue))
	e.rmSeedTO(t, wellFormed, taken, []byte(testkit.TopicAliasValue))
	mk := func(c core.CallerDeclaration, owner string, aliases ...string) alReqTE {
		return alReqTE{caller: c, key: key, keySupplied: true, aliases: aliases, owner: owner, ownerSupplied: true, intent: intent, intentSupplied: true}
	}
	only := func(r alReqTE, add bool) alReqTE {
		r.addOnly, r.removeOnly = add, !add
		return r
	}
	tiny := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxKeyBytes, 1))
	zero := capOptTO(testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxStorageBytes, 0))
	overLimit := strings.Repeat(alias, core.TopicPerCallLimit/len(alias)+1)
	rows := []struct {
		name string
		req  alReqTE
		opts []core.TopicOption
		want *core.TopicError
	}{
		{"tier 2", mk(admin, wellFormed, alias), []core.TopicOption{probeDownTE()}, core.ErrTopicDatabaseUnavailable},
		{"tier 3, unknown poster", mk(core.DeclareCaller(declared), wellFormed, alias), nil, core.ErrTopicCallerIdentityRequired},
		{"tier 4, a bot supplying owner", mk(core.DeclareCaller(testkit.TopicUsageBotOne.Owner), wellFormed, alias), nil, core.ErrTopicAdminCallerRequired},
		{"tier 5, an invalid alias", mk(admin, wellFormed, alias, alias+"\x00"), nil, core.TopicAliasError(1, topickey.RuleControlOrFormat)},
		{"tier 5, a malformed owner", mk(admin, malformed, alias), nil, core.ErrTopicOwnerMalformed},
		{"tier 5, an invalid key", func() alReqTE { r := mk(admin, wellFormed, alias); r.key += "\x00"; return r }(), nil, core.ErrTopicKeyControlOrFormat},
		{"tier 7, the per-call limit", mk(admin, wellFormed, overLimit), nil, core.TopicAliasesOverCallLimitError(int64(len(overLimit)))},
		{"tier 7, the key cap", only(mk(admin, wellFormed, alias), true), []core.TopicOption{tiny}, core.TopicAliasTooLargeError(0, int64(len(alias)), 1)},
		{"tier 8, a conflict", only(mk(admin, wellFormed, alias, taken), true), nil, core.TopicAliasConflictError(1)},
		{"tier 8, the last key", only(mk(admin, wellFormed, key), false), nil, core.ErrTopicAliasesLastKey},
		{"tier 9, the storage cap", only(mk(admin, wellFormed, alias), true), []core.TopicOption{zero},
			core.TopicCapStorageError(e.usageTO(t, wellFormed).BytesUsed, 0)},
	}
	for _, f := range talFormsTO {
		for _, row := range rows {
			for _, op := range row.req.opsTE() {
				t.Run(f.name+"/"+op+"/"+row.name, func(t *testing.T) {
					res, err := row.req.run(ctx, op, f, e, row.opts...)
					assertRmRefusedTE(t, row.name, res, err, row.want, submitted, secrets.admin, secrets.wrong)
				})
			}
		}
	}
}
