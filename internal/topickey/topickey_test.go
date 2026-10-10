package topickey_test

// Scope: the SR-3.1 key pipeline (trim, check order and rule texts,
// written and folded forms), the SR-3.2 golden table and the Unicode
// 15.0.0 version guard (SR-17.5, part). Topic operations, the store
// and the CLI and MCP surfaces that call the pipeline are tested by
// later Epics. Every key input and expected outcome comes from
// testkit/topics_fixture.go (SR-17.6); this file holds no key literal.
//
// The package is tested from outside (topickey_test) because testkit
// imports internal/core, which imports this package.

import (
	"errors"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// frozenUnicodeVersion is the Unicode version the pipeline is frozen
// at (SR-3.2). The guard compares against this value, never against
// topickey.UnicodeVersion, so editing the package's constant cannot
// satisfy it.
const frozenUnicodeVersion = "15.0.0"

// checkRow runs the pipeline on row.Input under the key label and
// asserts the row's outcome byte for byte.
func checkRow(t *testing.T, row testkit.TopicKeyRow) {
	t.Helper()
	got, err := topickey.Parse(topickey.ParamKey, row.Input)
	if row.Rule != "" {
		checkRefused(t, topickey.ParamKey, row.Input, row.Rule, got, err)
		return
	}
	if err != nil {
		t.Fatalf("Parse(%q) refused: %v", row.Input, err)
	}
	if got.Written != row.Written {
		t.Errorf("Parse(%q).Written = %q, want %q", row.Input, got.Written, row.Written)
	}
	if got.Folded != row.Folded {
		t.Errorf("Parse(%q).Folded = %q, want %q", row.Input, got.Folded, row.Folded)
	}
	t.Logf("%q: written %q, folded %q", row.Input, got.Written, got.Folded)
}

// checkRefused asserts that Parse(label, input) returned no key and an
// *topickey.Error whose text is exactly "<label>: <rule>".
func checkRefused(t *testing.T, label, input, rule string, got topickey.Key, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("Parse(%q, %q) = %+v, want refusal %q", label, input, got, rule)
	}
	if got != (topickey.Key{}) {
		t.Errorf("Parse(%q, %q) refused but returned key %+v", label, input, got)
	}
	var kerr *topickey.Error
	if !errors.As(err, &kerr) {
		t.Fatalf("Parse(%q, %q) error %v is %T, want *topickey.Error", label, input, err, err)
	}
	if kerr.Param != label || kerr.Rule.Text() != rule {
		t.Errorf("Parse(%q, %q) refused with param %q rule %q, want %q rule %q",
			label, input, kerr.Param, kerr.Rule.Text(), label, rule)
	}
	if want := label + ": " + rule; err.Error() != want {
		t.Errorf("Parse(%q, %q) error text = %q, want %q", label, input, err.Error(), want)
	}
}

func TestParse_FoldEqualSets(t *testing.T) {
	for _, set := range testkit.TopicKeyFoldSets {
		t.Run(set.Name, func(t *testing.T) {
			for _, m := range set.Members {
				t.Run(m.Name, func(t *testing.T) {
					checkRow(t, testkit.TopicKeyRow{Input: m.Input, Written: m.Written, Folded: set.Folded})
				})
			}
		})
	}
}

func TestParse_DistinctKeysFoldApart(t *testing.T) {
	t.Run("different fold-equal sets fold to different keys", func(t *testing.T) {
		seen := map[string]string{}
		for _, set := range testkit.TopicKeyFoldSets {
			for _, m := range set.Members {
				got, err := topickey.Parse(topickey.ParamKey, m.Input)
				if err != nil {
					t.Fatalf("Parse(%q) refused: %v", m.Input, err)
				}
				if other, ok := seen[got.Folded]; ok && other != set.Name {
					t.Errorf("%q (set %q) folds to %q, the folded form of set %q", m.Input, set.Name, got.Folded, other)
				}
				seen[got.Folded] = set.Name
			}
		}
	})
	t.Run("the placeholder accent pair stays two keys", func(t *testing.T) {
		accented, err := topickey.Parse(topickey.ParamKey, testkit.TopicKeyAccentPairAccented)
		if err != nil {
			t.Fatalf("Parse(%q) refused: %v", testkit.TopicKeyAccentPairAccented, err)
		}
		plain, err := topickey.Parse(topickey.ParamKey, testkit.TopicKeyAccentPairUnaccented)
		if err != nil {
			t.Fatalf("Parse(%q) refused: %v", testkit.TopicKeyAccentPairUnaccented, err)
		}
		if accented.Folded == plain.Folded {
			t.Fatalf("%q and %q both fold to %q; accents must not be stripped",
				testkit.TopicKeyAccentPairAccented, testkit.TopicKeyAccentPairUnaccented, plain.Folded)
		}
		t.Logf("%q folds to %q; %q folds to %q",
			testkit.TopicKeyAccentPairAccented, accented.Folded, testkit.TopicKeyAccentPairUnaccented, plain.Folded)
	})
}

func TestParse_KeepsWrittenFormIntact(t *testing.T) {
	for _, row := range testkit.TopicKeyKeptIntact {
		t.Run(row.Name, func(t *testing.T) { checkRow(t, row) })
	}
}

func TestParse_GoldenTableAtUnicode15(t *testing.T) {
	for _, row := range testkit.TopicKeyGoldenTable {
		t.Run(row.Name, func(t *testing.T) { checkRow(t, row) })
	}
}

func TestParse_RefusalsReportFirstBrokenRuleForEveryLabel(t *testing.T) {
	groups := []struct {
		name  string
		cases []testkit.TopicKeyRefusal
	}{
		{"empty after trimming whitespace is checked first", testkit.TopicKeyRefusedEmpty},
		{"invalid UTF-8 is checked second", testkit.TopicKeyRefusedInvalidUTF8},
		{"control or format characters are refused", testkit.TopicKeyRefusedControlOrFormat},
	}
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) {
			for _, r := range g.cases {
				t.Run(r.Name, func(t *testing.T) {
					for _, label := range testkit.TopicKeyLabels {
						got, err := topickey.Parse(label, r.Input)
						checkRefused(t, label, r.Input, r.Rule, got, err)
					}
				})
			}
		})
	}
}

func TestRuleTextsAndLabelsArePinned(t *testing.T) {
	cases := []struct {
		name, got, want string
	}{
		{"empty rule text", topickey.RuleTextEmpty, testkit.TopicKeyRuleEmpty},
		{"invalid UTF-8 rule text", topickey.RuleTextInvalidUTF8, testkit.TopicKeyRuleInvalidUTF8},
		{"control or format rule text", topickey.RuleTextControlOrFormat, testkit.TopicKeyRuleControlOrFormat},
		{"empty rule's Text", topickey.RuleEmpty.Text(), testkit.TopicKeyRuleEmpty},
		{"invalid UTF-8 rule's Text", topickey.RuleInvalidUTF8.Text(), testkit.TopicKeyRuleInvalidUTF8},
		{"control or format rule's Text", topickey.RuleControlOrFormat.Text(), testkit.TopicKeyRuleControlOrFormat},
		{"key label", topickey.ParamKey, testkit.TopicKeyLabelKey},
		{"into_key label", topickey.ParamIntoKey, testkit.TopicKeyLabelIntoKey},
		{"from_key label", topickey.ParamFromKey, testkit.TopicKeyLabelFromKey},
		{"alias label", topickey.AliasParam(testkit.TopicKeyLabelAliasIndex), testkit.TopicKeyLabelAlias},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestDataSources_FrozenAtUnicode15 is the SR-3.2 guard. A toolchain or
// golang.org/x/text upgrade that moves any table off 15.0.0 fails the
// first subtest; a data source dropped from DataSources fails the
// second; an edited UnicodeVersion constant fails the third. The golden
// table's post-15.0.0 rows are the behavioural backstop.
func TestDataSources_FrozenAtUnicode15(t *testing.T) {
	sources := topickey.DataSources()
	t.Run("every data source is Unicode 15.0.0", func(t *testing.T) {
		for _, s := range sources {
			if s.Version != frozenUnicodeVersion {
				t.Errorf("%s data from %s is Unicode %s, want %s: folded keys already stored would split or join under it",
					s.Table, s.Package, s.Version, frozenUnicodeVersion)
			}
		}
	})
	t.Run("the sources cover White_Space, Cc, Cf, NFC and full case folding", func(t *testing.T) {
		reported := map[string]bool{}
		for _, s := range sources {
			reported[s.Table] = true
		}
		for _, table := range []string{
			topickey.TableWhiteSpace,
			topickey.TableCc,
			topickey.TableCf,
			topickey.TableNFC,
			topickey.TableCaseFolding,
		} {
			if !reported[table] {
				t.Errorf("no data source reported for %s: its Unicode version is unguarded, and a change to it would split or join stored folded keys", table)
			}
		}
	})
	t.Run("the pinned version constant is 15.0.0", func(t *testing.T) {
		if topickey.UnicodeVersion != frozenUnicodeVersion {
			t.Errorf("UnicodeVersion = %q, want %q", topickey.UnicodeVersion, frozenUnicodeVersion)
		}
	})
}

// TestParse_ConcurrentUse parses every fold-equal set member from
// several goroutines at once, so -race exposes any shared state.
func TestParse_ConcurrentUse(t *testing.T) {
	const goroutines = 8
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, set := range testkit.TopicKeyFoldSets {
				for _, m := range set.Members {
					got, err := topickey.Parse(topickey.ParamKey, m.Input)
					if err != nil || got.Folded != set.Folded {
						t.Errorf("concurrent Parse(%q) = %+v, %v; want folded %q", m.Input, got, err, set.Folded)
					}
				}
			}
		}()
	}
	wg.Wait()
}
