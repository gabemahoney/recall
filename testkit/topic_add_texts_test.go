package testkit

// Scope: the one place the Topics SRD's add wording and figures are spelled
// out as literals (SR-3.4, SR-4.3, SR-4.5, SR-5.1, SR-5.2, SR-7.2, SR-7.3,
// SR-8.2, Resolutions 30 and 31). Every other test compares a text through
// the production constant or constructor; this pin ties those constants to
// the SRD, so a drifted constant fails here and nowhere else, and so the
// figures the builders in topic_add_fixture.go derive their sizes from are
// the SRD's.
//
// Pinned: the per-call limit, the embedding bound and its overhead, the
// single-transaction add's distinct-value limit and the store's row
// budget it derives from, the figures of the embedding-bound bypass
// scenario (PRD CE-16), the outcome texts, the add result's keys, the
// fixed tier-5 texts and the three parameterized-text frames of tiers 5, 7
// and 9, and the topickey texts they compose from.
//
// Not here: the texts' tiers and order (internal/core topics_errors_test.go),
// and the builders' behaviour (exercised by the tests that use them: no
// meta-tests of testkit).

import (
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TestTopicAddTexts_FiguresAreTheSRDs: each figure is the SRD's number, and
// the figures that derive from others still do.
func TestTopicAddTexts_FiguresAreTheSRDs(t *testing.T) {
	sc := TopicAddBypassScenario()
	for _, c := range []struct {
		name      string
		got, want int
	}{
		{"per-call limit (bytes)", core.TopicPerCallLimit, 1048576},
		{"per-call limit (items)", core.TopicPerCallItemLimit, 500},
		{"embedding bound (bytes)", core.TopicEmbeddingBound, 8000},
		{"embedding overhead (bytes)", core.TopicEmbeddingOverhead, 64},
		{"row budget of one transaction", store.TopicRowBudget, 1000},
		{"distinct values in a single-transaction add", store.TopicInlineAddValues, 500},
		// PRD CE-16: caps 4,096 and 1,024, a 4,000-byte key and a 1,000-byte
		// first value; caps then 256 and 7,000; 4,500 refused reporting
		// 8,564 (4,500 + 4,000 + 64), 3,000 accepted.
		{"bypass: creating key cap", int(sc.CreateCaps.MaxKeyBytes), 4096},
		{"bypass: creating value cap", int(sc.CreateCaps.MaxValueBytes), 1024},
		{"bypass: key size", sc.KeySize, 4000},
		{"bypass: first value size", sc.FirstSize, 1000},
		{"bypass: later key cap", int(sc.AddCaps.MaxKeyBytes), 256},
		{"bypass: later value cap", int(sc.AddCaps.MaxValueBytes), 7000},
		{"bypass: refused value size", sc.RefusedSize, 4500},
		{"bypass: reported size", int(sc.RefusedBound), 8564},
		{"bypass: accepted value size", sc.AcceptedSize, 3000},
	} {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
}

// TestTopicAddTexts_OutcomesAndResultKeys: the outcome texts of SR-5.2 and
// the add result's two keys, in the SRD's order.
func TestTopicAddTexts_OutcomesAndResultKeys(t *testing.T) {
	for _, c := range []struct{ name, got, want string }{
		{"stored", core.TopicOutcomeStored, "stored"},
		{"not stored", core.TopicOutcomeNotStored, "not_stored"},
		{"set", core.TopicOutcomeSet, "set"},
		{"not set", core.TopicOutcomeNotSet, "not_set"},
		{"absent", core.TopicStateAbsent, "absent"},
	} {
		if c.got != c.want {
			t.Errorf("outcome %s = %q, want %q", c.name, c.got, c.want)
		}
	}
	if got, want := fmt.Sprint(TopicAddResultKeys), "[outcomes]"; got != want {
		t.Errorf("add result keys = %s, want %s", got, want)
	}
}

// TestTopicAddTexts_CatalogueWording: the add catalogue's texts, as the SRD
// words them.
func TestTopicAddTexts_CatalogueWording(t *testing.T) {
	const i, n, limit = 3, 11, 22
	for _, c := range []struct {
		name      string
		got, want string
	}{
		// Tier 5: fixed.
		{"key required", core.ErrTopicKeyRequired.Text(), "key: required"},
		{"key empty", core.ErrTopicKeyEmpty.Text(), "key: empty after trimming whitespace"},
		{"key invalid UTF-8", core.ErrTopicKeyInvalidUTF8.Text(), "key: not valid UTF-8"},
		{"key control or format", core.ErrTopicKeyControlOrFormat.Text(), "key: contains a control or format character"},
		{"values none given", core.ErrTopicValuesNoneGiven.Text(), "values: none given"},
		// Tier 5: by position.
		{"value empty", core.TopicValueError(i, core.TopicValueEmpty).Text(), "values[3]: empty"},
		{"value invalid UTF-8", core.TopicValueError(i, core.TopicValueInvalidUTF8).Text(), "values[3]: not valid UTF-8"},
		{"value U+0000", core.TopicValueError(i, core.TopicValueHasNUL).Text(), "values[3]: contains U+0000"},
		// Tier 7.
		{"per-call limit", core.TopicValuesOverCallLimitError(n).Text(), "values: 11 bytes in this call exceeds the 1048576-byte per-call limit"},
		{"supplied values", core.TopicValuesOverItemLimitError(n).Text(), "values: 11 items in this call exceeds the 500-item per-call limit; split into separate calls"},
		{"supplied aliases", core.TopicAliasesOverItemLimitError(n).Text(), "aliases: 11 items in this call exceeds the 500-item per-call limit; split into separate calls"},
		{"key size", core.TopicKeyTooLargeError(n, limit).Text(), "key: 11 bytes exceeds the 22-byte key limit"},
		{"value size", core.TopicValueTooLargeError(i, n, limit).Text(), "values[3]: 11 bytes exceeds the 22-byte value limit"},
		{"embedding bound", core.TopicValueBoundError(i, n).Text(), "values[3]: 11 bytes with the Topic's keys exceeds the 8000-byte embedding bound"},
		// Tier 9.
		{"Topic cap", core.TopicCapTopicsError(n, limit).Text(), "Topic cap reached: 11 of 22 Topics; delete or merge Topics to make room"},
		{"value cap", core.TopicCapValuesError(n, limit).Text(), "value cap reached: 11 of 22 values"},
		{"storage cap", core.TopicCapStorageError(n, limit).Text(), "storage cap reached: 11 of 22 bytes"},
	} {
		if c.got != c.want {
			t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
		}
	}
}

// TestTopicAddTexts_TopickeyTexts: the key rule texts internal/topickey owns,
// and the label the key errors carry, as the SRD words them; the exported
// constants the key tests compare through are these.
func TestTopicAddTexts_TopickeyTexts(t *testing.T) {
	for _, c := range []struct{ name, got, want string }{
		{"label", topickey.ParamKey, "key"},
		{"empty", topickey.RuleTextEmpty, "empty after trimming whitespace"},
		{"invalid UTF-8", topickey.RuleTextInvalidUTF8, "not valid UTF-8"},
		{"control or format", topickey.RuleTextControlOrFormat, "contains a control or format character"},
		{"value rule, empty", core.TopicValueRuleTextEmpty, "empty"},
		{"value rule, invalid UTF-8", core.TopicValueRuleTextInvalidUTF8, "not valid UTF-8"},
		{"value rule, U+0000", core.TopicValueRuleTextHasNUL, "contains U+0000"},
	} {
		if c.got != c.want {
			t.Errorf("%s text = %q, want %q", c.name, c.got, c.want)
		}
	}
}
