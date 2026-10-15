package topickey_test

// Scope: the streaming Validator (stream.go) against Parse, its definition.
//
// Covered: the verdict equals the rule Parse refuses with for the fixture
// tables (accepted, golden and every refused group) and for a fuzz-style
// table (every ordering of up to testkit.TopicKeyStreamLength characters of
// testkit.TopicKeyStreamAlphabet, which holds White_Space of both kinds, Cc
// and Cf characters, invalid and truncated sequences), each fed whole, split
// at every byte offset and one byte at a time; the verdict does not change the
// stream and Reset readies the Validator for the next item; and the memory is
// constant: a chunk's Write allocates nothing, and a large input fed in chunks
// gives its verdict at the end.
//
// Not here: the accumulator that feeds it (internal/core's topics_alias_test.go).
// Every input and figure comes from testkit/topic_alias_fixture.go and
// testkit/topics_fixture.go (SR-17.6).

import (
	"errors"
	"testing"

	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// parseRule is the rule Parse refuses input with, or RuleNone.
func parseRule(t *testing.T, input string) (topickey.Rule, error) {
	t.Helper()
	_, err := topickey.Parse(topickey.ParamKey, input)
	if err == nil {
		return topickey.RuleNone, nil
	}
	var ke *topickey.Error
	if !errors.As(err, &ke) {
		t.Fatalf("Parse(%q): error %v is not a *topickey.Error", input, err)
	}
	return ke.Rule, err
}

// feedings are the ways an input is cut into chunks: whole, in two at each
// offset, and one byte at a time. Each is a list of chunks.
func feedings(input string) [][]string {
	out := [][]string{{input}}
	for i := 0; i <= len(input); i++ {
		out = append(out, []string{input[:i], input[i:]})
	}
	var each []string
	for i := 0; i < len(input); i++ {
		each = append(each, input[i:i+1])
	}
	return append(out, each)
}

// checkStream feeds input in every cutting and compares with Parse.
func checkStream(t *testing.T, input string) {
	t.Helper()
	want, _ := parseRule(t, input)
	for _, chunks := range feedings(input) {
		var v topickey.Validator
		for _, c := range chunks {
			v.Write([]byte(c))
		}
		if got := v.Verdict(); got != want {
			t.Fatalf("input %q fed as %q: verdict %v, Parse's rule %v", input, chunks, got, want)
		}
	}
}

func TestValidator_MatchesParseOnTheFixtureTables(t *testing.T) {
	var inputs []string
	for _, rows := range [][]testkit.TopicKeyRow{testkit.TopicKeyKeptIntact, testkit.TopicKeyGoldenTable} {
		for _, r := range rows {
			inputs = append(inputs, r.Input)
		}
	}
	for _, rows := range [][]testkit.TopicKeyRefusal{
		testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat,
	} {
		for _, r := range rows {
			inputs = append(inputs, r.Input)
		}
	}
	for _, set := range testkit.TopicKeyFoldSets {
		for _, m := range set.Members {
			inputs = append(inputs, m.Input)
		}
	}
	for _, in := range inputs {
		checkStream(t, in)
	}
}

func TestValidator_MatchesParseOnEveryShortStringOfTheAlphabet(t *testing.T) {
	inputs := testkit.TopicKeyStreamInputs()
	if len(inputs) <= len(testkit.TopicKeyStreamAlphabet) {
		t.Fatalf("premise: %d fuzz inputs for an alphabet of %d", len(inputs), len(testkit.TopicKeyStreamAlphabet))
	}
	seen := map[topickey.Rule]int{}
	for _, in := range inputs {
		checkStream(t, in)
		r, _ := parseRule(t, in)
		seen[r]++
	}
	// The table reaches every verdict, so agreeing on it is not agreeing on one.
	for _, r := range []topickey.Rule{topickey.RuleNone, topickey.RuleEmpty, topickey.RuleInvalidUTF8, topickey.RuleControlOrFormat} {
		if seen[r] == 0 {
			t.Errorf("premise: no fuzz input has the verdict %v", r)
		}
	}
}

func TestValidator_VerdictReadsWithoutChangingTheStream(t *testing.T) {
	for _, in := range testkit.TopicKeyStreamInputs() {
		want, _ := parseRule(t, in)
		var v topickey.Validator
		for i := 0; i < len(in); i++ {
			v.Write([]byte{in[i]})
			_ = v.Verdict()
		}
		if got := v.Verdict(); got != want {
			t.Fatalf("input %q: verdict %v after a verdict read at every byte, Parse's rule %v", in, got, want)
		}
	}
}

func TestValidator_ResetReadiesItForTheNextItem(t *testing.T) {
	// A refused item, then a valid one on the same Validator, after Reset.
	var v topickey.Validator
	v.Write([]byte(testkit.TopicKeyRefusedControlOrFormat[0].Input))
	if v.Verdict() != topickey.RuleControlOrFormat {
		t.Fatalf("premise: the first item's verdict is %v", v.Verdict())
	}
	v.Reset()
	if v.Verdict() != topickey.RuleEmpty {
		t.Errorf("verdict %v after Reset with nothing fed, want %v (empty)", v.Verdict(), topickey.RuleEmpty)
	}
	v.Write([]byte(testkit.TopicKeyPlaceholder))
	if v.Verdict() != topickey.RuleNone {
		t.Errorf("verdict %v for a valid item after Reset, want none", v.Verdict())
	}
	// A character cut at the end of the first item does not leak into the next.
	v.Reset()
	v.Write([]byte(testkit.TopicKeyRefusedInvalidUTF8[3].Input))
	v.Reset()
	v.Write([]byte(testkit.TopicKeyPlaceholder))
	if v.Verdict() != topickey.RuleNone {
		t.Errorf("verdict %v after Reset of a cut character, want none", v.Verdict())
	}
}

func TestValidator_ConstantMemory(t *testing.T) {
	big := testkit.TopicKeyStreamLargeInput()
	var v topickey.Validator
	if allocs := testing.AllocsPerRun(20, func() { v.Write(big.Chunk) }); allocs != 0 {
		t.Errorf("a %d-byte Write allocated %v times, want none", len(big.Chunk), allocs)
	}
	v.Reset()
	for i := 0; i < big.Repeats; i++ {
		v.Write(big.Chunk)
	}
	if got := v.Verdict(); got != topickey.RuleNone {
		t.Fatalf("verdict %v for %d bytes of a valid key, want none", got, len(big.Chunk)*big.Repeats)
	}
	// The refusing character arrives after every earlier byte was dropped, and
	// it still decides the verdict.
	v.Write([]byte(big.Tail))
	if got := v.Verdict(); got.Text() != big.Rule {
		t.Errorf("verdict %q after the tail, want %q", got.Text(), big.Rule)
	}
}
