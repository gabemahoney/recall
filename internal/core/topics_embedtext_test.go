package core_test

// Scope: SR-3.4's embedding-text layout, exact byte preservation, bound,
// written-key order and owner independence. Model bookkeeping is tested at
// store and worker level; this is the sole layout and size assertion.

import (
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicEmbeddingText_LayoutAndExactBytes(t *testing.T) {
	keys := []string{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written}
	type textCase struct {
		name  string
		keys  []string
		value string
	}
	cases := []textCase{
		{"one written key", keys[:1], testkit.TopicAddValueFirst},
		{"display key before aliases", keys, testkit.TopicAddValueSecond},
	}
	for _, value := range testkit.TopicAddValidValueCases() {
		cases = append(cases, textCase{value.Name, keys, string(value.Value)})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := strings.Join(tc.keys, "\n") + "\n\n" + tc.value
			got := core.TopicEmbeddingText(tc.keys, tc.value)
			if got != want {
				t.Fatalf("embedding bytes changed: got %q, want %q", got, want)
			}
			if len(got) != len(tc.value)+len(strings.Join(tc.keys, "\n"))+2 {
				t.Fatal("embedding byte accounting changed")
			}
			// Owners contribute no input: iterating distinct owners must preserve
			// the exact same text built from their equal written keys and value.
			for range testkit.TopicOwnerIdentities(2) {
				if core.TopicEmbeddingText(slices.Clone(tc.keys), tc.value) != got {
					t.Fatal("equal owner data changed embedding text")
				}
			}
		})
	}
	reversed := slices.Clone(keys)
	slices.Reverse(reversed)
	if core.TopicEmbeddingText(keys, testkit.TopicAddValueFirst) == core.TopicEmbeddingText(reversed, testkit.TopicAddValueFirst) {
		t.Fatal("written key order lost")
	}
}

func TestTopicEmbeddingText_AtTheEmbeddingBound(t *testing.T) {
	sc := testkit.TopicAddBypassScenario()
	for _, tc := range []struct {
		name string
		keys []string
		size int
	}{
		{"one key", []string{sc.Key}, sc.FitSize},
		{"display key and alias", []string{sc.Key, sc.Alias}, sc.AliasFitSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value := string(testkit.TopicAddValueOfSize(0, tc.size))
			got := core.TopicEmbeddingText(tc.keys, value)
			if len(got) != core.TopicMaxEmbeddingTextBytes {
				t.Fatalf("bound text has %d bytes, want %d", len(got), core.TopicMaxEmbeddingTextBytes)
			}
		})
	}
}
